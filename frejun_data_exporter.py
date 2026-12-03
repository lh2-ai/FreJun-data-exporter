#!/usr/bin/env python3
"""
FreJun Dialer full export.

Exports call logs, recordings, analytics, users, numbers, WhatsApp contacts and
WhatsApp messages. Raw API responses are saved exactly as FreJun returns them,
to a local folder and to S3. Recordings are streamed straight into S3.

Settings, read from the environment or from a .env file (in the current folder
or next to this script; values already in the environment win):
    FREJUN_API_KEY   FreJun API key (Settings > Developer > API Key)
    S3_URI           where to upload, e.g. s3://my-bucket, s3://my-bucket/exports or
                     s3://arn:aws:s3:ap-south-1:123456789012:accesspoint/my-ap
                     Everything goes into a frejun/ folder created inside it.
                     (not needed with --local-only)

See README.md for setup, rate limits, and how to restart a run.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import math
import os
import queue
import random
import re
import signal
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse, urlunparse

import requests

# ---------------------------------------------------------------------------
# Limits. These are FreJun's documented limits, not settings:
# https://frejun.com/docs/dialer/getting-started/rate-limiting/
#   200 requests per minute, per organisation, per endpoint
#   10,000 requests per day, per organisation, per endpoint
# Every endpoint gets its own pacer, so different endpoints run in parallel,
# each at full speed, without ever sharing or exceeding a limit.
# ---------------------------------------------------------------------------
LIMIT_PER_MIN = 200
LIMIT_PER_DAY = 10_000
PACE_PER_MIN = 190          # one request every 60/190 = 0.316 s; 5% under the limit
DAY_BUDGET = 9_800          # stop 200 short of 10,000: room for other tools on the account
MINUTE_PAUSE_S = 60         # after an unexpected per-minute 429: pause the endpoint 60 s,
SLOWDOWN_FACTOR = 0.8       # then run at 80% speed ...
SLOWDOWN_SECONDS = 600      # ... for 10 minutes
# Threads per endpoint, derived from the pace: enough threads that one request
# can leave every 0.316 s even when FreJun takes up to 2 s to answer.
# More threads would not go faster; the pacer is what sets the speed.
MAX_EXPECTED_LATENCY_S = 2.0
API_WORKERS = math.ceil(PACE_PER_MIN / 60 * MAX_EXPECTED_LATENCY_S) + 1   # = 8
# Recordings are downloaded from each call's recording_url. Real FreJun links
# point at FreJun's own API host (api.frejun.com/api/v1/core/call-recordings/
# <id>?signature=...), so downloads from a FreJun host are paced like an API
# endpoint (same per-minute pace and daily budget), as a precaution: FreJun
# doesn't document whether they count. 10 parallel downloads keep the pace
# busy even for large files; links on any other host are not paced.
RECORDING_WORKERS = 10
PAGE_SIZE = 100             # asked for; if FreJun caps pages lower, the script adapts
EXPORT_FOLDER = "frejun"    # created inside S3_URI; every uploaded file goes under it
CHUNK_SIZE = 8 * 1024 * 1024  # recordings are streamed to S3 in 8 MB parts
MAX_RETRIES = 5
HTTP_TIMEOUT = (10, 60)     # seconds: connect, read
STATUS_EVERY_S = 60
IST = timezone(timedelta(hours=5, minutes=30))  # FreJun's default timezone

API_BASE = os.environ.get("FREJUN_API_BASE", "https://api.frejun.com").rstrip("/")
ENDPOINTS = {
    "users": "/api/v2/integrations/users/",
    "numbers": "/api/v2/integrations/retrieve-virtual-numbers/",
    "calls": "/api/v2/integrations/calls/",
    "analytics": "/api/v2/integrations/call-analytics/",
    "wa_account": "/api/v1/whatsapp/embedded-signup/",
    "wa_contacts": "/api/v1/whatsapp/get-whatsapp-users/",
    "wa_messages": "/api/v1/whatsapp/send-whatsapp-message/",
    "wa_templates": "/api/v1/whatsapp/templates/",
}
STEPS = ["users", "numbers", "calls", "recordings", "analytics",
         "wa_templates", "wa_contacts", "wa_messages", "upload"]

log = logging.getLogger("frejun")
STOP = threading.Event()
API_KEY = ""


class Stopped(Exception):
    """Raised inside a worker once a stop was requested (Ctrl+C / SIGTERM)."""


class FatalError(Exception):
    """Stops the whole run: bad API key, no S3 access."""


class ApiError(Exception):
    def __init__(self, msg, status=None, body=""):
        super().__init__(msg)
        self.status = status
        self.body = body or ""


def is_no_data(err):
    """FreJun answers "nothing here" with an error instead of an empty list,
    e.g. 400 {"message":"No Calllog Found"} for a date range without calls, or
    404 {"message":"No whatsapp number found"} when WhatsApp isn't connected."""
    return (isinstance(err, ApiError) and err.status in (400, 404)
            and re.search(r"\bno\b.*\bfound\b", err.body.lower()) is not None)


def sleep_or_stop(seconds):
    if seconds > 0 and STOP.wait(seconds):
        raise Stopped()
    if STOP.is_set():
        raise Stopped()


def now_ist():
    return datetime.now(IST)


def budget_day():
    """Key for the daily request count. FreJun's reset time is not documented;
    we assume midnight IST and verify with a real request after it."""
    return now_ist().date().isoformat()


def seconds_until_reset():
    n = now_ist()
    nxt = (n + timedelta(days=1)).replace(hour=0, minute=1, second=0, microsecond=0)
    return (nxt - n).total_seconds()


def safe_name(s):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", str(s))[:150] or "_"


def call_key(rec):
    k = rec.get("call_id") or rec.get("id")
    if k in (None, ""):
        k = hashlib.sha1(str(rec.get("recording_url", "")).encode()).hexdigest()
    return str(k)


def is_frejun_host(url):
    host = (urlparse(url).hostname or "").lower()
    return host == urlparse(API_BASE).hostname or host == "frejun.com" or host.endswith(".frejun.com")


def follow_url(nxt, current):
    """Resolve a `next` page link. Refuses links to other hosts, so the API key
    is only ever sent to FreJun."""
    url = urljoin(current, nxt)
    p, base = urlparse(url), urlparse(API_BASE)
    if p.hostname != base.hostname:
        raise ApiError(f"refusing to follow a page link to another host: {nxt}")
    return urlunparse(p._replace(scheme=base.scheme, netloc=base.netloc))


def strip_query(url):
    return urlunparse(urlparse(url)._replace(query="", fragment=""))


def url_filename(url):
    return Path(urlparse(url).path).name


def meta_value(s):
    """S3 metadata must be ASCII and small."""
    return quote(str(s), safe="/:._-~")[:1000]


AUDIO_EXT = {
    "audio/mpeg": ".mp3", "audio/mp3": ".mp3", "audio/wav": ".wav", "audio/x-wav": ".wav",
    "audio/wave": ".wav", "audio/vnd.wave": ".wav", "audio/ogg": ".ogg", "audio/webm": ".webm",
    "audio/mp4": ".m4a", "audio/x-m4a": ".m4a", "audio/aac": ".aac", "audio/flac": ".flac",
    "video/mp4": ".mp4", "video/webm": ".webm",
}


def ext_for(ctype, url):
    if ctype in AUDIO_EXT:
        return AUDIO_EXT[ctype]
    suf = Path(urlparse(url).path).suffix.lower()
    return suf if re.fullmatch(r"\.[a-z0-9]{2,5}", suf) else ".bin"


# ---------------------------------------------------------------------------
# Rate limiting
# ---------------------------------------------------------------------------
class BudgetBook:
    """Requests sent per endpoint per day. Kept in state/budget.json so a
    restart on the same day knows how much of the daily limit is left."""

    def __init__(self, path):
        self.path = Path(path)
        self.lock = threading.Lock()
        self.dirty = 0
        try:
            self.data = json.loads(self.path.read_text())
        except (FileNotFoundError, ValueError):
            self.data = {}

    def used(self, ep):
        with self.lock:
            return self.data.get(budget_day(), {}).get(ep, 0)

    def take(self, ep):
        """Count one request if the day's budget allows it. Check and count
        happen under one lock, so parallel threads can never overshoot."""
        with self.lock:
            day = self.data.setdefault(budget_day(), {})
            if day.get(ep, 0) >= DAY_BUDGET:
                return False
            day[ep] = day.get(ep, 0) + 1
            self.dirty += 1
            if self.dirty >= 10:
                self._flush()
            return True

    def mark_exhausted(self, ep):
        with self.lock:
            day = self.data.setdefault(budget_day(), {})
            day[ep] = max(day.get(ep, 0), DAY_BUDGET)
            self._flush()

    def flush(self):
        with self.lock:
            self._flush()

    def _flush(self):
        for k in sorted(self.data)[:-7]:
            del self.data[k]
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=2))
        os.replace(tmp, self.path)
        self.dirty = 0


class Pacer:
    """One per FreJun endpoint. Hands out evenly spaced request slots
    (never a burst), so no 60-second window can ever hold more than
    PACE_PER_MIN requests, and stops the endpoint at DAY_BUDGET a day."""

    def __init__(self, endpoint, book):
        self.endpoint = endpoint
        self.book = book
        self.lock = threading.Lock()
        self.next_slot = 0.0
        self.paused_until = 0.0
        self.slow_until = 0.0
        self.reset_wait_until = None     # wall-clock time, while waiting for the daily reset
        self.woke_from_reset_at = None
        self.minute_429s = 0
        self.day_429s = 0

    def _interval(self, at):
        base = 60.0 / PACE_PER_MIN
        return base / SLOWDOWN_FACTOR if at < self.slow_until else base

    def acquire(self):
        while True:
            if STOP.is_set():
                raise Stopped()
            if self.book.used(self.endpoint) >= DAY_BUDGET:
                self._wait_for_reset()
                continue
            with self.lock:
                now = time.monotonic()
                slot = max(now, self.next_slot, self.paused_until)
                self.next_slot = slot + self._interval(slot)
            sleep_or_stop(slot - time.monotonic())
            if self.book.take(self.endpoint):
                return

    def _wait_for_reset(self):
        with self.lock:
            if self.reset_wait_until is None:
                secs = seconds_until_reset()
                self.reset_wait_until = time.time() + secs
                resume = datetime.fromtimestamp(self.reset_wait_until, IST)
                log.warning("[%s] daily budget used (%d of FreJun's %d). This endpoint pauses until "
                            "%s IST; the other endpoints keep running.",
                            self.endpoint, self.book.used(self.endpoint), LIMIT_PER_DAY,
                            resume.strftime("%Y-%m-%d %H:%M"))
            until = self.reset_wait_until
        sleep_or_stop(until - time.time())
        with self.lock:
            if self.reset_wait_until is not None:
                self.reset_wait_until = None
                self.woke_from_reset_at = time.monotonic()
                log.info("[%s] new day: resuming", self.endpoint)

    def on_minute_limit(self, body):
        self.minute_429s += 1
        with self.lock:
            now = time.monotonic()
            self.paused_until = max(self.paused_until, now + MINUTE_PAUSE_S + random.uniform(0, 5))
            self.slow_until = self.paused_until + SLOWDOWN_SECONDS
        log.warning("[%s] FreJun returned 429 (per-minute limit): %s. Another tool on the account may be "
                    "using the API. Pausing this endpoint 60 s, then running at %d%% speed for 10 min.",
                    self.endpoint, body, int(SLOWDOWN_FACTOR * 100))

    def on_day_limit(self, body):
        self.day_429s += 1
        with self.lock:
            if self.woke_from_reset_at and time.monotonic() - self.woke_from_reset_at < 2 * 3600:
                self.paused_until = max(self.paused_until, time.monotonic() + 3600)
                log.warning("[%s] FreJun still reports the daily limit after midnight IST; "
                            "trying again in 1 hour.", self.endpoint)
                return
        log.warning("[%s] FreJun returned 429 (daily limit): %s. Our own count was %d.",
                    self.endpoint, body, self.book.used(self.endpoint))
        self.book.mark_exhausted(self.endpoint)

    def state(self):
        now = time.monotonic()
        if self.reset_wait_until:
            t = datetime.fromtimestamp(self.reset_wait_until, IST).strftime("%m-%d %H:%M")
            return f"waiting for daily reset ({t} IST)"
        if self.paused_until > now:
            return f"paused {int(self.paused_until - now)}s after 429"
        if self.slow_until > now:
            return f"running at {int(SLOWDOWN_FACTOR * 100)}% after 429"
        return "running"


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
_tls = threading.local()


def api_session():
    s = getattr(_tls, "api", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"Authorization": f"Api-Key {API_KEY}",
                          "Accept": "application/json",
                          "User-Agent": "frejun-export/1.0"})
        _tls.api = s
    return s


def file_session():
    s = getattr(_tls, "files", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": "frejun-export/1.0"})
        _tls.files = s
    return s


def retry_wait(attempt, msg):
    wait = min(60, 2 ** attempt) + random.uniform(0, 1)
    log.warning("%s; retry %d/%d in %.0f s", msg, attempt, MAX_RETRIES, wait)
    sleep_or_stop(wait)


def api_get(pacer, url, params=None):
    """One paced GET to the FreJun API. Returns (raw response text, parsed JSON).
    429s wait and retry without limit; network errors and 5xx retry MAX_RETRIES times."""
    attempt = 0
    while True:
        pacer.acquire()
        try:
            r = api_session().get(url, params=params, timeout=HTTP_TIMEOUT)
        except requests.RequestException as e:
            attempt += 1
            if attempt > MAX_RETRIES:
                raise ApiError(f"network error after {MAX_RETRIES} retries: {e}")
            retry_wait(attempt, f"[{pacer.endpoint}] network error: {e}")
            continue
        if r.status_code == 429:
            body = r.text[:200]
            if "day" in body.lower():
                pacer.on_day_limit(body)
            else:
                pacer.on_minute_limit(body)
            continue
        if r.status_code == 401:
            raise FatalError(f"FreJun returned 401 Unauthorized on {pacer.endpoint}. "
                             f"Check FREJUN_API_KEY. Response: {r.text[:300]}")
        if r.status_code >= 500:
            attempt += 1
            if attempt > MAX_RETRIES:
                raise ApiError(f"HTTP {r.status_code} after {MAX_RETRIES} retries: {r.text[:300]}", r.status_code)
            retry_wait(attempt, f"[{pacer.endpoint}] HTTP {r.status_code}")
            continue
        if r.status_code >= 400:
            raise ApiError(f"HTTP {r.status_code}: {r.text[:500]}", r.status_code, r.text)
        try:
            return r.text, r.json()
        except ValueError:
            raise ApiError(f"response is not JSON: {r.text[:300]}", r.status_code)


def page_body(parsed, what):
    data = parsed.get("data") if isinstance(parsed, dict) else None
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise ApiError(f"unexpected {what} response: {json.dumps(parsed)[:300]}")
    return data


# ---------------------------------------------------------------------------
# Storage: local folder (the checkpoint) mirrored to S3
# ---------------------------------------------------------------------------
def s3_fatal(e):
    code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
    return type(e).__name__ in ("NoCredentialsError", "PartialCredentialsError") or code in (
        "AccessDenied", "NoSuchBucket", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AllAccessDisabled")


_ACCESS_POINT_ARN = re.compile(
    r"^(arn:aws[a-z-]*:s3:([a-z0-9-]+):\d{12}:accesspoint[/:][A-Za-z0-9.-]+)(?:/(.*))?$")


def parse_s3_uri(uri):
    """S3_URI -> (bucket or access point ARN, key prefix, region or None).

    Accepts  s3://bucket[/prefix]
             s3://arn:aws:s3:<region>:<account>:accesspoint/<name>[/prefix]
    (the s3:// is optional). boto3 takes an access point ARN wherever it takes
    a bucket name; the client must use the access point's region."""
    u = uri.strip()
    if u.lower().startswith("s3://"):
        u = u[5:]
    m = _ACCESS_POINT_ARN.match(u)
    if m:
        return m.group(1), (m.group(3) or "").strip("/"), m.group(2)
    if u.startswith("arn:"):
        raise ValueError(f"not an S3 access point ARN: {uri}")
    bucket, _, prefix = u.partition("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError(f"not a valid bucket name: {bucket!r}")
    return bucket, prefix.strip("/"), None


class Store:
    def __init__(self, root, bucket, prefix, region=None):
        self.root = Path(root).resolve()
        self.bucket = bucket
        self.prefix = (prefix or "").strip("/")
        self.s3 = None
        # what this run sent to S3, for the summary at the end of the log
        self.stats_lock = threading.Lock()
        self.sent_files = self.sent_bytes = self.sent_recordings = self.recording_bytes = 0
        self.failed_uploads = 0
        self.unsent = set()     # files whose upload failed and has not succeeded since
        self.final_check_ran = False
        if bucket:
            import boto3
            from boto3.s3.transfer import TransferConfig
            self.s3 = boto3.client("s3", region_name=region) if region else boto3.client("s3")
            self.transfer = TransferConfig(multipart_threshold=CHUNK_SIZE,
                                           multipart_chunksize=CHUNK_SIZE, use_threads=False)

    def p(self, rel):
        return self.root / rel

    def key(self, rel):
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def where(self, rel):
        return f"s3://{self.bucket}/{self.key(rel)}" if self.s3 else str(self.p(rel))

    def exists(self, rel):
        return self.p(rel).exists()

    def read_json(self, rel):
        return json.loads(self.p(rel).read_text(encoding="utf-8"))

    def write_text(self, rel, text):
        path = self.p(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
        self.upload(rel)

    def write_json(self, rel, obj):
        self.write_text(rel, json.dumps(obj, ensure_ascii=False, indent=2))

    def remove_pages(self, rel_dir):
        """Delete page files left by an unfinished earlier attempt, here and in S3."""
        d = self.p(rel_dir)
        if not d.exists():
            return
        for f in d.glob("page-*.json"):
            f.unlink()
            if self.s3:
                try:
                    self.s3.delete_object(Bucket=self.bucket, Key=self.key(f"{rel_dir}/{f.name}"))
                except Exception as e:  # noqa: BLE001
                    log.warning("could not delete old S3 copy of %s/%s: %s", rel_dir, f.name, e)

    def upload(self, rel):
        if not self.s3:
            return True
        try:
            size = self.p(rel).stat().st_size
            self.s3.upload_file(str(self.p(rel)), self.bucket, self.key(rel))
        except Exception as e:  # noqa: BLE001
            with self.stats_lock:
                self.failed_uploads += 1
                self.unsent.add(rel)
            if s3_fatal(e):
                raise FatalError(f"S3 upload to s3://{self.bucket}/{self.key(rel)} failed: {e}")
            log.warning("S3 upload of %s failed (%s); the final upload step retries it", rel, e)
            return False
        with self.stats_lock:
            self.sent_files += 1
            self.sent_bytes += size
            self.unsent.discard(rel)
        return True

    def put_stream(self, rel, fileobj, content_type, metadata):
        """Stream a download into S3 in CHUNK_SIZE parts without touching the disk.
        With --local-only, write it to the local folder instead."""
        if self.s3:
            self.s3.upload_fileobj(fileobj, self.bucket, self.key(rel), Config=self.transfer,
                                   ExtraArgs={"ContentType": content_type, "Metadata": metadata})
            size = getattr(fileobj, "size", 0)
            with self.stats_lock:
                self.sent_files += 1
                self.sent_bytes += size
                self.sent_recordings += 1
                self.recording_bytes += size
            return
        path = self.p(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "wb") as f:
            while True:
                chunk = fileobj.read(CHUNK_SIZE)
                if not chunk:
                    break
                f.write(chunk)
        os.replace(tmp, path)

    def sync_up(self):
        """Upload every local file that is missing in S3 or has a different size."""
        if not self.s3:
            return 0
        self.final_check_ran = True
        remote = {}
        pag = self.s3.get_paginator("list_objects_v2")
        for page in pag.paginate(Bucket=self.bucket, Prefix=f"{self.prefix}/" if self.prefix else ""):
            for o in page.get("Contents", []):
                remote[o["Key"]] = o["Size"]
        n = 0
        for f in sorted(self.root.rglob("*")):
            if not f.is_file() or f.name.endswith(".tmp") or f.name == "run.lock":
                continue
            rel = f.relative_to(self.root).as_posix()
            if remote.get(self.key(rel)) != f.stat().st_size and self.upload(rel):
                n += 1
        return n

    def log_summary(self):
        """One line on what this run sent to S3. Returns False if files are still missing there."""
        if not self.s3:
            return True
        with self.stats_lock:
            unsent = sorted(self.unsent)
            log.info("[s3] this run uploaded %d file(s), %s, to %s (recordings: %d, %s); "
                     "%d upload attempt(s) failed", self.sent_files, human_size(self.sent_bytes),
                     self.where(""), self.sent_recordings, human_size(self.recording_bytes),
                     self.failed_uploads)
        if unsent:
            log.warning("[s3] %d file(s) are only on this machine, not in S3: %s%s. Run again with "
                        "--steps upload to send them.", len(unsent), ", ".join(unsent[:10]),
                        " ..." if len(unsent) > 10 else "")
            return False
        if self.failed_uploads and self.final_check_ran:
            log.info("[s3] the failed uploads were sent again by the final upload step; "
                     "nothing is missing in S3")
        return True


def human_size(n):
    for unit in ("bytes", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n} bytes" if unit == "bytes" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


class HashingReader:
    """Wraps the download stream: counts bytes and computes sha256 on the way to S3."""

    def __init__(self, raw):
        self.raw = raw
        self.size = 0
        self.sha = hashlib.sha256()

    def read(self, n=-1):
        if STOP.is_set():
            raise Stopped()
        b = self.raw.read(n) if n and n > 0 else self.raw.read()
        self.size += len(b)
        self.sha.update(b)
        return b


class Manifest:
    """manifests/recordings.jsonl: one line per recording, linking the call
    (call_id) and its original recording_url to the uploaded file."""
    REL = "manifests/recordings.jsonl"

    def __init__(self, store):
        self.store = store
        self.lock = threading.Lock()
        self.done = set()
        path = store.p(self.REL)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                try:
                    self.done.add(json.loads(line)["call_key"])
                except (ValueError, KeyError):
                    pass  # a line cut off by a crash: that recording is simply redone

    def has(self, k):
        with self.lock:
            return k in self.done

    def add(self, entry):
        line = json.dumps(entry, ensure_ascii=False)
        with self.lock:
            with open(self.store.p(self.REL), "a", encoding="utf-8") as f:
                f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())
            self.done.add(entry["call_key"])

    def upload(self):
        with self.lock:
            if self.store.p(self.REL).exists():
                self.store.upload(self.REL)


class Failures:
    REL = "state/failures.jsonl"

    def __init__(self, store, run_id):
        self.store, self.run_id = store, run_id
        self.lock = threading.Lock()
        self.count = 0

    def record(self, lane, item, err):
        with self.lock:
            self.count += 1
            path = self.store.p(self.REL)
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps({"run": self.run_id, "step": lane, "item": describe(item),
                                    "error": str(err)[:500], "at": now_ist().isoformat()}) + "\n")


def describe(item):
    if isinstance(item, dict):
        return f"call {call_key(item)}"
    if isinstance(item, tuple):
        if item and item[0] == "window":
            return f"calls {item[1][0]}"
        if item and item[0] == "page":
            return f"calls {item[1][0]} page {item[2]}"
        if len(item) == 2 and isinstance(item[1], dict):
            return f"phone {item[0]} contact {item[1].get('id')}"
        return " ".join(str(x) for x in item)
    return str(item)


# ---------------------------------------------------------------------------
# Lanes: a queue + worker threads for one kind of work
# ---------------------------------------------------------------------------
_END = object()


class Lane:
    def __init__(self, name, handler, workers, pacer, failures):
        self.name, self.handler, self.n_workers = name, handler, workers
        self.pacer, self.failures = pacer, failures
        self.q = queue.Queue()
        self.threads = []
        self.upstream = []
        self.finished = threading.Event()
        self.lock = threading.Lock()
        self.counts = {"done": 0, "skipped": 0, "failed": 0}
        self.fatal = None

    def count(self, k):
        with self.lock:
            self.counts[k] += 1

    def put(self, item):
        self.q.put(item)

    def start(self):
        for i in range(self.n_workers):
            t = threading.Thread(target=self._work, name=f"{self.name}-{i + 1}", daemon=True)
            t.start()
            self.threads.append(t)

    def _work(self):
        while True:
            item = self.q.get()
            try:
                if item is _END:
                    return
                result = self.handler(item)
                self.count("skipped" if result == "skipped" else "done")
            except Stopped:
                pass
            except FatalError as e:
                log.error("[%s] FATAL: %s", self.name, e)
                self.fatal = e
                STOP.set()
            except Exception as e:  # noqa: BLE001
                self.count("failed")
                self.failures.record(self.name, item, e)
                log.error("[%s] failed: %s: %s", self.name, describe(item), e,
                          exc_info=not isinstance(e, ApiError))
            finally:
                self.q.task_done()

    def finish(self):
        """Block until upstream lanes are finished and this queue is empty."""
        for up in self.upstream:
            up.finished.wait()
        self.q.join()
        for _ in self.threads:
            self.q.put(_END)
        for t in self.threads:
            t.join()
        self.finished.set()


# ---------------------------------------------------------------------------
# The export
# ---------------------------------------------------------------------------
class Exporter:
    def __init__(self, args, store, run_id):
        self.args, self.store, self.run_id = args, store, run_id
        self.book = BudgetBook(store.p("state/budget.json"))
        self.pacers = {ep: Pacer(ep, self.book) for ep in [*ENDPOINTS, "recordings"]}
        self.manifest = Manifest(store)
        self.failures = Failures(store, run_id)
        self.lanes = {}
        self.seen_lock = threading.Lock()
        self.rec_seen = set()
        self.wa_seen = set()
        self.window_lock = threading.Lock()
        self.window_left = {}
        self.status_stop = threading.Event()

    # ----- one-request snapshots: users, numbers, WhatsApp account ---------
    def snapshot(self, endpoint, rel_base, params=None):
        """Save a response (following `next` links if FreJun ever paginates it)."""
        url = API_BASE + ENDPOINTS[endpoint]
        first, n = None, 0
        while url:
            n += 1
            text, parsed = api_get(self.pacers[endpoint], url, params)
            rel = f"{rel_base}.json" if n == 1 else f"{rel_base}-page-{n:04d}.json"
            self.store.write_text(rel, text)
            first = first if first is not None else parsed
            data = parsed.get("data") if isinstance(parsed, dict) else None
            nxt = data.get("next") if isinstance(data, dict) else None
            url, params = (follow_url(nxt, url), None) if nxt else (None, None)
        log.info("[%s] saved %s (%d page(s))", endpoint, self.store.where(f"{rel_base}.json"), n)
        return first

    def run_snapshot(self, step, endpoint, rel_base):
        try:
            self.snapshot(endpoint, rel_base)
        except ApiError as e:
            self.failures.record(step, step, e)
            log.error("[%s] failed: %s", step, e)

    def wa_phone_ids(self):
        try:
            parsed = self.snapshot("wa_account", "raw/whatsapp/account")
        except ApiError as e:
            if is_no_data(e):
                log.info("[wa_account] no WhatsApp number is connected on this FreJun account "
                         "(FreJun: %s). Skipping the WhatsApp steps.", e.body[:200])
                return []
            self.failures.record("wa_account", "wa_account", e)
            log.error("[wa_account] WhatsApp account lookup failed (%s). Skipping the WhatsApp steps.", e)
            return []
        try:
            data = parsed.get("data")
            accounts = data if isinstance(data, list) else [data or {}]
            ids = [str(n["phone_number_id"]) for a in accounts for n in (a.get("phone_numbers") or [])
                   if n.get("phone_number_id")]
        except (AttributeError, TypeError, KeyError) as e:
            err = ApiError(f"unexpected wa_account response ({type(e).__name__}: {e}): "
                           f"{json.dumps(parsed)[:300]}")
            self.failures.record("wa_account", "wa_account", err)
            log.error("[wa_account] %s. Skipping the WhatsApp steps; the raw response is saved "
                      "in raw/whatsapp/account.json.", err)
            return []
        if not ids:
            log.warning("[wa_account] no WhatsApp number is connected in FreJun. Skipping the WhatsApp steps.")
        else:
            log.info("[wa_account] WhatsApp phone_number_id(s): %s", ", ".join(ids))
        return ids

    # ----- calls ------------------------------------------------------------
    def month_windows(self):
        cur = date(self.args.since.year, self.args.since.month, 1)
        while cur <= self.args.until:
            nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
            yield (f"{cur:%Y-%m}", max(cur, self.args.since), min(nxt - timedelta(days=1), self.args.until))
            cur = nxt

    @staticmethod
    def call_params(w, page):
        _, s, e = w
        return {"date": f"{s:%d/%m/%y} 00:00:00", "date_end": f"{e:%d/%m/%y} 23:59:59",
                "page": page, "page_size": PAGE_SIZE}

    def fetch_or_load(self, endpoint, rel, url, params):
        """The checkpoint: a page already on disk is never requested again."""
        if self.store.exists(rel):
            return self.store.read_json(rel)
        text, parsed = api_get(self.pacers[endpoint], url, params)
        self.store.write_text(rel, text)
        return parsed

    def do_calls(self, item):
        kind, w = item[0], item[1]
        wid = w[0]
        d = f"raw/calls/{wid}"
        url = API_BASE + ENDPOINTS["calls"]
        if kind == "window":
            if self.store.exists(f"{d}/_DONE.json"):
                return "skipped"
            if w[2] >= now_ist().date():
                self.store.remove_pages(d)   # current month changes, so always fetch it fresh
            try:
                data = page_body(self.fetch_or_load("calls", f"{d}/page-0001.json", url,
                                                    self.call_params(w, 1)), "calls")
            except ApiError as e:
                if not is_no_data(e):
                    raise
                log.info("[calls] %s: no calls (FreJun: %s)", wid, e.body[:120])
                self.window_complete(w, 0, 0, PAGE_SIZE)
                return None
            results = data["results"]
            count = int(data.get("count") or len(results))
            per_page = PAGE_SIZE
            if results and len(results) < PAGE_SIZE and count > len(results):
                per_page = len(results)      # FreJun capped the page size
            pages = max(1, math.ceil(count / per_page))
            self.queue_recordings(results)
            log.info("[calls] %s: %d calls, %d page(s) of %d", wid, count, pages, per_page)
            if pages == 1:
                self.window_complete(w, count, 1, per_page)
                return None
            with self.window_lock:
                self.window_left[wid] = [pages - 1, count, pages, per_page]
            for n in range(2, pages + 1):
                self.lanes["calls"].put(("page", w, n))
            return None
        n = item[2]
        try:
            results = page_body(self.fetch_or_load("calls", f"{d}/page-{n:04d}.json", url,
                                                   self.call_params(w, n)), "calls")["results"]
        except ApiError as e:
            if not is_no_data(e):
                raise
            log.warning("[calls] %s page %d: FreJun says no calls (%s), although page 1 "
                        "counted more; continuing", wid, n, e.body[:120])
            results = []
        self.queue_recordings(results)
        with self.window_lock:
            st = self.window_left[wid]
            st[0] -= 1
            last = st[0] == 0
        if last:
            self.window_complete(w, *st[1:])
        return None

    def window_complete(self, w, count, pages, per_page):
        wid, s, e = w
        if e >= now_ist().date():
            log.info("[calls] %s includes today, so it is not marked complete; "
                     "the next run fetches it again", wid)
            return
        self.store.write_json(f"raw/calls/{wid}/_DONE.json", {
            "window": wid, "from": str(s), "to": str(e), "count": count, "pages": pages,
            "page_size": per_page, "completed_at": now_ist().isoformat()})

    # ----- recordings ---------------------------------------------------------
    def queue_recordings(self, results):
        lane = self.lanes.get("recordings")
        if not lane:
            return
        for rec in results:
            if not isinstance(rec, dict) or not rec.get("recording_url"):
                continue
            k = call_key(rec)
            with self.seen_lock:
                if k in self.rec_seen:
                    continue
                self.rec_seen.add(k)
            if not self.manifest.has(k):
                lane.put(rec)

    def scan_saved_calls(self):
        """Queue recordings from call pages already on disk (earlier runs, or
        when only the recordings step is run)."""
        n = 0
        for f in sorted(self.store.p("raw/calls").glob("*/page-*.json")):
            try:
                results = page_body(json.loads(f.read_text(encoding="utf-8")), "calls")["results"]
            except (OSError, ValueError, ApiError):
                continue
            self.queue_recordings(results)
            n += 1
        log.info("[recordings] checked %d saved call page(s) for recordings not yet uploaded", n)

    def refresh_call(self, rec):
        """Get the call again by call_id, for a fresh recording link."""
        try:
            _, parsed = api_get(self.pacers["calls"], API_BASE + ENDPOINTS["calls"],
                                {"call_id": rec["call_id"]})
            res = page_body(parsed, "calls")["results"]
            return res[0] if res else None
        except ApiError as e:
            log.warning("[recordings] could not refresh the link for %s: %s", call_key(rec), e)
            return None

    def manifest_entry(self, rec, url, status, http_status, ctype, listed_url):
        return {"call_key": call_key(rec), "call_id": rec.get("call_id"), "id": rec.get("id"),
                "status": status, "recording_url": listed_url, "downloaded_from": url,
                "source_filename": url_filename(listed_url), "content_type": ctype,
                "http_status": http_status, "call_start_time": rec.get("call_start_time"),
                "at": now_ist().isoformat()}

    def do_recording(self, rec, refreshed=False, listed_url=None):
        if STOP.is_set():
            raise Stopped()
        k = call_key(rec)
        if self.manifest.has(k):
            return "skipped"
        url = rec["recording_url"]
        listed_url = listed_url or url
        attempt = 0
        while True:
            on_frejun = is_frejun_host(url)
            headers = {"Authorization": f"Api-Key {API_KEY}"} if on_frejun else {}
            if on_frejun:
                self.pacers["recordings"].acquire()
            try:
                r = file_session().get(url, headers=headers, stream=True, timeout=(10, 120))
            except requests.RequestException as e:
                attempt += 1
                if attempt > MAX_RETRIES:
                    raise ApiError(f"download failed after {MAX_RETRIES} retries: {e}")
                retry_wait(attempt, f"[recordings] {k}: {e}")
                continue
            with r:
                st = r.status_code
                ctype = (r.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                if st == 429 and on_frejun:
                    body = r.text[:200]
                    if "day" in body.lower():
                        self.pacers["recordings"].on_day_limit(body)
                    else:
                        self.pacers["recordings"].on_minute_limit(body)
                    continue
                if st == 429 or st >= 500:
                    attempt += 1
                    if attempt > MAX_RETRIES:
                        raise ApiError(f"HTTP {st} after {MAX_RETRIES} retries", st)
                    retry_wait(attempt, f"[recordings] {k}: HTTP {st}")
                    continue
                if st in (400, 401, 403) and not refreshed and rec.get("call_id") and urlparse(url).query:
                    fresh = self.refresh_call(rec)
                    if fresh and fresh.get("recording_url") and fresh["recording_url"] != url:
                        log.info("[recordings] %s: link had expired, got a fresh one", k)
                        return self.do_recording(fresh, refreshed=True, listed_url=listed_url)
                if st != 200:
                    status = {401: "needs_auth", 403: "needs_auth", 404: "not_found", 410: "not_found"}.get(st)
                    if status is None:
                        raise ApiError(f"HTTP {st} downloading the recording", st)
                    self.manifest.add(self.manifest_entry(rec, url, status, st, ctype, listed_url))
                    log.warning("[recordings] %s: HTTP %d, recorded as %s", k, st, status)
                    return None
                if ctype.startswith("text/") or ctype in ("application/json", "application/xml"):
                    self.manifest.add(self.manifest_entry(rec, url, "not_audio", st, ctype, listed_url))
                    log.warning("[recordings] %s: the URL returned %s, not audio (a login page?)", k, ctype)
                    return None
                rel = f"recordings/{safe_name(k)}{ext_for(ctype, url)}"
                r.raw.decode_content = True
                reader = HashingReader(r.raw)
                meta = {"call-key": meta_value(k), "source-url": meta_value(strip_query(listed_url)),
                        "source-filename": meta_value(url_filename(listed_url))}
                try:
                    self.store.put_stream(rel, reader, ctype or "application/octet-stream", meta)
                except Stopped:
                    raise
                except Exception as e:  # noqa: BLE001
                    if s3_fatal(e):
                        raise FatalError(f"S3 upload failed: {e}")
                    attempt += 1
                    if attempt > MAX_RETRIES:
                        raise ApiError(f"transfer failed after {MAX_RETRIES} retries: {e}")
                    retry_wait(attempt, f"[recordings] {k}: transfer failed: {e}")
                    continue
                entry = self.manifest_entry(rec, url, "uploaded", st, ctype, listed_url)
                entry.update(file=self.store.where(rel), key=rel, bytes=reader.size,
                             sha256=reader.sha.hexdigest())
                self.manifest.add(entry)
                log.info("[recordings] %s -> %s (%.1f MB)", k, rel, reader.size / 1e6)
                return None

    # ----- analytics ----------------------------------------------------------
    def do_analytics(self, item):
        url = API_BASE + ENDPOINTS["analytics"]
        if item[0] == "month":
            # FreJun rejects ranges over one month ("Date range should not exceed
            # 1 month"), so totals are fetched per calendar month.
            wid, s, e = item[1]
            rel = f"raw/analytics/monthly/{wid}.json"
            if e < now_ist().date() and self.store.exists(rel):
                return "skipped"
            text, _ = api_get(self.pacers["analytics"], url,
                              {"date_start": f"{s:%Y-%m-%d}", "date_end": f"{e:%Y-%m-%d}"})
            self.store.write_text(rel, text)
            return None
        day = item[1]
        rel = f"raw/analytics/daily/{day:%Y-%m-%d}.json"
        if day < now_ist().date() and self.store.exists(rel):
            return "skipped"   # past days don't change; today is always fetched again
        text, _ = api_get(self.pacers["analytics"], url,
                          {"date_start": f"{day:%Y-%m-%d}", "date_end": f"{day:%Y-%m-%d}"})
        self.store.write_text(rel, text)
        return None

    # ----- WhatsApp -------------------------------------------------------------
    def follow_pages(self, endpoint, rel_dir, params, on_page):
        url, n, total = API_BASE + ENDPOINTS[endpoint], 0, 0
        while url:
            n += 1
            try:
                text, parsed = api_get(self.pacers[endpoint], url, params)
            except ApiError as e:
                if n == 1 and is_no_data(e):
                    return 0, 0      # FreJun's way of saying "empty"
                raise
            data = page_body(parsed, endpoint)
            self.store.write_text(f"{rel_dir}/page-{n:04d}.json", text)
            on_page(data["results"])
            total += len(data["results"])
            nxt = data.get("next")
            new_url = follow_url(nxt, url) if nxt else None
            if new_url == url or n >= 100_000:
                raise ApiError(f"pagination did not advance at page {n}")
            url, params = new_url, None
        return n, total

    def queue_wa_messages(self, pid, contacts):
        lane = self.lanes.get("wa_messages")
        if not lane:
            return
        for c in contacts:
            if not isinstance(c, dict) or c.get("id") is None:
                continue
            with self.seen_lock:
                if (pid, c["id"]) in self.wa_seen:
                    continue
                self.wa_seen.add((pid, c["id"]))
            lane.put((pid, c))

    def queue_wa_from_disk(self, pid):
        d = self.store.p(f"raw/whatsapp/{safe_name(pid)}/contacts")
        for f in sorted(d.glob("page-*.json")):
            try:
                self.queue_wa_messages(pid, page_body(json.loads(f.read_text(encoding="utf-8")),
                                                      "contacts")["results"])
            except (OSError, ValueError, ApiError):
                continue

    def export_wa_templates(self):
        """All WhatsApp message templates (name, status, category, language,
        components). Small and changeable, so fetched fresh on every run."""
        d = "raw/whatsapp/templates"
        try:
            self.store.remove_pages(d)
            pages, total = self.follow_pages("wa_templates", d, {}, lambda res: None)
        except ApiError as e:
            self.failures.record("wa_templates", "wa_templates", e)
            log.error("[wa_templates] failed: %s", e)
            return
        log.info("[wa_templates] %d template(s) in %d page(s)", total, pages)

    def do_wa_contacts(self, pid):
        d = f"raw/whatsapp/{safe_name(pid)}/contacts"
        if self.store.exists(f"{d}/_DONE.json"):
            self.queue_wa_from_disk(pid)
            return "skipped"
        self.store.remove_pages(d)
        pages, total = self.follow_pages("wa_contacts", d, {"phone_number_id": pid},
                                         lambda res: self.queue_wa_messages(pid, res))
        self.store.write_json(f"{d}/_DONE.json", {"phone_number_id": pid, "pages": pages,
                                                  "contacts": total, "completed_at": now_ist().isoformat()})
        log.info("[wa_contacts] %s: %d contacts in %d page(s)", pid, total, pages)
        return None

    def do_wa_messages(self, item):
        pid, c = item
        cid = c["id"]
        d = f"raw/whatsapp/{safe_name(pid)}/messages/{safe_name(cid)}"
        latest = (c.get("latest_message") or {}).get("datetime")
        marker = f"{d}/_DONE.json"
        if self.store.exists(marker):
            prev = self.store.read_json(marker).get("latest_message_datetime")
            if latest is None or prev == latest:
                return "skipped"   # no new message since it was exported
        self.store.remove_pages(d)
        pages, total = self.follow_pages("wa_messages", d, {"contact_id": cid, "phone_number_id": pid},
                                         lambda res: None)
        self.store.write_json(marker, {"phone_number_id": pid, "contact_id": cid,
                                       "latest_message_datetime": latest, "pages": pages,
                                       "messages": total, "completed_at": now_ist().isoformat()})
        return None

    # ----- status ---------------------------------------------------------------
    def log_status(self):
        for name, lane in self.lanes.items():
            c = lane.counts
            if lane.pacer:
                budget = f"today {self.book.used(lane.pacer.endpoint)}/{DAY_BUDGET} requests"
                state = lane.pacer.state()
            else:
                budget, state = "not an API limit", "running"
            if lane.finished.is_set():
                state = "stopped" if STOP.is_set() else "finished"
            log.info("[status] %-11s done=%-6d skipped=%-6d failed=%-4d queued=%-6d | %s | %s",
                     name, c["done"], c["skipped"], c["failed"], lane.q.qsize(), budget, state)

    def status_loop(self):
        last_upload = time.monotonic()
        while not self.status_stop.wait(STATUS_EVERY_S):
            self.log_status()
            if time.monotonic() - last_upload > 300:
                last_upload = time.monotonic()
                self.book.flush()
                try:
                    self.manifest.upload()
                except FatalError as e:
                    log.error("%s", e)

    # ----- orchestration --------------------------------------------------------
    def run(self, steps):
        self.store.write_json("state/last-run.json", {
            "run": self.run_id, "steps": sorted(steps), "since": str(self.args.since),
            "until": str(self.args.until), "started_at": now_ist().isoformat(), "finished_at": None})

        if "users" in steps:
            self.run_snapshot("users", "users", "raw/users")
        if "numbers" in steps:
            self.run_snapshot("numbers", "numbers", "raw/numbers")
        if "wa_templates" in steps:
            # FreJun answers this even when no WhatsApp number is connected
            self.export_wa_templates()
        pids = self.wa_phone_ids() if steps & {"wa_contacts", "wa_messages"} else []

        def lane(name, handler, workers, endpoint):
            self.lanes[name] = Lane(name, handler, workers,
                                    self.pacers[endpoint] if endpoint else None, self.failures)

        if "calls" in steps:
            lane("calls", self.do_calls, API_WORKERS, "calls")
        if "recordings" in steps:
            lane("recordings", self.do_recording, RECORDING_WORKERS, "recordings")
        if "analytics" in steps:
            lane("analytics", self.do_analytics, API_WORKERS, "analytics")
        if pids and "wa_contacts" in steps:
            lane("wa_contacts", self.do_wa_contacts, max(1, min(API_WORKERS, len(pids))), "wa_contacts")
        if pids and "wa_messages" in steps:
            lane("wa_messages", self.do_wa_messages, API_WORKERS, "wa_messages")
        if "recordings" in self.lanes and "calls" in self.lanes:
            self.lanes["recordings"].upstream.append(self.lanes["calls"])
        if "wa_messages" in self.lanes and "wa_contacts" in self.lanes:
            self.lanes["wa_messages"].upstream.append(self.lanes["wa_contacts"])

        for ln in self.lanes.values():
            ln.start()
        log.info("running in parallel: %s",
                 ", ".join(f"{n} ({len(ln.threads)} threads)" for n, ln in self.lanes.items()) or "nothing")
        status = threading.Thread(target=self.status_loop, name="status", daemon=True)
        status.start()

        if "calls" in self.lanes:
            for w in self.month_windows():
                self.lanes["calls"].put(("window", w))
        if "analytics" in self.lanes:
            for w in self.month_windows():
                self.lanes["analytics"].put(("month", w))
            d = self.args.since
            while d <= self.args.until:
                self.lanes["analytics"].put(("day", d))
                d += timedelta(days=1)
        if "wa_contacts" in self.lanes:
            for pid in pids:
                self.lanes["wa_contacts"].put(pid)
        elif "wa_messages" in self.lanes:
            for pid in pids:
                self.queue_wa_from_disk(pid)
        if "recordings" in self.lanes:
            self.scan_saved_calls()

        for name in ("calls", "analytics", "wa_contacts", "recordings", "wa_messages"):
            if name in self.lanes:
                self.lanes[name].finish()
                if not STOP.is_set():
                    log.info("[%s] step finished", name)
        self.status_stop.set()
        self.log_status()

        fatal = next((ln.fatal for ln in self.lanes.values() if ln.fatal), None)
        if fatal:
            raise fatal
        self.book.flush()
        self.manifest.upload()
        if "upload" in steps and self.store.s3:
            n = self.store.sync_up()
            log.info("[upload] %d local file(s) uploaded that were missing in S3", n)
        last = self.store.read_json("state/last-run.json")
        last.update(finished_at=now_ist().isoformat(), stopped_early=STOP.is_set(),
                    failures=self.failures.count)
        self.store.write_json("state/last-run.json", last)


# ---------------------------------------------------------------------------
def setup_logging(log_dir, run_id):
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"export-{run_id}.log"
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(threadName)-14s %(message)s")
    for h in (logging.FileHandler(path, encoding="utf-8"), logging.StreamHandler(sys.stdout)):
        h.setFormatter(fmt)
        log.addHandler(h)
    log.setLevel(logging.INFO)
    for noisy in ("botocore", "boto3", "urllib3", "s3transfer"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return path


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Export all FreJun Dialer data to S3. See README.md.")
    ap.add_argument("--steps", default="all",
                    help=f"comma-separated steps to run: {','.join(STEPS)} (default: all)")
    ap.add_argument("--since", type=date.fromisoformat, default=date(2020, 1, 1),
                    help="first day to export, YYYY-MM-DD (default: 2020-01-01)")
    ap.add_argument("--until", type=date.fromisoformat, default=None,
                    help="last day to export, YYYY-MM-DD (default: today, IST)")
    ap.add_argument("--out", default="./export-data",
                    help="local folder for raw data, progress and logs (default: ./export-data)")
    ap.add_argument("--local-only", action="store_true", help="do not upload to S3 (for a trial run)")
    args = ap.parse_args(argv)
    args.until = args.until or now_ist().date()
    if args.since > args.until:
        ap.error("--since is after --until")
    if args.steps == "all":
        args.steps = set(STEPS)
    else:
        args.steps = {s.strip() for s in args.steps.split(",") if s.strip()}
        bad = args.steps - set(STEPS)
        if bad:
            ap.error(f"unknown step(s): {', '.join(sorted(bad))}. Valid: {', '.join(STEPS)}")
    return args


def load_dotenv(*paths):
    """Minimal .env reader (no extra dependency): KEY=VALUE lines, # comments,
    optional quotes and `export`. Variables already in the environment win."""
    loaded = []
    for path in paths:
        path = Path(path)
        if not path.is_file() or path in loaded:
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            if k.startswith("export "):
                k = k[7:].strip()
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
                v = v[1:-1]
            else:
                v = v.split(" #", 1)[0].strip()
            if k and k not in os.environ:
                os.environ[k] = v
        loaded.append(path)
    return loaded


def main(argv=None):
    global API_KEY
    args = parse_args(argv)
    env_files = load_dotenv(Path.cwd() / ".env", Path(__file__).resolve().parent / ".env")
    API_KEY = os.environ.get("FREJUN_API_KEY", "").strip()
    if not API_KEY:
        sys.exit("FREJUN_API_KEY is not set. Add it to .env (see .env.example) or export it.")
    bucket = prefix = region = None
    if not args.local_only:
        s3_uri = os.environ.get("S3_URI", "").strip()
        if not s3_uri:
            sys.exit("S3_URI is not set. Add it to .env (see .env.example), "
                     "or use --local-only for a trial run.")
        try:
            bucket, prefix, region = parse_s3_uri(s3_uri)
        except ValueError as e:
            sys.exit(f"S3_URI is not valid: {e}")
        # everything goes into one folder inside S3_URI, so the export never
        # mixes with whatever else is already in the bucket or folder
        prefix = f"{prefix}/{EXPORT_FOLDER}" if prefix else EXPORT_FOLDER

    root = Path(args.out).resolve()
    root.mkdir(parents=True, exist_ok=True)
    lock_file = open(root / "run.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"another export is already running on {root}. Run only one at a time: "
                 "both would draw on the same FreJun limits.")

    run_id = now_ist().strftime("%Y%m%d-%H%M%S")
    log_path = setup_logging(root / "logs", run_id)
    # a crash inside a background thread also goes to the log file, not only the terminal
    threading.excepthook = lambda a: log.error(
        "thread %s crashed", a.thread.name if a.thread else "?",
        exc_info=(a.exc_type, a.exc_value, a.exc_traceback))
    store = Store(root, bucket, prefix, region)
    if env_files:
        log.info("settings read from %s", ", ".join(str(p) for p in env_files))
    log.info("FreJun export %s | steps: %s | %s to %s | data: %s | log: %s", run_id,
             ",".join(s for s in STEPS if s in args.steps), args.since, args.until,
             f"{store.where('')}" if store.s3 else root, log_path)
    log.info("pacing: %d requests/min per endpoint (FreJun limit %d), %d/day per endpoint "
             "(FreJun limit %d), %d threads per endpoint, %d recording downloads in parallel",
             PACE_PER_MIN, LIMIT_PER_MIN, DAY_BUDGET, LIMIT_PER_DAY, API_WORKERS, RECORDING_WORKERS)

    def on_signal(signum, _frame):
        if STOP.is_set():
            log.error("second stop signal: exiting immediately")
            os._exit(130)
        log.warning("stop requested: finishing in-flight requests and saving progress "
                    "(send again to exit immediately)")
        STOP.set()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    exporter = Exporter(args, store, run_id)
    code = 0
    try:
        exporter.run(args.steps)
    except FatalError as e:
        log.error("FATAL: %s", e)
        code = 2
    except Exception:  # noqa: BLE001 - an unexpected bug must still reach the log file
        STOP.set()
        log.exception("FATAL: the export crashed unexpectedly. Progress so far is saved; "
                      "fix the cause and run the same command again to continue.")
        code = 2
    finally:
        exporter.book.flush()
    s3_complete = store.log_summary()
    if code == 0 and STOP.is_set():
        log.warning("stopped before finishing. Run the same command again to continue.")
        code = 130
    elif code == 0 and exporter.failures.count:
        log.warning("finished with %d failed item(s), listed in state/failures.jsonl. "
                    "Run the same command again to retry them.", exporter.failures.count)
        code = 1
    elif code == 0 and not s3_complete:
        log.warning("finished, but some files did not reach S3 (listed above)")
        code = 1
    elif code == 0:
        log.info("finished: everything exported")
    if store.s3:
        # The log can't record its own upload, so a failure is reported on screen
        # (and in the local copy of the log).
        try:
            sent = store.upload(f"logs/{log_path.name}")
        except FatalError as e:
            log.warning("%s", e)
            sent = False
        if sent:
            print(f"log uploaded to {store.where(f'logs/{log_path.name}')}", file=sys.stderr)
        else:
            log.error("could not upload this log to S3; it is only at %s", log_path)
            code = code or 1
    return code


if __name__ == "__main__":
    sys.exit(main())
