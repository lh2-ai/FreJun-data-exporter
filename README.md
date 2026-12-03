# FreJun data exporter

Exports everything from a FreJun Dialer account to S3:

| Step | What | FreJun endpoint |
|---|---|---|
| `users` | All users, their roles, licences and assigned numbers | `GET /api/v2/integrations/users/` |
| `numbers` | All virtual numbers | `GET /api/v2/integrations/retrieve-virtual-numbers/` |
| `calls` | Every call log, including transcript, AI insights and `recording_url` | `GET /api/v2/integrations/calls/` |
| `recordings` | The audio file (WAV) behind every `recording_url` | `GET /api/v1/core/call-recordings/<id>?signature=…` (the link in each call log) |
| `analytics` | Per-user totals for each day and for each month | `GET /api/v2/integrations/call-analytics/` |
| `wa_templates` | All WhatsApp message templates: name, status, category, language and body text with `{{1}}` placeholders | `GET /api/v1/whatsapp/templates/` |
| `wa_contacts` | Everyone who messaged or was messaged on WhatsApp | `GET /api/v1/whatsapp/get-whatsapp-users/` |
| `wa_messages` | The full chat with each contact | `GET /api/v1/whatsapp/send-whatsapp-message/` |
| `upload` | Final check that every local file is in S3 | |

API responses are saved **exactly as FreJun returns them** (one JSON file per page), with no fields changed. Recordings are streamed from their URL straight into S3, in 8 MB parts, without touching the disk.

## Setup

### 1. Get the code and install

Needs Python 3.9 or newer.

```bash
git clone https://github.com/lh2-ai/FreJun-data-exporter.git
```
```bash
cd FreJun-data-exporter
```
```bash
pip3 install --user -r requirements.txt
```

On a fresh EC2 instance, install pip and tmux first: `sudo dnf install -y python3-pip tmux` on Amazon Linux 2023, or `sudo apt install -y python3-pip tmux` on Ubuntu.

### 2. Fill in `.env`

```bash
cp .env.example .env
```

Open `.env` and fill in the two values:

| Variable | What to put | Where to get it |
|---|---|---|
| `FREJUN_API_KEY` | Your FreJun API key | FreJun → **Settings → Developer → API Key → Create**. Have an **Owner or Admin** create it: the key acts as the person who created it, and an admin's key should be able to see every user's calls and chats. |
| `S3_URI` | Where to upload | A bucket (`s3://my-bucket`), a folder in a bucket (`s3://my-bucket/exports`), or an access point ARN with an optional folder (`s3://arn:aws:s3:ap-south-1:123456789012:accesspoint/my-ap`). The script always creates a **`frejun/`** folder inside it and puts everything there, e.g. `s3://my-bucket/exports/frejun/...`. |

`.env` holds secrets. It is listed in `.gitignore`, so git never commits it. The script reads `.env` from the folder you run it in, or from the script's own folder. A variable that is already set in your shell overrides the value in `.env`.

### 3. Give the machine S3 access

`S3_URI` only says **where** to upload. AWS also needs to know **who** is uploading, and that comes from AWS credentials on the machine, not from the URI. The script never reads AWS keys itself: boto3 picks up the machine's credentials in its [normal lookup order](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html). Nothing for AWS goes into the repo.

The identity that uploads needs these permissions on the bucket or access point:

| Action | Why |
|---|---|
| `s3:PutObject` | upload files, including recordings |
| `s3:AbortMultipartUpload` | clean up a recording upload that fails halfway (recordings go up in 8 MB parts) |
| `s3:ListBucket` | the final `upload` step checks what is already in S3 |
| `s3:DeleteObject` | remove pages left by an unfinished earlier attempt |

If the bucket is encrypted with a KMS key (SSE-KMS), the identity also needs `kms:GenerateDataKey` on that key.

#### On EC2: attach an IAM role (recommended, no access keys)

1. **Create the role.** AWS console → **IAM → Roles → Create role** → trusted entity **AWS service**, use case **EC2**. Skip the managed policies and give it a name, for example `frejun-exporter`.
2. **Give the role the S3 permissions.** Open the role → **Add permissions → Create inline policy → JSON**, and paste the policy for your `S3_URI`.

   For an access point (`s3://arn:aws:s3:<region>:<account-id>:accesspoint/<name>/...`):

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:<region>:<account-id>:accesspoint/<name>"
       },
       {
         "Effect": "Allow",
         "Action": ["s3:PutObject", "s3:AbortMultipartUpload", "s3:DeleteObject"],
         "Resource": "arn:aws:s3:<region>:<account-id>:accesspoint/<name>/object/*"
       }
     ]
   }
   ```

   For a plain bucket (`s3://<bucket>/...`), use `arn:aws:s3:::<bucket>` for `s3:ListBucket` and `arn:aws:s3:::<bucket>/*` for the other three.
3. **Attach the role to the instance.** **EC2 → Instances →** select the instance **→ Actions → Security → Modify IAM role**, choose the role, **Update IAM role**. It takes effect within a minute; no restart needed.
4. **If you use an access point, two more policies must allow it.** An access point only lets through what both its own policy and the bucket's policy allow.
   - **Access point policy** (S3 → **Access Points** → your access point → **Permissions**): allow the role. Adding it is the safe choice; it is required when the role is in a different AWS account from the access point.

     ```json
     {
       "Version": "2012-10-17",
       "Statement": [{
         "Effect": "Allow",
         "Principal": {"AWS": "arn:aws:iam::<account-id>:role/frejun-exporter"},
         "Action": ["s3:ListBucket", "s3:PutObject", "s3:AbortMultipartUpload", "s3:DeleteObject"],
         "Resource": [
           "arn:aws:s3:<region>:<account-id>:accesspoint/<name>",
           "arn:aws:s3:<region>:<account-id>:accesspoint/<name>/object/*"
         ]
       }]
     }
     ```
   - **Bucket policy** (S3 → the bucket behind the access point → **Permissions → Bucket policy**): delegate access to the account's access points. Many accounts already have this.

     ```json
     {
       "Effect": "Allow",
       "Principal": {"AWS": "*"},
       "Action": "*",
       "Resource": ["arn:aws:s3:::<bucket>", "arn:aws:s3:::<bucket>/*"],
       "Condition": {"StringEquals": {"s3:DataAccessPointAccount": "<account-id>"}}
     }
     ```
5. **Check it from the instance** before the real run:

   ```bash
   aws sts get-caller-identity
   ```

   The `Arn` should end in `assumed-role/frejun-exporter/i-...`. Then try a test upload to your `S3_URI` (the AWS CLI takes the same access point ARN):

   ```bash
   echo ok > /tmp/frejun-s3-test.txt && aws s3 cp /tmp/frejun-s3-test.txt "<your S3_URI>/_s3-test.txt"
   ```

   `upload: ... to s3://...` means the machine can write. `AccessDenied` means one of the policies above is missing an action. Delete the test file afterwards, or leave it: the exporter ignores it.

The instance can be in any region: the script takes the region from the access point ARN. boto3 reads the role through the instance metadata service, and IMDSv2 works. Only when the script runs inside a Docker container on the instance does the metadata hop limit need to be 2 instead of 1.

#### Without a role: access keys

Use this only where a role isn't possible, for example on a laptop or a machine outside AWS. Create an access key for an IAM user that has the same permissions, then either:

- run `aws configure` on the machine and paste the key there (stored in `~/.aws/credentials`), or
- add it to `.env`, which git never commits:

  ```bash
  AWS_ACCESS_KEY_ID=...
  AWS_SECRET_ACCESS_KEY=...
  ```

If the machine already has a named profile with access, put `AWS_PROFILE=<profile name>` in `.env` instead. The script loads `.env` before it connects to S3, so these are picked up. On EC2, an attached role is safer than keys: its credentials rotate on their own and there is nothing to leak.

### 4. Trial run, without uploading

```bash
python3 frejun_data_exporter.py --since 2026-11-01 --local-only --out ./trial
```

This exports one month into `./trial` and uploads nothing. Then go through [Check these on the first real run](#check-these-on-the-first-real-run).

### 5. Full run

```bash
tmux new -s frejun
```
```bash
python3 frejun_data_exporter.py --since 2020-01-01
```

To leave it running, detach with `Ctrl+B` then `D`. To get back to it, run `tmux attach -t frejun`. A full run can take days with many WhatsApp contacts or calls (see [How long it takes](#how-long-it-takes)), so always start it inside tmux.

| Option | Default | Meaning |
|---|---|---|
| `--since YYYY-MM-DD` | 2020-01-01 | First day to export. Set it to when your account started. |
| `--until YYYY-MM-DD` | today (IST) | Last day to export |
| `--steps a,b,c` | all | Run only these steps (see the table above) |
| `--out DIR` | `./export-data` | Local folder for raw data, progress and logs |
| `--local-only` | off | Don't upload to S3. Use it for a trial run. |

## Rate limits

### What FreJun documents

From FreJun's [Rate Limiting](https://frejun.com/docs/dialer/getting-started/rate-limiting/) page:

| Limit | Value | Scope |
|---|---|---|
| Per minute | **200 requests** | per organisation, applied **per endpoint** |
| Per day | **10,000 requests** | per organisation, applied **per endpoint** |

- **Going over:** FreJun returns HTTP `429` with the message `Too many requests (org per minute limit reached)` or `Too many requests (org per day limit reached)`.
- **Not documented:** a `Retry-After` header, and what time the daily count resets.
- **WhatsApp:** the WhatsApp API (`/api/v1/whatsapp/...`) "uses the same setup and authorization flow as the core APIs" ([WhatsApp authorization](https://frejun.com/docs/dialer/whatsapp/authorization/)). The rate-limit page doesn't say whether the limits also apply to it, so the script assumes they do.

Three consequences:
- **Endpoints don't share a limit.** Call logs, analytics, WhatsApp contacts and WhatsApp messages each have their own 200/min and 10,000/day, so they can safely run at the same time.
- **The whole organisation shares each limit.** Any other tool on your FreJun account calling the same endpoint (a CRM sync, a webhook handler) uses up the same allowance.
- **WhatsApp messages is the bottleneck.** FreJun has no "all messages" endpoint, so it's at least one request per contact: about 9,800 contacts a day at most.

### How the script stays under them

The limits are fixed in the code, not settings:

- **Each endpoint is its own lane.** calls, analytics, WhatsApp contacts and WhatsApp messages all run at the same time, each with its own limit. Users, numbers and the WhatsApp account are one request each and run first. Recordings are downloaded from each call's `recording_url` in a lane of their own.
- **Requests are evenly spaced.** Each endpoint sends one request every 0.316 s (190 per minute, 5% under the limit), never in bursts. So no 60-second window can ever hold more than 190, however FreJun counts its minute.
- **Threads per endpoint are calculated from that rate**: `ceil(190/60 × 2 s maximum response time) + 1 = 8`. Extra threads just wait for their turn, so the limit holds even if FreJun responds slowly.
- **Daily budget:** each endpoint stops at **9,800 requests a day**, leaving 200 spare for other tools on the account. The count is kept in `state/budget.json`, so restarts on the same day know what's left. When an endpoint reaches it, only that endpoint pauses until 00:01 IST. The other endpoints keep going.
- **If FreJun still returns 429** (for example, another tool is using the API):
  - *per-minute*: that endpoint pauses 60 s, then runs at 80% speed for 10 minutes
  - *per-day*: that endpoint pauses until 00:01 IST. If FreJun still refuses after midnight, it tries again every hour.
- **Network errors and 5xx responses** retry 5 times with increasing waits. After that, the item is logged as failed and the next run retries it.
- **Recordings are paced like an endpoint.** Real recording links point at FreJun's API host (`api.frejun.com/api/v1/core/call-recordings/…`). FreJun doesn't say whether these downloads count against its limits, so the script assumes they do: 190 per minute and 9,800 per day, with the same 429 handling. 10 downloads run in parallel so large files don't slow the pace. Links on any other host (for example S3) wouldn't be paced.

Run only **one copy at a time**. A second copy on the same folder refuses to start. Two copies on different machines would both spend the same FreJun limits.

## How long it takes

Requests needed, at 190 per minute and 9,800 per day for each endpoint, with all endpoints running in parallel:

| Data | Requests |
|---|---|
| Call logs | about 1 per month in the range, plus calls ÷ 100 (or ÷ whatever page size FreJun allows) |
| Analytics | 1 per day plus 1 per month in the range (2020 to today is about 2,600) |
| WhatsApp templates | templates ÷ page size (usually 1) |
| WhatsApp contacts | contacts ÷ page size |
| WhatsApp messages | **at least 1 per contact**, plus 1 for each extra page of a long chat |
| Recordings | 1 per answered call, so up to about 9,800 recordings a day |

**WhatsApp messages is the slow part.** Each contact costs at least one request, so up to about 9,800 contacts can be exported per day. 30,000 contacts take about 3–4 days, and the script pauses and resumes by itself each day.

## Restarting

**Re-run the same command.** It continues where it stopped, whether that was Ctrl+C, a crash, a reboot or a daily-limit pause. Progress is kept as plain files in the output folder; there's no database:

| What | Counts as done when | On restart |
|---|---|---|
| Call pages | `raw/calls/<YYYY-MM>/page-NNNN.json` exists | only missing pages are requested |
| A month of calls | `raw/calls/<YYYY-MM>/_DONE.json` exists | skipped |
| Current month | never marked done | fetched fresh on every run |
| Recordings | a line for the call in `manifests/recordings.jsonl` | skipped |
| Analytics | `raw/analytics/daily/<date>.json` or `monthly/<YYYY-MM>.json` exists | skipped (today and the current month are always fetched again) |
| WhatsApp templates | never marked done | fetched fresh on every run (one or two requests) |
| WhatsApp contacts | `raw/whatsapp/<phone_number_id>/contacts/_DONE.json` exists | read from disk |
| A contact's chat | its `messages/<contact_id>/_DONE.json` holds the same latest-message time as the contact list | skipped. A contact with newer messages is fetched again. |

A chat or month that was cut off partway is fetched again from its start.

**Run a single step** with `--steps`. For example, to retry only the recordings using the call pages already saved:

```bash
python3 frejun_data_exporter.py --since 2020-01-01 --steps recordings
```

**Redo a step from scratch** by deleting its folder (or marker files) under `export-data/`, then re-running. Examples:
- `rm -r export-data/raw/whatsapp/*/contacts` to re-list contacts. Chats with no new messages are still skipped, so this is a cheap way to pick up new WhatsApp activity.
- `rm export-data/raw/calls/2025-*/_DONE.json` to re-check 2025's calls.

**Moving to a new machine:** copy the folder back down from S3 first, leaving out recordings, which only live in S3:

```bash
aws s3 sync "<your S3_URI>/frejun" ./export-data --exclude "recordings/*"
```

The AWS CLI accepts the same `s3://...` value as `S3_URI`, including an access point ARN. Then copy `.env` across and run the same command. The daily budget count in `state/budget.json` comes back with it.

## What ends up in S3

Everything goes into a `frejun/` folder inside `S3_URI`. The script creates the folder; nothing outside it is touched:

```
<S3_URI>/frejun/
  raw/users.json
  raw/numbers.json
  raw/whatsapp/account.json
  raw/whatsapp/templates/page-0001.json ...          message templates, raw
  raw/calls/<YYYY-MM>/page-0001.json ...            call logs, raw
  raw/analytics/daily/<YYYY-MM-DD>.json ...         per-user totals per day
  raw/analytics/monthly/<YYYY-MM>.json ...          per-user totals per month
  raw/whatsapp/<phone_number_id>/contacts/page-0001.json ...
  raw/whatsapp/<phone_number_id>/messages/<contact_id>/page-0001.json ...
  recordings/<call_id>.mp3 ...
  manifests/recordings.jsonl
  state/    budget.json, last-run.json, failures.jsonl, _DONE markers sit next to the data
  logs/export-<run>.log
```

### Linking a recording to its call

- **File name:** each recording is saved as `recordings/<call_id>.<ext>`. The `call_id` is in every call log record. The full `recording_url` isn't used as the name, because it contains `/` and `?`, and a signed URL changes each time it's fetched.
- **S3 metadata:** each recording keeps `call-key`, `source-url` (the recording URL without its query string) and `source-filename` (the file name from the URL).
- **`manifests/recordings.jsonl`:** one line per call that has a recording. Look it up by `call_id` or by `recording_url`:

```json
{"call_key": "abc123", "call_id": "abc123", "id": 4512, "status": "uploaded",
 "recording_url": "<exactly as in the call log>", "downloaded_from": "<URL actually used>",
 "source_filename": "abc123.mp3", "key": "recordings/abc123.mp3",
 "file": "s3://bucket/frejun/recordings/abc123.mp3", "bytes": 1048576,
 "sha256": "...", "content_type": "audio/mpeg", "call_start_time": "...", "at": "..."}
```

`status` values:
- `uploaded`: the audio is in S3.
- `not_found`: the URL returned 404 or 410.
- `needs_auth`: the URL returned 401 or 403, and asking FreJun for a fresh link didn't help.
- `not_audio`: the URL returned a web page, not audio, probably a login page.

Expired links are handled automatically. When a signed link returns 400, 401 or 403, the script asks FreJun for the call again by `call_id` and uses the fresh link. `downloaded_from` then differs from `recording_url`.

## Logs

- **Where:** each run writes `export-data/logs/export-<run>.log` (also printed to the screen and uploaded to S3 at the end).
- **Every minute:** one status line per lane:

```
[status] wa_messages done=4210  skipped=0     failed=0    queued=812   | today 5120/9800 requests | running
[status] calls       done=96    skipped=0     failed=0    queued=0     | today 0/9800 requests | finished
[status] analytics   done=2501  skipped=0     failed=0    queued=0     | today 2502/9800 requests | waiting for daily reset (12-03 00:01 IST)
```

- **Failures:** each failed item is logged and also added to `state/failures.jsonl`. Re-running retries it.
- **S3 summary:** just before the last line, the log says what this run sent to S3:

```
[s3] this run uploaded 1234 file(s), 5.6 GB, to s3://.../ (recordings: 310, 5.5 GB); 0 upload attempt(s) failed
```

  An upload that fails is logged as a WARNING and sent again by the final `upload` step. If a file still isn't in S3 at the end, the log lists it under `[s3] ... only on this machine, not in S3` and the run exits with `1`. Run `--steps upload` to send it.
- **The log's own upload:** the log is uploaded after its last line, so it can't record that. The screen shows `log uploaded to s3://...`, or `could not upload this log to S3` with the local path (then the exit code is `1`).
- **Exit codes:**
  - `0`: everything exported and in S3
  - `1`: finished, but some items failed or some files didn't reach S3. Re-run to retry them.
  - `2`: fatal, such as a bad API key or no S3 access
  - `130`: stopped by Ctrl+C or SIGTERM. Re-run to continue.

Ctrl+C once stops cleanly: requests in progress finish and progress is saved. Press it twice to exit immediately.

## Check these on the first real run

FreJun's docs leave a few things open. Do a trial run with `--local-only`, then check:

1. ~~Recording URLs~~ **Confirmed** in a real run: each link is a signed FreJun URL that returns the WAV file directly, and needs no API key. Still worth a look at `manifests/recordings.jsonl` after your first run: every line should say `uploaded`.
2. **Page size:** the log says `N calls, P page(s) of S`. If `S` is below 100, FreJun caps the page size; the script adjusts automatically.
3. ~~Whether analytics `date_end` is inclusive~~ **Confirmed inclusive** in a real run: a request with `date_start` = `date_end` = the day of a call counts that call.
4. **WhatsApp media:** check a few message pages for how images and files appear in `message`.
5. **Daily reset time:** the script assumes midnight IST. If the log shows "still reports the daily limit after midnight IST", it retries hourly, so nothing is lost, but it's worth knowing the real reset time.

## Notes

- **Timezone.** The dates the script *sends* (call windows, analytics days) are IST, which FreJun's docs say it assumes for timestamps without a timezone. The call times FreJun *returns* are **UTC**, though, with no timezone marker: in a real run, a call made at 19:11 IST came back as `call_start_time: "2026-12-02T13:41:57"`. Add 5:30 to get IST. No call is missed because of this, since every month's window is exported.
- **Real call-log fields differ from FreJun's docs.** A real response has `recruiter` and `recruiter_notes` (the docs say `creator` and `notes`), `call_type: "outgoing"`, `status: "not-answered"`, `call_duration` as a decimal number, and `null` for empty fields. The script saves responses unchanged, so nothing is lost, but read the real files rather than relying on the docs' field list.
- **Only answered calls have recordings.** A call that wasn't answered comes back with `recording_url: ""`. The script skips those, so they don't appear in `manifests/recordings.jsonl`.
- **What a real recording looks like.** `recording_url` is `https://api.frejun.com/api/v1/core/call-recordings/<recording id>?signature=<signature>`. It returns `audio/wav` (8 kHz, mono, 16-bit) with only the signature, no API key. Without the signature, FreJun returns HTTP 500. Recordings are saved as `recordings/<call_id>.wav`. The recording id in the URL is a different id from the call's `call_id`; the manifest's `source_filename` keeps it.
- **`call_duration` is in minutes.** A 6.3-second recorded call had `call_duration: 0.1047`.
- **How FreJun says "no data".** Found in a trial run against the real API; the script treats these as empty, not as failures:
  - Call logs for a range with no calls: HTTP 400 `{"message":"No Calllog Found"}`. That month is marked done with 0 calls.
  - No WhatsApp number connected: HTTP 404 `{"message":"No whatsapp number found"}`. The WhatsApp steps are skipped.
  - Any other 400/404 whose message reads "No … found" is treated the same way.
- **Analytics ranges are limited to one month.** FreJun rejects longer ranges with HTTP 400 `Date range should not exceed 1 month`, so totals are requested per calendar month.
- **WhatsApp contacts** seem to be sorted by latest message, so a contact that messages during the export can move between pages and be missed. To catch them, re-run the `wa_contacts` step once the export is done (delete the `contacts` folder first). It's cheap, because chats with no new messages are skipped.
- **WhatsApp template messages.** Sent template messages are part of each chat, saved by `wa_messages` as the text the sender stored. The messages endpoint doesn't say which template a message used or what its variable values were. The templates themselves are saved by `wa_templates`. That endpoint answers even with no WhatsApp number connected. Its `status`/`category` filters only work in list format (`['APPROVED']`); a single value returns HTTP 500. The script uses no filters.
- **Conversive:** WhatsApp chats sent through the Conversive integration are stored in Conversive, not FreJun, so they aren't in this export.
- **API key:** the key is only ever sent to `*.frejun.com`, never to S3 or another host the recordings might be on.

## References

FreJun Dialer API docs, which this script is built from:

| Topic | Link |
|---|---|
| Rate limits (200/min, 10,000/day, per endpoint) | https://frejun.com/docs/dialer/getting-started/rate-limiting/ |
| API key and OAuth | https://frejun.com/docs/dialer/getting-started/authorization/ |
| Base URL, `email` parameter, IST timestamps | https://frejun.com/docs/dialer/getting-started/using-api/ |
| Call logs and call analytics | https://frejun.com/docs/dialer/calling/logs-analytics/ |
| Users | https://frejun.com/docs/dialer/users/list/ |
| Virtual numbers | https://frejun.com/docs/dialer/numbers/retrieve/ |
| WhatsApp: base URL and authorization | https://frejun.com/docs/dialer/whatsapp/authorization/ |
| WhatsApp: account and phone numbers | https://frejun.com/docs/dialer/whatsapp/account/details/ |
| WhatsApp: contacts | https://frejun.com/docs/dialer/whatsapp/contacts/list/ |
| WhatsApp: messages | https://frejun.com/docs/dialer/whatsapp/messaging/get/ |
| WhatsApp: templates | https://frejun.com/docs/dialer/whatsapp/templates/list/ |
| Webhook events (`call.recording`, `call.summary`) | https://frejun.com/docs/dialer/webhooks/supported-events/ |
| Full API reference | https://frejun.com/docs/dialer/api-reference/ |

AWS:

| Topic | Link |
|---|---|
| S3 access points | https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-points.html |
| IAM roles for EC2 (credentials without keys) | https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html |
| boto3 credential lookup order | https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html |
