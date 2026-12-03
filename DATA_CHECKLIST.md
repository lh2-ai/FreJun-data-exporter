# Customer export: data checklist

After running the export for a customer, go through this list to confirm all of their data arrived. Paths are relative to the customer's `S3_URI`.

**Customer:** ____________  **Export period:** ________ to ________  **Run date:** ________

---

## 1. Users
- [ ] `raw/users.json` is present
- [ ] The number of users matches the customer's FreJun account (Settings → Users)
- [ ] Each user has name, email, phone, roles, licences, status and assigned numbers

## 2. Virtual numbers
- [ ] `raw/numbers.json` is present
- [ ] The number count matches the customer's FreJun account
- [ ] Each number shows which users it's assigned to for incoming and outgoing calls

## 3. Call logs
- [ ] There's a folder for every month in the export period: `raw/calls/<YYYY-MM>/`
- [ ] Every completed month has a `_DONE.json` file
- [ ] The total number of calls matches FreJun's call history for the same period
- [ ] Each call has: call ID, agent, customer number and name, FreJun number, call type, status, start and end time, duration, reason, outcome, notes, tags, cost, recording link
- [ ] Call transcripts and AI insights are included where FreJun has them (optional)

## 4. Recordings
- [ ] There's a recording in `recordings/` for every call that has a recording link
- [ ] `manifests/recordings.jsonl` has one line per recording, linking it to its call
- [ ] Every line in the manifest has `status: "uploaded"`, or the exceptions are understood:
  - `not_found`: FreJun no longer has the file
  - `needs_auth` or `not_audio`: the link couldn't be downloaded
- [ ] 2–3 recordings, picked at random, play correctly

## 5. Call analytics
- [ ] There's a daily file for every day of the period: `raw/analytics/daily/`
- [ ] There's a monthly file for every month of the period: `raw/analytics/monthly/`
- [ ] Each file shows total calls, answered calls and total minutes per user
- [ ] Analytics call totals roughly match the call-log count

## 6. WhatsApp (if the customer uses WhatsApp in FreJun)
- [ ] Account: `raw/whatsapp/account.json` lists their WhatsApp business number(s)
- [ ] Templates: `raw/whatsapp/templates/`. The count matches FreJun.
- [ ] Contacts: `raw/whatsapp/<number_id>/contacts/`. The number of contacts matches FreJun's WhatsApp inbox.
- [ ] Messages: `raw/whatsapp/<number_id>/messages/` has a folder, with a `_DONE.json`, for **every** contact
- [ ] 2–3 chats, picked at random, match what's shown in FreJun

## 7. Run completed cleanly
- [ ] The latest log in `logs/` ends with `finished: everything exported`
- [ ] `state/last-run.json` shows `stopped_early: false` and `failures: 0`
- [ ] `state/failures.jsonl` has no lines from the latest run. If it does, re-run the same command to retry them, then check again.

---

**Export complete:** ☐ Yes  ☐ No. Missing: ______________________________
