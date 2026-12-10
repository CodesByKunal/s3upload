# Design

## Architecture

```
                 ┌──────────────── our service ────────────────┐
 Partner ──POST──▶ webhook ──INSERT──▶ Postgres: recordings     │
  (signed)       │   │ reply 200          ▲  │ claim one row    │
                 │   └─ wake ─▶ workers ──┘  ▼ (SKIP LOCKED)    │
                 │              (4 at a time)                   │
                 └──────────────────│──────────────────────────┘
                                    │ GET (streamed)        multipart upload
                  Partner S3 ───────┴──────────▶ worker ─────────────▶ Our S3 bucket
                  (pre-signed link, 1 h)                              (private, encrypted)
```

There is one Go service with two parts:

- **The webhook.** It checks the signature, saves a row and replies. It
  never downloads anything.
- **A pool of 4 workers.** Each one loops: claim a row, copy the file,
  record the result.

Postgres holds the state of every recording and is also the job queue.
Saving the webhook and queueing the download are the same `INSERT`, so we
never reply `200` for something we didn't save.

## Request flow

1. The partner `POST`s the webhook.
   - If the HMAC of `pharmacyOrderId` doesn't match, we reply **401**.
   - If the payload is invalid (wrong type, a link that isn't https or isn't
     on the partner's host), we reply **400**.
2. `INSERT … ON CONFLICT (pharmacy_order_id) DO NOTHING`.
   - A new row is saved as `RECEIVED`, a worker is woken, and we reply **200**.
   - If the row already exists, it's a duplicate: nothing changes, and we
     reply **200**.
   - If the database is down, we reply **503**, so the partner retries at
     5, 10 and 15 seconds.
3. A worker claims the row, which moves it from `RECEIVED` to `DOWNLOADING`
   (`attempts + 1`).
4. `Copy` (in `internal/transfer/copy.go`):
   1. `GET` the link.
   2. Check the status code.
   3. Pipe the response body through a byte counter into the S3 Transfer
      Manager. The Transfer Manager uploads it in 16 MB parts.
   4. If the body ends short of `Content-Length`, or the connection drops,
      the counter returns an error. The upload is aborted, so no partial
      file is ever stored.
5. The worker records the result:
   - `STORED`, with the size and S3 key
   - back to `RECEIVED` with a retry time
   - `FAILED`
   - `EXPIRED`

## Data model

```sql
recordings (
  pharmacy_order_id  TEXT PRIMARY KEY,   -- one row per consultation: blocks duplicates
  recording_type     TEXT,               -- AUDIO | VIDEO
  status             TEXT,               -- RECEIVED | DOWNLOADING | STORED | FAILED | EXPIRED
  recording_url      TEXT,               -- partner link; cleared when done (it's a credential)
  url_expires_at     TIMESTAMPTZ,
  attempts           INT,
  next_attempt_at    TIMESTAMPTZ,        -- when a retry is due
  claimed_at         TIMESTAMPTZ,        -- when the current download started
  size_bytes         BIGINT,
  s3_key             TEXT,               -- recordings/{pharmacyOrderId}/audio.mp3 | video.mp4
  last_error         TEXT,
  created_at, updated_at
)
```

## Retries, duplicates, expiry, large files, concurrency

**Retries.** Network errors, `5xx` responses, a partial download and S3
errors are all retried. The wait doubles each time (2 s, 4 s, 8 s … up to
2 min), with some randomness, for at most 8 attempts. A `404` or a `403`
"link expired" is not retried, because trying again can't help.

**Duplicates.** The primary key on `pharmacy_order_id` means a repeated
webhook can't create a second row, even when 50 arrive at once (there is a
test for this). A duplicate that arrives *during* a download changes
nothing, so no second download starts. The S3 key is fixed for each
consultation, so even a retried upload overwrites the same object instead
of creating a copy.

**Expiry.** The claim query checks the link before starting. If it expires
within 30 seconds, the row is marked `EXPIRED` and nothing is downloaded. A
retry that would start after the link dies also becomes `EXPIRED` straight
away. Links that expire soonest are downloaded first. An `EXPIRED` or
`FAILED` row means someone has to ask the partner for a new link. They keep
files for 7 days.

**Large files.** Nothing is buffered whole:

- The response body streams into the Transfer Manager.
- The Transfer Manager holds at most 4 parts of 16 MB at a time, so about
  64 MB per download, whatever the file size.
- A 2 GB video is 128 parts.
- Measured locally: a 2 GB video was stored in 8 seconds, with the service
  peaking at 132 MB of memory.

**Concurrency.**

- The webhook only does one `INSERT`, so a burst of webhooks is cheap.
- Downloads are limited to 4 workers, which caps memory and bandwidth.
- Workers claim rows with `FOR UPDATE SKIP LOCKED`, so two workers, even on
  different servers, never get the same row.

**A worker crashes mid-download.** The row stays `DOWNLOADING`. The claim
query also takes `DOWNLOADING` rows whose `claimed_at` is older than the
download timeout plus a minute. A live worker can't still be running by
then, because its download is cancelled at the timeout. The old worker's
late updates are ignored, because every update checks `attempts`. If the
crash left half-uploaded parts in S3, a bucket lifecycle rule deletes them
after a day. No separate cleanup job is needed.

## Security

**Endpoint**
- The HMAC is compared in constant time, and the signature is checked
  before anything else. Bodies are limited to 64 KB, and requests have
  timeouts.
- The signature doesn't cover the link. So links must be https and point at
  the partner's S3 host, and redirects are refused. This stops someone from
  making us fetch internal addresses (SSRF).
- The pre-signed link is never logged, and it is cleared from the database
  once a recording is finished.

**Stored files**
- The bucket has every Block Public Access setting turned on.
- Files are encrypted at rest with KMS.
- On AWS:
  - The service's IAM role can only write to `recordings/*`. It can't read
    or delete.
  - Bucket access is only allowed over TLS.

## Monitoring

The service exposes two Prometheus metrics:

- `recordings_finished_total{status}`. **Alert on any `FAILED` or
  `EXPIRED`**: a recording will be lost unless the partner re-sends it
  within 7 days.
- `recording_copy_seconds`. Alert if copies get slow, since that could
  outlast the link.

Also watch the webhook's `5xx` rate at the load balancer, and the number of
rows that are `RECEIVED` but overdue (the queue is falling behind).

## What I'd ask the partner for

- Sign the whole body plus a timestamp, not just `pharmacyOrderId`. That
  protects the link and prevents replays.
- An API to re-issue a link, or to list recent recordings. Today an event
  is lost for good if all 4 deliveries fail.
