# Consultation recording ingestion: design

## 1. Goal

The partner calls our webhook with a pre-signed S3 link to each consultation
recording. The link dies about an hour after it is issued, and the partner
deletes the file after 7 days. We must:

- answer within a few seconds, or the partner counts the call as failed
- copy every recording into our own private bucket before the link expires
- never store a recording twice, even though deliveries repeat
- handle 2 GB videos, arriving in bursts, without running out of memory
- record the state of every recording against its consultation ID

## 2. Architecture

```mermaid
flowchart LR
    P[Partner] -- "POST /webhooks/consultation-recordings<br/>x-order-signature" --> LB[ALB / API gateway<br/>TLS, WAF, rate limit]
    LB --> H[Webhook handler<br/>verify, validate, upsert]
    H -- "INSERT ... ON CONFLICT<br/>(one transaction)" --> DB[(Postgres<br/>recordings table<br/>= state + queue)]
    H -. "wake (in-process)" .-> D
    subgraph Service process, N replicas
      H
      D[Dispatcher] --> W1[Worker 1] & W2[Worker 2] & Wn[Worker n]
      S[Sweeper]
    end
    D -- "claim: UPDATE ... FOR UPDATE SKIP LOCKED" --> DB
    W1 -- "GET pre-signed URL (stream)" --> PS[(Partner S3)]
    W1 -- "multipart upload, 16 MB parts" --> OS[(Our S3 bucket<br/>private, SSE-KMS, versioned)]
    W1 -- "STORED / retry / FAILED / EXPIRED<br/>(fenced update)" --> DB
    S -- "reclaim stale leases,<br/>expire dead links, gauges" --> DB
    M[Prometheus / alerts] -. scrape :9090/metrics .-> H
```

As text, for viewers that don't render Mermaid:

```
Partner ──HTTPS──▶ LB/WAF ──▶ webhook handler ──(1 tx)──▶ Postgres: recordings (state + queue)
                                   │ wake                    ▲   │ claim (SKIP LOCKED)
                                   ▼                          │   ▼
                            dispatcher ──▶ worker pool (W per replica)
                                              │  stream GET          │ multipart PUT
                                              ▼                      ▼
                                       partner S3 (pre-signed)   our S3 (private, SSE-KMS)
                            sweeper: reclaim stale leases, expire dead links, export gauges
```

One Go binary (`cmd/server`) runs three parts:

| Part | Job |
|---|---|
| **Webhook handler** | Verifies the HMAC, validates the payload, writes one row, wakes a worker, answers. It makes no network calls to the partner. |
| **Worker pool** | Claims due rows, streams the file from the partner into our bucket, writes the outcome. Each replica runs at most `WORKERS` transfers. |
| **Sweeper** | Every 30 s: puts rows whose worker died back in the queue, marks rows whose link has expired as `EXPIRED`, and refreshes metrics. |

### Why Postgres is the queue

The `recordings` table is the system of record and the work queue at the same
time. That gives us four things:

- **No dual write.** Accepting the event and enqueueing its job is a single
  `INSERT`. We can't save the row and then fail to enqueue it, or the other
  way round. This is the outbox guarantee without needing a separate outbox.
- **Deduplication is a database constraint**: `UNIQUE (pharmacy_order_id)`.
- **Claiming is safe across replicas.** `FOR UPDATE SKIP LOCKED` never gives
  one row to two workers.
- **Fewer moving parts** to run, secure and monitor.

The load is small. Each consultation produces one event, so even thousands
per hour are trivial for Postgres. If volume grows by orders of magnitude, the
swap is to keep the table as the state store and put SQS between handler and
workers, with a dead-letter queue (DLQ) and a transactional outbox relay. The
`worker.Store` interface is the seam for that change.

## 3. Request flow

### 3.1 Webhook (target: under 50 ms)

1. **Read the body**, capped at 64 KB. Larger bodies get `413`.
2. **Parse the JSON.** Malformed JSON gets `400`.
3. **Check the signature.** Compute `HMAC-SHA256(secret, pharmacyOrderId)`,
   hex-decode the `x-order-signature` header (either case, optional `sha256=`
   prefix) and compare with `hmac.Equal`, which takes constant time. On
   mismatch answer `401` with a generic body. The store is never touched for
   unauthenticated calls. Several secrets can be configured, so the secret can
   be rotated without downtime.
4. **Validate the payload.** Any of these failures gets `400`, because the
   partner's retry would carry the same payload and fail the same way:
   - `pharmacyOrderId` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`, which
     keeps it safe inside an S3 key.
   - `status` must be `AUDIO_RECORDING_AVAILABLE` or `VIDEO_RECORDING_AVAILABLE`,
     and `recordingType` must match it.
   - `recordingUrl` must use `https`, carry no user info, and point at an
     allow-listed host (this is the SSRF guard, see §7).
   - The file extension must match the type (`.mp3` or `.mp4`).
   - `recordingUrlExpiresAtMillis` must be present.
5. **Persist** with `Store.Receive`, which is idempotent (see §5.2). The write
   has a 3 s budget.
   - If the write fails (database down or timed out), answer `503`. The
     partner's retries at 5, 10 and 15 s act as a buffer while the database
     recovers. We never answer 2xx for an event we didn't save.
6. **Wake the dispatcher** through a non-blocking channel, so the transfer
   starts right away instead of at the next 2 s poll.
7. **Answer `200`** with `{"status": "created" | "duplicate" | "refreshed" | "conflict"}`.

### 3.2 Transfer

1. **Claim.** The dispatcher claims as many rows as it has free worker slots:

   ```sql
   UPDATE recordings SET status='DOWNLOADING', attempts=attempts+1, lease_expires_at=now()+'2m'
   WHERE id IN (SELECT id FROM recordings
                WHERE status='RECEIVED' AND next_attempt_at<=now()
                  AND url_expires_at > now()+'30s'
                ORDER BY url_expires_at LIMIT $free FOR UPDATE SKIP LOCKED)
   RETURNING ...
   ```

   The most urgent links go first. We never claim more than we can run, so no
   claimed row sits idle while its lease and link run down.
2. **Heartbeat.** A goroutine extends the lease every 30 s. If the extension
   is refused because the row was reclaimed, the transfer is cancelled and its
   result thrown away.
3. **GET the URL** with no redirects allowed, a 10 s connect timeout, a 30 s
   timeout for the response headers, and an overall cap of
   `DOWNLOAD_TIMEOUT` (45 min). Before reading the body, the worker checks:
   - the status code (classified in §5.4)
   - `Content-Length`: zero means `FAILED`, and anything over the limit
     (200 MB for audio, 2.5 GB for video) also means `FAILED`
   - `Content-Type`: an HTML, XML, JSON or other `text/*` "error page" means `FAILED`
   - the first 12 bytes: `ID3` or an MPEG frame sync for MP3, `ftyp` and
     similar boxes for MP4
4. **Stream** the response body through a counting, hashing reader straight
   into the S3 multipart uploader (see §5.5). Nothing is written to disk.
5. **Verify** the byte count against `Content-Length`. A short body makes the
   reader return an error, so the uploader **aborts** the multipart upload and
   `CompleteMultipartUpload` never runs. A partial file can't become a
   visible object.
6. **Record the result** with a *fenced* update (`WHERE id=$1 AND status='DOWNLOADING' AND attempts=$n`):
   - `STORED`, with bucket, key, size, content type, SHA-256 and `stored_at`.
     The pre-signed URL is set to NULL.
   - `RECEIVED` with a new `next_attempt_at`, for a transient error with link
     time left
   - `FAILED` or `EXPIRED`, terminal, with the URL set to NULL and an `ERROR` log

## 4. Data model

```sql
recordings (
  id                BIGSERIAL PK,
  pharmacy_order_id TEXT UNIQUE NOT NULL,      -- our consultation ID; dedupe key
  myrx_reference_id TEXT,                      -- partner's ID
  recording_type    TEXT  AUDIO|VIDEO,
  status            TEXT  RECEIVED|DOWNLOADING|STORED|FAILED|EXPIRED,
  source_path       TEXT,                      -- path in partner bucket
  source_url        TEXT NULL,                 -- pre-signed; NULLed when terminal
  url_expires_at    TIMESTAMPTZ,
  event_updated_at  TIMESTAMPTZ,               -- updateTimeMillis
  attempts          INT,                       -- also the fencing token
  next_attempt_at   TIMESTAMPTZ,
  lease_expires_at  TIMESTAMPTZ NULL,
  last_error        TEXT,
  s3_bucket, s3_key TEXT,                      -- our copy
  size_bytes        BIGINT, content_type TEXT, sha256 TEXT,
  created_at, updated_at, stored_at TIMESTAMPTZ
)
-- partial indexes: (next_attempt_at) WHERE status='RECEIVED'
--                  (lease_expires_at) WHERE status='DOWNLOADING'
```

### State machine

```
             webhook                claim                stream+upload ok
  (none) ───────────▶ RECEIVED ───────────▶ DOWNLOADING ─────────────────▶ STORED
              │          ▲  ▲                 │   │   │
              │          │  └─ transient, ────┘   │   └─ permanent (404, bad type, too big…) ─▶ FAILED
              │          │     link time left     │
              │          └── lease expired ───────┤ (sweeper; worker crashed)
              │                                   └─ 403 "Request has expired" / no time for
              │                                      another retry / max attempts* ──────▶ EXPIRED (*FAILED)
              └─ link already dead on arrival ─────────────────────────────────────────▶ EXPIRED

  RECEIVED whose link expires while waiting (sweeper) ─────────────────────────────────▶ EXPIRED
  FAILED/EXPIRED + webhook with a *newer* link ──▶ RECEIVED (attempts reset)
```

"Retrying" is `RECEIVED` with `attempts > 0`, `last_error` set and
`next_attempt_at` in the future. That keeps the states to the four the brief
asks for, plus `EXPIRED`, which deserves its own alert.

### S3 layout

```
s3://<bucket>/consultations/{pharmacyOrderId}/{audio|video}/{partner file name}
e.g. consultations/NC-ORD-20261127-0042/audio/76b39117-9d2a-4865-a72c-fb75ae24225c.mp3
```

The key is **deterministic**: it is derived from the consultation alone. A
retry, or a worker that kept running after losing its lease, overwrites the
same key and never creates a second copy. Object metadata carries
`pharmacy-order-id`, `myrx-reference-id`, `recording-type` and `source-path`,
so an object can be traced back without the database.

## 5. Handling the hard parts

### 5.1 Retries (ours)

| Failure | Class | Action |
|---|---|---|
| Connection error, timeout, reset, body shorter than `Content-Length` | transient | retry |
| HTTP 5xx, 408, 429 (S3 `SlowDown`) | transient | retry |
| S3 upload error | transient | retry |
| HTTP 403 with `Request has expired`, or any 403 after `expiresAt` | expired | `EXPIRED` |
| HTTP 403 for any other reason (`SignatureDoesNotMatch`), 400, 404 `NoSuchKey`, other 4xx | permanent | `FAILED` |
| Empty file, over the size limit, wrong magic bytes, HTML error page | permanent | `FAILED` |

Backoff is exponential with "equal jitter": half of the delay is fixed and
half is random, `base·2^(n-1)`, starting at 2 s and capped at 2 min. Jitter
spreads out retries from a burst of failures without collapsing the delay to
zero. Two caps apply:

- `MAX_ATTEMPTS` (8), after which the row is `FAILED`
- **link expiry**: if the next attempt would start later than
  `url_expires_at - 30 s`, the row goes to `EXPIRED` now, instead of retrying
  into a certain 403

`FAILED` and `EXPIRED` rows play the role of a dead-letter queue. They are
queryable, alerted on, and an operator can requeue them
(`UPDATE ... SET status='RECEIVED', attempts=0`) while the link is still valid.

### 5.2 Duplicates

The partner retries at 5, 10 and 15 s, and our `200` can get lost, so the
same event can arrive while we're mid-download. `Store.Receive` handles it in
one transaction:

1. `INSERT ... ON CONFLICT (pharmacy_order_id) DO NOTHING RETURNING id`. If a
   row comes back, the result is **created**.
2. Otherwise `SELECT ... FOR UPDATE` on the existing row, then:
   - a different `recordingType` gives **conflict**: nothing changes, an
     `ERROR` is logged and we answer `200`, because a retry can't fix it
   - `FAILED` or `EXPIRED` with a *later* `expiresAt` gives **refreshed**:
     new URL, `attempts=0`, back in the queue
   - `RECEIVED` (waiting to retry) with a later `expiresAt`: keep the
     longer-lived URL, result **duplicate**
   - anything else (`DOWNLOADING`, `STORED`, the same link) is **duplicate**
     and nothing changes

Concurrent first deliveries are serialised by the unique index: one INSERT
wins and the others land in step 2. A duplicate never moves a `DOWNLOADING`
row back to `RECEIVED`, so a second worker can't start the same transfer.
Even if two transfers did overlap (a lost lease), the deterministic key plus
fenced updates mean one object and one consistent row.

Tests: `TestConcurrentDuplicateDeliveries` (50 parallel deliveries give 1
created and 49 duplicates), `TestDuplicateWhileDownloadingDoesNotRequeue`,
`TestConcurrentClaimsHandOutEachRowOnce`, `TestFencingAfterLeaseReclaimed`.

### 5.3 Expiry

- **On arrival.** If `expiresAt <= now + 30 s`, the row is recorded as
  `EXPIRED` and an `ERROR` is logged. We still answer `200`: the partner's
  retries can't revive the link, and the record is what gets someone to ask
  the partner for a new one.
- **While queued.** The claim query skips links with less than 30 s left. The
  sweeper marks them `EXPIRED`.
- **Before each attempt.** The worker refuses to start with a dead link and
  makes no request.
- **During retries.** A retry that would start after expiry becomes
  `EXPIRED` right away (see §5.1).
- **Mid-download.** S3 checks a pre-signed URL when the request *starts*, so a
  transfer that started in time finishes even if the link expires during it.
- **Priority.** Claims are ordered by `url_expires_at`, so the links closest
  to expiry go first.
- **Alerting.** `recordings_min_time_to_expiry_seconds` exposes how close
  the queue is to losing a file.

### 5.4 Partial downloads and crashes

- **Short body.** A reader wrapper compares bytes read with
  `Content-Length`. Go's HTTP client also reports a short body as
  `ErrUnexpectedEOF`. Either way the uploader sees an error and calls
  `AbortMultipartUpload` using a fresh 30 s context, so the abort runs even if
  ours was cancelled. The row goes back for retry. A `STORED` status is only
  written after `CompleteMultipartUpload` succeeds.
- **Long body.** A body longer than `Content-Length`, or one without a length
  that exceeds the size limit, also causes an abort.
- **Worker crash or OOM kill.** The lease (2 min) stops being renewed. The
  sweeper finds `DOWNLOADING` rows past their lease and puts them back in the
  queue. Because `attempts` was bumped on claim, the dead worker's late writes
  (if it was only paused, not dead) fail the fence. Parts left behind by a
  `kill -9` are removed by the bucket's
  `AbortIncompleteMultipartUpload` lifecycle rule after 1 day.
- **Graceful shutdown (SIGTERM).** In-flight transfers are cancelled and put
  back with `next_attempt_at = now()`, so another replica takes over right
  away instead of waiting for the lease to run out.

These were all checked end to end. A `kill -9` during a 2 GB transfer was
reclaimed by the sweeper and stored on attempt 2. A connection dropped at
50 % was aborted and then stored on attempt 2.

### 5.5 Large files and memory

The HTTP response body is passed straight to the S3 Transfer Manager
(`feature/s3/transfermanager`, the successor to the deprecated
`feature/s3/manager`) as an `io.Reader`. Memory per transfer is about
**part size × part concurrency** (16 MB × 4 = 64 MB), whatever the file size.

| | Value |
|---|---|
| Part size | 16 MB (`S3_PART_SIZE_MB`, minimum 5) |
| Parts uploading in parallel per file | 4 (`S3_PART_CONCURRENCY`) |
| 2 GB video | 128 parts; the S3 limit is 10,000, so 16 MB parts handle files up to about 160 GB |
| Measured | 2 GB video end to end through LocalStack: **peak RSS 127 MB** for the whole process |
| Per replica | about `WORKERS` × 64 MB of buffers. Set the container memory limit and `GOMEMLIMIT` to match |

A SHA-256 of the stream is computed on the fly and stored, so the copy can be
checked later. The SDK also adds per-part CRC32 checksums, so S3 rejects
parts corrupted in transit.

### 5.6 Concurrency and bursts

- The webhook path is constant-time and does no I/O to the partner, so a
  burst of webhooks costs one `INSERT` each.
- Transfers are capped at `WORKERS` per replica, which bounds memory and
  bandwidth. To get more throughput, add replicas: SKIP LOCKED spreads the
  rows between them.
- When the queue backs up, the most urgent links go first. If the queue lag
  approaches link lifetime, the alert in §8 fires, and the remedy is more
  replicas or more workers.
- Rough sizing: if the partner is about 100 MB/s, 4 workers move a 2 GB
  video in about 20 s each, so a burst of 50 videos clears in about 4 min,
  well inside the 1 h window.

## 6. Security of the endpoint

- **TLS only**, terminated at the load balancer.
- **HMAC-SHA256** check with a constant-time compare. It runs before
  anything else touches the payload, and errors give no detail. Secrets come
  from AWS Secrets Manager (via env in this repo) and can be rotated through a
  comma-separated list.
- **Limits.** The body is capped at 64 KB. The server has 5 s
  read-header and 10 s read/write timeouts. Rate limiting and an optional
  partner IP allow-list belong at the WAF/ALB.
- **The webhook port only serves the webhook and `/healthz`.** Metrics,
  readiness and the status lookup are on a separate admin port (`:9090`) that
  must not be exposed publicly.
- **Known gaps in the partner's scheme** (raise these with the partner):
  1. *The signature only covers `pharmacyOrderId`.* Anyone holding one valid
     `(id, signature)` pair can change the rest of the body, including the
     URL. Mitigations: the host allow-list, `https`-only, no redirects,
     magic-byte and size checks, and the fact that an existing row can't be
     re-pointed unless it already failed. **Ask:** sign the raw body plus a
     timestamp, `HMAC(secret, timestamp + "." + body)`.
  2. *No replay protection* (no timestamp or nonce). Idempotency on
     `pharmacyOrderId` limits the damage: a replay is a no-op.
  3. *No recovery after 4 failed deliveries.* **Ask:** a "list recordings
     since T" or "re-issue link" API for reconciliation.

### SSRF

`recordingUrl` is not covered by the signature, so it is treated as untrusted:

- Allowed scheme is `https` only. `ALLOW_INSECURE_HTTP` exists for local
  development.
- The host must exactly match `ALLOWED_RECORDING_HOSTS`, default
  `consult-recordings-prod.s3.ap-south-1.amazonaws.com`. A leading `.`
  permits subdomains. Look-alikes such as `...amazonaws.com.evil.com` are
  rejected.
- No user info in the URL. The worker checks the URL again before fetching.
- **Redirects are refused**, so the allow-list can't be bypassed through a 30x.
- In production, workers also run in a subnet whose egress only allows the
  partner's S3 endpoint and our own S3 VPC endpoint. The instance metadata
  service is IMDSv2-only, with hop limit 1.

## 7. Security of stored files

Recordings are patient health data.

- **Private bucket**:
  - Block Public Access (all four settings) on the bucket and the account
  - `BucketOwnerEnforced`, which turns ACLs off
  - a bucket policy that denies `aws:SecureTransport = false`
- **Encryption at rest**: SSE-KMS with a customer-managed key (CMK) and
  bucket keys. The key policy only grants the service role and a
  break-glass role.
- **Least-privilege IAM**: the service role can `s3:PutObject` and
  `s3:AbortMultipartUpload` under `consultations/*`, plus `kms:GenerateDataKey`
  and `kms:Encrypt` on the CMK. It has **no `GetObject` or `Delete`**. Readers
  (clinical apps) use a separate role and get short-lived pre-signed GETs.
- **Durability and audit**:
  - Versioning on, with optional Object Lock (governance) for the retention
    period
  - CloudTrail data events and S3 server access logs
  - A lifecycle rule to move objects to Glacier Instant Retrieval after
    30 days, and to abort incomplete multipart uploads after 1 day
- **No credentials at rest or in logs**:
  - The partner's pre-signed URL is set to NULL as soon as a row is terminal.
  - It is never logged. Network errors are stripped of the URL
    (`*url.Error`), which a test checks.
  - The admin status endpoint never returns it.
- Postgres is encrypted (RDS with KMS), TLS is required, and credentials come
  from Secrets Manager.

## 8. Monitoring and alerting

Logs are structured JSON (slog) with `pharmacy_order_id` on every line.
Metrics are on `:9090/metrics`:

| Metric | Alert |
|---|---|
| `recording_events_total{event="expired"\|"expired_on_arrival"}` | **Page** on any increase: we are about to lose a recording and must ask the partner to re-issue it within 7 days |
| `recording_events_total{event="failed"}` | Page on any increase (or ticket, depending on volume) |
| `recordings_min_time_to_expiry_seconds` | Warn below 15 min, page below 5 min while rows are pending |
| `recordings_oldest_pending_seconds` | Warn above 5 min: workers are saturated or stuck |
| `recording_webhooks_total{result="bad_signature"}` | Warn on a spike: a secret mismatch after rotation, or probing |
| `recording_webhooks_total{result="store_error"}` | Page: we are answering 503 and burning the partner's 3 retries |
| `recording_webhooks_total{result="conflict"\|"invalid"}` | Ticket: the partner sent something unexpected |
| `recording_events_total{event="lease_reclaimed"}` | Warn on repeats: workers are crashing or being OOM-killed |
| `recording_events_total{event="retry"}` rate | Dashboard; warn if sustained (partner S3 trouble) |
| `recording_transfers_in_flight` vs `WORKERS` | Dashboard: pinned at max means scale out |
| `recording_transfer_seconds`, `recording_transfer_bytes_total` | Dashboard: throughput and p95 |
| `recordings_by_status` | Dashboard |
| Webhook p99 latency and 5xx rate (ALB) | Warn if p99 is over 500 ms |
| Daily reconciliation: count of `STORED` rows vs objects under the prefix | Ticket on mismatch |

## 9. Assumptions

- One recording per `pharmacyOrderId`. The PDF says one webhook per
  consultation. If the partner ever sends both audio and video for one
  order, the unique key becomes `(pharmacy_order_id, recording_type)`, which
  is a one-line schema change. Today that case is reported as `conflict`.
- `pharmacyOrderId` is signed exactly as it appears in the JSON string
  (after JSON unescaping), as UTF-8 bytes, and the signature is hex.
- `recordingUrlExpiresAtMillis` is trusted as the expiry. Clock skew is
  covered by the 30 s safety margin.
- The partner treats any 2xx as success, so `200` is used for duplicates and
  conflicts to avoid pointless retries.
- Limits: audio up to 200 MB, video up to 2.5 GB, both configurable. Anything
  larger is rejected as suspicious.
- Retention and lifecycle on our side (how long we keep recordings) is a
  compliance decision. The lifecycle rules above are placeholders.
