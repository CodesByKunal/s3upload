# s3upload: consultation recording webhook

A Go service that receives the partner's "recording available" webhook,
verifies it, answers within milliseconds, and streams each recording (MP3s,
and MP4 videos up to 2 GB) from the partner's short-lived pre-signed S3 link
into our own private, encrypted S3 bucket. It deduplicates retries and
handles expiry, partial downloads, crashes and bursts.

- **Design document:** [docs/DESIGN.md](docs/DESIGN.md). It covers the
  architecture diagram, request flow, data model, retries, duplicates,
  expiry, large files, concurrency, security and monitoring.
- **Stack:** Go 1.26, `net/http`, pgx/v5 (Postgres), aws-sdk-go-v2 with the
  S3 Transfer Manager (streaming multipart upload), Prometheus metrics.
  Locally it runs on docker-compose with Postgres 16 and LocalStack S3.

```
cmd/server        the service (webhook + worker pool + sweeper)
cmd/simulator     fake partner: serves recordings behind expiring links and sends signed webhooks
internal/webhook  signature check, payload validation, SSRF host allow-list, HTTP handler
internal/store    Postgres state + work queue (idempotent receive, SKIP LOCKED claim, fenced updates)
internal/fetch    streaming download with failure classification, size/type checks
internal/storage  S3 multipart uploader (SSE-KMS, abort on failure)
internal/worker   worker pool, retries with backoff, lease heartbeat, sweeper
deploy/           LocalStack bucket setup (private, SSE-KMS, versioning, lifecycle, TLS-only policy)
scripts/          send-webhook.sh (one signed webhook with curl)
```

## Run it locally

You need Docker with Compose v2. Go 1.26+ is only needed to run the tests
outside Docker.

```bash
docker compose up --build -d          # postgres, localstack (creates the bucket), app
docker compose ps                     # wait until app is up
curl -s localhost:9090/readyz         # 200 when the DB is reachable
```

| Port | What |
|---|---|
| `8080` | public: `POST /webhooks/consultation-recordings`, `GET /healthz` |
| `9090` | internal: `GET /metrics`, `GET /readyz`, `GET /recordings/{pharmacyOrderId}` |
| `4566` | LocalStack S3 |
| `5432` | Postgres (`recordings` / `recordings`) |

## Send a test webhook

### Full round trip with the partner simulator (recommended)

The simulator serves fake MP3/MP4 files behind signed, expiring "pre-signed"
URLs, sends the webhook with a valid `x-order-signature`, retries non-2xx
answers at 5, 10 and 15 s like the real partner, then prints where each
recording ended up:

```bash
docker compose --profile sim run --rm --use-aliases simulator -scenario all
```

Sample output:

```
pharmacyOrderId              status   type   attempts      bytes  s3 key / last error
NC-ORD-20261210-131612-0001  STORED   AUDIO  1           3145728  consultations/NC-ORD-…-0001/audio/52668719-….mp3
NC-ORD-20261210-131612-0002  STORED   VIDEO  1         134217728  consultations/NC-ORD-…-0002/video/dbb91a35-….mp4
NC-ORD-20261210-131613-0005  STORED   AUDIO  3           3145728  …            (flaky: two 503s, then OK)
NC-ORD-20261210-131613-0006  STORED   VIDEO  2          20971520  …            (connection dropped at 50%, aborted, retried)
NC-ORD-20261210-131613-0007  EXPIRED  AUDIO  0                 -  recording link already expired when the webhook arrived
NC-ORD-20261210-131613-0008  FAILED   AUDIO  1                 -  permanent: partner storage returned HTTP 404 (NoSuchKey)
NC-ORD-20261210-131613-0016  EXPIRED  AUDIO  4                 -  link expires before the next retry; last error: … 503 (SlowDown)
```

Scenarios (`-scenario …`):

| Scenario | What it does |
|---|---|
| `audio` | One 3 MB MP3 |
| `video` | One MP4 (`-video-mb 2048` for a real 2 GB file; generated on the fly, so no disk is used) |
| `duplicate` | The same webhook 3 times in a row |
| `concurrent-duplicate` | The same webhook 8 times in parallel |
| `burst` | `-burst N` audio and video webhooks at once |
| `flaky` | The partner's S3 answers 503 twice, then serves the file |
| `partial` | The connection drops halfway through the first download |
| `expired` | The link expired before the webhook arrived |
| `expires-mid-retry` | Keeps failing until the link's remaining time is too short to retry |
| `not-found` | 404 `NoSuchKey` |
| `bad-signature` | Wrong and missing signature (expects 401) |
| `all` | All of the above |

Then inspect the result:

```bash
curl -s localhost:9090/recordings/<pharmacyOrderId> | jq
docker compose exec localstack awslocal s3 ls --recursive s3://consultation-recordings-local/consultations/
docker compose exec localstack awslocal s3api head-object --bucket consultation-recordings-local --key <key>   # shows SSE aws:kms
docker compose exec postgres psql -U recordings -c "select pharmacy_order_id,status,attempts,size_bytes,s3_key,last_error from recordings order by id"
```

### A single webhook with curl

```bash
scripts/send-webhook.sh                         # signed AUDIO webhook → 200 {"status":"created"}
ORDER_ID=NC-ORD-1 scripts/send-webhook.sh       # run twice → second answer is {"status":"duplicate"}
```

The signature is just:

```bash
printf '%s' "NC-ORD-20261127-0042" | openssl dgst -sha256 -hmac local-dev-secret
```

The script's URL points at a simulator that isn't running, so the download
itself will retry and then fail. Use the simulator for a full round trip.

## Tests

```bash
go test -race ./...                                   # unit tests; Postgres tests are skipped
docker compose up -d postgres
TEST_DATABASE_URL='postgres://recordings:recordings@localhost:5432/recordings_test?sslmode=disable' \
  go test -race -count=1 -p 1 ./...                   # everything, including Postgres behaviour
```

The Postgres tests use a separate `recordings_test` database, which compose
creates, because they truncate the table.

What is covered:

| Area | Tests |
|---|---|
| Signature | `internal/webhook/signature_test.go`: valid lower/upper hex, `sha256=` prefix, secret rotation, wrong secret, signature for another order, missing/truncated/non-hex/flipped bit, an RFC 4231 vector. `handler_test.go`: 401 never touches the store and leaks no detail; a tampered URL with a valid signature is stopped by the host allow-list |
| Payload validation / SSRF | Unknown status, type/status mismatch, http, foreign or look-alike host, credentials in the URL, wrong extension, path-like order id, bad JSON, oversized body |
| Duplicates | `internal/store/postgres_test.go`: sequential duplicates leave 1 row; **50 concurrent deliveries give exactly 1 created**; a duplicate during a download doesn't requeue it; 20 rows × 10 concurrent claimers means each row is claimed once; a stored row ignores later deliveries; a stale worker is fenced off after its lease is reclaimed; a newer link revives a failed or expired row; a conflicting type is not applied |
| Failed / expired downloads | `internal/fetch/fetch_test.go`: 403 "Request has expired" is expired; 403 signature, 404, empty, too large, HTML page or wrong magic bytes are permanent; 5xx or a dropped connection are transient; a dead link makes no request; redirects are refused; network errors don't leak the pre-signed URL. `internal/worker/worker_test.go`: success stores key, size and SHA-256; a **partial download is aborted, never STORED, and retried**; transient errors back off; expired is terminal; no retry past link expiry; max attempts; S3 failure retries; a lost lease writes nothing; shutdown requeues right away |
| Multipart | `internal/storage/s3_test.go`: a 23 MB stream goes up in five 5 MB parts with SSE-KMS; **a body error aborts the multipart upload and never completes it** |
| DB down | `TestHandlerStoreDownReturns503`: the partner's retries become our buffer |

## Configuration

All configuration comes from environment variables:

| Variable | Default | |
|---|---|---|
| `WEBHOOK_SECRETS` (or `WEBHOOK_SECRET`) | required | Comma-separated, to allow rotation |
| `DATABASE_URL` | required | |
| `S3_BUCKET` | required | |
| `AWS_REGION` | `ap-south-1` | |
| `S3_ENDPOINT`, `S3_PATH_STYLE` | (none) | For LocalStack or MinIO |
| `S3_SSE`, `S3_KMS_KEY_ID` | `aws:kms`, (none) | `AES256`, or empty for none |
| `S3_KEY_PREFIX` | `consultations` | |
| `S3_PART_SIZE_MB`, `S3_PART_CONCURRENCY` | `16`, `4` | Memory per transfer is about part size × concurrency |
| `ALLOWED_RECORDING_HOSTS` | `consult-recordings-prod.s3.ap-south-1.amazonaws.com` | SSRF allow-list. Matches `host` or `host:port`; a leading `.` allows subdomains |
| `ALLOW_INSECURE_HTTP` | `false` | Local development only |
| `WORKERS` | `4` | Concurrent transfers per replica |
| `MAX_ATTEMPTS` | `8` | |
| `BACKOFF_BASE`, `BACKOFF_MAX` | `2s`, `2m` | |
| `EXPIRY_SAFETY_MARGIN` | `30s` | Don't start a download with less link time than this |
| `LEASE_DURATION`, `HEARTBEAT_INTERVAL` | `2m`, `30s` | |
| `SWEEP_INTERVAL`, `POLL_INTERVAL` | `30s`, `2s` | |
| `DOWNLOAD_TIMEOUT` | `45m` | |
| `MAX_AUDIO_MB`, `MAX_VIDEO_MB` | `200`, `2560` | |
| `HTTP_ADDR`, `ADMIN_ADDR` | `:8080`, `:9090` | |

## Assumptions

These are explained in [DESIGN.md §9](docs/DESIGN.md#9-assumptions).

- One recording per `pharmacyOrderId`, as the brief says: one webhook per
  consultation. A different type for a known order is reported as
  `conflict`, not stored.
- The signature is the lowercase or uppercase hex
  `HMAC-SHA256(secret, pharmacyOrderId)` over the UTF-8 value from the JSON.
- Postgres doubles as the work queue: it is atomic with the state and needs
  no extra infrastructure at this volume. SQS with a DLQ is the documented
  scale-out path.
- Duplicates, conflicts and links that were already expired on arrival get
  `200`, because a retry can't change the outcome. Only "we could not save
  it" gets `5xx`.
- The partner's signature covers only `pharmacyOrderId`. The URL is treated
  as untrusted, which is why the host allow-list exists and redirects are
  refused. Asking the partner to sign the whole body plus a timestamp, and
  for a reconciliation API, is recommended in the design doc.
- LocalStack is pinned to `4.0`, because newer images may require an auth
  token. LocalStack doesn't enforce bucket policies or KMS key policies, so
  those are configured for parity but only enforced on real AWS.
- Production infrastructure (ALB/WAF, IAM, KMS, RDS) is described in the
  design doc, not provisioned here.
