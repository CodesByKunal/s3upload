# Consultation recording webhook

When a consultation ends, our partner sends us a webhook with a link to the
recording. The link only works for an hour, so this service downloads the file
straight away and keeps a copy in our own private S3 bucket.

**How it works, in four steps**

1. **The partner calls our webhook.** We check the signature, save a row in the
   database, and reply `200` within a few milliseconds.
2. **A worker picks up the row** and starts downloading from the partner's link.
3. **The download is streamed straight into S3**, 16 MB at a time, so even a
   2 GB video never sits in memory or on disk.
4. **The row is updated** to `STORED`, or to `FAILED` or `EXPIRED` if it
   couldn't be saved. Failed downloads are retried while the link still works.

The interesting code is in
[`internal/transfer/copy.go`](internal/transfer/copy.go), which does the
download and upload. More detail is in [docs/DESIGN.md](docs/DESIGN.md).

## Run it

You need Docker.

```bash
docker compose up --build -d     # database, local S3 and the service
make sim                         # send test webhooks from a fake partner
make status                      # see every recording and its state
make files                       # download what we stored into ./downloads
make logs                        # watch what the service is doing
make down                        # stop and delete everything
```

The service listens on `http://localhost:8080`:

- `POST /webhooks/consultation-recordings` is the webhook.
- `GET /metrics` shows the metrics.

## Send a test webhook

`make sim` starts a fake partner. It serves real 6-second audio and video
files behind links that expire, and sends signed webhooks in the same format
as the assignment. You can run one case at a time:

| Command | What happens |
|---|---|
| `make sim SCENARIO=audio` | An audio file is stored |
| `make sim SCENARIO=video` | A video file is stored |
| `make sim SCENARIO=duplicate` | The same webhook is sent 3 times, and the file is stored only once |
| `make sim SCENARIO=partial` | The first download is cut off halfway, the half file is thrown away, and the retry stores it |
| `make sim SCENARIO=expired` | The link has already expired, so the recording is marked `EXPIRED` |

To try a big file, send a 2 GB video. It is stored in about 8 seconds and
the service stays at around 130 MB of memory:

```bash
docker compose --profile sim run --rm --use-aliases simulator -scenario video -video-mb 2048 -wait 2m
```

The signature is the HMAC-SHA256 of `pharmacyOrderId`, made with the shared
secret (`local-dev-secret` locally):

```bash
printf '%s' 'NC-ORD-20261127-0042' | openssl dgst -sha256 -hmac local-dev-secret
```

## Tests

```bash
make up && make test
```

| What the brief asks for | Tests |
|---|---|
| Signature check | `internal/webhook/webhook_test.go` |
| Duplicates, including 50 sent at the same moment | `internal/store/store_test.go` |
| Failed and expired downloads | `internal/transfer/transfer_test.go` and `s3_test.go`. They cover a partial download (aborted, then retried), an expired link, a missing file, a server error, and no retry once the link has run out |

## Assumptions

- Each `pharmacyOrderId` has exactly one recording, as the brief says.
- The partner treats any `2xx` as success. Duplicates get `200`. We only send
  an error (`503`) when we couldn't save the webhook, so that the partner
  tries again.
- The signature only covers `pharmacyOrderId`, not the link. So we only
  download from the partner's own S3 host, and never follow redirects.
- Locally, LocalStack stands in for AWS S3. The bucket is private and
  encrypted, just as it would be on AWS.
