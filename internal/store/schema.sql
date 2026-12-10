-- One row per consultation recording. The unique constraint on
-- pharmacy_order_id is what makes duplicate webhook deliveries harmless.
CREATE TABLE IF NOT EXISTS recordings (
    id                 BIGSERIAL PRIMARY KEY,
    pharmacy_order_id  TEXT        NOT NULL,
    myrx_reference_id  TEXT        NOT NULL DEFAULT '',
    recording_type     TEXT        NOT NULL CHECK (recording_type IN ('AUDIO', 'VIDEO')),
    status             TEXT        NOT NULL CHECK (status IN ('RECEIVED', 'DOWNLOADING', 'STORED', 'FAILED', 'EXPIRED')),

    -- Where the partner keeps the file. source_url is a pre-signed credential:
    -- it is cleared as soon as the row reaches a terminal state.
    source_path        TEXT        NOT NULL DEFAULT '',
    source_url         TEXT,
    url_expires_at     TIMESTAMPTZ NOT NULL,
    event_updated_at   TIMESTAMPTZ NOT NULL,

    -- Work-queue bookkeeping. attempts doubles as a fencing token: every
    -- worker update is conditional on (status = 'DOWNLOADING' AND attempts = N),
    -- so a worker whose lease was reclaimed can no longer change the row.
    attempts           INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_expires_at   TIMESTAMPTZ,
    last_error         TEXT        NOT NULL DEFAULT '',

    -- Our copy.
    s3_bucket          TEXT        NOT NULL DEFAULT '',
    s3_key             TEXT        NOT NULL DEFAULT '',
    size_bytes         BIGINT,
    content_type       TEXT        NOT NULL DEFAULT '',
    sha256             TEXT        NOT NULL DEFAULT '',

    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    stored_at          TIMESTAMPTZ,

    CONSTRAINT recordings_pharmacy_order_id_key UNIQUE (pharmacy_order_id)
);

-- Workers pick due RECEIVED rows; the sweeper looks for stale leases.
CREATE INDEX IF NOT EXISTS recordings_due_idx
    ON recordings (next_attempt_at) WHERE status = 'RECEIVED';
CREATE INDEX IF NOT EXISTS recordings_lease_idx
    ON recordings (lease_expires_at) WHERE status = 'DOWNLOADING';
