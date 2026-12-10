-- One row per consultation recording. It is both the record of what happened
-- and the to-do list the workers pull from.
CREATE TABLE IF NOT EXISTS recordings (
    pharmacy_order_id TEXT PRIMARY KEY,          -- our consultation id; duplicates can't be inserted
    recording_type    TEXT        NOT NULL,      -- AUDIO | VIDEO
    status            TEXT        NOT NULL,      -- RECEIVED | DOWNLOADING | STORED | FAILED | EXPIRED
    recording_url     TEXT,                      -- partner's pre-signed link (cleared when done)
    url_expires_at    TIMESTAMPTZ NOT NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at        TIMESTAMPTZ,               -- when a worker started the current attempt
    size_bytes        BIGINT,
    s3_key            TEXT,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
