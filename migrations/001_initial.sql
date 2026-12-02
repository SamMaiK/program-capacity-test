CREATE TABLE IF NOT EXISTS programs (
    id TEXT PRIMARY KEY,
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    credit_limit_minor BIGINT NOT NULL CHECK (credit_limit_minor >= 0),
    snapshot_version BIGINT CHECK (snapshot_version > 0),
    snapshot_fingerprint TEXT
);

CREATE TABLE IF NOT EXISTS reservations (
    program_id TEXT NOT NULL REFERENCES programs (id),
    invoice_id TEXT NOT NULL,
    amount_minor BIGINT CHECK (amount_minor > 0),
    status TEXT NOT NULL DEFAULT 'RESERVED'
        CHECK (status IN ('RESERVED', 'REPAID') AND (status = 'REPAID' OR amount_minor IS NOT NULL)),
    PRIMARY KEY (program_id, invoice_id)
);

CREATE TABLE IF NOT EXISTS reconciliation_positions (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    last_offset BIGINT NOT NULL CHECK (last_offset >= 0),
    PRIMARY KEY (topic, partition_id)
);

CREATE TABLE IF NOT EXISTS http_idempotency (
    program_id TEXT NOT NULL REFERENCES programs (id),
    request_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    response JSONB NOT NULL,
    PRIMARY KEY (program_id, request_key)
);

CREATE TABLE IF NOT EXISTS reconciliation_rejections (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    record_offset BIGINT NOT NULL,
    reason TEXT NOT NULL,
    invoice_ids TEXT[] NOT NULL,
    PRIMARY KEY (topic, partition_id, record_offset)
);
