PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS bronze (
    raw_id INTEGER PRIMARY KEY, source TEXT NOT NULL, digest TEXT NOT NULL,
    payload TEXT NOT NULL, ingested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(source, digest)
);
CREATE TABLE IF NOT EXISTS checkpoints (source TEXT PRIMARY KEY, offset INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS runs (
    run_id INTEGER PRIMARY KEY, started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ended_at TEXT, status TEXT NOT NULL, error TEXT
);
CREATE TABLE IF NOT EXISTS quarantine (
    raw_id INTEGER PRIMARY KEY REFERENCES bronze(raw_id), reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver (
    source TEXT NOT NULL, entity_id TEXT NOT NULL, revision INTEGER NOT NULL,
    effective_at TEXT NOT NULL, payload TEXT NOT NULL, raw_id INTEGER NOT NULL REFERENCES bronze(raw_id),
    PRIMARY KEY(source, entity_id, revision)
);
CREATE TABLE IF NOT EXISTS pipeline_events (
    event_id INTEGER PRIMARY KEY, run_id INTEGER REFERENCES runs(run_id),
    occurred_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    stage TEXT NOT NULL, status TEXT NOT NULL, details TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS corrections (
    correction_id INTEGER PRIMARY KEY, raw_id INTEGER NOT NULL REFERENCES bronze(raw_id),
    payload TEXT NOT NULL, reason TEXT NOT NULL, proposed_by TEXT NOT NULL,
    reviewed_by TEXT, status TEXT NOT NULL CHECK(status IN ('proposed','approved','applied','rejected')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, reviewed_at TEXT, applied_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_correction ON corrections(raw_id)
WHERE status IN ('proposed','approved','applied');
CREATE TABLE IF NOT EXISTS audit_log (
    audit_id INTEGER PRIMARY KEY, occurred_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL, details TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS silver_parent_lookup ON silver(source,entity_id,effective_at);
CREATE INDEX IF NOT EXISTS bronze_source_lookup ON bronze(source,raw_id);
CREATE INDEX IF NOT EXISTS silver_bank_reference ON silver(json_extract(payload,'$.reference'))
WHERE source='payments';

CREATE INDEX IF NOT EXISTS silver_reversal_origin ON silver(json_extract(payload,'$.reverses_payment_id'))
WHERE source='payments';
