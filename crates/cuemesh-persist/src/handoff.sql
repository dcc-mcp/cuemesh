-- Shared SQLite and PostgreSQL migration. Local execution state only.
CREATE TABLE IF NOT EXISTS handoffs (
    handoff_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL,
    parent_handoff_id TEXT,
    depth BIGINT NOT NULL,
    source_session_id TEXT,
    source_run_id TEXT,
    target_session_id TEXT NOT NULL,
    target_run_id TEXT NOT NULL UNIQUE,
    target_agent_id TEXT NOT NULL,
    target_dcc_instance TEXT,
    idempotency_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued','running','waiting','needs_input','completed','failed','cancelled')),
    revision BIGINT NOT NULL,
    result_ref TEXT,
    wake_run_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source_session_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS handoffs_target ON handoffs(target_session_id, created_at);
CREATE INDEX IF NOT EXISTS handoffs_source_run ON handoffs(source_run_id, depth);
CREATE INDEX IF NOT EXISTS handoffs_pending ON handoffs(source_session_id, handoff_id)
    WHERE wake_run_id IS NULL AND status IN ('completed','failed','cancelled','needs_input');
CREATE TABLE IF NOT EXISTS handoff_audit (
    handoff_id TEXT NOT NULL REFERENCES handoffs(handoff_id),
    revision BIGINT NOT NULL,
    status TEXT NOT NULL,
    result_ref TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY(handoff_id, revision)
);
