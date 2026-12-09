-- PostgreSQL migration 009; also applied during idempotent SQLite migration.
-- ADR 0007. A goal bounds a run tree rooted at root_run_id. Execution state;
-- never synchronized to a hub.
CREATE TABLE IF NOT EXISTS run_goals (
    root_run_id TEXT PRIMARY KEY,
    objective TEXT NOT NULL DEFAULT '',
    max_runs BIGINT,
    max_total_tokens BIGINT,
    max_cost_micros BIGINT,
    deadline TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    stop_reason TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
-- Usage is summed per tree through each run's session.
CREATE INDEX IF NOT EXISTS usage_session_idx ON usage_records(session_id);
