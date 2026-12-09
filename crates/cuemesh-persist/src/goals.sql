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
-- Which run produced a usage record. Written with the record when a run
-- completes, so a goal sums its own tree's usage even when several roots share
-- a session. Local execution state, like the lineage it is read with.
CREATE TABLE IF NOT EXISTS run_usage (
    usage_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS run_usage_by_run ON run_usage(run_id);
