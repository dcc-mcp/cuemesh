-- Account-local attribution. Gateway session identifiers need not be local
-- sessions, so they live here instead of weakening the legacy foreign key.
CREATE TABLE IF NOT EXISTS usage_details (
    usage_id TEXT PRIMARY KEY REFERENCES usage_records(id) ON DELETE CASCADE,
    at_utc TEXT NOT NULL,
    origin TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'unknown',
    token_basis TEXT NOT NULL DEFAULT 'unknown',
    cost_known BIGINT NOT NULL DEFAULT 0,
    latency_ms BIGINT,
    app TEXT NOT NULL DEFAULT '',
    tenant TEXT NOT NULL DEFAULT '',
    workspace TEXT NOT NULL DEFAULT '',
    route TEXT NOT NULL DEFAULT '',
    service TEXT NOT NULL DEFAULT '',
    gateway_session TEXT,
    run_id TEXT
);
CREATE INDEX IF NOT EXISTS usage_time ON usage_details(at_utc, usage_id);
CREATE INDEX IF NOT EXISTS usage_service ON usage_details(service, at_utc, usage_id);
CREATE INDEX IF NOT EXISTS usage_app ON usage_details(app, at_utc, usage_id);
CREATE INDEX IF NOT EXISTS usage_origin ON usage_details(origin, at_utc, usage_id);
CREATE INDEX IF NOT EXISTS usage_run ON usage_details(run_id);
CREATE INDEX IF NOT EXISTS usage_source ON usage_records(source, created_at);
