-- PostgreSQL migration 008; also applied during idempotent SQLite migration.
-- ADR 0006. Lineage is execution state and is never synchronized to a hub.
CREATE TABLE IF NOT EXISTS run_lineage (
    run_id TEXT PRIMARY KEY,
    parent_run_id TEXT NOT NULL,
    on_parent_cancel TEXT NOT NULL DEFAULT 'request_cancel',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS run_lineage_children ON run_lineage(parent_run_id, run_id);

-- A workspace event source authorizes events, not owner actions. Producers sign
-- with Standard Webhooks headers; CueMesh fans one event out to every enabled
-- trigger in the workspace with a matching event type.
CREATE TABLE IF NOT EXISTS work_event_sources (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    secret_env TEXT NOT NULL,
    enabled BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS work_event_sources_by_workspace ON work_event_sources(workspace_id, id);
