CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS work_grants (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    label TEXT NOT NULL,
    role TEXT NOT NULL,
    kind TEXT NOT NULL,
    invitation_hash TEXT UNIQUE,
    invitation_expires INTEGER NOT NULL,
    token_hash TEXT UNIQUE,
    revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS work_items (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    status TEXT NOT NULL,
    revision INTEGER NOT NULL,
    assignee TEXT,
    session_id TEXT REFERENCES sessions(id),
    external_source TEXT,
    external_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(workspace_id, external_source, external_id)
);
CREATE INDEX IF NOT EXISTS work_items_by_workspace ON work_items(workspace_id, id);
CREATE TABLE IF NOT EXISTS work_triggers (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    source TEXT NOT NULL,
    event_type TEXT NOT NULL,
    bot_id TEXT,
    secret_env TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS work_deliveries (
    trigger_id TEXT NOT NULL REFERENCES work_triggers(id),
    event_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    item_id TEXT NOT NULL REFERENCES work_items(id),
    run_id TEXT REFERENCES tasks(id),
    received_at TEXT NOT NULL,
    PRIMARY KEY(trigger_id, event_id)
);
CREATE TABLE IF NOT EXISTS work_runs (
    item_id TEXT NOT NULL REFERENCES work_items(id),
    run_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
    request_key TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    PRIMARY KEY(item_id, request_key)
);
CREATE TABLE IF NOT EXISTS work_timeline (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id TEXT NOT NULL REFERENCES work_items(id),
    kind TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    data TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS work_timeline_by_item ON work_timeline(item_id, seq);
CREATE TABLE IF NOT EXISTS work_artifacts (
    id TEXT PRIMARY KEY,
    item_id TEXT NOT NULL REFERENCES work_items(id),
    name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS work_artifact_versions (
    artifact_id TEXT NOT NULL REFERENCES work_artifacts(id),
    version INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    bytes BLOB NOT NULL,
    actor_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(artifact_id, version)
);
CREATE TABLE IF NOT EXISTS work_reviews (
    artifact_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    actor_id TEXT NOT NULL,
    decision TEXT NOT NULL,
    note TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(artifact_id, version),
    FOREIGN KEY(artifact_id, version) REFERENCES work_artifact_versions(artifact_id, version)
);
