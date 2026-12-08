-- ADR 0005 hybrid sync (SQLite; idempotent). PostgreSQL migration 007 mirrors it.
-- The node_id is generated once per database lineage (a copied file keeps it).
CREATE TABLE IF NOT EXISTS sync_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    node_id TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'off' CHECK (role IN ('off', 'node', 'hub')),
    hub_lineage TEXT,
    hub_origin TEXT
);
INSERT INTO sync_identity(singleton, node_id, role)
SELECT 1, lower(substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-4' || substr(h, 14, 3) || '-'
    || substr('89ab', 1 + (random() & 3), 1) || substr(h, 18, 3) || '-' || substr(h, 21, 12)), 'off'
FROM (SELECT hex(randomblob(16)) AS h)
WHERE NOT EXISTS (SELECT 1 FROM sync_identity);
CREATE TABLE IF NOT EXISTS sync_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    pushed_through INTEGER NOT NULL DEFAULT 0,
    pull_after INTEGER NOT NULL DEFAULT 0,
    backfill_stage TEXT NOT NULL DEFAULT '',
    backfill_cursor TEXT NOT NULL DEFAULT '',
    backfill_done INTEGER NOT NULL DEFAULT 0,
    last_success_at TEXT,
    last_error_code TEXT
);
INSERT INTO sync_state(singleton) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM sync_state);
-- AUTOINCREMENT: acknowledged outbox rows are deleted, and an origin_seq must
-- never be reused (the hub treats a reused sequence as a restored lineage).
CREATE TABLE IF NOT EXISTS sync_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    origin_node TEXT,
    origin_seq INTEGER,
    payload_digest TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS sync_log_origin ON sync_log(origin_node, origin_seq)
    WHERE origin_node IS NOT NULL;
CREATE INDEX IF NOT EXISTS sync_log_local_entity ON sync_log(entity_key, kind)
    WHERE origin_node IS NULL;
CREATE TABLE IF NOT EXISTS sync_inbox (
    node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL,
    digest TEXT NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY(node_id, origin_seq)
);
CREATE TABLE IF NOT EXISTS sync_conflicts (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    local TEXT,
    server TEXT,
    code TEXT NOT NULL,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    resolution TEXT
);
CREATE INDEX IF NOT EXISTS sync_conflicts_open ON sync_conflicts(entity_key, kind)
    WHERE resolved_at IS NULL;
CREATE TABLE IF NOT EXISTS sync_subscription_map (
    id TEXT PRIMARY KEY NOT NULL,
    hub_revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS session_homes (
    session_id TEXT PRIMARY KEY NOT NULL,
    node_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS session_homes_node ON session_homes(node_id);
CREATE TABLE IF NOT EXISTS sync_remote_runs (
    node_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    origin_seq INTEGER NOT NULL,
    PRIMARY KEY(node_id, run_id)
);
