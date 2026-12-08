-- ADR 0004 hybrid sync. Mirrors sync.sql; identity allocation is native here.
CREATE TABLE sync_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    node_id TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'off' CHECK (role IN ('off', 'node', 'hub')),
    hub_lineage TEXT,
    hub_origin TEXT
);
INSERT INTO sync_identity(singleton, node_id, role) VALUES (1, gen_random_uuid()::text, 'off');
CREATE TABLE sync_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    pushed_through BIGINT NOT NULL DEFAULT 0,
    pull_after BIGINT NOT NULL DEFAULT 0,
    backfill_stage TEXT NOT NULL DEFAULT '',
    backfill_cursor TEXT NOT NULL DEFAULT '',
    backfill_done BIGINT NOT NULL DEFAULT 0,
    last_success_at TEXT,
    last_error_code TEXT
);
INSERT INTO sync_state(singleton) VALUES (1);
-- Sequences are allocated under the shared write reservation, so commit order
-- equals seq order and a reader's MAX(seq) is a safe change-feed cursor.
CREATE TABLE sync_log (
    seq BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    origin_node TEXT,
    origin_seq BIGINT,
    payload_digest TEXT NOT NULL
);
CREATE UNIQUE INDEX sync_log_origin ON sync_log(origin_node, origin_seq)
    WHERE origin_node IS NOT NULL;
CREATE INDEX sync_log_local_entity ON sync_log(entity_key, kind)
    WHERE origin_node IS NULL;
CREATE TABLE sync_inbox (
    node_id TEXT NOT NULL,
    origin_seq BIGINT NOT NULL,
    digest TEXT NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY(node_id, origin_seq)
);
CREATE TABLE sync_conflicts (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    local TEXT,
    server TEXT,
    code TEXT NOT NULL,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    resolution TEXT
);
CREATE INDEX sync_conflicts_open ON sync_conflicts(entity_key, kind) WHERE resolved_at IS NULL;
CREATE TABLE sync_subscription_map (
    id TEXT PRIMARY KEY,
    hub_revision BIGINT NOT NULL
);
CREATE TABLE session_homes (
    session_id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL
);
CREATE INDEX session_homes_node ON session_homes(node_id);
CREATE TABLE sync_remote_runs (
    node_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    origin_seq BIGINT NOT NULL,
    PRIMARY KEY(node_id, run_id)
);
