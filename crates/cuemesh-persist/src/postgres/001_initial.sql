-- CueMesh PostgreSQL schema version 1.

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    closed_at TEXT
);
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    seq BIGINT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    agent_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'api',
    thread_id TEXT,
    worker_id TEXT,
    execution_dir TEXT,
    prompt TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts BIGINT NOT NULL,
    max_attempts BIGINT NOT NULL,
    run_after TEXT NOT NULL,
    lease_until TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT
);
CREATE INDEX IF NOT EXISTS tasks_due_idx ON tasks(status, run_after, lease_until);
CREATE TABLE IF NOT EXISTS usage_records (
    id TEXT PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    agent_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    source TEXT NOT NULL,
    input_tokens BIGINT NOT NULL,
    output_tokens BIGINT NOT NULL,
    input_bytes BIGINT NOT NULL,
    output_bytes BIGINT NOT NULL,
    cost_micros BIGINT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS usage_created_idx ON usage_records(created_at);
CREATE INDEX IF NOT EXISTS usage_agent_idx ON usage_records(agent_id, created_at);
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    agent_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    skill_id TEXT,
    server_id TEXT,
    tool TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    seq BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    data_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(session_id, seq)
);
CREATE TABLE IF NOT EXISTS approvals (
    id TEXT PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    run_id TEXT REFERENCES runs(id),
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    created_at TEXT NOT NULL,
    decided_at TEXT,
    decided_by TEXT
);
CREATE TABLE IF NOT EXISTS prompt_requests (
    session_id TEXT NOT NULL REFERENCES sessions(id),
    key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    PRIMARY KEY(session_id, key)
);
CREATE TABLE IF NOT EXISTS session_imports (
    agent_id TEXT NOT NULL,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    PRIMARY KEY(agent_id, source, external_id)
);
CREATE INDEX IF NOT EXISTS tasks_session_status ON tasks(session_id, status);
CREATE TABLE IF NOT EXISTS agent_plugin_overrides (
    agent_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    enabled BIGINT NOT NULL CHECK (enabled IN (0, 1)),
    PRIMARY KEY(agent_id, plugin_id)
);
CREATE TABLE IF NOT EXISTS channel_inbox (
    channel_id TEXT NOT NULL,
    platform_event_id TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    PRIMARY KEY(channel_id, platform_event_id)
);
CREATE TABLE IF NOT EXISTS channel_sessions (
    channel_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    PRIMARY KEY(channel_id, conversation_id, agent_id)
);

ALTER TABLE tasks ADD COLUMN lease_owner TEXT;
ALTER TABLE tasks ADD COLUMN options_json TEXT;
ALTER TABLE tasks ADD COLUMN context_json TEXT;
ALTER TABLE tasks ADD COLUMN waiting_reason TEXT;
ALTER TABLE messages ADD COLUMN context_json TEXT;
CREATE UNIQUE INDEX messages_session_seq ON messages(session_id, seq);

-- Shared queries use flat SQLite-style paths for text JSON fields.
CREATE FUNCTION json_extract(document text, path text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT document::jsonb ->> substring(path FROM 3)
$$;

CREATE TABLE IF NOT EXISTS bots (
            id TEXT PRIMARY KEY, revision BIGINT NOT NULL, config TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS bot_schedules (
            id TEXT NOT NULL, bot_id TEXT NOT NULL REFERENCES bots(id), revision BIGINT NOT NULL,
            interval_seconds BIGINT NOT NULL, start_at BIGINT NOT NULL, enabled BIGINT NOT NULL,
            next_run_at BIGINT NOT NULL, last_run_id TEXT, last_error TEXT, calendar_json TEXT,
            PRIMARY KEY (bot_id, id)
        );
        CREATE INDEX IF NOT EXISTS bot_schedules_due ON bot_schedules(enabled, next_run_at);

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
    invitation_expires BIGINT NOT NULL,
    token_hash TEXT UNIQUE,
    revoked BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS work_items (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    status TEXT NOT NULL,
    revision BIGINT NOT NULL,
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
    enabled BIGINT NOT NULL DEFAULT 1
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
    seq BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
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
    version BIGINT NOT NULL,
    sha256 TEXT NOT NULL,
    bytes BYTEA NOT NULL,
    actor_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(artifact_id, version)
);
CREATE TABLE IF NOT EXISTS work_reviews (
    artifact_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    actor_id TEXT NOT NULL,
    decision TEXT NOT NULL,
    note TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(artifact_id, version),
    FOREIGN KEY(artifact_id, version) REFERENCES work_artifact_versions(artifact_id, version)
);

-- This materializes the insertion order used by the shared Work run listing.
ALTER TABLE work_runs ADD COLUMN rowid BIGINT GENERATED ALWAYS AS IDENTITY;

CREATE TABLE IF NOT EXISTS inbox_items (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    agent_id TEXT,
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    preview TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    target TEXT NOT NULL CHECK (target::jsonb IS NOT NULL),
    activity_revision BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    read_through BIGINT NOT NULL DEFAULT 0,
    pinned BIGINT NOT NULL DEFAULT 0,
    archived BIGINT NOT NULL DEFAULT 0,
    pending BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS inbox_order ON inbox_items(archived, pinned DESC, activity_revision DESC);
CREATE TABLE IF NOT EXISTS inbox_changes (
    seq BIGINT PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_settings (
    key TEXT PRIMARY KEY,
    revision BIGINT NOT NULL,
    value TEXT NOT NULL CHECK (value::jsonb IS NOT NULL)
);
CREATE VIEW inbox_counts AS
    SELECT json_build_object(
        'active_unread', COUNT(*) FILTER (WHERE archived = 0 AND read_through < activity_revision),
        'pending_approvals', COUNT(*) FILTER (WHERE kind = 'approval' AND pending = 1)
    )::text AS payload FROM inbox_items;
CREATE VIEW inbox_payload AS
    SELECT *,
        json_build_object(
            'id', id, 'kind', kind, 'agent_id', agent_id, 'source', source,
            'title', title, 'preview', preview, 'updated_at', updated_at,
            'target', target::jsonb, 'activity_revision', activity_revision,
            'revision', revision, 'read_through', read_through,
            'unread', (read_through < activity_revision),
            'pinned', (pinned <> 0),
            'archived', (archived <> 0),
            'pending', (pending <> 0)
        )::text AS payload
    FROM inbox_items;
CREATE VIEW inbox_next_revision AS
    SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM inbox_changes;

CREATE FUNCTION cuemesh_inbox_change_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_build_object('item', inbox_payload.payload::jsonb, 'counts', inbox_counts.payload::jsonb)::text
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_change_insert AFTER INSERT ON inbox_items FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_change_insert();

CREATE FUNCTION cuemesh_inbox_change_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_build_object('item', inbox_payload.payload::jsonb, 'counts', inbox_counts.payload::jsonb)::text
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_change_update AFTER UPDATE ON inbox_items FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_change_update();

CREATE FUNCTION cuemesh_inbox_conversation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, read_through)
    SELECT
        'conversation:' || s.id, 'conversation', s.agent_id, COALESCE(t.source, 'import'),
        COALESCE((SELECT substr(content, 1, 120) FROM messages
                  WHERE session_id = s.id AND role = 'user' ORDER BY seq LIMIT 1), 'Conversation'),
        substr(m.content, 1, 240), NEW.created_at,
        json_build_object('session_id', s.id, 'message_seq', m.seq, 'run_id', t.id)::text,
        n, n, CASE WHEN NEW.event_type = 'session.imported' THEN n ELSE 0 END
    FROM sessions s JOIN messages m ON m.session_id = s.id
    LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND (
        (NEW.event_type = 'session.imported' AND m.seq = (
            SELECT MAX(seq) FROM messages WHERE session_id = s.id))
        OR (NEW.event_type = 'message.created' AND m.id = json_extract(NEW.data_json, '$.message_id')
            AND t.source <> 'provider-check'
            AND (m.role = 'assistant' OR t.source IN ('feishu', 'wecom', 'bridge')))
    )
    ON CONFLICT(id) DO UPDATE SET
        source=excluded.source, preview=excluded.preview, updated_at=excluded.updated_at,
        target=excluded.target, activity_revision=excluded.activity_revision,
        revision=excluded.revision, archived=0;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_conversation AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type IN ('message.created', 'session.imported'))
    EXECUTE FUNCTION cuemesh_inbox_conversation();

CREATE FUNCTION cuemesh_inbox_run_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision)
    SELECT
        CASE WHEN NEW.event_type = 'channel.reply.failed' THEN 'delivery_issue:' || NEW.id ELSE 'run_outcome:' || t.id END,
        CASE WHEN NEW.event_type = 'channel.reply.failed' THEN 'delivery_issue' ELSE 'run_outcome' END,
        s.agent_id, COALESCE(t.source, json_extract(NEW.data_json, '$.channel_id'), 'channel'),
        CASE NEW.event_type WHEN 'prompt.completed' THEN 'Run completed'
             WHEN 'prompt.failed' THEN 'Run failed' ELSE 'Channel reply failed' END,
        substr(COALESCE(json_extract(NEW.data_json, '$.error'), t.prompt, ''), 1, 240), NEW.created_at,
        json_build_object('session_id', s.id, 'run_id', t.id, 'channel_id', json_extract(NEW.data_json, '$.channel_id'))::text,
        n, n
    FROM sessions s LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND (
        NEW.event_type = 'channel.reply.failed'
        OR (t.source <> 'provider-check'
            AND (NEW.event_type = 'prompt.failed' OR t.source NOT IN ('web', 'feishu', 'wecom', 'bridge', 'ag-ui', 'a2a')))
    )
    ON CONFLICT(id) DO NOTHING;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_run_outcome AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type IN ('prompt.completed', 'prompt.failed', 'channel.reply.failed'))
    EXECUTE FUNCTION cuemesh_inbox_run_outcome();

CREATE FUNCTION cuemesh_inbox_team_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'run_outcome:' || NEW.id, 'run_outcome', NEW.agent_id, NEW.source,
        CASE NEW.status WHEN 'completed' THEN 'Team run completed' ELSE 'Team run failed' END,
        substr(COALESCE(NEW.last_error, NEW.prompt), 1, 240), NEW.updated_at,
        json_build_object('team_run_id', NEW.id, 'instance_id', json_extract(NEW.context_json, '$.instance_id'))::text,
        n, n, 0
    FROM inbox_next_revision WHERE true
    ON CONFLICT(id) DO NOTHING;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_team_outcome AFTER UPDATE OF status ON tasks FOR EACH ROW
    WHEN (NEW.kind = 'team' AND NEW.status IN ('completed', 'failed') AND OLD.status <> NEW.status)
    EXECUTE FUNCTION cuemesh_inbox_team_outcome();

CREATE FUNCTION cuemesh_inbox_approval_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'approval:' || NEW.id, 'approval', (SELECT agent_id FROM sessions WHERE id=NEW.session_id), 'approval', 'Approval requested',
        substr(NEW.summary, 1, 240), NEW.created_at,
        json_build_object('approval_id', NEW.id, 'run_id', NEW.run_id, 'session_id', NEW.session_id)::text,
        n, n, (NEW.status = 'pending')::integer
    FROM inbox_next_revision;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_approval_insert AFTER INSERT ON approvals FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_approval_insert();

CREATE FUNCTION cuemesh_inbox_approval_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE inbox_items SET
        title='Approval ' || NEW.status,
        pending=(NEW.status = 'pending')::integer,
        updated_at=COALESCE(NEW.decided_at, NEW.created_at),
        activity_revision=(SELECT n FROM inbox_next_revision),
        revision=(SELECT n FROM inbox_next_revision)
    WHERE id = 'approval:' || NEW.id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_approval_update AFTER UPDATE ON approvals FOR EACH ROW
    WHEN (NEW.status <> OLD.status)
    EXECUTE FUNCTION cuemesh_inbox_approval_update();
