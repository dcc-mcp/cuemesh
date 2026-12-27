CREATE TABLE IF NOT EXISTS inbox_items (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    agent_id TEXT,
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    preview TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    target TEXT NOT NULL CHECK(json_valid(target)),
    activity_revision INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    read_through INTEGER NOT NULL DEFAULT 0,
    pinned INTEGER NOT NULL DEFAULT 0,
    archived INTEGER NOT NULL DEFAULT 0,
    pending INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS inbox_order ON inbox_items(archived, pinned DESC, activity_revision DESC);
CREATE TABLE IF NOT EXISTS inbox_changes (
    seq INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_settings (
    key TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    value TEXT NOT NULL CHECK(json_valid(value))
);
-- Materialized badge counters. Maintained by the inbox_items triggers below
-- inside the same write transaction as the item change that moves them. Both
-- the change-log snapshot view (`inbox_counts`) and the page read path resolve
-- counts from this single row in O(1) instead of scanning the whole inbox table.
DROP TRIGGER IF EXISTS inbox_change_insert;
DROP TRIGGER IF EXISTS inbox_change_update;
DROP TRIGGER IF EXISTS inbox_counters_delete;
DROP VIEW IF EXISTS inbox_counts;
CREATE TABLE IF NOT EXISTS inbox_counters (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_unread INTEGER NOT NULL DEFAULT 0,
    pending_approvals INTEGER NOT NULL DEFAULT 0
);
-- Backfill exactly once: when the counter row is first created (fresh DB or
-- migration of an older DB). Later startups keep the transactionally
-- maintained values and skip this full-table scan.
INSERT INTO inbox_counters (id, active_unread, pending_approvals)
SELECT 1,
    (SELECT COUNT(*) FROM inbox_items WHERE archived = 0 AND read_through < activity_revision),
    (SELECT COUNT(*) FROM inbox_items WHERE kind = 'approval' AND pending = 1)
WHERE NOT EXISTS (SELECT 1 FROM inbox_counters WHERE id = 1);
CREATE VIEW inbox_counts AS
    SELECT json_object(
        'active_unread', active_unread,
        'pending_approvals', pending_approvals
    ) AS payload FROM inbox_counters WHERE id = 1;
CREATE VIEW IF NOT EXISTS inbox_payload AS
    SELECT *,
        json_object(
            'id', id, 'kind', kind, 'agent_id', agent_id, 'source', source,
            'title', title, 'preview', preview, 'updated_at', updated_at,
            'target', json(target), 'activity_revision', activity_revision,
            'revision', revision, 'read_through', read_through,
            'unread', json(CASE WHEN read_through < activity_revision THEN 'true' ELSE 'false' END),
            'pinned', json(CASE WHEN pinned THEN 'true' ELSE 'false' END),
            'archived', json(CASE WHEN archived THEN 'true' ELSE 'false' END),
            'pending', json(CASE WHEN pending THEN 'true' ELSE 'false' END)
        ) AS payload
    FROM inbox_items;
-- AFTER triggers compute the counter delta from OLD/NEW so every path
-- (plain INSERT, INSERT ... ON CONFLICT DO UPDATE, ON CONFLICT DO NOTHING,
-- direct UPDATE) adjusts the row exactly once, in the writer transaction.
-- active_unread = archived = 0 AND read_through < activity_revision;
-- pending_approvals = kind = 'approval' AND pending = 1 (independent of read state).
CREATE TRIGGER IF NOT EXISTS inbox_change_insert AFTER INSERT ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread + (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision),
        pending_approvals = pending_approvals + (NEW.kind = 'approval' AND NEW.pending = 1)
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_object('item', json(inbox_payload.payload), 'counts', json(inbox_counts.payload))
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS inbox_change_update AFTER UPDATE ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread
            + (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision)
            - (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision),
        pending_approvals = pending_approvals
            + (NEW.kind = 'approval' AND NEW.pending = 1)
            - (OLD.kind = 'approval' AND OLD.pending = 1)
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_object('item', json(inbox_payload.payload), 'counts', json(inbox_counts.payload))
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS inbox_counters_delete AFTER DELETE ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread - (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision),
        pending_approvals = pending_approvals - (OLD.kind = 'approval' AND OLD.pending = 1)
    WHERE id = 1;
END;
CREATE VIEW IF NOT EXISTS inbox_next_revision AS
    SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM inbox_changes;
DROP TRIGGER IF EXISTS inbox_conversation;
CREATE TRIGGER inbox_conversation AFTER INSERT ON events
WHEN NEW.event_type IN ('message.created', 'session.imported')
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, read_through)
    SELECT
        'conversation:' || s.id, 'conversation', s.agent_id, COALESCE(t.source, 'import'),
        COALESCE((SELECT substr(content, 1, 120) FROM messages
                  WHERE session_id = s.id AND role = 'user' ORDER BY seq LIMIT 1), 'Conversation'),
        substr(m.content, 1, 240), NEW.created_at,
        json_object('session_id', s.id, 'message_seq', m.seq, 'run_id', t.id),
        n, n, CASE WHEN NEW.event_type = 'session.imported' THEN n ELSE 0 END
    FROM sessions s JOIN messages m ON m.session_id = s.id
    LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND (
        (NEW.event_type = 'session.imported' AND m.seq = (
            SELECT MAX(seq) FROM messages WHERE session_id = s.id))
        OR (NEW.event_type = 'message.created' AND m.id = json_extract(NEW.data_json, '$.message_id')
            AND t.source <> 'provider-check'
            AND (m.role = 'assistant' OR t.source IN ('feishu', 'wecom', 'bridge'))
            AND NOT (
                COALESCE(t.source, '') = 'schedule'
                AND COALESCE(t.notification, '') = 'silent'
                AND m.role = 'assistant'
                AND t.waiting_reason IS NULL
                AND t.last_error IS NULL
                AND NOT EXISTS (
                    SELECT 1 FROM approvals a WHERE a.run_id = t.id AND a.status = 'pending'
                )
                AND NOT EXISTS (
                    SELECT 1 FROM events req
                    WHERE req.event_type = 'prompt.approval.requested'
                      AND json_extract(req.data_json, '$.run_id') = t.id
                      AND NOT EXISTS (
                          SELECT 1 FROM events res
                          WHERE res.event_type = 'prompt.approval.resolved'
                            AND json_extract(res.data_json, '$.run_id') = t.id
                            AND json_extract(res.data_json, '$.approval_id') = json_extract(req.data_json, '$.approval_id')
                      )
                )
            ))
    )
    ON CONFLICT(id) DO UPDATE SET
        source=excluded.source, preview=excluded.preview, updated_at=excluded.updated_at,
        target=excluded.target, activity_revision=excluded.activity_revision,
        revision=excluded.revision, archived=0;
END;
DROP TRIGGER IF EXISTS inbox_run_outcome;
CREATE TRIGGER inbox_run_outcome AFTER INSERT ON events
WHEN NEW.event_type IN ('prompt.completed', 'prompt.failed', 'channel.reply.failed')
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
        json_object('session_id', s.id, 'run_id', t.id, 'channel_id', json_extract(NEW.data_json, '$.channel_id')),
        n, n
    FROM sessions s LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND (
        NEW.event_type = 'channel.reply.failed'
        OR (t.source <> 'provider-check'
            AND (NEW.event_type = 'prompt.failed'
                OR (t.source NOT IN ('web', 'feishu', 'wecom', 'bridge', 'ag-ui', 'a2a')
                    AND NOT (
                        COALESCE(t.source, '') = 'schedule'
                        AND COALESCE(t.notification, '') = 'silent'
                        AND t.status = 'completed'
                        AND t.completed_at IS NOT NULL
                        AND t.waiting_reason IS NULL
                        AND t.last_error IS NULL
                        AND NOT EXISTS (
                            SELECT 1 FROM approvals a WHERE a.run_id = t.id AND a.status = 'pending'
                        )
                        AND NOT EXISTS (
                            SELECT 1 FROM events req
                            WHERE req.event_type = 'prompt.approval.requested'
                              AND json_extract(req.data_json, '$.run_id') = t.id
                              AND NOT EXISTS (
                                  SELECT 1 FROM events res
                                  WHERE res.event_type = 'prompt.approval.resolved'
                                    AND json_extract(res.data_json, '$.run_id') = t.id
                                    AND json_extract(res.data_json, '$.approval_id') = json_extract(req.data_json, '$.approval_id')
                              )
                        )
                    ))))
    )
    ON CONFLICT(id) DO NOTHING;
END;
CREATE TRIGGER IF NOT EXISTS inbox_team_outcome AFTER UPDATE OF status ON tasks
WHEN NEW.kind = 'team' AND NEW.status IN ('completed', 'failed') AND OLD.status <> NEW.status
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'run_outcome:' || NEW.id, 'run_outcome', NEW.agent_id, NEW.source,
        CASE NEW.status WHEN 'completed' THEN 'Team run completed' ELSE 'Team run failed' END,
        substr(COALESCE(NEW.last_error, NEW.prompt), 1, 240), NEW.updated_at,
        json_object('team_run_id', NEW.id, 'instance_id', json_extract(NEW.context_json, '$.instance_id')),
        n, n, 0
    FROM inbox_next_revision WHERE true
    ON CONFLICT(id) DO NOTHING;
END;
CREATE TRIGGER IF NOT EXISTS inbox_approval_insert AFTER INSERT ON approvals BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'approval:' || NEW.id, 'approval', (SELECT agent_id FROM sessions WHERE id=NEW.session_id), 'approval', 'Approval requested',
        substr(NEW.summary, 1, 240), NEW.created_at,
        json_object('approval_id', NEW.id, 'run_id', NEW.run_id, 'session_id', NEW.session_id),
        n, n, NEW.status = 'pending'
    FROM inbox_next_revision;
END;
CREATE TRIGGER IF NOT EXISTS inbox_approval_update AFTER UPDATE ON approvals
WHEN NEW.status <> OLD.status
BEGIN
    UPDATE inbox_items SET
        title='Approval ' || NEW.status,
        pending=NEW.status = 'pending',
        updated_at=COALESCE(NEW.decided_at, NEW.created_at),
        activity_revision=(SELECT n FROM inbox_next_revision),
        revision=(SELECT n FROM inbox_next_revision)
    WHERE id = 'approval:' || NEW.id;
END;
DROP TRIGGER IF EXISTS inbox_runtime_approval_insert;
CREATE TRIGGER inbox_runtime_approval_insert AFTER INSERT ON events
WHEN NEW.event_type = 'prompt.approval.requested'
 AND json_extract(NEW.data_json, '$.run_id') IS NOT NULL
 AND json_extract(NEW.data_json, '$.approval_id') IS NOT NULL
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT
        'runtime_approval:' || json_extract(NEW.data_json, '$.run_id') || ':' || json_extract(NEW.data_json, '$.approval_id'),
        'approval',
        s.agent_id,
        'runtime_approval',
        COALESCE(NULLIF(json_extract(NEW.data_json, '$.title'), ''), 'Input requested'),
        substr(COALESCE(json_extract(NEW.data_json, '$.detail'), json_extract(NEW.data_json, '$.title'), ''), 1, 240),
        NEW.created_at,
        json_object(
            'approval_id', json_extract(NEW.data_json, '$.approval_id'),
            'run_id', json_extract(NEW.data_json, '$.run_id'),
            'session_id', NEW.session_id,
            'runtime_approval', json('true')
        ),
        n, n,
        CASE WHEN EXISTS (
            SELECT 1 FROM events res
            WHERE res.event_type = 'prompt.approval.resolved'
              AND json_extract(res.data_json, '$.run_id') = json_extract(NEW.data_json, '$.run_id')
              AND json_extract(res.data_json, '$.approval_id') = json_extract(NEW.data_json, '$.approval_id')
        ) THEN 0 ELSE 1 END
    FROM sessions s
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id
      AND NOT EXISTS (
          SELECT 1 FROM tasks t
          WHERE t.id = json_extract(NEW.data_json, '$.run_id')
            AND t.status IN ('completed', 'failed', 'cancelled')
      )
      AND (
          json_extract(NEW.data_json, '$.expires_at') IS NULL
          OR julianday(json_extract(NEW.data_json, '$.expires_at')) > julianday('now')
      )
    ON CONFLICT(id) DO NOTHING;
END;
DROP TRIGGER IF EXISTS inbox_runtime_approval_resolve;
CREATE TRIGGER inbox_runtime_approval_resolve AFTER INSERT ON events
WHEN NEW.event_type = 'prompt.approval.resolved'
 AND json_extract(NEW.data_json, '$.run_id') IS NOT NULL
 AND json_extract(NEW.data_json, '$.approval_id') IS NOT NULL
BEGIN
    UPDATE inbox_items SET
        title = CASE WHEN json_extract(NEW.data_json, '$.outcome') = 'expired'
                     THEN 'Input expired' ELSE 'Input resolved' END,
        pending = 0,
        updated_at = NEW.created_at,
        activity_revision = (SELECT n FROM inbox_next_revision),
        revision = (SELECT n FROM inbox_next_revision)
    WHERE id = 'runtime_approval:' || json_extract(NEW.data_json, '$.run_id') || ':' || json_extract(NEW.data_json, '$.approval_id')
      AND pending = 1;
END;
DROP TRIGGER IF EXISTS inbox_runtime_approval_terminal;
CREATE TRIGGER inbox_runtime_approval_terminal AFTER UPDATE OF status ON tasks
WHEN NEW.status IN ('completed', 'failed', 'cancelled') AND OLD.status <> NEW.status
BEGIN
    UPDATE inbox_items SET
        title = 'Input expired',
        pending = 0,
        updated_at = NEW.updated_at,
        activity_revision = pending_items.rev,
        revision = pending_items.rev
    FROM (
        SELECT id,
               (SELECT n - 1 FROM inbox_next_revision) + ROW_NUMBER() OVER (ORDER BY updated_at, id) AS rev
        FROM inbox_items
        WHERE source = 'runtime_approval'
          AND pending = 1
          AND json_extract(target, '$.run_id') = NEW.id
    ) AS pending_items
    WHERE inbox_items.id = pending_items.id;
END;
