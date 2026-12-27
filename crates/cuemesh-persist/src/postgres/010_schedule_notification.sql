ALTER TABLE tasks ADD COLUMN notification TEXT;

CREATE OR REPLACE FUNCTION cuemesh_inbox_conversation() RETURNS trigger LANGUAGE plpgsql AS $$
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
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION cuemesh_inbox_run_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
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
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION cuemesh_inbox_runtime_approval_insert() RETURNS trigger LANGUAGE plpgsql AS $$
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
        json_build_object(
            'approval_id', json_extract(NEW.data_json, '$.approval_id'),
            'run_id', json_extract(NEW.data_json, '$.run_id'),
            'session_id', NEW.session_id,
            'runtime_approval', true
        )::text,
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
          OR NULLIF(json_extract(NEW.data_json, '$.expires_at'), '')::timestamptz > NOW()
      )
    ON CONFLICT(id) DO NOTHING;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS inbox_runtime_approval_insert ON events;
CREATE TRIGGER inbox_runtime_approval_insert AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type = 'prompt.approval.requested'
          AND json_extract(NEW.data_json, '$.run_id') IS NOT NULL
          AND json_extract(NEW.data_json, '$.approval_id') IS NOT NULL)
    EXECUTE FUNCTION cuemesh_inbox_runtime_approval_insert();

CREATE OR REPLACE FUNCTION cuemesh_inbox_runtime_approval_resolve() RETURNS trigger LANGUAGE plpgsql AS $$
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
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS inbox_runtime_approval_resolve ON events;
CREATE TRIGGER inbox_runtime_approval_resolve AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type = 'prompt.approval.resolved'
          AND json_extract(NEW.data_json, '$.run_id') IS NOT NULL
          AND json_extract(NEW.data_json, '$.approval_id') IS NOT NULL)
    EXECUTE FUNCTION cuemesh_inbox_runtime_approval_resolve();

CREATE OR REPLACE FUNCTION cuemesh_inbox_runtime_approval_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE inbox_items AS i SET
        title = 'Input expired',
        pending = 0,
        updated_at = NEW.updated_at,
        activity_revision = p.rev,
        revision = p.rev
    FROM (
        SELECT id,
               (SELECT n - 1 FROM inbox_next_revision) + ROW_NUMBER() OVER (ORDER BY updated_at, id) AS rev
        FROM inbox_items
        WHERE source = 'runtime_approval'
          AND pending = 1
          AND json_extract(target, '$.run_id') = NEW.id
    ) AS p
    WHERE i.id = p.id;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS inbox_runtime_approval_terminal ON tasks;
CREATE TRIGGER inbox_runtime_approval_terminal AFTER UPDATE OF status ON tasks FOR EACH ROW
    WHEN (NEW.status IN ('completed', 'failed', 'cancelled') AND OLD.status <> NEW.status)
    EXECUTE FUNCTION cuemesh_inbox_runtime_approval_terminal();

WITH candidates AS (
    SELECT 'runtime_approval:' || json_extract(req.data_json,'$.run_id') || ':' || json_extract(req.data_json,'$.approval_id') AS id,
        'approval' AS kind, s.agent_id, 'runtime_approval' AS source,
        COALESCE(NULLIF(json_extract(req.data_json,'$.title'),''),'Input requested') AS title,
        substr(COALESCE(json_extract(req.data_json,'$.detail'),json_extract(req.data_json,'$.title'),''),1,240) AS preview,
        req.created_at AS updated_at,
        json_build_object(
            'approval_id', json_extract(req.data_json,'$.approval_id'),
            'run_id', json_extract(req.data_json,'$.run_id'),
            'session_id', req.session_id,
            'runtime_approval', true
        )::text AS target,
        1 AS pending
    FROM events req LEFT JOIN sessions s ON s.id=req.session_id
    WHERE req.event_type='prompt.approval.requested'
      AND json_extract(req.data_json,'$.run_id') IS NOT NULL
      AND json_extract(req.data_json,'$.approval_id') IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM events res
          WHERE res.event_type='prompt.approval.resolved'
            AND json_extract(res.data_json,'$.run_id')=json_extract(req.data_json,'$.run_id')
            AND json_extract(res.data_json,'$.approval_id')=json_extract(req.data_json,'$.approval_id')
      )
      AND EXISTS (
          SELECT 1 FROM tasks t
          WHERE t.id=json_extract(req.data_json,'$.run_id')
            AND t.status NOT IN ('completed','failed','cancelled')
      )
      AND (
          json_extract(req.data_json,'$.expires_at') IS NULL
          OR NULLIF(json_extract(req.data_json,'$.expires_at'),'')::timestamptz > NOW()
      )
      AND NOT EXISTS (
          SELECT 1 FROM inbox_items
          WHERE id='runtime_approval:' || json_extract(req.data_json,'$.run_id') || ':' || json_extract(req.data_json,'$.approval_id')
      )
), numbered AS (
    SELECT *, (SELECT n - 1 FROM inbox_next_revision) + ROW_NUMBER() OVER (ORDER BY updated_at, id) AS rev
    FROM candidates
)
INSERT INTO inbox_items
    (id,kind,agent_id,source,title,preview,updated_at,target,activity_revision,revision,read_through,pending)
SELECT id,kind,agent_id,source,title,preview,updated_at,target,rev,rev,0,pending
FROM numbered
ON CONFLICT(id) DO NOTHING;
