WITH candidates AS MATERIALIZED (
    SELECT 'conversation:' || s.id AS id, 'conversation' AS kind, s.agent_id,
        'history' AS source,
        COALESCE((SELECT substr(content,1,120) FROM messages
                  WHERE session_id=s.id AND role='user' ORDER BY seq LIMIT 1),'Conversation') AS title,
        substr(m.content,1,240) AS preview, s.updated_at,
        json_object('session_id',s.id,'message_seq',m.seq,'run_id',NULL) AS target,
        0 AS pending
    FROM sessions s JOIN messages m ON m.id = (
        SELECT id FROM messages WHERE session_id=s.id ORDER BY seq DESC, created_at DESC, id DESC LIMIT 1)
    WHERE NOT EXISTS (SELECT 1 FROM inbox_items WHERE id='conversation:' || s.id)
      AND NOT EXISTS (SELECT 1 FROM tasks WHERE session_id=s.id AND source='provider-check')
    UNION ALL
    SELECT 'approval:' || a.id, 'approval', s.agent_id, 'approval',
        'Approval ' || a.status, substr(a.summary,1,240),
        COALESCE(a.decided_at,a.created_at),
        json_object('approval_id',a.id,'run_id',a.run_id,'session_id',a.session_id),
        a.status='pending'
    FROM approvals a LEFT JOIN sessions s ON s.id=a.session_id
    WHERE NOT EXISTS (SELECT 1 FROM inbox_items WHERE id='approval:' || a.id)
    UNION ALL
    SELECT 'runtime_approval:' || json_extract(req.data_json,'$.run_id') || ':' || json_extract(req.data_json,'$.approval_id'),
        'approval', s.agent_id, 'runtime_approval',
        COALESCE(NULLIF(json_extract(req.data_json,'$.title'),''),'Input requested'),
        substr(COALESCE(json_extract(req.data_json,'$.detail'),json_extract(req.data_json,'$.title'),''),1,240),
        req.created_at,
        json_object('approval_id',json_extract(req.data_json,'$.approval_id'),'run_id',json_extract(req.data_json,'$.run_id'),'session_id',req.session_id,'runtime_approval',json('true')),
        1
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
          OR julianday(json_extract(req.data_json,'$.expires_at')) > julianday('now')
      )
      AND NOT EXISTS (
          SELECT 1 FROM inbox_items
          WHERE id='runtime_approval:' || json_extract(req.data_json,'$.run_id') || ':' || json_extract(req.data_json,'$.approval_id')
      )
    UNION ALL
    SELECT 'run_outcome:' || t.id, 'run_outcome', t.agent_id, t.source,
        CASE t.status WHEN 'completed' THEN 'Team run completed' ELSE 'Team run failed' END,
        substr(COALESCE(t.last_error,t.prompt),1,240), t.updated_at,
        json_object('team_run_id',t.id,'instance_id',json_extract(t.context_json,'$.instance_id')), 0
    FROM tasks t WHERE t.kind='team' AND t.status IN ('completed','failed')
      AND NOT EXISTS (SELECT 1 FROM inbox_items WHERE id='run_outcome:' || t.id)
), numbered AS MATERIALIZED (
    SELECT *, (SELECT n - 1 FROM inbox_next_revision) + ROW_NUMBER() OVER (ORDER BY updated_at, id) AS rev
    FROM candidates
)
INSERT INTO inbox_items
    (id,kind,agent_id,source,title,preview,updated_at,target,activity_revision,revision,read_through,pending)
SELECT id,kind,agent_id,source,title,preview,updated_at,target,rev,rev,CASE WHEN pending THEN 0 ELSE rev END,pending
FROM numbered WHERE true ON CONFLICT(id) DO NOTHING;
