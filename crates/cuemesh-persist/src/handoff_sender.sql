-- The handoff already owns UNIQUE(source_session_id, idempotency_key).
-- Keep its sender snapshot and managed receipt together, separate from prompts.
CREATE TABLE IF NOT EXISTS handoff_senders (
    handoff_id TEXT PRIMARY KEY REFERENCES handoffs(handoff_id),
    agent_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL
);

-- Move only matching legacy managed receipts. Prefer the source run or
-- incoming handoff over the session owner when recovering a historical ID.
INSERT INTO handoff_senders(handoff_id, agent_id, fingerprint)
SELECT h.handoff_id, COALESCE(t.agent_id, p.target_agent_id, s.agent_id), r.fingerprint
FROM handoffs h
JOIN prompt_requests r ON r.session_id=h.target_session_id
    AND r.key=h.idempotency_key AND r.task_id=h.target_run_id
JOIN sessions s ON s.id=h.source_session_id
LEFT JOIN tasks t ON t.id=h.source_run_id AND t.session_id=h.source_session_id
LEFT JOIN handoffs p ON p.handoff_id=h.parent_handoff_id AND p.target_session_id=h.source_session_id
WHERE h.target_session_id<>''
ON CONFLICT(handoff_id) DO NOTHING;

DELETE FROM prompt_requests WHERE EXISTS (
    SELECT 1 FROM handoffs h JOIN handoff_senders r ON r.handoff_id=h.handoff_id
    WHERE h.target_run_id=prompt_requests.task_id AND h.target_session_id=prompt_requests.session_id
      AND h.idempotency_key=prompt_requests.key AND r.fingerprint=prompt_requests.fingerprint
);

-- Keep pre-redaction request identity separate from display and execution text.
CREATE TABLE IF NOT EXISTS steer_receipts (
    input_id TEXT PRIMARY KEY REFERENCES steer_inputs(input_id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL
);
