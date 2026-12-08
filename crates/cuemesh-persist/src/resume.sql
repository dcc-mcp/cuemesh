-- PostgreSQL migration 004; also applied during idempotent SQLite migration.
-- Match the predicates and tie-break ordering of each bounded resume read.
CREATE INDEX IF NOT EXISTS resume_active_tasks ON tasks(session_id, updated_at DESC, id DESC)
    WHERE status IN ('queued','running','retry_wait','cancel_requested');
CREATE INDEX IF NOT EXISTS resume_terminal_tasks ON tasks(session_id, updated_at DESC, id DESC)
    WHERE status IN ('completed','failed','cancelled');
CREATE INDEX IF NOT EXISTS resume_pending_approvals ON approvals(session_id, created_at DESC, id DESC)
    WHERE status='pending';
CREATE INDEX IF NOT EXISTS resume_tool_runs ON runs(session_id, updated_at DESC, id DESC);

-- The historical receipt is immutable. An operator's explicit acknowledgement
-- is a separate fact, never a retry or an assertion the external call succeeded.
CREATE TABLE IF NOT EXISTS prompt_reconciliations (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    session_id TEXT NOT NULL REFERENCES sessions(id),
    note TEXT NOT NULL,
    acknowledged_at TEXT NOT NULL
);
-- Match cuemesh_core::RECONCILIATION_REQUIRED_ERROR. Indexing arbitrary error
-- bodies would duplicate sensitive data and can exceed PostgreSQL key limits.
CREATE INDEX IF NOT EXISTS prompt_uncertain_by_session ON tasks(session_id,updated_at DESC,id DESC)
    WHERE status IN ('failed','cancelled') AND last_error='needs_reconciliation: external prompt outcome unconfirmed; inspect before continuing';
