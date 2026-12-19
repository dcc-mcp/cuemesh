-- Append-only disposition for declined requests and failed children. Keep
-- original source fields intact even when the report goes to the root.
CREATE TABLE IF NOT EXISTS handoff_returns (
    handoff_id TEXT PRIMARY KEY REFERENCES handoffs(handoff_id),
    main_session_id TEXT,
    reason TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS handoffs_tree ON handoffs(root_id, created_at);
CREATE INDEX IF NOT EXISTS handoff_returns_main ON handoff_returns(main_session_id);
