CREATE TABLE IF NOT EXISTS issue_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision BIGINT NOT NULL,
    next_seq BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_records (
    id TEXT PRIMARY KEY,
    issue_key TEXT NOT NULL UNIQUE,
    lookup_key TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    status TEXT NOT NULL,
    raw_status TEXT NOT NULL,
    project TEXT,
    project_lookup TEXT,
    kind TEXT NOT NULL,
    raw_type TEXT,
    parent_id TEXT,
    parent_key TEXT,
    priority TEXT,
    assignee TEXT,
    has_pr INTEGER NOT NULL,
    has_external INTEGER NOT NULL,
    search_text TEXT,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS issue_lookup ON issue_records(lookup_key);
CREATE INDEX IF NOT EXISTS issue_page ON issue_records(updated_at DESC, issue_key DESC);
CREATE INDEX IF NOT EXISTS issue_status_page ON issue_records(status, updated_at DESC, issue_key DESC);
CREATE INDEX IF NOT EXISTS issue_raw_status ON issue_records(raw_status);
CREATE INDEX IF NOT EXISTS issue_status_project ON issue_records(status, project);
CREATE INDEX IF NOT EXISTS issue_kind ON issue_records(kind);
CREATE INDEX IF NOT EXISTS issue_raw_type ON issue_records(raw_type);
CREATE INDEX IF NOT EXISTS issue_project_page ON issue_records(project_lookup, updated_at DESC, issue_key DESC);
CREATE INDEX IF NOT EXISTS issue_parent_id ON issue_records(parent_id);
CREATE INDEX IF NOT EXISTS issue_parent_key ON issue_records(parent_key);
CREATE TABLE IF NOT EXISTS issue_terms (
    issue_id TEXT NOT NULL REFERENCES issue_records(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY(issue_id, kind, value)
);
CREATE INDEX IF NOT EXISTS issue_term_lookup ON issue_terms(kind, value, issue_id);
CREATE TABLE IF NOT EXISTS issue_approval_links (
    issue_id TEXT NOT NULL REFERENCES issue_records(id) ON DELETE CASCADE,
    approval_id TEXT NOT NULL REFERENCES approvals(id) ON DELETE CASCADE,
    PRIMARY KEY(issue_id, approval_id)
);
CREATE INDEX IF NOT EXISTS issue_approval_reverse ON issue_approval_links(approval_id);
CREATE INDEX IF NOT EXISTS approval_pending_session ON approvals(session_id, status, created_at DESC, id);
