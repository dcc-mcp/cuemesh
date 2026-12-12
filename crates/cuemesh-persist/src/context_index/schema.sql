CREATE TABLE IF NOT EXISTS context_records (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    owner        TEXT NOT NULL,
    client_id    TEXT NOT NULL,
    context_id   TEXT NOT NULL,
    record_id    TEXT NOT NULL,
    kind         TEXT NOT NULL,
    summary      TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    UNIQUE (owner, client_id, context_id, record_id)
) STRICT;

-- Every subset of the three optional equality filters has a contiguous
-- owner-prefixed range ending in the cursor, even for very sparse kinds.
CREATE INDEX IF NOT EXISTS context_by_owner ON context_records(owner, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_client ON context_records(owner, client_id, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_context ON context_records(owner, context_id, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_kind ON context_records(owner, kind, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_client_context ON context_records(owner, client_id, context_id, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_client_kind ON context_records(owner, client_id, kind, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_context_kind ON context_records(owner, context_id, kind, seq DESC);
CREATE INDEX IF NOT EXISTS context_by_client_context_kind ON context_records(owner, client_id, context_id, kind, seq DESC);

-- Only token positions and rowids are needed. No second copy of the text.
CREATE VIRTUAL TABLE IF NOT EXISTS context_fts USING fts5(
    terms, tokenize='ascii', content='', contentless_delete=1
);

CREATE TRIGGER IF NOT EXISTS context_records_delete AFTER DELETE ON context_records BEGIN
    DELETE FROM context_fts WHERE rowid = old.seq;
END;
