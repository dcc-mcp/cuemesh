-- Installed on the first explicit ranked_terms call in this account only.
-- A posting has a durable numeric identity independent of the source rowid.
CREATE VIRTUAL TABLE IF NOT EXISTS recall_terms_fts USING fts5(
    words, identifiers, tokenize='unicode61', content='', contentless_delete=1
);
CREATE TABLE IF NOT EXISTS recall_term_keys (
    docid INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    record_id TEXT NOT NULL,
    bucket TEXT NOT NULL,
    dirty INTEGER NOT NULL DEFAULT 1,
    UNIQUE(source,record_id)
) STRICT;
CREATE INDEX IF NOT EXISTS recall_terms_dirty
    ON recall_term_keys(source,bucket,docid) WHERE dirty=1;

-- A missing row starts discovery. next_id is the first unprocessed primary
-- key in descending order. NULL means that only the dirty queue remains.
CREATE TABLE IF NOT EXISTS recall_term_progress (
    source TEXT NOT NULL,
    agent TEXT NOT NULL,
    session TEXT NOT NULL,
    next_id TEXT,
    PRIMARY KEY(source,agent,session)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS recall_terms_remove AFTER DELETE ON recall_term_keys
WHEN OLD.dirty=0 BEGIN
    DELETE FROM recall_terms_fts WHERE rowid=OLD.docid;
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_stale AFTER UPDATE OF dirty ON recall_term_keys
WHEN OLD.dirty=0 AND NEW.dirty=1 BEGIN
    DELETE FROM recall_terms_fts WHERE rowid=OLD.docid;
END;

-- Source writers need no Rust tokenizer. Retire stale postings in the
-- original transaction and enqueue the identity only. Also cover REPLACE,
-- which can skip the implicit DELETE trigger on the source table.
CREATE TRIGGER IF NOT EXISTS recall_terms_message_insert AFTER INSERT ON messages BEGIN
    DELETE FROM recall_term_keys WHERE source='message' AND record_id=NEW.id;
    INSERT INTO recall_term_keys(source,record_id,bucket)
        SELECT 'message',NEW.id,NEW.session_id
        WHERE NEW.role IN ('user','assistant') AND NEW.seq>=0 AND substr(NEW.id,1,11)<>'compact_cp_';
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_message_update
AFTER UPDATE OF content,id,session_id,role,seq ON messages BEGIN
    DELETE FROM recall_term_keys WHERE source='message' AND record_id=OLD.id
        AND (NEW.id<>OLD.id OR NEW.role NOT IN ('user','assistant')
            OR NEW.seq<0 OR substr(NEW.id,1,11)='compact_cp_');
    INSERT INTO recall_term_keys(source,record_id,bucket)
        SELECT 'message',NEW.id,NEW.session_id
        WHERE NEW.role IN ('user','assistant') AND NEW.seq>=0 AND substr(NEW.id,1,11)<>'compact_cp_'
        ON CONFLICT(source,record_id) DO UPDATE SET bucket=excluded.bucket,dirty=1;
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_message_delete AFTER DELETE ON messages BEGIN
    DELETE FROM recall_term_keys WHERE source='message' AND record_id=OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS recall_terms_memory_insert AFTER INSERT ON agent_memories BEGIN
    DELETE FROM recall_term_keys WHERE source='memory' AND record_id=CAST(NEW.id AS TEXT);
    INSERT INTO recall_term_keys(source,record_id,bucket)
        SELECT 'memory',CAST(NEW.id AS TEXT),NEW.agent_id WHERE NEW.content IS NOT NULL;
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_memory_update
AFTER UPDATE OF content,id,agent_id ON agent_memories BEGIN
    DELETE FROM recall_term_keys WHERE source='memory' AND record_id=CAST(OLD.id AS TEXT)
        AND (NEW.id<>OLD.id OR NEW.content IS NULL);
    INSERT INTO recall_term_keys(source,record_id,bucket)
        SELECT 'memory',CAST(NEW.id AS TEXT),NEW.agent_id WHERE NEW.content IS NOT NULL
        ON CONFLICT(source,record_id) DO UPDATE SET bucket=excluded.bucket,dirty=1;
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_memory_delete AFTER DELETE ON agent_memories BEGIN
    DELETE FROM recall_term_keys WHERE source='memory' AND record_id=CAST(OLD.id AS TEXT);
END;

-- The live visibility join protects every read. Discard discovery cursors
-- when a previously skipped old message might have become visible.
CREATE TRIGGER IF NOT EXISTS recall_terms_session_update
AFTER UPDATE OF id,agent_id,status ON sessions
WHEN OLD.id<>NEW.id OR OLD.agent_id<>NEW.agent_id OR OLD.status<>NEW.status BEGIN
    DELETE FROM recall_term_progress WHERE source='message' AND session IN ('',OLD.id,NEW.id);
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_session_insert AFTER INSERT ON sessions
WHEN EXISTS(SELECT 1 FROM messages WHERE session_id=NEW.id) BEGIN
    DELETE FROM recall_term_progress WHERE source='message' AND session IN ('',NEW.id);
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_visibility_insert AFTER INSERT ON workspace_settings
WHEN NEW.key='session_threads' BEGIN
    DELETE FROM recall_term_progress WHERE source='message';
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_visibility_update AFTER UPDATE OF key,value ON workspace_settings
WHEN OLD.key='session_threads' OR NEW.key='session_threads' BEGIN
    DELETE FROM recall_term_progress WHERE source='message';
END;
CREATE TRIGGER IF NOT EXISTS recall_terms_visibility_delete AFTER DELETE ON workspace_settings
WHEN OLD.key='session_threads' BEGIN
    DELETE FROM recall_term_progress WHERE source='message';
END;
