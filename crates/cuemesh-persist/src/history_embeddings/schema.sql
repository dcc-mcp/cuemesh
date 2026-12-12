-- One local account per database. Source text stays in its canonical table.
-- A NULL vector marks an intentionally skipped (for example redacted) passage.
CREATE TABLE IF NOT EXISTS recall_vectors (
    source TEXT NOT NULL,
    record_id TEXT NOT NULL,
    model TEXT NOT NULL,
    vector BLOB,
    PRIMARY KEY(source,record_id,model)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS recall_message_delete AFTER DELETE ON messages BEGIN
    DELETE FROM recall_vectors WHERE source='message' AND record_id=OLD.id;
END;
CREATE TRIGGER IF NOT EXISTS recall_message_update AFTER UPDATE OF id,session_id,role,content,seq ON messages BEGIN
    DELETE FROM recall_vectors WHERE source='message' AND record_id=OLD.id;
END;
-- SQLite INSERT OR REPLACE need not fire the delete trigger.
CREATE TRIGGER IF NOT EXISTS recall_message_insert AFTER INSERT ON messages BEGIN
    DELETE FROM recall_vectors WHERE source='message' AND record_id=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS recall_memory_delete AFTER DELETE ON agent_memories BEGIN
    DELETE FROM recall_vectors WHERE source='memory' AND record_id=CAST(OLD.id AS TEXT);
END;
CREATE TRIGGER IF NOT EXISTS recall_memory_update AFTER UPDATE OF id,agent_id,content ON agent_memories BEGIN
    DELETE FROM recall_vectors WHERE source='memory' AND record_id=CAST(OLD.id AS TEXT);
END;
CREATE TRIGGER IF NOT EXISTS recall_memory_insert AFTER INSERT ON agent_memories BEGIN
    DELETE FROM recall_vectors WHERE source='memory' AND record_id=CAST(NEW.id AS TEXT);
END;
