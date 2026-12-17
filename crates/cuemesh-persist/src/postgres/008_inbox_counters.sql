-- Materialize the inbox badge counters. Mirrors the SQLite inbox.sql changes:
-- a single maintained counter row replaces the full-table scanning view on the
-- read path, and the inbox_items triggers keep it exact within the write
-- transaction. Applied as a versioned migration so existing PG databases are
-- backfilled once.
CREATE TABLE IF NOT EXISTS inbox_counters (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_unread BIGINT NOT NULL DEFAULT 0,
    pending_approvals BIGINT NOT NULL DEFAULT 0
);
INSERT INTO inbox_counters (id, active_unread, pending_approvals)
SELECT 1,
    (SELECT COUNT(*) FROM inbox_items WHERE archived = 0 AND read_through < activity_revision),
    (SELECT COUNT(*) FROM inbox_items WHERE kind = 'approval' AND pending = 1)
WHERE NOT EXISTS (SELECT 1 FROM inbox_counters WHERE id = 1);

DROP VIEW IF EXISTS inbox_counts;
CREATE VIEW inbox_counts AS
    SELECT json_build_object(
        'active_unread', active_unread,
        'pending_approvals', pending_approvals
    )::text AS payload FROM inbox_counters WHERE id = 1;

-- AFTER triggers compute the delta from OLD/NEW so every write path
-- (INSERT, ON CONFLICT DO UPDATE, ON CONFLICT DO NOTHING, UPDATE, DELETE)
-- adjusts the row exactly once. active_unread = archived = 0 AND
-- read_through < activity_revision; pending_approvals =
-- kind = 'approval' AND pending = 1 (independent of read state).
DROP TRIGGER IF EXISTS inbox_change_insert ON inbox_items;
DROP FUNCTION IF EXISTS cuemesh_inbox_change_insert();
CREATE FUNCTION cuemesh_inbox_change_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread + CASE WHEN (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision) THEN 1 ELSE 0 END,
        pending_approvals = pending_approvals + CASE WHEN (NEW.kind = 'approval' AND NEW.pending = 1) THEN 1 ELSE 0 END
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_build_object('item', inbox_payload.payload::jsonb, 'counts', inbox_counts.payload::jsonb)::text
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_change_insert AFTER INSERT ON inbox_items FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_change_insert();

DROP TRIGGER IF EXISTS inbox_change_update ON inbox_items;
DROP FUNCTION IF EXISTS cuemesh_inbox_change_update();
CREATE FUNCTION cuemesh_inbox_change_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread
            + CASE WHEN (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision) THEN 1 ELSE 0 END
            - CASE WHEN (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision) THEN 1 ELSE 0 END,
        pending_approvals = pending_approvals
            + CASE WHEN (NEW.kind = 'approval' AND NEW.pending = 1) THEN 1 ELSE 0 END
            - CASE WHEN (OLD.kind = 'approval' AND OLD.pending = 1) THEN 1 ELSE 0 END
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_build_object('item', inbox_payload.payload::jsonb, 'counts', inbox_counts.payload::jsonb)::text
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_change_update AFTER UPDATE ON inbox_items FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_change_update();

DROP TRIGGER IF EXISTS inbox_counters_delete ON inbox_items;
DROP FUNCTION IF EXISTS cuemesh_inbox_counters_delete();
CREATE FUNCTION cuemesh_inbox_counters_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread - CASE WHEN (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision) THEN 1 ELSE 0 END,
        pending_approvals = pending_approvals - CASE WHEN (OLD.kind = 'approval' AND OLD.pending = 1) THEN 1 ELSE 0 END
    WHERE id = 1;
    RETURN OLD;
END;
$$;
CREATE TRIGGER inbox_counters_delete AFTER DELETE ON inbox_items FOR EACH ROW
    EXECUTE FUNCTION cuemesh_inbox_counters_delete();
