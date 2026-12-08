-- Empty agent_id denotes an unscoped feed entry; real agent IDs are nonempty.
-- Using one non-null scope column keeps uniqueness identical in both databases.
CREATE TABLE IF NOT EXISTS feed_entries (
    seq INTEGER PRIMARY KEY,
    agent_id TEXT NOT NULL,
    source TEXT NOT NULL,
    event_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(agent_id, source, event_key)
);
CREATE INDEX IF NOT EXISTS feed_by_agent ON feed_entries(agent_id, seq DESC);

CREATE TABLE IF NOT EXISTS agent_memories (
    id INTEGER PRIMARY KEY,
    agent_id TEXT NOT NULL,
    source TEXT NOT NULL,
    event_key TEXT NOT NULL,
    -- NULL is a retired key: a stale write cannot restore forgotten content.
    content TEXT,
    priority INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(agent_id, source, event_key)
);
CREATE INDEX IF NOT EXISTS memories_hot ON agent_memories(agent_id, priority DESC, id DESC)
    WHERE content IS NOT NULL;
CREATE TABLE IF NOT EXISTS agent_memory_revisions (
    agent_id TEXT PRIMARY KEY NOT NULL,
    revision INTEGER NOT NULL
);
