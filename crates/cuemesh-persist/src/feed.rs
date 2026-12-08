//! Immutable operator feed and explicit, agent-scoped memory. Feed history is
//! never implicitly promoted to memory or loaded on the prompt hot path.
#[cfg(test)]
mod tests;

use super::db::{Connection, OptionalExtension, Row};
use super::{PersistError, TaskRecord};
use chrono::Utc;
use rusqlite::params;
use serde::{Deserialize, Serialize};

pub(super) const FEED: &str =
    "seq,agent_id,source,event_key,kind,title,body,created_at,style,observed_ms";
const MEMORY: &str = "id,agent_id,source,event_key,content,priority,created_at";
const RUN_SOURCE: &str = "cuemesh.run";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewFeedEntry {
    pub agent_id: Option<String>,
    pub source: String,
    pub event_key: String,
    pub kind: String,
    /// Publisher-supplied editorial style (independent of the consumer's layout).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<String>,
    pub title: String,
    #[serde(default)]
    pub body: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedEntry {
    pub seq: i64,
    #[serde(flatten)]
    pub entry: NewFeedEntry,
    pub created_at: String,
    /// Server ingest time. seq, not this display/filter timestamp, is the cursor.
    pub observed_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedPage {
    pub items: Vec<FeedEntry>,
    /// Exclusive key for the next page; absent when this page is the last.
    pub next_before: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewMemory {
    pub source: String,
    pub event_key: String,
    pub content: String,
    #[serde(default)]
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMemory {
    pub id: i64,
    pub agent_id: String,
    #[serde(flatten)]
    pub memory: NewMemory,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryPage {
    pub revision: i64,
    pub items: Vec<AgentMemory>,
}

fn text(s: &str, max: usize, error: &'static str) -> Result<(), PersistError> {
    if s.trim().is_empty() || s.len() > max || s.contains('\0') {
        return Err(PersistError::InvalidInput(error));
    }
    Ok(())
}

fn agent(s: &str) -> Result<(), PersistError> {
    text(s, 256, "invalid agent_id")
}

fn key(source: &str, event_key: &str) -> Result<(), PersistError> {
    text(source, 128, "invalid source")?;
    text(event_key, 256, "invalid event_key")
}

pub(super) fn valid_style(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=40).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

pub(super) fn feed_row(r: &Row<'_, '_>) -> rusqlite::Result<FeedEntry> {
    let scope: String = r.get(1)?;
    Ok(FeedEntry {
        seq: r.get(0)?,
        entry: NewFeedEntry {
            agent_id: (!scope.is_empty()).then_some(scope),
            source: r.get(2)?,
            event_key: r.get(3)?,
            kind: r.get(4)?,
            style: r.get(8)?,
            title: r.get(5)?,
            body: r.get(6)?,
        },
        created_at: r.get(7)?,
        observed_at_ms: r.get(9)?,
    })
}

fn memory_row(r: &Row<'_, '_>) -> rusqlite::Result<AgentMemory> {
    Ok(AgentMemory {
        id: r.get(0)?,
        agent_id: r.get(1)?,
        memory: NewMemory {
            source: r.get(2)?,
            event_key: r.get(3)?,
            content: r.get(4)?,
            priority: r.get(5)?,
        },
        created_at: r.get(6)?,
    })
}

/// Shape validation shared with sync apply (which may carry reserved run projections).
pub(super) fn check_entry(entry: &NewFeedEntry) -> Result<(), PersistError> {
    if let Some(id) = &entry.agent_id {
        agent(id)?;
    }
    key(&entry.source, &entry.event_key)?;
    text(&entry.kind, 64, "invalid kind")?;
    if entry.style.as_deref().is_some_and(|v| !valid_style(v)) {
        return Err(PersistError::InvalidInput("invalid editorial style"));
    }
    text(&entry.title, 256, "invalid title")?;
    if entry.body.len() > 4096 || entry.body.contains('\0') {
        return Err(PersistError::InvalidInput("invalid body"));
    }
    Ok(())
}

pub(super) fn check_memory(
    agent_id: &str,
    source: &str,
    event_key: &str,
    content: Option<&str>,
) -> Result<(), PersistError> {
    agent(agent_id)?;
    key(source, event_key)?;
    if let Some(content) = content {
        text(content, 4096, "invalid memory content")?;
    }
    Ok(())
}

pub(super) fn append(db: &Connection, entry: NewFeedEntry) -> Result<FeedEntry, PersistError> {
    if entry.source == RUN_SOURCE {
        return Err(PersistError::InvalidInput("reserved source"));
    }
    check_entry(&entry)?;
    let tx = db.begin(true)?;
    let result = append_in_transaction(&tx, entry, &Utc::now().to_rfc3339())?;
    tx.commit()?;
    Ok(result)
}

fn append_in_transaction(
    db: &Connection,
    entry: NewFeedEntry,
    at: &str,
) -> Result<FeedEntry, PersistError> {
    let scope = entry.agent_id.as_deref().unwrap_or("");
    if let Some(existing) = db
        .query_row(
            &format!(
                "SELECT {FEED} FROM feed_entries WHERE agent_id=?1 AND source=?2 AND event_key=?3"
            ),
            params![scope, entry.source, entry.event_key],
            feed_row,
        )
        .optional()?
    {
        return if existing.entry == entry {
            Ok(existing)
        } else {
            Err(PersistError::Conflict(
                "feed event key already used with different content",
            ))
        };
    }
    let inserted = db.query_row(
        &format!("INSERT INTO feed_entries(agent_id,source,event_key,kind,title,body,created_at,style,observed_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) RETURNING {FEED}"),
        params![scope, entry.source, entry.event_key, entry.kind, entry.title, entry.body, at, entry.style, Utc::now().timestamp_millis()], feed_row,
    )?;
    crate::sync::capture_feed(db, &inserted)?;
    Ok(inserted)
}

/// Called only inside the transaction that commits a terminal scheduler state.
/// Do not copy user text, DCC paths, result/error bodies, or arbitrary task metadata.
pub(super) fn project_terminal(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    let title = match task.status.as_str() {
        "completed" => "Run completed",
        "failed" => "Run failed",
        "cancelled" => "Run cancelled",
        _ => return Ok(()),
    };
    // Legacy/imported identifiers outside the feed contract must not break run completion.
    let event_key = format!("{}:{}:{}", task.id, task.lease_generation, task.status);
    if agent(&task.agent_id).is_err() || task.id.is_empty() || key(RUN_SOURCE, &event_key).is_err()
    {
        return Ok(());
    }
    append_in_transaction(
        db,
        NewFeedEntry {
            agent_id: Some(task.agent_id.clone()),
            source: RUN_SOURCE.into(),
            event_key,
            kind: format!("run.{}", task.status),
            style: None,
            title: title.into(),
            body: String::new(),
        },
        &task.updated_at,
    )?;
    Ok(())
}

pub(super) fn list(
    db: &Connection,
    agent_id: Option<&str>,
    before: Option<i64>,
    limit: usize,
) -> Result<FeedPage, PersistError> {
    if let Some(id) = agent_id {
        agent(id)?;
    }
    if !(1..=100).contains(&limit) {
        return Err(PersistError::InvalidInput("feed limit must be 1..100"));
    }
    if before.is_some_and(|n| n <= 0) {
        return Err(PersistError::InvalidInput("before must be positive"));
    }
    // Separate agent/global and initial/cursor queries so the DB can seek rather
    // than scan an index for a nullable predicate on every page.
    let n = limit as i64 + 1;
    let (predicate, args) = match (agent_id, before) {
        (Some(_), Some(_)) => ("WHERE agent_id=?2 AND seq<?3", params![n, agent_id, before]),
        (Some(_), None) => ("WHERE agent_id=?2", params![n, agent_id]),
        (None, Some(_)) => ("WHERE seq<?2", params![n, before]),
        (None, None) => ("", params![n]),
    };
    let mut items: Vec<_> = db
        .prepare(&format!(
            "SELECT {FEED} FROM feed_entries {predicate} ORDER BY seq DESC LIMIT ?1"
        ))?
        .query_map(args, feed_row)?
        .collect::<Result<_, _>>()?;
    let next_before = if items.len() > limit {
        items.pop();
        items.last().map(|e| e.seq)
    } else {
        None
    };
    Ok(FeedPage { items, next_before })
}

pub(super) fn bump_revision(db: &Connection, agent_id: &str) -> Result<(), PersistError> {
    db.execute("INSERT INTO agent_memory_revisions(agent_id,revision) VALUES(?1,1) ON CONFLICT(agent_id) DO UPDATE SET revision=agent_memory_revisions.revision+1", [agent_id])?;
    Ok(())
}

pub(super) fn revision(db: &Connection, agent_id: &str) -> Result<i64, PersistError> {
    agent(agent_id)?;
    Ok(db
        .query_row(
            "SELECT revision FROM agent_memory_revisions WHERE agent_id=?1",
            [agent_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

pub(super) fn add_memory(
    db: &Connection,
    agent_id: &str,
    memory: NewMemory,
) -> Result<AgentMemory, PersistError> {
    agent(agent_id)?;
    key(&memory.source, &memory.event_key)?;
    text(&memory.content, 4096, "invalid memory content")?;
    let tx = db.begin(true)?;
    // NULL content means forgotten, not never seen. Do not restore on redelivery.
    let previous = tx.query_row(&format!("SELECT {MEMORY} FROM agent_memories WHERE agent_id=?1 AND source=?2 AND event_key=?3"),
        params![agent_id, memory.source, memory.event_key], |r| {
            if r.get::<Option<String>>(4)?.is_some() { memory_row(r).map(Some) } else { Ok(None) }
        }).optional()?;
    let result = match previous {
        Some(Some(existing)) if existing.memory == memory => existing,
        Some(Some(_)) => {
            return Err(PersistError::Conflict(
                "memory key already used with different content",
            ))
        }
        Some(None) => return Err(PersistError::Conflict("memory key was retired")),
        None => {
            let inserted = tx.query_row(&format!("INSERT INTO agent_memories(agent_id,source,event_key,content,priority,created_at) VALUES(?1,?2,?3,?4,?5,?6) RETURNING {MEMORY}"),
                params![agent_id, memory.source, memory.event_key, memory.content, memory.priority, Utc::now().to_rfc3339()], memory_row)?;
            bump_revision(&tx, agent_id)?;
            crate::sync::capture_memory_add(&tx, &inserted)?;
            inserted
        }
    };
    tx.commit()?;
    Ok(result)
}

pub(super) fn hot(
    db: &Connection,
    agent_id: &str,
    limit: usize,
) -> Result<MemoryPage, PersistError> {
    if !(1..=32).contains(&limit) {
        return Err(PersistError::InvalidInput("memory limit must be 1..32"));
    }
    let tx = db.begin(false)?;
    // Both reads share one snapshot, including when another PostgreSQL worker writes.
    let revision = revision(&tx, agent_id)?;
    let items = tx.prepare(&format!("SELECT {MEMORY} FROM agent_memories WHERE agent_id=?1 AND content IS NOT NULL ORDER BY priority DESC,id DESC LIMIT ?2"))?
        .query_map(params![agent_id, limit as i64], memory_row)?.collect::<Result<_, _>>()?;
    tx.commit()?;
    Ok(MemoryPage { revision, items })
}

pub(super) fn remove_memory(
    db: &Connection,
    agent_id: &str,
    id: i64,
) -> Result<bool, PersistError> {
    agent(agent_id)?;
    if id <= 0 {
        return Err(PersistError::InvalidInput("memory id must be positive"));
    }
    let tx = db.begin(true)?;
    let changed = tx.execute("UPDATE agent_memories SET content=NULL,priority=0 WHERE agent_id=?1 AND id=?2 AND content IS NOT NULL", params![agent_id,id])? != 0;
    if changed {
        bump_revision(&tx, agent_id)?;
        crate::sync::capture_memory_retire(&tx, agent_id, id)?;
    }
    tx.commit()?;
    Ok(changed)
}
