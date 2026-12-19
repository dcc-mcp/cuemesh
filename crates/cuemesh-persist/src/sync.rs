//! ADR 0005 hybrid node/hub synchronization storage. Capture runs inside the
//! caller's business transaction; nothing here performs network I/O. Execution
//! state (leases, attempts, dispatch markers, queues) is never captured.
#[cfg(test)]
mod tests;

use super::db::{Connection, OptionalExtension, Row};
use super::{feed, subscriptions, turns, AgentMemory, FeedEntry, NewFeedEntry, PersistError};
use super::{Subscription, SubscriptionConfig};
use cuemesh_core::{MessageRecord, SessionRecord, UsageRecord};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

type Result<T> = std::result::Result<T, PersistError>;

/// Upper bound on the summed payload bytes of one change page (at least one row).
pub const MAX_CHANGE_PAGE_BYTES: usize = 4 * 1024 * 1024;
/// The hub rejects a record key longer than this, so capture refuses it first.
const MAX_RECORD_KEY_BYTES: usize = 1024;
const APPLIED: &str = "applied";
const DUPLICATE: &str = "duplicate";
const CONFLICT: &str = "conflict";
const REJECTED: &str = "rejected";
const SUB_PUT: &str = "subscription.put";
const SUB_DELETE: &str = "subscription.delete";
/// Subscription conflicts that need keep_server/keep_local rather than acknowledge.
const VERSION_CODES: [&str; 2] = ["revision_mismatch", "local_pending"];
const VERSION_FILTER: &str = "kind IN ('subscription.put','subscription.delete') AND code IN ('revision_mismatch','local_pending')";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncRole {
    #[default]
    Off,
    Node,
    Hub,
}

impl SyncRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Node => "node",
            Self::Hub => "hub",
        }
    }
}

impl std::str::FromStr for SyncRole {
    type Err = PersistError;
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "off" => Ok(Self::Off),
            "node" => Ok(Self::Node),
            "hub" => Ok(Self::Hub),
            _ => Err(PersistError::InvalidInput("invalid sync role")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncIdentity {
    pub node_id: String,
    pub role: SyncRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_lineage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_origin: Option<String>,
}

/// One pushed record (node outbox row; `origin_seq` is the node's local sequence).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncRecord {
    pub origin_seq: i64,
    pub kind: String,
    pub key: String,
    pub payload: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncResult {
    pub origin_seq: i64,
    /// applied | duplicate | conflict | rejected
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncPushOutcome {
    pub results: Vec<SyncResult>,
    pub acked_through: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncChange {
    pub seq: i64,
    pub kind: String,
    pub key: String,
    pub payload: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncChangePage {
    pub changes: Vec<SyncChange>,
    pub next_after: i64,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncStatus {
    pub role: SyncRole,
    pub node_id: String,
    pub hub_origin: Option<String>,
    pub pending: i64,
    pub pushed_through: i64,
    pub pull_after: i64,
    pub backfill_done: bool,
    pub open_conflicts: i64,
    pub last_success_at: Option<String>,
    pub last_error_code: Option<String>,
    pub hub_lineage: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncConflict {
    pub id: i64,
    pub kind: String,
    pub entity_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<Value>,
    pub code: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictResolution {
    KeepServer,
    KeepLocal,
    Acknowledge,
}

impl ConflictResolution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::KeepServer => "keep_server",
            Self::KeepLocal => "keep_local",
            Self::Acknowledge => "acknowledge",
        }
    }
}

// ---------------------------------------------------------------- primitives

/// FNV-1a 128 over kind, key and the canonical payload text. Detects a node
/// replaying an origin_seq with different content; not a security boundary.
fn digest(kind: &str, key: &str, payload: &str) -> String {
    let mut hash: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    let bytes = kind
        .bytes()
        .chain([0])
        .chain(key.bytes())
        .chain([0])
        .chain(payload.bytes());
    for byte in bytes {
        hash ^= u128::from(byte);
        hash = hash.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    format!("{hash:032x}")
}

pub(super) fn role(db: &Connection) -> Result<SyncRole> {
    let role: Option<String> = db
        .query_row(
            "SELECT role FROM sync_identity WHERE singleton=1",
            params![],
            |r| r.get(0),
        )
        .optional()?;
    role.map_or(Ok(SyncRole::Off), |role| role.parse())
}

fn require(db: &Connection, expected: SyncRole) -> Result<()> {
    if role(db)? != expected {
        return Err(PersistError::Conflict("sync_role_mismatch"));
    }
    Ok(())
}

fn pullable(kind: &str) -> bool {
    kind.starts_with("feed.") || kind.starts_with("memory.") || kind.starts_with("subscription.")
}

fn log(
    db: &Connection,
    kind: &str,
    key: &str,
    payload: &Value,
    origin: Option<(&str, i64)>,
) -> Result<()> {
    let text = serde_json::to_string(payload)?;
    let digest = digest(kind, key, &text);
    let (node, seq) = origin.unzip();
    db.execute(
        "INSERT INTO sync_log(kind,entity_key,payload,origin_node,origin_seq,payload_digest) VALUES(?1,?2,?3,?4,?5,?6)",
        params![kind, key, text, node, seq, digest],
    )?;
    Ok(())
}

/// Append a sync record in the caller's transaction. A no-op when sync is off,
/// and on a hub for kinds nodes never pull. `build` runs only when capturing.
pub(super) fn capture(
    db: &Connection,
    kind: &str,
    build: impl FnOnce(&Connection, SyncRole) -> Result<Option<(String, Value)>>,
) -> Result<()> {
    let role = role(db)?;
    if role == SyncRole::Off || (role == SyncRole::Hub && !pullable(kind)) {
        return Ok(());
    }
    if let Some((key, payload)) = build(db, role)? {
        // The hub rejects keys over this bound before applying any record, so a
        // JSON-escaped natural key must be refused here. Otherwise one oversized
        // key wedges the outbox: the same batch is retried and never advances.
        if key.len() > MAX_RECORD_KEY_BYTES {
            return Err(PersistError::InvalidInput(
                "event_key is too long to sync; use a shorter key",
            ));
        }
        log(db, kind, &key, &payload, None)?;
    }
    Ok(())
}

fn natural_key(agent_id: &str, source: &str, event_key: &str) -> String {
    serde_json::to_string(&[agent_id, source, event_key]).unwrap_or_default()
}

fn session(db: &Connection, id: &str) -> Result<Option<SessionRecord>> {
    Ok(db
        .query_row(
            "SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions WHERE id = ?1",
            [id],
            super::session_from_row,
        )
        .optional()?)
}

fn message_row(r: &Row<'_, '_>) -> rusqlite::Result<MessageRecord> {
    Ok(MessageRecord {
        id: r.get(0)?,
        session_id: r.get(1)?,
        role: r.get(2)?,
        content: r.get(3)?,
        seq: r.get(4)?,
        created_at: r.get(5)?,
        context: r.get(6)?,
    })
}

const USAGE: &str = "id, session_id, agent_id, provider, model, source, input_tokens, output_tokens, input_bytes, output_bytes, cost_micros, created_at";

fn usage_row(r: &Row<'_, '_>) -> rusqlite::Result<UsageRecord> {
    Ok(UsageRecord {
        measurement: Default::default(),
        id: r.get(0)?,
        session_id: r.get(1)?,
        agent_id: r.get(2)?,
        provider: r.get(3)?,
        model: r.get(4)?,
        source: r.get(5)?,
        input_tokens: r.get(6)?,
        output_tokens: r.get(7)?,
        input_bytes: r.get(8)?,
        output_bytes: r.get(9)?,
        cost_micros: r.get(10)?,
        created_at: r.get(11)?,
    })
}

// ------------------------------------------------------------------ payloads

fn message_payload(session: &SessionRecord, message: &MessageRecord) -> Value {
    json!({"session": session, "message": message})
}

/// UsageRecord plus a session snapshot so the hub can home an unseen session.
fn usage_payload(db: &Connection, usage: &UsageRecord) -> Result<Value> {
    let mut value = serde_json::to_value(usage)?;
    if let Some(id) = &usage.session_id {
        if let Some(session) = session(db, id)? {
            value["session"] = serde_json::to_value(session)?;
        }
    }
    Ok(value)
}

fn receipt(db: &Connection, id: &str) -> Result<Option<Value>> {
    let Some(task) = turns::task_by_id(db, id)? else {
        return Ok(None);
    };
    if task.kind != "prompt"
        || task.completed_at.is_none()
        || !matches!(task.status.as_str(), "completed" | "failed" | "cancelled")
    {
        return Ok(None);
    }
    let reconciled = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM prompt_reconciliations WHERE run_id=?1)",
        [id],
        |r| r.get::<bool>(0),
    )?;
    Ok(Some(json!({
        "id": task.id, "session_id": task.session_id, "agent_id": task.agent_id,
        "kind": task.kind, "source": task.source, "status": task.status,
        "attempts": task.attempts, "created_at": task.created_at,
        "completed_at": task.completed_at,
        "original_outcome_unconfirmed": task.needs_reconciliation(),
        "reconciled": reconciled,
    })))
}

fn feed_key(entry: &NewFeedEntry) -> String {
    natural_key(
        entry.agent_id.as_deref().unwrap_or(""),
        &entry.source,
        &entry.event_key,
    )
}

fn feed_payload(e: &FeedEntry) -> Value {
    json!({
        "agent_id": e.entry.agent_id, "source": e.entry.source, "event_key": e.entry.event_key,
        "kind": e.entry.kind, "style": e.entry.style, "title": e.entry.title, "body": e.entry.body,
        "observed_at_ms": e.observed_at_ms, "created_at": e.created_at,
    })
}

fn memory_add_payload(
    agent_id: &str,
    source: &str,
    event_key: &str,
    content: &str,
    priority: i32,
    created_at: &str,
) -> Value {
    json!({"agent_id": agent_id, "source": source, "event_key": event_key,
           "content": content, "priority": priority, "created_at": created_at})
}

fn memory_retire_payload(agent_id: &str, source: &str, event_key: &str) -> Value {
    json!({"agent_id": agent_id, "source": source, "event_key": event_key})
}

fn map_get(db: &Connection, id: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            "SELECT hub_revision FROM sync_subscription_map WHERE id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?)
}

fn map_set(db: &Connection, id: &str, revision: i64) -> Result<()> {
    db.execute(
        "INSERT INTO sync_subscription_map(id,hub_revision) VALUES(?1,?2)
         ON CONFLICT(id) DO UPDATE SET hub_revision=excluded.hub_revision",
        params![id, revision],
    )?;
    Ok(())
}

fn map_delete(db: &Connection, id: &str) -> Result<()> {
    db.execute("DELETE FROM sync_subscription_map WHERE id=?1", [id])?;
    Ok(())
}

fn node_put_payload(db: &Connection, id: &str, config: &SubscriptionConfig) -> Result<Value> {
    Ok(json!({"id": id, "base_revision": map_get(db, id)?, "config": config}))
}

fn node_delete_payload(db: &Connection, id: &str) -> Result<Value> {
    Ok(json!({"id": id, "base_revision": map_get(db, id)?}))
}

fn sub_state(sub: Option<&Subscription>) -> Value {
    json!({"revision": sub.map(|s| s.revision), "config": sub.map(|s| &s.config)})
}

// ------------------------------------------------------------ capture hooks

pub(super) fn capture_session(db: &Connection, id: &str) -> Result<()> {
    capture(db, "session.upsert", |db, _| {
        Ok(session(db, id)?.map(|s| (s.id.clone(), json!(s))))
    })
}

pub(super) fn capture_message(db: &Connection, message: &MessageRecord) -> Result<()> {
    capture(db, "session.message", |db, _| {
        Ok(session(db, &message.session_id)?
            .map(|s| (message.id.clone(), message_payload(&s, message))))
    })
}

pub(super) fn capture_usage(db: &Connection, usage: &UsageRecord) -> Result<()> {
    capture(db, "usage.record", |db, _| {
        Ok(Some((usage.id.clone(), usage_payload(db, usage)?)))
    })
}

/// Terminal prompt receipts only (also re-sent after reconciliation).
pub(super) fn capture_run(db: &Connection, id: &str) -> Result<()> {
    capture(db, "run.receipt", |db, _| {
        Ok(receipt(db, id)?.map(|v| (id.to_owned(), v)))
    })
}

pub(super) fn capture_feed(db: &Connection, entry: &FeedEntry) -> Result<()> {
    capture(db, "feed.append", |_, _| {
        Ok(Some((feed_key(&entry.entry), feed_payload(entry))))
    })
}

pub(super) fn capture_memory_add(db: &Connection, m: &AgentMemory) -> Result<()> {
    capture(db, "memory.add", |_, _| {
        let payload = memory_add_payload(
            &m.agent_id,
            &m.memory.source,
            &m.memory.event_key,
            &m.memory.content,
            m.memory.priority,
            &m.created_at,
        );
        Ok(Some((
            natural_key(&m.agent_id, &m.memory.source, &m.memory.event_key),
            payload,
        )))
    })
}

pub(super) fn capture_memory_retire(db: &Connection, agent_id: &str, id: i64) -> Result<()> {
    capture(db, "memory.retire", |db, _| {
        let key: Option<(String, String)> = db
            .query_row(
                "SELECT source,event_key FROM agent_memories WHERE agent_id=?1 AND id=?2",
                params![agent_id, id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        Ok(key.map(|(source, event_key)| {
            (
                natural_key(agent_id, &source, &event_key),
                memory_retire_payload(agent_id, &source, &event_key),
            )
        }))
    })
}

pub(super) fn capture_subscription_put(
    db: &Connection,
    id: &str,
    previous: Option<i64>,
    revision: i64,
    config: &SubscriptionConfig,
) -> Result<()> {
    capture(db, SUB_PUT, |db, role| {
        let payload = if role == SyncRole::Hub {
            json!({"id": id, "base_revision": previous, "hub_revision": revision, "config": config})
        } else {
            node_put_payload(db, id, config)?
        };
        Ok(Some((id.to_owned(), payload)))
    })
}

pub(super) fn capture_subscription_delete(db: &Connection, id: &str, previous: i64) -> Result<()> {
    capture(db, SUB_DELETE, |db, role| {
        let payload = if role == SyncRole::Hub {
            json!({"id": id, "base_revision": previous, "hub_revision": null})
        } else {
            node_delete_payload(db, id)?
        };
        Ok(Some((id.to_owned(), payload)))
    })
}

// ------------------------------------------------------ identity and status

pub(super) fn identity(db: &Connection) -> Result<SyncIdentity> {
    let (node_id, role, hub_lineage, hub_origin): (String, String, Option<String>, Option<String>) =
        db.query_row(
            "SELECT node_id, role, hub_lineage, hub_origin FROM sync_identity WHERE singleton=1",
            params![],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
    Ok(SyncIdentity {
        node_id,
        role: role.parse()?,
        hub_lineage,
        hub_origin,
    })
}

/// Changing role or hub origin discards captured rows and restarts backfill.
/// Sequences keep increasing, so an origin_seq is never reused.
pub(super) fn set_role(
    db: &Connection,
    role: SyncRole,
    hub_origin: Option<&str>,
) -> Result<SyncIdentity> {
    if hub_origin.is_some_and(|o| o.trim().is_empty() || o.len() > 2048 || o.contains('\0')) {
        return Err(PersistError::InvalidInput("invalid hub origin"));
    }
    let hub_origin = if role == SyncRole::Node {
        hub_origin
    } else {
        None
    };
    let tx = db.begin(true)?;
    let current = identity(&tx)?;
    if current.role != role || current.hub_origin.as_deref() != hub_origin {
        tx.execute("DELETE FROM sync_log", params![])?;
        tx.execute("DELETE FROM sync_subscription_map", params![])?;
        tx.execute(
            "UPDATE sync_state SET pull_after=0, backfill_stage='', backfill_cursor='', backfill_done=0, last_error_code=NULL WHERE singleton=1",
            params![],
        )?;
        tx.execute(
            "UPDATE sync_identity SET role=?1, hub_origin=?2, hub_lineage=NULL WHERE singleton=1",
            params![role.as_str(), hub_origin],
        )?;
    }
    let result = identity(&tx)?;
    tx.commit()?;
    Ok(result)
}

pub(super) fn bind_hub_lineage(db: &Connection, lineage: &str) -> Result<()> {
    if lineage.trim().is_empty() || lineage.len() > 256 {
        return Err(PersistError::InvalidInput("invalid hub lineage"));
    }
    let tx = db.begin(true)?;
    require(&tx, SyncRole::Node)?;
    match identity(&tx)?.hub_lineage {
        None => {
            tx.execute(
                "UPDATE sync_identity SET hub_lineage=?1 WHERE singleton=1",
                [lineage],
            )?;
        }
        Some(known) if known == lineage => {}
        Some(_) => {
            tx.execute(
                "UPDATE sync_state SET last_error_code='hub_lineage_changed' WHERE singleton=1",
                params![],
            )?;
            tx.commit()?;
            return Err(PersistError::Conflict("hub_lineage_changed"));
        }
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn set_error(db: &Connection, code: &str) -> Result<()> {
    if code.trim().is_empty() || code.len() > 64 {
        return Err(PersistError::InvalidInput("invalid sync error code"));
    }
    db.execute(
        "UPDATE sync_state SET last_error_code=?1 WHERE singleton=1",
        [code],
    )?;
    Ok(())
}

pub(super) fn set_success(db: &Connection, at: &str) -> Result<()> {
    db.execute(
        "UPDATE sync_state SET last_success_at=?1, last_error_code=NULL WHERE singleton=1",
        [at],
    )?;
    Ok(())
}

pub(super) fn status(db: &Connection) -> Result<SyncStatus> {
    let tx = db.begin(false)?;
    let id = identity(&tx)?;
    let (pushed_through, pull_after, done, last_success_at, last_error_code): (
        i64,
        i64,
        i64,
        Option<String>,
        Option<String>,
    ) = tx.query_row(
        "SELECT pushed_through, pull_after, backfill_done, last_success_at, last_error_code FROM sync_state WHERE singleton=1",
        params![],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    let pending = if id.role == SyncRole::Node {
        tx.query_row(
            "SELECT COUNT(*) FROM sync_log WHERE origin_node IS NULL",
            params![],
            |r| r.get(0),
        )?
    } else {
        0
    };
    let open_conflicts = tx.query_row(
        "SELECT COUNT(*) FROM sync_conflicts WHERE resolved_at IS NULL",
        params![],
        |r| r.get(0),
    )?;
    tx.commit()?;
    Ok(SyncStatus {
        role: id.role,
        node_id: id.node_id,
        hub_origin: id.hub_origin,
        pending,
        pushed_through,
        pull_after,
        backfill_done: done != 0,
        open_conflicts,
        last_success_at,
        last_error_code,
        hub_lineage: id.hub_lineage,
    })
}

pub(super) fn session_home(db: &Connection, session_id: &str) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT node_id FROM session_homes WHERE session_id=?1",
            [session_id],
            |r| r.get(0),
        )
        .optional()?)
}

// ------------------------------------------------------------------ backfill

fn stages(role: SyncRole) -> &'static [&'static str] {
    match role {
        SyncRole::Node => &[
            "sessions",
            "messages",
            "usage",
            "runs",
            "feed",
            "memory",
            "subscriptions",
        ],
        SyncRole::Hub => &["feed", "memory", "subscriptions"],
        SyncRole::Off => &[],
    }
}

/// Enqueue up to `limit` current-state records. Returns true once complete.
pub(super) fn backfill_step(db: &Connection, limit: usize) -> Result<bool> {
    if !(1..=10_000).contains(&limit) {
        return Err(PersistError::InvalidInput(
            "backfill limit must be 1..10000",
        ));
    }
    let tx = db.begin(true)?;
    let role = role(&tx)?;
    let (stage, cursor, done): (String, String, i64) = tx.query_row(
        "SELECT backfill_stage, backfill_cursor, backfill_done FROM sync_state WHERE singleton=1",
        params![],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if role == SyncRole::Off || done != 0 {
        tx.commit()?;
        return Ok(true);
    }
    let list = stages(role);
    let (mut index, mut cursor) = match list.iter().position(|s| *s == stage) {
        Some(index) => (index, cursor),
        None => (0, String::new()),
    };
    let mut budget = limit as i64;
    let finished = loop {
        let (count, last) = backfill_stage(&tx, role, list[index], &cursor, budget)?;
        if count < budget {
            budget -= count;
            index += 1;
            cursor = String::new();
            if index == list.len() {
                break true;
            }
        } else {
            cursor = last;
            break false;
        }
    };
    let stage = if finished { "" } else { list[index] };
    tx.execute(
        "UPDATE sync_state SET backfill_stage=?1, backfill_cursor=?2, backfill_done=?3 WHERE singleton=1",
        params![stage, cursor, i64::from(finished)],
    )?;
    tx.commit()?;
    Ok(finished)
}

fn backfill_stage(
    db: &Connection,
    role: SyncRole,
    stage: &str,
    cursor: &str,
    budget: i64,
) -> Result<(i64, String)> {
    let numeric = || cursor.parse::<i64>().unwrap_or(0);
    match stage {
        "sessions" => {
            let rows = db
                .prepare("SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions WHERE id>?1 ORDER BY id LIMIT ?2")?
                .query_map(params![cursor, budget], super::session_from_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            for s in &rows {
                log(db, "session.upsert", &s.id, &json!(s), None)?;
            }
            Ok((
                rows.len() as i64,
                rows.last().map(|s| s.id.clone()).unwrap_or_default(),
            ))
        }
        "messages" => {
            let (session_id, seq): (String, i64) = if cursor.is_empty() {
                (String::new(), -1)
            } else {
                serde_json::from_str(cursor)?
            };
            let rows = db
                .prepare("SELECT id, session_id, role, content, seq, created_at, context_json FROM messages WHERE session_id>?1 OR (session_id=?1 AND seq>?2) ORDER BY session_id, seq LIMIT ?3")?
                .query_map(params![session_id, seq, budget], message_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut snapshots = BTreeMap::new();
            for m in &rows {
                if !snapshots.contains_key(&m.session_id) {
                    snapshots.insert(m.session_id.clone(), session(db, &m.session_id)?);
                }
                if let Some(Some(s)) = snapshots.get(&m.session_id) {
                    log(db, "session.message", &m.id, &message_payload(s, m), None)?;
                }
            }
            let last = rows
                .last()
                .map(|m| serde_json::to_string(&(&m.session_id, m.seq)))
                .transpose()?
                .unwrap_or_default();
            Ok((rows.len() as i64, last))
        }
        "usage" => {
            let rows = db
                .prepare(&format!(
                    "SELECT {USAGE} FROM usage_records WHERE id>?1 ORDER BY id LIMIT ?2"
                ))?
                .query_map(params![cursor, budget], usage_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            for u in &rows {
                log(db, "usage.record", &u.id, &usage_payload(db, u)?, None)?;
            }
            Ok((
                rows.len() as i64,
                rows.last().map(|u| u.id.clone()).unwrap_or_default(),
            ))
        }
        "runs" => {
            let ids = db
                .prepare("SELECT id FROM tasks WHERE kind='prompt' AND completed_at IS NOT NULL AND id>?1 ORDER BY id LIMIT ?2")?
                .query_map(params![cursor, budget], |r| r.get::<String>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            for id in &ids {
                if let Some(payload) = receipt(db, id)? {
                    log(db, "run.receipt", id, &payload, None)?;
                }
            }
            Ok((ids.len() as i64, ids.last().cloned().unwrap_or_default()))
        }
        "feed" => {
            let rows = db
                .prepare(&format!(
                    "SELECT {} FROM feed_entries WHERE seq>?1 ORDER BY seq LIMIT ?2",
                    feed::FEED
                ))?
                .query_map(params![numeric(), budget], feed::feed_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            for e in &rows {
                log(
                    db,
                    "feed.append",
                    &feed_key(&e.entry),
                    &feed_payload(e),
                    None,
                )?;
            }
            Ok((
                rows.len() as i64,
                rows.last().map(|e| e.seq.to_string()).unwrap_or_default(),
            ))
        }
        "memory" => {
            type MemoryRow = (i64, String, String, String, Option<String>, i32, String);
            let rows: Vec<MemoryRow> = db
                .prepare("SELECT id, agent_id, source, event_key, content, priority, created_at FROM agent_memories WHERE id>?1 ORDER BY id LIMIT ?2")?
                .query_map(params![numeric(), budget], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?))
                })?
                .collect::<std::result::Result<_, _>>()?;
            for (_, agent, source, key, content, priority, at) in &rows {
                let natural = natural_key(agent, source, key);
                match content {
                    Some(content) => log(
                        db,
                        "memory.add",
                        &natural,
                        &memory_add_payload(agent, source, key, content, *priority, at),
                        None,
                    )?,
                    None => log(
                        db,
                        "memory.retire",
                        &natural,
                        &memory_retire_payload(agent, source, key),
                        None,
                    )?,
                }
            }
            Ok((
                rows.len() as i64,
                rows.last().map(|r| r.0.to_string()).unwrap_or_default(),
            ))
        }
        "subscriptions" => {
            let rows: Vec<(String, i64, String)> = db
                .prepare("SELECT id,revision,config FROM feed_subscriptions WHERE id>?1 ORDER BY id LIMIT ?2")?
                .query_map(params![cursor, budget], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<std::result::Result<_, _>>()?;
            for (id, revision, config) in &rows {
                let config: SubscriptionConfig = serde_json::from_str(config)?;
                let payload = if role == SyncRole::Hub {
                    json!({"id": id, "base_revision": null, "hub_revision": revision, "config": config})
                } else {
                    node_put_payload(db, id, &config)?
                };
                log(db, SUB_PUT, id, &payload, None)?;
            }
            Ok((
                rows.len() as i64,
                rows.last().map(|r| r.0.clone()).unwrap_or_default(),
            ))
        }
        _ => Ok((0, String::new())),
    }
}

// -------------------------------------------------------------- node outbox

pub(super) fn outbox_batch(db: &Connection, after: i64, limit: usize) -> Result<Vec<SyncRecord>> {
    if !(1..=1000).contains(&limit) {
        return Err(PersistError::InvalidInput("outbox limit must be 1..1000"));
    }
    require(db, SyncRole::Node)?;
    let rows: Vec<(i64, String, String, String)> = db
        .prepare("SELECT seq,kind,entity_key,payload FROM sync_log WHERE origin_node IS NULL AND seq>?1 ORDER BY seq LIMIT ?2")?
        .query_map(params![after, limit as i64], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<std::result::Result<_, _>>()?;
    // A second edit of one subscription waits for the first edit's hub revision,
    // which ack_outbox writes into it as base_revision before it is ever sent.
    let mut subscriptions = BTreeSet::new();
    let mut batch = Vec::with_capacity(rows.len());
    for (seq, kind, key, payload) in rows {
        if kind.starts_with("subscription.") && !subscriptions.insert(key.clone()) {
            break;
        }
        batch.push(SyncRecord {
            origin_seq: seq,
            kind,
            key,
            payload: serde_json::from_str(&payload)?,
        });
    }
    Ok(batch)
}

fn record_conflict(
    db: &Connection,
    kind: &str,
    key: &str,
    local: Option<&Value>,
    server: Option<&Value>,
    code: &str,
) -> Result<()> {
    db.execute(
        "INSERT INTO sync_conflicts(kind,entity_key,local,server,code,created_at) VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            kind,
            key,
            local.map(Value::to_string),
            server.map(Value::to_string),
            code,
            super::now()
        ],
    )?;
    Ok(())
}

pub(super) fn ack_outbox(db: &Connection, through: i64, results: &[SyncResult]) -> Result<()> {
    if through < 0 {
        return Err(PersistError::InvalidInput(
            "acked_through must be nonnegative",
        ));
    }
    let tx = db.begin(true)?;
    require(&tx, SyncRole::Node)?;
    let mut rebase = BTreeSet::new();
    for result in results.iter().filter(|r| r.origin_seq <= through) {
        let row: Option<(String, String, String)> = tx
            .query_row(
                "SELECT kind,entity_key,payload FROM sync_log WHERE seq=?1 AND origin_node IS NULL",
                [result.origin_seq],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((kind, key, payload)) = row else {
            continue;
        };
        match result.status.as_str() {
            APPLIED | DUPLICATE if kind == SUB_PUT || kind == SUB_DELETE => {
                if kind == SUB_PUT {
                    let Some(revision) = result.hub_revision else {
                        continue;
                    };
                    map_set(&tx, &key, revision)?;
                } else {
                    map_delete(&tx, &key)?;
                }
                if rebases_queued_edits(result, &payload)? {
                    rebase.insert(key);
                }
            }
            APPLIED | DUPLICATE => {}
            status => {
                let local: Value = serde_json::from_str(&payload)?;
                let code = result.code.as_deref().unwrap_or(status);
                record_conflict(
                    &tx,
                    &kind,
                    &key,
                    Some(&local),
                    result.current.as_ref(),
                    code,
                )?;
            }
        }
    }
    tx.execute(
        "DELETE FROM sync_log WHERE origin_node IS NULL AND seq<=?1",
        [through],
    )?;
    for id in rebase {
        rebase_pending(&tx, &id)?;
    }
    tx.execute(
        "UPDATE sync_state SET pushed_through = CASE WHEN pushed_through < ?1 THEN ?1 ELSE pushed_through END WHERE singleton=1",
        [through],
    )?;
    tx.commit()?;
    Ok(())
}

/// Unsent edits of one subscription take the newly learned hub revision as base.
fn rebase_pending(db: &Connection, id: &str) -> Result<()> {
    let base = map_get(db, id)?;
    let rows: Vec<(i64, String, String)> = db
        .prepare("SELECT seq,kind,payload FROM sync_log WHERE origin_node IS NULL AND entity_key=?1 AND kind IN ('subscription.put','subscription.delete') ORDER BY seq")?
        .query_map([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<std::result::Result<_, _>>()?;
    for (seq, kind, payload) in rows {
        let mut value: Value = serde_json::from_str(&payload)?;
        value["base_revision"] = json!(base);
        let text = serde_json::to_string(&value)?;
        db.execute(
            "UPDATE sync_log SET payload=?1, payload_digest=?2 WHERE seq=?3",
            params![text, digest(&kind, id, &text), seq],
        )?;
    }
    Ok(())
}

/// Whether unsent edits of the same subscription may take the hub revision this
/// result reports as their base. A duplicate sent on an older base only matched a
/// value the hub reached on its own, so edits queued after it keep their base and
/// conflict if they differ from the hub value.
fn rebases_queued_edits(result: &SyncResult, payload: &str) -> Result<bool> {
    if result.status != DUPLICATE {
        return Ok(true);
    }
    let base = serde_json::from_str::<Value>(payload)?["base_revision"].as_i64();
    Ok(base.is_none() || base == result.hub_revision)
}

// --------------------------------------------------------- shared appliers

enum Applied {
    Inserted(Value),
    Duplicate(Option<&'static str>),
    Conflict(Value),
}

#[derive(Deserialize)]
struct FeedRecord {
    #[serde(default)]
    agent_id: Option<String>,
    source: String,
    event_key: String,
    kind: String,
    #[serde(default)]
    style: Option<String>,
    title: String,
    #[serde(default)]
    body: String,
    observed_at_ms: i64,
    created_at: String,
}

impl FeedRecord {
    fn entry(&self) -> NewFeedEntry {
        NewFeedEntry {
            agent_id: self.agent_id.clone(),
            source: self.source.clone(),
            event_key: self.event_key.clone(),
            kind: self.kind.clone(),
            style: self.style.clone(),
            title: self.title.clone(),
            body: self.body.clone(),
        }
    }
}

fn parse_feed(payload: &Value) -> Option<FeedRecord> {
    let record: FeedRecord = serde_json::from_value(payload.clone()).ok()?;
    feed::check_entry(&record.entry()).ok()?;
    (!record.created_at.trim().is_empty() && record.created_at.len() <= 64).then_some(record)
}

/// Natural-key insert preserving the original observation and creation time.
fn apply_feed(db: &Connection, record: &FeedRecord) -> Result<Applied> {
    let entry = record.entry();
    let scope = entry.agent_id.clone().unwrap_or_default();
    let existing = db
        .query_row(
            &format!(
                "SELECT {} FROM feed_entries WHERE agent_id=?1 AND source=?2 AND event_key=?3",
                feed::FEED
            ),
            params![scope, entry.source, entry.event_key],
            feed::feed_row,
        )
        .optional()?;
    if let Some(existing) = existing {
        return Ok(if existing.entry == entry {
            Applied::Duplicate(None)
        } else {
            Applied::Conflict(feed_payload(&existing))
        });
    }
    let inserted = db.query_row(
        &format!("INSERT INTO feed_entries(agent_id,source,event_key,kind,title,body,created_at,style,observed_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) RETURNING {}", feed::FEED),
        params![scope, entry.source, entry.event_key, entry.kind, entry.title, entry.body, record.created_at, entry.style, record.observed_at_ms],
        feed::feed_row,
    )?;
    Ok(Applied::Inserted(feed_payload(&inserted)))
}

#[derive(Deserialize)]
struct MemoryRecord {
    agent_id: String,
    source: String,
    event_key: String,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    created_at: String,
}

fn parse_memory(payload: &Value, add: bool) -> Option<MemoryRecord> {
    let record: MemoryRecord = serde_json::from_value(payload.clone()).ok()?;
    if add && record.content.is_none() {
        return None;
    }
    let content = if add { record.content.as_deref() } else { None };
    feed::check_memory(&record.agent_id, &record.source, &record.event_key, content).ok()?;
    (record.created_at.len() <= 64).then_some(record)
}

fn apply_memory_add(db: &Connection, m: &MemoryRecord) -> Result<Applied> {
    let content = m.content.as_deref().unwrap_or_default();
    let existing: Option<(Option<String>, i32)> = db
        .query_row(
            "SELECT content, priority FROM agent_memories WHERE agent_id=?1 AND source=?2 AND event_key=?3",
            params![m.agent_id, m.source, m.event_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(match existing {
        Some((None, _)) => Applied::Duplicate(Some("retired")),
        Some((Some(c), p)) if c == content && p == m.priority => Applied::Duplicate(None),
        Some((Some(c), p)) => Applied::Conflict(json!({
            "agent_id": m.agent_id, "source": m.source, "event_key": m.event_key,
            "content": c, "priority": p,
        })),
        None => {
            let at = if m.created_at.trim().is_empty() {
                super::now()
            } else {
                m.created_at.clone()
            };
            db.execute(
                "INSERT INTO agent_memories(agent_id,source,event_key,content,priority,created_at) VALUES(?1,?2,?3,?4,?5,?6)",
                params![m.agent_id, m.source, m.event_key, content, m.priority, at],
            )?;
            feed::bump_revision(db, &m.agent_id)?;
            Applied::Inserted(memory_add_payload(
                &m.agent_id,
                &m.source,
                &m.event_key,
                content,
                m.priority,
                &at,
            ))
        }
    })
}

/// Retire always wins: a missing key becomes a retired tombstone.
fn apply_memory_retire(db: &Connection, m: &MemoryRecord) -> Result<Applied> {
    let existing: Option<Option<String>> = db
        .query_row(
            "SELECT content FROM agent_memories WHERE agent_id=?1 AND source=?2 AND event_key=?3",
            params![m.agent_id, m.source, m.event_key],
            |r| r.get(0),
        )
        .optional()?;
    match existing {
        Some(None) => return Ok(Applied::Duplicate(None)),
        Some(Some(_)) => {
            db.execute(
                "UPDATE agent_memories SET content=NULL, priority=0 WHERE agent_id=?1 AND source=?2 AND event_key=?3",
                params![m.agent_id, m.source, m.event_key],
            )?;
        }
        None => {
            db.execute(
                "INSERT INTO agent_memories(agent_id,source,event_key,content,priority,created_at) VALUES(?1,?2,?3,NULL,0,?4)",
                params![m.agent_id, m.source, m.event_key, super::now()],
            )?;
        }
    }
    feed::bump_revision(db, &m.agent_id)?;
    Ok(Applied::Inserted(memory_retire_payload(
        &m.agent_id,
        &m.source,
        &m.event_key,
    )))
}

#[derive(Deserialize)]
struct SubscriptionRecord {
    id: String,
    #[serde(default)]
    base_revision: Option<i64>,
    #[serde(default)]
    hub_revision: Option<i64>,
    #[serde(default)]
    config: Option<SubscriptionConfig>,
}

fn parse_subscription(kind: &str, payload: &Value) -> Option<SubscriptionRecord> {
    let record: SubscriptionRecord = serde_json::from_value(payload.clone()).ok()?;
    subscriptions::check_id(&record.id).ok()?;
    if kind == SUB_PUT {
        record.config.as_ref()?.validate().ok()?;
    }
    Some(record)
}

// ---------------------------------------------------------------- hub apply

fn result(origin_seq: i64, status: &str, code: Option<&str>) -> SyncResult {
    SyncResult {
        origin_seq,
        status: status.into(),
        code: code.map(str::to_owned),
        hub_revision: None,
        current: None,
    }
}

enum Home {
    Created,
    Existing,
    Foreign,
}

fn home(db: &Connection, node: &str, s: &SessionRecord) -> Result<Home> {
    match session_home(db, &s.id)? {
        Some(owner) if owner == node => return Ok(Home::Existing),
        Some(_) => return Ok(Home::Foreign),
        None => {}
    }
    if session(db, &s.id)?.is_some() {
        return Ok(Home::Foreign); // hub-native
    }
    db.execute(
        "INSERT INTO sessions(id, agent_id, status, created_at, updated_at, closed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![s.id, s.agent_id, s.status, s.created_at, s.updated_at, s.closed_at],
    )?;
    db.execute(
        "INSERT INTO session_homes(session_id,node_id) VALUES(?1,?2)",
        params![s.id, node],
    )?;
    Ok(Home::Created)
}

/// Status follows the home node, never regressing to an older snapshot.
fn follow(db: &Connection, s: &SessionRecord) -> Result<bool> {
    Ok(db.execute(
        "UPDATE sessions SET status=?1, updated_at=?2, closed_at=?3 WHERE id=?4 AND updated_at<=?2
         AND (status<>?1 OR updated_at<>?2 OR COALESCE(closed_at,'')<>COALESCE(?3,''))",
        params![s.status, s.updated_at, s.closed_at, s.id],
    )? > 0)
}

fn valid_session(s: &SessionRecord) -> bool {
    !s.id.trim().is_empty() && s.id.len() <= 256 && !s.agent_id.trim().is_empty()
}

#[derive(Deserialize)]
struct MessagePayload {
    session: SessionRecord,
    message: MessageRecord,
}

fn hub_apply(db: &Connection, node: &str, record: &SyncRecord) -> Result<SyncResult> {
    let seq = record.origin_seq;
    let invalid = result(seq, REJECTED, Some("invalid_record"));
    let foreign = result(seq, REJECTED, Some("foreign_session"));
    let mismatch = result(seq, REJECTED, Some("content_mismatch"));
    let payload = &record.payload;
    let applied = |applied: Applied| -> Result<SyncResult> {
        Ok(match applied {
            Applied::Inserted(stored) => {
                log(db, &record.kind, &record.key, &stored, Some((node, seq)))?;
                result(seq, APPLIED, None)
            }
            Applied::Duplicate(code) => result(seq, DUPLICATE, code),
            Applied::Conflict(current) => SyncResult {
                current: Some(current),
                ..result(seq, CONFLICT, Some("content_mismatch"))
            },
        })
    };
    match record.kind.as_str() {
        "session.upsert" => {
            let Ok(s) = serde_json::from_value::<SessionRecord>(payload.clone()) else {
                return Ok(invalid);
            };
            if !valid_session(&s) {
                return Ok(invalid);
            }
            Ok(match home(db, node, &s)? {
                Home::Foreign => foreign,
                Home::Created => result(seq, APPLIED, None),
                Home::Existing if follow(db, &s)? => result(seq, APPLIED, None),
                Home::Existing => result(seq, DUPLICATE, None),
            })
        }
        "session.message" => {
            let Ok(p) = serde_json::from_value::<MessagePayload>(payload.clone()) else {
                return Ok(invalid);
            };
            if !valid_session(&p.session)
                || p.session.id != p.message.session_id
                || p.message.id.trim().is_empty()
            {
                return Ok(invalid);
            }
            match home(db, node, &p.session)? {
                Home::Foreign => return Ok(foreign),
                Home::Existing => {
                    follow(db, &p.session)?;
                }
                Home::Created => {}
            }
            let existing = db
                .query_row(
                    "SELECT id, session_id, role, content, seq, created_at, context_json FROM messages WHERE id=?1",
                    [&p.message.id],
                    message_row,
                )
                .optional()?;
            Ok(match existing {
                Some(m)
                    if m.session_id == p.message.session_id
                        && m.role == p.message.role
                        && m.content == p.message.content
                        && m.context == p.message.context =>
                {
                    result(seq, DUPLICATE, None)
                }
                Some(_) => mismatch,
                None => {
                    turns::write_message(db, &p.message, None)?;
                    result(seq, APPLIED, None)
                }
            })
        }
        "usage.record" => {
            let Ok(usage) = serde_json::from_value::<UsageRecord>(payload.clone()) else {
                return Ok(invalid);
            };
            if usage.id.trim().is_empty() {
                return Ok(invalid);
            }
            if let Some(session_id) = &usage.session_id {
                let snapshot = payload
                    .get("session")
                    .and_then(|v| serde_json::from_value::<SessionRecord>(v.clone()).ok())
                    .filter(|s| s.id == *session_id && valid_session(s));
                match snapshot {
                    Some(s) => {
                        if matches!(home(db, node, &s)?, Home::Foreign) {
                            return Ok(foreign);
                        }
                    }
                    None if session_home(db, session_id)?.as_deref() == Some(node) => {}
                    None => return Ok(invalid),
                }
            }
            let existing = db
                .query_row(
                    &format!("SELECT {USAGE} FROM usage_records WHERE id=?1"),
                    [&usage.id],
                    usage_row,
                )
                .optional()?;
            Ok(match existing {
                Some(stored) if serde_json::to_value(&stored)? == serde_json::to_value(&usage)? => {
                    result(seq, DUPLICATE, None)
                }
                Some(_) => mismatch,
                None => {
                    super::usage::legacy(db, &usage, "historical")?;
                    result(seq, APPLIED, None)
                }
            })
        }
        "run.receipt" => {
            let Some(id) = payload.get("id").and_then(Value::as_str) else {
                return Ok(invalid);
            };
            if id.trim().is_empty() || id.len() > 256 {
                return Ok(invalid);
            }
            // Visibility only: never a hub scheduler task. Later origin_seq wins.
            let changed = db.execute(
                "INSERT INTO sync_remote_runs(node_id,run_id,payload,origin_seq) VALUES(?1,?2,?3,?4)
                 ON CONFLICT(node_id,run_id) DO UPDATE SET payload=excluded.payload, origin_seq=excluded.origin_seq
                 WHERE sync_remote_runs.origin_seq < excluded.origin_seq",
                params![node, id, payload.to_string(), seq],
            )?;
            Ok(result(
                seq,
                if changed > 0 { APPLIED } else { DUPLICATE },
                None,
            ))
        }
        "feed.append" => match parse_feed(payload) {
            Some(r) => applied(apply_feed(db, &r)?),
            None => Ok(invalid),
        },
        "memory.add" => match parse_memory(payload, true) {
            Some(m) => applied(apply_memory_add(db, &m)?),
            None => Ok(invalid),
        },
        "memory.retire" => match parse_memory(payload, false) {
            Some(m) => applied(apply_memory_retire(db, &m)?),
            None => Ok(invalid),
        },
        SUB_PUT | SUB_DELETE => {
            let Some(r) = parse_subscription(&record.kind, payload) else {
                return Ok(invalid);
            };
            hub_subscription(db, node, record, r)
        }
        _ => Ok(result(seq, REJECTED, Some("unknown_kind"))),
    }
}

fn hub_subscription(
    db: &Connection,
    node: &str,
    record: &SyncRecord,
    r: SubscriptionRecord,
) -> Result<SyncResult> {
    let seq = record.origin_seq;
    let current = subscriptions::current(db, &r.id)?;
    let base_matches = match (&current, r.base_revision) {
        (None, None) => true,
        (Some(s), Some(base)) => s.revision == base,
        _ => false,
    };
    let conflict = || SyncResult {
        current: Some(sub_state(current.as_ref())),
        ..result(seq, CONFLICT, Some("revision_mismatch"))
    };
    let previous = current.as_ref().map(|s| s.revision);
    if record.kind == SUB_DELETE {
        return Ok(match (&current, r.base_revision) {
            // Gone on both sides: the same outcome, whatever the base.
            (None, _) => result(seq, DUPLICATE, None),
            (Some(_), Some(_)) if base_matches => {
                subscriptions::write_raw(db, &r.id, None)?;
                let stored = json!({"id": r.id, "base_revision": previous, "hub_revision": null});
                log(db, SUB_DELETE, &r.id, &stored, Some((node, seq)))?;
                result(seq, APPLIED, None)
            }
            _ => conflict(),
        });
    }
    let Some(config) = r.config else {
        return Ok(result(seq, REJECTED, Some("invalid_record")));
    };
    if let Some(s) = &current {
        // The hub already holds this exact value, so the edit converges whatever
        // its base: nothing is overwritten and no revision is lost.
        if s.config == config {
            return Ok(SyncResult {
                hub_revision: Some(s.revision),
                ..result(seq, DUPLICATE, None)
            });
        }
    }
    if !base_matches {
        return Ok(conflict());
    }
    let revision = match subscriptions::write_raw(db, &r.id, Some(&config)) {
        Ok(Some(revision)) => revision,
        Ok(None) | Err(PersistError::Conflict(_)) => {
            return Ok(result(seq, REJECTED, Some("capacity")))
        }
        Err(error) => return Err(error),
    };
    let stored =
        json!({"id": r.id, "base_revision": previous, "hub_revision": revision, "config": config});
    log(db, SUB_PUT, &r.id, &stored, Some((node, seq)))?;
    Ok(SyncResult {
        hub_revision: Some(revision),
        ..result(seq, APPLIED, None)
    })
}

/// Applies one pushed batch atomically. A replayed origin_seq returns its stored
/// result; the same origin_seq with a different digest fails the whole batch.
pub(super) fn hub_apply_push(
    db: &Connection,
    node: &str,
    records: &[SyncRecord],
) -> Result<SyncPushOutcome> {
    if node.trim().is_empty() || node.len() > 256 {
        return Err(PersistError::InvalidInput("invalid node id"));
    }
    let mut last = 0;
    for record in records {
        if record.origin_seq <= last {
            return Err(PersistError::InvalidInput(
                "origin_seq must be positive and strictly increasing",
            ));
        }
        if record.kind.len() > 64 || record.key.len() > 1024 {
            return Err(PersistError::InvalidInput("invalid sync record"));
        }
        last = record.origin_seq;
    }
    let tx = db.begin(true)?;
    require(&tx, SyncRole::Hub)?;
    let mut results = Vec::with_capacity(records.len());
    for record in records {
        let digest = digest(
            &record.kind,
            &record.key,
            &serde_json::to_string(&record.payload)?,
        );
        let stored: Option<(String, String)> = tx
            .query_row(
                "SELECT digest,result FROM sync_inbox WHERE node_id=?1 AND origin_seq=?2",
                params![node, record.origin_seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let outcome = match stored {
            Some((known, _)) if known != digest => {
                return Err(PersistError::Conflict("node_lineage_mismatch"));
            }
            Some((_, stored)) => serde_json::from_str(&stored)?,
            None => {
                let outcome = hub_apply(&tx, node, record)?;
                tx.execute(
                    "INSERT INTO sync_inbox(node_id,origin_seq,digest,result) VALUES(?1,?2,?3,?4)",
                    params![
                        node,
                        record.origin_seq,
                        digest,
                        serde_json::to_string(&outcome)?
                    ],
                )?;
                outcome
            }
        };
        results.push(outcome);
    }
    tx.commit()?;
    Ok(SyncPushOutcome {
        results,
        acked_through: last,
    })
}

pub(super) fn hub_changes(
    db: &Connection,
    after: i64,
    limit: usize,
    exclude_node: &str,
) -> Result<SyncChangePage> {
    if !(1..=1000).contains(&limit) {
        return Err(PersistError::InvalidInput("changes limit must be 1..1000"));
    }
    if after < 0 {
        return Err(PersistError::InvalidInput("after must be nonnegative"));
    }
    let tx = db.begin(false)?;
    require(&tx, SyncRole::Hub)?;
    type ChangeRow = (i64, String, String, String, Option<String>);
    let rows: Vec<ChangeRow> = tx
        .prepare("SELECT seq,kind,entity_key,payload,origin_node FROM sync_log WHERE seq>?1 ORDER BY seq LIMIT ?2")?
        .query_map(params![after, limit as i64 + 1], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<std::result::Result<_, _>>()?;
    tx.commit()?;
    let mut has_more = rows.len() > limit;
    let mut next_after = after;
    let mut bytes = 0;
    let mut changes = Vec::new();
    for (seq, kind, key, payload, origin) in rows.into_iter().take(limit) {
        if origin.as_deref() == Some(exclude_node) {
            next_after = seq;
            continue;
        }
        if !changes.is_empty() && bytes + payload.len() > MAX_CHANGE_PAGE_BYTES {
            has_more = true;
            break;
        }
        bytes += payload.len();
        next_after = seq;
        changes.push(SyncChange {
            seq,
            kind,
            key,
            payload: serde_json::from_str(&payload)?,
        });
    }
    Ok(SyncChangePage {
        changes,
        next_after,
        has_more,
    })
}

// --------------------------------------------------------------- node apply

fn pending_subscription(db: &Connection, id: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sync_log WHERE origin_node IS NULL AND entity_key=?1 AND kind IN ('subscription.put','subscription.delete'))",
        [id],
        |r| r.get::<bool>(0),
    )?)
}

fn open_version_conflict(db: &Connection, id: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            &format!("SELECT id FROM sync_conflicts WHERE resolved_at IS NULL AND entity_key=?1 AND {VERSION_FILTER} ORDER BY id LIMIT 1"),
            [id],
            |r| r.get(0),
        )
        .optional()?)
}

fn node_apply(db: &Connection, change: &SyncChange) -> Result<()> {
    let payload = &change.payload;
    let invalid = || {
        record_conflict(
            db,
            &change.kind,
            &change.key,
            None,
            Some(payload),
            "invalid_change",
        )
    };
    let informational = |applied: Applied| match applied {
        Applied::Conflict(local) => record_conflict(
            db,
            &change.kind,
            &change.key,
            Some(&local),
            Some(payload),
            "content_mismatch",
        ),
        Applied::Inserted(_) | Applied::Duplicate(_) => Ok(()),
    };
    match change.kind.as_str() {
        "feed.append" => match parse_feed(payload) {
            Some(r) => informational(apply_feed(db, &r)?),
            None => invalid(),
        },
        "memory.add" => match parse_memory(payload, true) {
            Some(m) => informational(apply_memory_add(db, &m)?),
            None => invalid(),
        },
        "memory.retire" => match parse_memory(payload, false) {
            Some(m) => informational(apply_memory_retire(db, &m)?),
            None => invalid(),
        },
        SUB_PUT | SUB_DELETE => match parse_subscription(&change.kind, payload) {
            Some(r) => node_subscription(db, &change.kind, r),
            None => invalid(),
        },
        _ => invalid(),
    }
}

fn node_subscription(db: &Connection, kind: &str, r: SubscriptionRecord) -> Result<()> {
    let put = kind == SUB_PUT;
    let known = map_get(db, &r.id)?;
    // Never move backwards to a hub revision older than one already applied.
    let stale = if put {
        matches!((known, r.hub_revision), (Some(k), Some(h)) if k >= h)
    } else {
        matches!((known, r.base_revision), (Some(k), Some(b)) if k > b)
    };
    if stale {
        return Ok(());
    }
    let server = json!({"revision": if put { r.hub_revision } else { None }, "config": r.config});
    let open = open_version_conflict(db, &r.id)?;
    if open.is_some() || pending_subscription(db, &r.id)? {
        match open {
            Some(id) => {
                db.execute(
                    "UPDATE sync_conflicts SET server=?1 WHERE id=?2",
                    params![server.to_string(), id],
                )?;
            }
            None => {
                let local = subscriptions::current(db, &r.id)?;
                // An unpushed edit that already equals the hub value settles as a
                // duplicate when it is pushed, so there is nothing to resolve.
                if local.as_ref().map(|s| &s.config) != r.config.as_ref() {
                    record_conflict(
                        db,
                        kind,
                        &r.id,
                        Some(&sub_state(local.as_ref())),
                        Some(&server),
                        "local_pending",
                    )?;
                }
            }
        }
        return Ok(());
    }
    let current = subscriptions::current(db, &r.id)?;
    if put {
        let config = r.config.as_ref();
        if current.as_ref().map(|s| &s.config) != config {
            match subscriptions::write_raw(db, &r.id, config) {
                Ok(_) => {}
                Err(PersistError::Conflict(_)) => {
                    return record_conflict(db, kind, &r.id, None, Some(&server), "capacity");
                }
                Err(error) => return Err(error),
            }
        }
        match r.hub_revision {
            Some(revision) => map_set(db, &r.id, revision)?,
            None => map_delete(db, &r.id)?,
        }
    } else {
        if current.is_some() {
            subscriptions::write_raw(db, &r.id, None)?;
        }
        map_delete(db, &r.id)?;
    }
    Ok(())
}

/// Applies a pulled page atomically and advances the cursor. Pulled rows are
/// written directly and are never captured into this node's outbox.
pub(super) fn node_apply_changes(
    db: &Connection,
    changes: &[SyncChange],
    next_after: i64,
) -> Result<()> {
    let tx = db.begin(true)?;
    require(&tx, SyncRole::Node)?;
    for change in changes {
        node_apply(&tx, change)?;
    }
    tx.execute(
        "UPDATE sync_state SET pull_after = CASE WHEN pull_after < ?1 THEN ?1 ELSE pull_after END WHERE singleton=1",
        [next_after],
    )?;
    tx.commit()?;
    Ok(())
}

// ---------------------------------------------------------------- conflicts

const CONFLICT_COLUMNS: &str =
    "id,kind,entity_key,local,server,code,created_at,resolved_at,resolution";

fn conflict_row(r: &Row<'_, '_>) -> rusqlite::Result<SyncConflict> {
    let json = |index: usize| -> rusqlite::Result<Option<Value>> {
        r.get::<Option<String>>(index)?
            .map(|text| {
                serde_json::from_str(&text).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        index,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            })
            .transpose()
    };
    Ok(SyncConflict {
        id: r.get(0)?,
        kind: r.get(1)?,
        entity_key: r.get(2)?,
        local: json(3)?,
        server: json(4)?,
        code: r.get(5)?,
        created_at: r.get(6)?,
        resolved_at: r.get(7)?,
        resolution: r.get(8)?,
    })
}

fn conflict(db: &Connection, id: i64) -> Result<Option<SyncConflict>> {
    Ok(db
        .query_row(
            &format!("SELECT {CONFLICT_COLUMNS} FROM sync_conflicts WHERE id=?1"),
            [id],
            conflict_row,
        )
        .optional()?)
}

pub(super) fn list_conflicts(db: &Connection, open_only: bool) -> Result<Vec<SyncConflict>> {
    let filter = if open_only {
        "WHERE resolved_at IS NULL"
    } else {
        ""
    };
    Ok(db
        .prepare(&format!(
            "SELECT {CONFLICT_COLUMNS} FROM sync_conflicts {filter} ORDER BY id DESC LIMIT 500"
        ))?
        .query_map(params![], conflict_row)?
        .collect::<std::result::Result<_, _>>()?)
}

pub(super) fn resolve_conflict(
    db: &Connection,
    id: i64,
    resolution: ConflictResolution,
) -> Result<SyncConflict> {
    let tx = db.begin(true)?;
    let found = conflict(&tx, id)?.ok_or_else(|| PersistError::NotFound("sync conflict".into()))?;
    if found.resolved_at.is_some() {
        return Err(PersistError::Conflict("conflict already resolved"));
    }
    let version =
        found.kind.starts_with("subscription.") && VERSION_CODES.contains(&found.code.as_str());
    if version == (resolution == ConflictResolution::Acknowledge) {
        return Err(PersistError::InvalidInput(
            "resolution not valid for this conflict",
        ));
    }
    let at = super::now();
    if version {
        require(&tx, SyncRole::Node)?;
        let key = found.entity_key.as_str();
        let server = found.server.clone().unwrap_or(Value::Null);
        let revision = server.get("revision").and_then(Value::as_i64);
        let config: Option<SubscriptionConfig> = server
            .get("config")
            .filter(|v| !v.is_null())
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?;
        // Superseded unsent edits; the chosen value is (re)stated below.
        tx.execute(
            "DELETE FROM sync_log WHERE origin_node IS NULL AND entity_key=?1 AND kind IN ('subscription.put','subscription.delete')",
            [key],
        )?;
        match revision {
            Some(revision) => map_set(&tx, key, revision)?,
            None => map_delete(&tx, key)?,
        }
        let local = subscriptions::current(&tx, key)?;
        if resolution == ConflictResolution::KeepServer {
            if local.as_ref().map(|s| &s.config) != config.as_ref() {
                subscriptions::write_raw(&tx, key, config.as_ref())?;
            }
        } else {
            match (&local, &config) {
                (Some(s), _) => log(
                    &tx,
                    SUB_PUT,
                    key,
                    &node_put_payload(&tx, key, &s.config)?,
                    None,
                )?,
                (None, Some(_)) => {
                    log(&tx, SUB_DELETE, key, &node_delete_payload(&tx, key)?, None)?
                }
                (None, None) => {}
            }
        }
        tx.execute(
            &format!("UPDATE sync_conflicts SET resolved_at=?1, resolution=?2 WHERE resolved_at IS NULL AND entity_key=?3 AND {VERSION_FILTER}"),
            params![at, resolution.as_str(), key],
        )?;
    } else {
        tx.execute(
            "UPDATE sync_conflicts SET resolved_at=?1, resolution=?2 WHERE id=?3",
            params![at, resolution.as_str(), id],
        )?;
    }
    let resolved =
        conflict(&tx, id)?.ok_or_else(|| PersistError::NotFound("sync conflict".into()))?;
    tx.commit()?;
    Ok(resolved)
}
