//! Durable, named views over immutable feed entries. Config revisions are a
//! global generation, never an event sequence. Consumers separately track what
//! they have been offered and what they explicitly confirmed processing.
use super::db::{Connection, OptionalExtension};
use super::{feed, FeedEntry, PersistError};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, types::Value, ToSql};
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, PersistError>;
const MAX_DEFINITIONS: i64 = 128;
const MAX_CONSUMERS: i64 = 128;
const MAX_VALUES: usize = 16;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionFilter {
    pub sources: Vec<String>,
    pub kinds: Vec<String>,
    pub styles: Vec<String>,
    pub agent_id: Option<String>,
    /// Inclusive lower and exclusive upper observation times, UTC to the millisecond.
    pub since: Option<String>,
    pub until: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionView {
    #[default]
    Timeline,
    Compact,
    Digest,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionConfig {
    pub filter: SubscriptionFilter,
    pub view: SubscriptionView,
    pub label: Option<String>,
    pub active: bool,
}
impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            filter: Default::default(),
            view: Default::default(),
            label: None,
            active: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    pub revision: i64,
    #[serde(flatten)]
    pub config: SubscriptionConfig,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionPage {
    pub revision: i64,
    pub items: Vec<FeedEntry>,
    /// Last item, even on the terminal page. An empty page preserves the input cursor.
    pub cursor: Option<i64>,
    pub has_more: bool,
    /// Owner history/bootstrap: snapshot barrier. Consumer read: highest offered
    /// sequence for this consumer only, not the global sequence of unrelated events.
    pub high_water: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionCheckpoint {
    pub revision: i64,
    pub seq: i64,
}

pub(super) fn check_id(value: &str) -> Result<()> {
    id(value)
}
fn id(value: &str) -> Result<()> {
    if !(1..=64).contains(&value.len())
        || value == "."
        || value == ".."
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(PersistError::InvalidInput(
            "invalid subscription or consumer id",
        ));
    }
    Ok(())
}
fn text(value: &str, len: usize) -> bool {
    !value.trim().is_empty() && value.len() <= len && !value.contains('\0')
}
fn instant(value: &str) -> Result<i64> {
    let error = || PersistError::InvalidInput("time must be YYYY-MM-DDTHH:MM:SS.sssZ");
    if value.len() != 24 {
        return Err(error());
    }
    let dt = DateTime::parse_from_rfc3339(value)
        .map_err(|_| error())?
        .with_timezone(&Utc);
    if dt.timestamp_subsec_nanos() >= 1_000_000_000
        || dt.to_rfc3339_opts(SecondsFormat::Millis, true) != value
    {
        return Err(error());
    }
    Ok(dt.timestamp_millis())
}
impl SubscriptionConfig {
    pub(super) fn validate(&self) -> Result<()> {
        let f = &self.filter;
        for (list, max) in [(&f.sources, 128), (&f.kinds, 64), (&f.styles, 40)] {
            if list.len() > MAX_VALUES || list.iter().any(|s| !text(s, max)) {
                return Err(PersistError::InvalidInput(
                    "invalid or oversized subscription filter",
                ));
            }
        }
        if f.styles.iter().any(|s| !feed::valid_style(s)) {
            return Err(PersistError::InvalidInput("invalid style"));
        }
        if f.agent_id.as_ref().is_some_and(|s| !text(s, 256))
            || self.label.as_ref().is_some_and(|s| !text(s, 128))
        {
            return Err(PersistError::InvalidInput(
                "invalid subscription label or agent_id",
            ));
        }
        let since = f.since.as_deref().map(instant).transpose()?;
        let until = f.until.as_deref().map(instant).transpose()?;
        if matches!((since,until), (Some(a),Some(b)) if a>=b) {
            return Err(PersistError::InvalidInput("since must precede until"));
        }
        Ok(())
    }
}
fn decode((id, revision, config): (String, i64, String)) -> Result<Subscription> {
    Ok(Subscription {
        id,
        revision,
        config: serde_json::from_str(&config)?,
    })
}
pub(super) fn list(db: &Connection) -> Result<Vec<Subscription>> {
    db.prepare("SELECT id,revision,config FROM feed_subscriptions ORDER BY id LIMIT ?1")?
        .query_map([MAX_DEFINITIONS], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .map(|v| decode(v?))
        .collect()
}
pub(super) fn get(db: &Connection, key: &str) -> Result<Subscription> {
    get_or_missing(db, key)?.ok_or_else(|| PersistError::NotFound("subscription".into()))
}
pub(super) fn current(db: &Connection, key: &str) -> Result<Option<Subscription>> {
    get_or_missing(db, key)
}
/// Sync apply/resolution write inside the caller's transaction, without capture.
/// Returns the new local revision, or None when the definition was removed.
pub(super) fn write_raw(
    db: &Connection,
    key: &str,
    config: Option<&SubscriptionConfig>,
) -> Result<Option<i64>> {
    let existed = db.execute("DELETE FROM feed_subscriptions WHERE id=?1", [key])? > 0;
    let Some(config) = config else {
        return Ok(None);
    };
    if !existed {
        let n: i64 = db.query_row("SELECT COUNT(*) FROM feed_subscriptions", params![], |r| {
            r.get(0)
        })?;
        if n >= MAX_DEFINITIONS {
            return Err(PersistError::Conflict("subscription capacity reached"));
        }
    }
    let revision = db.query_row("UPDATE feed_subscription_clock SET revision=revision+1 WHERE singleton=1 RETURNING revision", params![], |r| r.get(0))?;
    db.execute(
        "INSERT INTO feed_subscriptions(id,revision,config) VALUES(?1,?2,?3)",
        params![key, revision, serde_json::to_string(config)?],
    )?;
    Ok(Some(revision))
}
fn get_or_missing(db: &Connection, key: &str) -> Result<Option<Subscription>> {
    id(key)?;
    db.query_row(
        "SELECT id,revision,config FROM feed_subscriptions WHERE id=?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .optional()?
    .map(decode)
    .transpose()
}
fn bound(db: &Connection, key: &str, revision: i64, require_active: bool) -> Result<Subscription> {
    if revision <= 0 {
        return Err(PersistError::InvalidInput("revision must be positive"));
    }
    let sub = get(db, key)?;
    if sub.revision != revision {
        return Err(PersistError::StaleRevision);
    }
    if require_active && !sub.config.active {
        return Err(PersistError::Conflict("subscription is inactive"));
    }
    Ok(sub)
}
pub(super) fn put(
    db: &Connection,
    key: &str,
    expected: Option<i64>,
    config: SubscriptionConfig,
) -> Result<Subscription> {
    id(key)?;
    config.validate()?;
    if expected.is_some_and(|r| r <= 0) {
        return Err(PersistError::InvalidInput("revision must be positive"));
    }
    let tx = db.begin(true)?;
    let previous = get_or_missing(&tx, key)?;
    let previous_revision = previous.as_ref().map(|s| s.revision);
    match (previous, expected) {
        (None, None) => {
            let n: i64 =
                tx.query_row("SELECT COUNT(*) FROM feed_subscriptions", params![], |r| {
                    r.get(0)
                })?;
            if n >= MAX_DEFINITIONS {
                return Err(PersistError::Conflict("subscription capacity reached"));
            }
        }
        (Some(s), Some(r)) if r == s.revision => {
            tx.execute("DELETE FROM feed_subscriptions WHERE id=?1", [key])?;
        }
        (Some(_), None) => return Err(PersistError::Conflict("subscription already exists")),
        _ => return Err(PersistError::StaleRevision),
    }
    let revision=tx.query_row("UPDATE feed_subscription_clock SET revision=revision+1 WHERE singleton=1 RETURNING revision",params![],|r|r.get(0))?;
    tx.execute(
        "INSERT INTO feed_subscriptions(id,revision,config) VALUES(?1,?2,?3)",
        params![key, revision, serde_json::to_string(&config)?],
    )?;
    crate::sync::capture_subscription_put(&tx, key, previous_revision, revision, &config)?;
    tx.commit()?;
    Ok(Subscription {
        id: key.to_owned(),
        revision,
        config,
    })
}
pub(super) fn remove(db: &Connection, key: &str, revision: i64) -> Result<()> {
    let tx = db.begin(true)?;
    bound(&tx, key, revision, false)?;
    tx.execute("DELETE FROM feed_subscriptions WHERE id=?1", [key])?;
    crate::sync::capture_subscription_delete(&tx, key, revision)?;
    tx.commit()?;
    Ok(())
}

/// SQL fragments and column names come only from code, never from the user.
/// Build actual predicates instead of nullable ORs that inhibit index seeks.
#[derive(Default)]
struct Conditions {
    clauses: Vec<String>,
    values: Vec<Value>,
}
impl Conditions {
    fn bind(&mut self, v: Value) -> String {
        self.values.push(v);
        format!("?{}", self.values.len())
    }
    fn one(&mut self, op: &str, v: Value) {
        let p = self.bind(v);
        self.clauses.push(format!("{op}{p}"));
    }
    fn within(&mut self, col: &str, items: &[String]) {
        if !items.is_empty() {
            let placeholders: Vec<_> = items
                .iter()
                .map(|s| self.bind(Value::Text(s.clone())))
                .collect();
            self.clauses
                .push(format!("{col} IN ({})", placeholders.join(",")));
        }
    }
    fn filter(f: &SubscriptionFilter) -> Result<Self> {
        let mut p = Self::default();
        if let Some(a) = &f.agent_id {
            p.one("agent_id=", Value::Text(a.clone()));
        }
        p.within("source", &f.sources);
        p.within("kind", &f.kinds);
        p.within("style", &f.styles);
        if let Some(s) = &f.since {
            p.one("observed_ms>=", Value::Integer(instant(s)?));
        }
        if let Some(s) = &f.until {
            p.one("observed_ms<", Value::Integer(instant(s)?));
        }
        Ok(p)
    }
    fn predicates(&self) -> String {
        if self.clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", self.clauses.join(" AND "))
        }
    }
    fn args(&self) -> Vec<&dyn ToSql> {
        self.values.iter().map(|v| v as &dyn ToSql).collect()
    }
}
fn page(
    db: &Connection,
    sub: &Subscription,
    after: bool,
    cursor: Option<i64>,
    limit: usize,
) -> Result<SubscriptionPage> {
    if !(1..=100).contains(&limit) {
        return Err(PersistError::InvalidInput(
            "subscription limit must be 1..100",
        ));
    }
    if cursor.is_some_and(|n| n < 0 || (!after && n == 0)) {
        return Err(PersistError::InvalidInput("invalid subscription cursor"));
    }
    let mut p = Conditions::filter(&sub.config.filter)?;
    if let Some(n) = cursor {
        p.one(if after { "seq>" } else { "seq<" }, Value::Integer(n));
    }
    let order = if after { "ASC" } else { "DESC" };
    let n = p.bind(Value::Integer(limit as i64 + 1));
    let sql = format!(
        "SELECT {} FROM feed_entries {} ORDER BY seq {order} LIMIT {n}",
        feed::FEED,
        p.predicates()
    );
    let mut items = db
        .prepare(&sql)?
        .query_map(p.args().as_slice(), feed::feed_row)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let has_more = items.len() > limit;
    items.truncate(limit);
    Ok(SubscriptionPage {
        revision: sub.revision,
        cursor: items.last().map(|e| e.seq).or(cursor),
        items,
        has_more,
        high_water: 0,
    })
}
fn barrier(db: &Connection) -> Result<i64> {
    Ok(db.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM feed_entries",
        params![],
        |r| r.get(0),
    )?)
}
pub(super) fn history(
    db: &Connection,
    key: &str,
    revision: i64,
    before: Option<i64>,
    limit: usize,
) -> Result<SubscriptionPage> {
    let tx = db.begin(false)?;
    let sub = bound(&tx, key, revision, true)?;
    let mut result = page(&tx, &sub, false, before, limit)?;
    result.high_water = barrier(&tx)?;
    tx.commit()?;
    Ok(result)
}

#[derive(Clone, Copy, Default)]
struct Progress {
    ack: i64,
    offered: i64,
    scanned: i64,
}
fn progress(db: &Connection, revision: i64, consumer: &str) -> Result<Option<Progress>> {
    Ok(db.query_row("SELECT acknowledged,offered,scanned FROM feed_consumer_progress WHERE revision=?1 AND consumer=?2",params![revision,consumer], |r|Ok(Progress {ack:r.get(0)?,offered:r.get(1)?,scanned:r.get(2)?})).optional()?)
}
fn register(db: &Connection, revision: i64, consumer: &str, p: Progress) -> Result<()> {
    let n: i64 = db.query_row(
        "SELECT COUNT(*) FROM feed_consumer_progress WHERE revision=?1",
        [revision],
        |r| r.get(0),
    )?;
    if n >= MAX_CONSUMERS {
        return Err(PersistError::Conflict("consumer capacity reached"));
    }
    db.execute("INSERT INTO feed_consumer_progress(revision,consumer,acknowledged,offered,scanned) VALUES(?1,?2,?3,?4,?5)", params![revision,consumer,p.ack,p.offered,p.scanned])?;
    Ok(())
}
pub(super) fn bootstrap(
    db: &Connection,
    key: &str,
    revision: i64,
    consumer: &str,
    limit: usize,
) -> Result<SubscriptionPage> {
    id(consumer)?;
    let tx = db.begin(true)?;
    let sub = bound(&tx, key, revision, true)?;
    if progress(&tx, revision, consumer)?.is_some() {
        return Err(PersistError::Conflict("consumer already initialized"));
    }
    let mut result = page(&tx, &sub, false, None, limit)?;
    let seq = barrier(&tx)?;
    result.high_water = seq;
    register(
        &tx,
        revision,
        consumer,
        Progress {
            ack: seq,
            offered: seq,
            scanned: seq,
        },
    )?;
    tx.commit()?;
    Ok(result)
}
pub(super) fn checkpoint(
    db: &Connection,
    key: &str,
    revision: i64,
    consumer: &str,
) -> Result<SubscriptionCheckpoint> {
    id(consumer)?;
    let tx = db.begin(false)?;
    bound(&tx, key, revision, true)?;
    let seq = progress(&tx, revision, consumer)?.unwrap_or_default().ack;
    tx.commit()?;
    Ok(SubscriptionCheckpoint { revision, seq })
}
pub(super) fn events(
    db: &Connection,
    key: &str,
    revision: i64,
    consumer: &str,
    after: Option<i64>,
    limit: usize,
) -> Result<SubscriptionPage> {
    id(consumer)?;
    // Empty/unchanged polls are read-only on both backends. If a write is
    // needed, reacquire the cross-replica reservation and recheck the generation
    // and consumer before updating its contiguous delivered prefix.
    for write in [false, true] {
        let tx = db.begin(write)?;
        let sub = bound(&tx, key, revision, true)?;
        let existing = progress(&tx, revision, consumer)?;
        let p = existing.unwrap_or_default();
        let start = after.unwrap_or(p.ack);
        if start < 0 {
            return Err(PersistError::InvalidInput("after must be nonnegative"));
        }
        if start > p.offered {
            return Err(PersistError::Conflict("after exceeds offered checkpoint"));
        }
        let seek = if start == p.offered {
            start.max(p.scanned)
        } else {
            start
        };
        let mut result = page(&tx, &sub, true, Some(seek), limit)?;
        result.cursor = result.items.last().map(|e| e.seq).or(Some(start));
        let offered = p.offered.max(result.cursor.unwrap_or(start));
        let scanned = if result.has_more {
            p.scanned.max(offered)
        } else {
            p.scanned.max(barrier(&tx)?)
        };
        result.high_water = offered;
        if existing.is_some() && offered == p.offered && scanned == p.scanned {
            tx.commit()?;
            return Ok(result);
        }
        if write {
            if existing.is_none() {
                register(
                    &tx,
                    revision,
                    consumer,
                    Progress {
                        ack: p.ack,
                        offered,
                        scanned,
                    },
                )?;
            } else {
                tx.execute("UPDATE feed_consumer_progress SET offered=?1,scanned=?2 WHERE revision=?3 AND consumer=?4",params![offered,scanned,revision,consumer])?;
            }
            tx.commit()?;
            return Ok(result);
        }
    }
    unreachable!("the write pass always returns")
}
pub(super) fn ack(
    db: &Connection,
    key: &str,
    revision: i64,
    consumer: &str,
    seq: i64,
) -> Result<SubscriptionCheckpoint> {
    id(consumer)?;
    if seq < 0 {
        return Err(PersistError::InvalidInput("checkpoint must be nonnegative"));
    }
    let tx = db.begin(true)?;
    let sub = bound(&tx, key, revision, true)?;
    let p = progress(&tx, revision, consumer)?.unwrap_or_default();
    if seq > p.offered {
        return Err(PersistError::Conflict(
            "checkpoint exceeds offered sequence",
        ));
    }
    if seq > p.ack {
        let mut c = Conditions::filter(&sub.config.filter)?;
        c.one("seq=", Value::Integer(seq));
        if tx
            .query_row(
                &format!("SELECT seq FROM feed_entries {}", c.predicates()),
                c.args().as_slice(),
                |r| r.get::<i64>(0),
            )
            .optional()?
            .is_none()
        {
            return Err(PersistError::Conflict(
                "checkpoint does not identify an eligible event",
            ));
        }
        tx.execute(
            "UPDATE feed_consumer_progress SET acknowledged=?1 WHERE revision=?2 AND consumer=?3",
            params![seq, revision, consumer],
        )?;
    }
    tx.commit()?;
    Ok(SubscriptionCheckpoint {
        revision,
        seq: p.ack.max(seq),
    })
}
