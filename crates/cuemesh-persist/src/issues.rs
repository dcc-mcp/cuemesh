//! Indexed issue payloads. Only migration reads the legacy settings document.
use crate::{db::Connection, db::OptionalExtension, PersistError};
use cuemesh_core::work_tracker::{IssueRecord, WorkItemKind, WorkStatusState};
use cuemesh_core::ApprovalRecord;
use rusqlite::{params, ToSql};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct IssueSnapshot {
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub next_seq: u64,
    #[serde(default)]
    pub records: BTreeMap<String, IssueRecord>,
}

#[derive(Clone, Debug)]
pub enum IssueSelection {
    All,
    Ids(Vec<String>),
    Session(String),
    External { tracker: String, keys: Vec<String> },
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct IssueFilter {
    pub source: Option<String>,
    pub project: Option<String>,
    pub kind: Option<String>,
    pub parent_id: Option<String>,
    pub status: Option<String>,
    pub priority: Option<String>,
    pub q: Option<String>,
    pub session_id: Option<String>,
    pub has_pr: Option<bool>,
    pub compact: Option<bool>,
    pub limit: Option<usize>,
    /// JSON encoded `(updated_at, key)` tuple, exclusive of the previous page.
    pub cursor: Option<String>,
}

#[derive(Debug, Default)]
pub struct IssueCounts {
    pub total: usize,
    pub by_status: BTreeMap<String, usize>,
    pub projects: BTreeMap<String, usize>,
}

pub struct IssuePage {
    pub items: Vec<IssueRecord>,
    pub counts: IssueCounts,
    pub subtask_counts: BTreeMap<String, usize>,
    pub next_cursor: Option<String>,
}

pub struct IssueDetail {
    pub issue: IssueRecord,
    pub subtasks: Vec<IssueRecord>,
    pub approvals: Vec<ApprovalRecord>,
}

fn status_name(status: WorkStatusState) -> &'static str {
    match status {
        WorkStatusState::NotStarted => "not_started",
        WorkStatusState::InProgress => "in_progress",
        WorkStatusState::Review => "review",
        WorkStatusState::Blocked => "blocked",
        WorkStatusState::Done => "done",
    }
}

pub fn issue_project_name(issue: &IssueRecord) -> Option<&str> {
    issue
        .folder
        .as_ref()
        .map(|f| f.project.as_str())
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            issue
                .metadata
                .get("project")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
}

fn escaped(value: &str) -> String {
    value
        .replace('!', "!!")
        .replace('%', "!%")
        .replace('_', "!_")
}

pub(crate) fn migrate(connection: &Connection) -> Result<(), PersistError> {
    let tx = connection.begin(true)?;
    migrate_in(&tx)?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn migrate_in(connection: &Connection) -> Result<(), PersistError> {
    connection.execute_batch(include_str!("issues.sql"))?;
    if ensure_search_text_column(connection)? {
        let records = records(connection, "SELECT payload FROM issue_records", &[])?;
        for record in &records {
            put(connection, record)?;
        }
    }
    if connection
        .query_row(
            "SELECT revision FROM issue_state WHERE singleton=1",
            params![],
            |r| r.get::<i64>(0),
        )
        .optional()?
        .is_none()
    {
        let (_, raw) = crate::read_settings(connection, "issues:v1:records")?;
        // Fail atomically on malformed historical data instead of silently losing it.
        let mut legacy: IssueSnapshot = if raw.is_null() {
            IssueSnapshot::default()
        } else {
            serde_json::from_value(raw)?
        };
        if legacy.next_seq < 100 {
            legacy.next_seq = 100 + legacy.records.len() as u64;
        }
        connection.execute(
            "INSERT INTO issue_state(singleton, revision, next_seq) VALUES (1, 0, ?1)",
            [legacy.next_seq as i64],
        )?;
        for record in legacy.records.values() {
            put(connection, record)?;
        }
    }
    Ok(())
}

fn ensure_search_text_column(connection: &Connection) -> Result<bool, PersistError> {
    let exists = if connection.sqlite().is_some() {
        connection.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('issue_records') WHERE name='search_text'",
            params![],
            |row| row.get::<i64>(0),
        )? > 0
    } else {
        connection.query_row(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='issue_records' AND column_name='search_text'",
            params![], |row| row.get::<i64>(0),
        )? > 0
    };
    if !exists {
        connection.execute(
            "ALTER TABLE issue_records ADD COLUMN search_text TEXT",
            params![],
        )?;
    }
    Ok(!exists)
}

fn records(
    connection: &Connection,
    sql: &str,
    args: &[String],
) -> Result<Vec<IssueRecord>, PersistError> {
    let bind: Vec<&dyn ToSql> = args.iter().map(|v| v as &dyn ToSql).collect();
    let payloads = connection
        .prepare(sql)?
        .query_map(bind.as_slice(), |r| r.get::<String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    payloads
        .into_iter()
        .map(|v| Ok(serde_json::from_str(&v)?))
        .collect()
}

/// `All` selects the full collection for explicit collection consumers; mutations
/// normally supply just their target and optional parent identifiers.
pub(crate) fn snapshot(
    connection: &Connection,
    selection: &IssueSelection,
) -> Result<IssueSnapshot, PersistError> {
    let tx = connection.begin(false)?;
    let (revision, next_seq): (i64, i64) = tx.query_row(
        "SELECT revision, next_seq FROM issue_state WHERE singleton=1",
        params![],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let (sql, args) = match selection {
        IssueSelection::All => ("SELECT payload FROM issue_records".to_owned(), vec![]),
        IssueSelection::Session(session) => (
            "SELECT payload FROM issue_records WHERE id IN (
                SELECT issue_id FROM issue_terms WHERE kind='session' AND value=?1
             ) ORDER BY id LIMIT 1"
                .to_owned(),
            vec![session.clone()],
        ),
        IssueSelection::Ids(ids) => {
            let mut args = Vec::new();
            let mut clauses = Vec::new();
            for id in ids {
                let trimmed = id.trim().to_owned();
                args.push(trimmed.clone());
                let exact = args.len();
                args.push(trimmed.to_ascii_lowercase());
                clauses.push(format!("id=?{exact} OR lookup_key=?{}", args.len()));
            }
            (
                format!(
                    "SELECT payload FROM issue_records WHERE {}",
                    if clauses.is_empty() {
                        "0=1".into()
                    } else {
                        clauses.join(" OR ")
                    }
                ),
                args,
            )
        }
        IssueSelection::External { tracker, keys } => {
            let args = keys
                .iter()
                .map(|key| serde_json::to_string(&(tracker, key)))
                .collect::<Result<Vec<_>, _>>()?;
            if args.is_empty() {
                (
                    "SELECT payload FROM issue_records WHERE 0=1".to_owned(),
                    args,
                )
            } else {
                let placeholders = (1..=args.len())
                    .map(|n| format!("?{n}"))
                    .collect::<Vec<_>>()
                    .join(",");
                (format!("SELECT payload FROM issue_records WHERE id IN (SELECT issue_id FROM issue_terms WHERE kind='external' AND value IN ({placeholders}))"), args)
            }
        }
    };
    let records = records(&tx, &sql, &args)?
        .into_iter()
        .map(|r| (r.id.clone(), r))
        .collect();
    tx.commit()?;
    Ok(IssueSnapshot {
        revision,
        next_seq: next_seq as u64,
        records,
    })
}

pub(crate) fn commit(
    connection: &Connection,
    revision: i64,
    next_seq: u64,
    changes: &[IssueRecord],
) -> Result<(), PersistError> {
    let tx = connection.begin(true)?;
    if tx.execute(
        "UPDATE issue_state SET revision=revision+1, next_seq=?1 WHERE singleton=1 AND revision=?2",
        params![next_seq as i64, revision],
    )? != 1
    {
        return Err(PersistError::StaleRevision);
    }
    // Preserve the existing retention policy without hydrating old payloads.
    tx.execute("DELETE FROM issue_records WHERE id IN (SELECT id FROM issue_records ORDER BY updated_at DESC, id DESC LIMIT 2147483647 OFFSET 500)", params![])?;
    for record in changes {
        put(&tx, record)?;
    }
    tx.commit()?;
    Ok(())
}

/// Delete a checked set of local issue records in one optimistic transaction.
/// External tracker records are deliberately untouched. Callers resolve the
/// target and any descendants before entering this storage primitive.
pub(crate) fn delete(
    connection: &Connection,
    revision: i64,
    ids: &[String],
) -> Result<(), PersistError> {
    let tx = connection.begin(true)?;
    if tx.execute(
        "UPDATE issue_state SET revision=revision+1 WHERE singleton=1 AND revision=?1",
        [revision],
    )? != 1
    {
        return Err(PersistError::StaleRevision);
    }
    for id in ids {
        tx.execute("DELETE FROM issue_records WHERE id=?1", [id])?;
    }
    tx.commit()?;
    Ok(())
}

fn put(connection: &Connection, r: &IssueRecord) -> Result<(), PersistError> {
    let old_approval_keys = connection
        .prepare("SELECT value FROM issue_terms WHERE issue_id=?1 AND kind='approval_key'")?
        .query_map([&r.id], |row| row.get::<String>(0))?
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    let approval_keys: std::collections::BTreeSet<_> = r
        .external_bindings
        .iter()
        .map(|b| format!("{}:{}", b.tracker_id, b.external_id))
        .collect();
    let project = issue_project_name(r);
    let mut search_text = format!("{} {} {}", r.key, r.title, r.description);
    if let Some(project) = project {
        search_text.push(' ');
        search_text.push_str(project);
    }
    for label in &r.labels {
        search_text.push(' ');
        search_text.push_str(label);
    }
    for pr in &r.linked_prs {
        search_text.push(' ');
        search_text.push_str(&pr.title);
        search_text.push(' ');
        search_text.push_str(&pr.repo);
    }
    for binding in &r.external_bindings {
        search_text.push(' ');
        search_text.push_str(&binding.external_id);
        if let Some(key) = &binding.external_key {
            search_text.push(' ');
            search_text.push_str(key);
        }
    }
    connection.execute("INSERT INTO issue_records(id, issue_key, lookup_key, updated_at, status, raw_status, project, project_lookup, kind, raw_type, parent_id, parent_key, priority, assignee, has_pr, has_external, search_text, payload)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)
        ON CONFLICT(id) DO UPDATE SET issue_key=excluded.issue_key, lookup_key=excluded.lookup_key, updated_at=excluded.updated_at, status=excluded.status, raw_status=excluded.raw_status, project=excluded.project, project_lookup=excluded.project_lookup, kind=excluded.kind, raw_type=excluded.raw_type, parent_id=excluded.parent_id, parent_key=excluded.parent_key, priority=excluded.priority, assignee=excluded.assignee, has_pr=excluded.has_pr, has_external=excluded.has_external, search_text=excluded.search_text, payload=excluded.payload",
        params![r.id,r.key,r.key.to_ascii_lowercase(),r.updated_at,status_name(r.status_state),r.raw_status.to_ascii_lowercase(),project,project.map(str::to_ascii_lowercase),r.kind.as_str(),r.raw_type.as_ref().map(|s| s.to_ascii_lowercase()),r.parent_id,r.parent_key,r.priority.as_ref().map(|s| s.to_ascii_lowercase()),r.assignee.as_ref().map(|s| s.to_ascii_lowercase()),i64::from(!r.linked_prs.is_empty()),i64::from(!r.external_bindings.is_empty()),search_text.to_ascii_lowercase(),serde_json::to_string(r)?])?;
    connection.execute("DELETE FROM issue_terms WHERE issue_id=?1", [&r.id])?;
    let mut terms = std::collections::BTreeSet::new();
    for label in &r.labels {
        terms.insert(("label", label.to_ascii_lowercase()));
    }
    for binding in &r.bound_sessions {
        terms.insert(("session", binding.session_id.clone()));
        terms.insert(("direct_session", binding.session_id.clone()));
        if let Some(parent) = &binding.parent_session_id {
            terms.insert(("session", parent.clone()));
        }
    }
    for binding in &r.external_bindings {
        terms.insert((
            "external",
            serde_json::to_string(&(&binding.tracker_id, &binding.external_id))?,
        ));
        if let Some(key) = &binding.external_key {
            terms.insert((
                "external",
                serde_json::to_string(&(&binding.tracker_id, key))?,
            ));
        }
        terms.insert(("source", binding.tracker_id.to_ascii_lowercase()));
        terms.insert(("source", binding.driver.to_ascii_lowercase()));
        terms.insert((
            "approval_key",
            format!("{}:{}", binding.tracker_id, binding.external_id),
        ));
    }
    for (kind, value) in terms {
        connection.execute(
            "INSERT INTO issue_terms(issue_id,kind,value) VALUES (?1,?2,?3)",
            params![r.id, kind, value],
        )?;
    }
    if old_approval_keys != approval_keys {
        connection.execute(
            "DELETE FROM issue_approval_links WHERE issue_id=?1",
            [&r.id],
        )?;
        connection.execute("INSERT INTO issue_approval_links(issue_id,approval_id)
            SELECT DISTINCT t.issue_id,a.id FROM issue_terms t JOIN approvals a ON a.summary <> REPLACE(a.summary,t.value,'') WHERE t.issue_id=?1 AND t.kind='approval_key' AND a.status='pending'", [&r.id])?;
    }
    Ok(())
}

/// Match external bindings at write time. Detail reads then use a keyed join,
/// even if unrelated approval history is very large.
pub(crate) fn approval_links(connection: &Connection, id: &str) -> Result<(), PersistError> {
    connection.execute(
        "DELETE FROM issue_approval_links WHERE approval_id=?1",
        [id],
    )?;
    connection.execute("INSERT INTO issue_approval_links(issue_id,approval_id)
        SELECT DISTINCT t.issue_id,a.id FROM approvals a JOIN issue_terms t ON a.summary <> REPLACE(a.summary,t.value,'')
        WHERE a.id=?1 AND a.status='pending' AND t.kind='approval_key'", [id])?;
    Ok(())
}

#[derive(Default)]
struct Predicate {
    clauses: Vec<String>,
    args: Vec<String>,
}
impl Predicate {
    fn bind(&mut self, value: impl Into<String>) -> String {
        self.args.push(value.into());
        format!("?{}", self.args.len())
    }
    fn equal(&mut self, column: &str, value: &str) {
        let p = self.bind(value.to_ascii_lowercase());
        self.clauses.push(format!("{column}={p}"));
    }
    fn term(&mut self, kind: &str, value: &str, contains: bool) {
        let value = if contains {
            format!("%{}%", escaped(value))
        } else {
            value.to_owned()
        };
        let p = self.bind(value);
        self.clauses.push(format!("EXISTS (SELECT 1 FROM issue_terms t WHERE t.issue_id=i.id AND t.kind='{kind}' AND t.value {} {p}{})", if contains { "LIKE" } else { "=" }, if contains { " ESCAPE '!'" } else { "" }));
    }
    fn kind(&mut self, value: &str) {
        let p = self.bind(value.to_ascii_lowercase());
        let normalized = self.bind(WorkItemKind::normalize(value, false).as_str());
        self.clauses.push(format!(
            "(i.kind={normalized} OR i.kind={p} OR i.raw_type={p})"
        ));
    }
    fn status(&mut self, value: &str) {
        let p = self.bind(value.to_ascii_lowercase());
        let normalized = self.bind(status_name(WorkStatusState::normalize(value, None)));
        self.clauses
            .push(format!("(i.status={normalized} OR i.raw_status={p})"));
    }
    fn parent(&mut self, value: &str) {
        let p = self.bind(value.to_ascii_lowercase());
        self.clauses.push(format!(
            "(LOWER(i.parent_id)={p} OR LOWER(i.parent_key)={p})"
        ));
    }
    fn source(&mut self, value: &str) {
        if value.eq_ignore_ascii_case("local") || value.eq_ignore_ascii_case("native") {
            self.clauses.push("i.has_external=0".into());
        } else {
            self.term("source", &value.to_ascii_lowercase(), false);
        }
    }
    fn sql(&self) -> String {
        if self.clauses.is_empty() {
            "1=1".into()
        } else {
            self.clauses.join(" AND ")
        }
    }
}

fn nonempty(value: &Option<String>, all: bool) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && (!all || !s.eq_ignore_ascii_case("all")))
}
fn predicate(filter: &IssueFilter) -> Result<Predicate, PersistError> {
    let mut p = Predicate::default();
    if let Some(v) = nonempty(&filter.source, true) {
        p.source(v);
    }
    if let Some(v) = nonempty(&filter.project, true) {
        p.equal("i.project_lookup", v);
    }
    if let Some(v) = nonempty(&filter.kind, true) {
        p.kind(v);
    }
    if let Some(v) = nonempty(&filter.parent_id, false) {
        p.parent(v);
    }
    if let Some(v) = nonempty(&filter.status, false) {
        p.status(v);
    }
    if let Some(v) = nonempty(&filter.priority, false) {
        p.equal("i.priority", v);
    }
    if let Some(v) = nonempty(&filter.session_id, false) {
        p.term("session", v, false);
    }
    if filter.has_pr == Some(true) {
        p.clauses.push("i.has_pr=1".into());
    }
    if let Some(q) = nonempty(&filter.q, false) {
        let tokens = q.split_whitespace().collect::<Vec<_>>();
        if tokens.len() > 64 {
            return Err(PersistError::InvalidInput("issue query has too many terms"));
        }
        for token in tokens {
            let low = token.to_ascii_lowercase();
            if let Some((key, value)) = low.split_once(':') {
                match key {
                    "is" => {
                        let clause = match value {
                            "pr" => "i.has_pr=1",
                            "issue" => "i.kind='issue'",
                            "task" => "i.kind IN ('task','dcc_task')",
                            "subtask" => "(i.kind='subtask' OR i.parent_id IS NOT NULL)",
                            "top_level" | "root" => {
                                "(i.parent_id IS NULL AND i.parent_key IS NULL)"
                            }
                            "open" => "i.status<>'done'",
                            "closed" | "done" => "i.status='done'",
                            "blocked" => "i.status='blocked'",
                            "review" => "i.status='review'",
                            "in_progress" | "active" => "i.status='in_progress'",
                            "local" => "i.has_external=0",
                            "synced" => "i.has_external=1",
                            _ => "1=1",
                        };
                        p.clauses.push(clause.into());
                        continue;
                    }
                    "type" | "kind" => {
                        p.kind(value);
                        continue;
                    }
                    "parent" => {
                        p.parent(value);
                        continue;
                    }
                    "source" => {
                        p.source(value);
                        continue;
                    }
                    "status" => {
                        p.status(value);
                        continue;
                    }
                    "priority" => {
                        p.equal("i.priority", value);
                        continue;
                    }
                    "project" => {
                        p.equal("i.project_lookup", value);
                        continue;
                    }
                    "assignee" => {
                        let v = p.bind(format!("%{}%", escaped(value)));
                        p.clauses.push(format!("i.assignee LIKE {v} ESCAPE '!'"));
                        continue;
                    }
                    "label" => {
                        p.term("label", value, false);
                        continue;
                    }
                    _ => {}
                }
            }
            let value = p.bind(format!("%{}%", escaped(&low)));
            p.clauses
                .push(format!("i.search_text LIKE {value} ESCAPE '!'"));
        }
    }
    Ok(p)
}

fn aggregate(connection: &Connection, p: &Predicate) -> Result<IssueCounts, PersistError> {
    let bind: Vec<&dyn ToSql> = p.args.iter().map(|v| v as &dyn ToSql).collect();
    let sql = format!(
        "SELECT i.status,i.project,COUNT(*) FROM issue_records i
         WHERE {} GROUP BY i.status,i.project
         UNION ALL
         SELECT '',i.project,COUNT(*) FROM issue_records i
         WHERE i.project IS NOT NULL GROUP BY i.project",
        p.sql()
    );
    let groups = connection
        .prepare(&sql)?
        .query_map(bind.as_slice(), |row| {
            Ok((
                row.get::<String>(0)?,
                row.get::<Option<String>>(1)?,
                row.get::<i64>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut counts = IssueCounts {
        by_status: ["not_started", "in_progress", "review", "blocked", "done"]
            .into_iter()
            .map(|s| (s.into(), 0))
            .collect(),
        ..Default::default()
    };
    for (status, project, n) in groups {
        if status.is_empty() {
            if let Some(project) = project {
                counts.projects.insert(project, n as usize);
            }
            continue;
        }
        counts.total += n as usize;
        *counts.by_status.entry(status).or_default() += n as usize;
    }
    Ok(counts)
}

pub(crate) fn counts(connection: &Connection) -> Result<IssueCounts, PersistError> {
    aggregate(connection, &Predicate::default())
}

pub(crate) fn page(
    connection: &Connection,
    filter: &IssueFilter,
) -> Result<IssuePage, PersistError> {
    let tx = connection.begin(false)?;
    let mut p = predicate(filter)?;
    let counts = aggregate(&tx, &p)?;
    if let Some(cursor) = &filter.cursor {
        let (at, key): (String, String) = serde_json::from_str(cursor)
            .map_err(|_| PersistError::InvalidInput("invalid issue cursor"))?;
        let at = p.bind(at);
        let key = p.bind(key);
        p.clauses.push(format!(
            "(i.updated_at<{at} OR (i.updated_at={at} AND i.issue_key<{key}))"
        ));
    }
    let limit = filter.limit.unwrap_or(100).clamp(1, 200);
    let sql = format!(
        "SELECT i.payload FROM issue_records i WHERE {}
         ORDER BY i.updated_at DESC,i.issue_key DESC LIMIT {}",
        p.sql(),
        limit + 1
    );
    let mut items = records(&tx, &sql, &p.args)?;
    let more = items.len() > limit;
    items.truncate(limit);
    let next_cursor = if more {
        items
            .last()
            .map(|r| serde_json::to_string(&(&r.updated_at, &r.key)))
            .transpose()?
    } else {
        None
    };
    let mut subtask_counts = BTreeMap::new();
    if !items.is_empty() {
        let args: Vec<String> = items.iter().map(|r| r.id.clone()).collect();
        let bind: Vec<&dyn ToSql> = args.iter().map(|v| v as &dyn ToSql).collect();
        let placeholders = (1..=args.len())
            .map(|n| format!("?{n}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT parent_id,COUNT(*) FROM issue_records
             WHERE parent_id IN ({placeholders}) GROUP BY parent_id"
        );
        let groups = tx
            .prepare(&sql)?
            .query_map(bind.as_slice(), |row| {
                Ok((row.get::<String>(0)?, row.get::<i64>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        for (id, n) in groups {
            subtask_counts.insert(id, n as usize);
        }
    }
    tx.commit()?;
    Ok(IssuePage {
        items,
        counts,
        subtask_counts,
        next_cursor,
    })
}

pub(crate) fn detail(connection: &Connection, id: &str) -> Result<IssueDetail, PersistError> {
    let id = id.trim();
    let tx = connection.begin(false)?;
    let issue = records(
        &tx,
        "SELECT payload FROM issue_records WHERE id=?1 OR lookup_key=?2
         ORDER BY CASE WHEN id=?1 THEN 0 ELSE 1 END LIMIT 1",
        &[id.into(), id.trim().to_ascii_lowercase()],
    )?
    .pop()
    .ok_or_else(|| PersistError::NotFound(format!("issue '{id}'")))?;
    let subtasks = records(
        &tx,
        "SELECT payload FROM issue_records WHERE id<>?1 AND (parent_id=?1 OR parent_key=?2) ORDER BY id",
        &[issue.id.clone(), issue.key.clone()],
    )?;
    let approvals = tx.prepare("SELECT a.id,a.session_id,a.run_id,a.status,a.summary,a.created_at,a.decided_at,a.decided_by FROM approvals a
        WHERE a.status='pending' AND a.id IN (
            SELECT approval_id FROM issue_approval_links WHERE issue_id=?1
            UNION SELECT a2.id FROM issue_terms t JOIN approvals a2 ON a2.session_id=t.value AND a2.status='pending' WHERE t.issue_id=?1 AND t.kind='direct_session'
        ) ORDER BY a.created_at DESC,a.id DESC LIMIT 100")?
        .query_map([&issue.id], |row| {
            Ok(ApprovalRecord {
                id: row.get(0)?, session_id: row.get(1)?, run_id: row.get(2)?,
                status: row.get(3)?, summary: row.get(4)?, created_at: row.get(5)?,
                decided_at: row.get(6)?, decided_by: row.get(7)?,
            })
        })?.collect::<Result<Vec<_>, _>>()?;
    tx.commit()?;
    Ok(IssueDetail {
        issue,
        subtasks,
        approvals,
    })
}

#[cfg(test)]
mod tests;
