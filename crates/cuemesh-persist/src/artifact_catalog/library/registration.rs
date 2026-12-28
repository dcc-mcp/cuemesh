//! Atomically bind opt-in publications to a successful, caller-owned chat
//! turn. Use only the receipt identity and attempt, never transcript or file bytes.
use crate::{
    coding_thread::THREADS_KEY, db::Connection, params, quota::Subject, read_settings,
    write_settings, OptionalExtension, PersistError, PostgresStore, RelationalStore,
};
use async_trait::async_trait;
use cuemesh_core::library::OutputAssetKind;
use serde_json::{json, Value};
use std::collections::HashSet;

pub const OUTPUTS_KEY: &str = "library:v1:outputs";
pub const MAX_OUTPUTS: usize = 800;
pub const MAX_BATCH: usize = 64;
pub const SOURCE: &str = "desktop_generated";

/// Only the service constructs these. The wire request has no ID, title,
/// project ID, user identity or raw settings document.
pub struct Publication {
    pub id: String,
    pub path: String,
    pub kind: OutputAssetKind,
    pub title: String,
}

pub struct Batch {
    pub account: String,
    pub session: String,
    pub agent: String,
    pub run: String,
    pub project: Option<String>,
    pub project_id: Option<String>,
    pub threads_revision: i64,
    pub policy_revision: i64,
    pub outputs: Vec<Publication>,
}

#[async_trait]
pub trait PublicationStore {
    async fn publication_anchor(&self, hint: Anchor)
        -> Result<Option<(String, i64)>, PersistError>;
    async fn register_publications(&self, batch: Batch) -> Result<usize, PersistError>;
}

#[async_trait]
impl PublicationStore for RelationalStore {
    async fn publication_anchor(
        &self,
        hint: Anchor,
    ) -> Result<Option<(String, i64)>, PersistError> {
        anchor(self, hint)
    }

    async fn register_publications(&self, batch: Batch) -> Result<usize, PersistError> {
        register(self, batch)
    }
}

#[async_trait]
impl PublicationStore for PostgresStore {
    async fn publication_anchor(
        &self,
        hint: Anchor,
    ) -> Result<Option<(String, i64)>, PersistError> {
        self.execute(move |store| anchor(store, hint)).await
    }

    async fn register_publications(&self, batch: Batch) -> Result<usize, PersistError> {
        self.execute(move |store| register(store, batch)).await
    }
}

struct Turn {
    message: String,
    seq: i64,
    completed: String,
}

fn missing() -> PersistError {
    PersistError::NotFound("library turn".into())
}

fn same_directory(project: &str, execution: &str) -> bool {
    // The server already compared the request to the stored spelling. The
    // admitted runtime directory may have canonical drive case or separators.
    #[cfg(windows)]
    {
        project
            .replace('/', "\\")
            .trim_end_matches('\\')
            .eq_ignore_ascii_case(execution.trim_end_matches('\\'))
    }
    #[cfg(not(windows))]
    {
        std::path::Path::new(project) == std::path::Path::new(execution)
    }
}

fn turn(db: &Connection, batch: &Batch) -> Result<Turn, PersistError> {
    let subject = Subject::current();
    if !subject.permits(&batch.account) || subject.as_str() == "system" {
        return Err(missing());
    }
    // Recheck both revisions under the same write reservation as the
    // registry. A concurrent archive, project rebind or revoke must win.
    for (key, expected) in [
        (THREADS_KEY.to_owned(), batch.threads_revision),
        (
            format!("session_policy:{}", batch.session),
            batch.policy_revision,
        ),
    ] {
        let actual = db
            .query_row(
                "SELECT revision FROM workspace_settings WHERE key=?1",
                [key],
                |row| row.get::<i64>(0),
            )
            .optional()?
            .unwrap_or(0);
        if actual != expected {
            return Err(PersistError::StaleRevision);
        }
    }
    let (origin, execution) = completion(db, &batch.run, &batch.session, &batch.agent)?;
    let (revision, ledger) = read_settings(db, &crate::deployment_key(&batch.run))?;
    let snapshot = &ledger["snapshots"][&batch.agent];
    let bound = &snapshot["project"];
    if revision > 0
        && (!snapshot.is_object()
            || snapshot["contract"]["permission_boundary"]["account_id"] != batch.account)
    {
        return Err(missing());
    }
    if !bound.is_null()
        && (bound["agent"] != batch.agent || bound["path"].as_str() != execution.as_deref())
    {
        return Err(missing());
    }
    match (&batch.project, &execution) {
        (Some(project), Some(dir))
            if (revision == 0 || !bound.is_null()) && same_directory(project, dir) => {}
        (None, _) if bound.is_null() && (execution.is_none() || revision > 0) => {}
        _ => return Err(missing()),
    }
    Ok(origin)
}

fn completion(
    db: &Connection,
    run: &str,
    session: &str,
    agent: &str,
) -> Result<(Turn, Option<String>), PersistError> {
    let subject = Subject::current();
    let message = format!("msg_{}_assistant", run);
    // The append-message route can never manufacture a matching committed
    // turn: only finish_claimed_task writes run and attempt on message.created.
    let (status, completed, execution, seq) = db.query_row(
        "SELECT t.status,t.completed_at,t.execution_dir,
                CASE WHEN t.last_error IS NULL AND t.attempts>0 AND t.lease_generation>0
                      AND e.id IS NOT NULL THEN m.seq END
         FROM tasks t JOIN sessions s ON s.id=t.session_id AND s.agent_id=t.agent_id
         LEFT JOIN messages m ON m.id=?5 AND m.session_id=t.session_id AND m.role='assistant'
         LEFT JOIN events e ON e.id=?6 AND e.session_id=m.session_id AND e.event_type='message.created'
              AND json_extract(e.data_json,'$.run_id')=t.id
              AND CAST(json_extract(e.data_json,'$.attempt') AS TEXT)=CAST(t.attempts AS TEXT)
         WHERE t.id=?1 AND t.session_id=?2 AND t.agent_id=?3 AND t.quota_subject=?4
           AND t.kind='prompt' AND t.source IN ('web','live') AND t.thread_id=s.id AND s.status='open'",
        params![run, session, agent, subject.as_str(), message, format!("evt_{message}")],
        |r| Ok((r.get::<String>(0)?,r.get::<Option<String>>(1)?,
                r.get::<Option<String>>(2)?,r.get::<Option<i64>>(3)?)),
    ).optional()?.ok_or_else(missing)?;
    let stale = || PersistError::Conflict("library turn is incomplete or stale");
    if status != "completed" {
        return Err(stale());
    }
    let seq = seq.filter(|seq| *seq >= 0).ok_or_else(stale)?;
    let completed = completed
        .filter(|at| chrono::DateTime::parse_from_rfc3339(at).is_ok())
        .ok_or_else(stale)?;
    Ok((
        Turn {
            message,
            seq,
            completed,
        },
        execution,
    ))
}

pub struct Anchor {
    pub session: String,
    pub agent: String,
    pub run: Option<String>,
    pub message: Option<String>,
    pub seq: Option<i64>,
}

// Legacy registrations can carry a message hint. Opt-in records additionally
// require the same owned run and receipt on every authorized re-read.
fn anchor(store: &RelationalStore, hint: Anchor) -> Result<Option<(String, i64)>, PersistError> {
    let db = store.read_connection()?;
    if let Some(run) = hint.run {
        return match completion(&db, &run, &hint.session, &hint.agent) {
            Ok((turn, _))
                if hint.message.as_ref() == Some(&turn.message) && hint.seq == Some(turn.seq) =>
            {
                Ok(Some((turn.message, turn.seq)))
            }
            Ok(_) | Err(PersistError::NotFound(_) | PersistError::Conflict(_)) => Ok(None),
            Err(error) => Err(error),
        };
    }
    if hint.message.is_none() && hint.seq.is_none() {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT id,seq FROM messages WHERE session_id=?1 AND role='assistant'
            AND (CAST(?2 AS TEXT) IS NULL OR id=?2)
            AND (CAST(?3 AS BIGINT) IS NULL OR seq=?3) ORDER BY seq,id LIMIT 1",
            params![hint.session, hint.message, hint.seq],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

/// Compare existing manual labels to a validated claim. Match the discovery
/// projection without ever treating a Studio address as a project file.
fn same_output(path: &str, root: Option<&str>, claim: &str) -> bool {
    if path == claim {
        return true;
    }
    if let Some(id) = claim.strip_prefix("artifact://") {
        return path
            .strip_prefix("/a/")
            .or_else(|| path.strip_prefix("/api/v1/artifacts/"))
            .is_some_and(|p| p.strip_suffix('/').unwrap_or(p) == id);
    }
    let Some(root) = root else { return false };
    if path.len() > 1536 || path.starts_with("/artifacts/") || claim.starts_with('/') {
        return false;
    }
    let normalized = path.replace('\\', "/");
    if !normalized.starts_with('/') && !normalized.contains(':') {
        return normalized == claim;
    }
    let root = root.replace('\\', "/");
    let root = root.trim_end_matches('/');
    let Some(prefix) = normalized.get(..root.len()) else {
        return false;
    };
    (prefix == root || (cfg!(windows) && prefix.eq_ignore_ascii_case(root)))
        && normalized[root.len()..].strip_prefix('/') == Some(claim)
}

fn register(store: &RelationalStore, batch: Batch) -> Result<usize, PersistError> {
    if batch.outputs.len() > MAX_BATCH {
        return Err(PersistError::InvalidInput("too many publications"));
    }
    let conn = store.connection()?;
    let tx = conn.begin(true)?;
    let origin = turn(&tx, &batch)?;
    let (revision, mut document) = read_settings(&tx, OUTPUTS_KEY)?;
    if revision == 0 {
        document = json!({"items":[]});
    }
    let invalid = || PersistError::Conflict("library registry is unavailable");
    let items = document
        .get_mut("items")
        .and_then(Value::as_array_mut)
        .ok_or_else(invalid)?;
    if items.len() > MAX_OUTPUTS
        || items.iter().any(|item| {
            !item["id"].is_string()
                || !item["path"].is_string()
                || !item["title"].is_string()
                || !item["kind"].is_string()
                || !item["created_at"].is_string()
        })
    {
        return Err(invalid());
    }
    // Do not deserialize and rewrite legacy records: preserve manual titles,
    // issue associations, extension fields and the original stable IDs.
    let mut accepted = 0;
    let mut added = Vec::new();
    let mut ids = HashSet::new();
    for output in &batch.outputs {
        if ids.contains(&output.id) {
            accepted += 1;
            continue;
        }
        let same_label = |item: &Value| {
            item["path"]
                .as_str()
                .is_some_and(|p| same_output(p, batch.project.as_deref(), &output.path))
        };
        let existing = items.iter().find(|item| {
            item["id"] == output.id
                || (item["session_id"] == batch.session
                    && item["metadata"]["source"] != SOURCE
                    && same_label(item))
        });
        if let Some(item) = existing {
            if item["session_id"] == batch.session
                && item["kind"] == output.kind.as_str()
                && item["metadata"]["source"] != "message_scan"
                && same_label(item)
                && item["metadata"]
                    .get("account_id")
                    .is_none_or(|v| v.as_str() == Some(batch.account.as_str()))
                && (item["agent_id"].is_null() || item["agent_id"] == batch.agent)
                && item["metadata"].get("project_id").is_none_or(|v| {
                    match batch.project_id.as_deref() {
                        Some(p) => v.as_str() == Some(p),
                        None => v.is_null(),
                    }
                })
                && (item["metadata"]["source"] != SOURCE
                    || (item["metadata"]["run_id"] == batch.run
                        && item["message_id"] == origin.message
                        && item["turn_index"] == origin.seq
                        && item["path"] == output.path))
            {
                accepted += 1;
            }
            continue;
        }
        if items.len() + added.len() >= MAX_OUTPUTS {
            // Retention must not evict a manual publication as a side effect.
            continue;
        }
        ids.insert(output.id.clone());
        added.push(json!({
            "id":output.id, "title":output.title, "kind":output.kind, "path":output.path,
            "session_id":batch.session, "agent_id":batch.agent,
            "message_id":origin.message,"turn_index":origin.seq,"created_at":origin.completed,
            "metadata":{"source":SOURCE,"run_id":batch.run,"account_id":batch.account,
                        "project_id":batch.project_id}
        }));
        accepted += 1;
    }
    if !added.is_empty() {
        items.splice(..0, added);
        write_settings(&tx, OUTPUTS_KEY, &document)?;
    }
    tx.commit()?;
    Ok(accepted)
}
