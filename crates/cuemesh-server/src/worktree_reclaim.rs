//! Reclaim task-owned Git worktrees once their runtime has stopped and the
//! delivered output is provably durable outside the checkout.
//!
//! CueMesh owns scheduling and task state; the executing runtime owns checkout
//! preparation. Reclamation is deliberately conservative: a worktree is only
//! removed with `git worktree remove` (never `--force`), and anything that looks
//! like pending work or an undelivered artifact defers cleanup with a reason
//! recorded on the task.

use crate::artifacts::store::ArtifactStore;
use crate::{AppState, ServerError};
use cuemesh_core::TaskRecord;
use cuemesh_persist::PersistError;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

const OWNERSHIP_SETTINGS_KEY: &str = "task_worktrees";
const STATUS_SETTINGS_KEY: &str = "task_worktree_reclamation";
const IGNORED_TARGET: &str = ".cuemesh/task-reports";

/// How durable delivery of a task's changes was proven.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryKind {
    /// Changes are in a published commit (PR, patch or branch).
    Commit,
    /// A designated report is verified in durable task storage.
    Artifact,
}

impl DeliveryKind {
    pub(crate) fn serialize(self) -> &'static str {
        match self {
            Self::Commit => "commit",
            Self::Artifact => "artifact",
        }
    }

    pub(crate) fn deserialize(raw: &str) -> Option<Self> {
        match raw {
            "commit" => Some(Self::Commit),
            "artifact" => Some(Self::Artifact),
            _ => None,
        }
    }
}

fn clean(value: &Value) -> Option<String> {
    let raw = value.as_str()?.trim();
    (!raw.is_empty()).then(|| raw.to_owned())
}

fn valid_hex(value: &str) -> bool {
    !value.is_empty() && value.len() <= 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn path_key(path: &Path) -> Option<String> {
    let text = path.to_str()?.trim();
    if text.is_empty() || !Path::new(text).is_absolute() {
        return None;
    }
    let mut normalized = PathBuf::new();
    for component in Path::new(text).components() {
        match component {
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
            Component::CurDir => {}
            Component::ParentDir => return None,
        }
    }
    #[cfg(windows)]
    {
        let bytes = normalized.to_string_lossy().to_lowercase();
        Some(bytes)
    }
    #[cfg(not(windows))]
    {
        Some(normalized.to_string_lossy().into_owned())
    }
}

/// Record a task-owned worktree and its delivery proof.
///
/// The executing runtime owns checkout preparation and is the authority for
/// ownership; CueMesh stores the record and later reports the reclaim outcome.
pub(crate) async fn record_ownership(
    state: &AppState,
    task_id: &str,
    checkout: &Path,
    worktree: &Path,
    delivery: Option<(DeliveryKind, &str)>,
) -> Result<(), ServerError> {
    if task_id.trim().is_empty() {
        return Err(ServerError::InvalidRequest("empty task id".into()));
    }
    let checkout_key = path_key(checkout)
        .ok_or_else(|| ServerError::InvalidRequest("checkout must be an absolute path".into()))?;
    let worktree_key = path_key(worktree)
        .ok_or_else(|| ServerError::InvalidRequest("worktree must be an absolute path".into()))?;
    if !worktree.starts_with(checkout)
        || path_key(&checkout.join(".git")) == Some(worktree_key.clone())
    {
        return Err(ServerError::InvalidRequest(
            "worktree is not a checkout-owned directory".into(),
        ));
    }
    let delivery = match delivery {
        Some((kind, proof)) => {
            let proof = proof.trim();
            if proof.is_empty() {
                return Err(ServerError::InvalidRequest(
                    "delivery proof must not be empty".into(),
                ));
            }
            json!({"kind": kind.serialize(), "proof": proof})
        }
        None => Value::Null,
    };
    let entry = json!({
        "task_id": task_id,
        "checkout": checkout_key,
        "worktree": worktree.as_os_str().to_str().unwrap_or_default(),
        "delivery": delivery,
    });
    let (revision, mut map) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
    let object = map.as_object_mut().ok_or_else(|| {
        ServerError::InvalidRequest("task worktree ownership registry is corrupted".into())
    })?;
    object.insert(worktree_key, entry);
    state
        .store
        .replace_settings(OWNERSHIP_SETTINGS_KEY, revision, map)
        .await?;
    Ok(())
}

/// Result of evaluating one owned worktree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReclaimDecision {
    Removed,
    Deferred(String),
}

/// Evaluate every registered task-owned worktree and remove only those whose
/// runtime is stopped, whose Git status is clean, and whose designated reports
/// are verified in durable storage.
pub(crate) async fn reclaim_ready(
    state: &AppState,
) -> Result<Vec<(String, ReclaimDecision)>, ServerError> {
    let (ownership_revision, ownership) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
    let Some(entries) = ownership.as_object() else {
        return Ok(Vec::new());
    };
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let (status_revision, mut statuses) = state.store.settings(STATUS_SETTINGS_KEY).await?;
    let status_map = statuses.as_object_mut().ok_or_else(|| {
        ServerError::InvalidRequest("task worktree status registry is corrupted".into())
    })?;

    let mut results = Vec::new();
    for (key, entry) in entries {
        let Some(ownership) = Ownership::from_json(entry) else {
            continue;
        };
        if status_map.get(&ownership.task_id).is_some() {
            // A previously deferred task stays deferred until its blocker is
            // resolved and an explicit reclaim is requested.
            continue;
        }
        let decision = evaluate(state, &ownership).await;
        match &decision {
            ReclaimDecision::Removed => {
                status_map.insert(ownership.task_id.clone(), json!({"status": "removed"}));
            }
            ReclaimDecision::Deferred(reason) => {
                status_map.insert(
                    ownership.task_id.clone(),
                    json!({"status": "deferred", "reason": reason, "path": key}),
                );
            }
        }
        results.push((ownership.task_id.clone(), decision));
    }
    if results
        .iter()
        .any(|(_, d)| matches!(d, ReclaimDecision::Removed))
        || status_map.len() < statuses.as_object().map_or(0, |m| m.len())
    {
        state
            .store
            .replace_settings(STATUS_SETTINGS_KEY, status_revision, statuses)
            .await?;
    }
    let removed_keys: Vec<&String> = results
        .iter()
        .filter(|(_, d)| matches!(d, ReclaimDecision::Removed))
        .map(|(task_id, _)| {
            entries
                .iter()
                .find(|(_, entry)| entry.get("task_id").and_then(Value::as_str) == Some(task_id))
                .map(|(key, _)| key)
        })
        .flatten()
        .collect();
    if !removed_keys.is_empty() {
        let (current_revision, mut current) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
        if current_revision == ownership_revision {
            if let Some(object) = current.as_object_mut() {
                for key in removed_keys {
                    object.remove(key);
                }
                state
                    .store
                    .replace_settings(OWNERSHIP_SETTINGS_KEY, current_revision, current)
                    .await?;
            }
        }
    }
    Ok(results)
}

/// Re-evaluate one specific task's deferred worktree after a blocker was fixed.
pub(crate) async fn retry_task(
    state: &AppState,
    task_id: &str,
) -> Result<ReclaimDecision, ServerError> {
    let (ownership_revision, ownership) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
    let key = ownership
        .as_object()
        .and_then(|map| {
            map.iter()
                .find(|(_, v)| v.get("task_id").and_then(Value::as_str) == Some(task_id))
        })
        .map(|(k, _)| k.clone())
        .ok_or_else(|| ServerError::NotFound(format!("owned worktree for {task_id}")))?;
    let owned = Ownership::from_json(&ownership[&key]).ok_or_else(|| {
        ServerError::InvalidRequest("task worktree ownership is corrupted".into())
    })?;
    let decision = evaluate(state, &owned).await;
    let (status_revision, mut statuses) = state.store.settings(STATUS_SETTINGS_KEY).await?;
    if let Some(map) = statuses.as_object_mut() {
        match &decision {
            ReclaimDecision::Removed => {
                map.remove(task_id);
                let (current_revision, mut current) =
                    state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
                if current_revision == ownership_revision {
                    if let Some(object) = current.as_object_mut() {
                        object.remove(&key);
                        state
                            .store
                            .replace_settings(OWNERSHIP_SETTINGS_KEY, current_revision, current)
                            .await?;
                    }
                }
            }
            ReclaimDecision::Deferred(reason) => {
                map.insert(
                    task_id.to_owned(),
                    json!({"status": "deferred", "reason": reason, "path": key}),
                );
            }
        }
        state
            .store
            .replace_settings(STATUS_SETTINGS_KEY, status_revision, statuses)
            .await?;
    }
    Ok(decision)
}

/// Persist a deferred decision on a task's context so CueMesh can show why
/// cleanup did not happen.
pub(crate) async fn record_deferral(
    state: &AppState,
    task: &TaskRecord,
    outcome: &str,
    reason: Option<&str>,
) -> Result<(), PersistError> {
    let mut updated = task.clone();
    let mut context = updated.context.clone().unwrap_or_else(|| json!({}));
    let object = match context.as_object_mut() {
        Some(object) => object,
        None => return Ok(()),
    };
    let mut reclamation = object
        .get("worktree_reclamation")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if let Some(map) = reclamation.as_object_mut() {
        map.insert("outcome".into(), json!(outcome));
        match reason {
            Some(reason) => {
                map.insert("reason".into(), json!(reason));
            }
            None => {
                map.remove("reason");
            }
        }
    }
    object.insert("worktree_reclamation".into(), reclamation);
    updated.context = Some(context);
    state.store.upsert_task(&updated).await
}

struct Ownership {
    task_id: String,
    checkout: PathBuf,
    worktree: PathBuf,
    delivery: Option<(DeliveryKind, String)>,
}

impl Ownership {
    fn from_json(value: &Value) -> Option<Self> {
        let task_id = clean(value.get("task_id")?)?;
        let checkout = PathBuf::from(clean(value.get("checkout")?)?);
        let worktree = PathBuf::from(clean(value.get("worktree")?)?);
        let delivery = value.get("delivery").and_then(|entry| {
            Some((
                DeliveryKind::deserialize(entry.get("kind")?.as_str()?)?,
                clean(entry.get("proof")?)?,
            ))
        });
        Some(Self {
            task_id,
            checkout,
            worktree,
            delivery,
        })
    }
}

async fn evaluate(state: &AppState, ownership: &Ownership) -> ReclaimDecision {
    let task = match state.store.get_task(&ownership.task_id).await {
        Ok(Some(task)) => task,
        Ok(None) => return ReclaimDecision::Deferred("task record is missing".into()),
        Err(_) => return ReclaimDecision::Deferred("task state could not be read".into()),
    };
    if !matches!(task.status.as_str(), "completed" | "failed" | "cancelled") {
        return ReclaimDecision::Deferred(format!(
            "runtime has not stopped (status: {})",
            task.status
        ));
    }
    if task.status != "completed" {
        return ReclaimDecision::Deferred(format!(
            "task {} with pending changes is preserved",
            task.status
        ));
    }
    // A completed task is not proof of delivery on its own; the task's changes
    // must have a durable proof outside this checkout.
    if ownership.delivery.is_none() {
        return ReclaimDecision::Deferred("no verified delivery outside the checkout".into());
    }
    if let Some(reason) = verify_delivery(state, ownership) {
        return ReclaimDecision::Deferred(reason);
    }
    if !ownership.worktree.is_dir() {
        return ReclaimDecision::Deferred("owned worktree directory is missing".into());
    }
    if let Some(reason) = inspect_worktree(state, ownership) {
        return ReclaimDecision::Deferred(reason);
    }
    match remove_worktree(&ownership.checkout, &ownership.worktree) {
        Ok(()) => ReclaimDecision::Removed,
        Err(reason) => ReclaimDecision::Deferred(reason),
    }
}

fn verify_delivery(state: &AppState, ownership: &Ownership) -> Option<String> {
    let (kind, proof) = ownership.delivery.as_ref()?;
    match kind {
        DeliveryKind::Commit => {
            if !valid_hex(proof) {
                return Some("delivery commit hash is invalid".into());
            }
            if !git_ok(&ownership.checkout, &["cat-file", "-e", proof]) {
                return Some("delivery commit is not published outside the task checkout".into());
            }
            // A published branch, PR commit or patch must be reachable from a
            // ref in the original checkout, not only dangling in the worktree.
            if !git_ok(&ownership.checkout, &["branch", "--contains", proof])
                && !git_ok(&ownership.checkout, &["tag", "--contains", proof])
            {
                return Some(
                    "delivery commit is not referenced by a published branch or tag".into(),
                );
            }
        }
        DeliveryKind::Artifact => {
            if !valid_sha256(proof) {
                return Some("designated report hash is invalid".into());
            }
            let artifact = match state.artifact_store() {
                Ok(store) => store,
                Err(_) => return Some("durable artifact store is unavailable".into()),
            };
            if !verify_artifact_report(&artifact, proof, &ownership.task_id) {
                return Some("designated report is not verified in durable task storage".into());
            }
        }
    }
    None
}

/// Verify one content-addressed durable report whose SHA-256 matches the
/// designated report file and whose metadata links it to this task.
fn verify_artifact_report(store: &ArtifactStore, expected_sha256: &str, task_id: &str) -> bool {
    let bytes = match store.read_blob(expected_sha256) {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };
    let digest = hex::encode(Sha256::digest(&bytes));
    if digest != expected_sha256 {
        return false;
    }
    // Query the artifact database with the store's own connection flags first;
    // fall back to read-only if a Windows WAL handle is unavailable.
    let db_path = store.root().join("artifacts.sqlite3");
    for flags in [
        rusqlite::OpenFlags::default(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_URI
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ] {
        let Ok(conn) = rusqlite::Connection::open_with_flags(&db_path, flags) else {
            continue;
        };
        let _ = conn.busy_timeout(std::time::Duration::from_secs(5));
        let Ok(mut stmt) = conn.prepare(
            "SELECT a.job_id, a.title, a.description, v.files_json
             FROM artifact_versions v
             JOIN artifacts a ON a.id = v.id AND a.head_version = v.version
             WHERE a.deleted = 0 ORDER BY a.updated_at DESC",
        ) else {
            continue;
        };
        let Ok(rows) = stmt.query_map([], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
            ))
        }) else {
            continue;
        };
        for row in rows.flatten() {
            let files: std::collections::BTreeMap<
                String,
                crate::artifacts::types::StoredArtifactFile,
            > = serde_json::from_str(&row.3).unwrap_or_default();
            if !files.values().any(|file| file.sha256 == expected_sha256) {
                continue;
            }
            let belongs_to_task = row.0.as_deref() == Some(task_id)
                || row.1.contains(task_id)
                || row.2.as_deref().unwrap_or_default().contains(task_id);
            if belongs_to_task {
                return true;
            }
        }
    }
    false
}

/// Return a deferral reason when the worktree is not a clean linked worktree or
/// holds an ignored designated report whose only copy is inside the checkout.
fn inspect_worktree(state: &AppState, ownership: &Ownership) -> Option<String> {
    let checkout = &ownership.checkout;
    let worktree = &ownership.worktree;
    let git_dir = match git_output(checkout, &["rev-parse", "--git-common-dir"]) {
        Ok(output) => PathBuf::from(output.trim()),
        Err(_) => return Some("original checkout is not a Git repository".into()),
    };
    let git_dir = if git_dir.is_absolute() {
        git_dir
    } else {
        checkout.join(git_dir)
    };
    let admin = git_dir.join("worktrees");
    if !admin.is_dir() {
        return Some("checkout has no managed linked worktrees".into());
    }
    let name = worktree.file_name()?.to_string_lossy();
    let admin_entry = admin.join(name.as_ref());
    let gitdir_file = admin_entry.join("gitdir");
    let reported = fs::read_to_string(&gitdir_file).ok()?;
    let expected = worktree.join(".git");
    let reported_path = PathBuf::from(reported.trim());
    if reported_path != expected {
        return Some("worktree is not owned by this checkout".into());
    }
    let status = match git_output(
        worktree,
        &["status", "--porcelain=v1", "--untracked-files=all"],
    ) {
        Ok(status) => status,
        Err(_) => return Some("worktree Git status could not be read".into()),
    };
    // A designated report lives in the task-owned ignored path and may be the
    // only copy of a deliverable even though Git calls the worktree clean.
    let report = collect_report_files(&worktree.join(".cuemesh").join("task-reports"))
        .into_iter()
        .min();
    let mut meaningful = Vec::new();
    // `git status --porcelain=v1 --untracked-files=all` quotes paths with
    // spaces/non-ASCII; unquote a simple quoted path before prefix matching.
    let target = IGNORED_TARGET.trim_start_matches('/');
    for line in status.lines() {
        let raw_path = line.get(3..).unwrap_or_default().trim();
        let unquoted = raw_path.trim_matches('"').replace("\\/", "/");
        let path = unquoted.trim_start_matches('/');
        if path.is_empty() || path == target || path.starts_with(&format!("{target}/")) {
            continue;
        }
        meaningful.push(line);
    }
    if !meaningful.is_empty() {
        return Some("worktree has modified or untracked content".into());
    }
    if let Some(report) = report {
        let sha = match fs::read(&report) {
            Ok(bytes) => Sha256::digest(&bytes)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            Err(_) => return Some("designated report could not be read".into()),
        };
        let store = match state.artifact_store() {
            Ok(store) => store,
            Err(_) => return Some("durable artifact store is unavailable".into()),
        };
        if !verify_artifact_report(&store, &sha, &ownership.task_id) {
            return Some(format!(
                "designated report {} has not been verified in durable task storage",
                report.strip_prefix(worktree).unwrap_or(&report).display()
            ));
        }
    }
    // Regenerable ignored caches (target/, __pycache__, etc.) are not retained.
    None
}

fn collect_report_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(collect_report_files(&path));
        } else if path.is_file() {
            files.push(path);
        }
    }
    files
}

fn remove_worktree(checkout: &Path, worktree: &Path) -> Result<(), String> {
    let path = worktree.to_string_lossy();
    let output = Command::new("git")
        .current_dir(checkout)
        .args(["worktree", "remove", path.as_ref()])
        .output()
        .map_err(|err| format!("git worktree remove failed to start: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "git worktree remove refused: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn git_ok(dir: &Path, args: &[&str]) -> bool {
    Command::new("git")
        .current_dir(dir)
        .args(args)
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn git_output(dir: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .map_err(|err| err.to_string())?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_absolute_paths_and_hashes() {
        assert!(path_key(Path::new("relative/path")).is_none());
        assert!(path_key(Path::new("/a/../b")).is_none());
        #[cfg(windows)]
        assert!(path_key(Path::new("C:/a/b")).is_some());
        #[cfg(not(windows))]
        assert!(path_key(Path::new("/a/b")).is_some());
        assert!(valid_hex("0123456789abcdef"));
        assert!(!valid_hex("xyz"));
        assert!(valid_sha256(&"a".repeat(64)));
        assert!(!valid_sha256(&"a".repeat(63)));
    }

    #[test]
    fn ownership_round_trips_delivery() {
        let value = json!({
            "task_id": "run-1",
            "checkout": "/repo",
            "worktree": "/repo/.worktrees/run-1",
            "delivery": {"kind": "artifact", "proof": "b".repeat(64)}
        });
        let ownership = Ownership::from_json(&value).unwrap();
        assert_eq!(ownership.task_id, "run-1");
        assert_eq!(
            ownership.delivery,
            Some((DeliveryKind::Artifact, "b".repeat(64)))
        );
    }
}
