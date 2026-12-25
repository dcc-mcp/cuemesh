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
use cuemesh_persist::PersistError;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
#[cfg(windows)]
use std::os::windows::process::CommandExt;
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
    // Git's --porcelain paths use forward slashes even on Windows; normalize
    // separators so path comparisons match the OS path returned by Git.
    let flattened = normalized.to_string_lossy().replace('\\', "/");
    #[cfg(windows)]
    {
        Some(flattened.to_lowercase())
    }
    #[cfg(not(windows))]
    {
        Some(flattened)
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
    record_ownership_with_base(state, task_id, checkout, worktree, delivery, None).await
}

/// Record a task-owned worktree, its delivery proof, and optional pinned base
/// commit so artifact reclamation can re-verify `HEAD == base_commit`.
pub(crate) async fn record_ownership_with_base(
    state: &AppState,
    task_id: &str,
    checkout: &Path,
    worktree: &Path,
    delivery: Option<(DeliveryKind, &str)>,
    base_commit: Option<&str>,
) -> Result<(), ServerError> {
    if task_id.trim().is_empty() {
        return Err(ServerError::InvalidRequest("empty task id".into()));
    }
    let checkout_key = path_key(checkout)
        .ok_or_else(|| ServerError::InvalidRequest("checkout must be an absolute path".into()))?;
    let worktree_key = path_key(worktree)
        .ok_or_else(|| ServerError::InvalidRequest("worktree must be an absolute path".into()))?;
    // Ownership is verified against Git's own worktree list and admin metadata
    // before removal; task worktrees may live outside the checkout tree, but
    // the main checkout itself and its `.git` directory are never owned.
    if worktree_key == checkout_key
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
            let mut value = json!({"kind": kind.serialize(), "proof": proof});
            if let Some(base) = base_commit.map(str::trim).filter(|base| !base.is_empty()) {
                if !valid_hex(base) {
                    return Err(ServerError::InvalidRequest(
                        "base commit hash is invalid".into(),
                    ));
                }
                value["base_commit"] = json!(base);
            }
            value
        }
        None => Value::Null,
    };
    let entry = json!({
        "task_id": task_id,
        "checkout": checkout_key,
        "worktree": worktree.as_os_str().to_str().unwrap_or_default(),
        "delivery": delivery,
    });
    const MAX_ATTEMPTS: usize = 8;
    for attempt in 0..MAX_ATTEMPTS {
        let (revision, mut map) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
        let object = map.as_object_mut().ok_or_else(|| {
            ServerError::InvalidRequest("task worktree ownership registry is corrupted".into())
        })?;
        object.insert(worktree_key.clone(), entry.clone());
        match state
            .store
            .replace_settings(OWNERSHIP_SETTINGS_KEY, revision, map)
            .await
        {
            Ok(_) => return Ok(()),
            Err(cuemesh_persist::PersistError::StaleRevision) if attempt + 1 < MAX_ATTEMPTS => {
                continue;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(cuemesh_persist::PersistError::StaleRevision.into())
}

/// Return whether `task_id` currently owns a registered linked Git worktree.
/// Fails closed on read errors or corrupted registry data so callers never
/// migrate a task whose worktree ownership cannot be verified.
pub(super) async fn has_owned_worktree(
    state: &AppState,
    task_id: &str,
) -> Result<bool, ServerError> {
    let (_, ownership) = state.store.settings(OWNERSHIP_SETTINGS_KEY).await?;
    let entries = ownership.as_object().ok_or_else(|| {
        ServerError::InvalidRequest("task worktree ownership registry is corrupted".into())
    })?;
    for entry in entries.values() {
        let owner = entry
            .get("task_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                ServerError::InvalidRequest("task worktree ownership registry is corrupted".into())
            })?;
        if owner == task_id {
            return Ok(true);
        }
    }
    Ok(false)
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
    let initial_status_count = status_map.len();
    let mut status_dirty = false;

    let mut results = Vec::new();
    for (key, entry) in entries {
        let Some(ownership) = Ownership::from_json(entry) else {
            continue;
        };
        // Only a recorded removal is final. A previous deferral can clear on its
        // own (e.g. a running task completing or a report being published), so
        // re-evaluate deferred entries but skip work that was already removed.
        if status_map
            .get(&ownership.task_id)
            .and_then(|s| s.get("status"))
            .and_then(Value::as_str)
            == Some("removed")
        {
            continue;
        }
        let decision = evaluate(state, &ownership).await;
        let previous = status_map.get(&ownership.task_id).cloned();
        match &decision {
            ReclaimDecision::Removed => {
                status_map.insert(ownership.task_id.clone(), json!({"status": "removed"}));
                status_dirty = true;
            }
            ReclaimDecision::Deferred(reason) => {
                let updated = json!({"status": "deferred", "reason": reason, "path": key});
                // Avoid rewriting status on every tick when the same deferral persists.
                if previous.as_ref() != Some(&updated) {
                    status_map.insert(ownership.task_id.clone(), updated);
                    status_dirty = true;
                }
            }
        }
        results.push((ownership.task_id.clone(), decision));
    }
    // Persist any status transition, including a changed deferral reason.
    if status_dirty || status_map.len() != initial_status_count {
        state
            .store
            .replace_settings(STATUS_SETTINGS_KEY, status_revision, statuses)
            .await?;
    }
    let removed_keys: Vec<&String> = results
        .iter()
        .filter(|(_, d)| matches!(d, ReclaimDecision::Removed))
        .filter_map(|(task_id, _)| {
            entries
                .iter()
                .find(|(_, entry)| entry.get("task_id").and_then(Value::as_str) == Some(task_id))
                .map(|(key, _)| key)
        })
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

/// Persist a reclaim outcome on a task's context so CueMesh can show why
/// cleanup did not happen, without overwriting concurrently updated task fields.
pub(crate) async fn record_deferral(
    state: &AppState,
    task_id: &str,
    outcome: &str,
    reason: Option<&str>,
) -> Result<(), PersistError> {
    let mut reclamation = json!({});
    if let Some(map) = reclamation.as_object_mut() {
        map.insert("outcome".into(), json!(outcome));
        if let Some(reason) = reason {
            map.insert("reason".into(), json!(reason));
        }
    }
    state
        .store
        .patch_task_context(task_id, "worktree_reclamation", &reclamation)
        .await
}

struct Ownership {
    task_id: String,
    checkout: PathBuf,
    worktree: PathBuf,
    delivery: Option<(DeliveryKind, String)>,
    base_commit: Option<String>,
}

impl Ownership {
    fn from_json(value: &Value) -> Option<Self> {
        let task_id = clean(value.get("task_id")?)?;
        let checkout = PathBuf::from(clean(value.get("checkout")?)?);
        let worktree = PathBuf::from(clean(value.get("worktree")?)?);
        let delivery_entry = value.get("delivery");
        let delivery = delivery_entry.and_then(|entry| {
            Some((
                DeliveryKind::deserialize(entry.get("kind")?.as_str()?)?,
                clean(entry.get("proof")?)?,
            ))
        });
        let base_commit = delivery_entry
            .and_then(|entry| entry.get("base_commit"))
            .and_then(clean);
        Some(Self {
            task_id,
            checkout,
            worktree,
            delivery,
            base_commit,
        })
    }
}

/// Run blocking Git and SQLite inspection off the async scheduler/request path.
fn evaluate_blocking(state: &AppState, ownership: &Ownership) -> ReclaimDecision {
    let task = match state.store.get_task_blocking(&ownership.task_id) {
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

async fn evaluate(state: &AppState, ownership: &Ownership) -> ReclaimDecision {
    let state = state.clone();
    let task_id = ownership.task_id.clone();
    let checkout = ownership.checkout.clone();
    let worktree = ownership.worktree.clone();
    let delivery = ownership.delivery.clone();
    let base_commit = ownership.base_commit.clone();
    tokio::task::spawn_blocking(move || {
        evaluate_blocking(
            &state,
            &Ownership {
                task_id,
                checkout,
                worktree,
                delivery,
                base_commit,
            },
        )
    })
    .await
    .unwrap_or_else(|_| ReclaimDecision::Deferred("worktree inspection task failed".into()))
}

/// Verify that the delivery commit is reachable from a published ref in the
/// original checkout AND that the owned worktree's HEAD is contained in that
/// published ref (no unpushed local commits may be discarded).
fn verify_published_commit(checkout: &Path, worktree: &Path, proof: &str) -> Option<String> {
    if !git_ok(checkout, &["cat-file", "-e", proof]) {
        return Some("delivery commit is not published outside the task checkout".into());
    }
    let head = match git_output(worktree, &["rev-parse", "HEAD"]) {
        Ok(head) => head.trim().to_owned(),
        Err(_) => return Some("owned worktree HEAD could not be read".into()),
    };
    if !valid_hex(&head) {
        return Some("owned worktree HEAD is invalid".into());
    }
    let refs = match git_output(checkout, &["for-each-ref", "--format=%(refname)"]) {
        Ok(refs) => refs,
        Err(_) => return Some("published Git refs could not be read".into()),
    };
    let mut published = false;
    for reference in refs.lines().map(str::trim).filter(|r| !r.is_empty()) {
        if !(reference.starts_with("refs/heads/") || reference.starts_with("refs/tags/")) {
            continue;
        }
        // A task's own local branch is not proof of delivery; only refs published
        // outside the task branch namespace count (e.g. main, published/*, tags).
        if reference.starts_with("refs/heads/task/") || reference.starts_with("refs/heads/cuemesh/")
        {
            continue;
        }
        if git_ok(checkout, &["merge-base", "--is-ancestor", &head, reference])
            && git_ok(checkout, &["merge-base", "--is-ancestor", proof, reference])
        {
            published = true;
            break;
        }
    }
    if !published {
        return Some(
            "delivery commit and owned worktree HEAD are not referenced by a published branch or tag"
                .into(),
        );
    }
    None
}

fn verify_delivery(state: &AppState, ownership: &Ownership) -> Option<String> {
    let (kind, proof) = ownership.delivery.as_ref()?;
    match kind {
        DeliveryKind::Commit => {
            if !valid_hex(proof) {
                return Some("delivery commit hash is invalid".into());
            }
            return verify_published_commit(&ownership.checkout, &ownership.worktree, proof);
        }
        DeliveryKind::Artifact => {
            if !valid_sha256(proof) {
                return Some("designated report hash is invalid".into());
            }
            if let Some(expected_base) = ownership.base_commit.as_deref() {
                if !valid_hex(expected_base) {
                    return Some("pinned base commit hash is invalid".into());
                }
                let head = match git_output(&ownership.worktree, &["rev-parse", "HEAD"]) {
                    Ok(head) => head.trim().to_owned(),
                    Err(_) => return Some("owned worktree HEAD could not be read".into()),
                };
                if !valid_hex(&head) || head != expected_base {
                    return Some(
                        "owned worktree HEAD no longer matches the pinned base commit".into(),
                    );
                }
            }
            let artifact = match state.artifact_store() {
                Ok(store) if artifact_store_is_outside(state, &store, ownership) => store,
                _ => {
                    return Some(
                        "durable artifact store is unavailable or inside the worktree".into(),
                    );
                }
            };
            if !verify_artifact_report(&artifact, proof, &ownership.task_id) {
                return Some("designated report is not verified in durable task storage".into());
            }
        }
    }
    None
}

/// Verify one content-addressed durable report whose SHA-256 matches the
/// designated report file and whose artifact belongs to this exact task.
fn verify_artifact_report(store: &ArtifactStore, expected_sha256: &str, task_id: &str) -> bool {
    let bytes = match store.read_blob(expected_sha256) {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };
    let digest = hex::encode(Sha256::digest(&bytes));
    if digest != expected_sha256 {
        return false;
    }
    store
        .job_owns_blob(task_id, expected_sha256)
        .unwrap_or(false)
}

/// Git worktree list --porcelain entry for one worktree.
struct WorktreeEntry {
    path: PathBuf,
    head: String,
}

fn parse_worktree_list(output: &str) -> Vec<WorktreeEntry> {
    let mut entries = Vec::new();
    let mut current: Option<WorktreeEntry> = None;
    for line in output.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(entry) = current.take() {
                entries.push(entry);
            }
            current = Some(WorktreeEntry {
                path: PathBuf::from(path.trim()),
                head: String::new(),
            });
        } else if let Some(entry) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                entry.head = head.trim().to_owned();
            }
        }
    }
    if let Some(entry) = current {
        entries.push(entry);
    }
    entries
}

pub(super) fn same_path(a: &Path, b: &Path) -> bool {
    path_key(a).is_some() && path_key(a) == path_key(b)
}

/// Case- and separator-insensitive prefix check on normalized filesystem paths.
pub(super) fn path_starts_with(path: &Path, prefix: &Path) -> bool {
    let (Some(path), Some(prefix)) = (path_key(path), path_key(prefix)) else {
        return false;
    };
    path == prefix
        || path
            .strip_prefix(&prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Check the exact linked worktree identity against `git worktree list --porcelain`
/// and the admin metadata referenced by the worktree's own `.git` file.
/// Fail closed: any missing, unreadable or mismatched metadata defers cleanup.
fn confirm_worktree_ownership(checkout: &Path, worktree: &Path, admin: &Path) -> Option<String> {
    let list = match git_output(checkout, &["worktree", "list", "--porcelain"]) {
        Ok(list) => list,
        Err(_) => return Some("managed Git worktrees could not be listed".into()),
    };
    let entries = parse_worktree_list(&list);
    if !entries.iter().any(|entry| same_path(&entry.path, worktree)) {
        return Some("worktree is not owned by this checkout".into());
    }
    // A linked worktree's `.git` file contains "gitdir: <path into admin>/<name>".
    // Resolve from the worktree itself so `git worktree move` and basename
    // collisions (where Git adds a numeric suffix) cannot misidentify the entry.
    let dot_git = match fs::read_to_string(worktree.join(".git")) {
        Ok(content) => content.trim().to_owned(),
        Err(_) => return Some("worktree .git pointer could not be read".into()),
    };
    let gitdir = match dot_git.strip_prefix("gitdir:") {
        Some(path) => PathBuf::from(path.trim()),
        None => return Some("worktree .git pointer is invalid".into()),
    };
    let gitdir = if gitdir.is_absolute() {
        gitdir
    } else {
        worktree.join(gitdir)
    };
    // Git's `.git` pointer and `gitdir` file use paths relative to the worktree
    // (e.g. "../.git/worktrees/run-1"), so resolve them before normalization.
    let gitdir = match fs::canonicalize(&gitdir) {
        Ok(resolved) => resolved,
        Err(_) => return Some("worktree .git pointer could not be resolved".into()),
    };
    let Ok(admin) = fs::canonicalize(admin) else {
        return Some("worktree admin directory could not be resolved".into());
    };
    // Compare canonical paths case-insensitively on Windows; strip_prefix on
    // path_key would lowercase the remaining admin entry name.
    let Ok(rel) = gitdir.strip_prefix(&admin) else {
        return Some("worktree is not owned by this checkout".into());
    };
    let Some(admin_entry) = rel.components().next() else {
        return Some("worktree is not owned by this checkout".into());
    };
    let gitdir_file = admin.join(admin_entry.as_os_str()).join("gitdir");
    let reported = match fs::read_to_string(&gitdir_file) {
        Ok(reported) => reported.trim().to_owned(),
        Err(_) => return Some("worktree ownership metadata could not be read".into()),
    };
    // Git writes the absolute path to the worktree's .git file into
    // <admin>/<entry>/gitdir; check that the entry belongs to this worktree.
    if !same_path(&PathBuf::from(&reported), &worktree.join(".git")) {
        return Some("worktree is not owned by this checkout".into());
    }
    None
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
    let admin = if git_dir.is_absolute() {
        git_dir.join("worktrees")
    } else {
        checkout.join(&git_dir).join("worktrees")
    };
    if !admin.is_dir() {
        return Some("checkout has no managed linked worktrees".into());
    }
    if let Some(reason) = confirm_worktree_ownership(checkout, worktree, &admin) {
        return Some(reason);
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
    let reports = match collect_report_files(&worktree.join(".cuemesh").join("task-reports")) {
        Ok(reports) => reports,
        Err(reason) => return Some(reason),
    };
    let mut meaningful = Vec::new();
    let target = IGNORED_TARGET.trim_start_matches('/');
    for line in status.lines() {
        // Porcelain v1: XY PATH, or XY ORIG_PATH -> PATH for copies/renames.
        // Quote-wrapped paths use C-style escapes; decode the basic ones Git emits.
        let raw_path = line.get(3..).unwrap_or_default();
        let (original, path) = match raw_path.split_once(" -> ") {
            Some((orig, moved)) => (Some(unquote_git_path(orig)), unquote_git_path(moved)),
            None => (None, unquote_git_path(raw_path)),
        };
        let path = path.trim_start_matches('/');
        let original = original.map(|p| p.trim_start_matches('/').to_owned());
        if path.is_empty() || is_ignored_target(path, target) {
            continue;
        }
        // A rename/copy out of the designated report directory (or into it)
        // changes tracked content outside the ignored path and must defer.
        if original
            .as_deref()
            .is_some_and(|orig| is_ignored_target(orig, target))
        {
            return Some("worktree has modified or untracked content".into());
        }
        meaningful.push(line);
    }
    if !meaningful.is_empty() {
        return Some("worktree has modified or untracked content".into());
    }
    if !verify_designated_reports(state, ownership, &reports) {
        let names = reports
            .iter()
            .filter_map(|report| report.strip_prefix(worktree).ok())
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        return Some(format!(
            "designated report {names} has not been verified in durable task storage"
        ));
    }
    // Regenerable ignored caches (target/, __pycache__, etc.) are not retained.
    None
}

fn unquote_git_path(raw: &str) -> String {
    let trimmed = raw.trim();
    let Some(quoted) = trimmed
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix("\\/\"").or_else(|| s.strip_suffix('"')))
    else {
        return trimmed.to_owned();
    };
    let mut out = Vec::with_capacity(quoted.len());
    let mut chars = quoted.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        match chars.next() {
            Some('n') => out.push(b'\n'),
            Some('r') => out.push(b'\r'),
            Some('t') => out.push(b'\t'),
            Some('"') => out.push(b'"'),
            Some('\\') => out.push(b'\\'),
            Some('/') => out.push(b'/'),
            // Git quotes non-ASCII bytes as \ooo octal escapes.
            Some(d @ '0'..='7') => {
                let mut byte = (d as u8 - b'0') as u32;
                for _ in 0..2 {
                    match chars.peek() {
                        Some(o @ '0'..='7') => {
                            byte = byte * 8 + (*o as u8 - b'0') as u32;
                            chars.next();
                        }
                        _ => break,
                    }
                }
                out.push(byte as u8);
            }
            Some(other) => {
                let mut buf = [0u8; 4];
                out.push(b'\\');
                out.extend_from_slice(other.encode_utf8(&mut buf).as_bytes());
            }
            None => out.push(b'\\'),
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| quoted.replace("\\/", "/"))
}

fn is_ignored_target(path: &str, target: &str) -> bool {
    path == target || path.starts_with(&format!("{target}/"))
}

/// Durable storage must live outside the worktree being reclaimed, otherwise
/// `git worktree remove` would delete the very proof it depends on. Resolve
/// symlinks and `..` from both the configured root and the opened store before
/// containment comparison; fail closed on any error.
fn artifact_store_is_outside(
    state: &AppState,
    store: &ArtifactStore,
    ownership: &Ownership,
) -> bool {
    let Ok(worktree_root) = fs::canonicalize(&ownership.worktree) else {
        return false;
    };
    let roots = [
        Some(store.root().to_path_buf()),
        state.configured_artifact_root(),
    ]
    .into_iter()
    .flatten();
    for root in roots {
        let Ok(canonical) = fs::canonicalize(&root) else {
            return false;
        };
        if path_starts_with(&canonical, &worktree_root) {
            return false;
        }
    }
    true
}

fn verify_designated_reports(state: &AppState, ownership: &Ownership, reports: &[PathBuf]) -> bool {
    if reports.is_empty() {
        return true;
    }
    let store = match state.artifact_store() {
        Ok(store) if artifact_store_is_outside(state, &store, ownership) => store,
        _ => return false,
    };
    for report in reports {
        let bytes = match fs::read(report) {
            Ok(bytes) => bytes,
            Err(_) => return false,
        };
        let sha = hex::encode(Sha256::digest(&bytes));
        if !verify_artifact_report(&store, &sha, &ownership.task_id) {
            return false;
        }
    }
    true
}

/// Collect report files without following symlinks/junctions, which could
/// otherwise loop through ancestors and hang the blocking inspection worker.
fn collect_report_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(format!(
                "designated report directory could not be read: {err}"
            ));
        }
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|err| format!("designated report entry could not be read: {err}"))?;
        let file_type = entry
            .file_type()
            .map_err(|err| format!("designated report entry type could not be read: {err}"))?;
        let path = entry.path();
        if file_type.is_symlink() {
            return Err("designated report path contains a symbolic link".into());
        }
        if file_type.is_dir() {
            files.extend(collect_report_files(&path)?);
        } else if file_type.is_file() {
            files.push(path);
        }
    }
    Ok(files)
}

fn git_command(dir: &Path, args: &[&str]) -> Command {
    let mut command = Command::new("git");
    command.current_dir(dir).args(args);
    #[cfg(windows)]
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    #[cfg(windows)]
    command.creation_flags(CREATE_NO_WINDOW);
    command
}

fn remove_worktree(checkout: &Path, worktree: &Path) -> Result<(), String> {
    let path = worktree.to_string_lossy();
    let output = git_command(checkout, &["worktree", "remove", path.as_ref()])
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
    git_command(dir, args)
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn git_output(dir: &Path, args: &[&str]) -> Result<String, String> {
    let output = git_command(dir, args)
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

    #[test]
    fn parses_worktree_porcelain_entries() {
        let output = "worktree /repo\nHEAD abc123\nbranch refs/heads/main\n\nworktree /repo/.worktrees/run-1\nHEAD def456\nbranch refs/heads/task/run-1\n";
        let entries = parse_worktree_list(output);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].head, "abc123");
        assert_eq!(entries[1].head, "def456");
    }

    #[test]
    fn unquotes_git_paths() {
        assert_eq!(unquote_git_path("a/b.txt"), "a/b.txt");
        assert_eq!(
            unquote_git_path("\".cuemesh/task-reports/a.html\""),
            ".cuemesh/task-reports/a.html"
        );
        assert_eq!(
            unquote_git_path("\"\\346\\224\\266\\344\\273\\266.txt\""),
            "收件.txt"
        );
    }

    #[test]
    fn ignores_only_the_designated_report_target() {
        let target = IGNORED_TARGET.trim_start_matches('/');
        assert!(is_ignored_target(target, target));
        assert!(is_ignored_target(&format!("{target}/sub/a.html"), target));
        assert!(!is_ignored_target(
            ".cuemesh/task-reports-other/a.html",
            target
        ));
        assert!(!is_ignored_target("src/a.html", target));
    }

    #[test]
    fn verify_published_commit_rejects_task_and_cuemesh_local_branches() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        fs::create_dir_all(&repo).unwrap();
        let run_git = |cwd: &Path, args: &[&str]| {
            let output = git_command(cwd, args).output().unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        };
        run_git(&repo, &["init", "-q", "-b", "main"]);
        run_git(&repo, &["config", "user.email", "fixture@example.invalid"]);
        run_git(&repo, &["config", "user.name", "Fixture"]);
        fs::write(repo.join("README.md"), "initial\n").unwrap();
        run_git(&repo, &["add", "."]);
        run_git(&repo, &["commit", "-q", "-m", "initial"]);

        for prefix in ["cuemesh", "task"] {
            let branch = format!("{prefix}/run-unpushed");
            let worktree = dir.path().join(format!("wt-{prefix}"));
            let worktree_str = worktree.to_string_lossy().into_owned();
            run_git(&repo, &["worktree", "add", "-b", &branch, &worktree_str]);
            fs::write(worktree.join(format!("{prefix}.txt")), "local\n").unwrap();
            run_git(&worktree, &["add", "."]);
            run_git(&worktree, &["commit", "-q", "-m", "local commit"]);
            let head = run_git(&worktree, &["rev-parse", "HEAD"]);
            let reason = verify_published_commit(&repo, &worktree, &head);
            assert!(
                reason.is_some(),
                "local branch {branch} must not count as published"
            );
        }
    }
}
