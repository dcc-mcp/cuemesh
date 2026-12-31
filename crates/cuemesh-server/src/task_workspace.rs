//! Task-scoped Git worktree preparation for local ACP repository runs.
//!
//! CueMesh owns the scheduling decision and task status; the executing runtime
//! owns the checkout itself. Worktrees are pinned to the base commit captured
//! when a task first prepares its workspace, so retries reuse the same directory
//! and parallel tasks against one repository never share a checkout.

#[cfg(test)]
mod tests;

use crate::accounts;
use crate::artifacts::store::ArtifactStore;
use crate::artifacts::types::{ArtifactFileInput, PublishArtifactRequest};
use crate::{now, AppState, MessageRecord, ServerError, TaskRecord};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
#[cfg(windows)]
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(super) const MODE_WORKTREE: &str = "worktree";
pub(super) const MODE_FALLBACK: &str = "fallback";
pub(super) const MODE_BLOCKED: &str = "blocked";
pub(super) const MODE_DEFAULT: &str = "default";

const CONTEXT_KEY: &str = "workspace_mode";
const TASK_CONTEXT_KEY: &str = "workspace";
const SETTINGS_PREFIX: &str = "task_workspace:";
const PROJECT_ROOT_REQUIRED: &str =
    "selected project must still be the registered Git repository root";

/// A repository task must be written in an isolated worktree whenever the
/// runtime provides one. Plain UI/DCC tasks have no repository target and
/// keep their existing routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskClass {
    RepositoryRead,
    RepositoryWrite,
    Other,
}

/// Return the explicit task class, or `None` when unspecified.
///
/// Unspecified tasks default to `repository_write` when a Git checkout is
/// configured so repository runs never silently write to the user's active
/// checkout, and to `other` when no Git checkout is configured. Non-repository
/// UI and DCC tasks always keep their existing routing.
fn explicit_task_class(task: &TaskRecord) -> Option<TaskClass> {
    let context = task.context.as_ref();
    let marker = context
        .and_then(|ctx| ctx.get("task_class"))
        .and_then(|value| value.as_str())
        .unwrap_or("");
    match marker {
        "repository_read" => Some(TaskClass::RepositoryRead),
        "repository_write" => Some(TaskClass::RepositoryWrite),
        "other" => Some(TaskClass::Other),
        "" => match context
            .and_then(|ctx| ctx.get("kind"))
            .and_then(|value| value.as_str())
        {
            Some("dcc" | "ui" | "voice") => Some(TaskClass::Other),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn requires_write(task: &TaskRecord) -> bool {
    task.source == cuemesh_persist::coding_thread::SOURCE
        || explicit_task_class(task) == Some(TaskClass::RepositoryWrite)
}

impl TaskClass {
    fn label(self) -> &'static str {
        match self {
            TaskClass::RepositoryRead => "repository_read",
            TaskClass::RepositoryWrite => "repository_write",
            TaskClass::Other => "other",
        }
    }
}

fn setting_key(task_id: &str) -> String {
    format!("{SETTINGS_PREFIX}{task_id}")
}

fn git(command: &mut Command) -> std::io::Result<String> {
    let output = command.output()?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    } else {
        Err(std::io::Error::other(
            String::from_utf8_lossy(&output.stderr).trim(),
        ))
    }
}

fn git_in(dir: &Path, args: &[&str]) -> std::io::Result<String> {
    let mut command = Command::new("git");
    #[cfg(windows)]
    command.args(["-c", "core.longpaths=true"]);
    command.current_dir(dir);
    command.args(args);
    #[cfg(windows)]
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    #[cfg(windows)]
    command.creation_flags(CREATE_NO_WINDOW);
    git(&mut command)
}

pub(super) fn has_git_metadata(state: &AppState, path: &Path) -> Result<bool, ServerError> {
    if let Some(home) = state.runtime_home()? {
        return home.git_checkout(path);
    }
    for ancestor in path.ancestors() {
        match ancestor.join(".git").symlink_metadata() {
            Ok(_) => return Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                return Err(ServerError::AccessDenied(
                    "Cannot verify project Git metadata".into(),
                ))
            }
        }
    }
    Ok(false)
}

fn is_git_repo(dir: &Path) -> bool {
    dir.is_dir()
        && git_in(dir, &["rev-parse", "--is-inside-work-tree"]).is_ok_and(|value| value == "true")
}

fn is_checkout_root(dir: &Path) -> bool {
    git_in(dir, &["rev-parse", "--show-toplevel"])
        .is_ok_and(|root| crate::worktree_reclaim::same_path(dir, Path::new(&root)))
}

fn is_git_worktree(checkout: &Path, worktree: &Path) -> bool {
    git_in(checkout, &["worktree", "list", "--porcelain"]).is_ok_and(|list| {
        list.lines().any(|line| {
            line.strip_prefix("worktree ").is_some_and(|path| {
                crate::worktree_reclaim::same_path(Path::new(path.trim()), worktree)
            })
        })
    })
}

fn sanitize(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let out = out.trim_matches('_');
    if out.is_empty() { "task" } else { out }.to_owned()
}

pub(super) fn worktree_root(state: &AppState) -> PathBuf {
    if let Some(isolation) = &state.isolation {
        return isolation.worktree_root(&state.scope.account_id);
    }
    // Isolated accounts own their personal directory, while default-scope
    // fixtures can pin a dedicated root without sharing it across accounts.
    let root = state.scope.personal_dir_override.as_ref().map(|dir| {
        if state.scope.account_id == accounts::DEFAULT_ACCOUNT_ID {
            dir.join("task-worktrees")
        } else {
            dir.parent().unwrap_or(dir).join("task-worktrees")
        }
    });
    root.or_else(|| {
        std::env::var_os("CUEMESH_TASK_WORKTREES_DIR")
            .map(PathBuf::from)
            .filter(|path| !path.as_os_str().is_empty())
    })
    .unwrap_or_else(|| std::env::temp_dir().join("cuemesh-task-worktrees"))
    .join(sanitize(&state.scope.account_id))
}

pub(super) fn worktree_path(state: &AppState, task: &TaskRecord, checkout: &Path) -> PathBuf {
    // Git for Windows also bounds the administrative GIT_DIR used to
    // initialize linked worktrees. Keep the entire unique run ID while
    // omitting duplicate labels under an already node-specific root.
    #[cfg(windows)]
    if task.kind == crate::execution_nodes::TASK_KIND {
        return worktree_root(state).join(sanitize(&task.id));
    }
    let slug = format!(
        "{}-{}-{}",
        sanitize(&task.agent_id),
        sanitize(&checkout.file_name().unwrap_or_default().to_string_lossy()),
        sanitize(&task.id)
    );
    worktree_root(state).join(slug)
}

/// A local ACP runtime with a configured command can prepare an isolated
/// worktree after local discovery settles. Explicit coding runs also check
/// native adapters that consume the claimed task's execution directory.
async fn runtime_capable(state: &AppState, entrypoint: &cuemesh_manifest::Entrypoint) -> bool {
    let _ = crate::local_runtime_discovery(state, false).await;
    crate::session_runtime::managed_stdio(entrypoint)
}

pub(super) async fn load_record(state: &AppState, task: &TaskRecord) -> Option<Map<String, Value>> {
    let (_, stored) = state.store.settings(&setting_key(&task.id)).await.ok()?;
    Some(stored.get(CONTEXT_KEY)?.as_object()?.clone())
}

/// Native adapters may fall back to their own default cwd. Once an isolated
/// directory has been prepared neither that fallback nor a resume is safe.
pub(super) async fn verify_native_workspace(
    store: &dyn cuemesh_persist::Store,
    task: &TaskRecord,
    cwd: Option<&str>,
    resuming: bool,
) -> Result<bool, ServerError> {
    let required = requires_write(task) || crate::deployment::writable_project_checkout(task)?;
    if !required
        && (!matches!(task.source.as_str(), "live" | "web") || task.execution_dir.is_none())
    {
        return Ok(false);
    }
    let (_, stored) = store.settings(&setting_key(&task.id)).await?;
    let record = &stored[CONTEXT_KEY];
    if !required && record["mode"] != MODE_WORKTREE {
        return Ok(false);
    }
    let verified = cwd.map(Path::new).is_some_and(|dir| {
        let matches = |raw: &str| crate::worktree_reclaim::same_path(dir, Path::new(raw));
        dir.is_dir()
            && record["cwd"].as_str().is_some_and(matches)
            && task.execution_dir.as_deref().is_some_and(matches)
            && dir
                .canonicalize()
                .is_ok_and(|real| crate::worktree_reclaim::same_path(dir, &real))
    });
    if resuming || record["run_id"] != task.id || record["mode"] != MODE_WORKTREE || !verified {
        return Err(ServerError::Conflict(
            "Isolated worktree or thread binding changed before dispatch".into(),
        ));
    }
    Ok(true)
}

/// CueMesh-resolved working directory for a claimed task, if one was prepared.
pub(super) async fn load_cwd(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<String>, ServerError> {
    let (revision, stored) = state.store.settings(&setting_key(&task.id)).await?;
    let record = &stored[CONTEXT_KEY];
    let invalid = || ServerError::Conflict("Missing or invalid task workspace binding".into());
    let required = requires_write(task) || crate::deployment::writable_project_checkout(task)?;
    if revision == 0 && !required {
        return Ok(None);
    }
    if record["run_id"] != task.id {
        return Err(invalid());
    }
    match record["mode"].as_str() {
        Some(MODE_WORKTREE) => {
            let dir = record["cwd"].as_str().ok_or_else(invalid)?;
            let path = Path::new(dir);
            let checkout = Path::new(record["checkout"].as_str().ok_or_else(invalid)?);
            if !path.is_dir()
                || record["path"] != dir
                || !crate::worktree_reclaim::same_path(path, &worktree_path(state, task, checkout))
                || !path
                    .canonicalize()
                    .is_ok_and(|real| crate::worktree_reclaim::same_path(path, &real))
            {
                return Err(invalid());
            }
            Ok(Some(dir.to_owned()))
        }
        Some(MODE_FALLBACK | MODE_DEFAULT) if !required => Ok(None),
        _ => Err(invalid()),
    }
}

async fn save_record(
    state: &AppState,
    task: &TaskRecord,
    data: &Map<String, Value>,
) -> Result<(), crate::PersistError> {
    let (revision, _) = state.store.settings(&setting_key(&task.id)).await?;
    state
        .store
        .replace_settings(
            &setting_key(&task.id),
            revision,
            json!({ CONTEXT_KEY: data }),
        )
        .await?;
    Ok(())
}

async fn record_mode(
    state: &AppState,
    task: &TaskRecord,
    mode: &str,
    reason: Option<&str>,
    mut details: Map<String, Value>,
) -> Result<(), crate::PersistError> {
    details.insert("mode".into(), json!(mode));
    details.insert("run_id".into(), json!(task.id));
    details.insert("recorded_at".into(), json!(now()));
    if mode == MODE_WORKTREE {
        if let Some(path) = details.get("path").and_then(Value::as_str) {
            details.insert("cwd".into(), json!(path));
        }
    }
    if let Some(reason) = reason {
        details.insert("fallback_reason".into(), json!(reason));
    }
    if let Err(error) = save_record(state, task, &details).await {
        if mode == MODE_WORKTREE {
            return Err(error);
        }
        eprintln!("CueMesh could not persist task workspace mode: {error}");
    }
    let context = json!({
        "mode": mode,
        "class": details.get("class").cloned().unwrap_or(Value::Null),
        "cwd": details.get("cwd").cloned().unwrap_or(Value::Null),
        "fallback_reason": details.get("fallback_reason").cloned().unwrap_or(Value::Null),
    });
    if let Err(error) = state
        .store
        .patch_task_context(&task.id, TASK_CONTEXT_KEY, &context)
        .await
    {
        eprintln!("CueMesh could not persist task workspace context: {error}");
    }
    if let Some(session) = task.session_id.as_deref() {
        let ev = crate::event(session, "task.workspace.resolved", Value::Object(details));
        let _ = state.store.append_event(&ev).await;
    }
    Ok(())
}

/// Publish a short delivery receipt naming the task worktree as durable task
/// storage, so a clean worktree is reclaimed only after its result is readable
/// outside the checkout.
fn publish_delivery_receipt(
    state: &AppState,
    task: &TaskRecord,
    cwd: &Path,
    base_commit: Option<&str>,
    output: Option<&MessageRecord>,
) -> Option<String> {
    let store = match state.artifact_store() {
        Ok(store) => store,
        Err(_) => return None,
    };
    if !artifact_store_outside(state, &store, cwd) {
        return None;
    }
    let mut body = format!(
        "Task {} delivered from worktree {}\n",
        task.id,
        cwd.to_string_lossy()
    );
    if let Some(base) = base_commit {
        body.push_str(&format!("Base commit: {base}\n"));
    }
    if let Some(message) = output {
        if !message.content.is_empty() {
            body.push('\n');
            body.push_str(&message.content);
            if !body.ends_with('\n') {
                body.push('\n');
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    files.insert(
        "index.html".to_owned(),
        Some(ArtifactFileInput::Text { text: body.clone() }),
    );
    let sha = hex::encode(Sha256::digest(body.as_bytes()));
    store
        .publish(
            PublishArtifactRequest {
                id: Some(format!("worktree_receipt_{}", task.id)),
                title: Some(format!("Worktree delivery {}", task.id)),
                job_id: Some(task.id.clone()),
                files,
                ..Default::default()
            },
            "",
        )
        .ok()?;
    Some(sha)
}

fn artifact_store_outside(state: &AppState, store: &ArtifactStore, worktree: &Path) -> bool {
    let Ok(worktree_root) = std::fs::canonicalize(worktree) else {
        return false;
    };
    let Ok(store_root) = std::fs::canonicalize(store.root()) else {
        return false;
    };
    if crate::worktree_reclaim::path_starts_with(&store_root, &worktree_root) {
        return false;
    }
    if let Some(configured) = state.configured_artifact_root() {
        if let Ok(canonical) = std::fs::canonicalize(&configured) {
            if crate::worktree_reclaim::path_starts_with(&canonical, &worktree_root) {
                return false;
            }
        } else if crate::worktree_reclaim::path_starts_with(&configured, &worktree_root) {
            return false;
        }
    }
    true
}

/// Resolve the effective workspace for a claimed task.
///
/// Returns `Some(path)` when the runtime may start; `None` when a read-only
/// or non-repository task may use the configured default directory. A write
/// task returns an error instead of ever writing to the active checkout.
pub(super) async fn prepare(
    state: &AppState,
    task: &TaskRecord,
    entrypoint: &cuemesh_manifest::Entrypoint,
) -> Result<Option<PathBuf>, ServerError> {
    let coding = task.source == cuemesh_persist::coding_thread::SOURCE;
    let explicit = if coding {
        Some(TaskClass::RepositoryWrite)
    } else {
        explicit_task_class(task)
    };
    // Explicitly selected projects remain authoritative even when the entrypoint
    // points at a different, perfectly usable checkout. A nested directory or a
    // failed Git probe must not promote a write to a surrounding repository.
    let entry_cwd = crate::entrypoint_cwd(entrypoint);
    let home = state.runtime_home()?;
    let selected = task.execution_dir.as_deref();
    let candidate = match selected {
        Some(raw) => Some(Path::new(raw)),
        None if coding || home.is_some() => {
            return Err(ServerError::InvalidRequest(
                "Missing bound execution directory".into(),
            ))
        }
        None => entry_cwd.as_deref().map(Path::new),
    };
    let project = crate::deployment::verify_project(state, task)?;
    if explicit == Some(TaskClass::Other) && !project {
        let mut details = Map::new();
        details.insert("class".into(), json!(TaskClass::Other.label()));
        let _ = record_mode(state, task, MODE_DEFAULT, None, details).await;
        return Ok(None);
    }
    let mut checkout = None;
    if let Some(path) = candidate {
        let git_marker = has_git_metadata(state, path)?;
        if path.is_dir() && (home.is_none() || git_marker) && is_git_repo(path) {
            if !is_checkout_root(path)
                || (coding && !crate::automation_mcp::coding_thread::matches_project(task, path))
            {
                return handle_unavailable(
                    state,
                    task,
                    TaskClass::RepositoryWrite,
                    PROJECT_ROOT_REQUIRED,
                    None,
                    Map::new(),
                )
                .await;
            }
            checkout = Some(path);
        } else if git_marker || (!path.is_dir() && selected.is_some()) {
            return handle_unavailable(
                state,
                task,
                TaskClass::RepositoryWrite,
                if coding {
                    PROJECT_ROOT_REQUIRED
                } else {
                    "bound project or Git metadata is unavailable"
                },
                None,
                Map::new(),
            )
            .await;
        }
    }
    let Some(checkout) = checkout else {
        let Some(class) = explicit.filter(|class| *class != TaskClass::Other) else {
            let mut details = Map::new();
            details.insert("class".into(), json!(TaskClass::Other.label()));
            let _ = record_mode(state, task, MODE_DEFAULT, None, details).await;
            return Ok(None);
        };
        let mut details = Map::new();
        details.insert("class".into(), json!(class.label()));
        return handle_unavailable(
            state,
            task,
            class,
            if coding {
                PROJECT_ROOT_REQUIRED
            } else {
                "no configured Git checkout"
            },
            None,
            details,
        )
        .await;
    };
    // A caller-controlled class cannot opt a selected Git project out of
    // isolation. Enforced read-only turns are handled before workspace setup.
    let class = if project {
        TaskClass::RepositoryWrite
    } else {
        explicit.unwrap_or(TaskClass::RepositoryWrite)
    };
    let mut details = Map::new();
    details.insert("class".into(), json!(class.label()));
    details.insert("checkout".into(), json!(checkout.to_string_lossy()));
    let registered_origin = !coding
        && crate::automation_mcp::coding_thread::supports_origin(state, task, entrypoint, checkout)
            .await;
    let supported = if coding {
        crate::coding_run::supports_worktree(entrypoint)
    } else if registered_origin {
        is_checkout_root(checkout)
    } else {
        runtime_capable(state, entrypoint).await
    };
    if !supported {
        return handle_unavailable(
            state,
            task,
            class,
            if registered_origin {
                PROJECT_ROOT_REQUIRED
            } else {
                "runtime does not support isolated worktrees"
            },
            None,
            details,
        )
        .await;
    }
    // Discovery and project verification can wait. Recheck strict grants
    // before Git creates any branch or checkout.
    if state.deployment.is_some() {
        let directory = crate::custom_agents::for_agent(state, &task.agent_id).await?;
        let agent = directory.agent(&task.agent_id)?;
        if let Some(id) = task.session_id.as_deref() {
            crate::runtime_policy::ensure_session_not_revoked(
                state.store.as_ref(),
                id,
                &state.account_id,
            )
            .await?;
        }
        if !state.accounts.owns_scope(&state.scope).await
            || state.store.taken_over(&task.id).await?
        {
            return Err(ServerError::Forbidden);
        }
        state.require_runtime(agent, crate::Operation::Change)?;
        crate::deployment::verify_project(state, task)?;
        if let Some(home) = &home {
            if !home.git_checkout(checkout)? {
                return Err(ServerError::Forbidden);
            }
        }
    }
    prepare_worktree(state, task, checkout, class, details).await
}

/// The node worker owns its process cwd directly, without an ACP entrypoint.
/// Keep checkout ownership, base pinning and the no-fallback write contract
/// identical to a repository task launched by the scheduler.
pub(super) async fn prepare_node(
    state: &AppState,
    task: &TaskRecord,
    checkout: &Path,
) -> Result<PathBuf, ServerError> {
    if let Some(home) = state.runtime_home()? {
        if !home.git_checkout(checkout)? {
            return Err(ServerError::AccessDenied(
                "Node repository is outside the account Git workspace".into(),
            ));
        }
    }
    // Git searches parent directories. A missing repository at the bound
    // path must not create a worktree from an unrelated enclosing checkout.
    let exact = git_in(checkout, &["rev-parse", "--show-toplevel"])
        .is_ok_and(|root| crate::worktree_reclaim::same_path(Path::new(&root), checkout));
    if !exact {
        return Err(ServerError::Unavailable(
            "execution node requires an exact repository root".into(),
        ));
    }
    let class = TaskClass::RepositoryWrite;
    let mut details = Map::new();
    details.insert("class".into(), json!(class.label()));
    details.insert("checkout".into(), json!(checkout));
    prepare_worktree(state, task, checkout, class, details)
        .await?
        .ok_or_else(|| ServerError::Unavailable("node requires a Git worktree".into()))
}

async fn prepare_worktree(
    state: &AppState,
    task: &TaskRecord,
    checkout: &Path,
    class: TaskClass,
    mut details: Map<String, Value>,
) -> Result<Option<PathBuf>, ServerError> {
    let target = worktree_path(state, task, checkout);
    if let Some(home) = state.runtime_home()? {
        home.prepare_worktree(&target)?;
    }
    let Some(base) = base_commit(checkout) else {
        return handle_unavailable(
            state,
            task,
            class,
            "repository has no base commit for a worktree",
            None,
            details,
        )
        .await;
    };
    let record = load_record(state, task).await;
    let expected = record
        .as_ref()
        .and_then(|data| data.get("base_commit"))
        .and_then(|value| value.as_str());
    let expected_path = record
        .as_ref()
        .and_then(|data| data.get("path"))
        .and_then(|value| value.as_str());
    let target_str = target.to_string_lossy();
    // A retry reuses this task's existing worktree and pinned base once the
    // checkout advances; the base commit stays in the worktree's own history.
    let effective_base = expected
        .filter(|_| target.is_dir() && expected_path == Some(target_str.as_ref()))
        .unwrap_or(&base);
    if target.is_dir()
        && record
            .as_ref()
            .is_some_and(|data| data.get("mode").and_then(Value::as_str) == Some(MODE_WORKTREE))
        && expected == Some(effective_base)
        && expected_path == Some(target_str.as_ref())
        && is_git_worktree(checkout, &target)
    {
        details.insert("base_commit".into(), json!(effective_base));
        details.insert("path".into(), json!(target_str.as_ref()));
        record_mode(state, task, MODE_WORKTREE, None, details).await?;
        return Ok(Some(target));
    }
    if target.exists() {
        return handle_unavailable(
            state,
            task,
            class,
            "task worktree path is already occupied",
            Some(base),
            details,
        )
        .await;
    }
    let root = target.parent().unwrap_or(&target);
    if let Err(error) = std::fs::create_dir_all(root) {
        return handle_unavailable(
            state,
            task,
            class,
            &format!("could not create worktree directory: {error}"),
            Some(base),
            details,
        )
        .await;
    }
    let branch = format!("task/{}", sanitize(&task.id));
    let git_target = crate::worktree_reclaim::git_path(&target)
        .ok_or_else(|| ServerError::InvalidRequest("unsupported Git worktree path".into()))?;
    if state.isolation.is_some()
        && Path::new(git_target)
            .parent()
            .and_then(|p| p.canonicalize().ok())
            .as_deref()
            != target.parent()
    {
        return Err(ServerError::AccessDenied(
            "Git worktree parent changed".into(),
        ));
    }
    let result = git_in(
        checkout,
        &["worktree", "add", "-b", &branch, git_target, &base],
    );
    match result {
        Ok(_) => {
            details.insert("base_commit".into(), json!(base));
            details.insert("path".into(), json!(target_str.as_ref()));
            if let Err(error) = record_mode(state, task, MODE_WORKTREE, None, details).await {
                let _ = git_in(checkout, &["worktree", "remove", git_target]);
                let _ = git_in(checkout, &["branch", "-D", &branch]);
                return Err(error.into());
            }
            if let Err(error) =
                crate::worktree_reclaim::record_ownership(state, &task.id, checkout, &target, None)
                    .await
            {
                let _ = git_in(checkout, &["worktree", "remove", git_target]);
                let _ = git_in(checkout, &["branch", "-D", &branch]);
                return Err(error);
            }
            Ok(Some(target))
        }
        Err(error) => {
            handle_unavailable(
                state,
                task,
                class,
                &format!("git worktree add failed: {error}"),
                Some(base),
                details,
            )
            .await
        }
    }
}

/// Register the delivery proof for an owned worktree once its runtime stopped.
/// A clean worktree without durable proof outside the checkout is never removed,
/// and local commits above the pinned base never receive an artifact receipt.
pub(super) async fn publish_delivery(
    state: &AppState,
    task: &TaskRecord,
    output: Option<&MessageRecord>,
) {
    let Ok(Some(cwd)) = load_cwd(state, task).await else {
        return;
    };
    let record = load_record(state, task).await.unwrap_or_default();
    if record.get("mode").and_then(Value::as_str) != Some(MODE_WORKTREE) {
        return;
    }
    let Some(checkout) = record
        .get("checkout")
        .and_then(Value::as_str)
        .map(Path::new)
    else {
        return;
    };
    let worktree = PathBuf::from(&cwd);
    if state
        .check_session_paths(checkout.to_str(), worktree.to_str())
        .is_err()
        || !is_git_repo(checkout)
        || !is_git_worktree(checkout, &worktree)
    {
        return;
    }
    let Some(pinned_base) = record.get("base_commit").and_then(Value::as_str) else {
        return;
    };
    let Some(head) = base_commit(&worktree) else {
        return;
    };
    if head != pinned_base {
        return;
    }
    let Some(proof) = publish_delivery_receipt(state, task, &worktree, Some(pinned_base), output)
    else {
        return;
    };
    let _ = crate::worktree_reclaim::record_ownership_with_base(
        state,
        &task.id,
        checkout,
        &worktree,
        Some((crate::worktree_reclaim::DeliveryKind::Artifact, &proof)),
        Some(pinned_base),
    )
    .await;
}

pub(super) fn base_commit(checkout: &Path) -> Option<String> {
    git_in(checkout, &["rev-parse", "HEAD"])
        .ok()
        .filter(|value| !value.is_empty())
}

async fn handle_unavailable(
    state: &AppState,
    task: &TaskRecord,
    class: TaskClass,
    reason: &str,
    base: Option<String>,
    mut details: Map<String, Value>,
) -> Result<Option<PathBuf>, ServerError> {
    if let Some(base) = base {
        details.insert("base_commit".into(), json!(base));
    }
    match class {
        TaskClass::RepositoryRead => {
            let _ = record_mode(state, task, MODE_FALLBACK, Some(reason), details).await;
            Ok(None)
        }
        TaskClass::RepositoryWrite => {
            let _ = record_mode(state, task, MODE_BLOCKED, Some(reason), details).await;
            Err(ServerError::Unavailable(format!(
                "repository write task blocked: {reason}"
            )))
        }
        TaskClass::Other => Ok(None),
    }
}
