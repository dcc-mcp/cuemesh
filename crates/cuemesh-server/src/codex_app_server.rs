use super::*;

use super::session_runtime::SetAcpOption;
use sha2::Digest;
use tokio::sync::RwLock;
use tokio::time::Instant;

const DEFAULT_WARM_IDLE_SECS: u64 = 300;
const MAX_WARM_SESSIONS: usize = 8;

#[derive(Clone, PartialEq, Eq, Hash)]
struct WarmLane {
    account_id: String,
    session_id: String,
    lane_key: String,
}

impl WarmLane {
    fn new(account_id: &str, session_id: &str, lane_key: &str) -> Self {
        Self {
            account_id: account_id.to_owned(),
            session_id: session_id.to_owned(),
            lane_key: lane_key.to_owned(),
        }
    }
}

struct WarmCodexEntry {
    process: AcpProcess,
    thread_id: String,
    thread_model: Value,
    thread_effort: Value,
    thread_cwd: Value,
    thread_sandbox: Value,
    thread_approval: Value,
    contract_hash: String,
    next_rpc_id: u32,
    last_used: Instant,
}

/// Per-session warm `codex app-server` process pool. Security invariant: a warm
/// process is strictly scoped to a single CueMesh `session_id` and is never
/// reused across sessions or across changed model/effort/sandbox/cwd/instruction/MCP
/// contracts.
#[derive(Clone, Default)]
pub(super) struct WarmSessions(Arc<Mutex<HashMap<WarmLane, WarmCodexEntry>>>);

impl WarmSessions {
    fn keep_enabled() -> bool {
        std::env::var("CUEMESH_CODEX_SESSION_KEEP").ok().as_deref() != Some("0")
    }

    fn idle_limit() -> Duration {
        let secs = std::env::var("CUEMESH_CODEX_KEEP_IDLE_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v >= 30)
            .unwrap_or(DEFAULT_WARM_IDLE_SECS)
            .min(3600);
        Duration::from_secs(secs)
    }

    async fn reap_expired(&self) {
        let limit = Self::idle_limit();
        let expired: Vec<WarmCodexEntry> = {
            let mut guard = self.0.lock().await;
            let keys: Vec<WarmLane> = guard
                .iter()
                .filter(|(_, e)| e.last_used.elapsed() >= limit)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| guard.remove(&k)).collect()
        };
        for mut entry in expired {
            entry.process.terminate().await;
        }
    }

    fn matches_request(
        entry_contract_hash: &str,
        expected_contract_hash: &str,
        entry_thread_id: &str,
        expected_thread_id: Option<&str>,
    ) -> bool {
        entry_contract_hash == expected_contract_hash
            && expected_thread_id.is_none_or(|target| entry_thread_id == target)
    }

    async fn take(
        &self,
        lane: &WarmLane,
        contract_hash: &str,
        expected_thread_id: Option<&str>,
    ) -> Option<WarmCodexEntry> {
        if !Self::keep_enabled() || lane.session_id.is_empty() {
            return None;
        }
        self.reap_expired().await;
        let mut entry = self.0.lock().await.remove(lane)?;
        if Self::matches_request(
            &entry.contract_hash,
            contract_hash,
            &entry.thread_id,
            expected_thread_id,
        ) && entry.last_used.elapsed() < Self::idle_limit()
        {
            return Some(entry);
        }
        entry.process.terminate().await;
        None
    }

    async fn put(&self, lane: WarmLane, mut entry: WarmCodexEntry) {
        if !Self::keep_enabled() || lane.session_id.is_empty() {
            entry.process.terminate().await;
            return;
        }
        self.reap_expired().await;
        let mut to_terminate = Vec::new();
        {
            let mut guard = self.0.lock().await;
            if let Some(prev) = guard.insert(lane, entry) {
                to_terminate.push(prev);
            }
            while guard.len() > MAX_WARM_SESSIONS {
                let oldest_key = guard
                    .iter()
                    .min_by_key(|(_, e)| e.last_used)
                    .map(|(k, _)| k.clone());
                if let Some(key) = oldest_key {
                    if let Some(evicted) = guard.remove(&key) {
                        to_terminate.push(evicted);
                    }
                } else {
                    break;
                }
            }
        }
        for mut stale in to_terminate {
            stale.process.terminate().await;
        }
    }

    pub(super) async fn close_lane(&self, account_id: &str, session_id: &str, lane_key: &str) {
        let lane = WarmLane::new(account_id, session_id, lane_key);
        let removed = self.0.lock().await.remove(&lane);
        if let Some(mut entry) = removed {
            entry.process.terminate().await;
        }
    }

    pub(super) async fn close_session(&self, account_id: &str, session_id: &str) {
        let entries: Vec<_> = self
            .0
            .lock()
            .await
            .extract_if(|key, _| key.account_id == account_id && key.session_id == session_id)
            .map(|(_, entry)| entry)
            .collect();
        for mut entry in entries {
            entry.process.terminate().await;
        }
    }

    /// Terminate every warm `codex app-server` process tree held by this instance.
    pub(super) async fn close_all(&self) {
        let entries: Vec<WarmCodexEntry> = {
            let mut guard = self.0.lock().await;
            guard.drain().map(|(_, entry)| entry).collect()
        };
        for mut entry in entries {
            entry.process.terminate().await;
        }
    }

    pub(super) async fn stats_for_account(&self, account_id: &str) -> Value {
        self.reap_expired().await;
        let guard = self.0.lock().await;
        let active_sessions: Vec<String> = guard
            .keys()
            .filter(|lane| lane.account_id == account_id)
            .map(|lane| lane.lane_key.clone())
            .collect();
        json!({
            "enabled": Self::keep_enabled(),
            "active_warm_sessions": active_sessions.len(),
            "max_warm_sessions": MAX_WARM_SESSIONS,
            "idle_ttl_secs": Self::idle_limit().as_secs(),
            "session_ids": active_sessions,
        })
    }
}

/// `GET /api/v1/codex/warm-pool` — observe active warm Codex sessions scoped to the caller's account.
pub(super) async fn warm_pool_status_handler(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        state
            .codex_warm
            .stats_for_account(&state.scope.account_id)
            .await,
    ))
}

fn codex_home_config_fingerprint(entry: &cuemesh_manifest::Entrypoint) -> Option<String> {
    let home = entry
        .extra
        .get("codex_home")
        .and_then(Value::as_str)
        .or_else(|| {
            entry
                .extra
                .get("env")
                .and_then(Value::as_object)
                .and_then(|env| env.get("CODEX_HOME"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let watch = entry
        .extra
        .get("watch_config_toml")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let mut hasher = sha2::Sha256::new();
    hasher.update(home.as_bytes());
    if watch {
        let cfg_path = std::path::Path::new(home).join("config.toml");
        if let Ok(bytes) = std::fs::read(&cfg_path) {
            hasher.update(b":");
            hasher.update(&bytes);
        }
    }
    Some(format!("{:x}", hasher.finalize()))
}

#[allow(clippy::too_many_arguments)]
fn compute_contract_hash(
    command: Option<&Vec<String>>,
    cwd: Option<&str>,
    sandbox: &str,
    approval_policy: &str,
    model: Option<&str>,
    effort: Option<&str>,
    instructions: Option<&str>,
    mcp_config_args: &[String],
    codex_home_fp: Option<&str>,
) -> String {
    let mut hasher = sha2::Sha256::new();
    let payload = json!({
        "command": command,
        "cwd": cwd,
        "sandbox": sandbox,
        "approval_policy": approval_policy,
        "model": model,
        "effort": effort,
        "instructions": instructions,
        "mcp": mcp_config_args,
        "codex_home_fp": codex_home_fp,
    });
    hasher.update(payload.to_string().as_bytes());
    format!("{:x}", hasher.finalize())
}

pub(super) fn resolve_effective_model_and_effort<'a>(
    selection: Option<&'a Selection>,
    run_opts: Option<&'a run_options::RunOptions>,
    agent_default_model: Option<&'a str>,
) -> (Option<&'a str>, Option<&'a str>, bool, bool) {
    let explicit_model = run_opts
        .and_then(|o| o.model.as_deref())
        .map(str::trim)
        .filter(|m| {
            !m.is_empty() && !m.eq_ignore_ascii_case("auto") && !m.eq_ignore_ascii_case("default")
        });
    let fallback_agent_model = agent_default_model.map(str::trim).filter(|m| {
        !m.is_empty() && !m.eq_ignore_ascii_case("auto") && !m.eq_ignore_ascii_case("default")
    });
    let explicit_effort = run_opts
        .and_then(|o| o.effort.as_deref())
        .map(str::trim)
        .filter(|e| !e.is_empty() && !e.eq_ignore_ascii_case("default"));
    let model = explicit_model
        .or_else(|| selection.map(|s| s.model.as_str()))
        .or(fallback_agent_model);
    let effort = explicit_effort.or_else(|| selection.and_then(|s| s.effort.as_deref()));
    (
        model,
        effort,
        explicit_model.is_none() && selection.is_some(),
        explicit_effort.is_none() && selection.and_then(|s| s.effort.as_deref()).is_some(),
    )
}

fn is_codex_app_server_command(command: &[String]) -> bool {
    let Some(first) = command.first() else {
        return false;
    };
    let stem = std::path::Path::new(first)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_lowercase();
    stem.contains("codex") || command.iter().any(|arg| arg == "app-server")
}

fn append_codex_cli_model_overrides(
    command: &mut Vec<String>,
    model: Option<&str>,
    effort: Option<&str>,
) {
    if !is_codex_app_server_command(command) {
        return;
    }
    if let Some(m) = model.filter(|m| {
        !m.is_empty()
            && m.len() <= 128
            && m.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
    }) {
        if let Ok(encoded) = serde_json::to_string(m) {
            command.push("-c".into());
            command.push(format!("model={encoded}"));
        }
    }
    if let Some(e) = effort.filter(|e| {
        !e.is_empty()
            && e.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    }) {
        if let Ok(encoded) = serde_json::to_string(e) {
            command.push("-c".into());
            command.push(format!("model_reasoning_effort={encoded}"));
        }
    }
}

pub(super) fn matches(entry: &cuemesh_manifest::Entrypoint) -> bool {
    entry.extra.get("protocol").and_then(Value::as_str) == Some("codex-app-server")
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct ExternalThreadBindingState {
    pub(super) source: Option<String>,
    pub(super) thread_id: Option<String>,
    pub(super) reset_at: Option<String>,
    pub(super) generation: u64,
}

fn external_binding_key(session_id: &str) -> String {
    format!("session:{session_id}:codex_external_binding")
}

pub(super) async fn load_external_thread_binding_state(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
) -> Result<ExternalThreadBindingState, ServerError> {
    if session_id.is_empty() {
        return Ok(ExternalThreadBindingState::default());
    }
    let (_, stored) = store.settings(&external_binding_key(session_id)).await?;
    let thread_id = stored
        .get("thread_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let source = stored
        .get("source")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| thread_id.as_ref().map(|_| "codex".to_owned()));
    Ok(ExternalThreadBindingState {
        source,
        thread_id,
        reset_at: stored
            .get("reset_at")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        generation: stored
            .get("generation")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    })
}

#[cfg(test)]
pub(super) async fn load_external_thread_binding(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
) -> Result<Option<String>, ServerError> {
    Ok(load_external_thread_binding_state(store, session_id)
        .await?
        .thread_id)
}

pub(super) async fn save_external_session_binding(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
    source: &str,
    thread_id: &str,
) -> Result<u64, ServerError> {
    let source = source.trim();
    let thread_id = thread_id.trim();
    if session_id.is_empty() || source.is_empty() || thread_id.is_empty() {
        return Ok(0);
    }
    let key = external_binding_key(session_id);
    let (revision, stored) = store.settings(&key).await?;
    let next_gen = stored
        .get("generation")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .saturating_add(1);
    store
        .merge_settings(
            &key,
            revision,
            json!({
                "source": source,
                "thread_id": thread_id,
                "generation": next_gen,
                "reset_at": Value::Null,
                "updated_at": now(),
            }),
        )
        .await?;
    Ok(next_gen)
}

/// Conditionally persist an external session binding using a single read and
/// same-revision `merge_settings` write. Returns `Ok(false)` without error
/// when the generation has advanced (e.g. concurrent Start Fresh reset), when
/// the stored `(source, thread_id)` already matches, or when `merge_settings`
/// encounters a `StaleRevision` conflict.
pub(super) async fn save_external_session_binding_if_generation(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
    source: &str,
    thread_id: &str,
    expected_gen: u64,
) -> Result<bool, ServerError> {
    let source = source.trim();
    let thread_id = thread_id.trim();
    if session_id.is_empty() || source.is_empty() || thread_id.is_empty() {
        return Ok(false);
    }
    let key = external_binding_key(session_id);
    let (revision, stored) = store.settings(&key).await?;
    let current_gen = stored
        .get("generation")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if current_gen != expected_gen {
        return Ok(false);
    }
    let stored_source = stored.get("source").and_then(Value::as_str).map(str::trim);
    let stored_tid = stored
        .get("thread_id")
        .and_then(Value::as_str)
        .map(str::trim);
    if stored_source == Some(source) && stored_tid == Some(thread_id) {
        return Ok(false);
    }
    match store
        .merge_settings(
            &key,
            revision,
            json!({
                "source": source,
                "thread_id": thread_id,
                "generation": current_gen.saturating_add(1),
                "reset_at": Value::Null,
                "updated_at": now(),
            }),
        )
        .await
    {
        Ok(_) => Ok(true),
        Err(cuemesh_persist::PersistError::StaleRevision) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
pub(super) async fn save_external_thread_binding(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
    thread_id: &str,
) -> Result<u64, ServerError> {
    save_external_session_binding(store, session_id, "codex", thread_id).await
}

pub(super) async fn clear_external_thread_binding(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
) -> Result<u64, ServerError> {
    if session_id.is_empty() {
        return Ok(0);
    }
    let key = external_binding_key(session_id);
    let (revision, stored) = store.settings(&key).await?;
    let next_gen = stored
        .get("generation")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .saturating_add(1);
    let reset_at = now();
    store
        .merge_settings(
            &key,
            revision,
            json!({
                "source": Value::Null,
                "thread_id": Value::Null,
                "generation": next_gen,
                "reset_at": reset_at,
                "updated_at": reset_at,
            }),
        )
        .await?;
    Ok(next_gen)
}

fn resolve_authorized_target_resume_id(
    explicit_resume_id: Option<String>,
    explicit_binding_generation: Option<u64>,
    task_created_at: &str,
    binding: &ExternalThreadBindingState,
) -> Option<String> {
    if let Some(explicit) = explicit_resume_id {
        if let Some(expected_gen) = explicit_binding_generation {
            if expected_gen < binding.generation && binding.thread_id.is_none() {
                return None;
            }
        }
        if let Some(reset_at) = binding.reset_at.as_deref() {
            let task_is_pre_reset = match (
                chrono::DateTime::parse_from_rfc3339(task_created_at),
                chrono::DateTime::parse_from_rfc3339(reset_at),
            ) {
                (Ok(task_ts), Ok(reset_ts)) => task_ts <= reset_ts,
                _ => task_created_at <= reset_at,
            };
            if task_is_pre_reset {
                return None;
            }
        }
        return Some(explicit);
    }
    binding.thread_id.clone()
}

pub(super) fn validate_external_resume_id(
    source: &str,
    raw_id: &str,
) -> Result<String, ServerError> {
    let trimmed = raw_id.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('-')
        || trimmed.len() > 200
        || trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\'))
    {
        return Err(ServerError::InvalidRequest(format!(
            "invalid {source} external_resume.external_id"
        )));
    }
    Ok(trimmed.to_owned())
}

pub(super) fn requested_external_resume_id(
    expected_source: &str,
    context: Option<&Value>,
) -> Result<Option<String>, ServerError> {
    let Some(resume) = context.and_then(|ctx| ctx.pointer("/external_resume")) else {
        return Ok(None);
    };
    if resume.is_null() {
        return Ok(None);
    }
    let actual_source = resume
        .get("source")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if actual_source != expected_source {
        return Err(ServerError::InvalidRequest(format!(
            "provider mismatch: cannot resume external session from '{actual_source}' on '{expected_source}' runtime; refusing silent fork"
        )));
    }
    let Some(raw_id) = resume.get("external_id").and_then(Value::as_str) else {
        return Err(ServerError::InvalidRequest(format!(
            "external_resume.external_id is required for {expected_source}"
        )));
    };
    validate_external_resume_id(expected_source, raw_id).map(Some)
}

fn requested_codex_resume_id(context: Option<&Value>) -> Result<Option<String>, ServerError> {
    requested_external_resume_id("codex", context)
}

pub(super) fn resolve_authorized_binding_for_provider(
    expected_source: &str,
    explicit_resume_id: Option<String>,
    explicit_binding_generation: Option<u64>,
    task_created_at: &str,
    binding: &ExternalThreadBindingState,
) -> Result<Option<String>, ServerError> {
    if explicit_resume_id.is_none() {
        if let (Some(bound_source), Some(_)) = (binding.source.as_deref(), &binding.thread_id) {
            if bound_source != expected_source {
                return Err(ServerError::InvalidRequest(format!(
                    "provider mismatch: session is bound to '{bound_source}', cannot resume on '{expected_source}' runtime; refusing silent fork"
                )));
            }
        }
    }
    Ok(resolve_authorized_target_resume_id(
        explicit_resume_id,
        explicit_binding_generation,
        task_created_at,
        binding,
    ))
}

pub(super) async fn authorize_external_resume_for_backend(
    store: &dyn cuemesh_persist::Store,
    session_id: &str,
    account_id: &str,
    backend: &str,
    task: &TaskRecord,
) -> Result<(Option<String>, u64), ServerError> {
    let is_owner = account_id == accounts::DEFAULT_ACCOUNT_ID;
    let has_external_resume = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/external_resume"))
        .is_some_and(|v| !v.is_null());
    if has_external_resume && !is_owner {
        return Err(ServerError::Forbidden);
    }
    let explicit_resume_id = requested_external_resume_id(backend, task.context.as_ref())?;
    if explicit_resume_id.is_some() && !matches!(backend, "codex" | "claude-code") {
        return Err(ServerError::InvalidRequest(format!(
            "provider mismatch: runtime '{backend}' does not support native external session resume; refusing silent fork"
        )));
    }
    let explicit_binding_gen = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/external_resume/binding_generation"))
        .and_then(Value::as_u64);
    let binding_state = if is_owner && !session_id.is_empty() {
        load_external_thread_binding_state(store, session_id).await?
    } else {
        ExternalThreadBindingState::default()
    };
    let target = resolve_authorized_binding_for_provider(
        backend,
        explicit_resume_id,
        explicit_binding_gen,
        &task.created_at,
        &binding_state,
    )?;
    Ok((target, binding_state.generation))
}

fn same_dir_path(a: &str, b: &str) -> bool {
    std::path::Path::new(a)
        .components()
        .eq(std::path::Path::new(b).components())
}

/// Return an explicit `cwd` override for `thread/resume`, or `None` when
/// `task.execution_dir` is absent, equals the runtime's default `entrypoint`
/// workspace, or matches the source session's recorded `project_dir`.
fn resume_cwd_override(entry: &cuemesh_manifest::Entrypoint, task: &TaskRecord) -> Option<String> {
    let task_dir = task
        .execution_dir
        .as_deref()
        .map(str::trim)
        .filter(|dir| !dir.is_empty() && std::path::Path::new(dir).is_dir())?;
    if let Some(default_cwd) = entrypoint_cwd(entry) {
        if same_dir_path(&default_cwd, task_dir) {
            return None;
        }
    }
    if let Some(source_project_dir) = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/external_resume/project_dir"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if same_dir_path(source_project_dir, task_dir) {
            return None;
        }
    }
    Some(task_dir.to_owned())
}

fn build_thread_resume_params(
    resume_id: &str,
    explicit_cwd: Option<&str>,
    explicit_sandbox: Option<&str>,
    explicit_approval_policy: Option<&str>,
    instructions: Option<&str>,
    effective_model: Option<&str>,
    effective_effort: Option<&str>,
) -> Value {
    let mut resume_params = json!({
        "threadId": resume_id,
    });
    if let Some(cwd) = explicit_cwd.map(str::trim).filter(|s| !s.is_empty()) {
        resume_params["cwd"] = json!(cwd);
    }
    if let Some(sandbox) = explicit_sandbox.map(str::trim).filter(|s| !s.is_empty()) {
        resume_params["sandbox"] = json!(sandbox);
    }
    if let Some(approval) = explicit_approval_policy
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        resume_params["approvalPolicy"] = json!(approval);
    }
    if let Some(instr) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
        resume_params["developerInstructions"] = json!(instr);
    }
    if let Some(model) = effective_model {
        resume_params["model"] = json!(model);
    }
    if let Some(effort) = effective_effort {
        resume_params["config"] = json!({"model_reasoning_effort": effort});
    }
    resume_params
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prompt(
    selection: Option<&Selection>,
    agent_default_model: Option<&str>,
    entry: &cuemesh_manifest::Entrypoint,
    instructions: Option<&str>,
    mcp_config_args: &[String],
    blocks: &Value,
    sink: DeltaSink<'_>,
    user: &MessageRecord,
    warm: Option<(&WarmSessions, &str)>,
    pre_resolved_policy: Option<runtime_policy::EffectivePolicyPlan>,
) -> Result<String, ServerError> {
    let input = turn_input(blocks)?;
    let run_opts = sink
        .task
        .options_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<run_options::RunOptions>(raw).ok());
    let effective_cwd = sink
        .task
        .execution_dir
        .as_deref()
        .map(str::trim)
        .filter(|dir| !dir.is_empty() && std::path::Path::new(dir).is_dir())
        .map(str::to_owned)
        .or_else(|| entrypoint_cwd(entry));
    let explicit_resume_cwd = resume_cwd_override(entry, sink.task);
    let (effective_model, effective_effort, enforce_selection_model, enforce_selection_effort) =
        resolve_effective_model_and_effort(selection, run_opts.as_ref(), agent_default_model);

    let mut effective_entry = entry.clone();
    if let Some(command) = effective_entry.command.as_mut() {
        if !mcp_config_args.is_empty() {
            command.extend(mcp_config_args.iter().cloned());
        }
        append_codex_cli_model_overrides(command, effective_model, effective_effort);
    }

    let session_id_owned = sink.task.session_id.clone().unwrap_or_default();
    let account_id = warm.map(|(_, account_id)| account_id).unwrap_or("");
    let is_owner_account = account_id == accounts::DEFAULT_ACCOUNT_ID;
    let (target_resume_id, binding_gen_before) = authorize_external_resume_for_backend(
        sink.store,
        &session_id_owned,
        account_id,
        "codex",
        sink.task,
    )
    .await?;
    let is_resume_turn = target_resume_id.is_some();
    let policy_plan = match pre_resolved_policy {
        Some(plan) => {
            runtime_policy::validate_plan_for_dispatch(
                sink.store,
                &session_id_owned,
                account_id,
                &plan,
            )
            .await?;
            if plan.is_resume == is_resume_turn {
                plan
            } else {
                runtime_policy::resolve_codex_turn_policy(
                    sink.store,
                    &session_id_owned,
                    account_id,
                    entry,
                    run_opts.as_ref(),
                    is_resume_turn,
                )
                .await?
            }
        }
        None => {
            runtime_policy::resolve_codex_turn_policy(
                sink.store,
                &session_id_owned,
                account_id,
                entry,
                run_opts.as_ref(),
                is_resume_turn,
            )
            .await?
        }
    };
    let explicit_sandbox = policy_plan
        .explicit_sandbox
        .then(|| policy_plan.expected_sandbox.as_deref())
        .flatten();
    let sandbox_mode = policy_plan
        .expected_sandbox
        .as_deref()
        .unwrap_or(runtime_policy::CODEX_DEFAULT_SANDBOX);
    let explicit_approval_policy = policy_plan
        .explicit_approval_policy
        .then(|| policy_plan.expected_approval_policy.as_deref())
        .flatten();
    let approval_policy = policy_plan
        .expected_approval_policy
        .as_deref()
        .unwrap_or(runtime_policy::CODEX_DEFAULT_APPROVAL_POLICY);

    let codex_home_fp = codex_home_config_fingerprint(&effective_entry);
    let contract_hash = compute_contract_hash(
        effective_entry.command.as_ref(),
        effective_cwd.as_deref(),
        sandbox_mode,
        approval_policy,
        effective_model,
        effective_effort,
        instructions,
        mcp_config_args,
        codex_home_fp.as_deref(),
    );

    // Try reusing a healthy warm `codex app-server` for this exact session, contract,
    // and target thread. If an explicit or persisted external resume targets a different
    // thread than the warm entry, discard the warm entry so cold-start runs `thread/resume`.
    let warm = warm.map(|(pool, account_id)| {
        let lane_key = session_runtime::key(&session_id_owned, sink.task);
        (
            pool,
            WarmLane::new(account_id, &session_id_owned, &lane_key),
        )
    });
    let mut warm_candidate = match &warm {
        Some((pool, lane)) => {
            pool.take(lane, &contract_hash, target_resume_id.as_deref())
                .await
        }
        None => None,
    };
    if let Some(mut entry_warm) = warm_candidate.take() {
        let ping_id = entry_warm.next_rpc_id;
        entry_warm.next_rpc_id = entry_warm.next_rpc_id.wrapping_add(1).max(4);
        let alive = exchange(
            &mut entry_warm.process,
            ping_id,
            "config/read",
            json!({ "cwd": effective_cwd, "includeLayers": false }),
        )
        .await
        .is_ok();
        if alive {
            warm_candidate = Some(entry_warm);
        } else {
            entry_warm.process.terminate().await;
        }
    }

    let (
        mut process,
        thread_id,
        thread_model,
        thread_effort,
        thread_cwd,
        thread_sandbox,
        thread_approval,
        was_resumed,
        mut next_rpc_id,
    ) = if let Some(reused) = warm_candidate {
        (
            reused.process,
            reused.thread_id,
            reused.thread_model,
            reused.thread_effort,
            reused.thread_cwd,
            reused.thread_sandbox,
            reused.thread_approval,
            target_resume_id.is_some(),
            reused.next_rpc_id,
        )
    } else {
        let mut proc = initialize(&effective_entry).await?;
        let resumed = target_resume_id.is_some();
        let thread = if let Some(resume_id) = target_resume_id.as_deref() {
            let resume_params = build_thread_resume_params(
                resume_id,
                explicit_resume_cwd.as_deref(),
                explicit_sandbox,
                explicit_approval_policy,
                instructions,
                effective_model,
                effective_effort,
            );
            exchange(&mut proc, 2, "thread/resume", resume_params).await?
        } else {
            let mut thread_params = json!({
                "cwd": effective_cwd, "ephemeral": true, "sandbox": sandbox_mode,
                "approvalPolicy": approval_policy, "developerInstructions": instructions
            });
            if let Some(model) = effective_model {
                thread_params["model"] = json!(model);
            }
            if let Some(effort) = effective_effort {
                thread_params["config"] = json!({"model_reasoning_effort": effort});
            }
            exchange(&mut proc, 2, "thread/start", thread_params).await?
        };
        let tid = thread["thread"]["id"]
            .as_str()
            .ok_or_else(invalid_response)?
            .to_owned();
        if let Some(expected_tid) = target_resume_id.as_deref() {
            if tid != expected_tid {
                proc.terminate().await;
                return Err(ServerError::InvalidRequest(format!(
                    "Codex resumed unexpected thread_id '{tid}' (expected '{expected_tid}')"
                )));
            }
        }
        if enforce_selection_model {
            if let Some(sel) = selection {
                if thread["model"] != sel.model {
                    proc.terminate().await;
                    return Err(ServerError::InvalidRequest(
                        "Codex did not start with the selected model".into(),
                    ));
                }
            }
        }
        if enforce_selection_effort {
            if let Some(effort) = selection.and_then(|s| s.effort.as_deref()) {
                if thread["reasoningEffort"] != effort {
                    proc.terminate().await;
                    return Err(ServerError::InvalidRequest(
                        "Codex did not start with the selected reasoning effort".into(),
                    ));
                }
            }
        }
        if resumed && is_owner_account && !session_id_owned.is_empty() {
            if let Err(err) = save_external_session_binding_if_generation(
                sink.store,
                &session_id_owned,
                "codex",
                &tid,
                binding_gen_before,
            )
            .await
            {
                eprintln!(
                    "CueMesh failed to refresh Codex external session binding for session {session_id_owned}: {err}"
                );
            }
        }
        (
            proc,
            tid,
            thread["model"].clone(),
            thread["reasoningEffort"].clone(),
            thread["cwd"].clone(),
            thread["sandbox"].clone(),
            thread["approvalPolicy"].clone(),
            resumed,
            3u32,
        )
    };

    let verify_sandbox = !was_resumed || policy_plan.explicit_sandbox;
    let verify_approval = !was_resumed || policy_plan.explicit_approval_policy;
    let verified_policy = match runtime_policy::verify_codex_readback(
        &thread_sandbox,
        &thread_approval,
        &thread_model,
        &thread_effort,
        policy_plan.expected_sandbox.as_deref(),
        verify_sandbox,
        policy_plan.expected_approval_policy.as_deref(),
        verify_approval,
    ) {
        Ok(policy) => policy,
        Err((sync_state, reason)) => {
            process.terminate().await;
            let _ = runtime_policy::record_policy_failure(
                sink.store,
                &session_id_owned,
                account_id,
                runtime_policy::PolicyProvider::CodexAppServer,
                policy_plan.revision,
                Some(&sink.task.id),
                sync_state,
                &reason,
                None,
            )
            .await;
            if !session_id_owned.is_empty() {
                let ev = event(
                    &session_id_owned,
                    "prompt.policy.rejected",
                    json!({
                        "run_id": sink.task.id,
                        "attempt": sink.task.attempts,
                        "provider": "codex-app-server",
                        "sync_state": sync_state.as_str(),
                        "policy_revision": policy_plan.revision,
                        "expected_sandbox": &policy_plan.expected_sandbox,
                        "expected_approval_policy": &policy_plan.expected_approval_policy,
                        "actual_sandbox": &thread_sandbox,
                        "actual_approval_policy": &thread_approval,
                        "reason": &reason,
                    }),
                );
                let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
            }
            return Err(ServerError::InvalidRequest(reason));
        }
    };

    let mut turn_params = json!({
        "threadId": &thread_id,
        "input": input,
    });
    if !was_resumed {
        turn_params["approvalPolicy"] = json!(approval_policy);
    } else if let Some(approval) = explicit_approval_policy {
        turn_params["approvalPolicy"] = json!(approval);
    }
    if let Some(model) = effective_model {
        turn_params["model"] = json!(model);
    }
    if let Some(effort) = effective_effort {
        turn_params["effort"] = json!(effort);
    }
    let turn_rpc_id = next_rpc_id;
    next_rpc_id = next_rpc_id.wrapping_add(1).max(4);
    // An ephemeral thread without a turn is preflight, not a submitted prompt.
    if let Err(err) = runtime_policy::validate_plan_for_dispatch(
        sink.store,
        &session_id_owned,
        account_id,
        &policy_plan,
    )
    .await
    {
        process.terminate().await;
        return Err(err);
    }
    sink.mark_dispatch(user).await?;
    let turn = match exchange(&mut process, turn_rpc_id, "turn/start", turn_params).await {
        Ok(turn) => turn,
        Err(err) => {
            process.terminate().await;
            if let ServerError::ProviderTurnFailed(ref detail) = err {
                if !session_id_owned.is_empty() {
                    let ev = super::event(
                        &session_id_owned,
                        "prompt.provider_failed",
                        json!({
                            "run_id": sink.task.id,
                            "attempt": sink.task.attempts,
                            "provider": "codex-app-server",
                            "status": "rejected",
                            "error": detail,
                        }),
                    );
                    let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
                }
            }
            return Err(err);
        }
    };
    let turn_id = match turn["turn"]["id"].as_str() {
        Some(id) => id.to_owned(),
        None => {
            process.terminate().await;
            return Err(invalid_response());
        }
    };
    let persist_native_default = was_resumed
        && run_opts
            .as_ref()
            .and_then(|o| o.permission_mode.as_deref())
            .is_none()
        && entry.extra.get("sandbox").is_none()
        && entry.extra.get("approval_policy").is_none();
    let has_authoritative_policy = verified_policy.has_codex_permission_readback();
    let synced_policy = if has_authoritative_policy {
        runtime_policy::record_native_readback(
            sink.store,
            &session_id_owned,
            account_id,
            runtime_policy::PolicyProvider::CodexAppServer,
            policy_plan.revision,
            Some(&sink.task.id),
            verified_policy.clone(),
            false,
            persist_native_default,
        )
        .await
        .ok()
        .flatten()
    } else {
        None
    };
    let policy_readback_committed = has_authoritative_policy && synced_policy.is_some();
    let effective_policy_rev = synced_policy
        .as_ref()
        .map(|r| r.revision)
        .or(policy_plan.revision);
    if thread_model.is_string() || was_resumed || synced_policy.is_some() {
        let session = sink
            .task
            .session_id
            .as_deref()
            .ok_or_else(invalid_response)?;
        let mut accepted = json!({
            "run_id": sink.task.id,
            "attempt": sink.task.attempts,
            "model": &thread_model,
            "effort": &thread_effort,
            "provider": "codex-app-server",
            "thread_id": &thread_id,
            "turn_id": &turn_id,
            "resumed": was_resumed,
            "sync_state": if policy_readback_committed { "effective" } else { "unverified" },
        });
        if let Some(rev) = effective_policy_rev {
            accepted["policy_revision"] = json!(rev);
        }
        if !thread_cwd.is_null() {
            accepted["cwd"] = thread_cwd.clone();
        }
        if let Some(ref sb) = verified_policy.sandbox {
            accepted["sandbox"] = json!(sb);
        } else if !thread_sandbox.is_null() {
            accepted["sandbox"] = thread_sandbox.clone();
        }
        if let Some(ref ap) = verified_policy.approval_policy {
            accepted["approval_policy"] = json!(ap);
        } else if !thread_approval.is_null() {
            accepted["approval_policy"] = thread_approval.clone();
        }
        let receipt = event(session, "prompt.options.accepted", accepted);
        if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
            process.terminate().await;
            return Err(ServerError::InvalidRequest("run stopped".into()));
        }
    }
    let (idle, absolute) = turn_timeouts();
    let tool_idle = tool_silence_limit(idle, absolute, |name| std::env::var(name).ok());
    let progress = Arc::new(tokio::sync::Notify::new());
    // A tool call is silent while it runs; an open one earns the longer limit.
    let open_tools = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut active_commands = command_receipts::CommandTracker::default();
    let agent_id_owned = sink.task.agent_id.clone();
    let turn_result = {
        let active_commands = &mut active_commands;
        let turn_future = async {
            let mut output = String::new();
            let mut last_turn_error: Option<String> = None;
            let mut last_error_info: Value = Value::Null;
            let mut retry_error: Option<String> = None;
            let mut inbox = steer::Inbox::new();
            let mut pending: Option<(u32, String)> = None;
            loop {
                let ready =
                    pending.is_none() && open_tools.load(std::sync::atomic::Ordering::SeqCst) == 0;
                let value = match inbox.read(&mut process, Some(sink), ready).await? {
                    steer::Frame::Input(input) => {
                        let rpc = next_rpc_id;
                        next_rpc_id = next_rpc_id.wrapping_add(1).max(4);
                        send(&mut process, json!({
                            "id":rpc, "method":"turn/steer",
                            "params":{"threadId":thread_id, "expectedTurnId":turn_id,
                                "input":[{"type":"text","text":input.content,"text_elements":[]}]}
                        })).await?;
                        pending = Some((rpc, input.id));
                        continue;
                    }
                    steer::Frame::Provider(value) => value,
                };
                // Keep consuming deltas, tool events and approval requests while
                // waiting for the RPC response; exchange() would discard them.
                if let Some((rpc, id)) = &pending {
                    if value["id"] == *rpc && value.get("method").is_none() {
                        let accepted = value["error"].is_null()
                            && value["result"].is_object()
                            && value["result"].get("turnId").is_none_or(|v| v == &turn_id);
                        sink.store.resolve_input(sink.task, id, accepted).await?;
                        pending = None;
                        continue;
                    }
                }
                handle_approval(
                    &mut process,
                    &value,
                    Some(sink),
                    Some(&open_tools),
                    Some(&progress),
                )
                .await?;
                if !session_id_owned.is_empty() {
                    if let Ok(raw) = serde_json::to_string(&value) {
                        context_budget::append_wire_frame(&session_id_owned, "rx", &raw);
                    }
                }
                // Any frame, including one for another thread, proves the runtime is alive.
                progress.notify_one();
                let event = &value["params"];
                if value["method"].as_str() == Some("account/rateLimits/updated") {
                    let limits = context_budget::parse_codex_rate_limits(event);
                    if !limits.is_empty() {
                        context_budget::record_native_rate_limits(&agent_id_owned, limits);
                    }
                    continue;
                }
                if value["method"].as_str() == Some("error") {
                    let err_thread = event["threadId"].as_str();
                    if err_thread.is_none() || err_thread == Some(thread_id.as_str()) {
                        let err_obj = if event.get("error").is_some_and(Value::is_object) {
                            &event["error"]
                        } else {
                            event
                        };
                        if let Some(msg) = err_obj
                            .get("message")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            if event.get("willRetry").and_then(Value::as_bool) == Some(true) {
                                retry_error = Some(msg.to_owned());
                            } else {
                                last_turn_error = Some(msg.to_owned());
                                if let Some(info) = err_obj.get("codexErrorInfo") {
                                    last_error_info = info.clone();
                                }
                            }
                        }
                    }
                    continue;
                }
                if event["threadId"] != thread_id {
                    continue;
                }
                match value["method"].as_str() {
                    Some("thread/tokenUsage/updated") => {
                        let usage_obj = &event["tokenUsage"];
                        let window = usage_obj["modelContextWindow"].as_u64();
                        let last = &usage_obj["last"];
                        let total = &usage_obj["total"];
                        let payload = json!({
                            "run_id": sink.task.id,
                            "model": &thread_model,
                            "contextWindow": window,
                            "last": {
                                "inputTokens": last["inputTokens"].as_u64(),
                                "cachedInputTokens": last["cachedInputTokens"].as_u64(),
                                "outputTokens": last["outputTokens"].as_u64(),
                                "reasoningTokens": last["reasoningOutputTokens"].as_u64(),
                                "contextWindow": window,
                            },
                            "total": {
                                "inputTokens": total["inputTokens"].as_u64(),
                                "cachedInputTokens": total["cachedInputTokens"].as_u64(),
                                "outputTokens": total["outputTokens"].as_u64(),
                                "reasoningTokens": total["reasoningOutputTokens"].as_u64(),
                                "contextWindow": window,
                            },
                        });
                        if !session_id_owned.is_empty() {
                            let ev =
                                super::event(&session_id_owned, "session.usage.updated", payload);
                            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
                        }
                    }
                    Some("thread/compacted") => {
                        if !session_id_owned.is_empty() {
                            let ev = super::event(
                                &session_id_owned,
                                "session.compacted",
                                json!({
                                    "mode": "native-codex",
                                    "turnId": event["turnId"],
                                    "compactedAt": now(),
                                }),
                            );
                            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
                        }
                    }
                    Some("item/reasoning/summaryTextDelta") | Some("item/reasoning/textDelta")
                        if event["turnId"] == turn_id =>
                    {
                        if let Some(delta) = event["delta"].as_str() {
                            emit_thought_delta(Some(sink), delta, "reasoning").await?;
                        }
                    }
                    Some("item/started") if event["turnId"] == turn_id => {
                        let item = &event["item"];
                        let item_type = item["type"].as_str().unwrap_or("");
                        if let Some(kind) = ToolKind::codex(item) {
                            open_tools.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            if !output.trim().is_empty() {
                                emit_reply_promote_to_thought(Some(sink), &output).await?;
                                output.clear();
                            }
                            let tid = item["id"].as_str().unwrap_or("codex_tool");
                            let raw_name = item["tool"]
                                .as_str()
                                .or_else(|| item["command"].as_str())
                                .unwrap_or(item_type);
                            let srv = item["server"].as_str();
                            let label = match srv {
                                Some(s) => format!("{s} · {raw_name}"),
                                None => format_tool_label(raw_name, None),
                            };
                            if kind == ToolKind::CommandExecution {
                                active_commands.start(tid, raw_name);
                                let receipt = command_receipts::running_receipt(
                                    sink,
                                    tid,
                                    "codex-app-server",
                                    command_receipts::CommandState::Running,
                                    Some(0),
                                );
                                command_receipts::emit_command_event(
                                    Some(sink),
                                    "prompt.tool.started",
                                    tid,
                                    raw_name,
                                    &label,
                                    &receipt,
                                )
                                .await?;
                            } else {
                                emit_tool_event(
                                    Some(sink),
                                    "prompt.tool.started",
                                    tid,
                                    raw_name,
                                    &label,
                                    "running",
                                    Some(kind),
                                )
                                .await?;
                            }
                        }
                    }
                    Some("item/completed") if event["turnId"] == turn_id => {
                        let item = &event["item"];
                        let item_type = item["type"].as_str().unwrap_or("");
                        if item_type == "contextCompaction" && !session_id_owned.is_empty() {
                            let ev = super::event(
                                &session_id_owned,
                                "session.compacted",
                                json!({
                                    "mode": "native-codex",
                                    "turnId": &turn_id,
                                    "compactedAt": now(),
                                }),
                            );
                            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
                        }
                        if let Some(kind) = ToolKind::codex(item) {
                            let _ = open_tools.fetch_update(
                                std::sync::atomic::Ordering::SeqCst,
                                std::sync::atomic::Ordering::SeqCst,
                                |open| open.checked_sub(1),
                            );
                            let tid = item["id"].as_str().unwrap_or("codex_tool");
                            let failed = item["status"].as_str() == Some("failed")
                                || item.get("error").is_some_and(|e| !e.is_null());
                            if kind == ToolKind::CommandExecution {
                                let (elapsed_ms, _) = active_commands
                                    .finish(tid)
                                    .unwrap_or_else(|| (0, item_type.to_owned()));
                                let extracted = command_receipts::extract_payload(item, None);
                                let mut receipt = command_receipts::running_receipt(
                                    sink,
                                    tid,
                                    "codex-app-server",
                                    command_receipts::CommandState::Exited,
                                    Some(extracted.duration_ms.unwrap_or(elapsed_ms)),
                                );
                                command_receipts::apply_outcome(
                                    &mut receipt,
                                    &extracted,
                                    extracted.status_hint.as_deref(),
                                    failed,
                                );
                                command_receipts::attach_output(
                                    &mut receipt,
                                    sink,
                                    &extracted.combined,
                                );
                                command_receipts::emit_command_event(
                                    Some(sink),
                                    "prompt.tool.completed",
                                    tid,
                                    item_type,
                                    "",
                                    &receipt,
                                )
                                .await?;
                            } else {
                                emit_tool_event(
                                    Some(sink),
                                    "prompt.tool.completed",
                                    tid,
                                    item_type,
                                    "",
                                    if failed { "failed" } else { "done" },
                                    Some(kind),
                                )
                                .await?;
                            }
                        }
                    }
                    Some("item/agentMessage/delta") if event["turnId"] == turn_id => {
                        if let Some(delta) = event["delta"].as_str() {
                            output.push_str(delta);
                            emit_prompt_delta(Some(sink), delta).await?;
                        }
                    }
                    Some("turn/completed") if event["turn"]["id"] == turn_id => {
                        if let Some((_, id)) = pending.take() {
                            sink.store.resolve_input(sink.task, &id, false).await?;
                        }
                        let status = event["turn"]["status"].as_str().unwrap_or("failed");
                        if status == "completed" {
                            if policy_readback_committed {
                                let _ = runtime_policy::record_native_readback(
                                    sink.store,
                                    &session_id_owned,
                                    account_id,
                                    runtime_policy::PolicyProvider::CodexAppServer,
                                    effective_policy_rev,
                                    Some(&sink.task.id),
                                    verified_policy.clone(),
                                    true,
                                    persist_native_default,
                                )
                                .await;
                            }
                            return Ok(output);
                        }
                        let turn_err = event["turn"]["error"]["message"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let detail = turn_err
                            .or(last_turn_error.take())
                            .or(retry_error.take())
                            .unwrap_or_else(|| format!("Codex turn ended with status '{status}'"));
                        let clean_detail = redact_secrets(&detail);
                        // Provider explicitly confirmed terminal failure: record `prompt.provider_failed`
                        // so `turns::finish` preserves the real cause instead of masking it as an
                        // unconfirmed crash (`needs_reconciliation`) and fencing the entire session.
                        if !session_id_owned.is_empty() {
                            let ev = super::event(
                                &session_id_owned,
                                "prompt.provider_failed",
                                json!({
                                    "run_id": sink.task.id,
                                    "attempt": sink.task.attempts,
                                    "provider": "codex-app-server",
                                    "status": status,
                                    "error": clean_detail,
                                    "codex_error_info": last_error_info,
                                }),
                            );
                            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
                        }
                        return Err(ServerError::ProviderTurnFailed(clean_detail));
                    }
                    _ => {}
                }
            }
        };
        let quiet = silence_watch(progress.clone(), open_tools.clone(), idle, tool_idle);
        let watchdog = async move {
            tokio::time::timeout(absolute, quiet)
                .await
                .unwrap_or_else(|_| {
                    ServerError::Timeout(format!(
                        "Codex turn exceeded its {}s limit",
                        absolute.as_secs()
                    ))
                })
        };
        tokio::select! {
            result = turn_future => result,
            error = watchdog => Err(error),
        }
    };

    match turn_result {
        Ok(output) => {
            if let Some((pool, lane)) = warm {
                pool.put(
                    lane,
                    WarmCodexEntry {
                        process,
                        thread_id,
                        thread_model,
                        thread_effort,
                        thread_cwd,
                        thread_sandbox,
                        thread_approval,
                        contract_hash,
                        next_rpc_id,
                        last_used: Instant::now(),
                    },
                )
                .await;
            } else {
                process.terminate().await;
            }
            Ok(output)
        }
        Err(err) => {
            // Stop the contained process tree before any store write so a stalled
            // receipt flush cannot keep timed-out or failed commands running.
            process.terminate().await;
            if matches!(err, ServerError::Timeout(_)) {
                active_commands
                    .flush_timed_out(Some(sink), "codex-app-server")
                    .await;
            } else {
                active_commands
                    .flush_disconnected(Some(sink), "codex-app-server")
                    .await;
            }
            Err(err)
        }
    }
}

const DEFAULT_IDLE_LIMIT_MS: u64 = 120_000;
const DEFAULT_TURN_LIMIT_MS: u64 = 1_800_000;
const DEFAULT_TOOL_IDLE_LIMIT_MS: u64 = 900_000;

/// Codex reports a tool call only when it starts and when it completes, so a
/// long DCC, browser, or search call is silent in between. Silence while a
/// call is open is expected; the absolute limit still bounds the turn.
fn tool_silence_limit(
    idle: Duration,
    absolute: Duration,
    lookup: impl Fn(&str) -> Option<String>,
) -> Duration {
    duration_from(
        "CUEMESH_CODEX_TOOL_IDLE_TIMEOUT_MS",
        DEFAULT_TOOL_IDLE_LIMIT_MS,
        lookup,
    )
    .max(idle)
    .min(absolute)
}

/// Resolves when the runtime has been silent past the limit that applies now.
/// The limit is re-read after every frame, so a call that opens or closes
/// switches it immediately.
async fn silence_watch(
    progress: Arc<tokio::sync::Notify>,
    open_tools: Arc<std::sync::atomic::AtomicUsize>,
    idle: Duration,
    tool_idle: Duration,
) -> ServerError {
    loop {
        let tools = open_tools.load(std::sync::atomic::Ordering::SeqCst);
        let limit = silence_limit(tools, idle, tool_idle);
        if tokio::time::timeout(limit, progress.notified())
            .await
            .is_err()
        {
            let what = if tools > 0 { "tool call" } else { "turn" };
            return ServerError::Timeout(format!(
                "Codex {what} produced no output for {}s",
                limit.as_secs()
            ));
        }
    }
}

fn silence_limit(open_tools: usize, idle: Duration, tool_idle: Duration) -> Duration {
    if open_tools > 0 {
        tool_idle
    } else {
        idle
    }
}

fn duration_from(name: &str, default_ms: u64, lookup: impl Fn(&str) -> Option<String>) -> Duration {
    lookup(name)
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map_or(Duration::from_millis(default_ms), Duration::from_millis)
}

/// A turn is limited by silence, not by wall clock: long tool work stays alive as
/// long as the runtime keeps reporting progress, and the absolute limit only
/// bounds a runtime that never finishes.
fn turn_timeouts() -> (Duration, Duration) {
    let lookup = |name: &str| std::env::var(name).ok();
    turn_timeouts_from(DEFAULT_IDLE_LIMIT_MS, DEFAULT_TURN_LIMIT_MS, lookup)
}

fn turn_timeouts_from(
    idle_ms: u64,
    absolute_ms: u64,
    lookup: impl Fn(&str) -> Option<String>,
) -> (Duration, Duration) {
    let idle = duration_from("CUEMESH_CODEX_IDLE_TIMEOUT_MS", idle_ms, &lookup);
    let absolute = duration_from("CUEMESH_CODEX_TIMEOUT_MS", absolute_ms, &lookup);
    // A silence limit longer than the absolute limit can never fire.
    (idle.min(absolute), absolute)
}

fn turn_input(blocks: &Value) -> Result<Vec<Value>, ServerError> {
    let invalid =
        || ServerError::InvalidRequest("Codex requires text or a validated reference image".into());
    blocks.as_array().ok_or_else(invalid)?.iter()
        .map(|block| match block["type"].as_str() {
            Some("text") => block["text"].as_str()
                .map(|text| json!({"type":"text","text":text,"text_elements":[]})).ok_or_else(invalid),
            Some("image") => {
                let image = images::Content::parse(block["mimeType"].as_str(), block["data"].as_str())?;
                Ok(json!({"type":"image","url":format!("data:{};base64,{}", image.mime_type, image.data)}))
            }
            _ => Err(invalid()),
        })
        .collect()
}

fn invalid_response() -> ServerError {
    ServerError::InvalidRequest("Invalid Codex app-server response".into())
}

async fn exchange(
    process: &mut AcpProcess,
    id: u32,
    method: &str,
    params: Value,
) -> Result<Value, ServerError> {
    send(process, json!({"id":id,"method":method,"params":params})).await?;
    timeout(Duration::from_secs(30), async {
        loop {
            let response = receive(process).await?;
            if response["id"] == id && response.get("method").is_none() {
                return response.get("result").cloned().ok_or_else(|| {
                    let rpc_msg = response["error"]["message"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(redact_secrets);
                    if let Some(msg) = rpc_msg {
                        return ServerError::ProviderTurnFailed(format!(
                            "Codex {method} failed: {msg}"
                        ));
                    }
                    if method == "turn/start" {
                        return ServerError::InvalidRequest("Codex rejected the turn input".into());
                    }
                    ServerError::InvalidRequest(format!("Codex rejected {method}"))
                });
            }
        }
    })
    .await
    .map_err(|_| ServerError::InvalidRequest(format!("Codex {method} timed out")))?
}

async fn send(process: &mut AcpProcess, value: Value) -> Result<(), ServerError> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    process
        .stdin
        .write_all(&line)
        .await
        .map_err(|_| invalid_response())?;
    process.stdin.flush().await.map_err(|_| invalid_response())
}

fn build_codex_approval_request(method: &str, params: &Value) -> Option<Value> {
    match method {
        "item/commandExecution/requestApproval" => {
            let cmd = params
                .get("command")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let cwd = params
                .get("cwd")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let title = match cmd {
                Some(c) => format!("Run command: {}", c.chars().take(120).collect::<String>()),
                None => "Approve command execution".into(),
            };
            let mut details = Vec::new();
            if let Some(r) = reason {
                details.push(r.to_owned());
            }
            if let Some(dir) = cwd {
                details.push(format!("cwd: {dir}"));
            }
            Some(json!({
                "title": title,
                "detail": details.join(" · "),
                "options": [
                    { "optionId": "accept", "name": "Allow once", "kind": "allow_once" },
                    { "optionId": "acceptForSession", "name": "Allow for session", "kind": "allow_always" },
                    { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
                ]
            }))
        }
        "item/fileChange/requestApproval" => {
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let grant_root = params
                .get("grantRoot")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut details = Vec::new();
            if let Some(r) = reason {
                details.push(r.to_owned());
            }
            if let Some(root) = grant_root {
                details.push(format!("path: {root}"));
            }
            Some(json!({
                "title": "Approve file modification",
                "detail": details.join(" · "),
                "options": [
                    { "optionId": "accept", "name": "Allow once", "kind": "allow_once" },
                    { "optionId": "acceptForSession", "name": "Allow for session", "kind": "allow_always" },
                    { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
                ]
            }))
        }
        "item/permissions/requestApproval" => {
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Additional runtime permissions requested");
            let cwd = params
                .get("cwd")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let perms_summary = params
                .get("permissions")
                .filter(|v| !v.is_null())
                .and_then(|v| serde_json::to_string(v).ok())
                .map(|s| s.chars().take(240).collect::<String>());
            let mut details = vec![reason.to_owned()];
            if let Some(perms) = perms_summary {
                details.push(format!("permissions: {perms}"));
            }
            if let Some(dir) = cwd {
                details.push(format!("cwd: {dir}"));
            }
            Some(json!({
                "title": "Approve elevated permissions",
                "detail": details.join(" · "),
                "options": [
                    { "optionId": "turn", "name": "Allow this turn", "kind": "allow_once" },
                    { "optionId": "session", "name": "Allow this session", "kind": "allow_always" },
                    { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
                ]
            }))
        }
        "mcpServer/elicitation/request" => {
            let server = params
                .get("serverName")
                .and_then(Value::as_str)
                .unwrap_or("MCP server");
            let mode = params.get("mode").and_then(Value::as_str).unwrap_or("form");
            let msg = params
                .get("title")
                .or_else(|| params.get("message"))
                .or_else(|| params.get("description"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("MCP tool requires interactive confirmation");
            if mode == "url" {
                let target_url = params
                    .get("url")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())?;
                return Some(json!({
                    "title": format!("Confirm external URL ({server})"),
                    "detail": format!("{msg} · Open URL: {target_url}"),
                    "options": [
                        { "optionId": "accept", "name": "I opened URL & Allow", "kind": "allow_once" },
                        { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
                    ]
                }));
            }
            // Binary Allow/Decline cards cannot supply form inputs; decline schemas that request fields.
            let requests_form_fields = params
                .get("requestedSchema")
                .and_then(Value::as_object)
                .is_some_and(|schema| {
                    schema
                        .get("required")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| !arr.is_empty())
                        || schema
                            .get("properties")
                            .and_then(Value::as_object)
                            .is_some_and(|props| !props.is_empty())
                });
            if requests_form_fields {
                return None;
            }
            Some(json!({
                "title": format!("Approve MCP action ({server})"),
                "detail": msg,
                "options": [
                    { "optionId": "accept", "name": "Allow", "kind": "allow_once" },
                    { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
                ]
            }))
        }
        _ => None,
    }
}

fn format_codex_approval_reply(
    id: &Value,
    method: &str,
    params: &Value,
    selected_option: Option<&str>,
) -> Value {
    match method {
        "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
            let decision = match selected_option {
                Some("accept") => "accept",
                Some("acceptForSession") => "acceptForSession",
                _ => "decline",
            };
            json!({ "id": id, "result": { "decision": decision } })
        }
        "item/permissions/requestApproval" => match selected_option {
            Some("turn") => json!({
                "id": id,
                "result": {
                    "permissions": params.get("permissions").cloned().unwrap_or_else(|| json!({})),
                    "scope": "turn"
                }
            }),
            Some("session") => json!({
                "id": id,
                "result": {
                    "permissions": params.get("permissions").cloned().unwrap_or_else(|| json!({})),
                    "scope": "session"
                }
            }),
            _ => json!({
                "id": id,
                "result": { "permissions": {}, "scope": "turn" }
            }),
        },
        "mcpServer/elicitation/request" => match selected_option {
            Some("accept") => {
                let is_url = params.get("mode").and_then(Value::as_str) == Some("url");
                json!({
                    "id": id,
                    "result": {
                        "action": "accept",
                        "content": if is_url { Value::Null } else { json!({}) },
                        "_meta": Value::Null
                    }
                })
            }
            _ => json!({
                "id": id,
                "result": { "action": "decline", "content": Value::Null, "_meta": Value::Null }
            }),
        },
        _ => {
            json!({ "id": id, "error": { "code": -32601, "message": "Interactive requests are unavailable" } })
        }
    }
}

async fn receive(process: &mut AcpProcess) -> Result<Value, ServerError> {
    let mut line = String::new();
    if process
        .stdout
        .read_line(&mut line)
        .await
        .map_err(|_| invalid_response())?
        == 0
    {
        return Err(invalid_response());
    }
    let value: Value = serde_json::from_str(&line)?;
    handle_approval(process, &value, None, None, None).await?;
    Ok(value)
}

async fn handle_approval(
    process: &mut AcpProcess,
    value: &Value,
    sink: Option<DeltaSink<'_>>,
    open_tools: Option<&Arc<std::sync::atomic::AtomicUsize>>,
    progress: Option<&Arc<tokio::sync::Notify>>,
) -> Result<(), ServerError> {
    if let (Some(id), Some(method)) = (value.get("id"), value["method"].as_str()) {
        let params = value.get("params").unwrap_or(&Value::Null);
        let reply = if let (Some(delta_sink), Some(approval_req)) =
            (sink, build_codex_approval_request(method, params))
        {
            if let Some(open) = open_tools {
                open.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if let Some(p) = progress {
                p.notify_one();
            }
            let outcome =
                run_approvals::request_acp_permission(delta_sink, &approval_req, None).await;
            if let Some(open) = open_tools {
                let _ = open.fetch_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                );
            }
            if let Some(p) = progress {
                p.notify_one();
            }
            let selected = outcome.ok().flatten().and_then(|v| {
                (v.get("outcome").and_then(Value::as_str) == Some("selected"))
                    .then(|| v.get("optionId").and_then(Value::as_str).map(str::to_owned))
                    .flatten()
            });
            format_codex_approval_reply(id, method, params, selected.as_deref())
        } else {
            format_codex_approval_reply(id, method, params, None)
        };
        send(process, reply).await?;
    }
    Ok(())
}

async fn initialize(entry: &cuemesh_manifest::Entrypoint) -> Result<AcpProcess, ServerError> {
    let mut process = spawn_agent_process(entry, None, None, None, None, None).await?;
    exchange(
        &mut process,
        1,
        "initialize",
        json!({
            "clientInfo":{"name":"cuemesh","title":"CueMesh","version":env!("CARGO_PKG_VERSION")}
        }),
    )
    .await?;
    send(&mut process, json!({"method":"initialized"})).await?;
    Ok(process)
}

#[derive(Serialize, Deserialize)]
pub(super) struct Selection {
    model: String,
    effort: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
    model: String,
    display_name: String,
    is_default: bool,
    hidden: bool,
    default_reasoning_effort: String,
    supported_reasoning_efforts: Vec<Effort>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Effort {
    reasoning_effort: String,
}

#[derive(Clone, Default)]
pub(super) struct Catalogs(Arc<Mutex<HashMap<CatalogKey, Arc<CatalogSlot>>>>);

#[derive(Eq, Hash, PartialEq)]
struct CatalogKey {
    command: Option<Vec<String>>,
    cwd: Option<String>,
    codex_home: Option<String>,
}

#[derive(Default)]
struct CatalogSlot {
    snapshot: RwLock<CatalogSnapshot>,
    loading: Arc<Mutex<()>>,
}

#[derive(Default)]
struct CatalogSnapshot {
    models: Option<(Instant, Arc<Vec<Model>>)>,
    retry_at: Option<Instant>,
}

impl Catalogs {
    async fn models(
        &self,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<Arc<Vec<Model>>, ServerError> {
        // Each service process has one execution environment. A command or cwd
        // change creates a new scope; login status and session choices are stored separately.
        let key = CatalogKey {
            command: entry.command.clone(),
            cwd: entrypoint_cwd(entry),
            codex_home: entry
                .extra
                .get("codex_home")
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        let slot = self.0.lock().await.entry(key).or_default().clone();
        {
            let cached = slot.snapshot.read().await;
            if let Some((loaded, models)) = &cached.models {
                if loaded.elapsed() < Duration::from_secs(60) {
                    return Ok(models.clone());
                }
                if loaded.elapsed() < Duration::from_secs(300) {
                    if cached.retry_at.is_none_or(|retry| retry <= Instant::now()) {
                        if let Ok(loading) = slot.loading.clone().try_lock_owned() {
                            let slot = slot.clone();
                            let entry = entry.clone();
                            tokio::spawn(async move {
                                let _loading = loading;
                                let _ = slot.refresh(&entry).await;
                            });
                        }
                    }
                    return Ok(models.clone());
                }
            }
        }
        let _loading = slot.loading.lock().await;
        {
            let cached = slot.snapshot.read().await;
            if let Some((loaded, models)) = &cached.models {
                if loaded.elapsed() < Duration::from_secs(60) {
                    return Ok(models.clone());
                }
            }
            if cached.retry_at.is_some_and(|retry| retry > Instant::now()) {
                return Err(ServerError::InvalidRequest(
                    "Codex model catalog is temporarily unavailable".into(),
                ));
            }
        }
        slot.refresh(entry).await
    }
}

impl CatalogSlot {
    async fn refresh(
        &self,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<Arc<Vec<Model>>, ServerError> {
        let result = timeout(Duration::from_secs(15), catalog(entry))
            .await
            .map_err(|_| ServerError::InvalidRequest("Codex model catalog timed out".into()))
            .and_then(|result| result);
        let mut cached = self.snapshot.write().await;
        match result {
            Ok(models) => {
                let models = Arc::new(models);
                cached.models = Some((Instant::now(), models.clone()));
                cached.retry_at = None;
                Ok(models)
            }
            Err(error) => {
                cached.retry_at = Some(Instant::now() + Duration::from_secs(5));
                Err(error)
            }
        }
    }
}

fn codex_models_cache_fallback() -> Vec<Model> {
    let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    let Some(path) = std::env::var_os(home).map(|p| {
        std::path::PathBuf::from(p)
            .join(".codex")
            .join("models_cache.json")
    }) else {
        return Vec::new();
    };
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
        return Vec::new();
    };
    let Some(arr) = parsed.get("models").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (idx, item) in arr.iter().enumerate() {
        let vis = item
            .get("visibility")
            .and_then(Value::as_str)
            .unwrap_or("list");
        if vis == "hide" {
            continue;
        }
        let Some(slug) = item.get("slug").and_then(Value::as_str) else {
            continue;
        };
        let display = item
            .get("display_name")
            .and_then(Value::as_str)
            .unwrap_or(slug)
            .to_string();
        let default_effort = item
            .get("default_reasoning_level")
            .and_then(Value::as_str)
            .unwrap_or("medium")
            .to_string();
        let efforts = item
            .get("supported_reasoning_levels")
            .and_then(Value::as_array)
            .map(|levels| {
                levels
                    .iter()
                    .filter_map(|lv| {
                        lv.get("effort")
                            .and_then(Value::as_str)
                            .or_else(|| lv.as_str())
                            .map(|s| Effort {
                                reasoning_effort: s.to_string(),
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| {
                vec![
                    Effort {
                        reasoning_effort: "low".into(),
                    },
                    Effort {
                        reasoning_effort: "medium".into(),
                    },
                    Effort {
                        reasoning_effort: "high".into(),
                    },
                ]
            });
        out.push(Model {
            model: slug.to_string(),
            display_name: display,
            is_default: idx == 0,
            hidden: false,
            default_reasoning_effort: default_effort,
            supported_reasoning_efforts: efforts,
        });
    }
    out
}

async fn catalog(entry: &cuemesh_manifest::Entrypoint) -> Result<Vec<Model>, ServerError> {
    let live = async {
        let mut process = initialize(entry).await?;
        let mut models = Vec::new();
        let mut cursor = Value::Null;
        for id in 2..=21 {
            let page = exchange(
                &mut process,
                id,
                "model/list",
                json!({"cursor":cursor,"includeHidden":false}),
            )
            .await?;
            models.extend(
                serde_json::from_value::<Vec<Model>>(page["data"].clone())?
                    .into_iter()
                    .filter(|model| !model.hidden),
            );
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                return Ok::<Vec<Model>, ServerError>(models);
            }
        }
        Err(ServerError::InvalidRequest(
            "Codex model catalog exceeded the page limit".into(),
        ))
    }
    .await;

    match live {
        Ok(models) if !models.is_empty() => Ok(models),
        Err(err) => {
            let fallback = codex_models_cache_fallback();
            if !fallback.is_empty() {
                Ok(fallback)
            } else {
                Err(err)
            }
        }
        Ok(_) => Ok(codex_models_cache_fallback()),
    }
}

impl Model {
    fn supports(&self, value: &str) -> bool {
        self.supported_reasoning_efforts
            .iter()
            .any(|effort| effort.reasoning_effort == value)
    }

    fn default_effort(&self) -> Option<String> {
        self.supports(&self.default_reasoning_effort)
            .then(|| self.default_reasoning_effort.clone())
    }
}

pub(super) async fn selection(
    state: &AppState,
    id: &str,
) -> Result<(i64, Option<Selection>), ServerError> {
    let (revision, stored) = state.store.settings(&format!("session:{id}:codex")).await?;
    let selection = serde_json::from_value(stored["selection"].clone())?;
    Ok((revision, selection))
}

pub(super) async fn session_options(
    state: &AppState,
    id: &str,
    entry: &cuemesh_manifest::Entrypoint,
    update: Option<&SetAcpOption>,
) -> Result<Value, ServerError> {
    let models = state.codex_catalogs.models(entry).await?;
    let (revision, previous) = selection(state, id).await?;
    let previous = previous.as_ref();
    let default = models.iter().find(|model| model.is_default);
    let target = match update {
        Some(option) if option.config_id == "model" => {
            models.iter().find(|model| model.model == option.value)
        }
        _ => match previous {
            Some(selection) => models.iter().find(|model| model.model == selection.model),
            None => default,
        },
    };
    let model = target.ok_or_else(|| {
        ServerError::InvalidRequest("Codex did not advertise the selected or default model".into())
    })?;
    let effort = match update {
        Some(option) if option.config_id == "thought_level" && model.supports(&option.value) => {
            Some(option.value.clone())
        }
        Some(option) if option.config_id != "model" => {
            return Err(ServerError::InvalidRequest(
                "Codex option is unsupported for this model".into(),
            ))
        }
        _ => previous
            .and_then(|selection| selection.effort.clone())
            .filter(|effort| model.supports(effort))
            .or_else(|| model.default_effort()),
    };
    let mut projected = vec![json!({
        "id":"model", "category":"model", "type":"select", "name":"Model", "currentValue":model.model,
        "options":models.iter().map(|model| json!({"value":model.model,"name":model.display_name})).collect::<Vec<_>>()
    })];
    if !model.supported_reasoning_efforts.is_empty() {
        projected.push(json!({
            "id":"thought_level", "category":"thought_level", "type":"select", "name":"Reasoning effort",
            "currentValue":effort, "options":model.supported_reasoning_efforts.iter().map(|effort|
                json!({"value":effort.reasoning_effort,"name":effort.reasoning_effort})).collect::<Vec<_>>()
        }));
    }
    if update.is_some() {
        let selected = Selection {
            model: model.model.clone(),
            effort,
        };
        state
            .store
            .merge_settings(
                &format!("session:{id}:codex"),
                revision,
                json!({"selection": selected}),
            )
            .await?;
    }
    Ok(json!({"configOptions":projected}))
}

#[cfg(test)]
mod warm_steer_tests {
    use super::*;

    #[tokio::test]
    async fn failed_lane_and_fresh_session_have_different_eviction_scopes() {
        let pool = WarmSessions::default();
        let peer = serde_json::from_value(json!({
            "command": ["node", "-e", "process.stdin.resume()"]
        }))
        .unwrap();
        for (account, session, lane) in [
            ("a", "s", "s"),
            ("a", "s", "lane:1:s:worker"),
            ("a", "s", "lane:1:s:failed"),
            ("b", "s", "lane:1:s:worker"),
            ("a", "s2", "s2"),
        ] {
            let process = spawn_agent_process(&peer, None, None, None, None, None)
                .await
                .unwrap();
            pool.0.lock().await.insert(
                WarmLane::new(account, session, lane),
                WarmCodexEntry {
                    process,
                    thread_id: "thread".into(),
                    thread_model: Value::Null,
                    thread_effort: Value::Null,
                    thread_cwd: Value::Null,
                    thread_sandbox: Value::Null,
                    thread_approval: Value::Null,
                    contract_hash: "contract".into(),
                    next_rpc_id: 4,
                    last_used: Instant::now(),
                },
            );
        }
        pool.close_lane("a", "s", "lane:1:s:failed").await;
        {
            let remaining = pool.0.lock().await;
            assert_eq!(remaining.len(), 4);
            assert!(!remaining.contains_key(&WarmLane::new("a", "s", "lane:1:s:failed")));
        }
        pool.close_session("a", "s").await;
        {
            let remaining = pool.0.lock().await;
            assert_eq!(remaining.len(), 2);
            assert!(remaining.contains_key(&WarmLane::new("b", "s", "lane:1:s:worker")));
            assert!(remaining.contains_key(&WarmLane::new("a", "s2", "s2")));
        }
        pool.close_all().await;
    }
}

#[cfg(test)]
mod turn_tests {
    use super::*;

    #[test]
    fn a_turn_is_bounded_by_silence_not_by_wall_clock() {
        let (idle, absolute) = turn_timeouts_from(120_000, 1_800_000, |_| None);
        assert_eq!(idle, Duration::from_secs(120));
        assert_eq!(absolute, Duration::from_secs(1_800));
        // 30 minutes of tool work is no longer fatal; three minutes of silence is.
        assert!(absolute > Duration::from_secs(180));
    }

    #[test]
    fn an_open_tool_call_may_stay_silent_longer_than_the_turn() {
        let idle = Duration::from_secs(120);
        let absolute = Duration::from_secs(1_800);
        let tool_idle = tool_silence_limit(idle, absolute, |_| None);
        // The calls that failed in the field ran 169.7s and 185.5s without a frame.
        assert!(tool_idle > Duration::from_secs(186));
        assert_eq!(silence_limit(1, idle, tool_idle), tool_idle);
        assert_eq!(silence_limit(0, idle, tool_idle), idle);

        // The tool limit never drops below the turn's own silence limit and never
        // outlives the absolute limit.
        let low =
            |name: &str| (name == "CUEMESH_CODEX_TOOL_IDLE_TIMEOUT_MS").then(|| "1000".to_string());
        assert_eq!(tool_silence_limit(idle, absolute, low), idle);
        let high = |name: &str| {
            (name == "CUEMESH_CODEX_TOOL_IDLE_TIMEOUT_MS").then(|| "99999999".to_string())
        };
        assert_eq!(tool_silence_limit(idle, absolute, high), absolute);
    }

    #[tokio::test]
    async fn the_watchdog_waits_out_an_open_call_and_still_catches_a_silent_turn() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let idle = Duration::from_millis(60);
        let tool_idle = Duration::from_millis(600);
        let progress = Arc::new(tokio::sync::Notify::new());
        let open = Arc::new(AtomicUsize::new(1));

        // An open call silent for 4x the turn limit is not a timeout.
        let watch = silence_watch(progress.clone(), open.clone(), idle, tool_idle);
        tokio::pin!(watch);
        assert!(tokio::time::timeout(idle * 4, &mut watch).await.is_err());

        // When it completes the frame wakes the watchdog and the short limit returns.
        open.store(0, Ordering::SeqCst);
        progress.notify_one();
        let started = std::time::Instant::now();
        let error = tokio::time::timeout(tool_idle, &mut watch)
            .await
            .expect("a silent turn must still time out");
        assert!(started.elapsed() < tool_idle);
        assert!(error.to_string().contains("Codex turn produced no output"));

        // An open call that stays silent past its own limit still fails, and says so.
        open.store(1, Ordering::SeqCst);
        let error = silence_watch(progress, open, idle, Duration::from_millis(150)).await;
        assert!(error
            .to_string()
            .contains("Codex tool call produced no output"));
    }

    #[test]
    fn operators_can_raise_both_limits_without_invalidating_one_another() {
        let (idle, absolute) = turn_timeouts_from(120_000, 1_800_000, |name| match name {
            "CUEMESH_CODEX_IDLE_TIMEOUT_MS" => Some("300000".into()),
            "CUEMESH_CODEX_TIMEOUT_MS" => Some("7200000".into()),
            _ => None,
        });
        assert_eq!(
            (idle, absolute),
            (Duration::from_secs(300), Duration::from_secs(7200))
        );

        // A silence limit above the absolute limit is clamped instead of never firing.
        let (idle, absolute) = turn_timeouts_from(120_000, 1_800_000, |name| match name {
            "CUEMESH_CODEX_IDLE_TIMEOUT_MS" => Some("999999999".into()),
            "CUEMESH_CODEX_TIMEOUT_MS" => Some("60000".into()),
            _ => None,
        });
        assert_eq!(
            (idle, absolute),
            (Duration::from_secs(60), Duration::from_secs(60))
        );

        // Garbage and zero fall back to the defaults rather than disabling the guard.
        let (idle, absolute) = turn_timeouts_from(120_000, 1_800_000, |name| match name {
            "CUEMESH_CODEX_IDLE_TIMEOUT_MS" => Some("0".into()),
            "CUEMESH_CODEX_TIMEOUT_MS" => Some("soon".into()),
            _ => None,
        });
        assert_eq!(
            (idle, absolute),
            (Duration::from_secs(120), Duration::from_secs(1_800))
        );
    }
}

#[cfg(test)]
mod image_tests {
    use super::*;

    #[tokio::test]
    async fn rejected_native_input_preserves_preflight_retry() {
        let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let session = new_session("test-agent");
        store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id":"native-input", "agent_id":"test-agent", "session_id":session.id,
            "source":"fixture", "kind":"prompt", "prompt":"test", "status":"queued", "attempts":0,
            "max_attempts":2, "run_after":at, "created_at":at, "updated_at":at
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        let mut claim = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = conversations::message_record(&session.id, "user", "test");
        assert!(store.prepare_prompt_attempt(&claim, &user).await.unwrap());
        let entry = serde_json::from_value(json!({"command":["unused-codex-test"]})).unwrap();
        let approvals = run_approvals::PendingRunApprovals::default();
        let error = prompt(
            None,
            None,
            &entry,
            None,
            &[],
            &json!([{"type":"unsupported"}]),
            DeltaSink {
                store: &store,
                task: &claim,
                approvals: &approvals,
                media: None,
                privacy: &crate::stream_privacy::Stream::default(),
                receipts: None,
            },
            &user,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("requires text"));
        claim.status = "retry_wait".into();
        claim.updated_at = now();
        claim.last_error = Some(error.to_string());
        store.finish_claimed_task(&claim, None, None).await.unwrap();
        assert_eq!(
            store.get_task(&claim.id).await.unwrap().unwrap().status,
            "retry_wait"
        );
        assert!(!store
            .event_page(&session.id, Some(&claim.id), -1)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "prompt.started"));
    }

    #[test]
    fn turn_input_wraps_validated_images_without_paths_or_external_urls() {
        let blocks = json!([
            {"type":"text","text":"reference"},
            {"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}
        ]);
        let input = turn_input(&blocks).unwrap();
        assert_eq!(
            input[0],
            json!({"type":"text","text":"reference","text_elements":[]})
        );
        assert_eq!(
            input[1],
            json!({"type":"image","url":"data:image/png;base64,iVBORw0KGgo="})
        );
        for invalid in [
            json!({"type":"localImage","path":"C:/private.png"}),
            json!({"type":"image","url":"https://example.org/image.png"}),
            json!({"type":"image","mimeType":"image/jpeg","data":"iVBORw0KGgo="}),
            json!({"type":"image","mimeType":"image/png","data":"invalid"}),
        ] {
            assert!(turn_input(&json!([invalid])).is_err());
        }
    }

    #[test]
    fn explicit_run_options_override_stale_session_codex_selection() {
        let stale = Selection {
            model: "provider-a/stale-model".into(),
            effort: Some("ultra".into()),
        };
        let explicit = run_options::RunOptions {
            model: Some("provider-b/active-model".into()),
            effort: Some("medium".into()),
            tier: None,
            permission_mode: None,
            skill_ids: None,
            ignore_rate_limit_hold: None,
        };
        let (model, effort, enforce_sel_model, enforce_sel_effort) =
            resolve_effective_model_and_effort(Some(&stale), Some(&explicit), None);
        assert_eq!(model, Some("provider-b/active-model"));
        assert_eq!(effort, Some("medium"));
        assert!(!enforce_sel_model);
        assert!(!enforce_sel_effort);

        // When run_opts uses "default"/"auto", fall back to the saved session selection.
        let fallback = run_options::RunOptions {
            model: Some("default".into()),
            effort: None,
            tier: None,
            permission_mode: None,
            skill_ids: None,
            ignore_rate_limit_hold: None,
        };
        let (model, effort, enforce_sel_model, enforce_sel_effort) =
            resolve_effective_model_and_effort(
                Some(&stale),
                Some(&fallback),
                Some("agent/default"),
            );
        assert_eq!(model, Some("provider-a/stale-model"));
        assert_eq!(effort, Some("ultra"));
        assert!(enforce_sel_model);
        assert!(enforce_sel_effort);

        // When both run_opts and selection are absent, fall back to agent_default_model.
        let (model, effort, enforce_sel_model, enforce_sel_effort) =
            resolve_effective_model_and_effort(None, None, Some("agent/default"));
        assert_eq!(model, Some("agent/default"));
        assert_eq!(effort, None);
        assert!(!enforce_sel_model);
        assert!(!enforce_sel_effort);
    }

    #[test]
    fn codex_cli_model_overrides_and_approval_bridges_format_valid_payloads() {
        let mut cmd = vec!["codex".into(), "app-server".into()];
        append_codex_cli_model_overrides(&mut cmd, Some("provider-x/model-1"), Some("high"));
        assert!(cmd.contains(&"-c".to_string()));
        assert!(cmd.contains(&r#"model="provider-x/model-1""#.to_string()));
        assert!(cmd.contains(&r#"model_reasoning_effort="high""#.to_string()));

        let req = build_codex_approval_request(
            "item/commandExecution/requestApproval",
            &json!({ "command": "Get-Volume", "reason": "Inspect disk volumes", "cwd": "/work" }),
        )
        .expect("command approval request");
        assert!(req["title"].as_str().unwrap().contains("Get-Volume"));
        assert_eq!(req["options"].as_array().unwrap().len(), 3);

        let reply = format_codex_approval_reply(
            &json!(7),
            "item/commandExecution/requestApproval",
            &json!({}),
            Some("acceptForSession"),
        );
        assert_eq!(reply["result"]["decision"], "acceptForSession");

        let mcp_reply = format_codex_approval_reply(
            &json!(8),
            "mcpServer/elicitation/request",
            &json!({ "mode": "form", "serverName": "dcc-cua" }),
            Some("accept"),
        );
        assert_eq!(mcp_reply["result"]["action"], "accept");

        let perm_req = build_codex_approval_request(
            "item/permissions/requestApproval",
            &json!({
                "reason": "Need access",
                "cwd": "/work",
                "permissions": { "fileSystem": { "write": true } }
            }),
        )
        .expect("permissions approval request");
        assert!(perm_req["detail"]
            .as_str()
            .unwrap()
            .contains("permissions:"));
        assert!(perm_req["detail"].as_str().unwrap().contains("fileSystem"));

        let url_req = build_codex_approval_request(
            "mcpServer/elicitation/request",
            &json!({
                "mode": "url",
                "serverName": "oauth-mcp",
                "message": "Sign in to continue",
                "url": "https://example.com/authorize"
            }),
        )
        .expect("url elicitation request");
        assert!(url_req["detail"]
            .as_str()
            .unwrap()
            .contains("https://example.com/authorize"));

        let form_with_fields = build_codex_approval_request(
            "mcpServer/elicitation/request",
            &json!({
                "mode": "form",
                "serverName": "custom-mcp",
                "message": "Enter token",
                "requestedSchema": {
                    "type": "object",
                    "required": ["confirmed"],
                    "properties": { "confirmed": { "type": "boolean" } }
                }
            }),
        );
        assert!(
            form_with_fields.is_none(),
            "form elicitation requiring fields must decline cleanly instead of sending empty content"
        );
    }

    #[test]
    fn thread_resume_params_preserve_defaults_and_reject_provider_mismatch() {
        let minimal = build_thread_resume_params("thr-ext-42", None, None, None, None, None, None);
        assert_eq!(minimal, json!({"threadId": "thr-ext-42"}));
        for omitted in [
            "cwd",
            "sandbox",
            "approvalPolicy",
            "developerInstructions",
            "model",
            "config",
        ] {
            assert!(
                minimal.get(omitted).is_none(),
                "unmodified '{omitted}' must not overwrite native thread defaults"
            );
        }

        let params = build_thread_resume_params(
            "thr-ext-42",
            Some("/repo"),
            Some("workspace-write"),
            Some("on-request"),
            Some("Use cuemesh_automation tools."),
            Some("gpt-5.4"),
            Some("high"),
        );
        assert_eq!(params["threadId"], "thr-ext-42");
        assert_eq!(params["cwd"], "/repo");
        assert_eq!(params["sandbox"], "workspace-write");
        assert_eq!(params["approvalPolicy"], "on-request");
        assert_eq!(
            params["developerInstructions"],
            "Use cuemesh_automation tools."
        );
        assert_eq!(params["model"], "gpt-5.4");
        assert_eq!(params["config"]["model_reasoning_effort"], "high");

        let mismatch = requested_codex_resume_id(Some(&json!({
            "external_resume": {
                "source": "claude-code",
                "external_id": "claude-uuid-1"
            }
        })))
        .unwrap_err();
        assert!(
            mismatch.to_string().contains("provider mismatch"),
            "expected explicit provider mismatch rejection, got {mismatch}"
        );
        let bound_claude = ExternalThreadBindingState {
            source: Some("claude-code".into()),
            thread_id: Some("claude-uuid-1".into()),
            reset_at: None,
            generation: 1,
        };
        let bound_mismatch = resolve_authorized_binding_for_provider(
            "codex",
            None,
            None,
            "2026-12-26T00:00:00Z",
            &bound_claude,
        )
        .unwrap_err();
        assert!(
            bound_mismatch.to_string().contains("provider mismatch"),
            "expected persisted binding mismatch rejection, got {bound_mismatch}"
        );
        assert!(validate_external_resume_id("codex", "-flag-id").is_err());

        // Warm pool reuse must match both contract hash and target thread id.
        assert!(WarmSessions::matches_request(
            "hash-a",
            "hash-a",
            "thr-ext-42",
            Some("thr-ext-42")
        ));
        assert!(!WarmSessions::matches_request(
            "hash-a",
            "hash-a",
            "thr-old-1",
            Some("thr-ext-42")
        ));
        assert!(WarmSessions::matches_request(
            "hash-a",
            "hash-a",
            "thr-ephemeral",
            None
        ));
        assert!(!WarmSessions::matches_request(
            "hash-a",
            "hash-b",
            "thr-ext-42",
            Some("thr-ext-42")
        ));
    }

    #[tokio::test]
    async fn external_codex_resume_enforces_owner_scope_and_persists_binding_across_cold_starts() {
        let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let session = new_session("codex-agent");
        store.upsert_session(&session).await.unwrap();

        // Ordinary sessions start without any external thread binding.
        assert_eq!(
            load_external_thread_binding(&store, &session.id)
                .await
                .unwrap(),
            None
        );

        // Authorized resume binding persists across warm eviction and clears on reset.
        let saved_gen = save_external_thread_binding(&store, &session.id, "thr-native-99")
            .await
            .unwrap();
        assert_eq!(saved_gen, 1);
        assert_eq!(
            load_external_thread_binding(&store, &session.id)
                .await
                .unwrap()
                .as_deref(),
            Some("thr-native-99")
        );
        let reset_gen = clear_external_thread_binding(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(reset_gen, 2);
        let cleared_state = load_external_thread_binding_state(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(cleared_state.thread_id, None);
        assert!(cleared_state.reset_at.is_some());

        // A queued continuation carrying the pre-reset binding_generation or pre-reset timestamp
        // must be fenced so it starts fresh instead of restoring the cleared external thread.
        assert_eq!(
            resolve_authorized_target_resume_id(
                Some("thr-native-99".into()),
                Some(saved_gen),
                "2026-01-01T00:00:00Z",
                &cleared_state,
            ),
            None
        );
        assert_eq!(
            resolve_authorized_target_resume_id(
                Some("thr-native-99".into()),
                None,
                "2020-01-01T00:00:00Z",
                &cleared_state,
            ),
            None
        );
        // A brand-new explicit resume submitted AFTER reset is still allowed.
        assert_eq!(
            resolve_authorized_target_resume_id(
                Some("thr-native-new".into()),
                None,
                "2099-01-01T00:00:00Z",
                &cleared_state,
            )
            .as_deref(),
            Some("thr-native-new")
        );

        // An isolated account attempting to resume an external Codex thread is forbidden.
        let at = now();
        let mut task: TaskRecord = serde_json::from_value(json!({
            "id": "isolated-resume",
            "agent_id": "codex-agent",
            "session_id": session.id,
            "source": "web",
            "kind": "prompt",
            "prompt": "hello",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at,
            "context": {
                "kind": "runtime",
                "app": "codex",
                "external_resume": {
                    "source": "codex",
                    "external_id": "thr-owner-secret"
                }
            }
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        task = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = conversations::message_record(&session.id, "user", "hello");
        assert!(store.prepare_prompt_attempt(&task, &user).await.unwrap());
        let entry = serde_json::from_value(json!({"command": ["unused-codex-test"]})).unwrap();
        let approvals = run_approvals::PendingRunApprovals::default();
        let pool = WarmSessions::default();
        let err = prompt(
            None,
            None,
            &entry,
            Some("developer guidance"),
            &[],
            &json!([{"type": "text", "text": "hello"}]),
            DeltaSink {
                store: &store,
                task: &task,
                approvals: &approvals,
                media: None,
                privacy: &crate::stream_privacy::Stream::default(),
                receipts: None,
            },
            &user,
            Some((&pool, "work")),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ServerError::Forbidden),
            "expected Forbidden for isolated account external resume, got {err:?}"
        );
    }

    fn resolve_test_python() -> String {
        for candidate in ["python3", "python"] {
            if std::process::Command::new(candidate)
                .arg("--version")
                .output()
                .is_ok_and(|out| out.status.success())
            {
                return candidate.to_owned();
            }
        }
        panic!("python3 or python is required for mock codex app-server tests");
    }

    #[test]
    fn resume_cwd_override_omits_default_and_source_project_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let default_ws = dir.path().join("default-ws");
        let project_dir = dir.path().join("project-a");
        let override_dir = dir.path().join("worktree-b");
        std::fs::create_dir_all(&default_ws).unwrap();
        std::fs::create_dir_all(&project_dir).unwrap();
        std::fs::create_dir_all(&override_dir).unwrap();

        let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "cwd": default_ws,
            "local_runtime_default": true
        }))
        .unwrap();
        let at = now();
        let make_task = |exec_dir: Option<&std::path::Path>,
                         source_dir: Option<&std::path::Path>| {
            let mut value = json!({
                "id": "resume-cwd-task",
                "agent_id": "codex",
                "session_id": "sess-1",
                "source": "web",
                "kind": "prompt",
                "prompt": "hi",
                "status": "queued",
                "attempts": 0,
                "max_attempts": 1,
                "run_after": at,
                "created_at": at,
                "updated_at": at,
            });
            if let Some(d) = exec_dir {
                value["execution_dir"] = json!(d);
            }
            if let Some(s) = source_dir {
                value["context"] = json!({
                    "kind": "runtime",
                    "app": "codex",
                    "external_resume": {
                        "source": "codex",
                        "external_id": "thr-1",
                        "project_dir": s
                    }
                });
            }
            serde_json::from_value::<TaskRecord>(value).unwrap()
        };

        assert_eq!(resume_cwd_override(&entry, &make_task(None, None)), None);
        assert_eq!(
            resume_cwd_override(&entry, &make_task(Some(&default_ws), None)),
            None
        );
        assert_eq!(
            resume_cwd_override(&entry, &make_task(Some(&project_dir), Some(&project_dir))),
            None
        );
        assert_eq!(
            resume_cwd_override(&entry, &make_task(Some(&override_dir), Some(&project_dir))),
            Some(override_dir.to_string_lossy().into_owned())
        );
    }

    #[tokio::test]
    async fn codex_prompt_omits_default_entrypoint_cwd_and_rejects_mismatched_resume_thread_id() {
        let dir = tempfile::tempdir().unwrap();
        let default_ws = dir.path().join("default-ws");
        std::fs::create_dir_all(&default_ws).unwrap();
        let capture = dir.path().join("resume_params.json");
        let script = dir.path().join("mock_codex.py");
        std::fs::write(
            &script,
            r#"import json, os, sys
capture = os.environ["MOCK_CAPTURE"]
return_tid = os.environ.get("MOCK_RETURN_TID", "thr-ext-1")
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize":
        print(json.dumps({"id": rid, "result": {"userAgent": "mock-codex"}}), flush=True)
    elif method == "thread/resume":
        with open(capture, "w", encoding="utf-8") as fh:
            json.dump(msg.get("params", {}), fh)
        print(json.dumps({
            "id": rid,
            "result": {
                "thread": {"id": return_tid},
                "model": "gpt-5.4",
                "reasoningEffort": "medium",
                "cwd": "/native/repo",
                "sandbox": {"type": "readOnly"},
                "approvalPolicy": "never"
            }
        }), flush=True)
    elif method == "turn/start":
        tid = msg["params"]["threadId"]
        print(json.dumps({"id": rid, "result": {"turn": {"id": "turn-1"}}}), flush=True)
        print(json.dumps({
            "method": "item/agentMessage/delta",
            "params": {"threadId": tid, "turnId": "turn-1", "delta": "resumed ok"}
        }), flush=True)
        print(json.dumps({
            "method": "turn/completed",
            "params": {"threadId": tid, "turn": {"id": "turn-1", "status": "completed"}}
        }), flush=True)
        break
"#,
        )
        .unwrap();

        let python = resolve_test_python();
        let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let approvals = run_approvals::PendingRunApprovals::default();
        let pool = WarmSessions::default();

        // 1. Default auto-discovered entrypoint cwd copied into task.execution_dir must be omitted
        //    from `thread/resume` params so Codex preserves its native thread cwd.
        let session = new_session("codex-agent");
        store.upsert_session(&session).await.unwrap();
        let at = now();
        let mut task: TaskRecord = serde_json::from_value(json!({
            "id": "codex-resume-ok",
            "agent_id": "codex-agent",
            "session_id": session.id,
            "source": "web",
            "kind": "prompt",
            "prompt": "continue",
            "execution_dir": default_ws,
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at,
            "context": {
                "kind": "runtime",
                "app": "codex",
                "external_resume": {
                    "source": "codex",
                    "external_id": "thr-ext-1"
                }
            }
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        task = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = conversations::message_record(&session.id, "user", "continue");
        assert!(store.prepare_prompt_attempt(&task, &user).await.unwrap());
        let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": [python, script],
            "cwd": default_ws,
            "local_runtime_default": true,
            "env": {
                "MOCK_CAPTURE": capture,
                "MOCK_RETURN_TID": "thr-ext-1"
            }
        }))
        .unwrap();
        let output = prompt(
            None,
            None,
            &entry,
            None,
            &[],
            &json!([{"type": "text", "text": "continue"}]),
            DeltaSink {
                store: &store,
                task: &task,
                approvals: &approvals,
                media: None,
                privacy: &crate::stream_privacy::Stream::default(),
                receipts: None,
            },
            &user,
            Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
            None,
        )
        .await
        .unwrap();
        pool.close_all().await;
        assert_eq!(output, "resumed ok");
        let captured: Value =
            serde_json::from_str(&std::fs::read_to_string(&capture).unwrap()).unwrap();
        assert_eq!(captured["threadId"], "thr-ext-1");
        assert!(
            captured.get("cwd").is_none(),
            "default workspace cwd must not overwrite native thread cwd on thread/resume: {captured}"
        );

        // 2. A mismatched thread.id returned by `thread/resume` must be rejected.
        let session2 = new_session("codex-agent");
        store.upsert_session(&session2).await.unwrap();
        let mut task2: TaskRecord = serde_json::from_value(json!({
            "id": "codex-resume-mismatch",
            "agent_id": "codex-agent",
            "session_id": session2.id,
            "source": "web",
            "kind": "prompt",
            "prompt": "continue",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at,
            "context": {
                "kind": "runtime",
                "app": "codex",
                "external_resume": {
                    "source": "codex",
                    "external_id": "thr-expected"
                }
            }
        }))
        .unwrap();
        store.enqueue_task(&task2, None).await.unwrap();
        task2 = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user2 = conversations::message_record(&session2.id, "user", "continue");
        assert!(store.prepare_prompt_attempt(&task2, &user2).await.unwrap());
        let entry2: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": [python, script],
            "cwd": default_ws,
            "env": {
                "MOCK_CAPTURE": capture,
                "MOCK_RETURN_TID": "thr-wrong"
            }
        }))
        .unwrap();
        let err = prompt(
            None,
            None,
            &entry2,
            None,
            &[],
            &json!([{"type": "text", "text": "continue"}]),
            DeltaSink {
                store: &store,
                task: &task2,
                approvals: &approvals,
                media: None,
                privacy: &crate::stream_privacy::Stream::default(),
                receipts: None,
            },
            &user2,
            Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
            None,
        )
        .await
        .unwrap_err();
        pool.close_all().await;
        assert!(
            err.to_string().contains("unexpected thread_id"),
            "expected mismatched thread_id rejection, got {err}"
        );
    }

    #[tokio::test]
    async fn conditional_binding_save_skips_noop_and_blocks_stale_generation_after_reset() {
        let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let session = new_session("codex-agent");
        store.upsert_session(&session).await.unwrap();

        // Initial conditional save persists binding and increments generation from 0 -> 1.
        assert!(save_external_session_binding_if_generation(
            &store,
            &session.id,
            "claude-code",
            "claude-native-1",
            0,
        )
        .await
        .unwrap());
        let state_after_save = load_external_thread_binding_state(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(state_after_save.generation, 1);
        assert_eq!(state_after_save.source.as_deref(), Some("claude-code"));
        assert_eq!(
            state_after_save.thread_id.as_deref(),
            Some("claude-native-1")
        );

        // No-op refresh with matching (source, thread_id) and expected_gen skips write cleanly.
        assert!(!save_external_session_binding_if_generation(
            &store,
            &session.id,
            "claude-code",
            "claude-native-1",
            1,
        )
        .await
        .unwrap());
        let state_after_noop = load_external_thread_binding_state(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(state_after_noop.generation, 1);

        // Simulate concurrent Start Fresh reset advancing generation (1 -> 2) and setting reset_at.
        let reset_gen = clear_external_thread_binding(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(reset_gen, 2);

        // In-flight turn carrying pre-reset expected_gen=1 must NOT resurrect the cleared binding.
        assert!(!save_external_session_binding_if_generation(
            &store,
            &session.id,
            "claude-code",
            "claude-native-1",
            1,
        )
        .await
        .unwrap());
        let state_after_stale = load_external_thread_binding_state(&store, &session.id)
            .await
            .unwrap();
        assert_eq!(state_after_stale.generation, 2);
        assert_eq!(state_after_stale.thread_id, None);
        assert!(
            state_after_stale.reset_at.is_some(),
            "reset_at must stay intact when stale conditional save is skipped"
        );
    }
}
