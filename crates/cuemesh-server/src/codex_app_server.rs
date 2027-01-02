use super::*;

use super::session_runtime::SetAcpOption;
use super::turn_timeouts::{
    duration_from, turn_watchdog, TurnActivity, TurnLimits, DEFAULT_IDLE_LIMIT_MS,
    DEFAULT_TURN_LIMIT_MS,
};
use sha2::Digest;
use tokio::sync::RwLock;
use tokio::time::Instant;

#[cfg(test)]
mod gateway_guard_tests;
mod interrupt;
mod replies;
mod session_commands;
mod steering;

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
    command_consent: session_commands::Consent,
    thread_id: String,
    thread_model: Value,
    thread_effort: Value,
    thread_cwd: Value,
    thread_sandbox: Value,
    thread_approval: Value,
    contract_hash: String,
    next_rpc_id: u32,
    turns_on_thread: u32,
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

fn entry_env_codex_home(entry: &cuemesh_manifest::Entrypoint) -> Option<&str> {
    entry
        .extra
        .get("env")
        .and_then(Value::as_object)
        .and_then(|env| env.get("CODEX_HOME"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn entry_codex_home_field(entry: &cuemesh_manifest::Entrypoint) -> Option<&str> {
    entry
        .extra
        .get("codex_home")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn entry_codex_home(entry: &cuemesh_manifest::Entrypoint) -> Option<&str> {
    entry_env_codex_home(entry).or_else(|| entry_codex_home_field(entry))
}

/// Resolve the effective `.codex` home directory for an entrypoint and launch
/// scope. Isolated accounts always stay pinned to their account-scoped home and
/// never fall back to host `CODEX_HOME` or `~/.codex`.
fn resolve_codex_home_dir(
    entry: &cuemesh_manifest::Entrypoint,
    launch: &agent_env::Launch,
) -> Option<std::path::PathBuf> {
    if let Some(home) = &launch.home {
        return Some(home.home.join(".codex"));
    }
    entry_codex_home(entry)
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("CODEX_HOME")
                .filter(|v| !v.is_empty())
                .map(std::path::PathBuf::from)
        })
        .or_else(|| {
            let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            std::env::var_os(home).map(|p| std::path::PathBuf::from(p).join(".codex"))
        })
}

fn codex_home_config_fingerprint(entry: &cuemesh_manifest::Entrypoint) -> Option<String> {
    let home = entry_codex_home(entry)?;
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

const DEFAULT_VISUAL_THREAD_MAX_TURNS: u32 = 18;
const LEAN_PLANNER_BASE_INSTRUCTIONS: &str = "You are a low-latency desktop planner. Never invoke shell, files, code, or external tools. Follow the user's protocol strictly and output only the requested compact action line or JSON.";

fn planner_purpose(task: &TaskRecord) -> Option<&str> {
    task.context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/attrs/purpose"))
        .and_then(Value::as_str)
}

pub(super) fn is_lean_planner_task(task: &TaskRecord) -> bool {
    matches!(planner_purpose(task), Some("plan_only" | "classify"))
}

fn is_visual_plan_only_task(task: &TaskRecord) -> bool {
    planner_purpose(task) == Some("plan_only")
}

fn visual_thread_max_turns() -> u32 {
    std::env::var("CUEMESH_VISUAL_THREAD_MAX_TURNS")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(DEFAULT_VISUAL_THREAD_MAX_TURNS)
}

fn configured_codex_mcp_server_names(codex_home: Option<&std::path::Path>) -> Vec<String> {
    let home = codex_home.map(std::path::PathBuf::from).or_else(|| {
        std::env::var_os("CODEX_HOME")
            .filter(|v| !v.is_empty())
            .map(std::path::PathBuf::from)
            .or_else(|| {
                std::env::var_os("USERPROFILE")
                    .or_else(|| std::env::var_os("HOME"))
                    .map(|p| std::path::PathBuf::from(p).join(".codex"))
            })
    });
    let Some(home) = home else {
        return Vec::new();
    };
    let Ok(raw) = std::fs::read_to_string(home.join("config.toml")) else {
        return Vec::new();
    };
    let Ok(doc) = toml::from_str::<toml::Value>(&raw) else {
        return Vec::new();
    };
    doc.get("mcp_servers")
        .and_then(toml::Value::as_table)
        .map(|tbl| tbl.keys().cloned().collect())
        .unwrap_or_default()
}

fn append_codex_lean_planner_overrides_for_home(
    command: &mut Vec<String>,
    codex_home: Option<&std::path::Path>,
) {
    if !is_codex_app_server_command(command) {
        return;
    }
    for (prefix, kv) in [
        ("notify=", "notify=[]"),
        ("mcp_servers=", "mcp_servers={}"),
        ("plugins=", "plugins={}"),
        ("project_doc_max_bytes=", "project_doc_max_bytes=0"),
        ("features.hooks=", "features.hooks=false"),
        ("features.plugins=", "features.plugins=false"),
        ("features.apps=", "features.apps=false"),
    ] {
        let already_set = command
            .windows(2)
            .any(|pair| pair[0] == "-c" && pair[1].starts_with(prefix));
        if !already_set {
            command.push("-c".into());
            command.push(kv.into());
        }
    }
    for name in configured_codex_mcp_server_names(codex_home) {
        let key_segment = if name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            name
        } else {
            serde_json::to_string(&name).unwrap_or_else(|_| format!("\"{name}\""))
        };
        let prefix = format!("mcp_servers.{key_segment}.enabled=");
        let already_set = command
            .windows(2)
            .any(|pair| pair[0] == "-c" && pair[1].starts_with(&prefix));
        if !already_set {
            command.push("-c".into());
            command.push(format!("{prefix}false"));
        }
    }
}

#[cfg(test)]
fn append_codex_lean_planner_overrides(command: &mut Vec<String>) {
    append_codex_lean_planner_overrides_for_home(command, None);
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

fn build_thread_config(effective_effort: Option<&str>, strict_scoped: bool) -> Option<Value> {
    let mut cfg = serde_json::Map::new();
    if let Some(effort) = effective_effort {
        cfg.insert("model_reasoning_effort".into(), json!(effort));
    }
    if strict_scoped {
        cfg.insert(
            "sandbox_workspace_write".into(),
            json!({
                "network_access": false,
                "exclude_tmpdir_env_var": true,
                "exclude_slash_tmp": true,
            }),
        );
    }
    (!cfg.is_empty()).then_some(Value::Object(cfg))
}

fn scoped_sandbox_policy_value(sandbox_mode: &str) -> Option<Value> {
    match sandbox_mode {
        "read-only" => Some(json!({
            "type": "readOnly",
            "networkAccess": false,
        })),
        "workspace-write" => Some(json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true,
        })),
        _ => None,
    }
}

fn build_thread_resume_params(
    resume_id: &str,
    explicit_cwd: Option<&str>,
    explicit_sandbox: Option<&str>,
    explicit_approval_policy: Option<&str>,
    instructions: Option<&str>,
    effective_model: Option<&str>,
    effective_effort: Option<&str>,
    strict_scoped: bool,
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
    if let Some(cfg) = build_thread_config(effective_effort, strict_scoped) {
        resume_params["config"] = cfg;
    }
    resume_params
}

/// Only saved, interactive chat policy can share a native grant. Other
/// sources and turn overrides use their own transport and reuse key.
pub(super) fn session_approvals(
    task: &TaskRecord,
    plan: &runtime_policy::EffectivePolicyPlan,
) -> bool {
    run_approvals::interactive::interactive_chat(task)
        && !plan.is_resume
        && plan.revision.is_some()
        && plan.explicit_approval_policy
        && plan.expected_approval_policy.as_deref() == Some("on-request")
        && matches!(
            plan.expected_sandbox.as_deref(),
            Some("workspace-write" | "read-only")
        )
        && WarmSessions::keep_enabled()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prompt<'a>(
    runtime: &agent_env::Launch,
    selection: Option<&Selection>,
    agent_default_model: Option<&str>,
    launch: impl Into<plugins::Launch<'a>>,
    instructions: Option<&str>,
    mcp_config_args: &[String],
    blocks: &Value,
    sink: DeltaSink<'_>,
    user: &MessageRecord,
    warm: Option<(&WarmSessions, &str)>,
    pre_resolved_policy: Option<runtime_policy::EffectivePolicyPlan>,
    host: Option<(&AppState, Option<automation_mcp::native_turn::NativeTurn>)>,
) -> Result<String, ServerError> {
    let (host, mut native) = match host {
        Some((state, tools)) => (Some(state), tools),
        None => (None, None),
    };
    let launch = launch.into();
    let entry = launch.entry;
    let input = turn_input(blocks)?;
    let run_opts = sink
        .task
        .options_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<run_options::RunOptions>(raw).ok());
    let (effective_cwd, explicit_resume_cwd) = if let Some(home) = &runtime.home {
        let cwd = home.runtime_cwd(sink.task.execution_dir.as_deref().unwrap_or("."))?;
        (Some(cwd.clone()), Some(cwd))
    } else {
        let cwd = match &sink.task.execution_dir {
            Some(dir) if std::path::Path::new(dir).is_dir() => Some(dir.clone()),
            Some(_) => {
                return Err(ServerError::Conflict(
                    "Bound Codex directory is unavailable".into(),
                ))
            }
            None => entrypoint_cwd(entry),
        };
        (cwd, resume_cwd_override(entry, sink.task))
    };
    // A live model can advertise no effort control. In that case an effort
    // saved for a different session model must not leak into its turn.
    let live_override =
        sink.task.source == "live" && run_opts.as_ref().is_some_and(|opts| opts.model.is_some());
    let (effective_model, effective_effort, enforce_selection_model, enforce_selection_effort) =
        resolve_effective_model_and_effort(
            selection.filter(|_| !live_override),
            run_opts.as_ref(),
            agent_default_model,
        );

    let mut effective_entry = entry.clone();
    let dcc = dcc_route::codex_connection(
        host,
        sink.task,
        &mut effective_entry,
        !mcp_config_args.is_empty(),
    )
    .await?;
    let lean_planner =
        is_lean_planner_task(sink.task) && dcc.is_none() && mcp_config_args.is_empty();
    let visual_plan_only = is_visual_plan_only_task(sink.task) && dcc.is_none();
    let lean_codex_home = lean_planner
        .then(|| resolve_codex_home_dir(&effective_entry, runtime))
        .flatten();
    if let Some(command) = effective_entry.command.as_mut() {
        if !mcp_config_args.is_empty() {
            command.extend(mcp_config_args.iter().cloned());
        }
        if lean_planner {
            append_codex_lean_planner_overrides_for_home(command, lean_codex_home.as_deref());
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
    let isolated = task_workspace::verify_native_workspace(
        sink.store,
        sink.task,
        effective_cwd.as_deref(),
        is_resume_turn,
    )
    .await?;
    let mut policy_plan = match pre_resolved_policy {
        Some(plan) => {
            runtime_policy::validate_plan_for_dispatch(sink.store, sink.task, account_id, &plan)
                .await?;
            if plan.is_resume == is_resume_turn {
                plan
            } else {
                runtime_policy::resolve_codex_dispatch_policy(
                    sink.store,
                    &session_id_owned,
                    account_id,
                    entry,
                    run_opts.as_ref(),
                    is_resume_turn,
                    Some(sink.task),
                )
                .await?
            }
        }
        None => {
            runtime_policy::resolve_codex_dispatch_policy(
                sink.store,
                &session_id_owned,
                account_id,
                entry,
                run_opts.as_ref(),
                is_resume_turn,
                Some(sink.task),
            )
            .await?
        }
    };
    if dcc.is_some() {
        policy_plan.expected_sandbox = Some("read-only".into());
        policy_plan.explicit_sandbox = true;
    }
    let direct = sink.task.source == foreground::SOURCE;
    if let Some(state) = host {
        foreground::codex(state, sink.task, &policy_plan, false).await?;
    } else if direct {
        return Err(ServerError::Forbidden);
    }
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
    let strict_scoped = matches!(
        policy_plan.expected_sandbox.as_deref(),
        Some("read-only" | "workspace-write")
    ) && policy_plan.expected_approval_policy.as_deref() == Some("never");

    let codex_home_fp = codex_home_config_fingerprint(&effective_entry);
    let contract_hash = launch.reuse_key(compute_contract_hash(
        effective_entry.command.as_ref(),
        effective_cwd.as_deref(),
        sandbox_mode,
        approval_policy,
        effective_model,
        effective_effort,
        instructions,
        mcp_config_args,
        codex_home_fp.as_deref(),
    ));
    let specs = native.as_ref().map(|binding| binding.specs());
    let session_scope = session_approvals(sink.task, &policy_plan);
    let contract_hash = digest(&json!([
        contract_hash,
        runtime.contract.as_deref(),
        sink.task.agent_id,
        specs,
        session_scope
    ]));
    // Native readback advances the policy revision. Reuse exactly the revision
    // committed by this run, never approvals from before an intervening save.
    let revision_key = |revision: Option<u64>| digest(&json!([contract_hash, revision]));
    let mut reusable_revision = policy_plan.revision;

    // Try reusing a healthy warm `codex app-server` for this exact session, contract,
    // and target thread. If an explicit or persisted external resume targets a different
    // thread than the warm entry, discard the warm entry so cold-start runs `thread/resume`.
    let warm = warm
        .filter(|_| !direct && dcc.is_none())
        .map(|(pool, account_id)| {
            let lane_key = session_runtime::key(&session_id_owned, sink.task);
            (
                pool,
                WarmLane::new(account_id, &session_id_owned, &lane_key),
            )
        });
    let mut warm_candidate = match &warm {
        Some((pool, lane)) => {
            pool.take(
                lane,
                &revision_key(policy_plan.revision),
                target_resume_id.as_deref(),
            )
            .await
        }
        None => None,
    };
    if let Some(mut entry_warm) = warm_candidate.take() {
        let ping_id = entry_warm.next_rpc_id;
        entry_warm.next_rpc_id = entry_warm.next_rpc_id.wrapping_add(1).max(4);
        let probe_timeout =
            if lean_planner && entry_warm.last_used.elapsed() < Duration::from_secs(20) {
                Duration::from_millis(1500)
            } else {
                Duration::from_secs(10)
            };
        let alive = tokio::time::timeout(
            probe_timeout,
            exchange(
                &mut entry_warm.process,
                ping_id,
                "config/read",
                json!({ "cwd": effective_cwd, "includeLayers": false }),
            ),
        )
        .await
        .is_ok_and(|res| res.is_ok());
        if alive {
            warm_candidate = Some(entry_warm);
        } else {
            entry_warm.process.terminate().await;
        }
    }

    let previous_consent = warm_candidate
        .as_mut()
        .map(|entry| std::mem::take(&mut entry.command_consent));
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
        turns_on_thread,
    ) = if let Some(mut reused) = warm_candidate {
        let max_turns = visual_thread_max_turns();
        let should_rotate = visual_plan_only
            && target_resume_id.is_none()
            && max_turns > 0
            && reused.turns_on_thread >= max_turns;
        if should_rotate {
            // Keep the already-warm `codex app-server` OS process alive and
            // start a clean ephemeral thread (~15 ms) so accumulated visual
            // screenshots never bloat input context past ~20k tokens.
            let rotate_rpc_id = reused.next_rpc_id;
            reused.next_rpc_id = reused.next_rpc_id.wrapping_add(1).max(4);
            let mut thread_params = json!({
                "cwd": effective_cwd,
                "ephemeral": true,
                "sandbox": sandbox_mode,
                "approvalPolicy": approval_policy,
                "developerInstructions": instructions,
            });
            if let Some(specs) = specs {
                thread_params["dynamicTools"] = json!(specs);
            }
            if lean_planner {
                thread_params["baseInstructions"] = json!(LEAN_PLANNER_BASE_INSTRUCTIONS);
            }
            if let Some(model) = effective_model {
                thread_params["model"] = json!(model);
            }
            if let Some(cfg) = build_thread_config(effective_effort, strict_scoped) {
                thread_params["config"] = cfg;
            }
            match tokio::time::timeout(
                Duration::from_secs(5),
                exchange(
                    &mut reused.process,
                    rotate_rpc_id,
                    "thread/start",
                    thread_params,
                ),
            )
            .await
            {
                Ok(Ok(thread)) => {
                    if let Some(tid) = thread["thread"]["id"].as_str() {
                        reused.thread_id = tid.to_owned();
                        if !thread["model"].is_null() {
                            reused.thread_model = thread["model"].clone();
                        }
                        if !thread["reasoningEffort"].is_null() {
                            reused.thread_effort = thread["reasoningEffort"].clone();
                        }
                        reused.turns_on_thread = 0;
                    }
                }
                Ok(Err(_)) | Err(_) => {
                    // Fall through with existing thread if rotation was rejected or timed out.
                }
            }
        }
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
            reused.turns_on_thread.saturating_add(1),
        )
    } else {
        let mut runtime = runtime.clone();
        // The app-server process and its thread must enter the same directory,
        // including a task checkout in a single-user deployment.
        runtime.cwd = effective_cwd.clone();
        let mut proc = initialize(
            &runtime,
            launch.with_entry(&effective_entry),
            specs.is_some(),
        )
        .await?;
        let resumed = target_resume_id.is_some();
        let thread = if let Some(resume_id) = target_resume_id.as_deref() {
            let mut resume_params = build_thread_resume_params(
                resume_id,
                explicit_resume_cwd.as_deref(),
                explicit_sandbox,
                explicit_approval_policy,
                instructions,
                effective_model,
                effective_effort,
                strict_scoped,
            );
            if let Some(connection) = &dcc {
                connection.restrict_thread(&mut resume_params);
            }
            exchange(&mut proc, 2, "thread/resume", resume_params).await?
        } else {
            let mut thread_params = json!({
                "cwd": effective_cwd, "ephemeral": true, "sandbox": sandbox_mode,
                "approvalPolicy": approval_policy, "developerInstructions": instructions
            });
            if let Some(specs) = specs {
                thread_params["dynamicTools"] = json!(specs);
            }
            if lean_planner {
                thread_params["baseInstructions"] = json!(LEAN_PLANNER_BASE_INSTRUCTIONS);
            }
            if let Some(model) = effective_model {
                thread_params["model"] = json!(model);
            }
            if let Some(cfg) = build_thread_config(effective_effort, strict_scoped) {
                thread_params["config"] = cfg;
            }
            if let Some(connection) = &dcc {
                connection.restrict_thread(&mut thread_params);
            }
            exchange(&mut proc, 2, "thread/start", thread_params).await?
        };
        let tid = thread["thread"]["id"]
            .as_str()
            .ok_or_else(invalid_response)?
            .to_owned();
        if isolated
            && !thread["cwd"]
                .as_str()
                .zip(effective_cwd.as_deref())
                .is_some_and(|(actual, expected)| {
                    matches!((std::fs::canonicalize(actual),std::fs::canonicalize(expected)), (Ok(a),Ok(b)) if a==b)
                })
        {
            proc.terminate().await;
            return Err(ServerError::Conflict(
                "Codex did not confirm the isolated coding worktree".into(),
            ));
        }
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
            1u32,
        )
    };

    // Per-turn live overrides bypass saved session selections. Check both
    // fresh and reused threads before allowing any user prompt to dispatch.
    if live_override
        && effective_model.is_some_and(|expected| thread_model.as_str() != Some(expected))
    {
        process.terminate().await;
        let rejected = event(
            &session_id_owned,
            "prompt.options.rejected",
            json!({
                "run_id": sink.task.id,
                "attempt": sink.task.attempts,
                "provider": "codex-app-server",
                "model": thread_model.as_str().filter(|id| id.len() <= 128 && !id.chars().any(char::is_control)),
                "reason": "model_mismatch",
            }),
        );
        let _ = sink.store.append_prompt_delta(sink.task, &rejected).await;
        return Err(ServerError::InvalidRequest(
            "Codex did not confirm the live call's selected model. Refresh the catalog and select another model.".into(),
        ));
    }

    let verify_sandbox = !was_resumed || policy_plan.explicit_sandbox;
    let verify_approval = !was_resumed || policy_plan.explicit_approval_policy;
    let expected_workspace = if strict_scoped {
        effective_cwd.as_deref()
    } else {
        effective_cwd.as_deref().or_else(|| thread_cwd.as_str())
    };
    let cwd_mismatch = if strict_scoped {
        match (effective_cwd.as_deref(), thread_cwd.as_str()) {
            (Some(expected), Some(actual)) if runtime_policy::same_scope_path(actual, expected) => {
                None
            }
            _ => Some((
                runtime_policy::PolicySyncState::Rejected,
                "Codex thread cwd did not match the verified session workspace".to_owned(),
            )),
        }
    } else {
        None
    };
    let verified_policy = match cwd_mismatch.map_or_else(
        || {
            runtime_policy::verify_codex_readback_with_workspace(
                &thread_sandbox,
                &thread_approval,
                &thread_model,
                &thread_effort,
                policy_plan.expected_sandbox.as_deref(),
                verify_sandbox,
                policy_plan.expected_approval_policy.as_deref(),
                verify_approval,
                expected_workspace,
            )
        },
        Err,
    ) {
        Ok(policy) => policy,
        Err((sync_state, reason)) => {
            process.terminate().await;
            let redacted_reason = crate::redact_secrets(&reason);
            let sanitized_sandbox = runtime_policy::sanitize_sandbox_readback(&thread_sandbox);
            let sanitized_approval = thread_approval
                .as_str()
                .map(|raw| {
                    runtime_policy::validate_codex_approval_policy(raw).unwrap_or("unrecognized")
                })
                .map(|s| json!(s))
                .unwrap_or(Value::Null);
            let _ = runtime_policy::record_policy_failure(
                sink.store,
                &session_id_owned,
                account_id,
                runtime_policy::PolicyProvider::CodexAppServer,
                policy_plan.revision,
                Some(&sink.task.id),
                sync_state,
                &redacted_reason,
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
                        "actual_sandbox": sanitized_sandbox,
                        "actual_approval_policy": sanitized_approval,
                        "reason": &redacted_reason,
                    }),
                );
                let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
            }
            return Err(ServerError::InvalidRequest(redacted_reason));
        }
    };

    if !direct
        && host.is_some_and(foreground::protected)
        && (!foreground::bounded(&verified_policy)
            || verified_policy.sandbox.is_none()
            || verified_policy.approval_policy.is_none())
    {
        process.terminate().await;
        return Err(ServerError::Forbidden);
    }
    let mut turn_params = json!({
        "threadId": &thread_id,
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
    if let Some(connection) = &dcc {
        turn_params["sandboxPolicy"] = json!({"type":"readOnly","networkAccess":false});
        let status = exchange(
            &mut process,
            next_rpc_id,
            "mcpServerStatus/list",
            json!({"threadId":thread_id,"limit":2,"detail":"toolsAndAuthOnly"}),
        )
        .await;
        next_rpc_id += 1;
        if !status
            .as_ref()
            .is_ok_and(|reply| connection.confirms_codex(reply))
            || ["networkAccess", "network_access"]
                .iter()
                .any(|key| thread_sandbox.get(*key).is_some_and(|v| v != false))
        {
            process.terminate().await;
            return Err(ServerError::AccessDenied(
                "Codex did not confirm the isolated DCC tool connection".into(),
            ));
        }
    } else if strict_scoped {
        if let Some(sandbox_policy) =
            scoped_sandbox_policy_value(policy_plan.expected_sandbox.as_deref().unwrap_or_default())
        {
            turn_params["sandboxPolicy"] = sandbox_policy;
        }
    }
    let turn_options = turn_params.clone();
    turn_params["input"] = Value::Array(input);
    let turn_rpc_id = next_rpc_id;
    next_rpc_id = next_rpc_id.wrapping_add(1).max(4);
    // An ephemeral thread without a turn is preflight, not a submitted prompt.
    if let Err(err) =
        runtime_policy::validate_plan_for_dispatch(sink.store, sink.task, account_id, &policy_plan)
            .await
    {
        process.terminate().await;
        return Err(err);
    }
    sink.mark_dispatch(user).await?;
    // mark_dispatch may wait for an operator hand-back. Recheck the exact
    // revision and consume the live grant only at the native write boundary.
    if let Some(state) = host.filter(|s| foreground::protected(s) || direct) {
        let gate = async {
            runtime_policy::validate_plan_for_dispatch(
                sink.store,
                sink.task,
                account_id,
                &policy_plan,
            )
            .await?;
            foreground::codex(state, sink.task, &policy_plan, true).await
        }
        .await;
        if let Err(err) = gate {
            process.terminate().await;
            return Err(sink
                .provider_failure("codex-app-server", &err.to_string())
                .await);
        }
    }
    let turn = match exchange(&mut process, turn_rpc_id, "turn/start", turn_params).await {
        Ok(turn) => turn,
        Err(err) => {
            process.terminate().await;
            if let ServerError::ProviderTurnFailed(ref detail) = err {
                return Err(sink
                    .record_provider_failure("codex-app-server", "rejected", detail, None)
                    .await);
            }
            return Err(err);
        }
    };
    let mut turn_id = match turn["turn"]["id"].as_str() {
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
    let activity = TurnActivity::new();
    let limits = TurnLimits {
        idle,
        absolute,
        tool_idle,
    };
    let mut active_commands = command_receipts::CommandTracker::default();
    let agent_id_owned = sink.task.agent_id.clone();
    let mut reusable = !direct;
    let mut stop = conversations::STOP
        .try_with(|sender| sender.subscribe())
        .ok();
    let mut tool_calls = steering::Calls::default();
    let mut awaiting_approval = None;
    let mut active_command_calls = ActiveCommandCalls::for_turn(&thread_id, &turn_id);
    let reusable_approvals = warm.is_some()
        && policy_readback_committed
        && session_scope
        && (native.is_some() || !automation_mcp::enabled(entry))
        && !was_resumed
        && approval_policy == "on-request";
    active_command_calls.session_decisions = reusable_approvals;
    active_command_calls.consent = previous_consent.unwrap_or_default();
    let local_chat = reusable_approvals
        && host.is_some_and(runtime_policy::local_policy_environment)
        && sink.task.context.as_ref().is_none_or(|context| {
            !matches!(context["kind"].as_str(), Some("channel" | "voice" | "dcc"))
        });
    active_command_calls
        .consent
        .begin(effective_policy_rev.filter(|_| local_chat));
    let turn_result = {
        let active_commands = &mut active_commands;
        let turn_future = async {
            let mut output = String::new();
            let mut replies = replies::Replies::default();
            let mut last_turn_error: Option<String> = None;
            let mut last_error_info = None;
            let mut retry_error: Option<String> = None;
            let mut inbox = steer::Inbox::new(account_id);
            let mut pending: Option<(u32, String)> = None;
            let mut rejected = None;
            let mut active_mcp_calls =
                ActiveMcpCalls::for_turn(&thread_id, &turn_id, sink.task.context.as_ref());
            let continuation = steering::Continuation {
                account: account_id,
                policy_revision: effective_policy_rev,
                options: &turn_options,
            };
            loop {
                let ready = !direct
                    && pending.is_none()
                    && rejected.is_none()
                    && activity.open_tools() == 0;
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
                    if let Some(accepted) = steering::reply(&value, *rpc, &turn_id) {
                        sink.store.resolve_input(sink.task, id, accepted).await?;
                        if !accepted {
                            rejected = Some(id.clone());
                        }
                        pending = None;
                        activity.notify();
                        continue;
                    }
                }
                if value["method"] == "item/tool/call" && value.get("id").is_some() {
                    if let Some(tools) = native.as_mut() {
                        let result = tools.reply(&value["params"], &thread_id, &turn_id).await;
                        send(&mut process, json!({"id":value["id"],"result":result})).await?;
                        activity.notify();
                        continue;
                    }
                }
                let request_matches = value["params"]["threadId"]
                    .as_str()
                    .is_none_or(|id| id == thread_id)
                    && value["params"]["turnId"]
                        .as_str()
                        .is_none_or(|id| id == turn_id);
                awaiting_approval =
                    interrupt::pending_request(&value, &active_mcp_calls, &mut tool_calls);
                handle_approval(
                    &mut process,
                    &value,
                    (request_matches && !direct).then_some(sink),
                    Some(&activity),
                    request_matches.then_some(&mut active_mcp_calls),
                    request_matches.then_some(&mut active_command_calls),
                )
                .await?;
                awaiting_approval = None;
                // Neither private form defaults nor failed responses belong in wire diagnostics.
                if !session_id_owned.is_empty()
                    && value["method"] != "mcpServer/elicitation/request"
                    && value["method"] != "error"
                    && value.get("error").is_none()
                    && !(value["method"] == "turn/completed"
                        && (value["params"]["turn"]["status"] != "completed"
                            || !value["params"]["turn"]["error"].is_null()))
                {
                    if let Ok(raw) = serde_json::to_string(&value) {
                        context_budget::append_wire_frame(&session_id_owned, "rx", &raw);
                    }
                }
                // Any frame, including one for another thread, proves the runtime is alive.
                activity.notify();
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
                                last_error_info =
                                    stream_privacy::failure::codex_info(&err_obj["codexErrorInfo"]);
                            }
                        }
                    }
                    continue;
                }
                if event["threadId"] != thread_id {
                    continue;
                }
                if event["turnId"] == turn_id
                    && matches!(
                        value["method"].as_str(),
                        Some("item/started" | "item/completed")
                    )
                {
                    let started = value["method"] == "item/started";
                    let count = tool_calls.observe(&event["item"], started);
                    active_mcp_calls.observe(&event["item"], started);
                    active_command_calls.observe(&event["item"], started);
                    activity.set_open_tools(count);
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
                                Some(s)
                                    if item_type == "mcpToolCall"
                                        && is_gateway_wrapper(s, raw_name) =>
                                {
                                    item["id"]
                                        .as_str()
                                        .and_then(|id| active_mcp_calls.calls.get(id))
                                        .and_then(Option::as_ref)
                                        .and_then(|entry| entry.gateway.as_ref())
                                        .map(GatewayCall::display_label)
                                        .unwrap_or_else(|| {
                                            format!("{s} · {raw_name} (unidentified)")
                                        })
                                }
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
                        if let Some(text) = replies.complete(item) {
                            output.push_str(text);
                            emit_prompt_delta(Some(sink), text).await?;
                        }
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
                        if let Some(delta) = replies.delta(event) {
                            output.push_str(delta);
                            emit_prompt_delta(Some(sink), delta).await?;
                        }
                    }
                    Some("turn/completed") if event["turn"]["id"] == turn_id => {
                        if let Some((rpc, id)) = pending.take() {
                            let reply =
                                steering::final_reply(&mut inbox, &mut process, rpc, &turn_id)
                                    .await;
                            if let Some(accepted) = reply {
                                sink.store.resolve_input(sink.task, &id, accepted).await?;
                                if !accepted {
                                    rejected = Some(id);
                                }
                            } else {
                                // Completion alone cannot tell us whether the
                                // write landed. Settle it as unconfirmed and
                                // discard any partially read RPC response.
                                reusable = false;
                            }
                        }
                        let status = event["turn"]["status"].as_str().unwrap_or("failed");
                        if status == "completed" {
                            // A turn-scoped automation grant cannot be reused by
                            // a new run. Keep its continuation on this lease and
                            // thread. Stable contracts use the normal scheduler.
                            if reusable
                                && automation_mcp::enabled(entry)
                                && activity.open_tools() == 0
                            {
                                if let Some(next) = continuation
                                    .start(
                                        &mut process,
                                        sink,
                                        rejected.as_deref(),
                                        &turn_id,
                                        &mut next_rpc_id,
                                    )
                                    .await?
                                {
                                    emit_reply_promote_to_thought(Some(sink), &output).await?;
                                    output.clear();
                                    last_turn_error = None;
                                    last_error_info = None;
                                    retry_error = None;
                                    rejected = None;
                                    turn_id = next;
                                    replies = replies::Replies::default();
                                    active_mcp_calls = ActiveMcpCalls::for_turn(
                                        &thread_id,
                                        &turn_id,
                                        sink.task.context.as_ref(),
                                    );
                                    active_command_calls.turn = turn_id.clone();
                                    active_command_calls.calls.clear();
                                    activity.notify();
                                    continue;
                                }
                            }
                            if policy_readback_committed {
                                let final_read = runtime_policy::record_native_readback(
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
                                match final_read {
                                    Ok(Some(policy)) => reusable_revision = Some(policy.revision),
                                    _ => reusable = false,
                                }
                            }
                            // A turn can finish after emitting `item/started` without a
                            // matching `item/completed`. Settle any still-open commands
                            // as `unknown` (`transport_disconnect`) with no exit code so
                            // `/runs/{id}/commands` and event replay never report them
                            // as permanently `running`, and avoid reusing that warm
                            // process.
                            if !active_commands.is_empty() {
                                reusable = false;
                                active_commands
                                    .flush_disconnected(Some(sink), "codex-app-server")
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
                        let info = stream_privacy::failure::codex_info(
                            &event["turn"]["error"]["codexErrorInfo"],
                        )
                        .or(last_error_info);
                        // Keep the definitive failure receipt so this attempt is never replayed.
                        return Err(sink
                            .record_provider_failure("codex-app-server", "failed", &detail, info)
                            .await);
                    }
                    _ => {}
                }
            }
        };
        tokio::select! {
            biased;
            _ = interrupt::requested(&mut stop) => Err(ServerError::InvalidRequest("run stopped".into())),
            result = turn_future => result,
            timeout = turn_watchdog(activity.clone(), limits) => Err(timeout.error("Codex")),
        }
    };

    match turn_result {
        Ok(output) => {
            if let Some((pool, lane)) = warm.filter(|_| reusable) {
                pool.put(
                    lane,
                    WarmCodexEntry {
                        process,
                        command_consent: active_command_calls.consent,
                        thread_id,
                        thread_model,
                        thread_effort,
                        thread_cwd,
                        thread_sandbox,
                        thread_approval,
                        contract_hash: revision_key(reusable_revision),
                        next_rpc_id,
                        turns_on_thread,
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
            // Cancelling a pending approval also wakes its receiver, which
            // can win the race with the worker's cancellation poll.
            if !direct && matches!(err, ServerError::InvalidRequest(_)) {
                interrupt::confirm(
                    &mut process,
                    sink,
                    &thread_id,
                    &turn_id,
                    next_rpc_id,
                    &mut tool_calls,
                    awaiting_approval.as_ref(),
                )
                .await;
            }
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

/// Codex reports a tool call only when it starts and when it completes, so a
/// long DCC, browser, or search call is silent in between. Silence while a
/// call is open is expected; the absolute limit still bounds the turn.
fn tool_silence_limit(
    idle: Duration,
    absolute: Duration,
    lookup: impl Fn(&str) -> Option<String>,
) -> Duration {
    super::turn_timeouts::tool_silence_limit(
        idle,
        absolute,
        "CUEMESH_CODEX_TOOL_IDLE_TIMEOUT_MS",
        lookup,
    )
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
                        .map(|message| stream_privacy::failure::diagnostic(message, None));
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

const GATEWAY_SERVER: &str = "dcc-mcp-gateway";
const MAX_GATEWAY_ARG_KEYS: usize = 8;
const MAX_GATEWAY_ARRAY_ITEMS: usize = 6;
const MAX_GATEWAY_BATCH: usize = 32;
const MAX_GATEWAY_STRING_CHARS: usize = 80;
const MAX_GATEWAY_ARGS_SUMMARY_CHARS: usize = 240;
const MAX_GATEWAY_OPS_PREVIEW: usize = 4;

fn is_gateway_wrapper(server: &str, tool: &str) -> bool {
    server == GATEWAY_SERVER && matches!(tool, "call" | "call_tool" | "call_tools")
}

fn is_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

fn parse_gateway_slug(slug: &str) -> Option<(String, String)> {
    let mut parts = slug.split('.');
    let (Some(app), Some(instance), Some(operation), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if app.is_empty()
        || instance.is_empty()
        || operation.is_empty()
        || app.len() > 64
        || instance.len() > 64
        || operation.len() > 96
        || !slug.bytes().all(is_identifier_byte)
    {
        return None;
    }
    Some((format!("{app}.{instance}"), operation.to_owned()))
}

fn is_sensitive_arg_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower == "env"
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("authorization")
        || lower.contains("password")
        || lower.contains("cookie")
        || lower.contains("credential")
        || lower.contains("private_key")
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

// Gateway inputs are tool-defined. Project a small set of typed fields rather
// than recursively rendering user-controlled keys, code, paths or free text.
fn safe_object_name(value: &Value) -> Option<&str> {
    let name = value.as_str()?;
    (!name.is_empty()
        && name.len() <= MAX_GATEWAY_STRING_CHARS
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !is_sensitive_arg_key(name)
        && !name.starts_with("sk_")
        && !name.starts_with("ghp_"))
    .then_some(name)
}

fn summarize_gateway_args(operation: &str, args: Option<&Value>) -> Option<String> {
    let map = args?.as_object()?;
    if map.is_empty() {
        return None;
    }
    let mut shown = Vec::new();
    match operation.split_once("__").map(|(_, action)| action) {
        Some("list_objects") => {
            if let Some(kind) = map.get("object_type").and_then(Value::as_str) {
                if matches!(
                    kind,
                    "mesh" | "camera" | "joint" | "transform" | "curve" | "light" | "locator"
                ) {
                    shown.push(format!("object_type={kind}"));
                }
            }
        }
        Some("rename_object") => {
            for key in ["old", "new"] {
                if let Some(name) = map.get(key).and_then(safe_object_name) {
                    shown.push(format!("{key}={name}"));
                }
            }
        }
        Some("delete_objects") => {
            if let Some(names) = map.get("names").and_then(Value::as_array) {
                if let Some(preview) = names
                    .iter()
                    .take(MAX_GATEWAY_ARRAY_ITEMS)
                    .map(safe_object_name)
                    .collect::<Option<Vec<_>>>()
                {
                    let suffix = if names.len() > preview.len() {
                        ", …"
                    } else {
                        ""
                    };
                    shown.push(format!("names=[{}{suffix}]", preview.join(", ")));
                }
            }
        }
        _ => {}
    }
    for key in stream_privacy::KEYS {
        if map.contains_key(key) {
            shown.push(format!("{key}=[REDACTED]"));
        }
    }
    if map.len() > shown.len() {
        // Preserve the existing inline redaction signal without echoing a note.
        for value in map
            .values()
            .take(MAX_GATEWAY_ARG_KEYS)
            .filter_map(Value::as_str)
        {
            let head = truncate_chars(value, MAX_GATEWAY_STRING_CHARS);
            if let Some(key) = head.split_whitespace().find_map(|word| {
                let (name, _) = word.split_once('=')?;
                stream_privacy::KEYS
                    .into_iter()
                    .find(|key| name.eq_ignore_ascii_case(key))
            }) {
                shown.push(format!("{key}=[REDACTED]"));
                break;
            }
        }
        shown.push("…".to_owned());
    }
    Some(truncate_chars(
        &shown.join(", "),
        MAX_GATEWAY_ARGS_SUMMARY_CHARS,
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedGatewayOp {
    target: String,
    operation: String,
    args_summary: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GatewayCall {
    server: String,
    wrapper: String,
    operations: Vec<ParsedGatewayOp>,
}

impl GatewayCall {
    fn display_label(&self) -> String {
        let mut targets = Vec::new();
        for op in &self.operations {
            if !targets.contains(&op.target) {
                targets.push(op.target.clone());
            }
        }
        let target_text = targets
            .iter()
            .take(MAX_GATEWAY_OPS_PREVIEW)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let ops_text = self
            .operations
            .iter()
            .take(MAX_GATEWAY_OPS_PREVIEW)
            .map(|op| op.operation.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let extra = self
            .operations
            .len()
            .saturating_sub(MAX_GATEWAY_OPS_PREVIEW);
        let ops_suffix = if extra > 0 {
            format!(", +{extra} more")
        } else {
            String::new()
        };
        format!("{target_text} · {ops_text}{ops_suffix}")
    }

    fn approval_title_and_detail(&self) -> (String, String) {
        if let [op] = self.operations.as_slice() {
            let title = format!("Approve DCC action: {} ({})", op.operation, op.target);
            let mut details = vec![format!("target: {}", op.target)];
            if let Some(args) = &op.args_summary {
                details.push(format!("args: {args}"));
            }
            details.push(format!("via: {}.{}", self.server, self.wrapper));
            return (title, details.join(" · "));
        }
        let mut targets = Vec::new();
        let mut ops = Vec::new();
        let mut arg_parts = Vec::new();
        for op in &self.operations {
            if !targets.contains(&op.target) {
                targets.push(op.target.clone());
            }
            ops.push(op.operation.as_str());
            if let Some(args) = &op.args_summary {
                arg_parts.push(format!("{}: {args}", op.operation));
            }
        }
        let ops_preview = ops
            .iter()
            .take(MAX_GATEWAY_OPS_PREVIEW)
            .copied()
            .collect::<Vec<_>>()
            .join(", ");
        let extra = ops.len().saturating_sub(MAX_GATEWAY_OPS_PREVIEW);
        let ops_suffix = if extra > 0 {
            format!(", +{extra} more")
        } else {
            String::new()
        };
        let title = format!(
            "Approve DCC batch ({} calls): {ops_preview}{ops_suffix}",
            self.operations.len()
        );
        let mut details = vec![format!("targets: {}", targets.join(", "))];
        if !arg_parts.is_empty() {
            details.push(format!(
                "args: {}",
                truncate_chars(&arg_parts.join("; "), MAX_GATEWAY_ARGS_SUMMARY_CHARS)
            ));
        }
        details.push(format!("via: {}.{}", self.server, self.wrapper));
        (title, details.join(" · "))
    }
}

// The qualified slug is the only routing authority. Do not present a
// nested dispatch or a second target selector as an unambiguous call.
fn has_gateway_selector(value: &Value) -> bool {
    [
        "instance_id",
        "instanceId",
        "instance_uuid",
        "instance_short",
        "dcc_pid",
        "dcc_type",
        "dcc_name",
        "host_pid",
        "pid",
        "target",
        "dccTarget",
        "tool_slug",
        "calls",
    ]
    .iter()
    .any(|key| value.get(*key).is_some())
}

fn parse_single_gateway_op(call: &Value) -> Option<ParsedGatewayOp> {
    let slug = call.get("tool_slug").and_then(Value::as_str)?;
    let (target, operation) = parse_gateway_slug(slug)?;
    if call.as_object()?.keys().any(|key| {
        !matches!(
            key.as_str(),
            "tool_slug" | "arguments" | "args" | "response_format"
        )
    }) || (call.get("arguments").is_some() && call.get("args").is_some())
    {
        return None;
    }
    let args = call.get("arguments").or_else(|| call.get("args"));
    if args.is_some_and(|v| !v.is_object() || has_gateway_selector(v)) {
        return None;
    }
    let args_summary = summarize_gateway_args(&operation, args);
    Some(ParsedGatewayOp {
        target,
        operation,
        args_summary,
    })
}

fn parse_gateway_call(server: &str, wrapper: &str, args: Option<&Value>) -> Option<GatewayCall> {
    if !is_gateway_wrapper(server, wrapper) {
        return None;
    }
    let args = args?;
    let operations = match (args.get("tool_slug"), args.get("calls")) {
        (Some(_), None) if wrapper != "call_tools" => vec![parse_single_gateway_op(args)?],
        (None, Some(Value::Array(calls)))
            if wrapper != "call_tool"
                && (1..=MAX_GATEWAY_BATCH).contains(&calls.len())
                && args
                    .as_object()?
                    .keys()
                    .all(|key| matches!(key.as_str(), "calls" | "response_format")) =>
        {
            calls
                .iter()
                .map(parse_single_gateway_op)
                .collect::<Option<Vec<_>>>()?
        }
        _ => return None,
    };
    Some(GatewayCall {
        server: server.to_owned(),
        wrapper: wrapper.to_owned(),
        operations,
    })
}

// A malformed or conflicting reference cannot fall through to an inline call.
// MCP _meta is supplied by the server, so it may veto a link but never create one.
fn gateway_claim<'a>(params: &'a Value, paths: &[&str]) -> Result<Option<&'a str>, ()> {
    let mut found = None;
    for value in paths.iter().filter_map(|path| params.pointer(path)) {
        let claim = value
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 128 && s.trim() == *s)
            .ok_or(())?;
        if found.is_some_and(|previous| previous != claim) {
            return Err(());
        }
        found = Some(claim);
    }
    Ok(found)
}

fn explicit_call_id(params: &Value) -> Result<Option<&str>, ()> {
    let id = gateway_claim(params, &["/itemId", "/toolCallId", "/callId"])?;
    let meta = gateway_claim(
        params,
        &["/_meta/itemId", "/_meta/toolCallId", "/_meta/callId"],
    )?;
    if meta.is_some() && id != meta {
        return Err(());
    }
    Ok(id)
}

fn declared_tool(params: &Value) -> Result<Option<&str>, ()> {
    gateway_claim(params, &["/tool", "/toolName", "/_meta/tool_name"])
}

#[derive(Clone, Debug)]
struct ActiveMcpCall {
    tool: String,
    environment: Value,
    arguments_digest: String,
    gateway: Option<GatewayCall>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum GatewayCorrelation {
    Matched(GatewayCall),
    Unidentified,
    NotGateway,
}

struct ActiveMcpCalls {
    thread: String,
    turn: String,
    target: Option<String>,
    // Completed, consumed and duplicate IDs stay ineligible until the turn ends.
    calls: std::collections::HashMap<String, Option<ActiveMcpCall>>,
}

impl ActiveMcpCalls {
    fn for_turn(thread: &str, turn: &str, context: Option<&Value>) -> Self {
        let target = context.filter(|ctx| ctx["kind"] == "dcc").and_then(|ctx| {
            let attrs = &ctx["attrs"];
            let app = ctx["app"].as_str()?;
            let id = attrs["gateway_session"].as_str()?;
            let pid = u32::try_from(attrs["pid"].as_u64()?).ok()?;
            (pid != 0 && attrs["dcc_lock"] == id && !app.contains('.') && !id.contains('.'))
                .then(|| format!("{app}.{id}"))
        });
        Self {
            thread: thread.to_owned(),
            turn: turn.to_owned(),
            target,
            calls: Default::default(),
        }
    }

    fn scoped(&self, wrapper: &str, args: &Value) -> Option<GatewayCall> {
        let target = self.target.as_ref()?;
        let gateway = parse_gateway_call(GATEWAY_SERVER, wrapper, Some(args))?;
        gateway
            .operations
            .iter()
            .all(|op| &op.target == target)
            .then_some(gateway)
    }

    fn observe(&mut self, item: &Value, started: bool) {
        let Some(id) = item["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128)
        else {
            return;
        };
        if let Some(previous) = self.calls.get_mut(id) {
            *previous = None;
            return;
        }
        if item["type"] != "mcpToolCall" || self.calls.len() >= 256 {
            return;
        }
        let entry = if started
            && item["server"] == GATEWAY_SERVER
            && item
                .get("status")
                .is_none_or(|status| status == "inProgress")
            && (item["environmentId"].is_null()
                || item["environmentId"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty() && s.len() <= 128))
        {
            let tool = item["tool"].as_str().unwrap_or_default();
            let args = &item["arguments"];
            Some(ActiveMcpCall {
                tool: tool.to_owned(),
                environment: item["environmentId"].clone(),
                arguments_digest: conversations::digest(args),
                gateway: self.scoped(tool, args),
            })
        } else {
            None
        };
        self.calls.insert(id.to_owned(), entry);
    }

    fn correlate(&mut self, server: &str, params: &Value) -> GatewayCorrelation {
        use GatewayCorrelation::{Matched, NotGateway, Unidentified};
        if server != GATEWAY_SERVER {
            return NotGateway;
        }
        let (Ok(tool), Ok(id)) = (declared_tool(params), explicit_call_id(params)) else {
            return Unidentified;
        };
        if id.is_none() && tool.is_some_and(|name| !is_gateway_wrapper(server, name)) {
            return NotGateway;
        }
        if params["threadId"] != self.thread
            || params["turnId"] != self.turn
            || self.thread.is_empty()
            || self.turn.is_empty()
        {
            return Unidentified;
        }
        if params
            .pointer("/_meta/codex_approval_kind")
            .is_some_and(|kind| kind != "mcp_tool_call")
        {
            return Unidentified;
        }
        let arguments = params.get("arguments");
        let meta = params.pointer("/_meta/tool_params");
        if let Some(id) = id {
            let Some(entry) = self.calls.get_mut(id).and_then(Option::take) else {
                return Unidentified;
            };
            if entry.environment != params["environmentId"]
                || tool.is_some_and(|name| name != entry.tool)
                || [arguments, meta]
                    .into_iter()
                    .flatten()
                    .any(|v| conversations::digest(v) != entry.arguments_digest)
            {
                return Unidentified;
            }
            if !is_gateway_wrapper(server, &entry.tool) {
                return NotGateway;
            }
            return entry.gateway.map_or(Unidentified, Matched);
        }
        // An explicit dispatch on the request is self-contained. A bare
        // elicitation is independent of all in-flight and earlier tool calls.
        if let (Some(wrapper), Some(args)) = (tool, arguments) {
            if meta.is_none_or(|m| m == args) {
                return self.scoped(wrapper, args).map_or(Unidentified, Matched);
            }
        }
        Unidentified
    }
}

#[derive(Clone, Debug)]
struct ActiveCommandCall {
    command: Option<String>,
    cwd: Option<String>,
    environment: Value,
}

#[derive(Clone, Debug)]
struct CommandApprovalIdentity {
    thread_id: Option<String>,
    turn_id: Option<String>,
    item_id: Option<String>,
    approval_id: Option<String>,
    kind: Option<&'static str>,
    environment_id: Option<String>,
    command: Option<String>,
    cwd: Option<String>,
    reason: Option<String>,
    identity_source: &'static str,
}

struct ActiveCommandCalls {
    session_decisions: bool,
    consent: session_commands::Consent,
    thread: String,
    turn: String,
    // Completed or duplicate item IDs stay ineligible (None) until the turn ends.
    // Active entries are retained across approval callbacks so sandbox retries
    // with the same itemId and distinct approvalId remain correlated.
    calls: std::collections::HashMap<String, Option<ActiveCommandCall>>,
}

impl ActiveCommandCalls {
    fn for_turn(thread: &str, turn: &str) -> Self {
        Self {
            session_decisions: false,
            consent: session_commands::Consent::default(),
            thread: thread.to_owned(),
            turn: turn.to_owned(),
            calls: Default::default(),
        }
    }

    fn observe(&mut self, item: &Value, started: bool) {
        if item["type"] != "commandExecution" {
            return;
        }
        let Some(id) = item["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128)
        else {
            return;
        };
        if !started {
            self.calls.insert(id.to_owned(), None);
            return;
        }
        if self.calls.contains_key(id) {
            self.calls.insert(id.to_owned(), None);
            return;
        }
        if self.calls.len() >= 256 {
            return;
        }
        let command = item
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let cwd = item
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let environment = item.get("environmentId").cloned().unwrap_or(Value::Null);
        let valid_env = environment.is_null()
            || environment
                .as_str()
                .is_some_and(|s| !s.is_empty() && s.len() <= 128);
        let entry = valid_env.then_some(ActiveCommandCall {
            command,
            cwd,
            environment,
        });
        self.calls.insert(id.to_owned(), entry);
    }

    fn correlate(&self, params: &Value) -> CommandApprovalIdentity {
        let non_empty = |key: &str, max_len: usize| -> Option<String> {
            params
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= max_len)
                .map(str::to_owned)
        };
        let thread_id = non_empty("threadId", 128);
        let turn_id = non_empty("turnId", 128);
        let item_id = non_empty("itemId", 128);
        let approval_id = non_empty("approvalId", 128);
        let environment_id = non_empty("environmentId", 128);
        let raw_kind = params.get("kind").and_then(Value::as_str);
        let kind = match raw_kind {
            None => Some("command"),
            Some("command") => Some("command"),
            Some("writeStdin") => Some("writeStdin"),
            Some("humanCommand") => Some("humanCommand"),
            Some(_) => None,
        };
        let req_command = params
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let req_cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let reason = params
            .get("reason")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let scope_ok = !self.thread.is_empty()
            && !self.turn.is_empty()
            && thread_id.as_deref() == Some(self.thread.as_str())
            && turn_id.as_deref() == Some(self.turn.as_str())
            && item_id.is_some()
            && kind.is_some();

        if !scope_ok {
            return CommandApprovalIdentity {
                thread_id,
                turn_id,
                item_id,
                approval_id,
                kind,
                environment_id,
                command: req_command,
                cwd: req_cwd,
                reason,
                identity_source: "unidentified",
            };
        }

        let matched = item_id
            .as_deref()
            .and_then(|id| self.calls.get(id))
            .and_then(Option::as_ref)
            .filter(|entry| {
                let req_env = params.get("environmentId").unwrap_or(&Value::Null);
                entry.environment == *req_env || (entry.environment.is_null() && req_env.is_null())
            });

        if let Some(entry) = matched {
            CommandApprovalIdentity {
                thread_id,
                turn_id,
                item_id,
                approval_id,
                kind,
                environment_id: environment_id.or_else(|| {
                    entry
                        .environment
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                }),
                command: req_command.or_else(|| entry.command.clone()),
                cwd: req_cwd.or_else(|| entry.cwd.clone()),
                reason,
                identity_source: "correlated_item",
            }
        } else {
            let identity_source = if req_command.is_some() {
                "request_params"
            } else {
                "uncorrelated"
            };
            CommandApprovalIdentity {
                thread_id,
                turn_id,
                item_id,
                approval_id,
                kind,
                environment_id,
                command: req_command,
                cwd: req_cwd,
                reason,
                identity_source,
            }
        }
    }
}

fn resolve_command_approval_identity(
    params: &Value,
    active_commands: Option<&ActiveCommandCalls>,
) -> CommandApprovalIdentity {
    if let Some(tracker) = active_commands {
        return tracker.correlate(params);
    }
    let non_empty = |key: &str, max_len: usize| -> Option<String> {
        params
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= max_len)
            .map(str::to_owned)
    };
    let thread_id = non_empty("threadId", 128);
    let turn_id = non_empty("turnId", 128);
    let item_id = non_empty("itemId", 128);
    let approval_id = non_empty("approvalId", 128);
    let environment_id = non_empty("environmentId", 128);
    let kind = match params.get("kind").and_then(Value::as_str) {
        None => Some("command"),
        Some("command") => Some("command"),
        Some("writeStdin") => Some("writeStdin"),
        Some("humanCommand") => Some("humanCommand"),
        Some(_) => None,
    };
    let command = params
        .get("command")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let cwd = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let reason = params
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let identity_source = if command.is_some()
        && thread_id.is_some()
        && turn_id.is_some()
        && item_id.is_some()
        && kind.is_some()
    {
        "request_params"
    } else if thread_id.is_some() && turn_id.is_some() && item_id.is_some() && kind.is_some() {
        "uncorrelated"
    } else {
        "unidentified"
    };
    CommandApprovalIdentity {
        thread_id,
        turn_id,
        item_id,
        approval_id,
        kind,
        environment_id,
        command,
        cwd,
        reason,
        identity_source,
    }
}

fn build_codex_approval_request(method: &str, params: &Value) -> Option<Value> {
    build_codex_approval_request_with_calls(method, params, None)
}

fn build_codex_approval_request_with_calls(
    method: &str,
    params: &Value,
    active_calls: Option<&mut ActiveMcpCalls>,
) -> Option<Value> {
    build_codex_approval_request_with_trackers(method, params, active_calls, None)
}

fn network_target(params: &Value) -> Option<String> {
    let network = &params["networkApprovalContext"];
    let host = network["host"].as_str()?;
    let protocol = network["protocol"].as_str()?;
    if !matches!(protocol, "http" | "https" | "socks5Tcp" | "socks5Udp")
        || host.is_empty()
        || host.len() > 253
        || !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-:[]".contains(&c))
    {
        return None;
    }
    Some(format!("{protocol}://{host}"))
}

fn build_codex_approval_request_with_trackers(
    method: &str,
    params: &Value,
    active_calls: Option<&mut ActiveMcpCalls>,
    active_commands: Option<&ActiveCommandCalls>,
) -> Option<Value> {
    let reusable = active_commands.is_some_and(|tracker| {
        tracker.session_decisions
            && params["threadId"] == tracker.thread
            && params["turnId"] == tracker.turn
            && params["itemId"]
                .as_str()
                .is_some_and(|id| !id.trim().is_empty() && id.len() <= 128)
    });
    match method {
        "item/commandExecution/requestApproval" => {
            let ident = resolve_command_approval_identity(params, active_commands);
            let title = match ident.command.as_deref() {
                Some(c) => format!("Run command: {}", c.chars().take(120).collect::<String>()),
                None if ident.identity_source == "unidentified" => {
                    "Unidentified command execution".into()
                }
                None => "Approve command execution".into(),
            };
            let mut details = Vec::new();
            if ident.identity_source == "unidentified" {
                details.push("Missing or mismatched command approval identity".to_owned());
            }
            if let Some(r) = ident.reason.as_deref() {
                details.push(r.to_owned());
            }
            if let Some(dir) = ident.cwd.as_deref() {
                details.push(format!("cwd: {dir}"));
            }
            let target = network_target(params);
            let identified = (params["networkApprovalContext"].is_null() || target.is_some())
                && ident.command.is_some()
                && matches!(ident.identity_source, "correlated_item" | "request_params");
            // Newer peers can restrict the exact decisions for this callback.
            // No policy amendment is inferred from a one-shot or session grant.
            let offered = |id: &str| {
                (params["availableDecisions"].is_null() && id == "accept")
                    || params["availableDecisions"]
                        .as_array()
                        .is_some_and(|values| values.iter().any(|value| value == id))
            };
            let session_decision = identified
                && reusable
                && ident.kind == Some("command")
                && params["additionalPermissions"].is_null()
                && offered("acceptForSession");
            let local_decision = !session_decision
                && identified
                && reusable
                && ident.kind == Some("command")
                && active_commands.is_some_and(|tracker| tracker.consent.available(params));
            let mut options = Vec::new();
            if identified && offered("accept") {
                options.push(
                    json!({ "optionId": "accept", "name": "Allow once", "kind": "allow_once" }),
                );
            }
            if session_decision {
                options.push(json!({ "optionId": "acceptForSession", "name": "Allow for session", "kind": "allow_always" }));
            } else if local_decision {
                options.push(json!({"optionId":run_approvals::SESSION_COMMAND_OPTION, "name":"Allow this command for this session", "kind":"allow_always"}));
            }
            options
                .push(json!({ "optionId": "decline", "name": "Decline", "kind": "reject_once" }));
            Some(json!({
                "title": title,
                "detail": details.join(" · "),
                "approval_kind": "command_execution",
                "command_execution": {
                    "session_scope": if local_decision {Some(run_approvals::SESSION_COMMAND_SCOPE)} else {session_decision.then_some("native_thread")},
                    "network_target":target,
                    "thread_id": ident.thread_id,
                    "turn_id": ident.turn_id,
                    "item_id": ident.item_id,
                    "approval_id": ident.approval_id,
                    "kind": ident.kind,
                    "environment_id": ident.environment_id,
                    "command": ident.command,
                    "cwd": ident.cwd,
                    "reason": ident.reason,
                    "identity_source": ident.identity_source,
                },
                "options": options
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
            let mut options =
                vec![json!({ "optionId": "accept", "name": "Allow once", "kind": "allow_once" })];
            if reusable && grant_root.is_some() {
                options.push(json!({ "optionId": "acceptForSession", "name": "Allow for session", "kind": "allow_always" }));
            }
            options
                .push(json!({ "optionId": "decline", "name": "Decline", "kind": "reject_once" }));
            Some(json!({
                "title": "Approve file modification",
                "detail": details.join(" · "),
                "options": options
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
            let mut options = vec![
                json!({ "optionId": "turn", "name": "Allow this turn", "kind": "allow_once" }),
            ];
            if reusable && params["permissions"].is_object() {
                options.push(json!({ "optionId": "session", "name": "Allow this session", "kind": "allow_always" }));
            }
            options
                .push(json!({ "optionId": "decline", "name": "Decline", "kind": "reject_once" }));
            Some(json!({
                "title": "Approve elevated permissions",
                "detail": details.join(" · "),
                "options": options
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
            // Structured forms use their own durable waiter, never a binary approval.
            if mode != "form" || run_control::form_request(params) {
                return None;
            }
            let correlation = match active_calls {
                Some(calls) => calls.correlate(server, params),
                None if server != GATEWAY_SERVER => GatewayCorrelation::NotGateway,
                None if matches!(declared_tool(params), Ok(Some(tool)) if !is_gateway_wrapper(server, tool)) => {
                    GatewayCorrelation::NotGateway
                }
                None => GatewayCorrelation::Unidentified,
            };
            let (title, detail) = match correlation {
                GatewayCorrelation::Matched(gw) => gw.approval_title_and_detail(),
                GatewayCorrelation::Unidentified => (
                    "Unidentified DCC operation".to_owned(),
                    "Unidentified inner operation · permissions: dcc-mcp-gateway".to_owned(),
                ),
                GatewayCorrelation::NotGateway => {
                    (format!("Approve MCP action ({server})"), msg.to_owned())
                }
            };
            Some(json!({
                "title": title,
                "detail": detail,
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
                // Decline the tool only. Aborting the entire turn belongs to
                // the separate Stop control and its interruption receipt.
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
            Some("accept") if !run_control::form_request(params) => {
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
    handle_approval(process, &value, None, None, None, None).await?;
    Ok(value)
}

async fn handle_approval(
    process: &mut AcpProcess,
    value: &Value,
    sink: Option<DeltaSink<'_>>,
    activity: Option<&TurnActivity>,
    active_calls: Option<&mut ActiveMcpCalls>,
    mut active_commands: Option<&mut ActiveCommandCalls>,
) -> Result<(), ServerError> {
    if let (Some(id), Some(method)) = (value.get("id"), value["method"].as_str()) {
        let params = value.get("params").unwrap_or(&Value::Null);
        let form = method == "mcpServer/elicitation/request" && run_control::form_request(params);
        let approval = build_codex_approval_request_with_trackers(
            method,
            params,
            active_calls,
            active_commands.as_deref(),
        );
        let reply = if let Some(delta_sink) = sink.filter(|_| form || approval.is_some()) {
            // The approval or form owns its expiry while the user decides.
            let _wait = activity.map(TurnActivity::begin_waiting);
            let reply = if let Some(request) = approval {
                let selected = match active_commands.as_deref_mut() {
                    Some(tracker) if method == "item/commandExecution/requestApproval" => {
                        tracker.consent.decide(delta_sink, params, &request).await?
                    }
                    _ => run_approvals::request_codex_permission(delta_sink, &request)
                        .await?
                        .filter(|v| v["outcome"] == "selected")
                        .and_then(|v| v["optionId"].as_str().map(str::to_owned)),
                };
                format_codex_approval_reply(id, method, params, selected.as_deref())
            } else {
                json!({"id":id,"result":run_control::request_form(delta_sink, params).await?})
            };
            run_control::wait_for_runtime(delta_sink.store, delta_sink.task).await?;
            if method == "item/commandExecution/requestApproval"
                && reply["result"]["decision"] == "accept"
            {
                if let Some(tracker) = active_commands {
                    tracker.consent.check_before_send(delta_sink).await?;
                }
            }
            reply
        } else {
            format_codex_approval_reply(id, method, params, None)
        };
        send(process, reply).await?;
    }
    Ok(())
}

async fn initialize(
    runtime: &agent_env::Launch,
    launch: plugins::Launch<'_>,
    native_tools: bool,
) -> Result<AcpProcess, ServerError> {
    let mut process = spawn_agent_process(
        runtime,
        launch,
        None,
        None,
        None,
        None,
        runtime.cwd.as_deref(),
    )
    .await?;
    let mut params = json!({"clientInfo":{"name":"cuemesh","title":"CueMesh","version":env!("CARGO_PKG_VERSION")}});
    if native_tools {
        params["capabilities"] = json!({"experimentalApi":true});
    }
    exchange(&mut process, 1, "initialize", params).await?;
    send(&mut process, json!({"method":"initialized"})).await?;
    Ok(process)
}

#[derive(Serialize, Deserialize)]
pub(super) struct Selection {
    pub(super) model: String,
    effort: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Model {
    pub(super) model: String,
    pub(super) display_name: String,
    pub(super) is_default: bool,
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
    pub(super) async fn models(
        &self,
        entry: &cuemesh_manifest::Entrypoint,
        launch: agent_env::Launch,
    ) -> Result<Arc<Vec<Model>>, ServerError> {
        self.read_models(entry, launch, false).await
    }

    async fn read_models(
        &self,
        entry: &cuemesh_manifest::Entrypoint,
        launch: agent_env::Launch,
        refresh: bool,
    ) -> Result<Arc<Vec<Model>>, ServerError> {
        // Each service process has one execution environment. A command or cwd
        // change creates a new scope; login status and session choices are stored separately.
        let key = CatalogKey {
            command: entry.command.clone(),
            cwd: entrypoint_cwd(entry),
            codex_home: resolve_codex_home_dir(entry, &launch)
                .map(|path| path.to_string_lossy().into_owned()),
        };
        let slot = self.0.lock().await.entry(key).or_default().clone();
        if refresh {
            let requested = Instant::now();
            let _loading = slot.loading.lock().await;
            if let Some((loaded, models)) = &slot.snapshot.read().await.models {
                if *loaded >= requested {
                    return Ok(models.clone());
                }
            }
            return slot.refresh(entry, &launch).await;
        }
        {
            let cached = slot.snapshot.read().await;
            if let Some((loaded, models)) = &cached.models {
                if loaded.elapsed() < Duration::from_secs(60) {
                    return Ok(models.clone());
                }
                if loaded.elapsed() < Duration::from_secs(1800) {
                    if cached.retry_at.is_none_or(|retry| retry <= Instant::now()) {
                        if let Ok(loading) = slot.loading.clone().try_lock_owned() {
                            let slot = slot.clone();
                            let entry = entry.clone();
                            let launch = launch.clone();
                            tokio::spawn(async move {
                                let _loading = loading;
                                let _ = slot.refresh(&entry, &launch).await;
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
        slot.refresh(entry, &launch).await
    }
}

impl CatalogSlot {
    async fn refresh(
        &self,
        entry: &cuemesh_manifest::Entrypoint,
        launch: &agent_env::Launch,
    ) -> Result<Arc<Vec<Model>>, ServerError> {
        let result = timeout(Duration::from_secs(15), catalog(entry, launch))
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

/// Extract an optional `model_catalog_json` path from `.codex/config.toml` using
/// the TOML parser (respecting active `profile` scope and string escapes) and
/// resolve relative paths under `codex_dir`.
pub(super) fn configured_codex_model_catalog_path(
    codex_dir: &std::path::Path,
) -> Option<std::path::PathBuf> {
    let config_raw = std::fs::read_to_string(codex_dir.join("config.toml")).ok()?;
    let parsed: toml::Value = toml::from_str(&config_raw).ok()?;
    let table = parsed.as_table()?;
    let profile_catalog = table
        .get("profile")
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .and_then(|profile_name| {
            table
                .get("profiles")
                .and_then(toml::Value::as_table)
                .and_then(|profiles| profiles.get(profile_name))
                .and_then(toml::Value::as_table)
                .and_then(|prof| prof.get("model_catalog_json"))
                .and_then(toml::Value::as_str)
        });
    let raw = profile_catalog
        .or_else(|| {
            table
                .get("model_catalog_json")
                .and_then(toml::Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let candidate = std::path::PathBuf::from(raw);
    Some(if candidate.is_absolute() {
        candidate
    } else {
        codex_dir.join(candidate)
    })
}

pub(super) fn parse_codex_models_file(path: &std::path::Path) -> Vec<Model> {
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
    for item in arr {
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
            is_default: out.is_empty(),
            hidden: false,
            default_reasoning_effort: default_effort,
            supported_reasoning_efforts: efforts,
        });
    }
    out
}

fn codex_models_cache_fallback(
    entry: &cuemesh_manifest::Entrypoint,
    launch: &agent_env::Launch,
) -> Vec<Model> {
    let Some(codex_dir) = resolve_codex_home_dir(entry, launch) else {
        return Vec::new();
    };
    if let Some(custom_catalog) = configured_codex_model_catalog_path(&codex_dir) {
        let models = parse_codex_models_file(&custom_catalog);
        if !models.is_empty() {
            return models;
        }
    }
    parse_codex_models_file(&codex_dir.join("models_cache.json"))
}

fn prepare_catalog_probe_entry(
    entry: &cuemesh_manifest::Entrypoint,
    launch: &agent_env::Launch,
) -> cuemesh_manifest::Entrypoint {
    let mut probe_entry = entry.clone();
    // `Launch::configure` only exports `extra.env` to non-isolated child
    // processes, not `extra.codex_home`. Propagate `codex_home` into
    // `env.CODEX_HOME` when absent so the spawned probe and cache fallback
    // always target the exact same Codex home. Isolated launches keep their
    // own `launch.home/.codex` precedence untouched.
    if launch.home.is_none() && entry_env_codex_home(&probe_entry).is_none() {
        if let Some(home) = entry_codex_home_field(entry).map(str::to_owned) {
            match probe_entry.extra.get_mut("env") {
                Some(Value::Object(env)) => {
                    env.insert("CODEX_HOME".into(), json!(home));
                }
                _ => {
                    probe_entry
                        .extra
                        .insert("env".into(), json!({ "CODEX_HOME": home }));
                }
            }
        }
    }
    let codex_home = resolve_codex_home_dir(&probe_entry, launch);
    if let Some(command) = probe_entry.command.as_mut() {
        append_codex_lean_planner_overrides_for_home(command, codex_home.as_deref());
    }
    probe_entry
}

async fn catalog(
    entry: &cuemesh_manifest::Entrypoint,
    launch: &agent_env::Launch,
) -> Result<Vec<Model>, ServerError> {
    let probe_entry = prepare_catalog_probe_entry(entry, launch);
    let live = async {
        let mut process = initialize(launch, (&probe_entry).into(), false).await?;
        let mut models = Vec::new();
        let mut cursor = Value::Null;
        let result = async {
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
        process.terminate().await;
        result
    }
    .await;

    match live {
        Ok(models) if !models.is_empty() => Ok(models),
        Err(err) => {
            let fallback = codex_models_cache_fallback(entry, launch);
            if !fallback.is_empty() {
                Ok(fallback)
            } else {
                Err(err)
            }
        }
        Ok(_) => Ok(codex_models_cache_fallback(entry, launch)),
    }
}

impl Model {
    pub(super) fn supports(&self, value: &str) -> bool {
        self.supported_reasoning_efforts
            .iter()
            .any(|effort| effort.reasoning_effort == value)
    }

    pub(super) fn default_effort(&self) -> Option<String> {
        self.supports(&self.default_reasoning_effort)
            .then(|| self.default_reasoning_effort.clone())
    }

    /// Fastest supported reasoning effort for real-time voice turns: prefers
    /// `low` -> `minimal` -> `none`, falling back to `default_effort()` when
    /// none of the low-latency levels are advertised (e.g. a model advertising
    /// `["none", "high", "ultra"]` with default `"ultra"` selects `"none"`).
    pub(super) fn preferred_live_effort(&self) -> Option<String> {
        for fast in ["low", "minimal", "none"] {
            if self.supports(fast) {
                return Some(fast.to_owned());
            }
        }
        self.default_effort()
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

pub(super) async fn preview_models(
    state: &AppState,
    entry: &cuemesh_manifest::Entrypoint,
    refresh: bool,
) -> Result<Value, ServerError> {
    let models = state
        .codex_catalogs
        .read_models(entry, state.runtime_launch()?, refresh)
        .await?;
    let default = models
        .iter()
        .find(|row| row.is_default)
        .map(|row| row.model.as_str());
    Ok(
        json!({"models":models.iter().map(|row|json!({"value":row.model,"label":row.display_name})).collect::<Vec<_>>(),
        "current_model":default}),
    )
}

pub(super) async fn session_options(
    state: &AppState,
    id: &str,
    entry: &cuemesh_manifest::Entrypoint,
    update: Option<&SetAcpOption>,
) -> Result<Value, ServerError> {
    let models = state
        .codex_catalogs
        .models(entry, state.runtime_launch()?)
        .await?;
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
            let process = spawn_agent_process(
                &agent_env::Launch::default(),
                &peer,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            pool.0.lock().await.insert(
                WarmLane::new(account, session, lane),
                WarmCodexEntry {
                    process,
                    command_consent: session_commands::Consent::default(),
                    thread_id: "thread".into(),
                    thread_model: Value::Null,
                    thread_effort: Value::Null,
                    thread_cwd: Value::Null,
                    thread_sandbox: Value::Null,
                    thread_approval: Value::Null,
                    contract_hash: "contract".into(),
                    next_rpc_id: 4,
                    turns_on_thread: 1,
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
        let limits = TurnLimits {
            idle,
            absolute,
            tool_idle,
        };
        assert_eq!(limits.silence(1), tool_idle);
        assert_eq!(limits.silence(0), idle);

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
        let idle = Duration::from_millis(60);
        let tool_idle = Duration::from_millis(600);
        let activity = TurnActivity::new();
        activity.set_open_tools(1);
        let limits = TurnLimits {
            idle,
            absolute: Duration::from_secs(2),
            tool_idle,
        };

        // An open call silent for 4x the turn limit is not a timeout.
        let watch = turn_watchdog(activity.clone(), limits);
        tokio::pin!(watch);
        assert!(tokio::time::timeout(idle * 4, &mut watch).await.is_err());

        // When it completes the frame wakes the watchdog and the short limit returns.
        activity.set_open_tools(0);
        let started = std::time::Instant::now();
        let error = tokio::time::timeout(tool_idle, &mut watch)
            .await
            .expect("a silent turn must still time out");
        assert!(started.elapsed() < tool_idle);
        assert!(error
            .error("Codex")
            .to_string()
            .contains("Codex turn produced no output"));

        // An open call that stays silent past its own limit still fails, and says so.
        activity.set_open_tools(1);
        let error = turn_watchdog(
            activity,
            TurnLimits {
                tool_idle: Duration::from_millis(150),
                ..limits
            },
        )
        .await;
        assert!(error
            .error("Codex")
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
            &agent_env::Launch::default(),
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
            {"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="},
            {"type":"image","mimeType":"image/jpeg","data":"/9j/4AAC/9k="}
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
        assert_eq!(input.len(), 3);
        assert_eq!(
            input[2],
            json!({"type":"image","url":"data:image/jpeg;base64,/9j/4AAC/9k="})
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
            ..Default::default()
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
            ..Default::default()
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
        assert_eq!(req["options"].as_array().unwrap().len(), 1);
        assert_eq!(req["options"][0]["optionId"], "decline");
        assert_eq!(req["approval_kind"], "command_execution");
        assert_eq!(req["command_execution"]["command"], "Get-Volume");
        assert_eq!(req["command_execution"]["cwd"], "/work");
        assert_eq!(req["command_execution"]["kind"], "command");
        assert_eq!(req["command_execution"]["identity_source"], "unidentified");

        let mut active = ActiveCommandCalls::for_turn("thread", "turn");
        active.session_decisions = true;
        let identified = build_codex_approval_request_with_trackers(
            "item/commandExecution/requestApproval",
            &json!({"threadId":"thread", "turnId":"turn", "itemId":"item", "command":"Get-Volume",
                "availableDecisions":["accept","acceptForSession","cancel"]}),
            None,
            Some(&active),
        )
        .unwrap();
        assert_eq!(identified["options"].as_array().unwrap().len(), 3);
        assert_eq!(identified["options"][1]["optionId"], "acceptForSession");
        for (network, count) in [
            (json!({"host":"example.invalid","protocol":"https"}), 3),
            (
                json!({"host":"example.invalid/private","protocol":"https"}),
                1,
            ),
            (json!({"host":"example.invalid","protocol":"unknown"}), 1),
        ] {
            let params = json!({"threadId":"thread","turnId":"turn","itemId":"item","command":"fixture",
                "networkApprovalContext":network,"availableDecisions":["accept","acceptForSession","cancel"]});
            let request = build_codex_approval_request_with_trackers(
                "item/commandExecution/requestApproval",
                &params,
                None,
                Some(&active),
            )
            .unwrap();
            assert_eq!(request["options"].as_array().unwrap().len(), count);
            if count == 3 {
                assert_eq!(
                    request["command_execution"]["network_target"],
                    "https://example.invalid"
                );
            }
        }
        for allowed in [
            Value::Null,
            json!(["accept", "decline"]),
            json!(["accept", {"acceptWithExecpolicyAmendment":{"execpolicy_amendment":["fixture"]}}, "cancel"]),
            json!(["cancel"]),
            json!(false),
        ] {
            let params = json!({"threadId":"thread", "turnId":"turn", "itemId":"item",
                "command":"Get-Volume","availableDecisions":allowed});
            let limited = build_codex_approval_request_with_trackers(
                "item/commandExecution/requestApproval",
                &params,
                None,
                Some(&active),
            )
            .unwrap();
            assert!(limited["command_execution"]["session_scope"].is_null());
            assert_eq!(
                limited["options"].as_array().unwrap().len(),
                if allowed.is_null() || allowed[0] == "accept" {
                    2
                } else {
                    1
                }
            );
            let reply = format_codex_approval_reply(
                &json!(7),
                "item/commandExecution/requestApproval",
                &params,
                Some("decline"),
            );
            assert_eq!(reply["result"]["decision"], "decline");
        }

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
            "a structured question must never be offered as a binary approval"
        );
    }

    #[test]
    fn gateway_approval_correlates_dcc_op_redacts_args_and_fails_closed_when_unverified() {
        let for_instance = |id: &str| {
            ActiveMcpCalls::for_turn(
                "thread",
                "turn",
                Some(&json!({
                    "kind":"dcc", "app":"maya", "attrs":{"gateway_session":id,"dcc_lock":id,"pid":123}
                })),
            )
        };
        let mut active = for_instance("inst-a");
        let read_item = json!({
            "type": "mcpToolCall",
            "id": "call-read-1",
            "server": "dcc-mcp-gateway",
            "tool": "call",
            "arguments": {
                "tool_slug": "maya.inst-a.maya_scene__list_objects",
                "arguments": { "object_type": "mesh", "api_key": "super-secret" }
            }
        });
        active.observe(&read_item, true);

        let mut elicitation = json!({
            "threadId":"thread", "turnId":"turn", "itemId":"call-read-1",
            "mode": "form",
            "serverName": "dcc-mcp-gateway",
            "message": "Allow the dcc-mcp-gateway MCP server to run tool \"call\"?"
        });
        let req = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &elicitation,
            Some(&mut active),
        )
        .expect("gateway approval request");
        let title = req["title"].as_str().unwrap();
        let detail = req["detail"].as_str().unwrap();
        assert!(title.contains("maya_scene__list_objects"), "title={title}");
        assert!(title.contains("maya.inst-a"), "title={title}");
        assert!(detail.contains("object_type=mesh"), "detail={detail}");
        assert!(detail.contains("api_key=[REDACTED]"), "detail={detail}");
        assert!(!detail.contains("super-secret"), "detail={detail}");
        assert_eq!(req["options"][0]["optionId"], "accept");
        assert_eq!(req["options"][0]["kind"], "allow_once");
        assert_eq!(req["options"][1]["optionId"], "decline");
        assert_eq!(req["options"][1]["kind"], "reject_once");

        // Display label replaces outer wrapper with target and operation.
        let parsed = parse_gateway_call("dcc-mcp-gateway", "call", read_item.get("arguments"))
            .expect("parsed gateway call");
        assert_eq!(
            parsed.display_label(),
            "maya.inst-a · maya_scene__list_objects"
        );

        // One-time approval, decline and cancellation replies remain intact.
        let accept = format_codex_approval_reply(
            &json!(1),
            "mcpServer/elicitation/request",
            &elicitation,
            Some("accept"),
        );
        let decline = format_codex_approval_reply(
            &json!(2),
            "mcpServer/elicitation/request",
            &elicitation,
            Some("decline"),
        );
        let cancel = format_codex_approval_reply(
            &json!(3),
            "mcpServer/elicitation/request",
            &elicitation,
            None,
        );
        assert_eq!(accept["result"]["action"], "accept");
        assert_eq!(decline["result"]["action"], "decline");
        assert_eq!(cancel["result"]["action"], "decline");

        // Completing the read removes it; subsequent wrapper request must NOT reuse it.
        active.observe(&read_item, false);
        let stale_prompt = json!({
            "mode": "form",
            "serverName": "dcc-mcp-gateway",
            "message": "Allow the dcc-mcp-gateway MCP server to run tool \"call\"? (maya_scene__list_objects)"
        });
        let unidentified = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &stale_prompt,
            Some(&mut active),
        )
        .expect("unidentified approval request");
        assert!(unidentified["title"]
            .as_str()
            .unwrap()
            .contains("Unidentified DCC operation"));
        assert!(!unidentified["title"]
            .as_str()
            .unwrap()
            .contains("maya_scene__list_objects"));
        assert!(unidentified["detail"]
            .as_str()
            .unwrap()
            .contains("Unidentified inner operation"));

        // Interleaved sequential write through the same wrapper correlates cleanly.
        let write_item = json!({
            "type": "mcpToolCall",
            "id": "call-write-2",
            "server": "dcc-mcp-gateway",
            "tool": "call",
            "arguments": {
                "tool_slug": "maya.inst-b.maya_scene__delete_objects",
                "arguments": { "names": ["pCube1"] }
            }
        });
        let mut active = for_instance("inst-b");
        active.observe(&write_item, true);
        elicitation["itemId"] = json!("call-write-2");
        let write_req = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &elicitation,
            Some(&mut active),
        )
        .expect("write approval request");
        assert!(write_req["title"]
            .as_str()
            .unwrap()
            .contains("maya_scene__delete_objects"));
        assert!(write_req["title"].as_str().unwrap().contains("maya.inst-b"));
        assert!(write_req["detail"]
            .as_str()
            .unwrap()
            .contains("names=[pCube1]"));

        // Concurrent interleaved read + write without explicit ID must be marked unidentified.
        active.observe(&read_item, true);
        let mut next_write = write_item.clone();
        next_write["id"] = json!("call-write-3");
        active.observe(&next_write, true);
        elicitation.as_object_mut().unwrap().remove("itemId");
        let ambiguous = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &elicitation,
            Some(&mut active),
        )
        .expect("ambiguous approval request");
        assert!(ambiguous["title"]
            .as_str()
            .unwrap()
            .contains("Unidentified DCC operation"));

        // Explicit itemId disambiguates target and operation cleanly.
        let targeted = json!({
            "threadId":"thread", "turnId":"turn",
            "mode": "form",
            "serverName": "dcc-mcp-gateway",
            "itemId": "call-write-3",
            "message": "Allow the dcc-mcp-gateway MCP server to run tool \"call\"?"
        });
        let targeted_req = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &targeted,
            Some(&mut active),
        )
        .expect("targeted write approval");
        assert!(targeted_req["title"]
            .as_str()
            .unwrap()
            .contains("maya_scene__delete_objects"));
        assert!(targeted_req["title"]
            .as_str()
            .unwrap()
            .contains("maya.inst-b"));

        // Unknown explicit itemId must NOT fall back to another active call.
        let unknown_id = json!({
            "threadId":"thread", "turnId":"turn",
            "mode": "form",
            "serverName": "dcc-mcp-gateway",
            "itemId": "call-missing-99",
            "message": "Allow the dcc-mcp-gateway MCP server to run tool \"call\"?"
        });
        let unknown_req = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &unknown_id,
            Some(&mut active),
        )
        .expect("unknown id approval");
        assert!(unknown_req["title"]
            .as_str()
            .unwrap()
            .contains("Unidentified DCC operation"));

        // Non-wrapper gateway tool (e.g. search) keeps standard approval text.
        let search_req = build_codex_approval_request_with_calls(
            "mcpServer/elicitation/request",
            &json!({
                "mode": "form",
                "serverName": "dcc-mcp-gateway",
                "tool": "search",
                "message": "Allow the dcc-mcp-gateway MCP server to run tool \"search\"?"
            }),
            None,
        )
        .expect("search approval");
        assert_eq!(search_req["title"], "Approve MCP action (dcc-mcp-gateway)");
    }

    #[test]
    fn gateway_batch_and_argument_bounding_fail_closed() {
        let batch_args = json!({
            "calls": [
                {
                    "tool_slug": "maya.inst-a.maya_scene__list_objects",
                    "arguments": { "object_type": "mesh" }
                },
                {
                    "tool_slug": "maya.inst-b.maya_scene__rename_object",
                    "arguments": {
                        "old": "pCube1",
                        "new": "hero_mesh",
                        "token": "tok_secret_value"
                    }
                }
            ]
        });
        let batch = parse_gateway_call("dcc-mcp-gateway", "call_tools", Some(&batch_args))
            .expect("batch call");
        let (title, detail) = batch.approval_title_and_detail();
        assert!(title.contains("2 calls"), "title={title}");
        assert!(title.contains("maya_scene__list_objects"), "title={title}");
        assert!(title.contains("maya_scene__rename_object"), "title={title}");
        assert!(
            detail.contains("maya.inst-a, maya.inst-b"),
            "detail={detail}"
        );
        assert!(detail.contains("token=[REDACTED]"), "detail={detail}");
        assert!(!detail.contains("tok_secret_value"), "detail={detail}");

        // Any malformed batch entry fails closed to None (unidentified).
        let mixed_invalid = json!({
            "calls": [
                { "tool_slug": "maya.inst-a.maya_scene__list_objects" },
                { "tool_slug": "not-a-valid-slug" }
            ]
        });
        assert!(
            parse_gateway_call("dcc-mcp-gateway", "call_tools", Some(&mixed_invalid)).is_none()
        );

        // Long strings and many keys are bounded.
        let huge_args = json!({
            "a": "x".repeat(200),
            "b": 1, "c": 2, "d": 3, "e": 4, "f": 5, "g": 6, "h": 7, "i": 8, "j": 9,
            "password": "pw"
        });
        let summary =
            summarize_gateway_args("maya_scene__list_objects", Some(&huge_args)).expect("summary");
        assert!(summary.chars().count() <= MAX_GATEWAY_ARGS_SUMMARY_CHARS + 1);
        assert!(summary.contains("…"));

        // Inline key=value secrets inside string values are redacted too.
        let inline_secret = json!({
            "note": "hello token=inline-secret world"
        });
        let inline_summary =
            summarize_gateway_args("maya_scene__list_objects", Some(&inline_secret))
                .expect("inline summary");
        assert!(
            inline_summary.contains("token=[REDACTED]"),
            "inline_summary={inline_summary}"
        );
        assert!(
            !inline_summary.contains("inline-secret"),
            "inline_summary={inline_summary}"
        );
    }

    #[test]
    fn thread_resume_params_preserve_defaults_and_reject_provider_mismatch() {
        let minimal =
            build_thread_resume_params("thr-ext-42", None, None, None, None, None, None, false);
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
            false,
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
        assert!(params["config"].get("sandbox_workspace_write").is_none());

        let scoped_params = build_thread_resume_params(
            "thr-ext-42",
            Some("/repo"),
            Some("workspace-write"),
            Some("never"),
            None,
            None,
            None,
            true,
        );
        assert_eq!(
            scoped_params["config"]["sandbox_workspace_write"],
            json!({
                "network_access": false,
                "exclude_tmpdir_env_var": true,
                "exclude_slash_tmp": true,
            })
        );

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
            &agent_env::Launch::default(),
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
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ServerError::Forbidden),
            "expected Forbidden for isolated account external resume, got {err:?}"
        );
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

        let python = crate::agent_env::fixture_python();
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
            &agent_env::Launch::default(),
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
            &agent_env::Launch::default(),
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

    #[test]
    fn command_execution_approval_correlates_trusted_identity_and_preserves_retry_id() {
        let mut tracker = ActiveCommandCalls::for_turn("thr_1", "turn_1");
        tracker.observe(
            &json!({
                "type": "commandExecution",
                "id": "item_cmd_1",
                "command": "rg TODO src/",
                "cwd": "/workspace",
                "environmentId": "env_local"
            }),
            true,
        );

        // Initial approval with omitted command/cwd correlates to active item.
        let initial = build_codex_approval_request_with_trackers(
            "item/commandExecution/requestApproval",
            &json!({
                "threadId": "thr_1",
                "turnId": "turn_1",
                "itemId": "item_cmd_1",
                "environmentId": "env_local",
                "startedAtMs": 1700000000000_i64,
                "reason": "Inspect workspace"
            }),
            None,
            Some(&tracker),
        )
        .expect("initial correlated approval");
        assert_eq!(initial["approval_kind"], "command_execution");
        assert_eq!(
            initial["command_execution"]["identity_source"],
            "correlated_item"
        );
        assert_eq!(initial["command_execution"]["thread_id"], "thr_1");
        assert_eq!(initial["command_execution"]["turn_id"], "turn_1");
        assert_eq!(initial["command_execution"]["item_id"], "item_cmd_1");
        assert_eq!(initial["command_execution"]["approval_id"], Value::Null);
        assert_eq!(initial["command_execution"]["kind"], "command");
        assert_eq!(initial["command_execution"]["environment_id"], "env_local");
        assert_eq!(initial["command_execution"]["command"], "rg TODO src/");
        assert_eq!(initial["command_execution"]["cwd"], "/workspace");
        assert!(initial["title"].as_str().unwrap().contains("rg TODO src/"));

        // Sandbox retry keeps same itemId with a distinct opaque approvalId.
        let retry = build_codex_approval_request_with_trackers(
            "item/commandExecution/requestApproval",
            &json!({
                "threadId": "thr_1",
                "turnId": "turn_1",
                "itemId": "item_cmd_1",
                "approvalId": "appr_retry_42",
                "environmentId": "env_local",
                "startedAtMs": 1700000000100_i64
            }),
            None,
            Some(&tracker),
        )
        .expect("retry correlated approval");
        assert_eq!(
            retry["command_execution"]["identity_source"],
            "correlated_item"
        );
        assert_eq!(retry["command_execution"]["approval_id"], "appr_retry_42");
        assert_eq!(retry["command_execution"]["command"], "rg TODO src/");

        // After item/completed, itemId is invalidated and cannot supply stale command.
        tracker.observe(
            &json!({
                "type": "commandExecution",
                "id": "item_cmd_1"
            }),
            false,
        );
        let after_done = build_codex_approval_request_with_trackers(
            "item/commandExecution/requestApproval",
            &json!({
                "threadId": "thr_1",
                "turnId": "turn_1",
                "itemId": "item_cmd_1",
                "environmentId": "env_local",
                "startedAtMs": 1700000000200_i64
            }),
            None,
            Some(&tracker),
        )
        .expect("post-completion approval");
        assert_eq!(
            after_done["command_execution"]["identity_source"],
            "uncorrelated"
        );
        assert_eq!(after_done["command_execution"]["command"], Value::Null);

        // Mismatched turn/thread or unknown kind fails closed as unidentified.
        for bad in [
            json!({
                "threadId": "thr_other",
                "turnId": "turn_1",
                "itemId": "item_cmd_1"
            }),
            json!({
                "threadId": "thr_1",
                "turnId": "turn_other",
                "itemId": "item_cmd_1"
            }),
            json!({
                "threadId": "thr_1",
                "turnId": "turn_1",
                "itemId": "item_cmd_1",
                "kind": "unexpectedKind"
            }),
            json!({
                "threadId": "thr_1",
                "turnId": "turn_1"
            }),
        ] {
            let unidentified = build_codex_approval_request_with_trackers(
                "item/commandExecution/requestApproval",
                &bad,
                None,
                Some(&tracker),
            )
            .expect("unidentified approval");
            assert_eq!(
                unidentified["command_execution"]["identity_source"], "unidentified",
                "{bad}"
            );
            assert_eq!(
                unidentified["title"], "Unidentified command execution",
                "{bad}"
            );
        }

        // humanCommand checkpoints omit acceptForSession per Codex 0.180 protocol.
        let human = build_codex_approval_request_with_trackers(
            "item/commandExecution/requestApproval",
            &json!({
                "threadId": "thr_1",
                "turnId": "turn_1",
                "itemId": "item_human_1",
                "kind": "humanCommand",
                "command": "rm -rf build"
            }),
            None,
            Some(&tracker),
        )
        .expect("humanCommand approval");
        assert_eq!(human["command_execution"]["kind"], "humanCommand");
        assert_eq!(
            human["command_execution"]["identity_source"],
            "request_params"
        );
        let opts = human["options"].as_array().unwrap();
        assert_eq!(opts.len(), 2);
        assert!(opts.iter().all(|o| o["optionId"] != "acceptForSession"));
    }

    #[tokio::test]
    async fn codex_turn_completed_settles_open_commands_as_unknown_without_exit_code() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_codex_cmd.py");
        std::fs::write(
            &script,
            r#"import json, os, sys
emit_complete = os.environ.get("MOCK_EMIT_COMPLETE", "0") == "1"
cmd_id = os.environ.get("MOCK_CMD_ID", "cmd-open-1")
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize":
        print(json.dumps({"id": rid, "result": {"userAgent": "mock-codex"}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({
            "id": rid,
            "result": {
                "thread": {"id": "thr-cmd-1"},
                "model": "gpt-5.4",
                "reasoningEffort": "medium",
                "cwd": "/native/repo",
                "sandbox": {"type": "readOnly"},
                "approvalPolicy": "on-request"
            }
        }), flush=True)
    elif method == "turn/start":
        tid = msg["params"]["threadId"]
        print(json.dumps({"id": rid, "result": {"turn": {"id": "turn-1"}}}), flush=True)
        print(json.dumps({
            "method": "item/started",
            "params": {
                "threadId": tid,
                "turnId": "turn-1",
                "item": {
                    "id": cmd_id,
                    "type": "commandExecution",
                    "command": "Write-Output probe",
                    "status": "inProgress"
                }
            }
        }), flush=True)
        if emit_complete:
            print(json.dumps({
                "method": "item/completed",
                "params": {
                    "threadId": tid,
                    "turnId": "turn-1",
                    "item": {
                        "id": cmd_id,
                        "type": "commandExecution",
                        "command": "Write-Output probe",
                        "status": "completed",
                        "exitCode": 0,
                        "aggregatedOutput": "probe\n"
                    }
                }
            }), flush=True)
        print(json.dumps({
            "method": "item/agentMessage/delta",
            "params": {"threadId": tid, "turnId": "turn-1", "delta": "done"}
        }), flush=True)
        print(json.dumps({
            "method": "turn/completed",
            "params": {"threadId": tid, "turn": {"id": "turn-1", "status": "completed"}}
        }), flush=True)
        break
"#,
        )
        .unwrap();

        let python = crate::agent_env::fixture_python();
        for (task_id, cmd_id, emit_complete) in [
            ("codex-open-cmd", "cmd-open-1", false),
            ("codex-closed-cmd", "cmd-done-1", true),
        ] {
            let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
            store.migrate().await.unwrap();
            let approvals = run_approvals::PendingRunApprovals::default();
            let pool = WarmSessions::default();
            let session = new_session("codex-agent");
            store.upsert_session(&session).await.unwrap();
            let at = now();
            let mut task: TaskRecord = serde_json::from_value(json!({
                "id": task_id,
                "agent_id": "codex-agent",
                "session_id": session.id,
                "source": "web",
                "kind": "prompt",
                "prompt": "run probe",
                "execution_dir": dir.path(),
                "status": "queued",
                "attempts": 0,
                "max_attempts": 1,
                "run_after": at,
                "created_at": at,
                "updated_at": at
            }))
            .unwrap();
            store.enqueue_task(&task, None).await.unwrap();
            task = store
                .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
                .await
                .unwrap()
                .unwrap();
            let user = conversations::message_record(&session.id, "user", "run probe");
            assert!(store.prepare_prompt_attempt(&task, &user).await.unwrap());
            let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
                "command": [python, script],
                "cwd": dir.path(),
                "env": {
                    "MOCK_CMD_ID": cmd_id,
                    "MOCK_EMIT_COMPLETE": if emit_complete { "1" } else { "0" }
                }
            }))
            .unwrap();
            let privacy = crate::stream_privacy::Stream::default();
            let sink = DeltaSink {
                store: &store,
                task: &task,
                approvals: &approvals,
                media: None,
                privacy: &privacy,
                receipts: None,
            };
            let output = prompt(
                &agent_env::Launch::default(),
                None,
                None,
                &entry,
                None,
                &[],
                &json!([{"type": "text", "text": "run probe"}]),
                sink,
                &user,
                Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
                None,
                None,
            )
            .await
            .expect("codex prompt should finish");
            assert_eq!(output, "done");

            let events = store
                .event_page(&session.id, Some(&task.id), -1)
                .await
                .unwrap();
            let folded = command_receipts::fold_receipts(&events, None, Some(task.attempts));
            assert_eq!(folded.len(), 1, "case={task_id}");
            assert_eq!(folded[0].command_id, cmd_id, "case={task_id}");
            assert_eq!(folded[0].run_id, task.id, "case={task_id}");
            assert_eq!(folded[0].attempt, task.attempts, "case={task_id}");
            assert_eq!(folded[0].runtime, "codex-app-server", "case={task_id}");
            if emit_complete {
                assert_eq!(folded[0].state, command_receipts::CommandState::Exited);
                assert_eq!(folded[0].exit_code, Some(0));
                assert_eq!(
                    folded[0].termination_reason,
                    Some(command_receipts::TerminationReason::Exit)
                );
            } else {
                assert_eq!(folded[0].state, command_receipts::CommandState::Unknown);
                assert_eq!(folded[0].event_status(), "unknown");
                assert_eq!(folded[0].exit_code, None);
                assert_eq!(
                    folded[0].termination_reason,
                    Some(command_receipts::TerminationReason::TransportDisconnect)
                );
                assert!(
                    events.iter().any(|ev| {
                        ev.event_type == "prompt.tool.completed"
                            && ev.data["tool_id"] == cmd_id
                            && ev.data["status"] == "unknown"
                            && ev.data["command_receipt"]["state"] == "unknown"
                            && ev.data["command_receipt"]["termination_reason"]
                                == "transport_disconnect"
                            && ev.data["command_receipt"].get("exit_code").is_none()
                    }),
                    "expected prompt.tool.completed unknown receipt event"
                );
            }
            assert_eq!(
                pool.0.lock().await.is_empty(),
                !emit_complete,
                "unconfirmed command must not leave warm session reusable (case={task_id})"
            );
            pool.close_all().await;
        }
    }

    #[test]
    fn lean_planner_overrides_strip_notify_mcp_plugins_and_docs_idempotently() {
        let mut cmd = vec!["codex".to_owned(), "app-server".to_owned()];
        append_codex_lean_planner_overrides(&mut cmd);
        assert!(cmd.windows(2).any(|p| p == ["-c", "notify=[]"]));
        assert!(cmd.windows(2).any(|p| p == ["-c", "mcp_servers={}"]));
        assert!(cmd.windows(2).any(|p| p == ["-c", "plugins={}"]));
        assert!(cmd
            .windows(2)
            .any(|p| p == ["-c", "project_doc_max_bytes=0"]));
        assert!(cmd.windows(2).any(|p| p == ["-c", "features.hooks=false"]));
        assert!(cmd
            .windows(2)
            .any(|p| p == ["-c", "features.plugins=false"]));
        assert!(cmd.windows(2).any(|p| p == ["-c", "features.apps=false"]));
        let len_after_first = cmd.len();
        append_codex_lean_planner_overrides(&mut cmd);
        assert_eq!(cmd.len(), len_after_first, "must not duplicate -c flags");

        let mut non_codex = vec!["claude".to_owned(), "acp".to_owned()];
        append_codex_lean_planner_overrides(&mut non_codex);
        assert_eq!(non_codex.len(), 2);

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("config.toml"),
            "[mcp_servers.dcc]\ncommand = \"dccmcp\"\n[mcp_servers.\"my.server\"]\ncommand = \"s\"\n",
        )
        .expect("write config.toml");
        let mut with_cfg = vec!["codex".to_owned(), "app-server".to_owned()];
        append_codex_lean_planner_overrides_for_home(&mut with_cfg, Some(dir.path()));
        assert!(with_cfg
            .windows(2)
            .any(|p| p == ["-c", "mcp_servers.dcc.enabled=false"]));
        assert!(with_cfg
            .windows(2)
            .any(|p| p == ["-c", "mcp_servers.\"my.server\".enabled=false"]));
        let len_once = with_cfg.len();
        append_codex_lean_planner_overrides_for_home(&mut with_cfg, Some(dir.path()));
        assert_eq!(
            with_cfg.len(),
            len_once,
            "per-server disables must be idempotent"
        );
    }

    #[test]
    fn catalog_probe_applies_lean_overrides_and_cache_fallback_respects_codex_home() {
        let dir = tempfile::tempdir().expect("tempdir");
        let custom_home = dir.path().join("custom-home");
        std::fs::create_dir_all(&custom_home).expect("create custom home");
        std::fs::write(
            custom_home.join("config.toml"),
            "[mcp_servers.heavy]\ncommand = \"heavy-mcp\"\n",
        )
        .expect("write config.toml");
        std::fs::write(
            custom_home.join("models_cache.json"),
            r#"{"models":[{"slug":"cached-model-a","display_name":"Cached Model A","default_reasoning_level":"medium","supported_reasoning_levels":[{"effort":"low"},{"effort":"medium"}]}]}"#,
        )
        .expect("write models_cache.json");

        let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "protocol": "codex-app-server",
            "codex_home": custom_home,
            "env": { "CUSTOM_MARKER": "keep-me" },
        }))
        .expect("entrypoint");
        let launch = agent_env::Launch::default();

        let probe = prepare_catalog_probe_entry(&entry, &launch);
        let cmd = probe.command.as_deref().expect("probe command");
        assert!(cmd.windows(2).any(|p| p == ["-c", "features.hooks=false"]));
        assert!(cmd.windows(2).any(|p| p == ["-c", "mcp_servers={}"]));
        assert!(cmd
            .windows(2)
            .any(|p| p == ["-c", "mcp_servers.heavy.enabled=false"]));
        // Non-isolated `codex_home` without `env.CODEX_HOME` is propagated so
        // `Launch::configure` passes the exact same `CODEX_HOME` to the probe
        // child process as `codex_models_cache_fallback` reads.
        assert_eq!(
            probe.extra["env"]["CODEX_HOME"],
            json!(custom_home.to_string_lossy().as_ref())
        );
        assert_eq!(probe.extra["env"]["CUSTOM_MARKER"], json!("keep-me"));
        let mut probe_cmd = Command::new("codex");
        launch
            .configure(&mut probe_cmd, &probe)
            .expect("configure probe command");
        let configured_codex_home = probe_cmd
            .as_std()
            .get_envs()
            .find_map(|(k, v)| (k == "CODEX_HOME").then_some(v.map(|val| val.to_os_string())));
        assert_eq!(
            configured_codex_home,
            Some(Some(custom_home.as_os_str().to_os_string()))
        );

        // Non-isolated manifest with ONLY `codex_home` and no `env` object at all
        // also creates `env.CODEX_HOME` cleanly for the probe child process.
        let bare_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "protocol": "codex-app-server",
            "codex_home": custom_home,
        }))
        .expect("bare entrypoint");
        let bare_probe = prepare_catalog_probe_entry(&bare_entry, &launch);
        assert_eq!(
            bare_probe.extra["env"]["CODEX_HOME"],
            json!(custom_home.to_string_lossy().as_ref())
        );

        // Cache fallback reads from the entrypoint's configured `codex_home`.
        let fallback = codex_models_cache_fallback(&entry, &launch);
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].model, "cached-model-a");

        // When both `codex_home` and `env.CODEX_HOME` are present, the explicit
        // `env.CODEX_HOME` exported to the child wins for both probe and cache.
        let other_home = dir.path().join("env-override-home");
        std::fs::create_dir_all(&other_home).expect("create env override home");
        std::fs::write(
            other_home.join("models_cache.json"),
            r#"{"models":[{"slug":"env-override-model","display_name":"Env Override"}]}"#,
        )
        .expect("write env override cache");
        let both_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "protocol": "codex-app-server",
            "codex_home": custom_home,
            "env": { "CODEX_HOME": other_home },
        }))
        .expect("both entrypoint");
        let both_probe = prepare_catalog_probe_entry(&both_entry, &launch);
        assert_eq!(
            both_probe.extra["env"]["CODEX_HOME"],
            json!(other_home.to_string_lossy().as_ref())
        );
        let both_fallback = codex_models_cache_fallback(&both_entry, &launch);
        assert_eq!(both_fallback.len(), 1);
        assert_eq!(both_fallback[0].model, "env-override-model");

        // Entrypoint with `env.CODEX_HOME` also resolves cleanly.
        let env_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["node", "fixture-peer.cjs"],
            "protocol": "codex-app-server",
            "env": { "CODEX_HOME": custom_home },
        }))
        .expect("env entrypoint");
        let env_probe = prepare_catalog_probe_entry(&env_entry, &launch);
        assert_eq!(
            env_probe.command.as_deref(),
            Some(&["node".to_owned(), "fixture-peer.cjs".to_owned()][..]),
            "non-codex test fixture commands must remain untouched"
        );
        let env_fallback = codex_models_cache_fallback(&env_entry, &launch);
        assert_eq!(env_fallback.len(), 1);
        assert_eq!(env_fallback[0].model, "cached-model-a");

        // Isolated account home always takes precedence over host `codex_home`.
        let isolated_root = dir.path().join("isolated");
        let isolation = crate::isolation::Isolation::new(isolated_root).expect("isolation");
        let isolated_home = isolation
            .for_account("acct-isolated")
            .expect("account home");
        let isolated_codex_dir = isolated_home.home.join(".codex");
        std::fs::create_dir_all(&isolated_codex_dir).expect("create isolated .codex");
        std::fs::write(
            isolated_codex_dir.join("models_cache.json"),
            r#"{"models":[{"slug":"isolated-only-model","display_name":"Isolated Only"}]}"#,
        )
        .expect("write isolated cache");
        let isolated_launch = agent_env::Launch {
            home: Some(isolated_home),
            ..agent_env::Launch::default()
        };
        let isolated_probe = prepare_catalog_probe_entry(&entry, &isolated_launch);
        assert!(
            isolated_probe.extra["env"].get("CODEX_HOME").is_none(),
            "isolated probe must never inject host codex_home into env"
        );
        let mut isolated_cmd = Command::new("codex");
        isolated_launch
            .configure(&mut isolated_cmd, &isolated_probe)
            .expect("configure isolated probe command");
        let isolated_env_home = isolated_cmd
            .as_std()
            .get_envs()
            .find_map(|(k, v)| (k == "CODEX_HOME").then_some(v.map(|val| val.to_os_string())));
        assert_eq!(
            isolated_env_home,
            Some(Some(isolated_codex_dir.as_os_str().to_os_string()))
        );
        let isolated_fallback = codex_models_cache_fallback(&entry, &isolated_launch);
        assert_eq!(isolated_fallback.len(), 1);
        assert_eq!(isolated_fallback[0].model, "isolated-only-model");
    }
}
