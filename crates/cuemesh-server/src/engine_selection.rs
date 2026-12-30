//! Opt-in, text-only execution for one local Desktop turn. The session owns
//! the agent. Choosing a driver never creates or modifies a directory entry.
use crate::{
    accounts, conversations::digest, ensure_session, load_session_threads_meta,
    resource_access::Operation, run_options, runtime_policy, AppState, Ingress, ServerError,
};
use axum::{
    extract::{Path, Query},
    Json,
};
use chrono::Utc;
use cuemesh_core::{SessionRecord, TaskRecord};
use cuemesh_manifest::{AgentManifest, Capability};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use std::net::SocketAddr;

mod desktop;
pub(super) use desktop::Defaults;
pub use desktop::DesktopEngine;
mod history;
#[cfg(test)]
mod tests;

const ENGINES: [&str; 2] = ["claude-code", "codex"];
const TTL: i64 = 300;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Context {
    None,
    Recent,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Execution {
    pub(super) engine_id: String,
    pub(super) agent_id: String,
    pub(super) session_id: String,
    pub(super) revision: String,
    confirmed: bool,
    context: Context,
    // Only the two direct Desktop run handlers can authorize a new selection.
    #[serde(skip)]
    pub(super) direct: bool,
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Execution>, D::Error> {
    Execution::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OptionsQuery {
    session_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Driver {
    command: Vec<String>,
    models: Vec<String>,
    text_only: bool,
    #[serde(skip)]
    login_home: Option<std::path::PathBuf>,
    #[serde(skip)]
    image: Option<[u8; 32]>,
}

pub(super) fn incompatible() -> ServerError {
    ServerError::InvalidRequest("Execution selection is incompatible with this turn".into())
}

pub(super) fn stale() -> ServerError {
    ServerError::Conflict("Engine selection changed or expired. Refresh and confirm again.".into())
}

/// Shared listener and account boundary for embedded Desktop requests.
pub(crate) fn local(state: &AppState) -> Result<(), ServerError> {
    if state.ingress != Ingress::Listener
        || state.mode != "local"
        || !state.owner_pid.is_some_and(|pid| pid > 0)
        || !state
            .bind
            .parse::<SocketAddr>()
            .is_ok_and(|addr| addr.ip().is_loopback())
        || state.account_id != accounts::DEFAULT_ACCOUNT_ID
        || state.device.is_some()
        || state.isolation.is_some()
    {
        return Err(ServerError::Forbidden);
    }
    Ok(())
}

fn native(agent: &AgentManifest) -> &'static str {
    use runtime_policy::PolicyProvider;
    match PolicyProvider::for_agent(agent) {
        PolicyProvider::ClaudeCli => "claude-code",
        PolicyProvider::CodexAppServer => "codex",
        PolicyProvider::GenericAcp
        | PolicyProvider::ModelApi
        | PolicyProvider::AntigravityAcp
        | PolicyProvider::WorkbuddyCode => "other",
    }
}

fn model_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !id.starts_with('-')
        && !matches!(id.to_ascii_lowercase().as_str(), "auto" | "default")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
}

impl Driver {
    fn configured(
        state: &AppState,
        agent: &AgentManifest,
        engine: &str,
    ) -> Result<Self, &'static str> {
        let entry = agent.entrypoints.get("acp").ok_or("unsupported_runtime")?;
        if state
            .directory
            .team()
            .agents
            .iter()
            .filter(|row| row.id == agent.id)
            .count()
            != 1
        {
            return Err("ambiguous_binding");
        }
        if native(agent) == "other"
            || entry.endpoint.is_some()
            || entry.command.as_ref().is_none_or(Vec::is_empty)
            || entry.extra.contains_key("studio_dcc_agent")
            || agent.enabled == Some(false)
            || agent.capabilities.acp != Capability::Supported
            || agent
                .tags
                .iter()
                .any(|tag| tag == "custom-runtime" || tag.starts_with("cuemesh:runtime-source:"))
        {
            return Err("unsupported_runtime");
        }
        let host = state.desktop_engines.driver(&agent.id, engine)?;
        let declared = entry
            .extra
            .get("desktop_engines")
            .and_then(|items| items.get(engine));
        let driver: Self = match (host, declared) {
            (Some(_), Some(_)) => return Err("ambiguous_binding"),
            (Some(driver), None) => driver,
            (None, Some(raw)) => {
                serde_json::from_value(raw.clone()).map_err(|_| "invalid_binding")?
            }
            (None, None) => return Err("not_configured"),
        };
        if !driver.text_only
            || !(1..=2).contains(&driver.command.len())
            || driver.command.iter().any(|arg| {
                let path = std::path::Path::new(arg);
                !desktop::local_path(path) || !path.is_file() || arg.chars().any(char::is_control)
            })
        {
            return Err("invalid_binding");
        }
        let mut ids = std::collections::HashSet::new();
        if driver.models.is_empty()
            || driver.models.len() > 256
            || driver
                .models
                .iter()
                .any(|id| !model_id(id) || !ids.insert(id))
        {
            return Err("invalid_catalog");
        }
        Ok(driver)
    }
}

fn validate_policy(
    agent: &AgentManifest,
    policy: Option<&runtime_policy::SessionPolicyRecord>,
) -> bool {
    use runtime_policy::{PolicyProvider, PolicySyncState};
    let Some(entry) = agent.entrypoints.get("acp") else {
        return false;
    };
    let compatible = |mode: Option<&str>, sandbox: Option<&str>, approval: Option<&str>| {
        matches!(
            mode,
            None | Some("plan" | "default" | "read-only" | "approval")
        ) && matches!(sandbox, None | Some("read-only"))
            && matches!(approval, None | Some("on-request"))
    };
    let field = |key: &str| entry.extra.get(key).map(|v| v.as_str().unwrap_or(""));
    compatible(
        field("permission_mode"),
        field("sandbox"),
        field("approval_policy"),
    ) && policy.is_none_or(|p| {
        p.provider == PolicyProvider::for_agent(agent)
            && matches!(
                p.sync_state,
                PolicySyncState::Configured
                    | PolicySyncState::Effective
                    | PolicySyncState::Declared
            )
            && [&p.desired, &p.configured, &p.effective]
                .into_iter()
                .flatten()
                .all(|cfg| {
                    compatible(
                        cfg.permission_mode.as_deref(),
                        cfg.sandbox.as_deref(),
                        cfg.approval_policy.as_deref(),
                    )
                })
    })
}

struct SelectionScope {
    current: String,
    required: bool,
    blocked: Option<&'static str>,
    binding: Value,
    history: Vec<Value>,
}

impl SelectionScope {
    async fn inspect(
        state: &AppState,
        agent: &AgentManifest,
        session_id: Option<&str>,
        executing: Option<&str>,
    ) -> Result<Self, ServerError> {
        local(state)?;
        state.require_runtime(agent, Operation::Read)?;
        let mut scope = Self {
            current: native(agent).into(),
            required: false,
            blocked: None,
            binding: json!([
                state.instance_id,
                state.account_id,
                agent.id,
                digest(&json!(agent))
            ]),
            history: Vec::new(),
        };
        let Some(id) = session_id else {
            if !validate_policy(agent, None) {
                scope.blocked = Some("incompatible_policy");
            }
            return Ok(scope);
        };
        let session = ensure_session(state, id).await?;
        if session.agent_id != agent.id || session.status != "open" {
            return Err(stale());
        }
        let snapshot = state.store.session_resume(id).await?;
        let latest = state.store.session_execution(id, executing).await?;
        if let Some((_, raw)) = &latest {
            let previous: Execution = serde_json::from_str(raw).map_err(|_| stale())?;
            if previous.session_id != id
                || previous.agent_id != agent.id
                || !previous.confirmed
                || !ENGINES.contains(&previous.engine_id.as_str())
            {
                return Err(stale());
            }
            scope.current = previous.engine_id;
            scope.required = true;
        }
        let policy =
            runtime_policy::ensure_session_not_revoked(state.store.as_ref(), id, &state.account_id)
                .await?;
        let external = state.session_continuity(id).await?;
        let (_, meta) = load_session_threads_meta(state).await?;
        let (child_revision, _) = state
            .store
            .settings(&format!("session:{id}:subagent"))
            .await?;
        if child_revision != 0
            || external.bound
            || meta[id].get("forked_from").is_some_and(|v| !v.is_null())
        {
            scope.blocked = Some("bound_session");
        } else if !validate_policy(agent, policy.as_ref()) {
            scope.blocked = Some("incompatible_policy");
        } else if snapshot["active_tasks"]
            .as_array()
            .is_none_or(|tasks| match executing {
                Some(id) => {
                    tasks.len() != 1 || tasks[0]["id"] != id || tasks[0]["status"] != "running"
                }
                None => !tasks.is_empty(),
            })
            || snapshot["pending_approval_ids"]
                .as_array()
                .is_none_or(|ids| !ids.is_empty())
            || snapshot["needs_reconciliation"] != false
        {
            scope.blocked = Some("session_busy");
        }
        if scope.blocked.is_none() {
            scope.history =
                history::recent(state, &session, &snapshot, external.reset_at.as_deref()).await?;
        }
        scope.binding = json!([
            scope.binding,
            id,
            session.created_at,
            meta[id],
            external.generation,
            policy.map(|p| p.revision),
            latest.map(|(run, _)| run),
            snapshot["recent_terminal_tasks"],
            digest(&json!(scope.history))
        ]);
        Ok(scope)
    }

    fn driver(
        &self,
        state: &AppState,
        agent: &AgentManifest,
        engine: &str,
    ) -> Result<Driver, &'static str> {
        if let Some(reason) = self.blocked {
            return Err(reason);
        }
        if !ENGINES.contains(&engine) {
            return Err("unsupported_runtime");
        }
        let policy = state.policy().map_err(|_| "access_denied")?;
        policy
            .runtime(engine)
            .restrict(policy.provider(engine))
            .restrict(policy.provider_for(agent))
            .require(Operation::Read)
            .map_err(|_| "access_denied")?;
        Driver::configured(state, agent, engine)
    }

    fn revision(&self, state: &AppState, fingerprint: &str, expires: i64) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(state.scope.capability_key.as_bytes())
            .expect("valid HMAC key");
        mac.update(b"cuemesh:desktop-engine:v1\0");
        mac.update(
            json!([self.binding, fingerprint, expires])
                .to_string()
                .as_bytes(),
        );
        format!("{expires}.{}", hex::encode(mac.finalize().into_bytes()))
    }
}

pub(super) async fn options(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<OptionsQuery>,
) -> Result<Json<Value>, ServerError> {
    local(&state)?;
    let agent = state.directory.agent(&id)?;
    let scope = SelectionScope::inspect(&state, agent, query.session_id.as_deref(), None).await?;
    let expires = Utc::now().timestamp() + TTL;
    let engines = ENGINES.map(|engine| match scope.driver(&state, agent, engine) {
        Ok(driver) => {
            let fingerprint = driver.fingerprint(&state, agent, engine);
            json!({
                "engine_id": engine, "available": true, "fingerprint": fingerprint,
                "revision": scope.revision(&state, &fingerprint, expires),
                "models": driver.models.iter().map(|id| json!({"value":id,"label":id})).collect::<Vec<_>>()
            })
        }
        Err(reason) => json!({"engine_id":engine,"available":false,"reason":reason,"models":[],"fingerprint":"","revision":""}),
    });
    Ok(Json(json!({
        "agent_id":id, "session_id":query.session_id, "current_engine":scope.current,
        "execution_required":scope.required, "engines":engines,
    })))
}

impl Driver {
    fn fingerprint(&self, state: &AppState, agent: &AgentManifest, engine: &str) -> String {
        let files: Vec<_> = self
            .command
            .iter()
            .map(|path| {
                let meta = std::fs::metadata(path).ok()?;
                Some((
                    std::fs::canonicalize(path).ok()?,
                    meta.len(),
                    meta.modified().ok()?,
                ))
            })
            .collect();
        let mut mac = Hmac::<Sha256>::new_from_slice(state.scope.capability_key.as_bytes())
            .expect("valid HMAC key");
        mac.update(b"cuemesh:desktop-binding:v1\0");
        mac.update(
            json!([
                state.instance_id,
                state.account_id,
                agent,
                engine,
                files,
                self.models,
                self.login_home,
                self.image
            ])
            .to_string()
            .as_bytes(),
        );
        hex::encode(mac.finalize().into_bytes())
    }
}

fn plain_context(context: Option<&Value>) -> bool {
    let Some(ctx) = context else { return true };
    matches!(ctx["kind"].as_str(), Some("other" | "runtime"))
        && matches!(ctx["app"].as_str(), Some("desktop" | "dcc-mcp-desktop"))
        && ctx
            .get("origin_source")
            .is_none_or(|source| source == "desktop")
        && ctx
            .pointer("/attrs/input_modality")
            .is_none_or(|value| value == "text")
        && ctx.as_object().is_some_and(|fields| {
            fields.keys().all(|key| {
                matches!(
                    key.as_str(),
                    "kind" | "app" | "origin_source" | "captured_at" | "attrs" | "runtime"
                )
            })
        })
        && ctx.get("attrs").is_none_or(|attrs| {
            attrs.as_object().is_some_and(|fields| {
                fields.keys().all(|key| {
                    matches!(
                        key.as_str(),
                        "origin_node_id"
                            | "origin_node_label"
                            | "lane_id"
                            | "composer_text"
                            | "input_modality"
                    )
                })
            })
        })
}

pub(super) fn authorize(
    state: &AppState,
    options: &mut run_options::RunOptions,
    session: &SessionRecord,
    context: Option<&Value>,
    direct: bool,
) -> Result<(), ServerError> {
    let Some(choice) = options.execution.as_mut() else {
        return Ok(());
    };
    local(state)?;
    if !direct
        || !plain_context(context)
        || context
            .and_then(|c| c.get("runtime"))
            .is_some_and(|v| v != &choice.engine_id)
        || !choice.confirmed
        || choice.agent_id != session.agent_id
        || choice.session_id != session.id
        || !ENGINES.contains(&choice.engine_id.as_str())
        || !options.model.as_deref().is_some_and(model_id)
        || choice.revision.len() > 96
        || options.notification.is_some()
        || options.skill_ids.is_some()
        || options.effort.is_some()
        || options.tier.is_some()
        || options.permission_mode.is_some()
        || options.ignore_rate_limit_hold.is_some()
    {
        return Err(incompatible());
    }
    choice.direct = true;
    Ok(())
}

pub(super) fn selection(task: &TaskRecord) -> Result<Option<Execution>, ServerError> {
    let Some(raw) = task.options_json.as_deref() else {
        return Ok(None);
    };
    if !raw.contains("\"execution\"") {
        return Ok(None);
    }
    Ok(serde_json::from_str::<run_options::RunOptions>(raw)
        .map_err(|_| incompatible())?
        .execution)
}

pub(super) fn receipt(options: &Value) -> Option<Value> {
    let selection = options.get("execution")?;
    Some(
        json!({"engine_id":selection["engine_id"],"model":options["model"],
                "context":selection["context"],"revision":selection["revision"]}),
    )
}

/// The adapter receives only the quoted context approved for this one turn.
pub(super) struct Resolved {
    pub(super) choice: Execution,
    pub(super) model: String,
    driver: Driver,
    pub(super) quoted_history: Option<String>,
}

impl Resolved {
    pub(super) fn command(&self) -> Vec<String> {
        self.driver.command.clone()
    }
}

pub(super) async fn resolve(
    state: &AppState,
    task: &TaskRecord,
    executing: bool,
) -> Result<Resolved, ServerError> {
    let raw = task.options_json.as_deref().ok_or_else(incompatible)?;
    let mut options: run_options::RunOptions =
        serde_json::from_str(raw).map_err(|_| incompatible())?;
    let session_id = task.session_id.as_deref().ok_or_else(incompatible)?;
    let session = ensure_session(state, session_id).await?;
    let lane = task.thread_id.as_deref();
    let direct = match task.source.as_str() {
        "web" => lane == Some(session_id),
        "desktop" => lane == Some(format!("{session_id}:lane:desktop").as_str()),
        _ => false,
    };
    authorize(
        state,
        &mut options,
        &session,
        task.context.as_ref(),
        direct && task.agent_id == session.agent_id && task.max_attempts == 1,
    )?;
    let choice = options.execution.ok_or_else(incompatible)?;
    if task
        .context
        .as_ref()
        .and_then(|ctx| ctx["runtime"].as_str())
        != Some(choice.engine_id.as_str())
    {
        return Err(incompatible());
    }
    let model = options.model.ok_or_else(incompatible)?;
    let agent = state.directory.agent(&task.agent_id)?;
    let scope = SelectionScope::inspect(
        state,
        agent,
        Some(session_id),
        executing.then_some(task.id.as_str()),
    )
    .await?;
    let driver = scope
        .driver(state, agent, &choice.engine_id)
        .map_err(|_| stale())?;
    #[cfg(not(windows))]
    if driver.login_home.is_some() {
        return Err(incompatible());
    }
    let fingerprint = driver.fingerprint(state, agent, &choice.engine_id);
    let expires: i64 = choice
        .revision
        .split_once('.')
        .and_then(|(v, _)| v.parse().ok())
        .ok_or_else(stale)?;
    let now = Utc::now().timestamp();
    if expires <= now
        || expires > now + TTL
        || scope.revision(state, &fingerprint, expires) != choice.revision
        || !driver.models.contains(&model)
    {
        return Err(stale());
    }
    let quoted_history = (choice.context == Context::Recent && !scope.history.is_empty())
        .then(|| format!("{}{}", history::QUOTE, Value::Array(scope.history)));
    Ok(Resolved {
        choice,
        model,
        driver,
        quoted_history,
    })
}

// Serialize selection checks through commit. Use the normal idempotent replay
// path if the original admission has already consumed the revision.
pub(super) async fn guard_admission(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, ServerError> {
    let Some(id) = task.session_id.as_deref() else {
        return Ok(None);
    };
    let selected = selection(task)?.is_some();
    if !selected && state.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return Ok(None);
    }
    let lock = state
        .runtime_sessions
        .get(id)
        .await
        .admission
        .clone()
        .lock_owned()
        .await;
    if selected {
        resolve(state, task, false).await?;
    } else {
        require_legacy_session(state, id).await?;
    }
    Ok(Some(lock))
}

// Some background and steering routes commit a prepared turn as part of a
// larger transaction. They must not resume the manifest driver after opt-in.
pub(super) async fn require_legacy_session(state: &AppState, id: &str) -> Result<(), ServerError> {
    if state.account_id == accounts::DEFAULT_ACCOUNT_ID
        && state.store.session_execution(id, None).await?.is_some()
    {
        return Err(stale());
    }
    Ok(())
}
