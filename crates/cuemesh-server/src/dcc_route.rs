//! Read-only DCC routing for runs created by the Desktop workbench.
//! Neither the foreground window nor a reference is a target selector.
use super::*;
mod reads;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Target {
    pub app: String,
    pub id: String,
    pub pid: u32,
}

fn invalid() -> ServerError {
    ServerError::InvalidRequest(
        "The DCC turn requires one exact online instance and host PID".into(),
    )
}

pub(super) fn target(context: Option<&Value>) -> Result<Option<Target>, ServerError> {
    let Some(ctx) = context else { return Ok(None) };
    let attrs = &ctx["attrs"];
    // Old Studio, Live Call and workflow envelopes have their own bindings.
    // A partial workbench envelope must not fall back to any of them.
    let desktop = attrs.get("target_online").is_some()
        || attrs.get("strict_dcc_routing").is_some()
        || (ctx["kind"] == "shell" && attrs.get("gateway_session").is_some())
        || attrs
            .get("dcc_refs")
            .is_some_and(|refs| !refs.as_array().is_some_and(Vec::is_empty))
        || (attrs.get("instance_id").is_some()
            && (ctx["kind"] == "dcc" || attrs.get("gateway_session").is_some()))
        || (ctx["kind"] == "dcc" && ctx.get("origin_source").is_some());
    if !desktop {
        return Ok(None);
    }
    let app = ctx["app"].as_str().ok_or_else(invalid)?;
    let id = attrs["instance_id"].as_str().ok_or_else(invalid)?;
    let pid = dcc_context::requested_pid(attrs.get("pid"))?.ok_or_else(invalid)?;
    if ctx["kind"] != "dcc"
        || !studio::supports_scene_inventory(app)
        || !Uuid::parse_str(id).is_ok_and(|value| !value.is_nil() && value.to_string() == id)
        || attrs["gateway_session"] != id
        || attrs["dcc_lock"] != id
        || attrs["target_online"] != true
        || ctx
            .get("external_resume")
            .is_some_and(|value| !value.is_null())
        || ctx
            .get("origin_source")
            .is_some_and(|source| source != "desktop" && source != app)
        || attrs.get("strict_dcc_routing").is_some_and(|v| v != true)
        || [
            "host_pid",
            "dcc_pid",
            "instance_short",
            "instance_uuid",
            "instanceId",
            "target",
            "dcc_target",
            "dccTarget",
            "dcc_type",
            "gatewaySession",
        ]
        .iter()
        .any(|key| attrs.get(key).is_some() || ctx.get(key).is_some())
        || ["instance_id", "gateway_session", "dcc_lock", "pid"]
            .iter()
            .any(|key| ctx.get(key).is_some())
    {
        return Err(invalid());
    }
    // Desktop emits a display name for an explicit reference. Never resolve
    // names or read IDs from history, attachment metadata or prompt text.
    if let Some(refs) = attrs.get("dcc_refs") {
        let refs = refs.as_array().ok_or_else(invalid)?;
        if refs.len() > 1
            || refs.iter().any(|value| {
                let Some(name) = value.as_str() else {
                    return true;
                };
                name != id
                    && name != app
                    && name.strip_prefix("dcc-target:") != Some(app)
                    && (name.trim().is_empty()
                        || Uuid::parse_str(name).is_ok()
                        || ctx["host"] != name)
            })
        {
            return Err(invalid());
        }
    }
    Ok(Some(Target {
        app: app.to_owned(),
        id: id.to_owned(),
        pid,
    }))
}

/// A label cannot identify an editor. Legacy Studio records may have a
/// gateway ID alone and cannot match a turn with a verified process ID.
fn history_target(context: &Value) -> Option<(&str, &str, Option<u32>)> {
    let (app, id) = studio::bound_target(Some(context))?;
    let attrs = &context["attrs"];
    if app.trim().is_empty()
        || id.trim().is_empty()
        || attrs.get("dcc_lock").is_some_and(|lock| lock != id)
        || target(Some(context)).is_err()
    {
        return None;
    }
    let pid = dcc_context::requested_pid(attrs.get("pid")).ok()?;
    Some((app, id, pid))
}

pub(super) fn scope_history(context: Option<&Value>, messages: &mut [MessageRecord]) {
    let current = context.and_then(history_target);
    for message in messages {
        if message.context.as_ref().is_some_and(|prior| {
            prior["kind"] == "dcc" && (current.is_none() || history_target(prior) != current)
        }) {
            message.context = None;
        }
    }
}

impl Target {
    pub(super) async fn launch(&self, state: &AppState) -> Result<String, ServerError> {
        state.require_dcc(Some(&self.id), Operation::Read)?;
        dcc_context::verified_launch(state, &self.app, &self.id, self.pid).await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RuntimeQuery {
    app: String,
    instance_id: String,
    host_pid: u32,
}

/// Preflight a new conversation without starting a runner, loading a skill or
/// issuing any grant. Dispatch rechecks both the runtime and the registration.
pub(super) async fn runtime(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<RuntimeQuery>,
) -> Result<Response, ServerError> {
    engine_selection::local(&state)?;
    let RuntimeQuery {
        app,
        instance_id,
        host_pid,
    } = query;
    if host_pid == 0
        || !studio::supports_scene_inventory(&app)
        || !Uuid::parse_str(&instance_id).is_ok_and(|v| !v.is_nil() && v.to_string() == instance_id)
    {
        return Err(invalid());
    }
    let directory = custom_agents::for_agent(&state, &id).await?;
    let agent = directory.agent(&id)?;
    state.require_provider(agent, Operation::Read)?;
    require_scoped_runtime(&state, &directory, agent).await?;
    if local_runtime_discovery(&state, false)
        .await
        .and_then(|item| item.available(&id))
        == Some(false)
    {
        return Err(ServerError::InvalidRequest(
            "This local runtime is not ready for a new conversation".into(),
        ));
    }
    let entry = &agent.entrypoints["acp"];
    let protocol = if is_claude_cli(entry) {
        "claude-cli"
    } else {
        "codex-app-server"
    };
    Target {
        app: app.clone(),
        id: instance_id.clone(),
        pid: host_pid,
    }
    .launch(&state)
    .await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "agent_id":id,"app":app,"instance_id":instance_id,"host_pid":host_pid,
            "protocol":protocol,"scope":"bound-read"
        })),
    )
        .into_response())
}

pub(super) async fn require_scoped_runtime(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
) -> Result<(), ServerError> {
    let entry = agent.entrypoints.get("acp").ok_or(ServerError::Forbidden)?;
    // Generic ACP, shell and remote drivers can retain their own MCP servers.
    // Never downgrade a pinned turn to an unscoped runtime.
    if entry.endpoint.is_some()
        || entry.command.as_ref().is_none_or(Vec::is_empty)
        || !(is_claude_cli(entry) || codex_app_server::matches(entry))
        || agent.capabilities.mcp == Capability::Unsupported
        || agent.capabilities.tools == Capability::Unsupported
    {
        return Err(ServerError::InvalidRequest(
            "This runtime cannot enforce an instance-bound DCC read".into(),
        ));
    }
    // A context can narrow an existing provider grant, never add one. The
    // actual Desktop lead declares a streamable-http Gateway, outside Studio.
    let mut authorized = false;
    let gateway = state.dcc_mcp_adapter.base_url();
    if let Some(provider) = entry.extra.get("studio_dcc_agent") {
        let dcc = directory.agent(provider.as_str().ok_or(ServerError::Forbidden)?)?;
        state.require_provider(dcc, Operation::Read)?;
        let endpoint = dcc.entrypoints.get("mcp").and_then(entrypoint_endpoint);
        if dcc.agent_type != AgentType::DccMcp
            || endpoint
                .as_deref()
                .is_none_or(|url| url.trim_end_matches('/').trim_end_matches("/mcp") != gateway)
        {
            return Err(ServerError::Forbidden);
        }
        authorized = true;
    }
    let overrides = state.store.plugin_overrides(&agent.id).await?;
    for name in ["dcc", "dcc-mcp", "dcc-mcp-gateway"] {
        let binding = agent
            .mcp_servers
            .items
            .iter()
            .find(|binding| binding.reference == name);
        if !plugin_capability::effective_enabled(&overrides, binding.and_then(|b| b.enabled), name)
        {
            return Err(ServerError::Forbidden);
        }
        if binding.is_some() {
            let server = directory
                .set()
                .mcp_catalog(name)
                .ok_or(ServerError::Forbidden)?;
            let url = server
                .extra
                .get("endpoint")
                .and_then(Value::as_str)
                .and_then(plugins::parse_endpoint)
                .ok_or(ServerError::Forbidden)?;
            if !plugin_capability::transport_supported(agent, server)
                || server.extra.get("token_env").is_some()
                || url.as_str().trim_end_matches('/').trim_end_matches("/mcp") != gateway
            {
                return Err(ServerError::Forbidden);
            }
            authorized = true;
        }
    }
    if !authorized {
        return Err(ServerError::AccessDenied(
            "No enabled gateway for this DCC runtime".into(),
        ));
    }
    Ok(())
}

/// Only an owner-local runtime that already discovers the user's model catalog
/// can use the provider settings behind that catalog. Never read credentials in
/// CueMesh or project them into argv, manifests, events or the panel.
fn owner_model_settings(state: &AppState, entry: &cuemesh_manifest::Entrypoint) -> bool {
    engine_selection::local(state).is_ok()
        && state.allows_anonymous_owner()
        && state.deployment.as_ref().is_some_and(|contract| {
            let servers = &contract.accessible_resources.mcp_servers;
            contract.read_only() && servers.len() == 1 && servers.contains_key("dcc")
        })
        && !state.resource_policy.configured()
        && state.local_discovery.is_some()
        && is_claude_cli(entry)
        && entry.extra.get("discover_models").and_then(Value::as_bool) == Some(true)
        && !entry.extra.contains_key("models")
        && !entry.extra.contains_key("claude_config_dir")
        && !entry.extra.contains_key("env")
        && entry.command.as_deref().is_some_and(
            |args| matches!(args, [program] if program == "claude" || program == "claude.exe"),
        )
}

/// Keep the instance's isolated MCP connection, no shell, no project or local
/// settings, no user hooks, and no slash commands. Never retry on auth failure.
pub(super) fn claude_entry(
    state: &AppState,
    entry: &cuemesh_manifest::Entrypoint,
) -> cuemesh_manifest::Entrypoint {
    let user_settings = owner_model_settings(state, entry);
    let mut entry = entry.clone();
    entry.extra.insert("tools".into(), json!(""));
    entry.extra.insert("disable_all_hooks".into(), json!(true));
    if let Some(command) = &mut entry.command {
        command.extend([
            "--disable-slash-commands".into(),
            "--setting-sources".into(),
            if user_settings {
                "user".into()
            } else {
                String::new()
            },
        ]);
    }
    entry
}

/// Keep tool isolation and admission together for the lifetime of this turn.
pub(super) async fn codex_connection(
    state: Option<&AppState>,
    task: &TaskRecord,
    entry: &mut cuemesh_manifest::Entrypoint,
    has_extra_servers: bool,
) -> Result<Option<studio_mcp::Connection>, ServerError> {
    if Binding::for_task(task)?.is_none() {
        return Ok(None);
    }
    if has_extra_servers {
        return Err(ServerError::Forbidden);
    }
    let state = state.ok_or(ServerError::Forbidden)?;
    let connection = studio_mcp::Connection::open(state, Some(task))
        .await?
        .ok_or(ServerError::DccTargetChanged)?;
    connection.restrict_codex(entry)?;
    Ok(Some(connection))
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Binding {
    pub target: Target,
    launch: String,
}

impl Binding {
    pub(super) fn for_task(task: &TaskRecord) -> Result<Option<Self>, ServerError> {
        let launch = task
            .deployment_admission
            .as_ref()
            .and_then(|all| all.get(&task.agent_id))
            .and_then(|snapshot| snapshot.get("dcc_registration"));
        match (target(task.context.as_ref())?, launch) {
            (None, None) => Ok(None),
            (Some(target), Some(Value::String(launch))) if task.session_id.is_some() => {
                Ok(Some(Self {
                    target,
                    launch: launch.clone(),
                }))
            }
            _ => Err(ServerError::DccTargetChanged),
        }
    }

    pub(super) async fn verify(&self, state: &AppState) -> Result<(), ServerError> {
        if self.target.launch(state).await? != self.launch {
            return Err(ServerError::DccTargetChanged);
        }
        Ok(())
    }

    /// The URL alone is not a grant. Bind each read to the current claim and
    /// lane, even when another surface shares the same personal session.
    pub(super) async fn check_run(
        &self,
        state: &AppState,
        task: &TaskRecord,
    ) -> Result<(), ServerError> {
        let session = task.session_id.as_deref().ok_or(ServerError::Forbidden)?;
        let lane = session_runtime::key(session, task);
        let bound = state
            .runtime_sessions
            .bound_task(&lane)
            .await
            .ok_or(ServerError::Forbidden)?;
        let live = state
            .store
            .get_task(&task.id)
            .await?
            .ok_or(ServerError::Forbidden)?;
        // Store::get_task intentionally omits the private deployment ledger.
        // Only the claimed task bound to this lane carries the server's pin.
        if task.lease_generation <= 0
            || Self::for_task(&bound)?.as_ref() != Some(self)
            || !state.accounts.owns_scope(&state.scope).await
            || task.lease_owner.is_none()
            || !state
                .store
                .get_session(session)
                .await?
                .is_some_and(|s| s.status == "open")
            || !live
                .lease_until
                .as_deref()
                .and_then(|until| chrono::DateTime::parse_from_rfc3339(until).ok())
                .is_some_and(|until| until > Utc::now())
            || state.store.taken_over(&task.id).await?
        {
            return Err(ServerError::Forbidden);
        }
        for owner in [&bound, &live] {
            if owner.status != "running"
                || owner.id != task.id
                || owner.agent_id != task.agent_id
                || owner.session_id != task.session_id
                || owner.thread_id != task.thread_id
                || owner.attempts != task.attempts
                || owner.worker_id != task.worker_id
                || owner.lease_generation != task.lease_generation
                || owner.lease_owner != task.lease_owner
                || target(owner.context.as_ref())?.as_ref() != Some(&self.target)
            {
                return Err(ServerError::DccTargetChanged);
            }
        }
        runtime_policy::ensure_session_not_revoked(
            state.store.as_ref(),
            session,
            &state.account_id,
        )
        .await?;
        let overrides = state.store.plugin_overrides(&task.agent_id).await?;
        if ["dcc", "dcc-mcp", "dcc-mcp-gateway"]
            .iter()
            .any(|id| overrides.get(*id) == Some(&false))
        {
            return Err(ServerError::Forbidden);
        }
        state.require_dcc(Some(&self.target.id), Operation::Read)
    }
}
