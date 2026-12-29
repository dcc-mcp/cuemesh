use super::*;
use cuemesh_core::AgentView;
use cuemesh_manifest::AgentManifest;

pub(super) mod assistant_home;

async fn profile(state: &AppState, id: &str) -> Result<(i64, AgentView), ServerError> {
    let directory = custom_agents::for_agent(state, id).await?;
    profile_in_directory(state, &directory, id).await
}

/// Apply a stored profile to an agent view. Kept separate so the list path can
/// batch all profile reads in one query and apply them here without extra I/O.
fn apply_profile(agent: &mut AgentView, settings: &Value) {
    for (key, target) in [
        ("name", &mut agent.name),
        ("avatar", &mut agent.avatar),
        ("model", &mut agent.model),
        ("description", &mut agent.description),
        ("instructions", &mut agent.instructions),
    ] {
        if let Some(text) = settings[key].as_str() {
            *target = (!text.is_empty()).then(|| text.to_owned());
        }
    }
}

pub(super) async fn profile_in_directory(
    state: &AppState,
    directory: &Directory,
    id: &str,
) -> Result<(i64, AgentView), ServerError> {
    let mut agent = directory.agent_view(id)?;
    if let Ok(manifest) = directory.agent(id) {
        if model_api::is_model_api_agent(manifest) {
            agent.transport = Some("model-api".to_string());
            agent.available = Some(model_api::is_available(
                directory.team(),
                manifest,
                &state.scope,
            ));
        }
    }
    let (revision, settings) = state.store.settings(&format!("agent:{id}")).await?;
    apply_profile(&mut agent, &settings);
    if let Some(limit) = settings
        .get("max_concurrent_runs")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .filter(|value| *value > 0)
    {
        agent.max_concurrent_runs = Some(limit);
    }
    Ok((revision, agent))
}

pub(super) async fn get_agent(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    let (revision, agent) = profile(&state, &id).await?;
    Ok(inbox::revision_response(revision, agent))
}

pub(super) async fn agent_views(state: &AppState) -> Result<Vec<AgentView>, ServerError> {
    let directory = custom_agents::directory(state).await?;
    // One query for every agent profile instead of one per agent. The earlier
    // loop took the store lock once per agent, which made concurrent list
    // requests queue behind each other even when each read was cheap.
    let keys: Vec<String> = directory
        .team()
        .agents
        .iter()
        .map(|agent| format!("agent:{}", agent.id))
        .collect();
    let profiles = state.store.settings_many(&keys).await?;
    let mut agents = Vec::with_capacity(directory.team().agents.len());
    for (manifest, settings) in directory.team().agents.iter().zip(profiles) {
        let mut agent = directory.agent_view(&manifest.id)?;
        if let Ok(manifest) = directory.agent(&manifest.id) {
            if model_api::is_model_api_agent(manifest) {
                agent.transport = Some("model-api".to_string());
                agent.available = Some(model_api::is_available(
                    directory.team(),
                    manifest,
                    &state.scope,
                ));
            }
        }
        apply_profile(&mut agent, &settings);
        if let Some(limit) = settings
            .get("max_concurrent_runs")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0)
        {
            agent.max_concurrent_runs = Some(limit);
        }
        agents.push(agent);
    }
    Ok(agents)
}

pub(super) async fn instructions(
    state: &AppState,
    agent: &AgentManifest,
) -> Result<Option<String>, ServerError> {
    let (_, settings) = state.store.settings(&format!("agent:{}", agent.id)).await?;
    Ok(match settings["instructions"].as_str() {
        Some(text) => (!text.is_empty()).then(|| text.to_owned()),
        None => agent.instructions.clone(),
    })
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentPatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    avatar: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_max_concurrent_runs",
        skip_serializing_if = "Option::is_none"
    )]
    max_concurrent_runs: Option<Option<usize>>,
}

fn present_max_concurrent_runs<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Option<usize>>, D::Error> {
    Option::<usize>::deserialize(input).map(Some)
}

pub(super) async fn patch_agent(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(patch): Json<AgentPatch>,
) -> Result<Response, ServerError> {
    custom_agents::for_agent(&state, &id).await?.agent(&id)?;
    validate_profile([
        patch.name.as_ref(),
        patch.avatar.as_ref(),
        patch.description.as_ref(),
        patch.instructions.as_ref(),
    ])?;
    if let Some(model) = patch.model.as_deref() {
        if model.len() > 160 || model.chars().any(char::is_control) {
            return Err(ServerError::InvalidRequest(
                "agent model is too long or contains control characters".into(),
            ));
        }
    }
    if patch.max_concurrent_runs == Some(Some(0)) {
        return Err(ServerError::InvalidRequest(
            "max_concurrent_runs must be a positive integer".into(),
        ));
    }
    let revision = inbox::revision_header(&headers)?;
    let patch = serde_json::to_value(patch)?;
    if patch.as_object().is_some_and(serde_json::Map::is_empty) {
        return Err(ServerError::InvalidRequest(
            "provide at least one profile field".into(),
        ));
    }
    state
        .store
        .merge_settings(&format!("agent:{id}"), revision, patch)
        .await?;
    scheduler::Health::configure(&state).await;
    get_agent(accounts::ScopedState(state), Path(id)).await
}

pub(super) fn validate_profile(fields: [Option<&String>; 4]) -> Result<(), ServerError> {
    for (value, limit) in fields.into_iter().zip([240, 4096, 4096, 64 * 1024]) {
        if value.is_some_and(|value| value.len() > limit || value.contains('\0')) {
            return Err(ServerError::InvalidRequest(
                "agent profile field is too long or contains NUL".into(),
            ));
        }
    }
    Ok(())
}

const PROBE_SOURCE: &str = "provider-check";
const PROBE_REPLY: &str = "CUEMESH_PROVIDER_OK";

fn launched_provider(agent: &AgentManifest) -> Result<&cuemesh_manifest::Entrypoint, ServerError> {
    agent
        .entrypoints
        .get("acp")
        .ok_or_else(|| ServerError::NotFound(agent.id.clone()))
}

fn command_installed(entrypoint: &cuemesh_manifest::Entrypoint) -> Option<bool> {
    let command = entrypoint.command.as_ref()?.first()?;
    Some(runtime_discovery::resolve_command(command).is_some())
}

async fn operation(state: &AppState, task: &TaskRecord) -> Result<Value, ServerError> {
    let status = match task.status.as_str() {
        "completed"
            if run_output(state, task)
                .await?
                .is_some_and(|text| text.trim() == PROBE_REPLY) =>
        {
            "succeeded"
        }
        "completed" | "failed" | "cancelled" => "failed",
        "queued" | "retry_wait" => "queued",
        _ => "running",
    };
    Ok(json!({
        "id": task.id, "kind": "provider.check", "provider_id": task.agent_id,
        "state": status, "checked_at": task.completed_at,
        "result": (status == "succeeded").then(|| json!({"health_status":"ready","auth_status":"ready"})),
        "error": (status == "failed").then(|| json!({"code":"probe_failed","message":"The configured runtime did not complete the probe."})),
    }))
}

async fn provider(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
    tasks: &[TaskRecord],
) -> Result<Value, ServerError> {
    if model_api::is_model_api_agent(agent) {
        let configured = directory.team().resolve_model_api(agent).is_ok();
        let available = model_api::is_available(directory.team(), agent, &state.scope);
        let latest = tasks
            .iter()
            .filter(|task| task.agent_id == agent.id && task.source == PROBE_SOURCE)
            .max_by_key(|task| (&task.created_at, &task.id));
        let operation = match latest {
            Some(task) => operation(state, task).await?,
            None => Value::Null,
        };
        let ready = available && operation["state"] == "succeeded";
        let health = if !available {
            "unavailable"
        } else if ready {
            "ready"
        } else if operation["state"] == "failed" {
            "unhealthy"
        } else {
            "unknown"
        };
        return Ok(json!({
            "id": agent.id,
            "agent_id": agent.id,
            "provider": agent.provider,
            "name": agent.name.as_deref().unwrap_or(&agent.id),
            "device_id": "local",
            "runtime_kind": "model-api",
            "installed": available,
            "configuration_status": if configured { "configured" } else { "unconfigured" },
            "health_status": health,
            "auth_status": if ready { "ready" } else if available { "configured" } else { "missing_token" },
            "checked_at": operation["checked_at"],
            "last_operation": operation,
            "actions": if available { vec!["check"] } else { vec![] },
        }));
    }
    let entrypoint = launched_provider(agent)?;
    let installed = command_installed(entrypoint);
    let configured = if openmausbot::matches(entrypoint) {
        openmausbot::configured(&state.scope)
    } else {
        installed.is_some() || entrypoint_endpoint(entrypoint).is_some()
    };
    let latest = tasks
        .iter()
        .filter(|task| task.agent_id == agent.id && task.source == PROBE_SOURCE)
        .max_by_key(|task| (&task.created_at, &task.id));
    let operation = match latest {
        Some(task) => operation(state, task).await?,
        None => Value::Null,
    };
    let ready = configured && installed != Some(false) && operation["state"] == "succeeded";
    let health = if !configured || installed == Some(false) {
        "unavailable"
    } else if ready {
        "ready"
    } else if operation["state"] == "failed" {
        "unhealthy"
    } else {
        "unknown"
    };
    Ok(json!({
        "id": agent.id, "agent_id": agent.id, "provider": agent.provider,
        "name": agent.name.as_deref().unwrap_or(&agent.id), "device_id": "local",
        "runtime_kind": if installed.is_some() { "command" } else { "http" },
        "installed": installed, "configuration_status": if configured { "configured" } else { "unconfigured" },
        "health_status": health, "auth_status": if ready { "ready" } else { "unknown" },
        "checked_at": operation["checked_at"], "last_operation": operation,
        "actions": if configured && installed != Some(false) { vec!["check"] } else { vec![] },
    }))
}

pub(super) async fn list_providers(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let tasks = state.store.list_tasks().await?;
    let mut providers = Vec::new();
    let directory = custom_agents::directory(&state).await?;
    for agent in &directory.team().agents {
        if agent.entrypoints.contains_key("acp") || model_api::is_model_api_agent(agent) {
            providers.push(provider(&state, &directory, agent, &tasks).await?);
        }
    }
    Ok(Json(
        json!({ "providers": providers, "installed_commands": runtime_discovery::installed_commands() }),
    ))
}

pub(super) async fn get_provider(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    let agent = directory.agent(&id)?;
    Ok(Json(
        provider(&state, &directory, agent, &state.store.list_tasks().await?).await?,
    ))
}

pub(super) async fn check_provider(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    let agent = directory.agent(&id)?;
    if model_api::is_model_api_agent(agent) {
        let available = model_api::is_available(directory.team(), agent, &state.scope);
        if !available {
            return Err(ServerError::InvalidRequest(
                "model-api provider is missing valid config or token".into(),
            ));
        }
    } else {
        let entrypoint = launched_provider(agent)?;
        if openmausbot::matches(entrypoint) && !openmausbot::configured(&state.scope) {
            return Err(ServerError::InvalidRequest(openmausbot::SETUP.into()));
        }
        if command_installed(entrypoint).map_or_else(
            || entrypoint_endpoint(entrypoint).is_none(),
            |installed| !installed,
        ) {
            return Err(ServerError::InvalidRequest(
                "provider has no available runtime".into(),
            ));
        }
    }
    let session = open_session_for_agent(&state, &id).await?;
    let task = enqueue_prompt(
        &state,
        &session,
        &format!("Reply exactly {PROBE_REPLY}. Do not call any tools."),
        PROBE_SOURCE,
        None,
    )
    .await?;
    Ok((StatusCode::ACCEPTED, Json(operation(&state, &task).await?)))
}

pub(super) async fn get_operation(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let task = state
        .store
        .get_task(&id)
        .await?
        .filter(|task| task.source == PROBE_SOURCE)
        .ok_or(ServerError::NotFound(id))?;
    Ok(Json(operation(&state, &task).await?))
}

fn device(state: &AppState) -> Value {
    let mut value = json!({
        "id": "local", "instance_id": state.instance_id, "mode": state.mode,
        "os": std::env::consts::OS, "architecture": std::env::consts::ARCH,
        "status": "available", "storage": "localfs",
    });
    if let Ok(policy) = state.policy() {
        policy.node("local").annotate(&mut value);
    } else {
        value["access_mode"] = json!("disabled");
        value["access_source"] = json!("policy_unavailable");
    }
    value
}

pub(super) async fn list_devices(State(state): State<AppState>) -> Json<Value> {
    Json(json!({ "devices": [device(&state)] }))
}

pub(super) async fn get_device(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    if id != "local" {
        return Err(ServerError::NotFound(id));
    }
    Ok(Json(device(&state)))
}

pub(super) async fn export_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_session(&state, &id).await?;
    let messages: Vec<_> = state
        .store
        .list_messages(&id)
        .await?
        .into_iter()
        .filter(|message| matches!(message.role.as_str(), "user" | "assistant"))
        .map(|message| {
            json!({
                "role": message.role, "content": message.content, "created_at": message.created_at,
            })
        })
        .collect();
    Ok(Json(json!({
        "agent_id": session.agent_id, "source": "cuemesh", "external_id": id,
        "messages": messages,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConnectionInput {
    agent_id: String,
    plugin_id: String,
}

fn connection_id(agent_id: &str, plugin_id: &str) -> String {
    hex::encode(json!([agent_id, plugin_id]).to_string())
}

fn decode_connection(id: &str) -> Result<(String, String), ServerError> {
    if id.len() <= 8192 {
        if let Some(pair) = hex::decode(id)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            return Ok(pair);
        }
    }
    Err(ServerError::NotFound(id.into()))
}

async fn connection_view(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
    binding: &cuemesh_manifest::McpBinding,
    overrides: &std::collections::BTreeMap<String, bool>,
) -> Result<Value, ServerError> {
    let plugin = &binding.reference;
    let entry = directory
        .set()
        .mcp_catalog(plugin)
        .ok_or_else(|| ServerError::NotFound("MCP binding".into()))?;
    let ceiling = state.policy()?.plugin(agent, plugin);
    let (enabled, effective) = crate::plugin_capability::effective_capability_for(
        state, agent, binding, entry, overrides, &ceiling,
    )
    .await;
    let can_toggle = ceiling.access_mode != crate::resource_access::Mode::Disabled
        && plugins::require_binding(directory, &agent.id, plugin).is_ok();
    let access = ceiling.binding(plugin, enabled);
    Ok(json!({
        "access_mode": access.access_mode,
        "access_source": access.access_source,
        "id": connection_id(&agent.id, plugin), "kind": "mcp_binding",
        "agent_id": agent.id, "plugin_id": plugin, "name": entry.name.as_ref().unwrap_or(plugin),
        "enabled": enabled,
        "can_toggle": can_toggle,
        "health_status": match effective {
            crate::plugin_capability::EffectiveCapability::Callable => "callable",
            _ => "unknown",
        },
        "effective_capability": effective,
    }))
}

async fn connection(
    state: &AppState,
    agent_id: &str,
    plugin_id: &str,
) -> Result<Value, ServerError> {
    let directory = custom_agents::for_agent(state, agent_id).await?;
    let agent = directory.agent(agent_id)?;
    let binding = agent
        .mcp_servers
        .items
        .iter()
        .find(|b| b.reference == plugin_id)
        .ok_or_else(|| ServerError::NotFound("MCP binding".into()))?;
    let overrides = state.store.plugin_overrides(agent_id).await?;
    connection_view(state, &directory, agent, binding, &overrides).await
}

pub(super) async fn list_connections(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let mut connections = Vec::new();
    let directory = custom_agents::directory(&state).await?;
    for agent in &directory.team().agents {
        if agent.mcp_servers.items.is_empty() {
            continue;
        }
        let overrides = state.store.plugin_overrides(&agent.id).await?;
        for binding in &agent.mcp_servers.items {
            if directory.set().mcp_catalog(&binding.reference).is_some() {
                connections
                    .push(connection_view(&state, &directory, agent, binding, &overrides).await?);
            }
        }
    }
    Ok(Json(json!({
        "connections": connections,
        "channels": list_channels(accounts::ScopedState(state)).await.0["channels"],
    })))
}

pub(super) async fn get_connection(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let (agent_id, plugin_id) = decode_connection(&id)?;
    Ok(Json(connection(&state, &agent_id, &plugin_id).await?))
}

pub(super) async fn connect(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(input): Json<ConnectionInput>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &input.agent_id).await?;
    plugins::require_connectable(&directory, &input.agent_id, &input.plugin_id)?;
    plugins::set_enabled(&state, &input.agent_id, &input.plugin_id, true).await?;
    Ok(Json(
        connection(&state, &input.agent_id, &input.plugin_id).await?,
    ))
}

pub(super) async fn disconnect(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<StatusCode, ServerError> {
    let (agent_id, plugin_id) = decode_connection(&id)?;
    let directory = custom_agents::for_agent(&state, &agent_id).await?;
    plugins::require_binding(&directory, &agent_id, &plugin_id)?;
    plugins::set_enabled(&state, &agent_id, &plugin_id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Serialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Theme {
    System,
    Light,
    Dark,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkspacePreferences {
    // Omission leaves the field untouched, JSON null clears it. Never
    // serialize raw client data into the store before validation.
    #[serde(default, deserialize_with = "present_home", skip_serializing)]
    assistant_home: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    theme: Option<Theme>,
    #[serde(skip_serializing_if = "Option::is_none")]
    locale: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_default_agent",
        skip_serializing_if = "Option::is_none"
    )]
    default_agent_id: Option<Option<String>>,
    /// Optional per-runtime concurrency overrides (`{ "runtime_id": max_runs }` or `null` to clear).
    #[serde(
        default,
        deserialize_with = "present_scheduler_concurrency",
        skip_serializing_if = "Option::is_none"
    )]
    scheduler_concurrency: Option<Option<serde_json::Map<String, Value>>>,
}

fn present_home<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(input).map(Some)
}

fn present_scheduler_concurrency<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Option<serde_json::Map<String, Value>>>, D::Error> {
    Option::<serde_json::Map<String, Value>>::deserialize(input).map(Some)
}

fn present_default_agent<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(input).map(Some)
}

pub(super) async fn preferred_agent_id(state: &AppState) -> Result<Option<String>, ServerError> {
    let (_, settings) = state.store.settings("preferences").await?;
    Ok(settings["default_agent_id"].as_str().map(str::to_owned))
}

fn preferences_response(revision: i64, stored: Value) -> Response {
    let scheduler_concurrency = stored
        .get("scheduler_concurrency")
        .and_then(Value::as_object)
        .map(|overrides| {
            overrides
                .iter()
                .filter(|(_, value)| value.as_u64().is_some_and(|limit| limit > 0))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<serde_json::Map<String, Value>>()
        })
        .unwrap_or_default();
    // An omitted field denotes an older server to linked Desktop clients.
    // Null keeps synchronization available without exposing invalid history.
    let response = json!({
        "theme": stored["theme"].as_str().unwrap_or("system"),
        "locale": stored["locale"].as_str().filter(|value| !value.is_empty()),
        "default_agent_id": stored["default_agent_id"].as_str(),
        "scheduler_concurrency": scheduler_concurrency,
        "assistant_home": stored.get("assistant_home").and_then(assistant_home::project),
    });
    inbox::revision_response(revision, response)
}

pub(super) async fn get_preferences(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Response, ServerError> {
    let (revision, stored) = state.store.settings("preferences").await?;
    Ok(preferences_response(revision, stored))
}

pub(super) async fn patch_preferences(
    accounts::ScopedState(state): accounts::ScopedState,
    headers: HeaderMap,
    Json(input): Json<WorkspacePreferences>,
) -> Result<Response, ServerError> {
    if input.theme.is_none()
        && input.locale.is_none()
        && input.default_agent_id.is_none()
        && input.scheduler_concurrency.is_none()
        && input.assistant_home.is_none()
    {
        return Err(ServerError::InvalidRequest(
            "provide a theme, locale, default agent, scheduler concurrency or assistant_home"
                .into(),
        ));
    }
    if let Some(Some(concurrency)) = &input.scheduler_concurrency {
        scheduler::validate_concurrency_settings(&Value::Object(concurrency.clone()))
            .map_err(|message| ServerError::InvalidRequest(message.into()))?;
    }
    if let Some(Some(id)) = &input.default_agent_id {
        conversations::identifier(id, "default_agent_id")?;
        custom_agents::for_agent(&state, id).await?.agent(id)?;
    }
    if input.locale.as_ref().is_some_and(|locale| {
        !locale.is_empty()
            && (locale.len() > 35
                || locale.split('-').any(|part| {
                    part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_alphanumeric())
                }))
    }) {
        return Err(ServerError::InvalidRequest("invalid locale".into()));
    }
    let expected = inbox::revision_header(&headers)?;
    let mut patch = serde_json::to_value(&input)?;
    if let Some(home) = input.assistant_home {
        let (current, stored) = state.store.settings("preferences").await?;
        if current != expected {
            return Err(PersistError::StaleRevision.into());
        }
        patch["assistant_home"] = assistant_home::patch(home, &stored["assistant_home"])
            .ok_or_else(|| {
                ServerError::InvalidRequest("invalid assistant_home preferences".into())
            })?;
    }
    let (revision, stored) = state
        .store
        .merge_settings("preferences", expected, patch)
        .await?;
    scheduler::Health::configure(&state).await;
    Ok(preferences_response(revision, stored))
}
