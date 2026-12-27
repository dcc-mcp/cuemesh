//! Owner-only gateway bindings to existing CueMesh services.
use crate::{
    accounts::DEFAULT_ACCOUNT_ID, conversations, custom_agents,
    external_sessions::ExternalProviderRegistry, model_api, runtime_registry::RuntimeRegistry,
    session_runtime, work_trackers, AppState, ServerError,
};
use axum::{http::StatusCode, response::IntoResponse};
use cuemesh_core::runtime_registry::{CustomRuntimeKind, RuntimeDirection};
use cuemesh_manifest::{AgentManifest, AgentType, Capability, ManifestSet};
use cuemesh_persist::PersistError;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

const PREFIX: &str = "cmgw-local-";
const INVALID: StatusCode = StatusCode::BAD_REQUEST;
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const UNSUPPORTED: StatusCode = StatusCode::NOT_IMPLEMENTED;
const CONFLICT: StatusCode = StatusCode::CONFLICT;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prompt {
    session: String,
    request_id: String,
    prompt: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tools {
    server_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    limit: Option<usize>,
}

fn parse<T: DeserializeOwned>(input: Value) -> Result<T, StatusCode> {
    if !input.is_object() {
        return Err(INVALID);
    }
    serde_json::from_value(input).map_err(|_| INVALID)
}

fn status(error: ServerError) -> StatusCode {
    error.into_response().status()
}

#[cfg(test)]
async fn invoke(
    state: &AppState,
    target: &str,
    capability: &str,
    scope: &str,
    input: Value,
) -> Result<Value, StatusCode> {
    invoke_metered(state, target, capability, scope, input, None).await
}

#[cfg(test)]
pub(crate) async fn pin_for_test(
    state: &AppState,
    target: &str,
    scope: &str,
    session: &str,
) -> Result<String, StatusCode> {
    let directory = custom_agents::for_agent(state, target)
        .await
        .map_err(status)?;
    let fingerprint = runtime_fingerprint(directory.set(), target)?;
    let id = format!(
        "{PREFIX}{}",
        conversations::digest(&json!([scope, session]))
    );
    pin(state, &format!("gateway.local.{id}"), target, &fingerprint).await?;
    Ok(id)
}

pub(super) async fn invoke_metered(
    state: &AppState,
    target: &str,
    capability: &str,
    scope: &str,
    input: Value,
    attempt: Option<&mut super::Attempt>,
) -> Result<Value, StatusCode> {
    if state.account_id != DEFAULT_ACCOUNT_ID {
        return Err(StatusCode::FORBIDDEN);
    }
    if !super::valid(target) || target.starts_with(PREFIX) || scope.trim().is_empty() {
        return Err(INVALID);
    }
    match capability {
        "agent.prompt" => prompt(state, target, scope, parse(input)?, attempt).await,
        "tools.list" => tools(state, target, scope, parse(input)?).await,
        "work.list" => work(state, target, scope, parse(input)?).await,
        "external.providers" => {
            if input != json!({}) {
                return Err(INVALID);
            }
            let directory = custom_agents::for_agent(state, target)
                .await
                .map_err(status)?;
            enabled_agent(directory.set(), target)?;
            // No probing of the owner's home or identity, even for availability.
            let providers: Vec<_> = ExternalProviderRegistry::default_registry()
                .all()
                .iter()
                .map(|provider| {
                    let d = provider.descriptor();
                    json!({"id":d.id,"aliases":d.aliases,"display_name":d.display_name,
                        "icon_id":d.icon_id,"capabilities":d.capabilities})
                })
                .collect();
            Ok(json!({"providers":providers}))
        }
        _ => Err(UNSUPPORTED),
    }
}

/// The checkpoint stores only a registry ID and a digest. A concurrent first
/// writer wins, and all other callers must match that exact choice.
async fn pin(
    state: &AppState,
    key: &str,
    target: &str,
    fingerprint: &str,
) -> Result<(), StatusCode> {
    let expected = json!({"target":target,"fingerprint":fingerprint});
    let (revision, mut actual) = state.store.settings(key).await.map_err(|_| UNAVAILABLE)?;
    if revision == 0 {
        match state.store.replace_settings(key, 0, expected.clone()).await {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) => {
                actual = state.store.settings(key).await.map_err(|_| UNAVAILABLE)?.1;
            }
            Err(_) => return Err(UNAVAILABLE),
        }
    }
    (actual == expected).then_some(()).ok_or(CONFLICT)
}

fn enabled_agent<'a>(set: &'a ManifestSet, target: &str) -> Result<&'a AgentManifest, StatusCode> {
    let mut agents = set.team.agents.iter().filter(|a| a.id == target);
    let agent = agents.next().ok_or(StatusCode::NOT_FOUND)?;
    if agents.next().is_some() {
        return Err(CONFLICT);
    }
    if agent.enabled == Some(false) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(agent)
}

fn runtime_fingerprint(set: &ManifestSet, target: &str) -> Result<String, StatusCode> {
    let agent = enabled_agent(set, target)?;
    if agent.capabilities.sessions == Capability::Unsupported
        || (agent.tags.iter().any(|tag| tag == "custom-runtime")
            && !agent.tags.iter().any(|tag| tag == "chat-enabled"))
    {
        return Err(UNSUPPORTED);
    }
    let destination = if model_api::is_model_api_agent(agent) {
        let resolved = set.team.resolve_model_api(agent).map_err(|_| UNAVAILABLE)?;
        json!([
            resolved.base_url,
            resolved.token_env,
            resolved.allowed_models
        ])
    } else {
        let acp = agent.entrypoints.get("acp").ok_or(UNSUPPORTED)?;
        if agent.capabilities.acp != Capability::Supported
            || !session_runtime::managed_stdio(acp)
            || acp.extra.contains_key("studio_dcc_agent")
            || acp.extra.contains_key("permission_mode")
        {
            return Err(UNSUPPORTED);
        }
        let cwd = crate::entrypoint_cwd(acp);
        if acp.extra.contains_key("cwd") && cwd.is_none() {
            return Err(UNAVAILABLE);
        }
        json!(cwd)
    };
    Ok(conversations::digest(&json!([agent, destination])))
}

/// Called at the end of custom_agents::for_agent after registry projection.
/// Re-resolve the manifest on every lookup, including after a scheduler restart.
/// The synthetic ID also separates the personal context and diary directories.
pub(crate) async fn project(
    state: &AppState,
    id: &str,
    set: &mut ManifestSet,
) -> Result<bool, ServerError> {
    let Some(suffix) = id.strip_prefix(PREFIX) else {
        return Ok(false);
    };
    if state.account_id != DEFAULT_ACCOUNT_ID
        || suffix.len() != 64
        || !suffix.bytes().all(|b| b.is_ascii_hexdigit())
        || set.agent(id).is_some()
    {
        return Err(ServerError::Forbidden);
    }
    let (_, checkpoint) = state.store.settings(&format!("gateway.local.{id}")).await?;
    let target = checkpoint["target"]
        .as_str()
        .ok_or(ServerError::Forbidden)?;
    let fingerprint = runtime_fingerprint(set, target).map_err(|_| ServerError::Forbidden)?;
    if checkpoint["fingerprint"] != fingerprint {
        return Err(ServerError::Conflict("gateway runtime changed".into()));
    }
    let mut agent = set.agent(target).ok_or(ServerError::Forbidden)?.clone();
    agent.id = id.to_owned();
    if let Some(entry) = agent.entrypoints.get_mut("acp") {
        // spawn_agent_process disables implicit permission selection for this
        // class of processes. Real permission requests still use run approvals.
        entry
            .extra
            .insert("local_runtime_default".into(), json!(true));
    }
    set.team.agents.push(agent);
    Ok(true)
}

struct CancelOnDrop<'a> {
    state: &'a AppState,
    run: Option<String>,
}

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(run) = self.run.take() {
            let state = self.state.clone();
            tokio::spawn(async move {
                let _ = conversations::request_cancel(&state, &run).await;
            });
        }
    }
}

async fn prompt(
    state: &AppState,
    target: &str,
    scope: &str,
    input: Prompt,
    attempt: Option<&mut super::Attempt>,
) -> Result<Value, StatusCode> {
    if !super::valid(&input.session) || !super::valid(&input.request_id) {
        return Err(INVALID);
    }
    conversations::validate_prompt(&input.prompt).map_err(status)?;
    let directory = custom_agents::for_agent(state, target)
        .await
        .map_err(status)?;
    let fingerprint = runtime_fingerprint(directory.set(), target)?;
    let id = format!(
        "{PREFIX}{}",
        conversations::digest(&json!([scope, input.session]))
    );
    pin(state, &format!("gateway.local.{id}"), target, &fingerprint).await?;
    // bind_channel_session creates the session and its mapping atomically.
    // Never accept a CueMesh session ID as an existing transcript reference.
    let session = crate::open_channel_session(state, &id, "gateway.local", &id)
        .await
        .map_err(status)?;
    if session.status != "open" || session.agent_id != id {
        return Err(CONFLICT);
    }
    let mut prepared = conversations::prepare_turn(
        state,
        &session,
        conversations::TurnRequest {
            content: &input.prompt,
            source: "gateway.local",
            key: Some(&input.request_id),
            context: None,
            options: Default::default(),
            thread_id: None,
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
        &Default::default(),
    )
    .await
    .map_err(status)?;
    prepared
        .bind_project_if_pending(state, Some(&input.request_id), &Default::default())
        .await
        .map_err(status)?;
    // The regular enqueue_turn wrapper drops the created flag. Only the
    // caller that admitted the run may cancel it if the gateway future drops.
    let (task, created) = state
        .store
        .enqueue_task(
            &prepared.task,
            Some((&input.request_id, &prepared.fingerprint)),
        )
        .await
        .map_err(|e| status(e.into()))?;
    if let Some(a) = attempt {
        if created {
            a.link(&session.id, &task.id);
        } else {
            a.discard();
        }
    }
    let mut cancellation = CancelOnDrop {
        state,
        run: created.then(|| task.id.clone()),
    };
    let mut provenance = prepared.provenance;
    provenance.bound_at = task.created_at.clone();
    provenance.project_dir = task.execution_dir.clone();
    crate::session_provenance::record_provenance_if_absent(state, provenance)
        .await
        .map_err(status)?;
    state.scheduler_notify.notify_one();
    let output = conversations::await_output(state, &task)
        .await
        .map_err(status)?;
    cancellation.run = None;
    Ok(json!({"session_id":session.id,"run_id":task.id,"output":output}))
}

async fn tools(
    state: &AppState,
    target: &str,
    scope: &str,
    input: Tools,
) -> Result<Value, StatusCode> {
    if !super::valid(&input.server_id) {
        return Err(INVALID);
    }
    let directory = custom_agents::for_agent(state, target)
        .await
        .map_err(status)?;
    let agent = enabled_agent(directory.set(), target)?;
    if agent.capabilities.tools == Capability::Unsupported
        || agent.capabilities.mcp == Capability::Unsupported
    {
        return Err(UNSUPPORTED);
    }
    let server = directory
        .mcp_server(target, &input.server_id)
        .map_err(|_| StatusCode::NOT_FOUND)?;
    if !server.enabled {
        return Err(StatusCode::FORBIDDEN);
    }
    // Dynamic server discovery can silently change its upstream. Only support
    // the bounded catalog adapter with an explicit, fixed endpoint here.
    if agent.agent_type != AgentType::DccMcp {
        return Err(UNSUPPORTED);
    }
    let mut agent = agent.clone();
    let entry = agent.entrypoints.entry("mcp".into()).or_default();
    let endpoint = match entry.endpoint.as_deref() {
        Some(value) if value.starts_with("env:") => {
            std::env::var(&value[4..]).map_err(|_| UNAVAILABLE)?
        }
        Some(value) => value.to_owned(),
        None => state.dcc_mcp_adapter.base_url().to_owned(),
    };
    validate_url(&endpoint)?;
    entry.endpoint = Some(endpoint);
    let key = conversations::digest(&json!([scope, server.id]));
    let fingerprint =
        conversations::digest(&json!([agent, directory.set().mcp_catalog(&server.id)]));
    pin(
        state,
        &format!("gateway.local.tools.{key}"),
        target,
        &fingerprint,
    )
    .await?;
    let tools = state
        .adapter_for(agent.agent_type)
        .list_tools(&agent, &server.id)
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if tools.status != Capability::Supported {
        return Err(UNAVAILABLE);
    }
    Ok(json!({"agent_id":target,"server_id":server.id,"tools":tools}))
}

fn validate_url(value: &str) -> Result<(), StatusCode> {
    let url = reqwest::Url::parse(value).map_err(|_| UNAVAILABLE)?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none()
        || !(url.scheme() == "https"
            || (url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
    {
        return Err(UNAVAILABLE);
    }
    Ok(())
}

async fn work(
    state: &AppState,
    target: &str,
    scope: &str,
    input: Work,
) -> Result<Value, StatusCode> {
    let limit = input.limit.unwrap_or(30);
    if !(1..=100).contains(&limit) {
        return Err(INVALID);
    }
    let spec = state
        .custom_runtimes
        .get(target)
        .ok_or(StatusCode::NOT_FOUND)?;
    if spec.kind != CustomRuntimeKind::WorkTracker {
        return Err(UNSUPPORTED);
    }
    if !spec.enabled || spec.direction == RuntimeDirection::Inbound {
        return Err(StatusCode::FORBIDDEN);
    }
    let config = &spec.config;
    let field = |name: &str| {
        config[name]
            .as_str()
            .map(str::trim)
            .filter(|v| !v.is_empty())
    };
    let driver = field("driver").ok_or(UNSUPPORTED)?.to_ascii_lowercase();
    // Multica requires the workspace-checked native route. Also exclude unknown
    // drivers, CLI execution and the legacy FPT first-instance lookup.
    if !matches!(
        driver.as_str(),
        "tapd" | "jira" | "github" | "kitsu" | "ayon" | "ftrack" | "generic"
    ) {
        return Err(UNSUPPORTED);
    }
    let base = field("base_url")
        .or_else(|| field("url"))
        .ok_or(UNAVAILABLE)?;
    if driver == "github" && field("base_url").is_none() {
        return Err(UNAVAILABLE);
    }
    validate_url(base)?;
    if let Some(reference) = field("secret_ref").or_else(|| field("token_env")) {
        let name = reference.strip_prefix("env:").unwrap_or(reference);
        if !base.starts_with("https://")
            || model_api::resolve_env_secret(&state.scope, name).is_none()
        {
            return Err(UNAVAILABLE);
        }
    }
    let fingerprint = conversations::digest(&json!([
        spec.id,
        spec.direction,
        spec.auth_mode,
        spec.config
    ]));
    let key = conversations::digest(&json!(scope));
    pin(
        state,
        &format!("gateway.local.work.{key}"),
        target,
        &fingerprint,
    )
    .await?;
    // list_items resolves its own spec. Freeze the validated snapshot in a
    // request-local registry so a simultaneous YAML edit cannot change it.
    let mut snapshot = state.clone();
    snapshot.custom_runtimes = RuntimeRegistry::default();
    snapshot.custom_runtimes.upsert(spec).map_err(status)?;
    let filter = work_trackers::ListItemsFilter {
        limit: Some(limit),
        ..Default::default()
    };
    let mut result = work_trackers::list_items(&snapshot, target, filter)
        .await
        .map_err(status)?;
    if let Some(items) = result["items"].as_array_mut() {
        for item in items.iter_mut().filter_map(Value::as_object_mut) {
            // Tracker session joins and local paths are owner-private.
            item.retain(|k, _| {
                matches!(
                    k.as_str(),
                    "tracker_id"
                        | "external_id"
                        | "kind"
                        | "title"
                        | "description"
                        | "status_state"
                        | "raw_status"
                        | "assignee"
                        | "priority"
                        | "updated_at_ms"
                )
            });
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        routing::{get, post},
        Json, Router,
    };
    use cuemesh_core::Directory;
    use cuemesh_persist::{RelationalStore, Store};
    use std::{sync::Arc, time::Duration};
    use tempfile::TempDir;

    async fn fixture(dir: &TempDir, base: &str) -> AppState {
        let set = ManifestSet {
            files:vec![],
            team:serde_json::from_value(json!({
                "apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{},
                "catalogs":{"mcpServers":[{"id":"scene"},{"id":"off"}]},
                "agents":[
                    {"id":"workbuddy","type":"workbuddy","entrypoints":{"acp":{"command":["codebuddy","--acp"]}},
                     "capabilities":{"sessions":"supported","acp":"supported"}},
                    {"id":"dcc","type":"dcc-mcp","entrypoints":{"mcp":{"endpoint":base}},
                     "mcpServers":{"items":[{"ref":"scene"},{"ref":"off","enabled":false}]},
                     "capabilities":{"tools":"supported","mcp":"supported"}}
                ]
            })).unwrap(),
        };
        let store = RelationalStore::open(&dir.path().join("fixture.db")).unwrap();
        store.migrate().await.unwrap();
        AppState::new(
            Directory::new(set),
            Arc::new(store),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_personal_directory(dir.path().join("personal"))
    }

    async fn listen(app: Router) -> String {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
        format!("http://{addr}")
    }

    fn register(state: &AppState, base: &str, enabled: bool) {
        state.custom_runtimes.upsert(serde_json::from_value(json!({
            "id":"chat","kind":"model-api","name":"Fixture","enabled":enabled,
            "config":{"base_url":base,"model":"test","protocol":"chat","stream":false,"allow_private_base_url":true}
        })).unwrap()).unwrap();
        state
            .custom_runtimes
            .upsert(
                serde_json::from_value(json!({
                    "id":"board","kind":"work-tracker","name":"Board","enabled":enabled,
                    "config":{"driver":"tapd","base_url":base,"workspace_id":"123"}
                }))
                .unwrap(),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn owner_only_strict_inputs_and_metadata_only_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = fixture(&dir, "http://127.0.0.1:1").await;
        for (op, input) in [
            (
                "agent.prompt",
                json!({"session":"s","request_id":"r","prompt":"p","permission_mode":"auto"}),
            ),
            (
                "agent.prompt",
                json!({"session":"s","request_id":"r","prompt":"p","context":{"external_resume":{}}}),
            ),
            ("work.list", json!({"project":"other"})),
            ("work.list", json!({"limit":101})),
            (
                "tools.list",
                json!({"server_id":"scene","url":"https://example.invalid"}),
            ),
            ("external.providers", json!({"home":"other"})),
        ] {
            assert_eq!(
                invoke(&state, "workbuddy", op, "app", input).await,
                Err(INVALID)
            );
        }
        assert_eq!(
            invoke(&state, "dcc", "tools.call", "app", json!({})).await,
            Err(UNSUPPORTED)
        );
        let result = invoke(&state, "workbuddy", "external.providers", "app", json!({}))
            .await
            .unwrap();
        let providers = result["providers"].as_array().unwrap();
        assert!(!providers.is_empty());
        assert!(providers
            .iter()
            .all(|p| p.get("data_roots").is_none() && p.get("available").is_none()));
        state.scope = crate::accounts::AccountScope::new_root(
            state.store.clone(),
            uuid::Uuid::new_v4(),
            "guest",
        );
        assert_eq!(
            invoke(&state, "workbuddy", "external.providers", "app", json!({})).await,
            Err(StatusCode::FORBIDDEN)
        );
    }

    #[tokio::test]
    async fn tracker_rejects_legacy_multica_and_invalid_or_oversized_lists() {
        let dir = tempfile::tempdir().unwrap();
        let base = listen(
            Router::new()
                .route("/invalid/stories", get(|| async { "[{" }))
                .route(
                    "/error/stories",
                    get(|| async { Json(json!({"error":"denied"})) }),
                )
                .route(
                    "/large/stories",
                    get(|| async {
                        let chunks = [
                            vec![b' '; 1024 * 1024],
                            vec![b' '; 1024 * 1024],
                            b"[]".to_vec(),
                        ];
                        axum::body::Body::from_stream(futures_util::stream::iter(
                            chunks.map(Ok::<_, std::convert::Infallible>),
                        ))
                    }),
                ),
        )
        .await;
        let state = fixture(&dir, &base).await;
        for path in ["invalid", "error", "large"] {
            register(&state, &format!("{base}/{path}"), true);
            assert_eq!(
                invoke(&state, "board", "work.list", path, json!({})).await,
                Err(StatusCode::BAD_GATEWAY)
            );
        }
        let mut board = state.custom_runtimes.get("board").unwrap();
        board.config = json!({"driver":"multica","base_url":base});
        state.custom_runtimes.upsert(board).unwrap();
        assert_eq!(
            invoke(&state, "board", "work.list", "app", json!({})).await,
            Err(UNSUPPORTED)
        );
    }

    #[tokio::test]
    async fn tracker_and_mcp_use_existing_read_adapters() {
        let dir = tempfile::tempdir().unwrap();
        let base = listen(
            Router::new()
                .route(
                    "/stories",
                    get(|uri: axum::http::Uri| async move {
                        assert_eq!(uri.query(), Some("workspace_id=123&limit=1"));
                        Json(json!({"data":[{"id":7,"title":"Rig","url":"private"}]}))
                    }),
                )
                .route("/v1/instances", get(|| async { Json(json!({"total":1})) }))
                .route(
                    "/v1/search",
                    post(|| async { Json(json!({"hits":[{"tool_slug":"scene.inspect"}]})) }),
                ),
        )
        .await;
        let state = fixture(&dir, &base).await;
        register(&state, &base, true);
        let work = invoke(&state, "board", "work.list", "app", json!({"limit":1}))
            .await
            .unwrap();
        assert_eq!(work["items"][0]["title"], "Rig");
        assert!(work["items"][0].get("url").is_none());
        assert_eq!(
            invoke(
                &state,
                "dcc",
                "tools.list",
                "app",
                json!({"server_id":"off"})
            )
            .await,
            Err(StatusCode::FORBIDDEN)
        );
        let catalog = invoke(
            &state,
            "dcc",
            "tools.list",
            "app",
            json!({"server_id":"scene"}),
        )
        .await
        .unwrap();
        assert_eq!(catalog["tools"]["items"][0]["name"], "scene.inspect");
        register(&state, "http://127.0.0.1:1", true);
        assert_eq!(
            invoke(&state, "board", "work.list", "app", json!({})).await,
            Err(CONFLICT)
        );
        register(&state, &base, false);
        assert_eq!(
            invoke(&state, "board", "work.list", "app", json!({})).await,
            Err(StatusCode::FORBIDDEN)
        );
    }

    fn send(
        state: &AppState,
        scope: &'static str,
        text: &'static str,
    ) -> tokio::task::JoinHandle<Result<Value, StatusCode>> {
        let state = state.clone();
        tokio::spawn(async move {
            invoke(
                &state,
                "chat",
                "agent.prompt",
                scope,
                json!({"session":"thread","request_id":"r1","prompt":text}),
            )
            .await
        })
    }

    async fn claim(state: &AppState) -> crate::TaskRecord {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(task) = state
                    .store
                    .claim_next_task(&crate::now(), &crate::timestamp_after_seconds(120), "test")
                    .await
                    .unwrap()
                {
                    return task;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn session_survives_restart_isolated_and_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let base = listen(Router::new().route(
            "/chat/completions",
            post(|Json(body): Json<Value>| async move {
                assert_eq!(body["model"], "test");
                assert!(!body.to_string().contains("unrelated private fact"));
                Json(json!({"choices":[{"message":{"content":"hello"}}]}))
            }),
        ))
        .await;
        let state = fixture(&dir, &base).await;
        register(&state, &base, true);
        let memory = dir.path().join("personal/chat");
        std::fs::create_dir_all(&memory).unwrap();
        std::fs::write(memory.join("MEMORY.md"), "unrelated private fact").unwrap();
        let first = send(&state, "a", "hi");
        let duplicate = send(&state, "a", "hi");
        let task = claim(&state).await;
        assert_eq!(task.max_attempts, 1);
        assert!(task.agent_id.starts_with(PREFIX));
        conversations::execute_task(&state, task).await;
        let output = first.await.unwrap().unwrap();
        assert_eq!(output["output"], "hello");
        assert_eq!(duplicate.await.unwrap().unwrap(), output);
        assert_eq!(send(&state, "a", "different").await.unwrap(), Err(CONFLICT));
        drop(state);
        let state = fixture(&dir, &base).await;
        register(&state, &base, true);
        assert_eq!(send(&state, "a", "hi").await.unwrap().unwrap(), output);
        let other = send(&state, "b", "hi");
        conversations::execute_task(&state, claim(&state).await).await;
        let separate = other.await.unwrap().unwrap();
        assert_ne!(separate["session_id"], output["session_id"]);
        assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
        register(&state, "http://127.0.0.1:1", true);
        assert_eq!(send(&state, "a", "hi").await.unwrap(), Err(CONFLICT));
        register(&state, &base, false);
        assert_eq!(
            send(&state, "a", "hi").await.unwrap(),
            Err(StatusCode::NOT_FOUND)
        );
    }

    #[tokio::test]
    async fn only_the_admitting_request_can_cancel_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let state = fixture(&dir, "http://127.0.0.1:1").await;
        register(&state, "http://127.0.0.1:1", true);
        let owner = send(&state, "app", "hi");
        let task = claim(&state).await;
        let duplicate = invoke(
            &state,
            "chat",
            "agent.prompt",
            "app",
            json!({"session":"thread","request_id":"r1","prompt":"hi"}),
        );
        assert!(tokio::time::timeout(Duration::from_millis(50), duplicate)
            .await
            .is_err());
        tokio::task::yield_now().await;
        assert_eq!(
            state
                .store
                .get_task(&task.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "running"
        );
        owner.abort();
        let _ = owner.await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while state
                .store
                .get_task(&task.id)
                .await
                .unwrap()
                .unwrap()
                .status
                != "cancel_requested"
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn queued_workbuddy_is_projected_with_explicit_permissions_and_fenced_on_change() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = fixture(&dir, "http://127.0.0.1:1").await;
        let caller = state.clone();
        let pending = tokio::spawn(async move {
            invoke(
                &caller,
                "workbuddy",
                "agent.prompt",
                "a",
                json!({"session":"s","request_id":"r","prompt":"test"}),
            )
            .await
        });
        let task = claim(&state).await;
        let directory = custom_agents::for_agent(&state, &task.agent_id)
            .await
            .unwrap();
        let agent = directory.agent(&task.agent_id).unwrap();
        assert!(crate::runtime_discovery::is_automatic(
            &agent.entrypoints["acp"]
        ));
        let mut set = state.directory.set().clone();
        set.team.agents[0].enabled = Some(false);
        state.directory = Arc::new(Directory::new(set));
        assert!(custom_agents::for_agent(&state, &task.agent_id)
            .await
            .is_err());
        // No real runtime can be launched, even if the fencing check regresses.
        state.directory = Arc::new(Directory::new(ManifestSet {
            files: vec![],
            team: Default::default(),
        }));
        conversations::execute_task(&state, task).await;
        assert_eq!(pending.await.unwrap(), Err(StatusCode::BAD_GATEWAY));
    }
}
