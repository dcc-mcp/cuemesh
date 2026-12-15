//! Owner API: project configured instances onto a small operation catalog. Never
//! infer availability from PATH, resolve credentials, or contact a runtime here.
use super::*;
use cuemesh_manifest::{AgentManifest, GatewayManifest};
use std::time::Instant;

const SOURCE: &str = "integration";
const BOT_SOURCE: &str = "integration-openmausbot";

pub(super) fn reserved_source(source: &str) -> bool {
    matches!(source, SOURCE | BOT_SOURCE)
}

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/integrations", get(list))
        .route("/api/v1/integrations/{id}", get(detail))
        .route("/api/v1/integrations/{id}/tasks", post(submit))
        .route("/api/v1/integrations/{id}/tasks/{task}", get(task))
        .route("/api/v1/integrations/{id}/models", get(models))
}

/// Model gateways are read from the manifest but never contacted at discovery:
/// listing a gateway means "configured", exactly like a local runtime.
fn gateway_metadata(gateway: &GatewayManifest) -> Value {
    json!({
        "id": gateway.id,
        "kind": "model-gateway",
        "name": gateway.name.as_deref().unwrap_or(&gateway.id),
        "capabilities": ["models.list"],
        "base_url": gateway.base_url,
        "token_required": gateway.token_env.is_some(),
        "models": gateway.models
    })
}

fn gateway<'a>(state: &'a AppState, id: &str) -> Result<&'a GatewayManifest, ServerError> {
    state
        .directory
        .team()
        .gateways
        .iter()
        .find(|gateway| gateway.id == id)
        .ok_or_else(|| ServerError::NotFound(id.into()))
}

/// A short cache keeps a UI that polls the catalog from hammering the gateway,
/// while a model added upstream still appears within half a minute.
const MODELS_CACHE: Duration = Duration::from_secs(30);
const MAX_MODELS_BYTES: usize = 1024 * 1024;

fn models_cache() -> &'static Mutex<HashMap<String, (Instant, Value)>> {
    static CACHE: std::sync::OnceLock<Mutex<HashMap<String, (Instant, Value)>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn catalog(gateway: &GatewayManifest, body: &[u8]) -> Result<Value, ServerError> {
    if body.len() > MAX_MODELS_BYTES {
        return Err(ServerError::BadGateway(
            "model gateway catalog is too large".into(),
        ));
    }
    let mut catalog: Value = serde_json::from_slice(body)
        .map_err(|_| ServerError::BadGateway("model gateway did not return JSON".into()))?;
    let Some(items) = catalog.get_mut("data").and_then(Value::as_array_mut) else {
        return Err(ServerError::BadGateway(
            "model gateway catalog has no data list".into(),
        ));
    };
    if !gateway.models.is_empty() {
        items.retain(|item| {
            item.get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| gateway.models.iter().any(|allowed| allowed == id))
        });
    }
    Ok(catalog)
}

/// One client for every gateway read: no redirects (a gateway must not pivot the
/// token to another origin) and a bounded timeout, built once.
fn gateway_client() -> Result<&'static reqwest::Client, ServerError> {
    static CLIENT: std::sync::OnceLock<Option<reqwest::Client>> = std::sync::OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .ok()
        })
        .as_ref()
        .ok_or_else(|| ServerError::Unavailable("http client unavailable".into()))
}

async fn models(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let gateway = gateway(&state, &id)?;
    if let Some((at, cached)) = models_cache().lock().await.get(&id) {
        if at.elapsed() < MODELS_CACHE {
            return Ok(Json(cached.clone()));
        }
    }
    let mut request = gateway_client()?
        .get(format!("{}/models", gateway.base_url.trim_end_matches('/')))
        .header("accept", "application/json");
    if let Some(variable) = &gateway.token_env {
        let token = std::env::var(variable).map_err(|_| {
            // Never echo the variable's value; naming the missing variable is
            // enough for an operator to fix the deployment.
            ServerError::Unavailable(format!("model gateway token is not configured: {variable}"))
        })?;
        if token.trim().is_empty() {
            return Err(ServerError::Unavailable(format!(
                "model gateway token is empty: {variable}"
            )));
        }
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|_| {
        ServerError::BadGateway(format!("model gateway is unreachable: {}", gateway.id))
    })?;
    if !response.status().is_success() {
        return Err(ServerError::BadGateway(format!(
            "model gateway returned {}",
            response.status().as_u16()
        )));
    }
    let body = response
        .bytes()
        .await
        .map_err(|_| ServerError::BadGateway("model gateway sent an unreadable body".into()))?;
    let catalog = catalog(gateway, &body)?;
    let mut cache = models_cache().lock().await;
    cache.insert(id, (Instant::now(), catalog.clone()));
    Ok(Json(catalog))
}

fn source(agent: &AgentManifest) -> &'static str {
    if agent
        .entrypoints
        .get("acp")
        .is_some_and(openmausbot::matches)
    {
        BOT_SOURCE
    } else {
        SOURCE
    }
}

fn native(agent: &AgentManifest) -> bool {
    !agent.id.starts_with("multica-")
        && agent.enabled != Some(false)
        && agent.capabilities.acp == Capability::Supported
        && agent.capabilities.sessions != Capability::Unsupported
        && agent.entrypoints.get("acp").is_some_and(|entry| {
            if openmausbot::matches(entry) {
                return entry.command.is_none()
                    && entry.endpoint.as_deref() == Some(openmausbot::ENDPOINT);
            }
            // HTTP takes precedence at execution time; a mixed declaration is
            // NOT a local-only binding, even if the endpoint is an env ref.
            entry.endpoint.is_none()
                && entry
                    .command
                    .as_ref()
                    .and_then(|argv| argv.first())
                    .is_some_and(|program| !program.trim().is_empty())
        })
}

fn metadata(agent: &AgentManifest) -> Value {
    json!({
        "id": agent.id,
        "kind": if source(agent) == BOT_SOURCE { "local-bot" } else { "local-runtime" },
        "name": agent.name.as_deref().unwrap_or(&agent.id),
        "capabilities": ["tasks.create", "tasks.get"]
    })
}

fn native_instance<'a>(state: &'a AppState, id: &str) -> Result<&'a AgentManifest, ServerError> {
    state
        .directory
        .set()
        .agent(id)
        .filter(|agent| native(agent))
        .ok_or_else(|| ServerError::NotFound(id.into()))
}

/// A queued prompt survives service restarts, but the same manifest ID may
/// have been removed or rebound to a different transport since admission.
/// Never broaden a local-runtime admission into an upstream HTTP call.
pub(super) fn check_task_target(state: &AppState, task: &TaskRecord) -> Result<(), ServerError> {
    if reserved_source(&task.source) {
        let agent = native_instance(state, &task.agent_id)?;
        if source(agent) != task.source {
            return Err(ServerError::InvalidRequest(
                "integration transport changed since admission".into(),
            ));
        }
    }
    Ok(())
}

fn external_instances(state: &AppState) -> Result<Vec<Value>, ServerError> {
    // A local manifest cannot impersonate a Multica instance, or vice versa.
    Ok(multica_feed::instances()?
        .into_iter()
        .filter(|instance| {
            instance["id"].as_str().is_some_and(|id| {
                id.starts_with("multica-") && state.directory.set().agent(id).is_none()
            })
        })
        .collect())
}

async fn list(State(state): State<AppState>) -> Result<Json<Value>, ServerError> {
    let mut instances: Vec<_> = state
        .directory
        .team()
        .agents
        .iter()
        .filter(|agent| native(agent))
        .map(metadata)
        .collect();
    instances.extend(external_instances(&state)?);
    instances.extend(state.directory.team().gateways.iter().map(gateway_metadata));
    Ok(Json(json!({"integrations": instances})))
}

async fn detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    if id.starts_with("multica-") {
        return external_instances(&state)?
            .into_iter()
            .find(|instance| instance["id"] == id)
            .map(Json)
            .ok_or(ServerError::NotFound(id));
    }
    if let Some(gateway) = state
        .directory
        .team()
        .gateways
        .iter()
        .find(|gateway| gateway.id == id)
    {
        return Ok(Json(gateway_metadata(gateway)));
    }
    Ok(Json(metadata(native_instance(&state, &id)?)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submit {
    session_id: String,
    content: String,
}

fn receipt(task: &TaskRecord) -> Json<Value> {
    Json(json!({
        "id": task.id, "integration_id": task.agent_id, "session_id": task.session_id,
        "status": task.status,
        "needs_reconciliation": task.needs_reconciliation(),
        "run_url": format!("/api/v1/runs/{}", task.id),
        "events_url": format!("/api/v1/runs/{}/events", task.id)
    }))
}

async fn submit(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Submit>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let agent = native_instance(&state, &id)?;
    let key = request_key(&headers)?
        .ok_or_else(|| ServerError::InvalidRequest("Idempotency-Key is required".into()))?;
    identifier(&body.session_id, "session_id")?;
    let session = ensure_session(&state, &body.session_id).await?;
    if session.agent_id != id {
        return Err(ServerError::NotFound(body.session_id));
    }
    let task = enqueue_prompt(&state, &session, &body.content, source(agent), Some(key)).await?;
    Ok((StatusCode::ACCEPTED, receipt(&task)))
}

async fn task(
    State(state): State<AppState>,
    Path((id, task_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let agent = native_instance(&state, &id)?;
    let task = state
        .store
        .get_task(&task_id)
        .await?
        .filter(|record| {
            record.agent_id == id && record.kind == "prompt" && record.source == source(agent)
        })
        .ok_or(ServerError::NotFound(task_id))?;
    Ok(receipt(&task))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{to_bytes, Body};
    use cuemesh_manifest::{ManifestSet, TeamManifest};
    use cuemesh_persist::SqliteStore;
    use tower::ServiceExt;

    async fn fixture() -> AppState {
        let agent = |id: &str| {
            json!({
                "id": id, "type": "generic", "name": id,
                "instructions": "not for discovery",
                "entrypoints": {"acp": {"command": ["nonexistent-test-program", "--private"], "cwd": "private-cwd"}},
                "capabilities": {"sessions":"supported", "acp":"supported"}
            })
        };
        let mut endpoint = agent("remote");
        endpoint["entrypoints"]["acp"] = json!({"endpoint":"https://example.invalid"});
        let mut mixed = agent("mixed");
        mixed["entrypoints"]["acp"]["endpoint"] = json!("env:DO_NOT_RESOLVE");
        let mut unsupported = agent("unsupported");
        unsupported["capabilities"]["acp"] = json!("unsupported");
        let team: TeamManifest = serde_json::from_value(json!({
            "apiVersion": "cuemesh.dev/v1", "kind": "Team", "metadata": {},
            "agents": [agent("alpha"), agent("beta"), agent("multica-shadow"), endpoint, mixed, unsupported]
        })).unwrap();
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        AppState::new(
            Directory::new(ManifestSet {
                team,
                files: vec![],
            }),
            store,
            "local",
            "127.0.0.1:7474",
            Some("test-owner".into()),
        )
        .unwrap()
    }

    async fn call(
        app: &Router,
        method: &str,
        uri: &str,
        key: Option<&str>,
        body: Value,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, "Bearer test-owner")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 256 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    #[tokio::test]
    async fn discovery_is_metadata_only_and_uses_the_dispatch_filter() {
        let state = fixture().await;
        let app = router(state);
        let root = "/api/v1/integrations";
        let unauth = app
            .clone()
            .oneshot(Request::builder().uri(root).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        let (status, inventory) = call(&app, "GET", root, None, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let listed: Vec<_> = inventory["integrations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["kind"] == "local-runtime")
            .collect();
        assert_eq!(listed.len(), 2);
        for (item, id) in listed.iter().zip(["alpha", "beta"]) {
            let expected = json!({"id": id, "kind": "local-runtime", "name": id, "capabilities": ["tasks.create", "tasks.get"]});
            assert_eq!(**item, expected);
            assert_eq!(
                call(&app, "GET", &format!("{root}/{id}"), None, Value::Null).await,
                (StatusCode::OK, expected)
            );
        }
        for id in [
            "remote",
            "mixed",
            "unsupported",
            "multica-shadow",
            "missing",
        ] {
            assert_eq!(
                call(&app, "GET", &format!("{root}/{id}"), None, Value::Null)
                    .await
                    .0,
                StatusCode::NOT_FOUND
            );
            assert_eq!(
                call(
                    &app,
                    "POST",
                    &format!("{root}/{id}/tasks"),
                    Some("key"),
                    json!({"session_id":"unused", "content":"x"})
                )
                .await
                .0,
                StatusCode::NOT_FOUND
            );
        }
    }

    #[tokio::test]
    async fn a_queued_integration_cannot_switch_to_http_after_restart() {
        let mut state = fixture().await;
        let session = new_session("alpha");
        state.store.upsert_session(&session).await.unwrap();
        let (status, receipt) = call(
            &router(state.clone()),
            "POST",
            "/api/v1/integrations/alpha/tasks",
            Some("before-restart"),
            json!({"session_id": session.id, "content": "still local"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        // Same durable store and agent ID, but the operator has replaced the
        // command with an endpoint in the restarted service's manifest.
        let mut set = state.directory.set().clone();
        let agent = set
            .team
            .agents
            .iter_mut()
            .find(|agent| agent.id == "alpha")
            .unwrap();
        let entry = agent.entrypoints.get_mut("acp").unwrap();
        entry.command = None;
        entry.endpoint = Some("env:NOT_A_TEST_ENDPOINT".into());
        state.directory = Arc::new(Directory::new(set));
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        execute_task(&state, claimed).await;
        let failed = state
            .store
            .get_task(receipt["id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failed.status, "failed");
        assert_eq!(
            failed.last_error.as_deref(),
            Some("resource not found: alpha")
        );
        assert!(state
            .store
            .list_messages(&session.id)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_queued_command_cannot_be_rebound_to_a_local_bot_or_vice_versa() {
        let mut state = fixture().await;
        let session = new_session("alpha");
        state.store.upsert_session(&session).await.unwrap();
        let mut task = enqueue_prompt(&state, &session, "same agent", SOURCE, None)
            .await
            .unwrap();
        assert!(check_task_target(&state, &task).is_ok());
        let mut set = state.directory.set().clone();
        let agent = set
            .team
            .agents
            .iter_mut()
            .find(|a| a.id == "alpha")
            .unwrap();
        agent.entrypoints.insert(
            "acp".into(),
            serde_json::from_value(json!({
                "endpoint":openmausbot::ENDPOINT, "protocol":openmausbot::PROTOCOL
            }))
            .unwrap(),
        );
        let commands = state.directory.clone();
        state.directory = Arc::new(Directory::new(set));
        assert!(check_task_target(&state, &task).is_err());
        task.source = BOT_SOURCE.into();
        assert!(check_task_target(&state, &task).is_ok());
        state.directory = commands;
        assert!(check_task_target(&state, &task).is_err());
    }

    #[tokio::test]
    async fn scoped_dispatch_replays_one_durable_task_and_queued_event() {
        let state = fixture().await;
        let session = new_session("alpha");
        state.store.upsert_session(&session).await.unwrap();
        let app = router(state.clone());
        let alpha = "/api/v1/integrations/alpha/tasks";
        let beta = "/api/v1/integrations/beta/tasks";
        let body = json!({"session_id":session.id, "content":"summarize the release"});
        let key = Some("job-37");
        assert_eq!(
            call(&app, "POST", alpha, None, body.clone()).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            call(&app, "POST", beta, key, body.clone()).await.0,
            StatusCode::NOT_FOUND
        );
        let mut untrusted = body.clone();
        untrusted["parent_run_id"] = json!("run_forged");
        assert_eq!(
            call(&app, "POST", alpha, key, untrusted).await.0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
        for source in [SOURCE, BOT_SOURCE] {
            assert_eq!(call(&app, "POST", "/api/v1/tasks", None,
                json!({"session_id":session.id,"agent_id":"alpha","prompt":"not an adapter call", "source":source})
            ).await.0, StatusCode::BAD_REQUEST);
        }
        assert!(state.store.list_tasks().await.unwrap().is_empty());

        let (status, first) = call(&app, "POST", alpha, key, body.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let id = first["id"].as_str().unwrap();
        assert_eq!(first["status"], "queued");
        assert_eq!(first["needs_reconciliation"], false);
        assert_eq!(first["integration_id"], "alpha");
        assert_eq!(first["session_id"], session.id);
        assert_eq!(first["events_url"], format!("/api/v1/runs/{id}/events"));
        assert_eq!(
            call(&app, "POST", alpha, key, body).await,
            (StatusCode::ACCEPTED, first.clone())
        );
        assert_eq!(
            call(
                &app,
                "POST",
                alpha,
                key,
                json!({"session_id":session.id, "content":"different"})
            )
            .await
            .0,
            StatusCode::CONFLICT
        );
        assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
        let events = state
            .store
            .event_page(&session.id, Some(id), -1)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "prompt.queued");
        assert_eq!(
            call(&app, "GET", &format!("{beta}/{id}"), None, Value::Null)
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(&app, "GET", &format!("{alpha}/{id}"), None, Value::Null).await,
            (StatusCode::OK, first.clone())
        );
        let (status, canonical) = call(
            &app,
            "GET",
            first["run_url"].as_str().unwrap(),
            None,
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(canonical["id"], id);
        assert_eq!(canonical["source"], SOURCE);
    }
}

#[cfg(test)]
mod gateway_tests {
    use super::*;

    fn gateway(models: &[&str]) -> GatewayManifest {
        GatewayManifest {
            id: "magpie".into(),
            name: None,
            base_url: "https://gateway.example/v1".into(),
            token_env: None,
            models: models.iter().map(|model| model.to_string()).collect(),
        }
    }

    #[test]
    fn an_allowlist_hides_every_other_catalog_entry() {
        let body = br#"{"object":"list","data":[{"id":"a"},{"id":"b"},{"id":"c"}]}"#;
        let catalog = catalog(&gateway(&["a", "c"]), body).unwrap();
        let ids: Vec<_> = catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["a", "c"]);
    }

    #[test]
    fn a_catalog_without_a_data_list_is_a_bad_gateway_not_an_empty_success() {
        let error = catalog(&gateway(&[]), br#"{"object":"list"}"#).unwrap_err();
        assert!(matches!(error, ServerError::BadGateway(_)), "{error:?}");
        let error = catalog(&gateway(&[]), b"not json").unwrap_err();
        assert!(matches!(error, ServerError::BadGateway(_)), "{error:?}");
    }

    #[test]
    fn an_oversized_catalog_is_refused_before_it_is_parsed() {
        let body = vec![b' '; MAX_MODELS_BYTES + 1];
        let error = catalog(&gateway(&[]), &body).unwrap_err();
        assert!(error.to_string().contains("too large"), "{error}");
    }
}
