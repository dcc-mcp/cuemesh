//! A read-only inventory for the engine picker. Never send a user prompt,
//! create a CueMesh conversation or attach a probe to a running session.
use super::*;
use runtime_policy::PolicyProvider;

const ACP_CATALOG_TTL: Duration = Duration::from_secs(60);
const ACP_CATALOG_FAILURE_TTL: Duration = Duration::from_secs(8);

type CacheMap = HashMap<(String, &'static str), Arc<CacheSlot>>;

#[derive(Clone, Default)]
pub(crate) struct Cache(Arc<Mutex<CacheMap>>);

#[derive(Clone)]
enum CachedEntry {
    Ready(Value),
    Failed(String),
}

impl CachedEntry {
    fn is_fresh(&self, loaded: Instant) -> bool {
        let ttl = match self {
            Self::Ready(_) => ACP_CATALOG_TTL,
            Self::Failed(_) => ACP_CATALOG_FAILURE_TTL,
        };
        loaded.elapsed() < ttl
    }

    fn into_result(self) -> Result<Value, ServerError> {
        match self {
            Self::Ready(value) => Ok(value),
            Self::Failed(message) => Err(ServerError::Unavailable(message)),
        }
    }
}

#[derive(Clone)]
struct CacheSnapshot {
    generation: u64,
    loaded: Instant,
    entry: CachedEntry,
}

#[derive(Default)]
struct CacheSlot {
    snapshot: tokio::sync::RwLock<Option<CacheSnapshot>>,
    loading: Arc<Mutex<()>>,
}

impl CacheSlot {
    async fn cached_ready(&self) -> Option<Value> {
        if let Some(CacheSnapshot {
            loaded,
            entry: CachedEntry::Ready(value),
            ..
        }) = &*self.snapshot.read().await
        {
            if loaded.elapsed() < ACP_CATALOG_TTL {
                return Some(value.clone());
            }
        }
        None
    }

    async fn get_or_load<F, Fut>(&self, refresh: bool, loader: F) -> Result<Value, ServerError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, ServerError>>,
    {
        let seen_generation = {
            let guard = self.snapshot.read().await;
            if let Some(snap) = guard.as_ref() {
                if !refresh && snap.entry.is_fresh(snap.loaded) {
                    return snap.entry.clone().into_result();
                }
                snap.generation
            } else {
                0
            }
        };
        let _loading = self.loading.lock().await;
        let next_generation = {
            let guard = self.snapshot.read().await;
            if let Some(snap) = guard.as_ref() {
                if (!refresh && snap.entry.is_fresh(snap.loaded))
                    || (refresh && snap.generation > seen_generation)
                {
                    return snap.entry.clone().into_result();
                }
                snap.generation.saturating_add(1)
            } else {
                1
            }
        };
        match loader().await {
            Ok(fresh) => {
                *self.snapshot.write().await = Some(CacheSnapshot {
                    generation: next_generation,
                    loaded: Instant::now(),
                    entry: CachedEntry::Ready(fresh.clone()),
                });
                Ok(fresh)
            }
            Err(err) => {
                let message = match &err {
                    ServerError::Unavailable(msg) => msg.clone(),
                    _ => "A model list is not available for this runtime".to_owned(),
                };
                *self.snapshot.write().await = Some(CacheSnapshot {
                    generation: next_generation,
                    loaded: Instant::now(),
                    entry: CachedEntry::Failed(message),
                });
                Err(err)
            }
        }
    }
}

impl Cache {
    #[cfg(test)]
    pub(crate) async fn seed_for_test(&self, program: &str, provider: PolicyProvider, data: Value) {
        let key = (program.to_ascii_lowercase(), provider.as_str());
        let slot = self.0.lock().await.entry(key).or_default().clone();
        let mut guard = slot.snapshot.write().await;
        let next_generation = guard
            .as_ref()
            .map_or(1, |snap| snap.generation.saturating_add(1));
        *guard = Some(CacheSnapshot {
            generation: next_generation,
            loaded: Instant::now(),
            entry: CachedEntry::Ready(data),
        });
    }
}

#[derive(Deserialize)]
pub(crate) struct Browse {
    #[serde(default)]
    refresh: bool,
}

fn unavailable() -> ServerError {
    ServerError::Unavailable("A model list is not available for this runtime".into())
}

fn clean(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 256
        && text.trim() == text
        && !text.chars().any(char::is_control)
}

fn project_efforts(
    data: &Value,
) -> (
    Vec<String>,
    std::collections::BTreeMap<String, String>,
    Option<String>,
) {
    let mut efforts = Vec::new();
    let mut labels = std::collections::BTreeMap::new();
    let mut ids = std::collections::HashSet::new();
    if let Some(rows) = data["efforts"].as_array() {
        for row in rows.iter().take(64) {
            if row["disabled"] == true || row["available"] == false || row["readOnly"] == true {
                continue;
            }
            let Some(id) = row
                .as_str()
                .or_else(|| row["value"].as_str())
                .filter(|id| clean(id))
            else {
                continue;
            };
            if !ids.insert(id.to_owned()) {
                continue;
            }
            if let Some(label) = row["label"]
                .as_str()
                .or_else(|| row["name"].as_str())
                .or_else(|| data["effort_labels"][id].as_str())
                .filter(|name| clean(name))
            {
                labels.insert(id.to_owned(), label.to_owned());
            }
            efforts.push(id.to_owned());
        }
    }
    let current = data["current_effort"]
        .as_str()
        .filter(|id| ids.contains(*id))
        .map(str::to_owned);
    (efforts, labels, current)
}

fn project(agent: &str, provider: &str, data: Value) -> Result<Value, ServerError> {
    let rows = data["models"].as_array().ok_or_else(unavailable)?;
    let mut models = Vec::new();
    let mut ids = std::collections::HashSet::new();
    if rows.len() > 512 {
        return Err(unavailable());
    }
    for row in rows {
        let Some(id) = row
            .as_str()
            .or_else(|| row["value"].as_str())
            .filter(|id| clean(id))
        else {
            continue;
        };
        if !ids.insert(id) {
            return Err(unavailable());
        }
        let label = row["label"]
            .as_str()
            .or_else(|| row["name"].as_str())
            .or_else(|| data["model_labels"][id].as_str())
            .filter(|name| clean(name))
            .unwrap_or(id);
        models.push(json!({"value":id,"label":label,
            "disabled":row["disabled"]==true || row["available"]==false || row["readOnly"]==true}));
    }
    let current = data["current_model"]
        .as_str()
        .filter(|id| ids.contains(*id));
    let (efforts, effort_labels, current_effort) = project_efforts(&data);
    let mut view =
        json!({"agent_id":agent,"provider":provider,"current_model":current,"models":models});
    if !efforts.is_empty() {
        view["efforts"] = json!(efforts);
        if !effort_labels.is_empty() {
            view["effort_labels"] = json!(effort_labels);
        }
        if let Some(current_effort) = current_effort {
            view["current_effort"] = json!(current_effort);
        }
    }
    Ok(view)
}

/// Convert a sanitized ACP catalog probe snapshot into the `GET /api/v1/agents/{id}/run-options`
/// payload format so pickers receive live models, display labels, and `thought_level` efforts.
pub(crate) fn project_run_options(data: &Value) -> Result<Value, ServerError> {
    let rows = data["models"].as_array().ok_or_else(unavailable)?;
    if rows.len() > 512 {
        return Err(unavailable());
    }
    let mut models = Vec::new();
    let mut model_labels = std::collections::BTreeMap::new();
    let mut ids = std::collections::HashSet::new();
    for row in rows {
        if row["disabled"] == true || row["available"] == false || row["readOnly"] == true {
            continue;
        }
        let Some(id) = row
            .as_str()
            .or_else(|| row["value"].as_str())
            .filter(|id| clean(id))
        else {
            continue;
        };
        if !ids.insert(id.to_owned()) {
            return Err(unavailable());
        }
        if let Some(label) = row["label"]
            .as_str()
            .or_else(|| row["name"].as_str())
            .or_else(|| data["model_labels"][id].as_str())
            .filter(|name| clean(name))
        {
            model_labels.insert(id.to_owned(), label.to_owned());
        }
        models.push(id.to_owned());
    }
    let current_model = data["current_model"]
        .as_str()
        .filter(|id| ids.contains(*id));
    let (efforts, effort_labels, current_effort) = project_efforts(data);
    let mut payload = json!({
        "models": models,
        "model_labels": model_labels,
        "efforts": efforts,
        "tiers": ["standard"],
        "fast_models": [],
    });
    if let Some(current_model) = current_model {
        payload["current_model"] = json!(current_model);
    }
    if !effort_labels.is_empty() {
        payload["effort_labels"] = json!(effort_labels);
    }
    if let Some(current_effort) = current_effort {
        payload["current_effort"] = json!(current_effort);
    }
    Ok(payload)
}

fn flatten_select_options(option: &Value) -> Result<Vec<Value>, ServerError> {
    let mut rows = Vec::new();
    for item in option["options"].as_array().ok_or_else(unavailable)? {
        if let Some(group) = item["options"].as_array() {
            rows.extend(group.iter().cloned());
        } else {
            rows.push(item.clone());
        }
    }
    Ok(rows)
}

fn acp_efforts(config: &[Value]) -> Option<(Vec<Value>, Value)> {
    let candidates = config
        .iter()
        .filter(|option| {
            option["category"] == "thought_level"
                || (option["category"].is_null() && option["id"] == "thought_level")
        })
        .collect::<Vec<_>>();
    let [effort] = candidates.as_slice() else {
        return None;
    };
    if effort["type"] != "select" {
        return None;
    }
    let rows = flatten_select_options(effort).ok()?;
    Some((rows, effort["currentValue"].clone()))
}

fn acp_models(config: &[Value]) -> Result<Value, ServerError> {
    let candidates = config
        .iter()
        .filter(|option| {
            option["category"] == "model"
                || (option["category"].is_null() && option["id"] == "model")
        })
        .collect::<Vec<_>>();
    let [model] = candidates.as_slice() else {
        return Err(unavailable());
    };
    if model["type"] != "select" {
        return Err(unavailable());
    }
    let rows = flatten_select_options(model)?;
    let mut payload = json!({"models": rows, "current_model": model["currentValue"]});
    if let Some((efforts, current_effort)) = acp_efforts(config) {
        payload["efforts"] = Value::Array(efforts);
        if !current_effort.is_null() {
            payload["current_effort"] = current_effort;
        }
    }
    Ok(payload)
}

fn approved_probe_command(
    entry: &cuemesh_manifest::Entrypoint,
    provider: PolicyProvider,
) -> Result<(String, &'static [&'static str]), ServerError> {
    let command = entry.command.as_ref().ok_or_else(unavailable)?;
    let program = command.first().ok_or_else(unavailable)?;
    // Never accept custom command arguments, project hooks, or a caller's
    // directory for automatic discovery. Only the built-in ACP binaries qualify.
    let stem = std::path::Path::new(program)
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(unavailable)?;
    let args: &[&str] = match (provider, stem.to_ascii_lowercase().as_str()) {
        (PolicyProvider::AntigravityAcp, "agy") => &[
            "acp",
            "--stdio",
            "--sandbox",
            "--disable-telemetry",
            "--include-default-customizations=false",
        ],
        (PolicyProvider::WorkbuddyCode, "codebuddy" | "codebuddy-code" | "workbuddy-code") => &[
            "--acp",
            "--no-session-persistence",
            "--tools",
            "",
            "--strict-mcp-config",
            "--mcp-config",
            r#"{"mcpServers":{}}"#,
            "--permission-mode",
            "default",
        ],
        _ => return Err(unavailable()),
    };
    if entry.extra.contains_key("env")
        || entry.endpoint.is_some()
        || std::path::Path::new(program).components().count() != 1
    {
        return Err(unavailable());
    }
    Ok((program.clone(), args))
}

async fn probe_command(
    launch: &agent_env::Launch,
    cmd: Vec<String>,
    provider: PolicyProvider,
) -> Result<Value, ServerError> {
    let workspace = tempfile::tempdir().map_err(|_| unavailable())?;
    let cwd = workspace.path().to_str().ok_or_else(unavailable)?;
    let entry: cuemesh_manifest::Entrypoint =
        serde_json::from_value(json!({"command":cmd,"cwd":cwd}))?;
    let mut process =
        spawn_agent_process(launch, &entry, None, None, None, None, Some(cwd)).await?;
    process.allow_implicit_permission = false;
    let limits = turn_timeouts::TurnLimits::fixed(Duration::from_secs(12));
    let result = async {
        let hello = acp_send_request(
            &mut process,
            json!({"jsonrpc":"2.0","id":"catalog-init","method":"initialize",
                "params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"cuemesh","version":env!("CARGO_PKG_VERSION")}}}),
            limits,
            None,
            None,
        )
        .await?;
        let login = || {
            ServerError::Unavailable(format!(
                "{} requires sign-in to list models",
                provider.as_str()
            ))
        };
        if runtime_discovery::is_acp_auth_error(&hello) {
            return Err(login());
        }
        if hello["result"]["protocolVersion"] != 1 {
            return Err(unavailable());
        }
        let response = acp_send_request(
            &mut process,
            json!({"jsonrpc":"2.0","id":"catalog-models","method":"session/new",
                "params":{"cwd":cwd,"mcpServers":[]}}),
            limits,
            None,
            None,
        )
        .await?;
        if runtime_discovery::is_acp_auth_error(&response) {
            return Err(login());
        }
        if response.get("error").is_some() {
            return Err(unavailable());
        }
        let choices = acp_models(&process.config_options);
        if hello
            .pointer("/result/agentCapabilities/sessionCapabilities/close")
            .is_some_and(|v| v.is_object())
            && response["result"]["sessionId"].is_string()
        {
            let _ = acp_send_request(
                &mut process,
                json!({"jsonrpc":"2.0","id":"catalog-close","method":"session/close",
                    "params":{"sessionId":response["result"]["sessionId"]}}),
                turn_timeouts::TurnLimits::fixed(Duration::from_secs(2)),
                None,
                None,
            )
            .await;
        }
        choices
    }
    .await;
    process.terminate().await;
    result
}

/// Return the cached projected run-options catalog for an approved ACP probe
/// without spawning a new subprocess. Returns `None` if no fresh ready snapshot
/// is currently cached.
pub(crate) async fn cached_run_options(
    state: &AppState,
    entry: &cuemesh_manifest::Entrypoint,
    provider: PolicyProvider,
) -> Option<Value> {
    let (program, _) = approved_probe_command(entry, provider).ok()?;
    let key = (program.to_ascii_lowercase(), provider.as_str());
    let slot = state.acp_catalogs.0.lock().await.get(&key).cloned()?;
    let cached = slot.cached_ready().await?;
    project_run_options(&cached).ok()
}

pub(crate) async fn probe_acp_cached(
    state: &AppState,
    entry: &cuemesh_manifest::Entrypoint,
    provider: PolicyProvider,
    refresh: bool,
) -> Result<Value, ServerError> {
    let (program, args) = approved_probe_command(entry, provider)?;
    let key = (program.to_ascii_lowercase(), provider.as_str());
    let slot = state
        .acp_catalogs
        .0
        .lock()
        .await
        .entry(key)
        .or_default()
        .clone();
    slot.get_or_load(refresh, || async {
        runtime_discovery::resolve_command(&program).ok_or_else(unavailable)?;
        let launch = state.runtime_launch()?;
        // Let the launch adapter resolve the approved program name and its
        // platform-specific CLI dialect together, including Windows npm shims.
        let mut cmd = vec![program];
        cmd.extend(args.iter().map(|s| (*s).to_string()));
        probe_command(&launch, cmd, provider).await
    })
    .await
}

pub(crate) async fn get(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(id): Path<String>,
    Query(query): Query<Browse>,
) -> Result<Json<Value>, ServerError> {
    if !runtime_policy::local_policy_environment(&state) || !principal.has_role("owner") {
        return Err(ServerError::Forbidden);
    }
    let directory = custom_agents::for_agent(&state, &id).await?;
    let fallback_agent;
    let agent = match directory.agent(&id) {
        Ok(agent) => agent,
        Err(DirectoryError::AgentNotFound(_)) => {
            fallback_agent = runtime_discovery::resolve_installed_builtin_agent(&state, &id)
                .await
                .ok_or_else(|| DirectoryError::AgentNotFound(id.clone()))?;
            &fallback_agent
        }
        Err(err) => return Err(err.into()),
    };
    state.require_runtime(agent, Operation::Read)?;
    state.require_provider(agent, Operation::Read)?;
    if agent.enabled == Some(false) {
        return Err(ServerError::Forbidden);
    }
    let provider = PolicyProvider::for_agent(agent);
    let mut data = match provider {
        PolicyProvider::CodexAppServer => {
            let entry = agent.entrypoints.get("acp").ok_or_else(unavailable)?;
            if entry.endpoint.is_some()
                || entry.command.as_deref().is_none_or(
                    |cmd| !matches!(cmd, [program, arg] if program=="codex" && arg=="app-server"),
                )
            {
                return Err(unavailable());
            }
            codex_app_server::preview_models(&state, entry, query.refresh).await?
        }
        PolicyProvider::AntigravityAcp | PolicyProvider::WorkbuddyCode => {
            probe_acp_cached(
                &state,
                agent.entrypoints.get("acp").ok_or_else(unavailable)?,
                provider,
                query.refresh,
            )
            .await?
        }
        _ => run_options::catalog_in_team(directory.team(), agent),
    };
    if data["current_model"].is_null() {
        if let Some(selected) = &agent.model {
            data["current_model"] = json!(selected);
        }
    }
    Ok(Json(project(&id, provider.as_str(), data)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalogs_expose_only_provider_choices_and_never_session_values() {
        let raw = json!([{"category":"mode","currentValue":"not-a-model"},{"type":"select","category":"model","currentValue":"a",
            "options":[{"group":"one","options":[{"value":"a","name":"Alpha","private":"unrelated"}]},{"value":"b","disabled":true}]}]);
        let view = project(
            "agent",
            "workbuddy-code",
            acp_models(raw.as_array().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(view["current_model"], "a");
        assert_eq!(
            view["models"][0],
            json!({"value":"a","label":"Alpha","disabled":false})
        );
        assert_eq!(view["models"][1]["disabled"], true);
        assert!(!view.to_string().contains("unrelated"));
        assert!(project("agent", "other", json!({"models":["a","a"]})).is_err());
        assert!(acp_models(&[]).is_err());
        let model = json!({"id":"model","type":"select","currentValue":"first","options":[{"value":"first","name":"First"}]});
        assert_eq!(
            acp_models(std::slice::from_ref(&model)).unwrap()["current_model"],
            "first"
        );
        assert!(acp_models(&[model.clone(), model]).is_err());
    }

    #[tokio::test]
    async fn model_catalog_falls_back_to_locally_discovered_builtin_runtime() {
        use axum::body::Body;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("claude.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: partial-team}
agents:
  - id: claude
    type: claude
    entrypoints:
      acp:
        command: [claude]
        protocol: claude-cli
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(directory, store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_manifest_directory(dir.path().to_path_buf());
        state.local_discovery = Some(runtime_discovery::Discovery::static_for_test(
            dir.path().to_path_buf(),
            &["claude-code"],
        ));
        let app = router(state);

        let fetch = |id: &str| {
            let app = app.clone();
            let uri = format!("/api/v1/agents/{id}/model-catalog");
            async move {
                let response = app
                    .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
                    .await
                    .unwrap();
                (status, serde_json::from_slice::<Value>(&bytes).unwrap())
            }
        };

        let (status, body) = fetch("claude-code").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["agent_id"], "claude-code");
        assert_eq!(body["provider"], "claude-cli");
        assert!(body["models"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["value"] == "sonnet")));

        // Uninstalled built-in runtime and unknown agent still return 404.
        let (status, _) = fetch("auggie").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = fetch("nonexistent-agent").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn acp_models_and_project_extract_thought_levels_and_strip_private_fields() {
        let raw = json!([
            {
                "id": "model",
                "category": "model",
                "type": "select",
                "currentValue": "model-alpha",
                "options": [
                    { "value": "model-alpha", "name": "Alpha Model", "secret": "drop-me" },
                    { "value": "model-beta", "name": "Beta Model", "disabled": true }
                ]
            },
            {
                "id": "thought_level",
                "category": "thought_level",
                "type": "select",
                "currentValue": "high",
                "options": [
                    { "value": "low", "name": "Low", "internal": "skip" },
                    { "value": "medium", "name": "Medium" },
                    { "value": "high", "name": "High" },
                    { "value": "xhigh", "name": "Extra" }
                ]
            },
            {
                "id": "mode",
                "category": "mode",
                "type": "select",
                "currentValue": "default",
                "options": [{ "value": "default", "name": "Default" }]
            }
        ]);
        let extracted = acp_models(raw.as_array().unwrap()).unwrap();
        let catalog_view = project("antigravity", "antigravity-acp", extracted.clone()).unwrap();
        assert_eq!(catalog_view["current_model"], "model-alpha");
        assert_eq!(
            catalog_view["efforts"],
            json!(["low", "medium", "high", "xhigh"])
        );
        assert_eq!(catalog_view["current_effort"], "high");
        assert_eq!(catalog_view["effort_labels"]["xhigh"], "Extra");
        assert!(!catalog_view.to_string().contains("drop-me"));
        assert!(!catalog_view.to_string().contains("skip"));

        let run_opts = project_run_options(&extracted).unwrap();
        assert_eq!(run_opts["models"], json!(["model-alpha"]));
        assert_eq!(run_opts["model_labels"]["model-alpha"], "Alpha Model");
        assert_eq!(run_opts["current_model"], "model-alpha");
        assert_eq!(
            run_opts["efforts"],
            json!(["low", "medium", "high", "xhigh"])
        );
        assert_eq!(run_opts["current_effort"], "high");
        assert_eq!(run_opts["tiers"], json!(["standard"]));
    }

    #[tokio::test]
    async fn antigravity_stdio_probe_reads_live_models_and_thought_levels_and_closes_session() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock-agy.cjs");
        let closed_marker = dir.path().join("closed.txt");
        std::fs::write(
            &script,
            r#"
const fs = require("node:fs");
const send = msg => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...msg }) + "\n");
require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
  if (!line.trim()) return;
  const { id, method, params } = JSON.parse(line);
  if (method === "initialize") {
    send({
      id,
      result: {
        protocolVersion: 1,
        agentCapabilities: { sessionCapabilities: { close: {} } }
      }
    });
  } else if (method === "session/new") {
    send({
      id,
      result: {
        sessionId: "sess-agy-1",
        configOptions: [
          {
            id: "model",
            category: "model",
            type: "select",
            currentValue: "provider-fast",
            options: [
              { value: "provider-fast", name: "Provider Fast" },
              { value: "provider-pro", name: "Provider Pro" }
            ]
          },
          {
            id: "thought_level",
            category: "thought_level",
            type: "select",
            currentValue: "medium",
            options: [
              { value: "low", name: "Low" },
              { value: "medium", name: "Medium" },
              { value: "high", name: "High" }
            ]
          }
        ]
      }
    });
  } else if (method === "session/close") {
    fs.writeFileSync(process.argv[2], String(params?.sessionId ?? ""));
    send({ id, result: {} });
  }
});
"#,
        )
        .unwrap();

        let launch = agent_env::Launch::default();
        let probed = probe_command(
            &launch,
            vec![
                "node".into(),
                script.to_string_lossy().into_owned(),
                closed_marker.to_string_lossy().into_owned(),
            ],
            PolicyProvider::AntigravityAcp,
        )
        .await
        .expect("stdio ACP probe should succeed");

        let view = project("antigravity", "antigravity-acp", probed.clone()).unwrap();
        assert_eq!(view["current_model"], "provider-fast");
        assert_eq!(view["models"].as_array().unwrap().len(), 2);
        assert_eq!(view["efforts"], json!(["low", "medium", "high"]));
        assert_eq!(view["current_effort"], "medium");
        assert_eq!(
            std::fs::read_to_string(&closed_marker).unwrap(),
            "sess-agy-1"
        );
    }

    #[tokio::test]
    async fn model_catalog_returns_cached_antigravity_models_and_thought_levels() {
        use axum::body::Body;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("claude.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: partial-team}
agents:
  - id: claude
    type: claude
    entrypoints:
      acp:
        command: [claude]
        protocol: claude-cli
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(directory, store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_manifest_directory(dir.path().to_path_buf());
        state.local_discovery = Some(runtime_discovery::Discovery::static_for_test(
            dir.path().to_path_buf(),
            &["antigravity"],
        ));
        state
            .acp_catalogs
            .seed_for_test(
                "agy",
                PolicyProvider::AntigravityAcp,
                json!({
                    "models": [
                        { "value": "model-one", "name": "Model One" },
                        { "value": "model-two", "name": "Model Two" }
                    ],
                    "current_model": "model-one",
                    "efforts": [
                        { "value": "low", "name": "Low" },
                        { "value": "high", "name": "High" }
                    ],
                    "current_effort": "high"
                }),
            )
            .await;

        let app = router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/agents/antigravity/model-catalog")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["agent_id"], "antigravity");
        assert_eq!(body["provider"], "antigravity-acp");
        assert_eq!(body["current_model"], "model-one");
        assert_eq!(body["efforts"], json!(["low", "high"]));
        assert_eq!(body["current_effort"], "high");
        assert_eq!(body["models"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn failed_acp_probes_deduplicate_across_concurrent_waiters_and_refresh_retries() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let slot = Arc::new(CacheSlot::default());
        let attempts = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());

        let first_slot = slot.clone();
        let first_attempts = attempts.clone();
        let first_started = started.clone();
        let first_release = release.clone();
        let first = tokio::spawn(async move {
            first_slot
                .get_or_load(false, || async move {
                    first_attempts.fetch_add(1, Ordering::SeqCst);
                    first_started.notify_one();
                    first_release.notified().await;
                    Err(ServerError::Unavailable(
                        "antigravity-acp requires sign-in to list models".into(),
                    ))
                })
                .await
        });

        started.notified().await;
        let mut waiters = Vec::new();
        for _ in 0..4 {
            let waiter_slot = slot.clone();
            let waiter_attempts = attempts.clone();
            waiters.push(tokio::spawn(async move {
                waiter_slot
                    .get_or_load(false, || async move {
                        waiter_attempts.fetch_add(1, Ordering::SeqCst);
                        Err(ServerError::Unavailable(
                            "unexpected duplicate probe".into(),
                        ))
                    })
                    .await
            }));
        }
        tokio::task::yield_now().await;
        release.notify_one();

        let first_res = first.await.unwrap();
        assert!(matches!(
            first_res,
            Err(ServerError::Unavailable(ref msg)) if msg.contains("requires sign-in")
        ));
        for waiter in waiters {
            let res = waiter.await.unwrap();
            assert!(matches!(
                res,
                Err(ServerError::Unavailable(ref msg)) if msg.contains("requires sign-in")
            ));
        }
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "all concurrent waiters must share the single failed probe"
        );

        // Non-refresh call within the negative TTL returns the cached failure immediately.
        let cached_err = slot
            .get_or_load(false, || async {
                attempts.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"models": []}))
            })
            .await;
        assert!(cached_err.is_err());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        // Explicit `refresh = true` bypasses the negative TTL and retries immediately.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let retried = slot
            .get_or_load(true, || async {
                attempts.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"models": [{"value": "recovered-model", "name": "Recovered"}]}))
            })
            .await
            .expect("explicit refresh must bypass failure cache");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(retried["models"][0]["value"], "recovered-model");
    }
}
