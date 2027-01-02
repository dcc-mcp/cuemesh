//! A read-only inventory for the engine picker. Never send a user prompt,
//! create a CueMesh conversation or attach a probe to a running session.
use super::*;
use runtime_policy::PolicyProvider;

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
    Ok(json!({"agent_id":agent,"provider":provider,"current_model":current,"models":models}))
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
    let mut rows = Vec::new();
    for option in model["options"].as_array().ok_or_else(unavailable)? {
        if let Some(group) = option["options"].as_array() {
            rows.extend(group.iter());
        } else {
            rows.push(option);
        }
    }
    Ok(json!({"models":rows,"current_model":model["currentValue"]}))
}

async fn probe(
    state: &AppState,
    entry: &cuemesh_manifest::Entrypoint,
    provider: PolicyProvider,
) -> Result<Value, ServerError> {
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
    runtime_discovery::resolve_command(program).ok_or_else(unavailable)?;
    let workspace = tempfile::tempdir().map_err(|_| unavailable())?;
    let cwd = workspace.path().to_str().ok_or_else(unavailable)?;
    let launch = state.runtime_launch()?;
    // Let the launch adapter resolve the approved program name and its
    // platform-specific CLI dialect together, including Windows npm shims.
    let mut cmd = vec![program.clone()];
    cmd.extend(args.iter().map(|s| s.to_string()));
    let entry: cuemesh_manifest::Entrypoint =
        serde_json::from_value(json!({"command":cmd,"cwd":cwd}))?;
    let mut process =
        spawn_agent_process(&launch, &entry, None, None, None, None, Some(cwd)).await?;
    process.allow_implicit_permission = false;
    let limits = turn_timeouts::TurnLimits::fixed(Duration::from_secs(12));
    let result=async {
        let hello=acp_send_request(&mut process,json!({"jsonrpc":"2.0","id":"catalog-init","method":"initialize",
            "params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"cuemesh","version":env!("CARGO_PKG_VERSION")}}}),limits,None,None).await?;
        let login = || ServerError::Unavailable(format!("{} requires sign-in to list models",provider.as_str()));
        if runtime_discovery::is_acp_auth_error(&hello){return Err(login());}
        if hello["result"]["protocolVersion"]!=1 {return Err(unavailable());}
        let response=acp_send_request(&mut process,json!({"jsonrpc":"2.0","id":"catalog-models","method":"session/new",
            "params":{"cwd":cwd,"mcpServers":[]}}),limits,None,None).await?;
        if runtime_discovery::is_acp_auth_error(&response){return Err(login());}
        if response.get("error").is_some(){return Err(unavailable());}
        let choices=acp_models(&process.config_options);
        if hello.pointer("/result/agentCapabilities/sessionCapabilities/close").is_some_and(|v|v.is_object())
            && response["result"]["sessionId"].is_string() {
            let _=acp_send_request(&mut process,json!({"jsonrpc":"2.0","id":"catalog-close","method":"session/close",
                "params":{"sessionId":response["result"]["sessionId"]}}),turn_timeouts::TurnLimits::fixed(Duration::from_secs(2)),None,None).await;
        }
        choices
    }.await;
    process.terminate().await;
    result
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
            probe(
                &state,
                agent.entrypoints.get("acp").ok_or_else(unavailable)?,
                provider,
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
}
