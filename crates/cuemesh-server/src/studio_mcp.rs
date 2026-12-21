use super::*;
use axum::response::IntoResponse;

#[derive(Clone)]
struct Scope {
    state: AppState,
    task: TaskRecord,
    agent: String,
    app: String,
    instance: String,
}

pub(super) struct Connection {
    url: String,
    listener: tokio::task::JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl Connection {
    pub(super) async fn open(
        state: &AppState,
        task: Option<&TaskRecord>,
    ) -> Result<Option<Self>, ServerError> {
        let Some(task) = task else { return Ok(None) };
        let Some((app, instance)) = studio::bound_target(task.context.as_ref()) else {
            return Ok(None);
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|_| {
                ServerError::InvalidRequest("Could not open the scoped DCC-MCP connection".into())
            })?;
        let addr = listener.local_addr().map_err(|_| {
            ServerError::InvalidRequest("Could not resolve the DCC-MCP connection address".into())
        })?;
        let path = format!("/mcp/{}", Uuid::new_v4().simple());
        let router = Router::new().route(&path, post(rpc)).with_state(Scope {
            state: state.clone(),
            task: task.clone(),
            agent: task.agent_id.clone(),
            app: app.into(),
            instance: instance.into(),
        });
        let listener = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Ok(Some(Self {
            url: format!("http://{addr}{path}"),
            listener,
        }))
    }

    pub(super) fn config(&self) -> String {
        json!({"mcpServers":{"dcc":{"type":"http","url":self.url}}}).to_string()
    }
}

fn tool(name: &str, description: &str) -> Value {
    json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":{},"additionalProperties":false},"annotations":{"readOnlyHint":true}})
}

async fn rpc(
    State(scope): State<Scope>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> impl IntoResponse {
    // The listener is local and its capability URL is sent only to the run process.
    if headers.contains_key(header::ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let id = request["id"].clone();
    let method = request["method"].as_str().unwrap_or_default();
    if method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }
    let has_scene = studio::supports_scene_inventory(&scope.app);
    let result = match method {
        "initialize" => {
            let version = request
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .filter(|v| {
                    matches!(
                        *v,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | "2025-11-25"
                    )
                })
                .unwrap_or("2025-03-26");
            json!({"protocolVersion":version,"serverInfo":{"name":"cuemesh-dcc","version":env!("CARGO_PKG_VERSION")},"capabilities":{"tools":{}}})
        }
        "ping" => json!({}),
        "tools/list" => {
            let mut tools = vec![
                tool(
                    "inspect_instance",
                    "Read the DCC instance bound to the current turn.",
                ),
                tool(
                    "list_skills",
                    "List available DCC-MCP skills on the current instance.",
                ),
            ];
            if has_scene {
                tools.push(tool(
                    "list_scene_objects",
                    "Read the objects or nodes on the current DCC instance.",
                ));
            }
            json!({"tools":tools})
        }
        "tools/call" => {
            let args = &request["params"]["arguments"];
            let name = request["params"]["name"].as_str().unwrap_or_default();
            let result =
                if !(args.is_null() || args.as_object().is_some_and(serde_json::Map::is_empty)) {
                    Err(ServerError::InvalidRequest(
                        "This tool uses the current instance and accepts no arguments".into(),
                    ))
                } else {
                    match name {
                        "inspect_instance" => scope
                            .state
                            .dcc_mcp_adapter
                            .inspect_instance(&scope.app, &scope.instance)
                            .await
                            .map_err(ServerError::from),
                        "list_skills" => scope
                            .state
                            .dcc_mcp_adapter
                            .instance_skills(&scope.instance)
                            .await
                            .map(|skills| json!(skills))
                            .map_err(ServerError::from),
                        "list_scene_objects" if has_scene => {
                            studio::scene_for_agent(
                                &scope.state,
                                &scope.agent,
                                &scope.instance,
                                Some(&scope.app),
                            )
                            .await
                        }
                        _ => Err(ServerError::InvalidRequest(
                            "Tool is unavailable in the current DCC scope".into(),
                        )),
                    }
                };
            finish_tool_call(&scope, name, result).await
        }
        _ => return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
        )
        .into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

/// Project a DCC tool result into the model-facing MCP payload and durable
/// trace event. Kept as a separate function so the bounded-output, error and
/// replay contract can be tested without a live DCC gateway.
async fn finish_tool_call(
    scope: &Scope,
    name: &str,
    result: Result<Value, ServerError>,
) -> Value {
    // Bound verbose textual output before it reaches the model turn. The full
    // sanitized text lives in a dedicated store; the trace event carries only
    // a reference, so replay never replays the log. Error status, tool identity
    // and receipts stay intact; small results are returned exactly as produced.
    let (raw_text, is_error) = match &result {
        Ok(value) => (value.to_string(), false),
        Err(error) => (error.to_string(), true),
    };
    let privacy = stream_privacy::Stream::new(&scope.state);
    let bounded = tool_output_preview::bound_tool_output(
        scope.state.tool_output_store(),
        scope.task.session_id.as_deref(),
        &scope.task.id,
        &format!("http://{}", scope.state.bind),
        &raw_text,
        &privacy,
    );
    if let Some(session) = &scope.task.session_id {
        let mut trace_data = json!({
            "run_id":scope.task.id,"tool":name,"app":scope.app,"instance_id":scope.instance,
            "success":result.is_ok(),"request_id":result.as_ref().ok().and_then(|value| value["request_id"].as_str())
        });
        if let Some(reference) = &bounded.artifact_ref {
            trace_data["tool_output"] = serde_json::to_value(reference).unwrap_or_default();
        }
        trace_data["tool_output_unavailable"] = json!(bounded.artifact_unavailable);
        trace_data["tool_output_bounded"] = json!(bounded.bounded);
        let trace = event(session, "dcc.mcp.tool", trace_data);
        let _ = scope
            .state
            .store
            .append_prompt_delta(&scope.task, &trace)
            .await;
    }
    json!({"content":[{"type":"text","text":bounded.text}],"isError":is_error})
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_core::{Directory, SessionRecord, TaskRecord};
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::{SqliteStore, Store};
    use tempfile::tempdir;

    async fn fixture() -> (tempfile::TempDir, Scope, Arc<dyn Store>) {
        let tmp = tempdir().expect("tempdir");
        let manifest_dir = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents: []\n",
        )
        .unwrap();
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        store
            .upsert_session(&SessionRecord {
                id: "sess_studio".into(),
                agent_id: "blender".into(),
                status: "open".into(),
                created_at: "2026-12-21T00:00:00Z".into(),
                updated_at: "2026-12-21T00:00:00Z".into(),
                closed_at: None,
            })
            .await
            .unwrap();
        let mut task = TaskRecord {
            id: "run_studio".into(),
            session_id: Some("sess_studio".into()),
            agent_id: "blender".into(),
            kind: "acp".into(),
            source: "test".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            prompt: "export".into(),
            options_json: None,
            context: None,
            status: "running".into(),
            attempts: 1,
            max_attempts: 1,
            run_after: "2026-12-21T00:00:00Z".into(),
            lease_until: Some("2099-12-21T00:00:00Z".into()),
            lease_owner: Some("test-owner".into()),
            lease_generation: 0,
            last_error: None,
            created_at: "2026-12-21T00:00:00Z".into(),
            updated_at: "2026-12-21T00:00:00Z".into(),
            completed_at: None,
        };
        store.upsert_task(&task).await.unwrap();
        task.status = "running".into();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:7474",
            None,
        )
        .expect("app state")
        .with_manifest_directory(manifest_dir);
        let scope = Scope {
            state,
            task,
            agent: "blender".into(),
            app: "blender".into(),
            instance: "instance-1".into(),
        };
        (tmp, scope, store)
    }

    #[tokio::test]
    async fn large_success_is_bounded_error_is_preserved_and_trace_replays_reference() {
        let (_tmp, scope, store) = fixture().await;

        // A compact single-line JSON result larger than the preview budget.
        let big = Value::String("x".repeat(20_000));
        let payload = finish_tool_call(&scope, "list_scene_objects", Ok(big)).await;
        assert_eq!(payload["isError"], json!(false));
        let text = payload["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("characters omitted"));
        assert!(text.contains("read_token"));
        assert!(text.chars().count() < 20_000);

        // The durable trace event carries only the reference, never the log.
        let events = store.event_page("sess_studio", None, -1).await.unwrap();
        let trace = events
            .iter()
            .find(|e| e.event_type == "dcc.mcp.tool")
            .expect("dcc.mcp.tool trace event");
        assert_eq!(trace.data["tool_output_bounded"], json!(true));
        let reference = &trace.data["tool_output"];
        assert!(reference["id"].as_str().unwrap().starts_with("toolout_"));
        assert!(!reference.to_string().contains("xxxxx"), "no full text in replay");

        // An error result keeps isError=true and is not treated as a success.
        let failed: Result<Value, ServerError> = Err(ServerError::InvalidRequest("bad scene".into()));
        let err_payload = finish_tool_call(&scope, "inspect_instance", failed).await;
        assert_eq!(err_payload["isError"], json!(true));
        assert!(err_payload["content"][0]["text"].as_str().unwrap().contains("bad scene"));
    }

    #[tokio::test]
    async fn small_result_is_returned_verbatim() {
        let (_tmp, scope, _store) = fixture().await;
        let payload = finish_tool_call(&scope, "inspect_instance", Ok(json!({"status":"ok"}))).await;
        assert_eq!(payload["content"][0]["text"], json!("{\"status\":\"ok\"}"));
        assert_eq!(payload["isError"], json!(false));
    }
}
