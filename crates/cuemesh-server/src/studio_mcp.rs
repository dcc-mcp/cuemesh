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
            // Bound verbose textual output before it reaches the model turn.
            // The full sanitized text is stored as a run-linked artifact and a
            // stable reference is carried by the durable trace event so replay
            // never replays the log itself. Error status and tool identity stay
            // intact; small results are returned exactly as produced.
            let (raw_text, is_error) = match &result {
                Ok(value) => (value.to_string(), false),
                Err(error) => (error.to_string(), true),
            };
            let bounded = tool_output_preview::bound_tool_output(
                scope.state.artifact_store(),
                scope.task.session_id.as_deref(),
                &scope.task.id,
                &format!("http://{}", scope.state.bind),
                &raw_text,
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
        _ => return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
        )
        .into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}
