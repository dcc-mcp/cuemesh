use super::*;
use axum::response::IntoResponse;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone)]
struct Scope {
    state: AppState,
    task: TaskRecord,
    agent: String,
    app: String,
    instance: String,
    binding: Option<dcc_route::Binding>,
    active: Arc<AtomicBool>,
    listed: Arc<AtomicBool>,
}

pub(super) struct Connection {
    url: String,
    active: Arc<AtomicBool>,
    listed: Arc<AtomicBool>,
    listener: tokio::task::JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
        self.listener.abort();
    }
}

impl Connection {
    pub(super) async fn open(
        state: &AppState,
        task: Option<&TaskRecord>,
    ) -> Result<Option<Self>, ServerError> {
        let Some(task) = task else { return Ok(None) };
        let binding = dcc_route::Binding::for_task(task)?;
        if let Some(bound) = &binding {
            bound.check_run(state, task).await?;
            bound.verify(state).await?;
        }
        let Some((app, instance)) = studio::bound_target(task.context.as_ref()) else {
            return Ok(None);
        };
        state.require_dcc(Some(instance), Operation::Read)?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|_| {
                ServerError::InvalidRequest("Could not open the scoped DCC-MCP connection".into())
            })?;
        let addr = listener.local_addr().map_err(|_| {
            ServerError::InvalidRequest("Could not resolve the DCC-MCP connection address".into())
        })?;
        let path = format!("/mcp/{}", Uuid::new_v4().simple());
        let active = Arc::new(AtomicBool::new(true));
        let listed = Arc::new(AtomicBool::new(false));
        let router = Router::new().route(&path, post(rpc)).with_state(Scope {
            state: state.clone(),
            task: task.clone(),
            agent: task.agent_id.clone(),
            app: app.into(),
            instance: instance.into(),
            binding,
            active: active.clone(),
            listed: listed.clone(),
        });
        let listener = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Ok(Some(Self {
            url: format!("http://{addr}{path}"),
            active,
            listed,
            listener,
        }))
    }

    pub(super) fn config(&self) -> String {
        json!({"mcpServers":{"dcc":{"type":"http","url":self.url}}}).to_string()
    }

    /// Replace the complete table. Adding a dotted key would leave the user's
    /// ambient gateway (and its active-window routing) available in parallel.
    pub(super) fn restrict_codex(
        &self,
        entry: &mut cuemesh_manifest::Entrypoint,
    ) -> Result<(), ServerError> {
        let command = entry.command.as_mut().ok_or(ServerError::Forbidden)?;
        let url = serde_json::to_string(&self.url)?;
        command.push("-c".into());
        command.push(format!(
            "mcp_servers={{dcc={{url={url},enabled=true,required=true}}}}"
        ));
        Ok(())
    }

    pub(super) fn restrict_thread(&self, params: &mut Value) {
        params["sandbox"] = json!("read-only");
        let config = &mut params["config"];
        config["mcp_servers"] = json!({"dcc":{"url":self.url,"enabled":true,"required":true}});
        config["web_search"] = json!("disabled");
        config["project_doc_max_bytes"] = json!(0);
        config["features"] = json!({
            "shell_tool":false,"unified_exec":false,"apply_patch_freeform":false,
            "multi_agent":false,"js_repl":false,"apps":false,"plugins":false,"hooks":false,
            "skill_mcp_dependency_install":false
        });
    }

    /// Prove that the private scoped endpoint is reachable before Codex is
    /// allowed to use the DCC tools. Some Codex providers report the MCP
    /// server through ``mcpServerStatus/list`` without issuing a live
    /// ``tools/list`` request. Relying only on that status leaves ``listed``
    /// false and rejects an otherwise correctly isolated connection.
    pub(super) async fn probe_tools(&self) -> Result<(), ServerError> {
        let response = reqwest::Client::new()
            .post(&self.url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": "cuemesh-confirm-tools",
                "method": "tools/list",
                "params": {}
            }))
            .send()
            .await
            .map_err(|_| {
                ServerError::AccessDenied(
                    "The scoped DCC-MCP endpoint did not answer tools/list".into(),
                )
            })?;
        if !response.status().is_success() {
            return Err(ServerError::AccessDenied(
                "The scoped DCC-MCP endpoint rejected tools/list".into(),
            ));
        }
        let body = response.json::<Value>().await.map_err(|_| {
            ServerError::AccessDenied("The scoped DCC-MCP tools/list reply was invalid".into())
        })?;
        let Some(tools) = body.pointer("/result/tools").and_then(Value::as_array) else {
            return Err(ServerError::AccessDenied(
                "The scoped DCC-MCP tools/list reply did not contain tools".into(),
            ));
        };
        let valid = tools.iter().all(|tool| {
            tool["name"].as_str().is_some_and(|name| {
                matches!(
                    name,
                    "inspect_instance"
                        | "list_scene_objects"
                        | "list_skills"
                        | "read_tool_output"
                        | "call"
                )
            })
        });
        if !valid {
            return Err(ServerError::AccessDenied(
                "The scoped DCC-MCP tools/list reply contained an unscoped tool".into(),
            ));
        }
        self.listed.store(true, Ordering::Release);
        Ok(())
    }

    /// Verify the actual thread after config layering. A name alone does not
    /// prove that the provider connected to this turn's private endpoint.
    pub(super) fn confirms_codex(&self, status: &Value) -> bool {
        let Some([server]) = status["data"].as_array().map(Vec::as_slice) else {
            return false;
        };
        self.listed.load(Ordering::Acquire)
            && status["nextCursor"].is_null()
            && server["name"] == "dcc"
            && server["tools"].as_object().is_some_and(|tools| {
                tools.contains_key("inspect_instance")
                    && tools.keys().all(|name| {
                        matches!(
                            name.as_str(),
                            "inspect_instance"
                                | "list_scene_objects"
                                | "list_skills"
                                | "read_tool_output"
                                | "call"
                        )
                    })
            })
    }
}

fn gateway_read_tool(app: &str) -> Value {
    let actions = cuemesh_adapters::instance_reads(app);
    let item = json!({"type":"object","additionalProperties":false,
        "properties":{"tool_slug":{"type":"string","enum":actions},
        "arguments":{"type":"object"}},"required":["tool_slug"]});
    json!({
        "name":"call", "description":"Read this turn's DCC only. Use one listed action or an ordered batch of actions.",
        "inputSchema":{"type":"object","additionalProperties":false,"properties":{
            "tool_slug":item["properties"]["tool_slug"],"arguments":item["properties"]["arguments"],
            "calls":{"type":"array","items":item,"minItems":1,"maxItems":32}}},
        "annotations":{"readOnlyHint":true}
    })
}

fn tool(name: &str, description: &str) -> Value {
    json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":{},"additionalProperties":false},"annotations":{"readOnlyHint":true}})
}

fn read_tool_output_tool() -> Value {
    json!({
        "name": "read_tool_output",
        "description": "Read a bounded line/character range of a large DCC tool output that was truncated into an artifact. Use the artifact id and read_token from the tool result's truncation notice. The session is bound to this run automatically. Never a file path.",
        "inputSchema": {
            "type": "object",
            "required": ["id", "read_token"],
            "properties": {
                "id": { "type": "string" },
                "session_id": { "type": "string", "description": "Ignored: the run's own session is always used." },
                "read_token": { "type": "string", "description": "Capability token from the truncation notice." },
                "start_line": { "type": "integer", "description": "Zero-based inclusive start line (default 0)." },
                "end_line": { "type": "integer", "description": "Inclusive end line (server-capped page size)." },
                "char_offset": { "type": "integer", "description": "Character offset within start_line to continue a truncated page." }
            }
        },
        "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
    })
}

async fn rpc(
    State(scope): State<Scope>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> impl IntoResponse {
    // The listener is local and its capability URL is sent only to the run process.
    if headers.contains_key(header::ORIGIN) || !scope.active.load(Ordering::Acquire) {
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
            scope.listed.store(true, Ordering::Release);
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
            if scope.binding.is_some() {
                tools.push(gateway_read_tool(&scope.app));
            }
            tools.push(read_tool_output_tool());
            json!({"tools":tools})
        }
        "tools/call" => {
            let args = &request["params"]["arguments"];
            let name = request["params"]["name"].as_str().unwrap_or_default();
            // `read_tool_output` is a dedicated read path that takes arguments;
            // it is bound to this run's session and never a caller-supplied path.
            if let Err(error) = scope
                .state
                .require_dcc(Some(&scope.instance), Operation::Read)
            {
                json!({"content":[{"type":"text","text":error.to_string()}],"isError":true})
            } else if let Some(binding) = &scope.binding {
                if name == "read_tool_output" {
                    if binding.check_run(&scope.state, &scope.task).await.is_err() {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    call_read_tool_output(&scope, args).await
                } else {
                    let outcome = binding
                        .read(&scope.state, &scope.task, name, args, || {
                            scope.active.load(Ordering::Acquire)
                        })
                        .await;
                    if !scope.active.load(Ordering::Acquire) {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    finish_tool_call(&scope, name, outcome).await
                }
            } else if name == "read_tool_output" {
                call_read_tool_output(&scope, args).await
            } else if !(args.is_null() || args.as_object().is_some_and(serde_json::Map::is_empty)) {
                json!({"content":[{"type":"text","text":"This tool uses the current instance and accepts no arguments"}],"isError":true})
            } else {
                let outcome = match name {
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
                };
                finish_tool_call(&scope, name, outcome).await
            }
        }
        _ => return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
        )
        .into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

/// Read back a bounded range of a previously truncated tool output. The
/// session is taken from this run's scope, never the arguments, while the
/// artifact id and read token come from the truncation notice. Returns the
/// inner MCP tool result payload (the caller wraps it with jsonrpc/id).
async fn call_read_tool_output(scope: &Scope, args: &Value) -> Value {
    let target = args["id"].as_str().unwrap_or_default();
    let read_token = args["read_token"].as_str().unwrap_or_default();
    let session = scope.task.session_id.as_deref().unwrap_or_default();
    let err = |message: &str| json!({"content":[{"type":"text","text":message}],"isError":true});
    if target.is_empty() || read_token.is_empty() || session.is_empty() {
        return err("read_tool_output requires id, session and read_token");
    }
    // The session is bound to this run, so a caller cannot impersonate another.
    let params = tool_output_preview::ToolOutputRange {
        id: &super::artifacts::store::extract_id_from_address(target),
        session_id: session,
        read_token,
        file: args["file"].as_str(),
        start_line: args["start_line"].as_u64().unwrap_or(0) as usize,
        end_line: args["end_line"]
            .as_u64()
            .map(|v| v as usize)
            .unwrap_or_else(|| {
                (args["start_line"].as_u64().unwrap_or(0) as usize).saturating_add(399)
            }),
        char_offset: args["char_offset"].as_u64().unwrap_or(0) as usize,
    };
    let store = match scope.state.tool_output_store() {
        Ok(store) => store,
        Err(e) => return err(&format!("artifact store unavailable: {e}")),
    };
    let run = scope.binding.as_ref().map(|_| scope.task.id.as_str());
    match tool_output_preview::read_scoped_tool_output_range(&store, &params, run) {
        Ok(value) => json!({
            "content":[{"type":"text","text":value.to_string()}],"structuredContent":value,"isError":false
        }),
        Err(e) => err(&e.to_string()),
    }
}

/// Project a DCC tool result into the model-facing MCP payload and durable
/// trace event. Kept as a separate function so the bounded-output, error and
/// replay contract can be tested without a live DCC gateway.
async fn finish_tool_call(scope: &Scope, name: &str, result: Result<Value, ServerError>) -> Value {
    // Bound verbose textual output before it reaches the model turn. The full
    // sanitized text lives in a dedicated store; the trace event carries only
    // a reference, so replay never replays the log. Structured JSON results
    // keep a valid envelope and their receipt/count fields; small results are
    // returned exactly as produced.
    let privacy = stream_privacy::Stream::new(&scope.state);
    let base_url = format!("http://{}", scope.state.bind);
    let (text, structured, reference, unavailable, bounded, is_error, request_id) = match &result {
        Ok(value) => {
            let bounded_value = tool_output_preview::bound_tool_value(
                scope.state.tool_output_store(),
                scope.task.session_id.as_deref(),
                &scope.task.id,
                &base_url,
                value,
                &privacy,
            );
            (
                bounded_value.text,
                Some(bounded_value.value),
                bounded_value.artifact_ref,
                bounded_value.artifact_unavailable,
                bounded_value.bounded,
                false,
                value["request_id"].as_str().map(str::to_string),
            )
        }
        Err(error) => {
            let raw_text = error.to_string();
            let bounded_text = tool_output_preview::bound_tool_output(
                scope.state.tool_output_store(),
                scope.task.session_id.as_deref(),
                &scope.task.id,
                &base_url,
                &raw_text,
                &privacy,
            );
            (
                bounded_text.text,
                None,
                bounded_text.artifact_ref,
                bounded_text.artifact_unavailable,
                bounded_text.bounded,
                true,
                None,
            )
        }
    };
    if let Some(session) = &scope.task.session_id {
        let mut trace_data = json!({
            "run_id":scope.task.id,"tool":name,"app":scope.app,"instance_id":scope.instance,
            "success":result.is_ok(),"request_id":request_id
        });
        if let Some(reference) = &reference {
            trace_data["tool_output"] = serde_json::to_value(reference).unwrap_or_default();
        }
        trace_data["tool_output_unavailable"] = json!(unavailable);
        trace_data["tool_output_bounded"] = json!(bounded);
        let trace = event(session, "dcc.mcp.tool", trace_data);
        let _ = scope
            .state
            .store
            .append_prompt_delta(&scope.task, &trace)
            .await;
    }
    let mut payload = json!({"content":[{"type":"text","text":text}],"isError":is_error});
    // MCP 2025-06-18 requires structuredContent to be a JSON object. Some
    // tools return arrays or strings (e.g. `list_skills`); keep their model
    // payload textual only instead of emitting an invalid structured field.
    if let Some(value) = structured {
        if value.is_object() {
            payload["structuredContent"] = value;
        }
    }
    payload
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
            deployment_admission: None,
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
            waiting_reason: None,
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
            binding: None,
            active: Arc::new(AtomicBool::new(true)),
            listed: Arc::new(AtomicBool::new(false)),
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
        assert!(
            !reference.to_string().contains("xxxxx"),
            "no full text in replay"
        );

        // An error result keeps isError=true and is not treated as a success.
        let failed: Result<Value, ServerError> =
            Err(ServerError::InvalidRequest("bad scene".into()));
        let err_payload = finish_tool_call(&scope, "inspect_instance", failed).await;
        assert_eq!(err_payload["isError"], json!(true));
        assert!(err_payload["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("bad scene"));
    }

    #[tokio::test]
    async fn small_result_is_returned_verbatim() {
        let (_tmp, scope, _store) = fixture().await;
        let payload =
            finish_tool_call(&scope, "inspect_instance", Ok(json!({"status":"ok"}))).await;
        assert_eq!(payload["content"][0]["text"], json!("{\"status\":\"ok\"}"));
        assert_eq!(payload["isError"], json!(false));
    }

    #[tokio::test]
    async fn structured_json_keeps_receipt_fields_and_valid_envelope() {
        let (_tmp, scope, _store) = fixture().await;
        let mut objects: Vec<Value> = (0..500)
            .map(|i| json!({"name": format!("obj_{i:04}"), "type": "mesh"}))
            .collect();
        objects.push(json!({"name": "FAIL_ITEM"}));
        let value = json!({
            "status": "failed", "request_id": "req-9", "isError": false,
            "count": objects.len(), "objects": objects
        });
        let payload = finish_tool_call(&scope, "list_scene_objects", Ok(value)).await;
        assert_eq!(payload["isError"], json!(false));
        // structuredContent remains valid JSON with receipt/count fields intact.
        let structured = &payload["structuredContent"];
        assert_eq!(structured["status"], json!("failed"));
        assert_eq!(structured["request_id"], json!("req-9"));
        assert_eq!(structured["count"], json!(501));
        assert!(structured["objects"].as_array().unwrap().len() <= 65);
        assert!(payload["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("read_token"));
    }

    #[tokio::test]
    async fn read_tool_output_is_listed_and_bounds_session_to_this_run() {
        let (_tmp, scope, store) = fixture().await;

        // The tool is advertised together with the instance-bound tools.
        let listed = read_tool_output_tool();
        assert_eq!(listed["name"], json!("read_tool_output"));
        assert_eq!(listed["inputSchema"]["required"][1], json!("read_token"));

        // Persist a large output and carry its reference through the trace.
        let big = Value::String("y".repeat(20_000));
        let _ = finish_tool_call(&scope, "list_scene_objects", Ok(big)).await;
        let events = store.event_page("sess_studio", None, -1).await.unwrap();
        let reference = events
            .iter()
            .find(|e| e.event_type == "dcc.mcp.tool")
            .and_then(|e| e.data.get("tool_output"))
            .cloned()
            .expect("tool output reference in trace");

        // A read through the scoped tool succeeds with the session bound to
        // this run (the arguments cannot change the session).
        let args = json!({
            "id": reference["id"],
            "session_id": "sess_studio",
            "read_token": reference["read_token"],
            "start_line": 0,
            "end_line": 0
        });
        let read = call_read_tool_output(&scope, &args).await;
        assert_eq!(read["isError"], json!(false));
        assert_eq!(read["structuredContent"]["start_line"], json!(0));

        // A foreign session id in the arguments is ignored: the read is always
        // bound to this run's session, so a caller cannot impersonate another.
        let foreign = json!({
            "id": reference["id"], "session_id": "sess_other",
            "read_token": reference["read_token"], "start_line": 0, "end_line": 0
        });
        let still_bound = call_read_tool_output(&scope, &foreign).await;
        assert_eq!(still_bound["isError"], json!(false));
        assert_eq!(still_bound["structuredContent"]["start_line"], json!(0));

        // A wrong read token is still rejected.
        let bad_token = json!({
            "id": reference["id"], "session_id": "sess_studio",
            "read_token": "guessed", "start_line": 0, "end_line": 0
        });
        let denied = call_read_tool_output(&scope, &bad_token).await;
        assert_eq!(denied["isError"], json!(true));
    }

    #[tokio::test]
    async fn non_object_result_omits_structured_content() {
        let (_tmp, scope, _store) = fixture().await;
        // A large JSON array is a valid tool result but not a valid MCP
        // structuredContent value (which must be an object). The model payload
        // stays textual only.
        let big_array = json!(vec!["x".repeat(100); 100]);
        let payload = finish_tool_call(&scope, "list_skills", Ok(big_array)).await;
        assert_eq!(payload["isError"], json!(false));
        assert!(payload.get("structuredContent").is_none());
        assert!(payload["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("read_token"));

        // A large string result behaves the same way.
        let big_string = Value::String("z".repeat(20_000));
        let payload = finish_tool_call(&scope, "list_skills", Ok(big_string)).await;
        assert!(payload.get("structuredContent").is_none());
    }

    #[tokio::test]
    async fn read_tool_output_default_end_line_follows_start_line() {
        let (_tmp, scope, _store) = fixture().await;
        // Persist a multi-line log directly so a read starting at line 450
        // still has content; the default page must be relative to start_line,
        // not fixed at 399.
        let mut lines = String::new();
        for i in 0..600 {
            lines.push_str(&format!("line-{i:04}\n"));
        }
        let store = scope.state.tool_output_store().expect("tool output store");
        let reference = crate::tool_output_preview::bound_tool_output(
            Ok(store),
            Some("sess_studio"),
            "run_studio",
            "http://127.0.0.1:7474",
            &lines,
            &crate::stream_privacy::Stream::new(&scope.state),
        )
        .artifact_ref
        .expect("artifact reference");

        // No end_line supplied: the page runs from 450 to 450+399.
        let args = json!({
            "id": reference.id, "read_token": reference.read_token,
            "start_line": 450
        });
        let read = call_read_tool_output(&scope, &args).await;
        assert_eq!(read["isError"], json!(false));
        assert_eq!(read["structuredContent"]["start_line"], json!(450));
        let page = read["structuredContent"]["lines"].as_array().unwrap();
        assert!(
            !page.is_empty(),
            "default page past line 399 must not be empty"
        );
        assert_eq!(page[0], json!("line-0450"));
    }
}
