//! Short-lived native text turns. No warm pool, implicit continuation,
//! automation bridge, session settings, credential import or tool grants.
use crate::engine_selection::{resolve, stale, Resolved};
use crate::{
    agent_env, event, isolation, run_options, runtime_policy, spawn_agent_process, stream_privacy,
    turn_timeouts, AcpProcess, AppState, DeltaSink, MessageRecord, ServerError, TaskRecord,
};
use cuemesh_manifest::Entrypoint;
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::time::timeout;
mod text_protocol;
use text_protocol::{
    claude_frame, codex_item, codex_metadata, exchange, no_tools, passive, read_frame, send,
};

fn rejected() -> ServerError {
    ServerError::InvalidRequest("Selected engine did not confirm a compatible text turn".into())
}

impl Resolved {
    fn provider(&self) -> &'static str {
        if self.choice.engine_id == "codex" {
            "codex-app-server"
        } else {
            "claude-cli"
        }
    }

    fn input(&self, prompt: &str) -> Vec<Value> {
        let mut blocks = Vec::new();
        if let Some(quoted) = &self.quoted_history {
            blocks.push(json!({"type":"text","text":quoted}));
        }
        blocks.push(json!({"type":"text","text":prompt}));
        blocks
    }

    async fn report(&self, sink: DeltaSink<'_>, accepted: bool) -> Result<(), ServerError> {
        let mut data = json!({
            "run_id":sink.task.id, "attempt":sink.task.attempts,
            "session_id":self.choice.session_id, "agent_id":self.choice.agent_id,
            "engine_id":self.choice.engine_id, "provider":self.provider(),
            "revision":self.choice.revision,
        });
        let kind = if accepted {
            data["model"] = json!(self.model);
            "prompt.options.accepted"
        } else {
            data["reason"] = json!("execution_not_confirmed");
            "prompt.options.rejected"
        };
        let receipt = event(&self.choice.session_id, kind, data);
        if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
            return Err(stale());
        }
        Ok(())
    }

    async fn run(
        &self,
        state: &AppState,
        sink: DeltaSink<'_>,
        user: &MessageRecord,
    ) -> Result<String, ServerError> {
        let root = tempfile::tempdir().map_err(|_| rejected())?;
        let isolated = isolation::Isolation::new(root.path().to_owned())?;
        let home = isolated.for_account(&state.account_id)?;
        // Acquire before spawn so cancellation drops the contained process first.
        #[cfg(windows)]
        let mut launch = self.pin_launch(&home)?;
        let runtime = agent_env::Launch {
            home: Some(home),
            ..Default::default()
        };
        let mut command = self.command();
        let codex = self.choice.engine_id == "codex";
        if codex {
            command.push("app-server".into());
        } else {
            command.extend([
                "--disable-slash-commands".into(),
                "--setting-sources".into(),
                String::new(),
            ]);
        }
        let entry = Entrypoint {
            command: Some(command),
            extra: [
                ("protocol".into(), json!(self.provider())),
                ("tools".into(), json!("")),
                ("local_runtime_default".into(), json!(true)),
            ]
            .into(),
            ..Default::default()
        };
        let options = run_options::RunOptions {
            model: Some(self.model.clone()),
            permission_mode: Some("plan".into()),
            ..Default::default()
        };
        let mut process = spawn_agent_process(
            &runtime,
            &entry,
            None,
            (!codex).then_some((r#"{"mcpServers":{}}"#, true)),
            (!codex).then_some(&options),
            None,
            None,
        )
        .await?;
        let turn = async {
            if !process.child.is_contained() {
                return Err(rejected());
            }
            #[cfg(windows)]
            if let Some(guard) = launch.as_mut() {
                resolve(state, sink.task, true).await?;
                guard.publish()?;
            }
            let thread = if codex {
                Some(self.start_thread(&mut process).await?)
            } else {
                None
            };
            // Spawning and native preflight may race revocation or replacement.
            // Never send the prompt on a stale receipt.
            resolve(state, sink.task, true).await?;
            sink.mark_dispatch(user).await?;
            let input = self.input(&sink.task.prompt);
            if let Some(thread) = thread {
                self.codex(&mut process, &thread, input).await
            } else {
                self.claude(&mut process, sink, input).await
            }
        };
        let result = timeout(
            turn_timeouts::entrypoint_acp_turn_timeouts(&entry).absolute,
            turn,
        )
        .await;
        process.terminate().await;
        result.map_err(|_| rejected())?
    }

    async fn start_thread(&self, process: &mut AcpProcess) -> Result<String, ServerError> {
        exchange(process, 1, "initialize", json!({
            "clientInfo":{"name":"cuemesh","title":"CueMesh","version":env!("CARGO_PKG_VERSION")}
        })).await?;
        send(process, json!({"method":"initialized"})).await?;
        let started = exchange(
            process,
            2,
            "thread/start",
            json!({
                "ephemeral":true, "model":self.model, "sandbox":"read-only",
                "approvalPolicy":"on-request", "dynamicTools":[],
                "config":{"mcp_servers":{}, "web_search":"disabled", "project_doc_max_bytes":0,
                    "features":{"shell_tool":false,"apply_patch_freeform":false,"multi_agent":false,
                        "js_repl":false,"apps":false,"plugins":false,"hooks":false}}
            }),
        )
        .await?;
        if started["model"] != self.model
            || runtime_policy::normalize_codex_sandbox_value(&started["sandbox"])
                != Some("read-only")
            || runtime_policy::normalize_codex_approval_value(&started["approvalPolicy"])
                != Some("on-request")
            || started["thread"]
                .get("model")
                .is_some_and(|v| v != &self.model)
        {
            return Err(rejected());
        }
        Ok(id(&started["thread"]["id"])?.to_owned())
    }

    async fn codex(
        &self,
        process: &mut AcpProcess,
        thread: &str,
        mut input: Vec<Value>,
    ) -> Result<String, ServerError> {
        for block in &mut input {
            block["text_elements"] = json!([]);
        }
        let start = exchange(process, 3, "turn/start", json!({
            "threadId":thread, "model":self.model, "input":input,
            "approvalPolicy":"on-request", "sandboxPolicy":{"type":"readOnly","networkAccess":false},
        })).await?;
        let turn = id(&start["turn"]["id"])?;
        if start["turn"].get("model").is_some_and(|v| v != &self.model) {
            return Err(rejected());
        }
        let mut text = String::new();
        loop {
            let frame = read_frame(process).await?;
            let payload = &frame["params"];
            if frame.get("id").is_some()
                || !codex_metadata(payload)
                || payload.get("threadId").is_some_and(|v| v != thread)
                || payload.get("turnId").is_some_and(|v| v != turn)
                || [payload, &payload["item"], &payload["turn"]]
                    .iter()
                    .any(|row| row.get("model").is_some_and(|v| v != &self.model))
            {
                return Err(rejected());
            }
            match frame["method"].as_str() {
                Some("item/started" | "item/completed") => {
                    if payload["threadId"] != thread || payload["turnId"] != turn {
                        return Err(rejected());
                    }
                    let item = &payload["item"];
                    if !codex_item(item) {
                        return Err(rejected());
                    }
                    match item["type"].as_str() {
                        Some("agentMessage")
                            if frame["method"] == "item/completed"
                                && matches!(
                                    item["phase"].as_str(),
                                    None | Some("final_answer")
                                ) =>
                        {
                            text = item["text"].as_str().ok_or_else(rejected)?.to_owned();
                        }
                        Some("userMessage" | "agentMessage" | "reasoning") => {}
                        _ => return Err(rejected()),
                    }
                }
                Some("turn/completed") => {
                    if payload["threadId"] != thread
                        || payload["turn"]["id"] != turn
                        || payload["turn"]["status"] != "completed"
                        || text.trim().is_empty()
                    {
                        return Err(rejected());
                    }
                    return Ok(text);
                }
                Some(method) if passive(method) => {}
                Some(
                    "turn/started"
                    | "item/agentMessage/delta"
                    | "item/reasoning/textDelta"
                    | "item/reasoning/summaryPartAdded"
                    | "item/reasoning/summaryTextDelta",
                ) if payload["threadId"] == thread
                    && (payload["turnId"] == turn || payload["turn"]["id"] == turn) => {}
                _ => return Err(rejected()),
            }
        }
    }

    async fn claude(
        &self,
        process: &mut AcpProcess,
        sink: DeltaSink<'_>,
        input: Vec<Value>,
    ) -> Result<String, ServerError> {
        send(
            process,
            json!({
                "type": "user", "message": { "role":"user", "content":input }
            }),
        )
        .await?;
        process.stdin.shutdown().await.map_err(|_| rejected())?;
        let mut native = None;
        loop {
            let frame = read_frame(process).await?;
            if frame["type"] == "system" && frame["subtype"] == "init" {
                if native.is_some()
                    || !no_tools(&frame)
                    || frame["model"] != self.model
                    || frame["permissionMode"] != "plan"
                    || frame["tools"]
                        .as_array()
                        .is_none_or(|tools| !tools.is_empty())
                {
                    return Err(rejected());
                }
                native = Some(id(&frame["session_id"])?.to_owned());
                continue;
            }
            let session = native.as_deref().ok_or_else(rejected)?;
            if frame.get("session_id").is_some_and(|v| v != session)
                || frame.get("model").is_some_and(|v| v != &self.model)
                || !claude_frame(&frame)
                || frame
                    .pointer("/message/model")
                    .is_some_and(|v| v != &self.model)
                || frame
                    .pointer("/event/message/model")
                    .is_some_and(|v| v != &self.model)
                || frame.get("modelUsage").is_some_and(|v| {
                    v.as_object()
                        .is_none_or(|usage| usage.keys().any(|model| model != &self.model))
                })
            {
                return Err(rejected());
            }
            if frame["type"] == "result" {
                if frame["session_id"] != session {
                    return Err(rejected());
                }
                if frame["is_error"] == true {
                    let message = frame
                        .get("result")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .or_else(|| {
                            frame
                                .get("errors")
                                .and_then(Value::as_array)
                                .and_then(|arr| arr.first())
                                .and_then(Value::as_str)
                        })
                        .unwrap_or("Claude CLI returned an error");
                    return Err(sink.provider_failure("claude-cli", message).await);
                }
                if frame["subtype"] != "success" || frame["is_error"] != false {
                    return Err(rejected());
                }
                return frame["result"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned)
                    .ok_or_else(rejected);
            }
        }
    }
}

fn id(value: &Value) -> Result<&str, ServerError> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(rejected)
}

pub(crate) async fn prompt(
    state: &AppState,
    task: &TaskRecord,
    user: &MessageRecord,
) -> Result<(Option<String>, Option<Value>), ServerError> {
    let resolved = resolve(state, task, true).await?;
    let privacy = stream_privacy::Stream::new(state);
    let sink = DeltaSink {
        store: state.store.as_ref(),
        task,
        approvals: &state.pending_run_approvals,
        media: None,
        privacy: &privacy,
        receipts: None,
    };
    let result = resolved.run(state, sink, user).await;
    resolved.report(sink, result.is_ok()).await?;
    let output = match result {
        Ok(output) => output,
        Err(err @ ServerError::ProviderTurnFailed(_)) => return Err(err),
        Err(_) => return Err(rejected()),
    };
    Ok((
        Some(privacy.complete(&output)),
        Some(json!({"model":resolved.model})),
    ))
}
