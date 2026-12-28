//! Durable, account-scoped run inputs. Runtime adapters are the sole consumers.
use super::*;
use cuemesh_persist::{run_control::Effect, SteerInput};

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Capability {
    Native,
    NextStep,
    None,
}

pub(super) async fn capability(state: &AppState, agent_id: &str) -> Capability {
    let Ok(directory) = custom_agents::for_agent(state, agent_id).await else {
        return Capability::None;
    };
    let Ok(agent) = directory.agent(agent_id) else {
        return Capability::None;
    };
    if model_api::is_model_api_agent(agent) {
        return Capability::None;
    }
    match agent.entrypoints.get("acp") {
        Some(entry) if codex_app_server::matches(entry) || pi_rpc::matches(entry) => {
            Capability::Native
        }
        Some(entry) if is_claude_cli(entry) => Capability::NextStep,
        _ => Capability::None,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InputRequest {
    content: String,
    idempotency_key: String,
}

pub(super) async fn post_input(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(run): Path<String>,
    Json(req): Json<InputRequest>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        forward(
            &state,
            &run,
            run_control::Caller::new(&principal, "http"),
            &req.content,
            &req.idempotency_key,
        )
        .await?,
    ))
}

pub(super) async fn prepare(
    state: &AppState,
    task: &TaskRecord,
    content: &str,
    key: &str,
) -> Result<Effect, ServerError> {
    if task.source == foreground::SOURCE || crate::engine_selection::selection(task)?.is_some() {
        return Ok(Effect::Refuse("explicit_execution_required"));
    }
    validate_prompt(content)?;
    identifier(key, "idempotency key")?;
    let Some(session) = task.session_id.as_deref() else {
        return Ok(Effect::Refuse("missing_session"));
    };
    sync::ensure_session_home(state, session).await?;
    let delivery = Delivery::for_session(state, session, &task.agent_id, Some(task)).await;
    // The caller supplies a stable request key, of which we store only the
    // digest. Bind the receipt to the original input before privacy filtering.
    let request = delivery.input(state, content, fingerprint(key, &task.id, content));
    let key = digest(&json!(key));
    if let Err(error) = runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        session,
        &state.scope.account_id,
    )
    .await
    {
        if !matches!(error, ServerError::Conflict(_)) {
            return Err(error);
        }
        // An already committed receipt is still readable. Never treat a
        // retry after revocation as permission to create a fresh input.
        let Some(existing) = state.store.steer_input(&task.id, &key).await? else {
            return Err(error);
        };
        if !existing.matches_request(&request) {
            return Err(ServerError::Conflict(
                "input key reused for different content".into(),
            ));
        }
    }
    Ok(Effect::Steer {
        input: request,
        capability: json!(delivery.capability),
        reason: delivery.reason,
    })
}

pub(super) fn fingerprint(key: &str, run: &str, content: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("valid HMAC key");
    mac.update(b"cuemesh:steer:v1\0");
    mac.update(run.as_bytes());
    mac.update(&[0]);
    mac.update(content.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub(super) struct Delivery {
    capability: Capability,
    reason: &'static str,
    pub(super) live: bool,
}

impl Delivery {
    pub(super) async fn for_session(
        state: &AppState,
        session: &str,
        agent: &str,
        task: Option<&TaskRecord>,
    ) -> Self {
        let capability = capability(state, agent).await;
        let pending = state
            .pending_run_approvals
            .for_session(session)
            .await
            .iter()
            .any(|a| task.is_some_and(|t| t.id == a.run_id));
        let question =
            task.is_some_and(|t| t.waiting_reason.as_deref() == Some("waiting_for_input"));
        let live = capability != Capability::None
            && task.is_some_and(|t| t.status == "running" && t.kind == "prompt")
            && !pending
            && !question;
        let reason = if pending {
            "pending_approval"
        } else if question {
            "waiting_for_input"
        } else if capability == Capability::None {
            "runtime_has_no_steering"
        } else if !live {
            "next_turn"
        } else {
            "waiting_for_step"
        };
        Self {
            capability,
            reason,
            live,
        }
    }

    pub(super) fn input(&self, state: &AppState, content: &str, fingerprint: String) -> SteerInput {
        SteerInput {
            id: Uuid::new_v4().to_string(),
            fingerprint: Some(fingerprint),
            content: stream_privacy::Stream::new(state).complete(content),
            state: if self.live { "queued" } else { "next_turn" }.into(),
        }
    }

    pub(super) async fn receipt(
        &self,
        state: &AppState,
        task: &TaskRecord,
        key_hash: &str,
        input: SteerInput,
    ) -> Result<Value, ServerError> {
        let receipt = json!({"reason":self.reason,"steer":self.capability});
        delivery(state, &task.id, key_hash, &receipt, input).await
    }
}

/// Only a top-level acknowledgment of this exact user message can substitute
/// for an absent result UUID. Tool results and child messages are unrelated.
pub(super) fn claude_replay(frame: &Value, id: &str, session: Option<&str>) -> bool {
    frame["type"] == "user"
        && frame["parent_tool_use_id"].is_null()
        && frame["uuid"] == id
        && frame["isReplay"] == true
        && frame["message"]["role"] == "user"
        && !frame["message"]["content"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_result"))
        && session.is_none_or(|expected| {
            frame["session_id"]
                .as_str()
                .is_none_or(|actual| expected == actual)
        })
}

/// Legacy inputs additionally expose the changing provider delivery state.
/// The nested control receipt always remains the original admission result.
pub(super) async fn forward(
    state: &AppState,
    run: &str,
    caller: run_control::Caller<'_>,
    content: &str,
    key: &str,
) -> Result<Value, ServerError> {
    let receipt = run_control::submit(
        state,
        run,
        caller,
        Some(key),
        run_control::Signal::Steer {
            content: content.into(),
        },
    )
    .await?;
    let mut result = if receipt["input_id"].is_string() {
        let key_hash = digest(&json!(key));
        let input = state
            .store
            .steer_input(run, &key_hash)
            .await?
            .ok_or_else(|| ServerError::NotFound("steer input".into()))?;
        delivery(state, run, &key_hash, &receipt, input).await?
    } else {
        receipt.clone()
    };
    result["control"] = receipt;
    Ok(result)
}

// Internal fixture callers exercise the same path as authenticated callers.
#[cfg(test)]
pub(super) async fn submit(
    state: &AppState,
    task: &TaskRecord,
    content: &str,
    key: &str,
) -> Result<Value, ServerError> {
    forward(
        state,
        &task.id,
        run_control::Caller::internal("test"),
        content,
        key,
    )
    .await
}

async fn delivery(
    state: &AppState,
    run: &str,
    key_hash: &str,
    receipt: &Value,
    mut input: SteerInput,
) -> Result<Value, ServerError> {
    // Only the adapter owns the write. Disconnecting cannot withdraw the input.
    if receipt["reason"] == "waiting_for_step" {
        for _ in 0..20 {
            if !matches!(input.state.as_str(), "queued" | "sending" | "starting") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            if let Some(current) = state.store.steer_input(run, key_hash).await? {
                input = current;
            }
        }
    }
    let returned = if input.state == "handoff_returned" {
        let id = format!("handoff_run_steer_{}", input.id);
        Some(
            state
                .store
                .handoff(&id)
                .await?
                .and_then(|h| h.return_reason)
                .ok_or_else(|| {
                    ServerError::Conflict("missing returned correction receipt".into())
                })?,
        )
    } else {
        None
    };
    Ok(cuemesh_persist::run_control::steer_delivery(
        run,
        &input.id,
        &input.state,
        receipt,
        state.store.taken_over(run).await?,
        returned.as_deref(),
    ))
}

/// Poll the durable queue even when the adapter is blocked reading a silent
/// process. read_until preserves partial frames across select cancellation.
pub(super) struct Inbox {
    account: String,
    tick: tokio::time::Interval,
    buffer: Vec<u8>,
}
pub(super) enum Frame {
    Provider(Value),
    Input(SteerInput),
}

impl Inbox {
    pub(super) fn new(account: &str) -> Self {
        let period = Duration::from_millis(120);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            account: account.to_owned(),
            tick,
            buffer: Vec::new(),
        }
    }
    pub(super) async fn read(
        &mut self,
        process: &mut AcpProcess,
        sink: Option<DeltaSink<'_>>,
        ready: bool,
    ) -> Result<Frame, ServerError> {
        loop {
            tokio::select! {
                biased;
                // A continuously readable stream of deltas must not starve
                // the FIFO. Never reserve halfway through a provider frame.
                _ = self.tick.tick(), if ready && sink.is_some() && self.buffer.is_empty() => {
                    // The competing read can make partial progress after the
                    // select guard has been evaluated, before this tick wins.
                    if !self.buffer.is_empty() { continue; }
                    let Some(sink) = sink else { continue };
                    let input = sink.store.reserve_input(sink.task).await?;
                    // Even a slow store must give the provider a chance to
                    // make progress before another poll can win.
                    self.tick.reset();
                    if let Some(input) = input {
                        run_control::wait_for_runtime(sink.store,sink.task).await?;
                        let session = sink.task.session_id.as_deref().unwrap_or_default();
                        // A note accepted during a tool call may outlive the
                        // policy grant. Recheck before writing to the process.
                        if runtime_policy::ensure_session_not_revoked(sink.store, session, &self.account).await.is_err() {
                            sink.store.resolve_input(sink.task, &input.id, false).await?;
                            continue;
                        }
                        return Ok(Frame::Input(input))
                    }
                }
                count = process.stdout.read_until(b'\n', &mut self.buffer) => {
                    let count = count.map_err(|_| ServerError::BadGateway("runtime stream read failed".into()))?;
                    if count == 0 {
                        return Err(ServerError::BadGateway("runtime stream closed before result".into()));
                    }
                    let value = serde_json::from_slice(&self.buffer)?;
                    self.buffer.clear();
                    return Ok(Frame::Provider(value))
                }
            }
        }
    }
}
