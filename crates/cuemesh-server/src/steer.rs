//! Durable, account-scoped run inputs. Runtime adapters are the sole consumers.
use super::*;
use cuemesh_persist::SteerInput;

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
    Path(run): Path<String>,
    Json(req): Json<InputRequest>,
) -> Result<Json<Value>, ServerError> {
    let task = state
        .store
        .get_task(&run)
        .await?
        .ok_or(ServerError::NotFound(run))?;
    Ok(Json(
        submit(&state, &task, &req.content, &req.idempotency_key).await?,
    ))
}

pub(super) async fn submit(
    state: &AppState,
    task: &TaskRecord,
    content: &str,
    key: &str,
) -> Result<Value, ServerError> {
    validate_prompt(content)?;
    identifier(key, "idempotency key")?;
    let Some(session) = task.session_id.as_deref() else {
        return Ok(json!({"run_id":task.id,"outcome":"refused","reason":"missing_session"}));
    };
    sync::ensure_session_home(state, session).await?;
    let capability = capability(state, &task.agent_id).await;
    let pending = state
        .pending_run_approvals
        .for_session(session)
        .await
        .iter()
        .any(|a| a.run_id == task.id);
    let live = capability != Capability::None && task.status == "running" && !pending;
    // The caller supplies a stable request key, of which we store only the
    // digest. Bind the receipt to the original input before privacy filtering.
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("valid HMAC key");
    mac.update(b"cuemesh:steer:v1\0");
    mac.update(task.id.as_bytes());
    mac.update(&[0]);
    mac.update(content.as_bytes());
    let fingerprint = hex::encode(mac.finalize().into_bytes());
    let key = digest(&json!(key));
    let request = SteerInput {
        id: Uuid::new_v4().to_string(),
        fingerprint: Some(fingerprint),
        content: stream_privacy::Stream::new(state).complete(content),
        state: if live { "queued" } else { "next_turn" }.into(),
    };
    let Some(mut input) = state.store.submit_input(&task.id, &key, request).await? else {
        let reason = if state.store.session_resume(session).await?["needs_reconciliation"] == true {
            "needs_reconciliation"
        } else if task.kind != "prompt" {
            "unsupported_run"
        } else {
            "inactive_run_or_session"
        };
        return Ok(json!({"run_id":task.id,"outcome":"refused","reason":reason}));
    };
    state.scheduler_notify.notify_one();
    // A bounded wait only improves the receipt. A disconnected client never
    // owns the runtime write or the lifetime of the accepted input.
    if live {
        for _ in 0..20 {
            if !matches!(input.state.as_str(), "queued" | "sending") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            if let Some(receipt) = state.store.steer_input(&task.id, &key).await? {
                input = receipt;
            }
        }
    }
    let outcome = match input.state.as_str() {
        "steered" => "steered",
        "stopped" | "unconfirmed" => "refused",
        _ => "queued",
    };
    let reason = match input.state.as_str() {
        "steered" => "runtime_accepted",
        "stopped" => "explicit_stop",
        "unconfirmed" => "provider_outcome_unconfirmed",
        "scheduled" => "next_turn_scheduled",
        "sending" => "awaiting_confirmation",
        _ if pending => "pending_approval",
        _ if capability == Capability::None => "runtime_has_no_steering",
        "next_turn" => "next_turn",
        _ => "waiting_for_step",
    };
    Ok(
        json!({"run_id":task.id,"input_id":input.id,"steer":capability,
        "outcome":outcome,"reason":reason,
        "next_run_id":(input.state=="scheduled").then(||format!("run_steer_{}",input.id))}),
    )
}

/// Poll the durable queue even when the adapter is blocked reading a silent
/// process. read_until preserves partial frames across select cancellation.
pub(super) struct Inbox {
    tick: tokio::time::Interval,
    buffer: Vec<u8>,
}
pub(super) enum Frame {
    Provider(Value),
    Input(SteerInput),
}

impl Inbox {
    pub(super) fn new() -> Self {
        let mut tick = tokio::time::interval(Duration::from_millis(120));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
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
                count = process.stdout.read_until(b'\n', &mut self.buffer) => {
                    let count = count.map_err(|_| ServerError::BadGateway("runtime stream read failed".into()))?;
                    if count == 0 {
                        return Err(ServerError::BadGateway("runtime stream closed before result".into()));
                    }
                    let value = serde_json::from_slice(&self.buffer)?;
                    self.buffer.clear();
                    return Ok(Frame::Provider(value))
                }
                _ = self.tick.tick(), if ready && sink.is_some() => {
                    if !self.buffer.is_empty() { continue; }
                    if let Some(sink) = sink {
                        if let Some(input) = sink.store.reserve_input(sink.task).await? {
                            return Ok(Frame::Input(input))
                        }
                    }
                }
            }
        }
    }
}
