//! Authenticated run-scoped control ingress. Surface adapters only translate
//! explicit actions. New messages and dispatcher chat never enter this path.
use super::*;
use cuemesh_core::platform::Principal;
use cuemesh_persist::run_control::{Control, Effect};
use std::sync::Weak;

mod decisions;
mod forms;
mod routes;
pub(super) use decisions::{commit_prepared, decide_durable, resolve_prepared};
pub(super) use forms::{form_request, request_form};
pub(super) use routes::{channel, list, mcp, post, Input};

#[derive(Clone, Copy)]
pub(crate) struct Caller<'a> {
    pub principal: Option<&'a Principal>,
    pub source: &'a str,
}

impl<'a> Caller<'a> {
    pub fn new(principal: &'a Principal, source: &'a str) -> Self {
        Self {
            principal: Some(principal),
            source,
        }
    }

    pub fn internal(source: &'a str) -> Self {
        Self {
            principal: None,
            source,
        }
    }

    pub(super) fn control(
        self,
        state: &AppState,
        run: &str,
        key: Option<&str>,
        signal: &Signal,
    ) -> Result<Control, ServerError> {
        envelope(
            state,
            run,
            match signal {
                Signal::ApprovalDecision(_)
                | Signal::Answer { .. }
                | Signal::Takeover {}
                | Signal::HandBack {} => self.approver(state)?,
                _ => self.actor(signal.needs_owner())?,
            },
            self.source,
            key,
            signal,
        )
    }

    // The instance owner can explicitly target an isolated SQLite account.
    // Shared stores always require a grant in the current tenant.
    fn approver(self, state: &AppState) -> Result<String, ServerError> {
        if state.store.tenants().is_none() && self.principal.is_some_and(|p| p.has_role("owner")) {
            self.actor(true)
        } else {
            artifacts::mcp_provider::require_scoped_approver(state, self.principal)
        }
    }

    fn actor(self, human: bool) -> Result<String, ServerError> {
        if human {
            return artifacts::mcp_provider::require_human_approval_actor(self.principal);
        }
        Ok(self
            .principal
            .map(|p| p.subject_id.clone())
            .unwrap_or_else(|| format!("service:{}", self.source)))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    // Only the authenticated, session-bound card handler can set this field.
    #[serde(skip)]
    pub(crate) card_session: Option<String>,
    pub approval_id: String,
    pub decision: Option<String>,
    pub option_id: Option<String>,
    pub value: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum Signal {
    Steer {
        content: String,
    },
    Answer {
        request_id: String,
        content: Value,
    },
    ApprovalDecision(Decision),
    Takeover {},
    HandBack {},
    Cancel {},
    // Only the personal route may pair this cancellation with a replacement
    // admission. It remains one of the six public kinds on the wire.
    #[serde(skip_deserializing)]
    Preempt {
        note: String,
        source: String,
        options: Value,
    },
}

impl Signal {
    fn kind(&self) -> &'static str {
        match self {
            Self::Steer { .. } => "steer",
            Self::Answer { .. } => "answer",
            Self::ApprovalDecision(_) => "approval_decision",
            Self::Takeover {} => "takeover",
            Self::HandBack {} => "hand_back",
            Self::Cancel {} | Self::Preempt { .. } => "cancel",
        }
    }

    fn needs_owner(&self) -> bool {
        !matches!(self, Self::Steer { .. } | Self::Cancel {})
    }

    fn projection(&self, state: &AppState) -> Value {
        let privacy = stream_privacy::Stream::new(state);
        match self {
            Self::Steer { content } => {
                json!({"content": privacy.complete(content)})
            }
            Self::ApprovalDecision(d) => json!({
                "approval_id": privacy.complete(&d.approval_id),
                "decision": d.decision.as_deref().map(|v|privacy.complete(v)),
                "option_id": d.option_id.as_deref().map(|v|privacy.complete(v)),
                "has_value":d.value.is_some(),
            }),
            Self::Answer {
                request_id,
                content,
            } => json!({
                "request_id":privacy.complete(request_id), "field_count":content.as_object().map(|o|o.len()),
            }),
            Self::Preempt { .. } => json!({"mode":"preempt"}),
            _ => json!({}),
        }
    }
}

/// Runtime-only state belongs to the account, like each live approval. The
/// transaction is still authoritative across independent server instances.
#[derive(Default, Clone)]
pub(super) struct Pending {
    locks: Arc<Mutex<HashMap<String, Weak<Mutex<()>>>>>,
    forms: forms::Waiters,
}

impl Pending {
    async fn enter(&self, run: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lane = {
            let mut locks = self.locks.lock().await;
            locks.retain(|_, lock| lock.strong_count() != 0);
            if let Some(lane) = locks.get(run).and_then(Weak::upgrade) {
                lane
            } else {
                let lane = Arc::new(Mutex::new(()));
                locks.insert(run.into(), Arc::downgrade(&lane));
                lane
            }
        };
        lane.lock_owned().await
    }
}

fn envelope(
    state: &AppState,
    run: &str,
    actor: String,
    source: &str,
    key: Option<&str>,
    signal: &Signal,
) -> Result<Control, ServerError> {
    let generated;
    let key = match key {
        Some(k) => k,
        None => {
            generated = Uuid::new_v4().to_string();
            &generated
        }
    };
    identifier(key, "idempotency key")?;
    identifier(source, "control source")?;
    if stream_privacy::Stream::new(state).complete(source) != source {
        return Err(ServerError::InvalidRequest("invalid control source".into()));
    }
    if !source
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(ServerError::InvalidRequest("invalid control source".into()));
    }
    // Surface is deliberately excluded so retries can cross transports.
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("valid HMAC key");
    mac.update(b"cuemesh:control:v1\0");
    mac.update(&serde_json::to_vec(&(run, &actor, signal))?);
    Ok(Control {
        id: format!("ctl_{}", Uuid::new_v4().simple()),
        run_id: run.into(),
        actor,
        source: source.into(),
        kind: signal.kind(),
        received_at: now(),
        payload: signal.projection(state),
        key_hash: digest(&json!(key)),
        fingerprint: hex::encode(mac.finalize().into_bytes()),
    })
}

pub(crate) async fn submit(
    state: &AppState,
    run: &str,
    caller: Caller<'_>,
    key: Option<&str>,
    signal: Signal,
) -> Result<Value, ServerError> {
    let control = caller.control(state, run, key, &signal)?;
    submit_control(state, control, key, signal).await
}

/// Live calls already constructed the authenticated envelope for policy
/// checks and retry lookup. Preserve that identity and its receive time.
pub(super) async fn submit_control(
    state: &AppState,
    control: Control,
    key: Option<&str>,
    signal: Signal,
) -> Result<Value, ServerError> {
    let quota_subject = cuemesh_persist::quota::Subject::current();
    let turn = state
        .pending_run_approvals
        .controls()
        .enter(&control.run_id)
        .await;
    let state = state.clone();
    let key = key.map(str::to_owned);
    // Once admitted to the lane, a client disconnect cannot interrupt the
    // commit, skip notification of a waiter or let the next control overtake it.
    tokio::spawn(async move {
        let _turn = turn;
        quota_subject
            .scope(dispatch(&state, control, key.as_deref(), signal))
            .await
    })
    .await
    .map_err(|_| ServerError::Unavailable("control dispatcher stopped".into()))?
}

async fn dispatch(
    state: &AppState,
    control: Control,
    key: Option<&str>,
    signal: Signal,
) -> Result<Value, ServerError> {
    let run_id = control.run_id.clone();
    let run = run_id.as_str();
    // A retry must not need the original approval slot, runtime or even a live task.
    if let Some(receipt) = state.store.control_receipt(&control).await? {
        return Ok(receipt);
    }
    let Some(task) = state.store.get_task(run).await? else {
        // Tool runs can have PolicyGuard approvals but no scheduler controls.
        return if let Signal::ApprovalDecision(d) = signal {
            decisions::apply(state, control, d).await
        } else {
            Ok(state
                .store
                .apply_control(control, Effect::Refuse("unsupported_run"))
                .await?
                .receipt)
        };
    };
    // Existing pre-inbox FIFO rows still carry a valid request fingerprint.
    // Only a matching durable input can cross the terminal-state refusal here.
    let inactive = terminal(&task.status) || task.status == "cancel_requested";
    let old_steer = inactive
        && matches!(signal, Signal::Steer { .. })
        && state
            .store
            .steer_input(run, &control.key_hash)
            .await?
            .is_some();
    let effect = if task.source == crate::foreground::SOURCE && !matches!(signal, Signal::Cancel {})
    {
        Effect::Refuse("foreground_turn_only")
    } else if inactive && !old_steer {
        Effect::Refuse("inactive_run")
    } else {
        match signal {
            Signal::Takeover {} => Effect::Takeover,
            Signal::HandBack {} => Effect::HandBack,
            Signal::Cancel {} | Signal::Preempt { .. } => Effect::Cancel,
            Signal::Steer { content } => {
                let key = key.ok_or_else(|| {
                    ServerError::InvalidRequest("steer requires idempotency_key".into())
                })?;
                steer::prepare(state, &task, &content, key).await?
            }
            Signal::ApprovalDecision(d) => return decisions::apply(state, control, d).await,
            Signal::Answer {
                request_id,
                content,
            } => return forms::answer(state, &task, control, request_id, content).await,
        }
    };
    let committed = state.store.apply_control(control, effect).await?;
    if !committed.replay {
        match committed.receipt["outcome"].as_str() {
            Some("cancel_requested" | "cancelled") => {
                conversations::release_cancelled_approvals(state, run).await?
            }
            Some("queued" | "handed_back") => state.scheduler_notify.notify_one(),
            _ => {}
        }
    }
    Ok(committed.receipt)
}

pub(crate) async fn cancel(
    state: &AppState,
    run: &str,
    caller: Caller<'_>,
    key: Option<&str>,
) -> Result<TaskRecord, ServerError> {
    submit(state, run, caller, key, Signal::Cancel {}).await?;
    state
        .store
        .get_task(run)
        .await?
        .map(sanitize_task_receipt)
        .ok_or_else(|| ServerError::NotFound(run.into()))
}

/// Do not keep a storage connection or the inbox lane while waiting. In
/// particular, hand-back and cancellation must always be able to get through.
pub(super) async fn wait_for_runtime(
    store: &dyn Store,
    task: &TaskRecord,
) -> Result<(), ServerError> {
    while !store.runtime_ready(task).await? {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}
