use super::*;

const APPROVAL_TTL_SECS: i64 = 300;

type PendingMap = HashMap<(String, String), PendingApprovalEntry>;

#[derive(Clone, Default)]
pub(crate) struct PendingRunApprovals(Arc<Mutex<PendingMap>>);

struct PendingApprovalEntry {
    slot: Arc<ApprovalSlot>,
    session_id: String,
    attempt: i64,
    bound_call: Option<String>,
    title: String,
    detail: String,
    expires_at: String,
    expires_at_unix: i64,
    options: Vec<ApprovalOptionView>,
    sender: tokio::sync::oneshot::Sender<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingApprovalInspect {
    pub(crate) bound_call: Option<String>,
    pub(crate) run_id: String,
    pub(crate) approval_id: String,
    pub(crate) title: String,
    pub(crate) detail: String,
    pub(crate) allow_option_id: Option<String>,
    pub(crate) deny_option_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PendingApprovalSummary {
    pub(crate) approval_id: String,
    pub(crate) session_id: String,
    pub(crate) run_id: String,
    pub(crate) title: String,
    pub(crate) detail: String,
    pub(crate) options: Vec<ApprovalOptionView>,
    pub(crate) expires_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct ApprovalOptionView {
    pub(crate) id: String,
    pub(crate) label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) kind: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DecideRunApprovalInput {
    option_id: String,
}

// Each registration has its own identity, even if a run and approval ID are reused.
// The same mutex serializes writes for this registration only.
struct ApprovalSlot {
    key: (String, String),
    decision: Mutex<()>,
    resolution_id: Uuid,
}

impl ApprovalSlot {
    fn new(key: (String, String)) -> Arc<Self> {
        Arc::new(Self {
            key,
            decision: Mutex::new(()),
            resolution_id: Uuid::new_v4(),
        })
    }

    fn current<'a>(self: &Arc<Self>, pending: &'a PendingMap) -> Option<&'a PendingApprovalEntry> {
        pending
            .get(&self.key)
            .filter(|entry| Arc::ptr_eq(&entry.slot, self))
    }

    fn take(self: &Arc<Self>, pending: &mut PendingMap) -> Option<PendingApprovalEntry> {
        self.current(pending)?;
        pending.remove(&self.key)
    }
}

struct CleanupGuard {
    map: PendingRunApprovals,
    slot: Arc<ApprovalSlot>,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.map.0.try_lock() {
            let _ = self.slot.take(&mut guard);
        } else {
            let map = self.map.clone();
            let slot = self.slot.clone();
            tokio::spawn(async move {
                let mut guard = map.0.lock().await;
                let _ = slot.take(&mut guard);
            });
        }
    }
}

fn classify_approval_option(opt: &ApprovalOptionView) -> Option<&'static str> {
    // ACP kinds carry the decision. A label may describe the action's history
    // (for example, "Allow previously rejected command").
    if let Some(kind) = opt.kind.as_deref().and_then(approval_choice) {
        return Some(kind);
    }
    match (approval_choice(&opt.id), approval_choice(&opt.label)) {
        (Some(id), Some(label)) if id != label => None,
        (id, label) => id.or(label),
    }
}

fn approval_choice(value: &str) -> Option<&'static str> {
    match value.trim().to_ascii_lowercase().as_str() {
        "allow" | "allow_once" | "allow_always" | "allow once" | "allow always" | "approve"
        | "accept" | "acceptforsession" | "allow for session" => Some("allow"),
        "reject" | "reject_once" | "reject_always" | "reject once" | "reject always" | "deny"
        | "decline" | "cancel" => Some("deny"),
        _ => None,
    }
}

pub(super) fn has_allow_option(request: &Value) -> bool {
    parse_permission_options(request)
        .iter()
        .any(|option| classify_approval_option(option) == Some("allow"))
}

/// A checked selection; commit still fences expiry, call closure and run cancellation.
pub(crate) struct PreparedApproval {
    slot: Arc<ApprovalSlot>,
    task: TaskRecord,
    chosen: String,
    source: &'static str,
}

impl PendingRunApprovals {
    pub(crate) async fn cancel_for_run(&self, run_id: &str) -> usize {
        let mut guard = self.0.lock().await;
        let before = guard.len();
        guard.retain(|(rid, _), _| rid != run_id);
        before.saturating_sub(guard.len())
    }

    pub(crate) async fn cancel_for_session(&self, session_id: &str) -> usize {
        let mut guard = self.0.lock().await;
        let before = guard.len();
        guard.retain(|_, entry| entry.session_id != session_id || entry.bound_call.is_some());
        before.saturating_sub(guard.len())
    }

    pub(crate) async fn cancel_for_call(&self, session_id: &str, call_id: &str) {
        self.0.lock().await.retain(|_, entry| {
            entry.session_id != session_id || entry.bound_call.as_deref() != Some(call_id)
        });
    }

    pub(crate) async fn peek_for_call(
        &self,
        session_id: &str,
        bound_call: Option<&str>,
    ) -> Option<PendingApprovalInspect> {
        let now_unix = Utc::now().timestamp();
        let guard = self.0.lock().await;
        guard
            .iter()
            .filter(|(_, entry)| entry.session_id == session_id && entry.expires_at_unix > now_unix)
            // A different call's card can only be used to reject a misdirected
            // voice decision. It must never hide this call's own pending card.
            .min_by_key(|(_, entry)| {
                (
                    entry.bound_call.as_deref() != bound_call,
                    entry.expires_at_unix,
                )
            })
            .map(|((run_id, approval_id), entry)| {
                let allow_option_id = entry
                    .options
                    .iter()
                    .find(|o| classify_approval_option(o) == Some("allow"))
                    .map(|o| o.id.clone());
                let deny_option_id = entry
                    .options
                    .iter()
                    .find(|o| classify_approval_option(o) == Some("deny"))
                    .map(|o| o.id.clone());
                PendingApprovalInspect {
                    bound_call: entry.bound_call.clone(),
                    run_id: run_id.clone(),
                    approval_id: approval_id.clone(),
                    title: entry.title.clone(),
                    detail: entry.detail.clone(),
                    allow_option_id,
                    deny_option_id,
                }
            })
    }

    /// Resolve a pending ACP run approval while enforcing agreement with an
    /// explicit `allow` / `deny` decision. Rejects mismatched `option_id`
    /// selections (e.g. passing an allow option to `sa_run(deny)`).
    pub(crate) async fn resolve_pending_with_decision(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        source: &'static str,
    ) -> Result<Option<String>, ServerError> {
        let Some(prepared) = self
            .prepare_decision(state, run_id, approval_id, option_id, decision, source)
            .await?
        else {
            return Ok(None);
        };
        self.commit_decision(state, prepared).await.map(Some)
    }

    pub(crate) async fn prepare_decision(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        source: &'static str,
    ) -> Result<Option<PreparedApproval>, ServerError> {
        let guard = self.0.lock().await;
        let key = (run_id.to_owned(), approval_id.to_owned());
        let Some(existing) = guard.get(&key) else {
            return Ok(None);
        };
        if existing.expires_at_unix <= Utc::now().timestamp() || existing.sender.is_closed() {
            return Err(ServerError::NotFound(approval_id.to_owned()));
        }

        let chosen = if let Some(oid) = option_id.map(str::trim).filter(|s| !s.is_empty()) {
            let Some(opt) = existing.options.iter().find(|o| o.id == oid) else {
                return Err(ServerError::InvalidRequest(format!(
                    "option_id '{oid}' is not a valid option for approval '{approval_id}'"
                )));
            };
            if let Some(dec) = decision {
                if classify_approval_option(opt) != Some(dec) {
                    return Err(ServerError::InvalidRequest(format!(
                        "option_id '{oid}' does not confirm decision '{dec}'"
                    )));
                }
            }
            oid.to_owned()
        } else if let Some(dec) = decision {
            let matched = existing
                .options
                .iter()
                .find(|o| classify_approval_option(o) == Some(dec))
                .map(|o| o.id.clone());
            let Some(oid) = matched else {
                return Err(ServerError::InvalidRequest(format!(
                    "no ACP approval option matches decision '{dec}' for approval '{approval_id}'"
                )));
            };
            oid
        } else {
            return Err(ServerError::InvalidRequest(
                "option_id or decision ('allow' | 'deny') is required".into(),
            ));
        };

        // Only a known rejection can bypass process verification. The HTTP,
        // MCP and voice paths must all check the same execution attempt.
        let declining = existing
            .options
            .iter()
            .find(|opt| opt.id == chosen)
            .and_then(classify_approval_option)
            == Some("deny");
        let attempt = existing.attempt;
        let slot = existing.slot.clone();
        drop(guard);

        let task = state
            .store
            .get_task(run_id)
            .await?
            .filter(|t| t.status == "running" && t.attempts == attempt)
            .ok_or_else(|| ServerError::NotFound(approval_id.to_owned()))?;
        if !declining {
            dcc_context::verify_run_host(state, &task).await?;
        }
        Ok(Some(PreparedApproval {
            slot,
            task,
            chosen,
            source,
        }))
    }

    pub(crate) async fn commit_decision(
        &self,
        state: &AppState,
        prepared: PreparedApproval,
    ) -> Result<String, ServerError> {
        let slot = &prepared.slot;
        let session_id = prepared
            .task
            .session_id
            .as_deref()
            .ok_or_else(|| ServerError::NotFound(slot.key.1.clone()))?;
        let write = async {
            let mut resolved = event(
                session_id,
                "prompt.approval.resolved",
                json!({
                    "run_id": slot.key.0,
                    "attempt": prepared.task.attempts,
                    "approval_id": slot.key.1,
                    "option_id": prepared.chosen,
                    "source": prepared.source,
                }),
            );
            // A lost receipt must not produce a second durable decision on retry.
            resolved.id = format!("evt_{}", slot.resolution_id.simple());
            state
                .store
                .append_prompt_delta(&prepared.task, &resolved)
                .await
        };
        self.persist_decision(&prepared, write).await?;
        Ok(prepared.chosen)
    }

    async fn persist_decision(
        &self,
        prepared: &PreparedApproval,
        write: impl std::future::Future<Output = Result<bool, PersistError>>,
    ) -> Result<(), ServerError> {
        let slot = &prepared.slot;
        let missing = || ServerError::NotFound(slot.key.1.clone());
        let _writing = slot.decision.try_lock().map_err(|_| missing())?;
        let active = |entry: &PendingApprovalEntry| {
            entry.attempt == prepared.task.attempts
                && prepared.task.session_id.as_deref() == Some(entry.session_id.as_str())
                && entry.expires_at_unix > Utc::now().timestamp()
                && !entry.sender.is_closed()
        };
        let expires_at = {
            let pending = self.0.lock().await;
            let entry = slot
                .current(&pending)
                .filter(|e| active(e))
                .ok_or_else(missing)?;
            entry.expires_at_unix
        };

        // A failed write releases only this registration's reservation. No
        // entry is reinserted, so cancellations and replacements always win.
        let remaining = expires_at - Utc::now().timestamp();
        if remaining <= 0 {
            return Err(missing());
        }
        let stored = timeout(Duration::from_secs(remaining as u64), write)
            .await
            .map_err(|_| missing())??;
        let mut pending = self.0.lock().await;
        let entry = slot.take(&mut pending).ok_or_else(missing)?;
        // A false receipt fences a stopped or superseded attempt permanently.
        if !stored || !active(&entry) || entry.sender.send(prepared.chosen.clone()).is_err() {
            return Err(missing());
        }
        Ok(())
    }

    pub(crate) async fn for_session(&self, session_id: &str) -> Vec<PendingApprovalSummary> {
        let now_unix = Utc::now().timestamp();
        let guard = self.0.lock().await;
        guard
            .iter()
            .filter(|(_, entry)| entry.session_id == session_id && entry.expires_at_unix > now_unix)
            .map(|((run_id, approval_id), entry)| PendingApprovalSummary {
                approval_id: approval_id.clone(),
                session_id: entry.session_id.clone(),
                run_id: run_id.clone(),
                title: entry.title.clone(),
                detail: entry.detail.clone(),
                options: entry.options.clone(),
                expires_at: entry.expires_at.clone(),
            })
            .collect()
    }
}

fn parse_permission_options(params: &Value) -> Vec<ApprovalOptionView> {
    let Some(items) = params.get("options").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let id = item
            .get("optionId")
            .or_else(|| item.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let label = item
            .get("name")
            .or_else(|| item.get("label"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let (Some(id), Some(label)) = (id, label) {
            let kind = item
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            out.push(ApprovalOptionView {
                id: id.to_owned(),
                label: label.to_owned(),
                kind,
            });
        }
    }
    out
}

pub(super) async fn request_acp_permission(
    sink: DeltaSink<'_>,
    params: &Value,
    activity: Option<&turn_timeouts::TurnActivity>,
) -> Result<Option<Value>, ServerError> {
    let options = parse_permission_options(params);
    let mut seen = std::collections::HashSet::new();
    if options.iter().any(|opt| !seen.insert(&opt.id)) {
        // A duplicate identifier cannot communicate which option was selected.
        return Ok(Some(json!({"outcome": "cancelled"})));
    }
    if options.is_empty() {
        return Ok(None);
    }
    let session_id = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let approval_id = format!("appr_{}", Uuid::new_v4().simple());
    let expires_dt = Utc::now() + ChronoDuration::seconds(APPROVAL_TTL_SECS);
    let expires_at = expires_dt.to_rfc3339();
    let expires_at_unix = expires_dt.timestamp();
    let title = params
        .pointer("/toolCall/title")
        .or_else(|| params.get("title"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Approve runtime action");
    let detail = params
        .pointer("/toolCall/description")
        .or_else(|| params.pointer("/toolCall/kind"))
        .or_else(|| params.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let (sender, receiver) = tokio::sync::oneshot::channel::<String>();
    let slot = ApprovalSlot::new((sink.task.id.clone(), approval_id.clone()));
    sink.approvals.0.lock().await.insert(
        slot.key.clone(),
        PendingApprovalEntry {
            slot: slot.clone(),
            session_id: session_id.to_owned(),
            attempt: sink.task.attempts,
            bound_call: sink
                .task
                .context
                .as_ref()
                .filter(|ctx| ctx["kind"] == "dcc" && sink.task.source == "live")
                .and_then(|ctx| ctx["attrs"]["call_id"].as_str())
                .map(str::to_owned),
            title: title.to_owned(),
            detail: detail.to_owned(),
            expires_at: expires_at.clone(),
            expires_at_unix,
            options: options.clone(),
            sender,
        },
    );
    let _guard = CleanupGuard {
        map: sink.approvals.clone(),
        slot,
    };

    let requested = event(
        session_id,
        "prompt.approval.requested",
        json!({
            "run_id": sink.task.id,
            "attempt": sink.task.attempts,
            "approval_id": approval_id,
            "title": redact_secrets(title),
            "detail": redact_secrets(detail),
            "expires_at": expires_at,
            "options": options,
        }),
    );
    if !sink
        .store
        .append_prompt_delta(sink.task, &requested)
        .await?
    {
        return Err(ServerError::InvalidRequest("run stopped".into()));
    }

    let waiting = activity.map(turn_timeouts::TurnActivity::begin_waiting);
    let decision = timeout(Duration::from_secs(APPROVAL_TTL_SECS as u64), receiver).await;
    drop(waiting);
    match decision {
        Ok(Ok(selected)) => Ok(Some(json!({
            "outcome": "selected",
            "optionId": selected,
        }))),
        Ok(Err(_)) => Err(ServerError::InvalidRequest("run stopped".into())),
        Err(_) => {
            let expired = event(
                session_id,
                "prompt.approval.resolved",
                json!({"run_id":sink.task.id,"attempt":sink.task.attempts,
                    "approval_id":approval_id,"outcome":"expired"}),
            );
            if !sink.store.append_prompt_delta(sink.task, &expired).await? {
                return Err(ServerError::InvalidRequest("run stopped".into()));
            }
            Ok(Some(json!({ "outcome": "cancelled" })))
        }
    }
}

fn parse_pi_ui_options(params: &Value) -> Vec<ApprovalOptionView> {
    let Some(items) = params.get("options").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let value = item
            .get("value")
            .or_else(|| item.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let label = item
            .get("label")
            .or_else(|| item.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let (Some(id), Some(label)) = (value, label) else {
            continue;
        };
        out.push(ApprovalOptionView {
            id: id.to_owned(),
            label: label.to_owned(),
            kind: item
                .get("kind")
                .and_then(Value::as_str)
                .map(str::to_owned),
        });
    }
    out
}

/// Surface a pi `extension_ui_request` through the existing pending approval /
/// input request path. Nothing is answered implicitly; a timeout or stopped run
/// resolves to `None` so the runtime sees a cancellation.
pub(super) async fn request_pi_ui_request(
    sink: DeltaSink<'_>,
    params: &Value,
) -> Result<Option<Value>, ServerError> {
    let options = parse_pi_ui_options(params);
    if options.is_empty() {
        return Ok(Some(Value::Null));
    }
    let mut seen = std::collections::HashSet::new();
    if options.iter().any(|option| !seen.insert(&option.id)) {
        return Ok(Some(Value::Null));
    }
    let session_id = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let approval_id = format!("appr_{}", Uuid::new_v4().simple());
    let expires_dt = Utc::now() + ChronoDuration::seconds(APPROVAL_TTL_SECS);
    let expires_at = expires_dt.to_rfc3339();
    let expires_at_unix = expires_dt.timestamp();
    let title = params
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Approve pi extension request");
    let detail = params
        .get("message")
        .or_else(|| params.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let (sender, receiver) = tokio::sync::oneshot::channel::<String>();
    let slot = ApprovalSlot::new((sink.task.id.clone(), approval_id.clone()));
    sink.approvals.0.lock().await.insert(
        slot.key.clone(),
        PendingApprovalEntry {
            slot: slot.clone(),
            session_id: session_id.to_owned(),
            attempt: sink.task.attempts,
            bound_call: None,
            title: title.to_owned(),
            detail: detail.to_owned(),
            expires_at: expires_at.clone(),
            expires_at_unix,
            options: options.clone(),
            sender,
        },
    );
    let _guard = CleanupGuard {
        map: sink.approvals.clone(),
        slot,
    };
    let requested = event(
        session_id,
        "prompt.approval.requested",
        json!({
            "run_id": sink.task.id,
            "attempt": sink.task.attempts,
            "approval_id": approval_id,
            "provider": "pi-rpc",
            "title": redact_secrets(title),
            "detail": redact_secrets(detail),
            "expires_at": expires_at,
            "options": options,
        }),
    );
    if !sink
        .store
        .append_prompt_delta(sink.task, &requested)
        .await?
    {
        return Err(ServerError::InvalidRequest("run stopped".into()));
    }
    match timeout(Duration::from_secs(APPROVAL_TTL_SECS as u64), receiver).await {
        Ok(Ok(selected)) => Ok(Some(Value::String(selected))),
        Ok(Err(_)) => Err(ServerError::InvalidRequest("run stopped".into())),
        Err(_) => {
            let expired = event(
                session_id,
                "prompt.approval.resolved",
                json!({"run_id":sink.task.id,"attempt":sink.task.attempts,
                    "approval_id":approval_id,"outcome":"expired"}),
            );
            if !sink.store.append_prompt_delta(sink.task, &expired).await? {
                return Err(ServerError::InvalidRequest("run stopped".into()));
            }
            Ok(None)
        }
    }
}

pub(super) async fn decide(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((run_id, approval_id)): Path<(String, String)>,
    Json(input): Json<DecideRunApprovalInput>,
) -> Result<Json<Value>, ServerError> {
    conversations::identifier(&input.option_id, "option_id")?;
    state
        .pending_run_approvals
        .resolve_pending_with_decision(
            &state,
            &run_id,
            &approval_id,
            Some(&input.option_id),
            None,
            "http",
        )
        .await?
        .ok_or_else(|| ServerError::NotFound(approval_id.clone()))?;
    Ok(Json(json!({
        "run_id": run_id,
        "approval_id": approval_id,
        "option_id": input.option_id,
        "status": "resolved",
    })))
}

/// `GET /api/v1/sessions/{id}/approvals` — list active pending approvals for a session.
pub(super) async fn list_for_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = state
        .store
        .get_session(&session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("session '{session_id}' not found")))?;
    let approvals = state.pending_run_approvals.for_session(&session.id).await;
    Ok(Json(json!({
        "session_id": session.id,
        "approvals": approvals,
    })))
}

#[cfg(test)]
mod tests;
