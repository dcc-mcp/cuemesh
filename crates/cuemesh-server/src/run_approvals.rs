use super::*;

const APPROVAL_TTL_SECS: i64 = 300;

#[derive(Clone, Default)]
pub(crate) struct PendingRunApprovals(Arc<Mutex<HashMap<(String, String), PendingApprovalEntry>>>);

struct PendingApprovalEntry {
    session_id: String,
    expires_at: String,
    expires_at_unix: i64,
    allowed_option_ids: Vec<String>,
    sender: tokio::sync::oneshot::Sender<String>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PendingApprovalSummary {
    pub(crate) approval_id: String,
    pub(crate) session_id: String,
    pub(crate) run_id: String,
    pub(crate) expires_at: String,
}

#[derive(Clone, Debug, Serialize)]
struct ApprovalOptionView {
    id: String,
    label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DecideRunApprovalInput {
    option_id: String,
}

struct CleanupGuard {
    map: PendingRunApprovals,
    key: (String, String),
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.map.0.try_lock() {
            guard.remove(&self.key);
        } else {
            let map = self.map.clone();
            let key = self.key.clone();
            tokio::spawn(async move {
                map.0.lock().await.remove(&key);
            });
        }
    }
}

impl PendingRunApprovals {
    pub(crate) async fn cancel_for_run(&self, run_id: &str) {
        let mut guard = self.0.lock().await;
        guard.retain(|(rid, _), _| rid != run_id);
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
) -> Result<Option<Value>, ServerError> {
    let options = parse_permission_options(params);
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
    let allowed_option_ids: Vec<String> = options.iter().map(|opt| opt.id.clone()).collect();
    let (sender, receiver) = tokio::sync::oneshot::channel::<String>();
    let key = (sink.task.id.clone(), approval_id.clone());
    sink.approvals.0.lock().await.insert(
        key.clone(),
        PendingApprovalEntry {
            session_id: session_id.to_owned(),
            expires_at: expires_at.clone(),
            expires_at_unix,
            allowed_option_ids,
            sender,
        },
    );
    let _guard = CleanupGuard {
        map: sink.approvals.clone(),
        key,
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

    match timeout(Duration::from_secs(APPROVAL_TTL_SECS as u64), receiver).await {
        Ok(Ok(selected)) => Ok(Some(json!({
            "outcome": "selected",
            "optionId": selected,
        }))),
        Ok(Err(_)) => Err(ServerError::InvalidRequest("run stopped".into())),
        Err(_) => Ok(Some(json!({ "outcome": "cancelled" }))),
    }
}

pub(super) async fn decide(
    State(state): State<AppState>,
    Path((run_id, approval_id)): Path<(String, String)>,
    Json(input): Json<DecideRunApprovalInput>,
) -> Result<Json<Value>, ServerError> {
    conversations::identifier(&input.option_id, "option_id")?;
    let task = state
        .store
        .get_task(&run_id)
        .await?
        .filter(|task| task.status == "running")
        .ok_or_else(|| {
            let approvals = state.pending_run_approvals.clone();
            let rid = run_id.clone();
            tokio::spawn(async move {
                approvals.cancel_for_run(&rid).await;
            });
            ServerError::NotFound(approval_id.clone())
        })?;

    let now_unix = Utc::now().timestamp();
    let entry = {
        let mut guard = state.pending_run_approvals.0.lock().await;
        let key = (run_id.clone(), approval_id.clone());
        let Some(existing) = guard.get(&key) else {
            return Err(ServerError::NotFound(approval_id));
        };
        if existing.expires_at_unix <= now_unix {
            guard.remove(&key);
            return Err(ServerError::NotFound(approval_id));
        }
        if !existing
            .allowed_option_ids
            .iter()
            .any(|allowed| allowed == &input.option_id)
        {
            return Err(ServerError::InvalidRequest(
                "option_id is not advertised by this approval request".into(),
            ));
        }
        guard.remove(&key).expect("verified key exists")
    };

    let resolved = event(
        &entry.session_id,
        "prompt.approval.resolved",
        json!({
            "run_id": run_id,
            "attempt": task.attempts,
            "approval_id": approval_id,
            "option_id": input.option_id,
        }),
    );
    if !state.store.append_prompt_delta(&task, &resolved).await? {
        return Err(ServerError::NotFound(approval_id));
    }
    let _ = entry.sender.send(input.option_id.clone());
    Ok(Json(json!({
        "run_id": run_id,
        "approval_id": approval_id,
        "option_id": input.option_id,
        "status": "resolved",
    })))
}
