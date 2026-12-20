use super::*;

const APPROVAL_TTL_SECS: i64 = 300;

#[derive(Clone, Default)]
pub(crate) struct PendingRunApprovals(Arc<Mutex<HashMap<(String, String), PendingApprovalEntry>>>);

struct PendingApprovalEntry {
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

fn classify_approval_option(opt: &ApprovalOptionView) -> Option<&'static str> {
    let kind = opt.kind.as_deref().unwrap_or("").to_ascii_lowercase();
    let id_low = opt.id.to_ascii_lowercase();
    let lbl_low = opt.label.to_ascii_lowercase();
    if kind.contains("reject")
        || kind.contains("deny")
        || id_low.contains("reject")
        || id_low.contains("deny")
        || id_low.contains("decline")
        || id_low.contains("cancel")
        || lbl_low.contains("deny")
        || lbl_low.contains("reject")
    {
        Some("deny")
    } else if kind.contains("allow")
        || kind.contains("approve")
        || id_low.contains("allow")
        || id_low.contains("approve")
        || id_low.contains("accept")
        || lbl_low.contains("allow")
        || lbl_low.contains("approve")
    {
        Some("allow")
    } else {
        None
    }
}

/// A checked selection; commit still fences expiry, call closure and run cancellation.
pub(crate) struct PreparedApproval {
    key: (String, String),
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

    pub(crate) async fn peek_for_session(
        &self,
        session_id: &str,
    ) -> Option<PendingApprovalInspect> {
        let now_unix = Utc::now().timestamp();
        let guard = self.0.lock().await;
        guard
            .iter()
            .filter(|(_, entry)| entry.session_id == session_id && entry.expires_at_unix > now_unix)
            .min_by_key(|(_, entry)| entry.expires_at_unix)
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
            key,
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
        let PreparedApproval {
            key,
            task,
            chosen,
            source,
        } = prepared;
        let (run_id, approval_id) = (&key.0, &key.1);
        // The gateway read can race expiry, interruption or another decision.
        let entry = {
            let mut pending = self.0.lock().await;
            let Some(entry) = pending.remove(&key) else {
                return Err(ServerError::NotFound(approval_id.to_owned()));
            };
            if entry.attempt != task.attempts
                || task.session_id.as_deref() != Some(entry.session_id.as_str())
                || entry.expires_at_unix <= Utc::now().timestamp()
                || entry.sender.is_closed()
            {
                return Err(ServerError::NotFound(approval_id.to_owned()));
            }
            entry
        };
        let resolved = event(
            &entry.session_id,
            "prompt.approval.resolved",
            json!({
                "run_id": run_id,
                "attempt": task.attempts,
                "approval_id": approval_id,
                "option_id": chosen,
                "source": source,
            }),
        );
        // The store fences the attempt and cancellation in one transaction.
        if !state.store.append_prompt_delta(&task, &resolved).await?
            || entry.sender.send(chosen.clone()).is_err()
        {
            return Err(ServerError::NotFound(approval_id.to_owned()));
        }
        Ok(chosen)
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
    let (sender, receiver) = tokio::sync::oneshot::channel::<String>();
    let key = (sink.task.id.clone(), approval_id.clone());
    sink.approvals.0.lock().await.insert(
        key.clone(),
        PendingApprovalEntry {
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
mod tests {
    use super::*;

    #[tokio::test]
    async fn pending_approvals_expose_full_card_metadata_and_codex_option_ids() {
        let approvals = PendingRunApprovals::default();
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let options = vec![
            ApprovalOptionView {
                id: "accept".into(),
                label: "Allow once".into(),
                kind: Some("allow_once".into()),
            },
            ApprovalOptionView {
                id: "decline".into(),
                label: "Decline".into(),
                kind: Some("reject_once".into()),
            },
        ];
        approvals.0.lock().await.insert(
            ("run_1".into(), "appr_1".into()),
            PendingApprovalEntry {
                session_id: "ses_1".into(),
                attempt: 1,
                bound_call: None,
                title: "Run command: ls".into(),
                detail: "Inspect workspace".into(),
                expires_at: timestamp_after_seconds(120),
                expires_at_unix: Utc::now().timestamp() + 120,
                options,
                sender: tx,
            },
        );

        let list = approvals.for_session("ses_1").await;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].title, "Run command: ls");
        assert_eq!(list[0].detail, "Inspect workspace");
        assert_eq!(list[0].options.len(), 2);
        assert_eq!(list[0].options[0].id, "accept");

        let peek = approvals.peek_for_session("ses_1").await.expect("pending");
        assert_eq!(peek.allow_option_id.as_deref(), Some("accept"));
        assert_eq!(peek.deny_option_id.as_deref(), Some("decline"));
    }
}
