//! Controls have no prompt, task or permission to speak through the model.
//! Keep the compact receipt separate so replay cannot act on the next run.
use super::*;
use cuemesh_core::platform::{Principal, DEFAULT_TENANT_ID, LOCAL_OWNER_SUBJECT};
use cuemesh_persist::user_tasks::{ControlEvent, ControlStep};

pub(super) type Reply = (StatusCode, Json<Value>);

pub(super) struct Control<'a> {
    event: ControlEvent,
    principal: &'a Principal,
}

impl<'a> Control<'a> {
    /// The run ledger deduplicates per run. Bind the HTTP interrupt to the
    /// conversation too, before selecting the active run, so a retry cannot
    /// interrupt the next queued request.
    pub fn interrupt(call: &ActiveCall, key: &str, principal: &'a Principal) -> Self {
        Self {
            principal,
            event: ControlEvent {
                session_id: call.session_id.clone(),
                call_id: call.call_id.clone(),
                event_id: format!("interrupt_{}", conversations::digest(&json!(key))),
                digest: conversations::digest(&json!(["interrupt", principal.subject_id, key])),
            },
        }
    }

    pub fn new(call: &ActiveCall, req: &UtteranceRequest, principal: &'a Principal) -> Self {
        // The legacy receipt was already isolated by account. Preserve its
        // fingerprint for the canonical principal of each account. Distinct
        // subjects inside that scope must never replay one another's controls.
        let canonical = if principal.tenant_id == DEFAULT_TENANT_ID {
            principal.subject_id == LOCAL_OWNER_SUBJECT
        } else {
            principal.subject_id == format!("account:{}", principal.tenant_id)
        };
        let mut digest = reconnect::digest(req);
        if !canonical {
            digest = conversations::digest(&json!([principal.subject_id, digest]));
        }
        Self {
            principal,
            event: ControlEvent {
                session_id: call.session_id.clone(),
                call_id: call.call_id.clone(),
                event_id: req.utterance_id.clone(),
                digest,
            },
        }
    }

    fn checked(&self, state: &AppState, receipt: Value) -> Result<Reply, LiveCallError> {
        if receipt["control"] == "approval" || receipt["approvalId"].is_string() {
            crate::artifacts::mcp_provider::require_scoped_approver(state, Some(self.principal))
                .map_err(|_| LiveCallError::Forbidden)?;
        } else if receipt["control"] == "model" {
            accounts::require_owner(self.principal).map_err(|_| LiveCallError::Forbidden)?;
        }
        Ok((StatusCode::ACCEPTED, Json(receipt)))
    }

    pub async fn replay(&self, state: &AppState) -> Result<Option<Reply>, LiveCallError> {
        if crate::identity::storage_account(self.principal) != Some(state.account_id.as_str()) {
            return Err(LiveCallError::Forbidden);
        }
        state
            .store
            .voice_control(self.event.clone(), ControlStep::Read)
            .await?
            .map(|receipt| self.checked(state, receipt))
            .transpose()
    }

    /// Reserve before a model change, approval or stop. If a process dies
    /// between reserve and finish, callers must inspect the affected operation.
    pub async fn apply(
        self,
        state: &AppState,
        call: &ActiveCall,
        kind: &str,
        operation: impl Future<Output = Result<Reply, LiveCallError>>,
    ) -> Result<Reply, LiveCallError> {
        if crate::identity::storage_account(self.principal) != Some(state.account_id.as_str())
            || (kind == "model" && accounts::require_owner(self.principal).is_err())
            || (kind == "approval"
                && crate::artifacts::mcp_provider::require_scoped_approver(
                    state,
                    Some(self.principal),
                )
                .is_err())
        {
            return Err(LiveCallError::Forbidden);
        }
        {
            let _guard = call.enter(state).await?;
            if let Some(prior) = state
                .store
                .voice_control(self.event.clone(), ControlStep::Reserve)
                .await?
            {
                return self.checked(state, prior);
            }
        }
        let (status, Json(mut result)) = operation.await?;
        result["control"] = json!(kind);
        state
            .store
            .voice_control(self.event, ControlStep::Finish(result.clone()))
            .await?;
        Ok((status, Json(result)))
    }
}

impl ActiveCall {
    /// Literal acknowledgements are client-managed. They never enter the
    /// provider's appendText/appendSpeech channels or the agent's history.
    pub(super) async fn control_feedback(&self, kind: &str, text: &str) {
        self.emit(
            "live.control.feedback",
            json!({
                "callId":self.call_id,"control":kind,"text":text,
                "transport":"client_managed","yieldOnSpeech":true
            }),
        )
        .await;
    }
}

pub(super) fn kind(req: &UtteranceRequest) -> Option<&'static str> {
    let text = req.text.trim();
    if is_live_cancel_intent(text) {
        Some("stop")
    } else if parse_voice_approval_intent(text) != VoiceApprovalIntent::Other {
        Some("approval")
    } else if req.user_task.is_none() && is_live_progress_query(text) {
        Some("status")
    } else {
        None
    }
}
