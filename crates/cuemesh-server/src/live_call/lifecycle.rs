//! Call-scoped recovery and retirement. No offer or answer is cached.
use super::*;
use cuemesh_core::platform::Principal;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Reserve a proof-bearing offer until admission finishes. The old call can
/// disappear while its upstream is still stopping, before a new ID exists.
#[derive(Default)]
pub(super) struct Starting {
    sessions: std::sync::Mutex<std::collections::HashSet<String>>,
}

pub(super) struct OfferGuard<'a> {
    pending: &'a Starting,
    session: &'a str,
}

impl Starting {
    pub(super) fn reserve<'a>(
        &'a self,
        session: &'a str,
        protected: bool,
    ) -> Result<Option<OfferGuard<'a>>, LiveCallError> {
        let mut pending = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if pending.contains(session) {
            return Err(LiveCallError::CallInProgress(
                "Voice negotiation is in progress".into(),
            ));
        }
        Ok(protected.then(|| {
            pending.insert(session.to_owned());
            OfferGuard {
                pending: self,
                session,
            }
        }))
    }
}

impl Drop for OfferGuard<'_> {
    fn drop(&mut self) {
        self.pending
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(self.session);
    }
}

pub(super) struct StartProof([u8; 32]);

impl<'de> Deserialize<'de> for StartProof {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let invalid = || serde::de::Error::custom("expected a 32-byte lowercase hex start proof");
        let raw = String::deserialize(deserializer).map_err(|_| invalid())?;
        if raw.len() != 64
            || !raw
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid());
        }
        Ok(Self(Sha256::digest(raw.as_bytes()).into()))
    }
}

impl StartProof {
    fn matches(&self, other: &Self) -> bool {
        self.0.ct_eq(&other.0).into()
    }

    fn bind(
        &self,
        state: &AppState,
        principal: &Principal,
        session: &SessionRecord,
        target: Option<&DccTarget>,
    ) -> Self {
        // A scoped registry is shared by clients of the same account. Include
        // the authenticated identity and the server-resolved conversation too.
        let scope = json!([
            "live-start-v1",
            state.account_id,
            principal.tenant_id,
            principal.workspace_id,
            principal.subject_id,
            principal.auth_method,
            session.id,
            session.agent_id,
            target,
            target.and_then(DccTarget::verified_launch)
        ]);
        Self(
            Sha256::new()
                .chain_update(self.0)
                .chain_update(scope.to_string())
                .finalize()
                .into(),
        )
    }
}

impl CreateLiveSessionRequest {
    pub(super) fn validate_recovery(&self) -> Result<(), LiveCallError> {
        if self.start_proof.is_none() && self.previous_start_proof.is_none() {
            return Ok(());
        }
        if self.replace_existing
            || self
                .session_id
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
            || self.start_proof.as_ref().is_none_or(|proof| {
                self.previous_start_proof
                    .as_ref()
                    .is_some_and(|old| old.matches(proof))
            })
        {
            return Err(LiveCallError::InvalidRequest(
                "Recovery requires a session, a fresh start proof and no forced replacement".into(),
            ));
        }
        Ok(())
    }
}

/// Claim only the exact verified entry. A second retry cannot remove its
/// successor, including when an earlier DELETE or expiry is still draining.
pub(super) async fn prepare_start(
    state: &AppState,
    principal: &Principal,
    session: &SessionRecord,
    req: &CreateLiveSessionRequest,
) -> Result<Option<StartProof>, LiveCallError> {
    let bind = |proof: &StartProof| proof.bind(state, principal, session, req.dcc_target.as_ref());
    let fresh = req.start_proof.as_ref().map(bind);
    let previous = req.previous_start_proof.as_ref().map(bind);
    let old = {
        let sessions = state.live_calls.by_session.lock().await;
        let Some(id) = sessions.get(&session.id) else {
            return Ok(fresh);
        };
        let busy = || {
            LiveCallError::CallInProgress(format!(
                "session '{}' already has an active live call ({id})",
                session.id
            ))
        };
        let mut calls = state.live_calls.calls.lock().await;
        let call = calls.get(id).ok_or_else(busy)?;
        let allowed = match (&call.start_proof, &previous) {
            (Some(stored), Some(presented)) => {
                stored.matches(presented)
                    && req
                        .agent_id
                        .as_ref()
                        .is_none_or(|agent| agent == &call.agent_id)
            }
            (None, None) => req.replace_existing,
            _ => false,
        };
        if !allowed {
            return Err(busy());
        }
        calls.remove(id).ok_or_else(busy)?
    };
    // Once removed, retirement must finish even if this HTTP client goes away.
    let task = tokio::spawn(retire(state.clone(), old, End::Replaced));
    match timeout(Duration::from_secs(3), task).await {
        Ok(Ok(())) => Ok(fresh),
        _ => Err(LiveCallError::ServiceUnavailable(
            "Previous voice call is still closing".into(),
        )),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum End {
    Hangup,
    Replaced,
    Expired,
    ProviderClosed,
    Transport,
}

impl End {
    pub(super) fn from_provider(params: &Value) -> Self {
        match params["reason"].as_str() {
            Some("session_expired" | "expired" | "time_limit") => Self::Expired,
            _ => Self::ProviderClosed,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Hangup => "client_hangup",
            Self::Replaced => "replaced",
            Self::Expired => "session_expired",
            Self::ProviderClosed => "provider_closed",
            Self::Transport => "provider_disconnected",
        }
    }
}

/// Only the provider that negotiated this call gets its sender. Dropping a
/// sender without a terminal signal is normal for client-managed transports.
pub(super) fn observe(state: &AppState, call: &Arc<ActiveCall>, mut end: mpsc::Receiver<End>) {
    if end.is_closed() && end.is_empty() {
        return;
    }
    let state = state.clone();
    let owner = Arc::downgrade(call);
    tokio::spawn(async move {
        let Some(reason) = end.recv().await else {
            return;
        };
        let Some(call) = owner.upgrade() else { return };
        {
            let mut calls = state.live_calls.calls.lock().await;
            if !calls
                .get(&call.call_id)
                .is_some_and(|active| Arc::ptr_eq(active, &call))
            {
                return;
            }
            calls.remove(&call.call_id);
        }
        retire(state, call, reason).await;
    });
}

/// The caller exclusively removed this call from the registry. Fence input
/// before freeing the conversation and emit closure before upstream shutdown.
pub(super) async fn retire(state: AppState, call: Arc<ActiveCall>, end: End) {
    call.retire().await;
    user_tasks::retire_input(&state, &call.session_id, &call.call_id).await;
    if end != End::Hangup {
        state
            .pending_run_approvals
            .cancel_for_call(&call.session_id, &call.call_id)
            .await;
    }
    {
        let mut sessions = state.live_calls.by_session.lock().await;
        if sessions.get(&call.session_id) == Some(&call.call_id) {
            sessions.remove(&call.session_id);
        }
    }
    let share_reason = if end == End::Hangup {
        "hangup"
    } else {
        end.reason()
    };
    video::retire_share(&call, share_reason).await;
    call.emit(
        "live.closed",
        json!({
            "callId":call.call_id,"sessionId":call.session_id,"reason":end.reason()
        }),
    )
    .await;
    call.upstream.stop().await;
}
