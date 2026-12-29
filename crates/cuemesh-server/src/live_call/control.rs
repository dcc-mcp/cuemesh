//! Explicit controls from a negotiated Live Call client. Transcript processing
//! stays separate and never guesses form values or turns speech into steering.
use super::*;
use crate::run_control::{Caller, Input, Signal};
use cuemesh_core::platform::Principal;

pub(crate) async fn post_control(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((call_id, run)): Path<(String, String)>,
    Json(input): Json<Input>,
) -> Result<Json<Value>, ServerError> {
    let (key, signal) = input.bound()?;
    let caller = Caller::new(&principal, "voice");
    let meta = caller.control(&state, &run, Some(&key), &signal)?;
    let missing = || ServerError::NotFound("run not found on this call".into());
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(missing)?;
    let task = state
        .store
        .get_task(&run)
        .await?
        .filter(|t| {
            t.source == "live"
                && t.agent_id == call.agent_id
                && t.session_id.as_ref() == Some(&call.session_id)
                && t.context
                    .as_ref()
                    .is_some_and(|ctx| ctx["attrs"]["call_id"] == call_id)
        })
        .ok_or_else(missing)?;
    if state.store.voice_call_for_run(&run).await?.as_deref() != Some(call_id.as_str()) {
        return Err(missing());
    }
    if let Some(receipt) = state.store.control_receipt(&meta).await? {
        return Ok(Json(receipt));
    }
    if terminal(&task.status) || task.status == "cancel_requested" {
        return Ok(Json(
            run_control::submit_control(&state, meta, Some(&key), signal).await?,
        ));
    }
    if let Signal::ApprovalDecision(decision) = &signal {
        let scope = call.dcc_target.as_ref().map(|_| call_id.as_str());
        let pending = state
            .pending_run_approvals
            .peek_for_call(&call.session_id, scope)
            .await
            .filter(|card| {
                card.run_id == run
                    && card.approval_id == decision.approval_id
                    && card.bound_call.as_deref() == scope
            })
            .ok_or_else(missing)?;
        let choice = decision.decision.as_deref().ok_or_else(|| {
            ServerError::InvalidRequest("explicit voice decision required".into())
        })?;
        let option = match choice {
            "deny" => pending.deny_option_id.as_deref(),
            "allow" => {
                let config = load_live_config(&state)
                    .await
                    .map_err(|_| ServerError::Forbidden)?;
                let risk = classify_pending_approval_risk(
                    &pending.title,
                    &pending.detail,
                    pending.verified_read_only,
                    &config.approval.always_ui,
                );
                if !voice_may_approve(&config.approval, risk) {
                    return Err(ServerError::Forbidden);
                }
                pending.allow_option_id.as_deref()
            }
            _ => None,
        }
        .ok_or(ServerError::Forbidden)?;
        if decision.value.is_some() || decision.option_id.as_deref().is_some_and(|v| v != option) {
            return Err(ServerError::InvalidRequest(
                "choice does not match the voice prompt".into(),
            ));
        }
        if let Some(target) = &call.dcc_target {
            target
                .check_approval(&state, &call, &run)
                .await
                .map_err(|_| ServerError::Forbidden)?;
        }
        let prepared = state
            .pending_run_approvals
            .prepare_decision(
                &state,
                &run,
                &decision.approval_id,
                Some(option),
                Some(choice),
                "voice",
                &meta.actor,
            )
            .await?
            .ok_or_else(missing)?;
        // Preserve the spoken decision path's lock order: slow host verification
        // happens before the interrupt and admission locks.
        let _turn = call.interrupt_lock.lock().await;
        let _admission = call.enter(&state).await.map_err(|_| missing())?;
        return Ok(Json(
            run_control::commit_prepared(&state, meta, prepared).await?,
        ));
    }
    if matches!(signal, Signal::Steer { .. } | Signal::HandBack {}) {
        dcc_context::verify_run_host(&state, &task).await?;
    }
    let _admission = call.enter(&state).await.map_err(|_| missing())?;
    Ok(Json(
        run_control::submit_control(&state, meta, Some(&key), signal).await?,
    ))
}
