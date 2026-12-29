//! Explicit scheduler rewind. The authenticated account selects the store,
//! and only a human owner may clear an external-effect fence.
use super::*;
use axum::Extension;
use cuemesh_core::platform::Principal;
use cuemesh_persist::task_checkpoints::{
    CheckpointPage, RewindReceipt, RewindRequest, REWIND_PREFIX,
};

mod validation;
pub(super) use validation::{prepare_prompt, prepare_team};

#[cfg(test)]
mod tests;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/tasks/{id}/checkpoints", get(list))
        .route("/api/v1/tasks/{id}/rewind", post(rewind))
        .route("/api/v1/tasks/{id}/rewind/reconcile", post(reconcile))
        .layer(middleware::map_response(sync::no_store))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    after: Option<i64>,
    limit: Option<i64>,
    account_id: Option<String>,
}

async fn scope(
    state: &AppState,
    principal: &Principal,
    account: Option<&str>,
) -> Result<AppState, ServerError> {
    if account.is_some() {
        artifacts::mcp_provider::require_scoped_approver(state, Some(principal))?;
    }
    owner_approval_scope(state, account).await
}

async fn list(
    accounts::ScopedState(state): accounts::ScopedState,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<ListQuery>,
) -> Result<Json<CheckpointPage>, ServerError> {
    let state = scope(&state, &principal, query.account_id.as_deref()).await?;
    Ok(Json(
        state
            .store
            .task_checkpoints(&id, query.after.unwrap_or(0), query.limit.unwrap_or(100))
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindBody {
    checkpoint_id: String,
    idempotency_key: Option<String>,
    account_id: Option<String>,
}

async fn rewind(
    accounts::ScopedState(state): accounts::ScopedState,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<RewindBody>,
) -> Result<(StatusCode, Json<RewindReceipt>), ServerError> {
    artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
    let state = scope(&state, &principal, request.account_id.as_deref()).await?;
    identifier(&request.checkpoint_id, "checkpoint_id")?;
    if headers.get_all("idempotency-key").iter().count() > 1 {
        return Err(ServerError::InvalidRequest(
            "expected one idempotency key".into(),
        ));
    }
    let key = match (request_key(&headers)?, request.idempotency_key.as_deref()) {
        (Some(header), Some(body)) if header != body => {
            return Err(ServerError::InvalidRequest(
                "idempotency keys disagree".into(),
            ))
        }
        (Some(key), _) | (_, Some(key)) => key,
        _ => {
            return Err(ServerError::InvalidRequest(
                "rewind requires an idempotency key".into(),
            ))
        }
    };
    identifier(key, "idempotency key")?;
    let receipt = state
        .store
        .rewind_task(RewindRequest {
            task_id: id,
            checkpoint_id: request.checkpoint_id,
            key_digest: conversations::digest(&json!(key)),
            new_run_id: format!("{REWIND_PREFIX}{}", Uuid::new_v4().simple()),
            at: now(),
        })
        .await?;
    state
        .pending_run_approvals
        .cancel_for_run(&receipt.previous_attempt_id)
        .await;
    if receipt.status == "queued" {
        state.scheduler_notify.notify_one();
    }
    Ok((StatusCode::ACCEPTED, Json(receipt)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    checkpoint_id: String,
    decision: String,
    account_id: Option<String>,
}

async fn reconcile(
    accounts::ScopedState(state): accounts::ScopedState,
    Extension(principal): Extension<Principal>,
    Path(attempt): Path<String>,
    Json(request): Json<Decision>,
) -> Result<Json<RewindReceipt>, ServerError> {
    artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
    // A replacement decision can clear a prompt fence. Use the same explicit
    // owner boundary as POST /sessions/{id}/reconciliations/{run}.
    if state.token.as_deref().is_none_or(str::is_empty) {
        return Err(ServerError::Unauthorized);
    }
    let state = owner_approval_scope(&state, request.account_id.as_deref()).await?;
    if request.decision != "verified_safe_to_retry" {
        return Err(ServerError::InvalidRequest(
            "expected verified_safe_to_retry after checking external state".into(),
        ));
    }
    identifier(&request.checkpoint_id, "checkpoint_id")?;
    let receipt = state
        .store
        .reconcile_rewind(&attempt, &request.checkpoint_id, &now())
        .await?;
    if receipt.status == "queued" {
        state.scheduler_notify.notify_one();
    }
    Ok(Json(receipt))
}

/// Keep the scheduler's thread lock, but use a fresh provider lane. An old
/// warm thread, a later compaction or a native session can contain future turns.
pub(super) fn is_rewind(task: &TaskRecord) -> bool {
    task.id.starts_with(REWIND_PREFIX)
}

pub(super) async fn history(
    state: &AppState,
    task: &TaskRecord,
    session: &str,
    user_id: &str,
) -> Result<Vec<MessageRecord>, ServerError> {
    let mut messages = if is_rewind(task) {
        state.store.rewind_history(&task.id, session).await?
    } else {
        let mut rows = state.store.list_messages(session).await?;
        if let Some(pos) = rows.iter().position(|message| message.id == user_id) {
            rows.truncate(pos);
        }
        rows
    };
    // Only the provider's copy is filtered. Retain the conversation and its
    // ordering, including answers, without replaying another editor's context.
    dcc_route::scope_history(task.context.as_ref(), &mut messages);
    Ok(messages)
}
