//! Owner-managed activity and explicit, per-agent memory. Agent/source labels are
//! namespaces, not credentials or a grant of workspace or runtime authority.
use super::*;
use axum::extract::DefaultBodyLimit;
use axum::routing::delete;
use cuemesh_persist::{AgentMemory, FeedEntry, NewFeedEntry, NewMemory};
use sha2::Digest;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/sessions/{id}/resume", get(resume))
        .route(
            "/api/v1/sessions/{id}/reconciliations/{run}",
            get(reconciliation_receipt).post(acknowledge),
        )
        .route("/api/v1/feed", get(list_feed).post(append_feed))
        .route("/api/v1/agents/{id}/memory", post(remember))
        .route("/api/v1/agents/{id}/memory/hot", get(hot))
        .route("/api/v1/agents/{id}/memory/{memory_id}", delete(forget))
        // Large enough even for JSON escapes in every bounded text field.
        .layer(DefaultBodyLimit::max(32 * 1024))
}

/// Checked before request extraction and conditional responses. As on the work
/// owner routes, explicit credentials must not become anonymous local access.
pub(super) async fn require_instance_owner(
    State(state): State<AppState>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let headers = request.headers();
    let explicit =
        headers.contains_key(header::AUTHORIZATION) || headers.contains_key("x-cuemesh-token");
    let allowed = if explicit {
        has_api_token(&state, headers)
    } else if state.allows_anonymous_owner() {
        state.mode == "local"
            && state
                .bind
                .parse::<SocketAddr>()
                .is_ok_and(|addr| addr.ip().is_loopback())
    } else {
        web_chat::browser_authorized(&state, headers)
    };
    if allowed {
        next.run(request).await
    } else {
        ServerError::Unauthorized.into_response()
    }
}

// A logical namespace, not necessarily a currently installed manifest. This
// keeps explicit memories accessible after an agent goes offline/is removed.
fn agent_namespace(id: &str) -> Result<(), ServerError> {
    if id.is_empty()
        || id.len() > 256
        || id.trim() != id
        || matches!(id, "." | "..")
        || id
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\'))
    {
        return Err(ServerError::InvalidRequest(
            "invalid agent namespace".into(),
        ));
    }
    Ok(())
}

async fn resume(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    let snapshot = state.store.session_resume(&id).await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(snapshot)).into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Resolution {
    VerifiedSafeToContinue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Acknowledge {
    resolution: Resolution,
    note: String,
}

async fn reconciliation_receipt(
    State(state): State<AppState>,
    Path((id, run)): Path<(String, String)>,
) -> Result<Response, ServerError> {
    if state.token.is_none() {
        return Err(ServerError::Unauthorized);
    }
    let receipt = state.store.reconciliation_receipt(&id, &run).await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(receipt)).into_response())
}

async fn acknowledge(
    State(state): State<AppState>,
    Path((id, run)): Path<(String, String)>,
    Json(Acknowledge {
        resolution: Resolution::VerifiedSafeToContinue,
        note,
    }): Json<Acknowledge>,
) -> Result<Response, ServerError> {
    // Clearing a session fence is consequential. The ordinary anonymous
    // loopback exception is sufficient for inspection, never acknowledgement.
    if state.token.is_none() {
        return Err(ServerError::Unauthorized);
    }
    if note.trim().is_empty() || note.len() > 1024 || note.contains('\0') {
        return Err(ServerError::InvalidRequest(
            "a nonempty note of at most 1024 bytes is required".into(),
        ));
    }
    let note = redact_secrets(&note);
    let receipt = state.store.acknowledge_uncertain(&id, &run, &note).await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(receipt)).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedQuery {
    agent_id: Option<String>,
    before: Option<i64>,
    limit: Option<usize>,
}

async fn list_feed(
    State(state): State<AppState>,
    Query(query): Query<FeedQuery>,
) -> Result<Response, ServerError> {
    if let Some(id) = &query.agent_id {
        agent_namespace(id)?;
    }
    let page = state
        .store
        .list_feed(
            query.agent_id.as_deref(),
            query.before,
            query.limit.unwrap_or(50),
        )
        .await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(page)).into_response())
}

async fn append_feed(
    State(state): State<AppState>,
    Json(input): Json<NewFeedEntry>,
) -> Result<Json<FeedEntry>, ServerError> {
    if let Some(id) = &input.agent_id {
        agent_namespace(id)?;
    }
    if input.source.starts_with("multica.") {
        return Err(ServerError::InvalidRequest("reserved feed source".into()));
    }
    Ok(Json(state.store.append_feed(input).await?))
}

async fn remember(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<NewMemory>,
) -> Result<Json<AgentMemory>, ServerError> {
    agent_namespace(&id)?;
    Ok(Json(state.store.add_memory(&id, input).await?))
}

async fn forget(
    State(state): State<AppState>,
    Path((id, memory_id)): Path<(String, i64)>,
) -> Result<StatusCode, ServerError> {
    agent_namespace(&id)?;
    if memory_id <= 0 {
        return Err(ServerError::InvalidRequest(
            "memory ID must be positive".into(),
        ));
    }
    if state.store.remove_memory(&id, memory_id).await? {
        state.hot_memory.invalidate(&id);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HotQuery {
    limit: Option<usize>,
}

fn hot_etag(state: &AppState, id: &str, limit: usize, revision: i64) -> String {
    // Restoring a database starts a new instance. Agent ID never enters a raw
    // header; limits and agent namespaces cannot accidentally share validators.
    let digest = Sha256::digest(format!("{}\0{id}\0{limit}\0{revision}", state.instance_id));
    format!("\"hot-{}\"", hex::encode(digest))
}

fn if_none_match(headers: &HeaderMap, etag: &str) -> bool {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|value| {
            // '*' is a whole field, not a member of a quoted opaque tag.
            value.trim() == "*"
                || value
                    .split(',')
                    .map(str::trim)
                    .any(|tag| tag.strip_prefix("W/").unwrap_or(tag) == etag)
        })
}

fn hot_response(etag: String, body: impl IntoResponse) -> Response {
    (
        [
            (header::CACHE_CONTROL, "private, no-cache".to_owned()),
            (header::ETAG, etag),
        ],
        body,
    )
        .into_response()
}

async fn hot(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<HotQuery>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    agent_namespace(&id)?;
    let limit = query.limit.unwrap_or(16);
    if !(1..=32).contains(&limit) {
        return Err(ServerError::InvalidRequest(
            "hot memory limit must be 1 to 32".into(),
        ));
    }
    if headers.contains_key(header::IF_NONE_MATCH) {
        let revision = state.store.memory_revision(&id).await?;
        let etag = hot_etag(&state, &id, limit, revision);
        if if_none_match(&headers, &etag) {
            return Ok(hot_response(etag, StatusCode::NOT_MODIFIED));
        }
    }
    // Read the revision and items together; a concurrent write after a cache
    // miss must never label the fresh body with the earlier validator.
    let page = state
        .hot_memory
        .load(state.store.as_ref(), &id, limit)
        .await?;
    Ok(hot_response(
        hot_etag(&state, &id, limit, page.revision),
        Json(&*page),
    ))
}

#[cfg(test)]
mod tests;
