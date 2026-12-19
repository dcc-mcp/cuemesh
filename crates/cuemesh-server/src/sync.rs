//! Hybrid node/hub synchronization (ADR 0005).
//!
//! A node always commits to its own database first; a background loop later
//! exchanges self-contained records with the hub's CueMesh API using a node
//! credential that grants nothing but the three hub routes. Storage owns the
//! record formats and apply rules; this module owns roles, transport and HTTP.
use super::*;
use axum::extract::DefaultBodyLimit;
use cuemesh_persist::{ConflictResolution, SyncConflict, SyncStatus};

mod config;
mod hub;
mod node;
#[cfg(test)]
mod tests;

pub(crate) use config::SyncRuntime;
pub(crate) use hub::reject_node_credentials;

/// Bearer prefix reserved for node credentials. Never valid as an owner token.
pub(crate) const NODE_PREFIX: &str = "cm_node_";
const HUB_BACKFILL_STEP: usize = 500;

/// Node credential routes. Mounted outside every owner/relay authentication
/// layer; their guard admits exactly one bound `cm_node_` bearer.
pub(crate) fn hub_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        .route("/api/v1/sync/hub/hello", get(hub::hello))
        .route("/api/v1/sync/hub/push", post(hub::push))
        .route("/api/v1/sync/hub/changes", get(hub::changes))
        .route_layer(middleware::from_fn_with_state(state.clone(), hub::guard))
        .layer(DefaultBodyLimit::max(hub::MAX_PUSH_BODY))
}

/// Instance-owner routes; mounted behind `collaboration::require_instance_owner`.
pub(crate) fn owner_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/sync/status", get(status))
        .route("/api/v1/sync/conflicts", get(conflicts))
        .route("/api/v1/sync/conflicts/{id}", post(resolve))
        .layer(DefaultBodyLimit::max(4 * 1024))
        .layer(middleware::map_response(no_store))
}

pub(super) async fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    response
}

/// Persist the configured role before the service advertises readiness.
pub(crate) async fn configure(state: &AppState) -> Result<(), PersistError> {
    let (role, origin) = state.sync.store_role();
    state.store.set_sync_role(role, origin).await?;
    Ok(())
}

pub(crate) fn spawn(state: &AppState) -> Option<tokio::task::JoinHandle<()>> {
    match &state.sync.role {
        config::Role::Node { hub, token } => {
            Some(node::spawn(state.clone(), hub.clone(), token.clone()))
        }
        config::Role::Hub { .. } => Some(spawn_hub_backfill(state.clone())),
        config::Role::Off => None,
    }
}

#[cfg(test)]
async fn start(state: &AppState) -> Result<Option<tokio::task::JoinHandle<()>>, PersistError> {
    configure(state).await?;
    Ok(spawn(state))
}

/// Pre-existing hub feed, memories and subscriptions enter the change feed.
fn spawn_hub_backfill(state: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match state.store.backfill_step(HUB_BACKFILL_STEP).await {
                Ok(true) => return,
                Ok(false) => tokio::task::yield_now().await,
                Err(_) => tokio::time::sleep(Duration::from_secs(5)).await,
            }
        }
    })
}

/// Wake the node loop after a successful local mutation (cheap; a no-op
/// unless this instance is a node). Scheduler writes are covered by polling.
pub(crate) async fn wake_on_write(
    State(state): State<AppState>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let is_read_only_post = *request.method() == http::Method::POST && path.ends_with("/admit");
    let mutating = !is_read_only_post
        && !matches!(
            *request.method(),
            http::Method::GET | http::Method::HEAD | http::Method::OPTIONS
        );
    let response = next.run(request).await;
    if mutating && response.status().is_success() {
        state.sync.wake();
    }
    response
}

/// A hub archives node sessions but never runs or extends them: a task runs
/// where it was created (ADR 0005, task ownership).
pub(crate) async fn ensure_session_home(
    state: &AppState,
    session_id: &str,
) -> Result<(), ServerError> {
    if state.sync.is_hub() && state.store.session_home(session_id).await?.is_some() {
        return Err(ServerError::Persist(PersistError::Conflict(
            "session_homed_elsewhere",
        )));
    }
    Ok(())
}

async fn status(State(state): State<AppState>) -> Result<Json<SyncStatus>, ServerError> {
    Ok(Json(state.store.sync_status().await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictQuery {
    open: Option<bool>,
}

async fn conflicts(
    State(state): State<AppState>,
    Query(query): Query<ConflictQuery>,
) -> Result<Json<Vec<SyncConflict>>, ServerError> {
    Ok(Json(
        state
            .store
            .list_conflicts(query.open.unwrap_or(true))
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Resolve {
    resolution: ConflictResolution,
}

async fn resolve(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Result<Json<Resolve>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<SyncConflict>, ServerError> {
    // A documented contract: any invalid resolution document is a 400.
    let Json(Resolve { resolution }) = body.map_err(|_| {
        ServerError::InvalidRequest(
            "resolution must be keep_server, keep_local or acknowledge".into(),
        )
    })?;
    if id <= 0 {
        return Err(ServerError::InvalidRequest(
            "conflict ID must be positive".into(),
        ));
    }
    let conflict = state.store.resolve_conflict(id, resolution).await?;
    // keep_local re-enqueues a record; push it promptly.
    state.sync.wake();
    Ok(Json(conflict))
}
