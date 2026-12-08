//! Saved instance-owner feeds. Historical browsing, offering ordered events,
//! and acknowledging their delivery are three independent operations. The
//! consumer surface cannot choose a filter, broaden its grant, or send a URL.
use super::*;
use axum::{extract::DefaultBodyLimit, Extension};
use cuemesh_persist::{SubscriptionConfig, SubscriptionFilter, SubscriptionPage, SubscriptionView};

mod auth;
#[cfg(test)]
mod tests;

use auth::ConsumerAccess;
pub(super) use auth::{reject_relay_credentials, RELAY_PREFIX};

pub(super) fn routes(state: &AppState) -> Router<AppState> {
    let owner = Router::new()
        .route("/api/v1/subscriptions", get(list))
        .route(
            "/api/v1/subscriptions/{id}",
            get(detail).put(save).delete(remove),
        )
        .route("/api/v1/subscriptions/{id}/history", get(history))
        .route(
            "/api/v1/subscriptions/{id}/consumers/{consumer}/bootstrap",
            post(bootstrap),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::owner_guard,
        ));
    let consumer = Router::new()
        .route(
            "/api/v1/subscriptions/{id}/consumers/{consumer}/events",
            get(events),
        )
        .route(
            "/api/v1/subscriptions/{id}/consumers/{consumer}/checkpoint",
            get(checkpoint).put(ack),
        )
        .route(
            "/api/v1/subscriptions/{id}/consumers/{consumer}/stream",
            get(stream),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::consumer_guard,
        ));
    owner
        .merge(consumer)
        .layer(DefaultBodyLimit::max(16 * 1024))
        .layer(middleware::map_response(default_no_store))
}

async fn default_no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .entry(header::CACHE_CONTROL)
        .or_insert(http::HeaderValue::from_static("no-store"));
    response
}

// Offline terminal copies must be private to the authenticated owner. HTTP
// intermediaries cannot share them; online reuse requires fresh validation.
fn private_read(body: impl Serialize) -> Response {
    (
        [
            (header::CACHE_CONTROL, "private, no-cache"),
            (header::VARY, "Authorization, Cookie, x-cuemesh-token"),
        ],
        Json(body),
    )
        .into_response()
}
fn private(body: impl Serialize) -> Response {
    Json(body).into_response()
}

// Stale revision is 412 for existing If-Match endpoints; these endpoints use
// JSON or wire cursors for their version, so report a version conflict (409).
fn store_error(e: PersistError) -> ServerError {
    match e {
        PersistError::StaleRevision => stale(),
        other => other.into(),
    }
}
fn stale() -> ServerError {
    PersistError::Conflict("subscription revision changed").into()
}

async fn list(State(state): State<AppState>) -> Result<Response, ServerError> {
    Ok(private_read(
        json!({"items":state.store.subscriptions().await?}),
    ))
}
async fn detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    Ok(private_read(state.store.subscription(&id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Put {
    expected_revision: Option<i64>,
    #[serde(default)]
    filter: SubscriptionFilter,
    #[serde(default)]
    view: SubscriptionView,
    label: Option<String>,
    #[serde(default = "active_default")]
    active: bool,
}
fn active_default() -> bool {
    true
}
async fn save(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(put): Json<Put>,
) -> Result<Response, ServerError> {
    let config = SubscriptionConfig {
        filter: put.filter,
        view: put.view,
        label: put.label,
        active: put.active,
    };
    Ok(private(
        state
            .store
            .put_subscription(&id, put.expected_revision, config)
            .await
            .map_err(store_error)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequiredRevision {
    revision: i64,
}
async fn remove(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<RequiredRevision>,
) -> Result<StatusCode, ServerError> {
    state
        .store
        .remove_subscription(&id, q.revision)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    revision: Option<i64>,
    before: Option<String>,
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventsQuery {
    revision: Option<i64>,
    after: Option<String>,
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamQuery {
    revision: Option<i64>,
    after: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckQuery {
    revision: Option<i64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    revision: i64,
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ack {
    revision: i64,
    seq: i64,
}

#[derive(Copy, Clone)]
struct Cursor {
    revision: i64,
    seq: i64,
}
fn invalid_cursor() -> ServerError {
    ServerError::InvalidRequest("cursor must be REV:SEQ".into())
}
impl Cursor {
    fn parse(raw: &str) -> Result<Self, ServerError> {
        let (r, s) = raw.split_once(':').ok_or_else(invalid_cursor)?;
        let numeric = |value: &str| {
            if value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
                || (value.len() > 1 && value.starts_with('0'))
            {
                return Err(invalid_cursor());
            }
            value.parse::<i64>().map_err(|_| invalid_cursor())
        };
        let revision = numeric(r)?;
        if revision == 0 {
            return Err(invalid_cursor());
        }
        Ok(Self {
            revision,
            seq: numeric(s)?,
        })
    }
}

fn same_revision(a: Option<i64>, b: Option<i64>) -> Result<Option<i64>, ServerError> {
    if a.into_iter().chain(b).any(|n| n < 1) {
        return Err(ServerError::InvalidRequest(
            "revision must be positive".into(),
        ));
    }
    if matches!((a,b),(Some(x),Some(y)) if x!=y) {
        return Err(stale());
    }
    Ok(a.or(b))
}
async fn revision(
    state: &AppState,
    id: &str,
    query: Option<i64>,
    cursor: Option<Cursor>,
    grant: Option<i64>,
) -> Result<i64, ServerError> {
    let requested = same_revision(query, cursor.map(|c| c.revision))?;
    // A relay cannot silently follow an edited/recreated subscription. The
    // store compares this version and the filter in the same transaction.
    match same_revision(requested, grant)? {
        Some(rev) => Ok(rev),
        None => Ok(state.store.subscription(id).await?.revision),
    }
}
fn page(p: SubscriptionPage) -> Value {
    json!({"revision":p.revision,"items":p.items,"cursor":p.cursor.map(|s|format!("{}:{s}",p.revision)),"has_more":p.has_more,"high_water":p.high_water})
}

async fn history(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<HistoryQuery>,
) -> Result<Response, ServerError> {
    let cursor = q.before.as_deref().map(Cursor::parse).transpose()?;
    let rev = revision(&state, &id, q.revision, cursor, None).await?;
    Ok(private_read(page(
        state
            .store
            .subscription_history(&id, rev, cursor.map(|c| c.seq), q.limit.unwrap_or(50))
            .await
            .map_err(store_error)?,
    )))
}
async fn bootstrap(
    State(state): State<AppState>,
    Path((id, consumer)): Path<(String, String)>,
    Json(b): Json<Bootstrap>,
) -> Result<Response, ServerError> {
    Ok(private(page(
        state
            .store
            .bootstrap_subscription(&id, b.revision, &consumer, b.limit.unwrap_or(50))
            .await
            .map_err(store_error)?,
    )))
}
async fn events(
    State(state): State<AppState>,
    Extension(access): Extension<ConsumerAccess>,
    Path((id, consumer)): Path<(String, String)>,
    Query(q): Query<EventsQuery>,
) -> Result<Response, ServerError> {
    let cursor = q.after.as_deref().map(Cursor::parse).transpose()?;
    let rev = revision(&state, &id, q.revision, cursor, access.grant_revision).await?;
    let p = state
        .store
        .subscription_events(
            &id,
            rev,
            &consumer,
            cursor.map(|c| c.seq),
            q.limit.unwrap_or(50),
        )
        .await
        .map_err(store_error)?;
    same_revision(
        Some(rev),
        access.identity.authorize(&state, &id, &consumer).await?,
    )?;
    Ok(private_read(page(p)))
}
async fn checkpoint(
    State(state): State<AppState>,
    Extension(access): Extension<ConsumerAccess>,
    Path((id, consumer)): Path<(String, String)>,
    Query(q): Query<CheckQuery>,
) -> Result<Response, ServerError> {
    let rev = revision(&state, &id, q.revision, None, access.grant_revision).await?;
    Ok(private(
        state
            .store
            .subscription_checkpoint(&id, rev, &consumer)
            .await
            .map_err(store_error)?,
    ))
}
async fn ack(
    State(state): State<AppState>,
    Extension(access): Extension<ConsumerAccess>,
    Path((id, consumer)): Path<(String, String)>,
    Json(b): Json<Ack>,
) -> Result<Response, ServerError> {
    let rev = revision(&state, &id, Some(b.revision), None, access.grant_revision).await?;
    // A client can keep a PUT body open; do not rely on the pre-body guard
    // after extracting JSON. Revalidate immediately before checkpoint mutation.
    same_revision(
        Some(rev),
        access.identity.authorize(&state, &id, &consumer).await?,
    )?;
    Ok(private(
        state
            .store
            .ack_subscription(&id, rev, &consumer, b.seq)
            .await
            .map_err(store_error)?,
    ))
}

const POLL_INTERVAL: Duration = Duration::from_millis(750);
pub(super) const MAX_STREAMS: usize = 64;

async fn stream(
    State(state): State<AppState>,
    Extension(access): Extension<ConsumerAccess>,
    Path((id, consumer)): Path<(String, String)>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let after = q.after.as_deref().map(Cursor::parse).transpose()?;
    let mut ids = headers.get_all("last-event-id").iter();
    let last = ids
        .next()
        .map(|h| Cursor::parse(h.to_str().map_err(|_| invalid_cursor())?))
        .transpose()?;
    if ids.next().is_some() {
        return Err(invalid_cursor());
    }
    // EventSource reuses its original URL on reconnect. Prefer the most recent
    // delivered event over that URL's original cursor, never across revisions.
    same_revision(after.map(|c| c.revision), last.map(|c| c.revision))?;
    let cursor = last.or(after);
    // Per-process hard cap; never queue a long-lived request behind an SSE peer.
    let Ok(slot) = state.subscription_stream_slots.clone().try_acquire_owned() else {
        return Ok((
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "1")],
            Json(json!({"error":"subscription stream capacity reached"})),
        )
            .into_response());
    };
    let rev = revision(&state, &id, q.revision, cursor, access.grant_revision).await?;
    // Validate inactive/stale/forged cursors BEFORE sending 200. Offer at most
    // one item and never ACK; disconnected or slow clients leave no worker or
    // buffering queue behind. Anchor an empty initial page to its observed ACK.
    let first = state
        .store
        .subscription_events(&id, rev, &consumer, cursor.map(|c| c.seq), 1)
        .await
        .map_err(store_error)?;
    same_revision(
        Some(rev),
        access.identity.authorize(&state, &id, &consumer).await?,
    )?;
    let after_seq = first.cursor.unwrap_or(0);
    let pending = first.items.into_iter().next();
    let output = futures_util::stream::unfold(
        (state, access, id, consumer, after_seq, pending, slot),
        move |(state, access, id, consumer, after_seq, mut pending, slot)| async move {
            loop {
                let bound = access
                    .identity
                    .authorize(&state, &id, &consumer)
                    .await
                    .ok()?;
                same_revision(Some(rev), bound).ok()?;
                let item = match pending.take() {
                    Some(item) => item,
                    None => {
                        let p = state
                            .store
                            .subscription_events(&id, rev, &consumer, Some(after_seq), 1)
                            .await
                            .ok()?;
                        let Some(item) = p.items.into_iter().next() else {
                            tokio::time::sleep(POLL_INTERVAL).await;
                            continue;
                        };
                        item
                    }
                };
                // Storage and transport can be polled at very different times.
                // Before every event (including the preflight item), recheck both
                // the immutable filter revision AND the possibly revoked grant.
                let current = state.store.subscription(&id).await.ok()?;
                if current.revision != rev || !current.config.active {
                    return None;
                }
                same_revision(
                    Some(rev),
                    access
                        .identity
                        .authorize(&state, &id, &consumer)
                        .await
                        .ok()?,
                )
                .ok()?;
                let seq = item.seq;
                let event = Event::default()
                    .event("feed")
                    .id(format!("{rev}:{seq}"))
                    .json_data(item)
                    .ok()?;
                return Some((
                    Ok::<_, Infallible>(event),
                    (state, access, id, consumer, seq, None, slot),
                ));
            }
        },
    );
    let mut response = Sse::new(output)
        .keep_alive(KeepAlive::default())
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}
