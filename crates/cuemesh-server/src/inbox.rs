use super::*;
use cuemesh_persist::{InboxEdit, InboxFilter};

#[derive(Deserialize)]
pub(super) struct ListQuery {
    view: Option<String>,
    kind: Option<String>,
    agent_id: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
}

pub(super) async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Value>, ServerError> {
    let limit = query.limit.unwrap_or(40);
    if !(1..=100).contains(&limit)
        || query
            .view
            .as_deref()
            .is_some_and(|value| !matches!(value, "all" | "unread" | "archived"))
        || query.kind.as_deref().is_some_and(|value| {
            !matches!(
                value,
                "conversation" | "approval" | "run_outcome" | "delivery_issue"
            )
        })
    {
        return Err(ServerError::InvalidRequest("invalid inbox filter".into()));
    }
    let before = query
        .cursor
        .map(|cursor| {
            cursor
                .split_once('.')
                .and_then(|(pinned, revision)| {
                    let pinned = match pinned {
                        "0" => false,
                        "1" => true,
                        _ => return None,
                    };
                    let revision = revision.parse::<i64>().ok().filter(|value| *value > 0)?;
                    Some((pinned, revision))
                })
                .ok_or_else(|| ServerError::InvalidRequest("invalid inbox cursor".into()))
        })
        .transpose()?;
    Ok(Json(
        state
            .store
            .inbox_page(InboxFilter {
                view: query.view,
                kind: query.kind,
                agent_id: query.agent_id,
                limit,
                before,
            })
            .await?,
    ))
}

pub(super) fn revision_header(headers: &HeaderMap) -> Result<i64, ServerError> {
    let value = headers
        .get(header::IF_MATCH)
        .ok_or(ServerError::PreconditionRequired)?;
    value
        .to_str()
        .ok()
        .and_then(|value| {
            value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
        })
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value >= 0)
        .ok_or_else(|| ServerError::InvalidRequest("invalid revision ETag".into()))
}

pub(super) fn revision_response(revision: i64, value: impl Serialize) -> Response {
    ([(header::ETAG, format!("\"{revision}\""))], Json(value)).into_response()
}

fn item_response(item: Value) -> Response {
    revision_response(item["revision"].as_i64().unwrap_or_default(), item)
}

pub(super) async fn detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    Ok(item_response(state.store.inbox_item(&id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadInput {
    through: i64,
}

pub(super) async fn mark_read(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<ReadInput>,
) -> Result<Response, ServerError> {
    Ok(item_response(
        state
            .store
            .edit_inbox(&id, InboxEdit::Read(input.through))
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Preferences {
    pinned: Option<bool>,
    archived: Option<bool>,
}

pub(super) async fn preferences(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<Preferences>,
) -> Result<Response, ServerError> {
    let revision = revision_header(&headers)?;
    Ok(item_response(
        state
            .store
            .edit_inbox(
                &id,
                InboxEdit::Preferences {
                    revision,
                    pinned: input.pinned,
                    archived: input.archived,
                },
            )
            .await?,
    ))
}

pub(super) async fn events(
    State(state): State<AppState>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let mut after = cursor(query, &headers)?;
    let (send, receive) = mpsc::channel(32);
    tokio::spawn(async move {
        loop {
            match state.store.inbox_changes(after).await {
                Ok(batch) if batch.is_empty() => tokio::select! {
                    _ = send.closed() => return,
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                },
                Ok(batch) => {
                    for (seq, payload) in batch {
                        after = seq;
                        let event = Event::default()
                            .event("inbox.changed")
                            .id(seq.to_string())
                            .data(payload);
                        if send.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(_) => return,
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(receive))
            .keep_alive(KeepAlive::default()),
    )
}
