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
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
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
    let mut page = state
        .store
        .inbox_page(InboxFilter {
            view: query.view,
            kind: query.kind,
            agent_id: query.agent_id,
            limit,
            before,
        })
        .await?;
    sanitize_page(&state, &mut page);
    Ok(Json(page))
}

fn sanitize_item_with(item: &mut Value, redact: impl FnOnce(&str) -> String) {
    let is_failure_preview = matches!(
        (item["kind"].as_str(), item["title"].as_str()),
        (Some("delivery_issue"), _) | (Some("run_outcome"), Some("Run failed" | "Team run failed"))
    );
    if !is_failure_preview {
        return;
    }
    if let Some(preview) = item.get("preview").and_then(Value::as_str) {
        let clean = redact(preview);
        if clean != preview {
            item["preview"] = Value::String(clean);
        }
    }
}

fn sanitize_item(state: &AppState, item: &mut Value) {
    sanitize_item_with(item, |preview| {
        let masked = crate::stream_privacy::Stream::new(state).complete(preview);
        crate::stream_privacy::sanitize_error_diagnostic(&masked)
    });
}

fn sanitize_page(state: &AppState, page: &mut Value) {
    if let Some(items) = page.get_mut("items").and_then(Value::as_array_mut) {
        for item in items {
            sanitize_item(state, item);
        }
    }
}

fn sanitize_change_payload_with(payload: String, redact: impl FnOnce(&str) -> String) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(&payload) else {
        return payload;
    };
    let before = value["item"]["preview"].as_str().map(str::to_owned);
    if let Some(item) = value.get_mut("item") {
        sanitize_item_with(item, redact);
    }
    if value["item"]["preview"].as_str() != before.as_deref() {
        serde_json::to_string(&value).unwrap_or(payload)
    } else {
        payload
    }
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

fn item_response(state: &AppState, mut item: Value) -> Response {
    sanitize_item(state, &mut item);
    revision_response(item["revision"].as_i64().unwrap_or_default(), item)
}

pub(super) async fn detail(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    Ok(item_response(&state, state.store.inbox_item(&id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadInput {
    through: i64,
}

pub(super) async fn mark_read(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Json(input): Json<ReadInput>,
) -> Result<Response, ServerError> {
    Ok(item_response(
        &state,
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
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<Preferences>,
) -> Result<Response, ServerError> {
    let revision = revision_header(&headers)?;
    Ok(item_response(
        &state,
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
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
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
                        let payload = sanitize_change_payload_with(payload, |preview| {
                            let masked =
                                crate::stream_privacy::Stream::new(&state).complete(preview);
                            crate::stream_privacy::sanitize_error_diagnostic(&masked)
                        });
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_legacy_truncated_failure_across_inbox_projections() {
        let full_error = format!(
            "Codex turn/start failed: HTTP 400 invalid_request_error: {}",
            r#"cannot inspect C:\Users\synthetic-user\workspace\notes.txt via "C:\Program Files\PowerShell\7\pwsh.exe" -NoProfile -Command "Get-Content C:\Users\synthetic-user\workspace\secret-note.ps1 -SyntheticArgMarker=tail-marker-999""#
        );
        let preview_240: String = full_error.chars().take(240).collect();
        assert_eq!(preview_240.chars().count(), 240);

        let raw_item = json!({
            "id": "run_outcome:run_syn_1",
            "kind": "run_outcome",
            "title": "Run failed",
            "revision": 7,
            "preview": preview_240,
        });

        let mut detail_item = raw_item.clone();
        sanitize_item_with(
            &mut detail_item,
            crate::stream_privacy::sanitize_error_diagnostic,
        );

        let mut page = json!({ "items": [raw_item.clone()] });
        if let Some(items) = page.get_mut("items").and_then(Value::as_array_mut) {
            for item in items {
                sanitize_item_with(item, crate::stream_privacy::sanitize_error_diagnostic);
            }
        }

        let raw_change = json!({
            "item": raw_item,
            "counts": { "active_unread": 1, "pending_approvals": 0 }
        })
        .to_string();
        let clean_change: Value = serde_json::from_str(&sanitize_change_payload_with(
            raw_change,
            crate::stream_privacy::sanitize_error_diagnostic,
        ))
        .unwrap();

        let expected_preview = detail_item["preview"].as_str().unwrap();
        assert_eq!(
            page["items"][0]["preview"].as_str().unwrap(),
            expected_preview
        );
        assert_eq!(
            clean_change["item"]["preview"].as_str().unwrap(),
            expected_preview
        );
        assert_eq!(detail_item["id"], "run_outcome:run_syn_1");
        assert_eq!(detail_item["revision"], 7);
        assert_eq!(clean_change["item"]["id"], "run_outcome:run_syn_1");
        assert_eq!(clean_change["item"]["revision"], 7);

        for forbidden in [
            r"C:\Users\synthetic-user",
            "synthetic-user",
            "workspace",
            "notes.txt",
            "secret-note.ps1",
            "pwsh.exe",
            "PowerShell",
            "Get-Content",
            "-NoProfile",
            "-Command",
        ] {
            assert!(
                !expected_preview.contains(forbidden),
                "expected {forbidden:?} to be redacted in: {expected_preview}"
            );
        }
        assert_eq!(expected_preview, "invalid_request_error");
    }

    #[test]
    fn sanitize_item_preserves_non_failure_previews() {
        let mut completed = json!({
            "id": "run_outcome:run_ok_1",
            "kind": "run_outcome",
            "title": "Run completed",
            "revision": 2,
            "preview": r"Checked C:\Users\demo\project\README.md",
        });
        let original = completed["preview"].clone();
        sanitize_item_with(
            &mut completed,
            crate::stream_privacy::sanitize_error_diagnostic,
        );
        assert_eq!(completed["preview"], original);

        let mut conversation = json!({
            "id": "conversation:ses_1",
            "kind": "conversation",
            "title": "Hello",
            "revision": 3,
            "preview": r"Please read C:\Users\demo\notes.txt",
        });
        let original_conv = conversation["preview"].clone();
        sanitize_item_with(
            &mut conversation,
            crate::stream_privacy::sanitize_error_diagnostic,
        );
        assert_eq!(conversation["preview"], original_conv);
    }

    #[test]
    fn sanitize_item_redacts_delivery_issue_previews() {
        let mut delivery = json!({
            "id": "delivery_issue:evt_1",
            "kind": "delivery_issue",
            "title": "Channel reply failed",
            "revision": 4,
            "preview": r"HTTP 502 error invoking pwsh.exe on C:\Users\demo\send.ps1",
        });
        sanitize_item_with(
            &mut delivery,
            crate::stream_privacy::sanitize_error_diagnostic,
        );
        let preview = delivery["preview"].as_str().unwrap();
        assert_eq!(preview, "HTTP 502");
        assert!(!preview.contains("pwsh.exe"));
        assert!(!preview.contains("send.ps1"));
    }
}
