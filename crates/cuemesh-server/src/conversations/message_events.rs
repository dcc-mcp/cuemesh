//! Keep the ledger metadata-only. Expand a message only for a session viewer
//! that requested deltas, using the same public projection as GET /messages.
use crate::{images, stream_privacy, AppState, EventRecord};
use serde_json::Value;

pub(super) fn filter_metadata(state: &AppState, event: &mut EventRecord) {
    if event.event_type == "message.created" {
        // Older producers may have embedded unfiltered message records.
        if let Some(data) = event.data.as_object_mut() {
            data.remove("message");
        }
    }
    if let Some(Value::String(text)) = event.data.pointer_mut("/context/attrs/composer_text") {
        *text = stream_privacy::Stream::new(state).complete(text);
    }
    if event.event_type == "prompt.provider_failed" {
        if let Some(Value::String(text)) = event.data.get_mut("error") {
            *text = stream_privacy::Stream::new(state).complete_error(text);
        }
        if let Some(info) = event.data.get_mut("codex_error_info") {
            *info = stream_privacy::failure::codex_info(info)
                .map_or(Value::Null, |tag| Value::String(tag.to_owned()));
        }
    } else if event.event_type == "prompt.failed" {
        if let Some(Value::String(text)) = event.data.get_mut("error") {
            let masked = stream_privacy::Stream::new(state).complete(text);
            *text = stream_privacy::sanitize_error_diagnostic(&masked);
        }
    }
}

pub(super) async fn add_delta(state: &AppState, event: &mut EventRecord) {
    let Some(id) = event.data.get("message_id").and_then(Value::as_str) else {
        return;
    };
    let Ok(Some(row)) = state.store.get_message(&event.session_id, id).await else {
        return;
    };
    // Very large records and published media need the bounded history response.
    // A metadata-only event asks the client to coalesce a snapshot instead.
    if row.id != id || row.session_id != event.session_id || row.content.len() > 64 * 1024 {
        return;
    }
    let mut history = images::publication::history(state, &event.session_id, &[row]).await;
    let Some(message) = history.get_mut(0) else {
        return;
    };
    if message.get("images").is_none() && message.get("blocks").is_none() {
        event.data["message"] = message.take();
    }
}
