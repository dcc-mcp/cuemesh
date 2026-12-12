//! Publication is a receipt for an existing raster, not an upload or a file resolver.
//! Only a trusted in-process adapter chooses the use. Provider text, metadata,
//! tool names and input delivery never constitute evidence of inspection.

use super::{load, Content};
use crate::{conversations, AppState, MessageRecord, TaskRecord};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
mod tests;

const HISTORY_WINDOW: usize = 64;
const MAX_ADDED_BYTES: usize = 3 * 1024 * 1024;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Use {
    Output,
    Viewed,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    image_id: String,
    digest: String,
    attempt: i64,
    generation: i64,
    usage: Use,
}

// Bind the intended use to the receipt. Reclassifying a returned image
// as an inspection (or the reverse) invalidates the stored digest.
fn receipt_digest(usage: Use, content_digest: &str) -> String {
    digest(
        match usage {
            Use::Output => "output",
            Use::Viewed => "viewed",
        },
        content_digest,
    )
}

fn digest(mime: &str, data: &str) -> String {
    hex::encode(
        Sha256::new()
            .chain_update(mime)
            .chain_update([0])
            .chain_update(data)
            .finalize(),
    )
}

// Keep bytes and receipt metadata out of messages, events, and context recall.
// A retry cannot project another attempt's receipt onto its own answer.
fn key(row: &MessageRecord) -> String {
    let mut hash = Sha256::new();
    for field in [&row.session_id, &row.id, &row.created_at, &row.content] {
        hash.update(field.as_bytes());
        hash.update([0]);
    }
    format!("assistant-media:v2:{}", hex::encode(hash.finalize()))
}

/// Created for one prompt attempt, never shared across warm sessions.
#[derive(Default)]
pub(crate) struct Turn {
    reference: Option<(String, String)>,
    output: AtomicBool,
    viewed: AtomicBool,
    accepted: AtomicBool,
}

impl Turn {
    // Called only after the session-scoped upload has been resolved for this
    // exact prompt. Never grant publication to automatically inherited images.
    pub(super) fn bind(&mut self, id: &str, image: &Value) {
        *self = Self::default();
        if image["id"] != id {
            return;
        }
        if let Ok(content) =
            Content::check(image["mime_type"].as_str(), image["data"].as_str(), true)
        {
            self.reference = Some((id.to_owned(), digest(content.mime_type, content.data)));
        }
    }

    /// A view requires independent positive evidence from an authorized
    /// inspection adapter. No existing path-based tool supplies that receipt.
    pub(crate) fn confirm(&self, usage: Use, mime: &str, data: &str) {
        self.accepted.store(false, Ordering::Relaxed);
        let Some((_, expected)) = &self.reference else {
            return;
        };
        if data.len() > super::MAX_IMAGE_BYTES.div_ceil(3) * 4
            || !matches!(mime, "image/png" | "image/jpeg" | "image/webp")
            || digest(mime, data) != *expected
        {
            return;
        }
        match usage {
            Use::Output => &self.output,
            Use::Viewed => &self.viewed,
        }
        .store(true, Ordering::Relaxed);
    }

    pub(crate) fn discard(&self) {
        self.output.store(false, Ordering::Relaxed);
        self.viewed.store(false, Ordering::Relaxed);
        self.accepted.store(false, Ordering::Relaxed);
    }

    pub(crate) fn claude(&self, response: &Value) {
        if response["type"] != "assistant" || !response["parent_tool_use_id"].is_null() {
            return;
        }
        // Top-level assistant frames supersede the provisional subturn, even
        // when a malformed/error frame has no new content.
        self.accepted.store(false, Ordering::Relaxed);
        self.output.store(false, Ordering::Relaxed);
        let message = &response["message"];
        if message["role"] != "assistant"
            || !response["error"].is_null()
            || !message["error"].is_null()
            || response["is_error"] == true
            || (!message["stop_reason"].is_null() && message["stop_reason"] != "end_turn")
        {
            return;
        }
        let Some(items) = message["content"].as_array() else {
            return;
        };
        if items.len() > 32 || items.iter().any(|item| item["type"] == "tool_use") {
            return;
        }
        for item in items {
            let source = &item["source"];
            if item["type"] == "image"
                && fields(item, &["type", "source"])
                && source["type"] == "base64"
                && fields(source, &["type", "media_type", "data"])
            {
                if let (Some(mime), Some(data)) =
                    (source["media_type"].as_str(), source["data"].as_str())
                {
                    self.confirm(Use::Output, mime, data);
                }
            }
        }
    }

    pub(crate) fn acp(&self, update: &Value) {
        match update["sessionUpdate"].as_str() {
            Some("agent_message") => self.output.store(false, Ordering::Relaxed),
            Some("agent_message_chunk") => (),
            _ => return,
        }
        self.accepted.store(false, Ordering::Relaxed);
        let content = &update["content"];
        if !update["error"].is_null() || !content["error"].is_null() {
            self.discard();
            return;
        }
        if content["type"] == "image" && fields(content, &["type", "mimeType", "data"]) {
            if let (Some(mime), Some(data)) =
                (content["mimeType"].as_str(), content["data"].as_str())
            {
                self.confirm(Use::Output, mime, data);
            }
        }
    }

    pub(crate) fn finish_acp(&self, response: &Value) {
        let result = &response["result"];
        self.finish(
            response.get("error").is_none()
                && result["stopReason"] == "end_turn"
                && result["error"].is_null()
                && result.get("isError").is_none_or(|value| value == false),
        );
    }

    pub(crate) fn finish_claude(&self, response: &Value) {
        self.finish(
            response["type"] == "result"
                && response["is_error"] == false
                && response["error"].is_null()
                && response["parent_tool_use_id"].is_null()
                && response
                    .get("subtype")
                    .is_none_or(|value| value == "success")
                && response
                    .get("stop_reason")
                    .is_none_or(|value| value == "end_turn")
                && response
                    .get("errors")
                    .is_none_or(|errors| errors.as_array().is_some_and(Vec::is_empty)),
        );
    }

    fn finish(&self, success: bool) {
        if success {
            self.accepted.store(true, Ordering::Relaxed)
        } else {
            self.discard()
        }
    }

    pub(crate) fn has_output(&self) -> bool {
        self.accepted.load(Ordering::Relaxed) && self.output.load(Ordering::Relaxed)
    }

    // Stage a small, immutable receipt before completion. It remains invisible
    // unless finish_claimed_task commits the matching assistant message and lease.
    pub(crate) async fn stage(&self, state: &AppState, task: &TaskRecord, row: &MessageRecord) {
        if !self.accepted.load(Ordering::Relaxed)
            || row.role != "assistant"
            || row.id != conversations::assistant_id(task)
            || task.session_id.as_deref() != Some(&row.session_id)
        {
            return;
        }
        let Some((image_id, digest)) = &self.reference else {
            return;
        };
        let usage = if self.has_output() {
            Use::Output
        } else if self.viewed.load(Ordering::Relaxed) {
            Use::Viewed
        } else {
            return;
        };
        let receipt = Receipt {
            image_id: image_id.clone(),
            digest: receipt_digest(usage, digest),
            attempt: task.attempts,
            generation: task.lease_generation,
            usage,
        };
        // A presentation failure must not cause the provider to run again.
        let _ = state
            .store
            .merge_settings(&key(row), 0, json!(receipt))
            .await;
    }
}

fn fields(item: &Value, permitted: &[&str]) -> bool {
    item.as_object()
        .is_some_and(|o| o.keys().all(|key| permitted.contains(&key.as_str())))
}

async fn resolve(state: &AppState, row: &MessageRecord, value: Value) -> Option<(Use, Value)> {
    let receipt: Receipt = serde_json::from_value(value).ok()?;
    let run = row.id.strip_prefix("msg_")?.strip_suffix("_assistant")?;
    let task = state.store.get_task(run).await.ok()??;
    if task.status != "completed"
        || task.kind != "prompt"
        || task.context.as_ref().and_then(super::reference) != Some(receipt.image_id.as_str())
        || task.session_id.as_deref() != Some(row.session_id.as_str())
        || task.attempts != receipt.attempt
        || task.lease_generation != receipt.generation
        || conversations::assistant_id(&task) != row.id
    {
        return None;
    }
    let image = load(state, &row.session_id, &receipt.image_id).await.ok()?;
    if image["id"] != receipt.image_id {
        return None;
    }
    let content = Content::check(image["mime_type"].as_str(), image["data"].as_str(), true).ok()?;
    if receipt_digest(receipt.usage, &digest(content.mime_type, content.data)) != receipt.digest {
        return None;
    }
    let ext = match content.mime_type {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/webp" => "webp",
        _ => return None,
    };
    let raster =
        json!({"name":format!("image.{ext}"), "mimeType":content.mime_type, "data":content.data});
    Some((receipt.usage, raster))
}

/// A single bounded lookup for receipt metadata. MessageRecord, the outbox,
/// searchable context and provider input do not contain the added media.
pub(crate) async fn history(state: &AppState, session: &str, messages: &[MessageRecord]) -> Value {
    let scoped: Vec<_> = messages
        .iter()
        .filter(|row| row.session_id == session)
        .collect();
    let mut result = json!(scoped);
    // Older rows may predate producer-side filtering. Do not alter stored
    // history or use projected fields for receipt lookup.
    let privacy = crate::stream_privacy::Stream::new(state);
    if let Some(rows) = result.as_array_mut() {
        for row in rows {
            for pointer in ["/content", "/context/attrs/composer_text"] {
                if let Some(Value::String(text)) = row.pointer_mut(pointer) {
                    *text = privacy.complete(text);
                }
            }
        }
    }
    let candidates: Vec<_> = scoped
        .into_iter()
        .enumerate()
        .rev()
        .filter(|(_, row)| row.role == "assistant" && row.id.ends_with("_assistant"))
        .take(HISTORY_WINDOW)
        .collect();
    if candidates.is_empty() {
        return result;
    }
    let keys: Vec<_> = candidates.iter().map(|(_, row)| key(row)).collect();
    let Ok(receipts) = state.store.settings_many(&keys).await else {
        return result;
    };
    let mut room = MAX_ADDED_BYTES;
    for ((index, row), receipt) in candidates
        .into_iter()
        .zip(receipts)
        .filter(|(_, receipt)| receipt.get("image_id").is_some())
        .take(12)
    {
        let Some((usage, image)) = resolve(state, row, receipt).await else {
            continue;
        };
        add_media(&mut result[index], usage, image, &mut room);
    }
    result
}

fn add_media(row: &mut Value, usage: Use, image: Value, room: &mut usize) {
    let (field, payload) = match usage {
        Use::Output => ("images", json!([image])),
        Use::Viewed => (
            "blocks",
            json!([{"kind":"viewed","images":[image]},{"kind":"text","text":row["content"]}]),
        ),
    };
    let Ok(encoded) = serde_json::to_vec(&payload) else {
        return;
    };
    if let Some(left) = room.checked_sub(encoded.len() + field.len() + 4) {
        row[field] = payload;
        *room = left;
    }
}
