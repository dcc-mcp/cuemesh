//! Publication is a receipt for an existing raster, not an upload or a file resolver.
//! Only a trusted in-process adapter chooses the use. Provider text, metadata,
//! tool names and input delivery never constitute evidence of inspection.

use super::Content;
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
fn receipt_digest(usage: Use, content_digest: &str, id: &str, selected: &[&str]) -> String {
    let legacy = digest(
        match usage {
            Use::Output => "output",
            Use::Viewed => "viewed",
        },
        content_digest,
    );
    if selected.len() == 1 {
        return legacy;
    }
    // Two uploads can have identical bytes. Bind a multi-image receipt to
    // its exact upload and ordered selection, including a one-image reply.
    digest(&format!("batch:{id}:{}", selected.join(",")), &legacy)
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
    references: Vec<BoundImage>,
    accepted: AtomicBool,
}

struct BoundImage {
    id: String,
    digest: String,
    output: AtomicBool,
    viewed: AtomicBool,
}

impl Turn {
    // Called only after the session-scoped upload has been resolved for this
    // exact prompt. Never grant publication to automatically inherited images.
    pub(super) fn bind(&mut self, id: &str, image: &Value) {
        if image["id"] != id || self.references.len() >= super::DCC_MAX_REFERENCE_IMAGES {
            return;
        }
        if let Ok(content) =
            Content::check(image["mime_type"].as_str(), image["data"].as_str(), true)
        {
            self.references.push(BoundImage {
                id: id.to_owned(),
                digest: digest(content.mime_type, content.data),
                output: AtomicBool::new(false),
                viewed: AtomicBool::new(false),
            });
        }
    }

    /// A view requires independent positive evidence from an authorized
    /// inspection adapter. No existing path-based tool supplies that receipt.
    pub(crate) fn confirm(&self, usage: Use, mime: &str, data: &str) {
        self.accepted.store(false, Ordering::Relaxed);
        if self.references.is_empty()
            || data.len() > super::DCC_MAX_REFERENCE_IMAGE_BYTES.div_ceil(3) * 4
            || !matches!(mime, "image/png" | "image/jpeg" | "image/webp")
        {
            return;
        }
        let observed = digest(mime, data);
        // One returned raster cannot stand for several identical uploads.
        let Some(reference) = self.references.iter().find(|r| r.digest == observed) else {
            return;
        };
        match usage {
            Use::Output => &reference.output,
            Use::Viewed => &reference.viewed,
        }
        .store(true, Ordering::Relaxed);
    }

    fn clear_outputs(&self) {
        for reference in &self.references {
            reference.output.store(false, Ordering::Relaxed);
        }
    }

    pub(crate) fn discard(&self) {
        self.clear_outputs();
        for reference in &self.references {
            reference.viewed.store(false, Ordering::Relaxed);
        }
        self.accepted.store(false, Ordering::Relaxed);
    }

    pub(crate) fn claude(&self, response: &Value) {
        if response["type"] != "assistant" || !response["parent_tool_use_id"].is_null() {
            return;
        }
        // Top-level assistant frames supersede the provisional subturn, even
        // when a malformed/error frame has no new content.
        self.accepted.store(false, Ordering::Relaxed);
        self.clear_outputs();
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
            Some("agent_message") => self.clear_outputs(),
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
        self.accepted.load(Ordering::Relaxed)
            && self
                .references
                .iter()
                .any(|r| r.output.load(Ordering::Relaxed))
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
        let Some(selected) = task
            .context
            .as_ref()
            .and_then(|ctx| super::reference_ids(ctx).ok())
        else {
            return;
        };
        let receipts: Vec<_> = self
            .references
            .iter()
            .filter_map(|reference| {
                if !selected.contains(&reference.id.as_str()) {
                    return None;
                }
                let usage = if reference.output.load(Ordering::Relaxed) {
                    Use::Output
                } else if reference.viewed.load(Ordering::Relaxed) {
                    Use::Viewed
                } else {
                    return None;
                };
                Some(Receipt {
                    image_id: reference.id.clone(),
                    digest: receipt_digest(usage, &reference.digest, &reference.id, &selected),
                    attempt: task.attempts,
                    generation: task.lease_generation,
                    usage,
                })
            })
            .collect();
        let receipt = match receipts.as_slice() {
            [] => return,
            [single] => json!(single),
            _ => json!({"receipts": receipts}),
        };
        // A presentation failure must not cause the provider to run again.
        let _ = state.store.merge_settings(&key(row), 0, receipt).await;
    }
}

fn fields(item: &Value, permitted: &[&str]) -> bool {
    item.as_object()
        .is_some_and(|o| o.keys().all(|key| permitted.contains(&key.as_str())))
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum StoredReceipts {
    Single(Receipt),
    Batch { receipts: Vec<Receipt> },
}

async fn resolve(state: &AppState, row: &MessageRecord, value: Value) -> Option<Vec<(Use, Value)>> {
    let receipts = match serde_json::from_value(value).ok()? {
        StoredReceipts::Single(receipt) => vec![receipt],
        StoredReceipts::Batch { receipts }
            if (2..=super::DCC_MAX_REFERENCE_IMAGES).contains(&receipts.len()) =>
        {
            receipts
        }
        _ => return None,
    };
    let run = row.id.strip_prefix("msg_")?.strip_suffix("_assistant")?;
    let task = state.store.get_task(run).await.ok()??;
    let context = task.context.as_ref()?;
    let selected = super::reference_ids(context).ok()?;
    if let Some(restored) = row.context.as_ref() {
        if super::reference_ids(restored).ok()? != selected {
            return None;
        }
    }
    if task.status != "completed"
        || task.kind != "prompt"
        || task.session_id.as_deref() != Some(row.session_id.as_str())
        || conversations::assistant_id(&task) != row.id
        || !super::same_source(context, row.context.as_ref().unwrap_or(&Value::Null))
    {
        return None;
    }
    // Receipts must be a duplicate-free, ordered subset of the original
    // explicit selection. A restored message never confers new authority.
    let mut remaining = selected.iter().copied();
    for receipt in &receipts {
        if task.attempts != receipt.attempt
            || task.lease_generation != receipt.generation
            || !remaining.any(|id| id == receipt.image_id)
        {
            return None;
        }
    }
    let ids: Vec<_> = receipts.iter().map(|r| r.image_id.as_str()).collect();
    let images = super::load_many(state, &row.session_id, &ids).await.ok()?;
    receipts
        .into_iter()
        .zip(images)
        .map(|(receipt, mut image)| {
            let content =
                Content::check(image["mime_type"].as_str(), image["data"].as_str(), true).ok()?;
            if receipt_digest(
                receipt.usage,
                &digest(content.mime_type, content.data),
                &receipt.image_id,
                &selected,
            ) != receipt.digest
            {
                return None;
            }
            let ext = match content.mime_type {
                "image/png" => "png",
                "image/jpeg" => "jpg",
                "image/webp" => "webp",
                _ => return None,
            };
            let mut raster = json!({"name":format!("image.{ext}"), "mimeType":content.mime_type});
            raster["data"] = image["data"].take();
            Some((receipt.usage, raster))
        })
        .collect()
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
    let mut remaining = super::DCC_MAX_REFERENCE_IMAGES;
    for ((index, row), receipt) in candidates
        .into_iter()
        .zip(receipts)
        .filter(|(_, receipt)| {
            receipt.get("image_id").is_some() || receipt.get("receipts").is_some()
        })
        .take(super::DCC_MAX_REFERENCE_IMAGES)
    {
        let count = receipt["receipts"].as_array().map_or(1, Vec::len);
        if count > remaining {
            continue;
        }
        remaining -= count;
        if let Some(rasters) = resolve(state, row, receipt).await {
            for (usage, image) in rasters {
                add_media(&mut result[index], usage, image, &mut room);
            }
        }
    }
    result
}

fn add_media(row: &mut Value, usage: Use, image: Value, room: &mut usize) {
    let path = match usage {
        Use::Output => "/images",
        Use::Viewed => "/blocks/0/images",
    };
    if let Some(items) = row.pointer_mut(path).and_then(Value::as_array_mut) {
        if let Ok(encoded) = serde_json::to_vec(&image) {
            if let Some(left) = room.checked_sub(encoded.len() + 1) {
                items.push(image);
                *room = left;
            }
        }
        return;
    }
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
