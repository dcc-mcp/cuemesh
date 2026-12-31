//! Notification routing belongs at the reply boundary, never on reads of run history.

use crate::{conversations, event, AppState, ServerError, TaskRecord};
use cuemesh_core::notification::{NotificationPolicy, MAX_CONDITIONS, MAX_RESULT_CHARS};
use cuemesh_manifest::Channel;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::future::Future;

#[cfg(test)]
mod tests;
pub(super) mod wecom;

pub(super) fn schema() -> Value {
    json!({
        "description": "Default always. Silent still reports failures. Input and approval requests always notify. Any listed condition can trigger a notification.",
        "oneOf": [
            {"type":"string","enum":["always","silent"]},
            {
                "type":"object", "required":["mode","conditions"], "additionalProperties":false,
                "properties":{
                    "mode":{"type":"string","enum":["on_condition"]},
                    "conditions":{
                        "type":"array","minItems":1,"maxItems":MAX_CONDITIONS,
                        "items":{"oneOf":[
                            {"type":"string","enum":["failed","cancelled","needs_input","needs_approval"]},
                            {
                                "type":"object","required":["result_contains"],"additionalProperties":false,
                                "properties":{"result_contains":{
                                    "type":"string","minLength":1,"maxLength":MAX_RESULT_CHARS,
                                    "description":"Case-sensitive literal in the final output"
                                }}
                            }
                        ]}
                    }
                }
            }
        ]
    })
}

/// The operator's route is trusted configuration. Never accept a policy from
/// message text or an inbound platform payload.
pub(super) fn channel_policy(channel: &Channel) -> Result<Option<NotificationPolicy>, ServerError> {
    channel
        .route
        .get("notification")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| ServerError::InvalidRequest("Invalid channel notification policy".into()))
}

/// Filtered routes need the full event stream because a question can precede a
/// silent completion. Never send internal errors, approval arguments or tool output.
pub(super) async fn deliver_filtered<F: Future<Output = bool>>(
    state: &AppState,
    run: &TaskRecord,
    policy: &NotificationPolicy,
    channel_id: &str,
    mut send: impl FnMut(String) -> F,
) -> Result<(), ServerError> {
    deliver_filtered_with_event_id(state, run, policy, channel_id, |_, message| send(message)).await
}

/// Like [`deliver_filtered`], but also supplies the stable per-notification event ID
/// so outbound transports can derive independent idempotency keys per message.
pub(super) async fn deliver_filtered_with_event_id<F: Future<Output = bool>>(
    state: &AppState,
    run: &TaskRecord,
    policy: &NotificationPolicy,
    channel_id: &str,
    mut send: impl FnMut(&str, String) -> F,
) -> Result<(), ServerError> {
    let Some(session) = &run.session_id else {
        return Ok(());
    };
    let mut events =
        conversations::subscribe(state.clone(), session.clone(), Some(run.id.clone()), -1);
    while let Some(item) = events.next().await {
        let item = item?;
        let message = match item.event_type.as_str() {
            "prompt.approval.requested" | "prompt.input.requested" => {
                format!("Run {} needs input or approval in CueMesh.", run.id)
            }
            "openmausbot.needs_approval" => {
                format!("Run {} needs approval in OpenMausBot.", run.id)
            }
            "prompt.completed" if policy.checks_result() => {
                let Some(text) = conversations::run_output(state, run).await? else {
                    continue;
                };
                if !policy.allows("completed", Some(&text)) {
                    continue;
                }
                text
            }
            "prompt.failed" if policy.allows("failed", None) => {
                format!("CueMesh run {} failed.", run.id)
            }
            "prompt.cancelled" if policy.allows("cancelled", None) => {
                format!("CueMesh run {} was cancelled.", run.id)
            }
            _ => continue,
        };
        if !send(&item.id, message).await {
            let failed = event(
                session,
                "channel.reply.failed",
                json!({"channel_id":channel_id, "run_id":run.id, "event_id":item.id,
                    "error":"Channel did not acknowledge the notification."}),
            );
            state.store.append_event(&failed).await?;
        }
    }
    Ok(())
}
