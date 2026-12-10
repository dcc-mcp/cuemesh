//! Pure functional turn admission control and short-window follow-up coalescing.
//!
//! Keeps scheduling decisions deterministic, side-effect-free, and unit-testable
//! across 1:1 chats, group rooms, guarded external sends, unattended schedules,
//! peer delegations, and incident reports.

use super::*;
use axum::extract::Path;

pub const COALESCE_WINDOW_MS: i64 = 120_000;
pub const COALESCE_MAX_ITEMS: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum AdmissionSurface {
    DirectBusy,
    Direct,
    Room,
    RoomSteer,
    Guarded,
    Unattended,
    Peer,
    OpenedThread,
    Incident,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum FollowUpChoice {
    Steer,
    Queue,
    Restart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum QueueReason {
    Capacity,
    GroupTurn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SteerBlock {
    Images,
    Addressee,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RefusalCode {
    GuardedBusy,
    QueueHeadOnly,
    Busy,
    Missing,
    Fenced,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct AdmissionMessage {
    pub carries_images: bool,
    pub engine_can_steer: bool,
    pub engine_can_steer_images: bool,
    pub pending_approval: bool,
    pub follow_up: Option<FollowUpChoice>,
    pub is_queue_head: bool,
    pub speaker_present: bool,
    pub speaker_addressed: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct AdmissionState {
    pub agent_present: bool,
    pub agent_busy: bool,
    pub thread_busy: bool,
    pub at_capacity: bool,
    pub group_turn: bool,
    pub parks_behind_coordination: bool,
    pub room_working: bool,
    pub thread_working: Option<bool>,
    pub session_fenced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "kebab-case")]
pub enum AdmissionDecision {
    Start,
    Steer,
    Queue {
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<QueueReason>,
        #[serde(skip_serializing_if = "Option::is_none")]
        blocked_by: Option<SteerBlock>,
        #[serde(skip_serializing_if = "Option::is_none")]
        chose: Option<FollowUpChoice>,
    },
    Refuse {
        code: RefusalCode,
    },
}

fn images_block_steer(message: &AdmissionMessage) -> bool {
    message.carries_images && !message.engine_can_steer_images
}

/// Evaluate turn admission without performing I/O or mutating runtime state.
pub fn admit_turn(
    surface: AdmissionSurface,
    message: &AdmissionMessage,
    state: &AdmissionState,
) -> AdmissionDecision {
    if state.session_fenced && !matches!(surface, AdmissionSurface::Incident) {
        return AdmissionDecision::Refuse {
            code: RefusalCode::Fenced,
        };
    }

    match surface {
        AdmissionSurface::DirectBusy => {
            if message.follow_up == Some(FollowUpChoice::Restart) {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: None,
                    chose: Some(FollowUpChoice::Restart),
                };
            }
            if message.engine_can_steer && message.follow_up == Some(FollowUpChoice::Queue) {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: None,
                    chose: Some(FollowUpChoice::Queue),
                };
            }
            if !message.engine_can_steer || message.pending_approval {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: None,
                    chose: None,
                };
            }
            if images_block_steer(message) {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: Some(SteerBlock::Images),
                    chose: None,
                };
            }
            AdmissionDecision::Steer
        }
        AdmissionSurface::Direct => {
            if state.at_capacity
                || state.thread_busy
                || state.group_turn
                || state.parks_behind_coordination
            {
                let reason = if state.at_capacity {
                    Some(QueueReason::Capacity)
                } else if state.group_turn {
                    Some(QueueReason::GroupTurn)
                } else {
                    None
                };
                return AdmissionDecision::Queue {
                    reason,
                    blocked_by: None,
                    chose: None,
                };
            }
            AdmissionDecision::Start
        }
        AdmissionSurface::Room => {
            let working = state.thread_working.unwrap_or(state.room_working);
            if working {
                AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: None,
                    chose: None,
                }
            } else {
                AdmissionDecision::Start
            }
        }
        AdmissionSurface::RoomSteer => {
            if !message.speaker_present || !message.engine_can_steer {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: None,
                    chose: None,
                };
            }
            if message.speaker_addressed == Some(false) {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: Some(SteerBlock::Addressee),
                    chose: None,
                };
            }
            if images_block_steer(message) {
                return AdmissionDecision::Queue {
                    reason: None,
                    blocked_by: Some(SteerBlock::Images),
                    chose: None,
                };
            }
            if !message.is_queue_head {
                return AdmissionDecision::Refuse {
                    code: RefusalCode::QueueHeadOnly,
                };
            }
            AdmissionDecision::Steer
        }
        AdmissionSurface::Guarded => {
            if state.agent_busy
                || state.thread_busy
                || state.at_capacity
                || state.parks_behind_coordination
                || state.group_turn
            {
                return AdmissionDecision::Refuse {
                    code: RefusalCode::GuardedBusy,
                };
            }
            AdmissionDecision::Start
        }
        AdmissionSurface::Unattended => {
            if !state.agent_present {
                return AdmissionDecision::Refuse {
                    code: RefusalCode::Missing,
                };
            }
            if state.at_capacity || state.group_turn {
                return AdmissionDecision::Refuse {
                    code: RefusalCode::Busy,
                };
            }
            AdmissionDecision::Start
        }
        AdmissionSurface::Peer => {
            if state.thread_busy || state.at_capacity || state.group_turn {
                return AdmissionDecision::Refuse {
                    code: RefusalCode::Busy,
                };
            }
            AdmissionDecision::Start
        }
        AdmissionSurface::OpenedThread => {
            if state.at_capacity || state.group_turn {
                let reason = if state.at_capacity {
                    Some(QueueReason::Capacity)
                } else {
                    Some(QueueReason::GroupTurn)
                };
                return AdmissionDecision::Queue {
                    reason,
                    blocked_by: None,
                    chose: None,
                };
            }
            AdmissionDecision::Start
        }
        AdmissionSurface::Incident => {
            if state.at_capacity || state.thread_busy || state.group_turn {
                let reason = if state.at_capacity {
                    Some(QueueReason::Capacity)
                } else if state.group_turn {
                    Some(QueueReason::GroupTurn)
                } else {
                    None
                };
                return AdmissionDecision::Queue {
                    reason,
                    blocked_by: None,
                    chose: None,
                };
            }
            AdmissionDecision::Start
        }
    }
}

/// Group consecutive head items from the same sender queued within `window_ms`
/// (capped at `max_items`). The first item always drains so an empty identity
/// can never strand a queue.
pub fn coalesce_queued_head<'a, T, FId, FTs>(
    items: &'a [T],
    identity_of: FId,
    queued_at_ms_of: FTs,
    window_ms: i64,
    max_items: usize,
) -> Vec<&'a T>
where
    FId: Fn(&T) -> &str,
    FTs: Fn(&T) -> i64,
{
    let cap = max_items.max(1);
    let mut head = Vec::new();
    let mut prev_id: Option<&str> = None;
    let mut prev_ts: Option<i64> = None;

    for item in items {
        if head.len() >= cap {
            break;
        }
        let id = identity_of(item);
        let ts = queued_at_ms_of(item);
        let gap = prev_ts.map(|p| ts.saturating_sub(p)).unwrap_or(0);
        if head.is_empty() || (Some(id) == prev_id && (0..=window_ms).contains(&gap)) {
            head.push(item);
            prev_id = Some(id);
            prev_ts = Some(ts);
        } else {
            break;
        }
    }
    head
}

/// Join coalesced follow-up prompt bodies cleanly without duplicating blank lines.
pub fn merge_coalesced_prompts(prompts: &[&str]) -> String {
    prompts
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

#[derive(Debug, Deserialize)]
pub(crate) struct EvaluateAdmissionBody {
    #[serde(default = "default_direct_surface")]
    pub surface: AdmissionSurface,
    #[serde(default)]
    pub message: AdmissionMessage,
    #[serde(default)]
    pub state_override: Option<AdmissionState>,
}

fn default_direct_surface() -> AdmissionSurface {
    AdmissionSurface::Direct
}

/// `POST /api/v1/sessions/{id}/admit` — evaluate pure turn admission against
/// live CueMesh session state so clients and bridges share one decision contract.
pub(super) async fn evaluate_admission_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Json(body): Json<EvaluateAdmissionBody>,
) -> Result<Json<Value>, ServerError> {
    let session = state
        .store
        .get_session(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("session '{id}' not found")))?;
    let tasks = state.store.list_tasks().await?;
    let active_in_session = tasks.iter().any(|t| {
        t.session_id.as_deref() == Some(session.id.as_str())
            && matches!(
                t.status.as_str(),
                "queued" | "running" | "retry_wait" | "cancel_requested"
            )
    });
    let active_for_agent = tasks.iter().any(|t| {
        t.agent_id == session.agent_id
            && matches!(
                t.status.as_str(),
                "queued" | "running" | "retry_wait" | "cancel_requested"
            )
    });
    let fenced = tasks
        .iter()
        .any(|t| t.session_id.as_deref() == Some(session.id.as_str()) && t.needs_reconciliation());

    let effective_surface = if matches!(body.surface, AdmissionSurface::Direct) && active_in_session
    {
        AdmissionSurface::DirectBusy
    } else {
        body.surface
    };

    let live_state = body.state_override.unwrap_or(AdmissionState {
        agent_present: true,
        agent_busy: active_for_agent,
        thread_busy: active_in_session,
        at_capacity: false,
        group_turn: false,
        parks_behind_coordination: false,
        room_working: active_in_session,
        thread_working: Some(active_in_session),
        session_fenced: fenced,
    });

    let decision = admit_turn(effective_surface, &body.message, &live_state);
    Ok(Json(json!({
        "session_id": session.id,
        "surface": effective_surface,
        "state": live_state,
        "decision": decision,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_busy_steers_when_supported_and_queues_on_images_or_approval() {
        let state = AdmissionState {
            agent_present: true,
            thread_busy: true,
            ..Default::default()
        };
        let steer_msg = AdmissionMessage {
            engine_can_steer: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &steer_msg, &state),
            AdmissionDecision::Steer
        );

        let image_msg = AdmissionMessage {
            engine_can_steer: true,
            carries_images: true,
            engine_can_steer_images: false,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &image_msg, &state),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: Some(SteerBlock::Images),
                chose: None,
            }
        );

        let approval_msg = AdmissionMessage {
            engine_can_steer: true,
            pending_approval: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &approval_msg, &state),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );
    }

    #[test]
    fn guarded_refuses_when_busy_and_incident_never_refuses() {
        let busy_state = AdmissionState {
            agent_present: true,
            agent_busy: true,
            thread_busy: true,
            session_fenced: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(
                AdmissionSurface::Guarded,
                &AdmissionMessage::default(),
                &busy_state
            ),
            AdmissionDecision::Refuse {
                code: RefusalCode::Fenced
            }
        );
        // Incident reports bypass fence refusal so critical reports are never dropped.
        assert_eq!(
            admit_turn(
                AdmissionSurface::Incident,
                &AdmissionMessage::default(),
                &busy_state
            ),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );
    }

    #[test]
    fn coalesce_merges_same_sender_within_window_and_stops_on_sender_or_gap() {
        struct Item {
            sender: &'static str,
            ts: i64,
            text: &'static str,
        }
        let items = [
            Item {
                sender: "alice",
                ts: 1_000,
                text: "Check lighting",
            },
            Item {
                sender: "alice",
                ts: 25_000,
                text: "and shadows too",
            },
            Item {
                sender: "bob",
                ts: 30_000,
                text: "Different sender",
            },
            Item {
                sender: "alice",
                ts: 35_000,
                text: "Later alice",
            },
        ];

        let head = coalesce_queued_head(
            &items,
            |i| i.sender,
            |i| i.ts,
            COALESCE_WINDOW_MS,
            COALESCE_MAX_ITEMS,
        );
        assert_eq!(head.len(), 2);
        let merged = merge_coalesced_prompts(&head.iter().map(|i| i.text).collect::<Vec<_>>());
        assert_eq!(merged, "Check lighting\n\nand shadows too");

        // Exceeding window stops coalescing even for the same sender.
        let wide_gap = [
            Item {
                sender: "alice",
                ts: 1_000,
                text: "First",
            },
            Item {
                sender: "alice",
                ts: 200_000,
                text: "Too late",
            },
        ];
        let head2 = coalesce_queued_head(
            &wide_gap,
            |i| i.sender,
            |i| i.ts,
            COALESCE_WINDOW_MS,
            COALESCE_MAX_ITEMS,
        );
        assert_eq!(head2.len(), 1);
    }
}
