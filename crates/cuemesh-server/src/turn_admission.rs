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
    /// Any queued, retrying, or running work exists on this thread.
    pub thread_busy: bool,
    /// True only when an active turn is currently executing and can accept live steering.
    pub thread_running: bool,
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
///
/// Mirrors the durable reconciliation fence enforced by `/runs` across all surfaces
/// so advisory decisions and durable submission never disagree.
pub fn admit_turn(
    surface: AdmissionSurface,
    message: &AdmissionMessage,
    state: &AdmissionState,
) -> AdmissionDecision {
    if state.session_fenced {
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
            // Steering requires an actively running target turn, not just queued/future work.
            if !state.thread_running || !message.engine_can_steer || message.pending_approval {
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
            let has_running_target =
                state.thread_running || state.thread_working.unwrap_or(state.room_working);
            if !has_running_target
                || !message.speaker_present
                || !message.engine_can_steer
                || message.pending_approval
            {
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

/// Group consecutive head items from the same non-empty sender queued within
/// `window_ms` (capped at `max_items`). The first item always drains so an empty
/// identity can never strand a queue, while two empty/anonymous identities are
/// never coalesced together.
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
        let id = identity_of(item).trim();
        let ts = queued_at_ms_of(item);
        let gap = prev_ts.map(|p| ts.saturating_sub(p)).unwrap_or(0);
        if head.is_empty()
            || (!id.is_empty() && Some(id) == prev_id && (0..=window_ms).contains(&gap))
        {
            head.push(item);
            prev_id = (!id.is_empty()).then_some(id);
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
    /// Optional hypothetical simulation state. When supplied, evaluation runs purely
    /// against this state (`mode: "hypothetical"`) without mixing live server state.
    #[serde(default)]
    pub state_override: Option<AdmissionState>,
}

fn default_direct_surface() -> AdmissionSurface {
    AdmissionSurface::Direct
}

/// `POST /api/v1/sessions/{id}/admit` — evaluate pure turn admission against
/// live CueMesh session state (or an explicit hypothetical `state_override`).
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

    if let Some(sim_state) = body.state_override {
        let effective_surface =
            if matches!(body.surface, AdmissionSurface::Direct) && sim_state.thread_running {
                AdmissionSurface::DirectBusy
            } else {
                body.surface
            };
        let decision = admit_turn(effective_surface, &body.message, &sim_state);
        return Ok(Json(json!({
            "session_id": session.id,
            "mode": "hypothetical",
            "surface": effective_surface,
            "state": sim_state,
            "decision": decision,
        })));
    }

    // Enforce the same node-home ownership guard as durable `/runs` enqueue.
    sync::ensure_session_home(&state, &session.id).await?;

    let resume = state.store.session_resume(&session.id).await?;
    let fenced = resume
        .get("needs_reconciliation")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let tasks = state.store.list_tasks().await?;
    let mut active_in_session = false;
    let mut running_in_session = false;
    let mut active_for_agent = false;
    for t in &tasks {
        let is_live = matches!(
            t.status.as_str(),
            "queued" | "running" | "retry_wait" | "cancel_requested"
        );
        if !is_live {
            continue;
        }
        if t.agent_id == session.agent_id {
            active_for_agent = true;
        }
        if t.session_id.as_deref() == Some(session.id.as_str()) {
            active_in_session = true;
            if t.status == "running" {
                running_in_session = true;
            }
        }
    }

    let effective_surface =
        if matches!(body.surface, AdmissionSurface::Direct) && running_in_session {
            AdmissionSurface::DirectBusy
        } else {
            body.surface
        };

    let live_state = AdmissionState {
        agent_present: true,
        agent_busy: active_for_agent,
        thread_busy: active_in_session,
        thread_running: running_in_session,
        at_capacity: false,
        group_turn: false,
        parks_behind_coordination: false,
        room_working: running_in_session,
        thread_working: Some(running_in_session),
        session_fenced: fenced,
    };

    let mut message = body.message;
    message.engine_can_steer =
        super::steer::capability(&state, &session.agent_id).await != super::steer::Capability::None;
    message.engine_can_steer_images = false;
    message.pending_approval |= !state
        .pending_run_approvals
        .for_session(&session.id)
        .await
        .is_empty();
    let decision = admit_turn(effective_surface, &message, &live_state);
    Ok(Json(json!({
        "session_id": session.id,
        "mode": "live",
        "surface": effective_surface,
        "state": live_state,
        "decision": decision,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_busy_steers_only_when_running_and_queues_on_queued_only_or_images_or_approval() {
        let running_state = AdmissionState {
            agent_present: true,
            thread_busy: true,
            thread_running: true,
            ..Default::default()
        };
        let steer_msg = AdmissionMessage {
            engine_can_steer: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &steer_msg, &running_state),
            AdmissionDecision::Steer
        );

        // Queued-only future task (not currently running) must queue rather than steer.
        let queued_only_state = AdmissionState {
            agent_present: true,
            thread_busy: true,
            thread_running: false,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &steer_msg, &queued_only_state),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );

        let image_msg = AdmissionMessage {
            engine_can_steer: true,
            carries_images: true,
            engine_can_steer_images: false,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::DirectBusy, &image_msg, &running_state),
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
            admit_turn(AdmissionSurface::DirectBusy, &approval_msg, &running_state),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );
    }

    #[test]
    fn room_steer_queues_addressed_head_only_while_approval_is_pending() {
        let state = AdmissionState {
            thread_running: true,
            ..Default::default()
        };
        let mut message = AdmissionMessage {
            speaker_present: true,
            speaker_addressed: Some(true),
            engine_can_steer: true,
            is_queue_head: true,
            pending_approval: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::RoomSteer, &message, &state),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );
        message.pending_approval = false;
        assert_eq!(
            admit_turn(AdmissionSurface::RoomSteer, &message, &state),
            AdmissionDecision::Steer
        );
    }

    #[test]
    fn room_steer_requires_active_target_and_fenced_refuses_consistently() {
        let idle_room = AdmissionState {
            agent_present: true,
            thread_running: false,
            room_working: false,
            thread_working: Some(false),
            ..Default::default()
        };
        let steer_msg = AdmissionMessage {
            speaker_present: true,
            engine_can_steer: true,
            is_queue_head: true,
            ..Default::default()
        };
        assert_eq!(
            admit_turn(AdmissionSurface::RoomSteer, &steer_msg, &idle_room),
            AdmissionDecision::Queue {
                reason: None,
                blocked_by: None,
                chose: None,
            }
        );

        let fenced_state = AdmissionState {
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
                &fenced_state
            ),
            AdmissionDecision::Refuse {
                code: RefusalCode::Fenced
            }
        );
        assert_eq!(
            admit_turn(
                AdmissionSurface::Incident,
                &AdmissionMessage::default(),
                &fenced_state
            ),
            AdmissionDecision::Refuse {
                code: RefusalCode::Fenced
            }
        );
    }

    #[test]
    fn coalesce_merges_same_non_empty_sender_within_window_and_never_merges_anonymous() {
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

        // Two consecutive anonymous (empty sender) items must NOT coalesce together.
        let anonymous = [
            Item {
                sender: "",
                ts: 1_000,
                text: "Anon 1",
            },
            Item {
                sender: "",
                ts: 2_000,
                text: "Anon 2",
            },
        ];
        let anon_head = coalesce_queued_head(
            &anonymous,
            |i| i.sender,
            |i| i.ts,
            COALESCE_WINDOW_MS,
            COALESCE_MAX_ITEMS,
        );
        assert_eq!(anon_head.len(), 1);
    }
}
