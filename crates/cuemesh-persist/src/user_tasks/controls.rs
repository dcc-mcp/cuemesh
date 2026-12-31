//! Exact event receipts keep delayed control frames from cancelling a new
//! run or approving a later request after a reconnect.
use super::*;

#[derive(Clone, Debug)]
pub struct ControlEvent {
    pub session_id: String,
    pub event_id: String,
    pub call_id: String,
    pub digest: String,
}

pub enum ControlStep {
    Read,
    Reserve,
    Finish(Value),
}

pub(super) fn ensure_unused(db: &Connection, session: &str, key: &str) -> Result<(), PersistError> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM live_control_receipts WHERE session_id=?1 AND event_id=?2)",
        params![session, key],
        |r| r.get::<bool>(0),
    )? {
        return Err(PersistError::Conflict(
            "utterance ID already used for a control",
        ));
    }
    Ok(())
}

pub(super) fn read(db: &Connection, event: &ControlEvent) -> Result<Option<Value>, PersistError> {
    let row=db.query_row(
        "SELECT digest,call_id,result_json FROM live_control_receipts WHERE session_id=?1 AND event_id=?2",
        params![event.session_id,event.event_id],
        |r| Ok((r.get::<String>(0)?,r.get::<String>(1)?,r.get::<Option<Value>>(2)?))
    ).optional()?;
    let Some((digest, origin, receipt)) = row else {
        return Ok(None);
    };
    if digest != event.digest {
        return Err(PersistError::Conflict(
            "utterance ID already used for different input",
        ));
    }
    let mut result = receipt.ok_or(PersistError::Conflict(
        "control already received; check its outcome before continuing",
    ))?;
    if result["control"] == "approval" && result["approvalResolved"].is_boolean() {
        // Rebuild ownership from the receipt row. A later call may read this
        // receipt, but it must never impersonate the call that made it.
        result["sessionId"] = json!(event.session_id);
        result["callId"] = json!(origin);
    }
    if origin != event.call_id {
        result["replayed"] = json!(true);
        result["sourceCallId"] = json!(origin);
    }
    Ok(Some(result))
}

pub(super) fn apply(
    db: &Connection,
    event: &ControlEvent,
    step: ControlStep,
) -> Result<Option<Value>, PersistError> {
    match step {
        ControlStep::Read => read(db, event),
        ControlStep::Reserve => {
            if let Some(previous) = read(db, event)? {
                return Ok(Some(previous));
            }
            let changed = db.execute(
                "INSERT INTO live_control_receipts(session_id,event_id,call_id,digest,created_at)
                 SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS
                  (SELECT 1 FROM prompt_requests WHERE session_id=?1 AND key=?2)
                  AND EXISTS(SELECT 1 FROM user_task_calls WHERE session_id=?1 AND call_id=?3)",
                params![
                    event.session_id,
                    event.event_id,
                    event.call_id,
                    event.digest,
                    now()
                ],
            )?;
            if changed != 1 {
                return Err(PersistError::Conflict(
                    "call changed or utterance already admitted",
                ));
            }
            Ok(None)
        }
        ControlStep::Finish(receipt) => {
            // Whitelist scalar control fields. Exclude transcripts, prompt
            // context, snapshots, tool arguments and voice/video bindings.
            let mut ack = json!({});
            if receipt["control"] == "approval"
                && receipt["approvalId"].is_string()
                && receipt["sessionId"].as_str() == Some(event.session_id.as_str())
                && receipt["callId"].as_str() == Some(event.call_id.as_str())
            {
                if let Some(run) = receipt["runId"].as_str().filter(|value| {
                    !value.is_empty()
                        && value.len() <= 256
                        && value.bytes().all(|c| {
                            c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b':')
                        })
                }) {
                    ack["runId"] = json!(run);
                }
            }
            for name in [
                "control",
                "accepted",
                "model",
                "modelRevision",
                "decision",
                "approvalId",
                "approvalResolved",
                "requiresUi",
                "risk",
                "interrupted",
                "cancelledRunId",
                "ignored",
                "reason",
                "statusSnapshot",
                "activeRunId",
            ] {
                if let Some(value) = receipt
                    .get(name)
                    .filter(|v| !v.is_array() && !v.is_object())
                {
                    ack[name] = value.clone();
                }
            }
            let changed=db.execute(
                "UPDATE live_control_receipts SET result_json=?5
                 WHERE session_id=?1 AND event_id=?2 AND call_id=?3 AND digest=?4 AND result_json IS NULL",
                params![event.session_id,event.event_id,event.call_id,event.digest,ack.to_string()]
            )?;
            if changed != 1 {
                return Err(PersistError::Conflict("control receipt no longer pending"));
            }
            Ok(None)
        }
    }
}
