//! A local stop or an RPC acknowledgement alone cannot establish the outcome
//! of a dispatched turn. Only the provider's matching terminal event can.
use super::*;

pub(super) struct Withheld {
    request: Value,
    call: String,
}

// A cancelled file or command approval can end without item/completed.
// Match the request to a tracked native item. confirm still requires the
// provider to resolve this request and interrupt the exact same turn.
pub(super) fn pending_request(
    frame: &Value,
    active: &ActiveMcpCalls,
    calls: &mut steering::Calls,
) -> Option<Withheld> {
    let method = frame["method"].as_str()?;
    if method == "mcpServer/elicitation/request" {
        return pending_gateway_request(frame, active);
    }
    let params = &frame["params"];
    let request = frame.get("id")?;
    let id = params["itemId"].as_str()?;
    if !(request.is_string() || request.is_number())
        || params["threadId"] != active.thread
        || params["turnId"] != active.turn
        || !matches!(
            method,
            "item/fileChange/requestApproval" | "item/commandExecution/requestApproval"
        )
        || !calls.take_approval(id, method)
    {
        return None;
    }
    Some(Withheld {
        request: request.clone(),
        call: id.to_owned(),
    })
}

// Current Codex sends a request ID and tool parameters but no item ID.
// Match only a unique native pre-dispatch approval, never an arbitrary MCP
// form. This is cancellation evidence only and must not authorize a tool.
pub(super) fn pending_gateway_request(frame: &Value, active: &ActiveMcpCalls) -> Option<Withheld> {
    if frame["method"] != "mcpServer/elicitation/request" {
        return None;
    }
    let params = &frame["params"];
    let meta = &params["_meta"];
    let request = frame.get("id")?;
    if !(request.is_number() || request.is_string())
        || params["threadId"] != active.thread
        || params["turnId"] != active.turn
        || params["serverName"] != GATEWAY_SERVER
        || meta["codex_approval_kind"] != "mcp_tool_call"
    {
        return None;
    }
    let id = explicit_call_id(params).ok()?;
    let tool = declared_tool(params).ok()??;
    let digest = conversations::digest(meta.get("tool_params")?);
    let mut matches = active.calls.iter().filter(|(key, entry)| {
        id.is_none_or(|id| *key == id)
            && entry.as_ref().is_some_and(|call| {
                call.tool == tool
                    && call.environment == params["environmentId"]
                    && call.arguments_digest == digest
            })
    });
    let (call, _) = matches.next()?;
    matches.next().is_none().then(|| Withheld {
        request: request.clone(),
        call: call.clone(),
    })
}

pub(super) async fn requested(stop: &mut Option<tokio::sync::watch::Receiver<()>>) {
    if let Some(rx) = stop {
        if rx.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

pub(super) async fn confirm(
    process: &mut AcpProcess,
    sink: DeltaSink<'_>,
    thread: &str,
    turn: &str,
    rpc: u32,
    calls: &mut steering::Calls,
    withheld: Option<&Withheld>,
) {
    let task = sink.task;
    let Some(session) = task.session_id.as_deref() else {
        return;
    };
    let Ok(Some(current)) = sink.store.get_task(&task.id).await else {
        return;
    };
    if current.status != "cancel_requested"
        || current.attempts != task.attempts
        || current.lease_generation != task.lease_generation
        || current.lease_owner != task.lease_owner
        || thread.is_empty()
        || turn.is_empty()
    {
        return;
    }
    let receipt = async {
        send(
            process,
            json!({"id":rpc, "method":"turn/interrupt",
            "params":{"threadId":thread,"turnId":turn}}),
        )
        .await?;
        let (mut ack, mut interrupted) = (false, false);
        let mut resolved = withheld.is_none();
        while !ack || !interrupted || !resolved {
            // receive declines any new approval request during teardown.
            let frame = receive(process).await?;
            if frame["id"] == rpc && frame.get("method").is_none() {
                if !frame["result"].is_object() || !frame["error"].is_null() {
                    return Err(invalid_response());
                }
                ack = true;
                continue;
            }
            let params = &frame["params"];
            if params["threadId"] != thread {
                continue;
            }
            match frame["method"].as_str() {
                Some("serverRequest/resolved")
                    if withheld.is_some_and(|held| held.request == params["requestId"]) =>
                {
                    resolved = true;
                }
                Some("turn/completed") if params["turn"]["id"] == turn => {
                    if params["turn"]["status"] != "interrupted" {
                        return Err(invalid_response());
                    }
                    interrupted = true;
                }
                Some("item/started" | "item/completed") if params["turnId"] == turn => {
                    calls.observe(&params["item"], frame["method"] == "item/started");
                }
                _ => {}
            }
        }
        Ok(())
    };
    if matches!(
        timeout(conversations::STOP_RECEIPT_TIMEOUT, receipt).await,
        Ok(Ok(()))
    ) && calls.settled(withheld.map(|held| held.call.as_str()))
    {
        let event = event(
            session,
            "prompt.provider_cancelled",
            json!({
                "run_id":task.id,"attempt":task.attempts,"provider":"codex-app-server","status":"interrupted"
            }),
        );
        let _ = sink.store.append_prompt_delta(task, &event).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_pending_native_item_can_be_withheld_once() {
        let active = ActiveMcpCalls::for_turn("t", "v", None);
        for (kind, method) in [
            ("fileChange", "item/fileChange/requestApproval"),
            ("commandExecution", "item/commandExecution/requestApproval"),
        ] {
            let mut calls = steering::Calls::default();
            let frame = json!({"id":4,"method":method,
                "params":{"threadId":"t","turnId":"v","itemId":"held"}});
            let item = json!({"id":"held","type":kind});
            assert!(pending_request(&frame, &active, &mut calls).is_none());
            calls.observe(&item, true);
            for field in ["threadId", "turnId", "itemId"] {
                let mut other = frame.clone();
                other["params"][field] = json!("wrong");
                assert!(pending_request(&other, &active, &mut calls).is_none());
            }
            let held = pending_request(&frame, &active, &mut calls).unwrap();
            assert_eq!(held.request, 4);
            assert!(calls.settled(Some(&held.call)));
            assert!(!calls.settled(None));
            assert!(pending_request(&frame, &active, &mut calls).is_none());
            calls.observe(&json!({"id":"other","type":kind}), true);
            assert!(!calls.settled(Some(&held.call)));
            calls.observe(&json!({"id":"other","type":kind}), false);
            calls.observe(&json!({"type":kind}), true);
            assert!(!calls.settled(Some(&held.call)));
        }
    }

    #[test]
    fn duplicate_or_wrong_native_items_cannot_prove_cancellation() {
        let active = ActiveMcpCalls::for_turn("t", "v", None);
        let frame = json!({"id":"4","method":"item/fileChange/requestApproval",
            "params":{"threadId":"t","turnId":"v","itemId":"held"}});
        for kinds in [
            vec!["fileChange", "fileChange"],
            vec!["commandExecution"],
            vec!["mcpToolCall"],
        ] {
            let mut calls = steering::Calls::default();
            for kind in kinds {
                calls.observe(&json!({"id":"held","type":kind}), true);
            }
            assert!(pending_request(&frame, &active, &mut calls).is_none());
            assert!(!calls.settled(None));
        }
    }
}
