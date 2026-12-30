//! Codex input delivery stays on the active process. A turn/steer rejection
//! can be followed by turn/start only after observing the old turn's completion.
use super::*;

#[derive(Default)]
pub(super) struct Calls {
    ids: std::collections::HashMap<String, Option<ToolKind>>,
    anonymous: usize,
}

impl Calls {
    pub(super) fn settled(&self, withheld: Option<&str>) -> bool {
        self.anonymous == 0 && self.ids.keys().all(|id| Some(id.as_str()) == withheld)
    }

    // Only the first approval of a live, uniquely identified item can
    // establish that execution was withheld. A retry may have side effects.
    pub(super) fn take_approval(&mut self, id: &str, method: &str) -> bool {
        matches!(
            (self.ids.get_mut(id).and_then(Option::take), method),
            (
                Some(ToolKind::FileChange),
                "item/fileChange/requestApproval"
            ) | (
                Some(ToolKind::CommandExecution),
                "item/commandExecution/requestApproval"
            )
        )
    }

    /// A duplicate result cannot close a different call. Dynamic and delegated
    /// tools also block input, even without their own presentation metadata.
    pub(super) fn observe(&mut self, item: &Value, started: bool) -> usize {
        let kind = item["type"].as_str().unwrap_or_default();
        if ToolKind::codex(item).is_some()
            || kind.ends_with("ToolCall")
            || kind == "imageGeneration"
        {
            match item["id"].as_str().filter(|id| !id.is_empty()) {
                Some(id) if started => {
                    self.ids
                        .entry(id.to_owned())
                        .and_modify(|kind| *kind = None)
                        .or_insert_with(|| ToolKind::codex(item));
                }
                Some(id) => {
                    self.ids.remove(id);
                }
                None if started => self.anonymous += 1,
                None => self.anonymous = self.anonymous.saturating_sub(1),
            }
        }
        self.ids.len() + self.anonymous
    }
}

pub(super) fn reply(value: &Value, rpc: u32, turn: &str) -> Option<bool> {
    if value["id"] != rpc || value.get("method").is_some() {
        return None;
    }
    Some(
        value["error"].is_null()
            && value["result"].is_object()
            && value["result"].get("turnId").is_none_or(|id| id == turn),
    )
}

/// Notifications and RPC replies are independent. A completion can precede
/// the reply to an already accepted steer. Give that reply a bounded chance
/// to arrive before handing the message to another turn.
pub(super) async fn final_reply(
    inbox: &mut steer::Inbox,
    process: &mut AcpProcess,
    rpc: u32,
    turn: &str,
) -> Option<bool> {
    timeout(Duration::from_millis(600), async {
        while let Ok(steer::Frame::Provider(value)) = inbox.read(process, None, false).await {
            if let Some(accepted) = reply(&value, rpc, turn) {
                return Some(accepted);
            }
        }
        None
    })
    .await
    .ok()
    .flatten()
}

/// A per-run automation URL is revoked when this call returns. It is part
/// of the process contract and must never be carried into a different run.
/// Continue here under this lease, or leave the input to ordinary admission.
pub(super) struct Continuation<'a> {
    pub(super) account: &'a str,
    pub(super) policy_revision: Option<u64>,
    pub(super) options: &'a Value,
}

impl Continuation<'_> {
    pub(super) async fn start(
        &self,
        process: &mut AcpProcess,
        sink: DeltaSink<'_>,
        rejected: Option<&str>,
        previous_turn: &str,
        next_rpc: &mut u32,
    ) -> Result<Option<String>, ServerError> {
        let Some(session) = sink.task.session_id.as_deref() else {
            return Ok(None);
        };
        // A new DCC turn requires a fresh live target preflight.
        if sink
            .task
            .context
            .as_ref()
            .is_some_and(|c| c["kind"] == "dcc")
        {
            return Ok(None);
        }
        // A rejection can precede a takeover. Do not lose the native turn
        // boundary or bypass the hold by promoting the input to another run.
        run_control::wait_for_runtime(sink.store, sink.task).await?;
        let Some(input) = sink.store.reserve_next_turn(sink.task, rejected).await? else {
            return Ok(None);
        };
        run_control::wait_for_runtime(sink.store, sink.task).await?;
        let current =
            runtime_policy::ensure_session_not_revoked(sink.store, session, self.account).await;
        if !matches!(current, Ok(ref record) if record.as_ref().map(|r| r.revision) == self.policy_revision)
        {
            sink.store
                .resolve_input(sink.task, &input.id, false)
                .await?;
            return Ok(None);
        }

        let mut params = self.options.clone();
        params["input"] = json!([{"type":"text", "text":input.content, "text_elements":[]}]);
        let rpc = *next_rpc;
        *next_rpc = next_rpc.wrapping_add(1).max(4);
        let result = match exchange(process, rpc, "turn/start", params).await {
            Ok(result) => result,
            // A definite refusal leaves the original result intact. A lost
            // response instead retains the write reservation for recovery.
            Err(ServerError::ProviderTurnFailed(_)) => {
                sink.store
                    .resolve_input(sink.task, &input.id, false)
                    .await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let id = result["turn"]["id"]
            .as_str()
            .filter(|id| !id.is_empty() && *id != previous_turn)
            .ok_or_else(invalid_response)?;
        sink.store.resolve_input(sink.task, &input.id, true).await?;
        let receipt = event(
            session,
            "prompt.input.continued",
            json!({
                "run_id":sink.task.id, "attempt":sink.task.attempts, "input_id":input.id,
                "provider":"codex-app-server", "thread_id":self.options["threadId"],
                "previous_turn_id":previous_turn, "turn_id":id,
            }),
        );
        if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
            return Err(ServerError::InvalidRequest("run stopped".into()));
        }
        Ok(Some(id.to_owned()))
    }
}
