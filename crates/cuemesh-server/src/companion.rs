//! Opt-in local presentation of newly admitted managed delegations.
//! No credentials, task identifiers, tool names or text leave the hosting service.
use super::{accounts, AppState, Ingress, TaskRecord};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Phase {
    Assigned,
    Mcp,
    Cua,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone)]
pub(super) struct Observer {
    send: mpsc::Sender<watch::Receiver<Phase>>,
    budget: Arc<Semaphore>,
}

impl AppState {
    /// Subscribe before serving. One receiver per managed child, scoped to the
    /// local default account. Closing the receiver detaches the observation.
    pub fn with_companion(mut self, send: mpsc::Sender<watch::Receiver<Phase>>) -> Self {
        self.companion = Some(Observer {
            send,
            budget: Arc::new(Semaphore::new(32)),
        });
        self
    }
}

pub(super) struct Observation {
    _permit: OwnedSemaphorePermit,
    sender: mpsc::Sender<watch::Receiver<Phase>>,
    parent: String,
    attempt: i64,
    session: String,
    linked: bool,
    since: chrono::DateTime<chrono::Utc>,
}

pub(super) async fn prepare(
    state: &AppState,
    session: &str,
    parent: Option<&str>,
) -> Option<Observation> {
    let observer = state.companion.as_ref()?;
    if state.ingress != Ingress::Listener
        || state.account_id != accounts::DEFAULT_ACCOUNT_ID
        || observer.send.is_closed()
    {
        return None;
    }
    let permit = observer.budget.clone().try_acquire_owned().ok()?;
    let id = match parent {
        Some(id) => id.to_owned(),
        None => {
            // Desktop assignment can omit the run ID. Accept exactly one live
            // parent in that same session, never a truncated or historical list.
            let snapshot = state.store.session_resume(session).await.ok()?;
            if snapshot["truncated"]["active_tasks"] != false {
                return None;
            }
            let mut current = snapshot["active_tasks"]
                .as_array()?
                .iter()
                .filter(|v| v["kind"] == "prompt" && v["status"] == "running");
            let id = current.next()?["id"].as_str()?.to_owned();
            if current.next().is_some() {
                return None;
            }
            id
        }
    };
    let task = state.store.get_task(&id).await.ok()??;
    if task.session_id.as_deref() != Some(session)
        || task.status != "running"
        || task.kind != "prompt"
        || task.attempts < 1
    {
        return None;
    }
    Some(Observation {
        _permit: permit,
        sender: observer.send.clone(),
        parent: id,
        attempt: task.attempts,
        linked: parent.is_some(),
        session: session.into(),
        since: chrono::Utc::now(),
    })
}

#[derive(Default)]
struct Evidence {
    dispatched: bool,
    tool: Option<(String, Phase)>,
    returned: bool,
    failed: bool,
    completed: bool,
}
impl Evidence {
    fn apply(&mut self, kind: &str, data: &Value) {
        if data["attempt"] != 1 {
            return;
        }
        match kind {
            "prompt.started" if data["status"] == "running" => self.dispatched = true,
            "prompt.tool.started"
                if self.dispatched
                    && self.tool.is_none()
                    && data["tool_transport"] == "mcp"
                    && data["status"] == "running" =>
            {
                let Some(name) = data["tool_name"].as_str().filter(|v| !v.is_empty()) else {
                    return;
                };
                if name.to_ascii_lowercase().contains("search") {
                    return;
                }
                let Some(id) = data["tool_id"].as_str().filter(|s| !s.is_empty()) else {
                    return;
                };
                let phase = match data["kind"].as_str() {
                    Some("mcp") => Phase::Mcp,
                    Some("cua") => Phase::Cua,
                    _ => return,
                };
                self.tool = Some((id.to_owned(), phase));
            }
            "prompt.tool.completed" | "prompt.tool.failed"
                if self
                    .tool
                    .as_ref()
                    .is_some_and(|(id, _)| data["tool_id"] == *id) =>
            {
                self.returned = true;
                self.failed |= kind == "prompt.tool.failed" || data["status"] != "done";
            }
            "prompt.completed" => {
                self.completed =
                    data["status"] == "completed" && data["needs_reconciliation"] != true
            }
            "prompt.failed" | "prompt.cancelled" => self.failed = true,
            _ => {}
        }
    }
}

impl Observation {
    pub(super) fn follow(self, state: &AppState, task: &TaskRecord) {
        if task.source != "subagent"
            || task.kind != "prompt"
            || task
                .created_at
                .parse::<chrono::DateTime<chrono::Utc>>()
                .map_or(true, |t| t < self.since)
        {
            return;
        }
        let Some(session) = task.session_id.clone() else {
            return;
        };
        if session == self.session {
            return;
        }
        let id = task.id.clone();
        let state = state.clone();
        let (send, receiver) = watch::channel(Phase::Assigned);
        if self.sender.try_send(receiver).is_err() {
            return;
        }
        tokio::spawn(async move {
            let phase = tokio::time::timeout(
                Duration::from_secs(3600),
                self.track(&state, &session, &id, &send),
            )
            .await
            .ok()
            .flatten();
            send.send_replace(phase.unwrap_or(Phase::Cancelled));
        });
    }

    async fn track(
        &self,
        state: &AppState,
        session: &str,
        id: &str,
        send: &watch::Sender<Phase>,
    ) -> Option<Phase> {
        if self.linked {
            let link = state.store.run_parent(id).await.ok()??;
            if link.parent_run_id != self.parent
                || link.on_parent_cancel != cuemesh_persist::REQUEST_CANCEL
            {
                return None;
            }
        }
        let mut cursor = -1;
        let mut evidence = Evidence::default();
        let mut visible = false;
        loop {
            if send.is_closed() || self.sender.is_closed() {
                return None;
            }
            let leader = state.store.get_task(&self.parent).await.ok()??;
            if leader.session_id.as_deref() != Some(&self.session)
                || leader.attempts != self.attempt
                || !(leader.status == "running" || visible && leader.status == "completed")
            {
                return None;
            }
            let task = state.store.get_task(id).await.ok()??;
            if task.session_id.as_deref() != Some(session)
                || task.source != "subagent"
                || task.attempts > 1
            {
                return None;
            }
            if !state
                .pending_run_approvals
                .for_session(session)
                .await
                .is_empty()
            {
                return None;
            }
            let events = state
                .store
                .event_page(session, Some(id), cursor)
                .await
                .ok()?;
            for event in events {
                if event.seq <= cursor || event.session_id != session || event.data["run_id"] != id
                {
                    return None;
                }
                cursor = event.seq;
                evidence.apply(&event.event_type, &event.data);
            }
            match task.status.as_str() {
                "queued" => {}
                "running" if task.attempts == 1 => {
                    if let Some((_, phase)) = evidence.tool.as_ref() {
                        if !visible && !evidence.returned && !evidence.failed && !evidence.completed
                        {
                            send.send_replace(*phase);
                            visible = true;
                        }
                    }
                }
                "completed"
                    if visible && evidence.returned && evidence.completed && !evidence.failed =>
                {
                    return Some(Phase::Completed)
                }
                "failed" | "completed" if visible => return Some(Phase::Failed),
                _ => return None,
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn ignore_ordinary_activity_and_pin_the_matching_tool() {
        let mut e = Evidence::default();
        let mut tool = json!({"attempt":1,"tool_id":"t","tool_name":"inspect_scene","kind":"mcp","tool_transport":"mcp","status":"running"});
        e.apply("prompt.tool.started", &tool);
        assert!(e.tool.is_none());
        e.apply("prompt.started", &tool);
        tool["tool_name"] = json!("search_tools");
        e.apply("prompt.tool.started", &tool);
        assert!(e.tool.is_none());
        tool["tool_name"] = json!("inspect_scene");
        e.apply("prompt.tool.started", &tool);
        assert_eq!(e.tool.as_ref().unwrap().1, Phase::Mcp);
        tool["status"] = json!("done");
        tool["tool_id"] = json!("other");
        e.apply("prompt.tool.completed", &tool);
        assert!(!e.returned);
        tool["tool_id"] = json!("t");
        e.apply("prompt.tool.completed", &tool);
        assert!(e.returned);
    }
}
