use super::*;

#[derive(Default)]
struct Evidence {
    dispatched: bool,
    tool: Option<(String, String)>,
    returned: bool,
    failed: bool,
    completed: bool,
}
impl Evidence {
    fn record(&mut self, event: &Value, run: &str, allowed: &str, now: DateTime<Utc>) {
        let d = &event["data"];
        if d["run_id"] != run || d["attempt"] != 1 {
            return;
        }
        let id = d["tool_id"].as_str().unwrap_or("");
        match event["event_type"].as_str().unwrap_or("") {
            "prompt.started" if d["status"] == "running" => self.dispatched = true,
            "prompt.tool.started"
                if self.dispatched
                    && self.tool.is_none()
                    && d["tool_name"] == allowed
                    && d["tool_transport"] == "mcp"
                    && d["status"] == "running"
                    && !id.is_empty()
                    && matches!(d["kind"].as_str(), Some("mcp" | "cua"))
                    && timestamp(&event["created_at"])
                        .is_ok_and(|t| (0..5000).contains(&(now - t).num_milliseconds())) =>
            {
                self.tool = Some((id.into(), d["kind"].as_str().unwrap().into()));
            }
            "prompt.tool.completed" | "prompt.tool.failed"
                if self.tool.as_ref().is_some_and(|(tid, _)| tid == id) =>
            {
                self.failed |= d["status"] != "done" || event["event_type"] == "prompt.tool.failed";
                self.returned = true;
            }
            "prompt.completed" => {
                self.completed = d["status"] == "completed" && d["needs_reconciliation"] != true
            }
            "prompt.failed" | "prompt.cancelled" => self.failed = true,
            _ => {}
        }
    }

    fn succeeded(&self) -> bool {
        self.dispatched && self.tool.is_some() && self.returned && !self.failed && self.completed
    }
}

pub struct Job {
    pub session: String,
    pub key: String,
    pub closed: bool,
    cursor: i64,
    evidence: Evidence,
    pulse: Option<Instant>,
    retire: Option<Instant>,
}

impl Job {
    pub fn new(session: &str) -> Self {
        Self {
            session: session.into(),
            key: format!("cm-{}", uuid::Uuid::new_v4().simple()),
            closed: false,
            cursor: -1,
            evidence: Evidence::default(),
            pulse: None,
            retire: None,
        }
    }
    pub fn visible(&self) -> bool {
        self.pulse.is_some() && !self.closed
    }

    // Once the child has a verified outcome the parent may already be moving
    // on to another turn. Finish displaying it without consulting old runs.
    pub(super) async fn retiring(&mut self, ipc: &mut Buddy) -> Result<bool> {
        let Some(deadline) = self.retire else {
            return Ok(false);
        };
        if Instant::now() >= deadline {
            self.end(ipc).await?;
        }
        Ok(true)
    }

    pub(super) async fn end(&mut self, ipc: &mut Buddy) -> Result<()> {
        if self.visible() {
            ipc.emit(&self.key, "end", "").await?
        }
        self.closed = true;
        Ok(())
    }

    async fn collect(&mut self, api: &Api, id: &str, allowed: &str) -> Result<()> {
        for _ in 0..8 {
            let page = api
                .get(&format!(
                    "sessions/{}/events.json?after={}",
                    self.session, self.cursor
                ))
                .await?;
            if page["session_id"] != self.session {
                return Err("event scope mismatch");
            }
            let events = page["events"].as_array().ok_or("missing events")?;
            if events.is_empty() {
                return Ok(());
            }
            for event in events {
                if event["session_id"] != self.session {
                    return Err("event scope mismatch");
                }
                let seq = event["seq"].as_i64().ok_or("missing sequence")?;
                if seq > self.cursor {
                    self.cursor = seq;
                    self.evidence.record(event, id, allowed, Utc::now());
                }
            }
        }
        Err("event backlog exceeded")
    }

    pub async fn step(
        &mut self,
        api: &Api,
        ipc: &mut Buddy,
        id: &str,
        allowed: &str,
        link: &Value,
        member: &Value,
    ) -> Result<()> {
        let status = link["status"].as_str().ok_or("unknown state")?;
        if !matches!(status, "running" | "completed" | "failed")
            || !member["pending_approvals"]
                .as_array()
                .is_some_and(Vec::is_empty)
        {
            return self.end(ipc).await;
        }
        self.collect(api, id, allowed).await?;
        if status != "running" {
            if !self.visible() {
                return self.end(ipc).await;
            }
            let outcome =
                if status == "failed" || member["status"] == "failed" || self.evidence.failed {
                    "failed"
                } else if member["status"] == "completed" && self.evidence.succeeded() {
                    "done"
                } else {
                    return self.end(ipc).await;
                };
            ipc.emit(&self.key, outcome, "").await?;
            let display_ms = if outcome == "done" { 3600 } else { 1500 };
            self.retire = Some(Instant::now() + Duration::from_millis(display_ms));
            return Ok(());
        }
        let Some((_, kind)) = &self.evidence.tool else {
            return Ok(());
        };
        if member["status"] != "running" || self.evidence.failed || self.evidence.completed {
            return Ok(());
        }
        if self
            .pulse
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(5))
        {
            let run = api.get(&format!("runs/{id}")).await?;
            if run["id"] != id
                || run["source"] != "subagent"
                || run["agent_id"] != member["agent_id"]
                || run["attempts"] != 1
                || run["session_id"] != self.session
            {
                return Err("child identity changed");
            }
            if run["status"] != "running" {
                // Its terminal event and managed outcome arrive on the next poll.
                return Ok(());
            }
            if !active(&run) {
                return self.end(ipc).await;
            }
            if !self.visible() {
                ipc.emit(&self.key, "start", "").await?
            }
            ipc.emit(&self.key, "busy", kind).await?;
            self.pulse = Some(Instant::now());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fresh_dispatched_matching_work_and_verified_return() {
        let now = Utc::now();
        let mut e = Evidence::default();
        let mut start = json!({"event_type":"prompt.tool.started","created_at":now.to_rfc3339(),
            "data":{"run_id":"child","attempt":1,"tool_id":"x","tool_name":"inspect_scene",
            "kind":"mcp","tool_transport":"mcp","status":"running"}});
        e.record(&start, "child", "inspect_scene", now);
        assert!(e.tool.is_none());
        e.record(&json!({"event_type":"prompt.started","data":{"run_id":"child","attempt":1,"status":"running"}}),"child","inspect_scene",now);
        e.record(&start, "other", "inspect_scene", now);
        e.record(&start, "child", "other", now);
        e.record(
            &start,
            "child",
            "inspect_scene",
            now + chrono::Duration::seconds(6),
        );
        start["data"]["kind"] = json!("webSearch");
        e.record(&start, "child", "inspect_scene", now);
        assert!(e.tool.is_none());
        start["data"]["kind"] = json!("cua");
        e.record(&start, "child", "inspect_scene", now);
        e.record(&start, "child", "inspect_scene", now);
        assert_eq!(e.tool.as_ref().unwrap().1, "cua");
        e.record(&json!({"event_type":"prompt.completed","data":{"run_id":"child","attempt":1,"status":"completed"}}),"child","inspect_scene",now);
        assert!(!e.succeeded());
        let mut end = json!({"event_type":"prompt.tool.completed","data":{"run_id":"child","attempt":1,"tool_id":"x","status":"done"}});
        e.record(&end, "child", "inspect_scene", now);
        assert!(e.succeeded());
        end["data"]["status"] = json!("failed");
        e.record(&end, "child", "inspect_scene", now);
        assert!(!e.succeeded());
    }
}
