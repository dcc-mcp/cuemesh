use super::*;
use chrono::Utc;

/// Only a bound host can attest its selection. No paths, tools, endpoints or
/// scene state from chat text or history participate in target resolution.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    instance: String,
    pid: u32,
    scene: String,
    selection: Vec<String>,
    captured_at_ms: i64,
}

impl Execution<'_> {
    pub(super) async fn live(&self, snapshot: Option<Snapshot>) -> Result<Value, ServerError> {
        let target = self.binding.target.as_ref().ok_or(ServerError::Forbidden)?;
        if let Some(s) = &snapshot {
            if !target.scene
                || self.binding.surface != Surface::Dcc
                || s.instance != target.instance
                || s.pid != target.pid
            {
                return Err(ServerError::Forbidden);
            }
            if s.selection.len() > 64 || !valid(&s.scene) || !s.selection.iter().all(|n| valid(n)) {
                return Err(bad());
            }
        }
        let attempt = self.binding.attempt(
            self.state,
            self.session,
            self.run,
            "dcc.instances",
            &target.instance,
        )?;
        let list = timeout(
            Duration::from_secs(4),
            self.state.dcc_mcp_adapter.live_instances(),
        )
        .await;
        let Ok(Ok(instances)) = list else {
            attempt.finish(false).await;
            return Err(unavailable());
        };
        let mut candidates = instances
            .iter()
            .filter(|v| v["instance_id"] == target.instance);
        let value = candidates.next().filter(|v| {
            let pid = v["host_pid"]
                .as_u64()
                .or_else(|| v.pointer("/lifecycle/host_pid").and_then(Value::as_u64))
                .or_else(|| v["pid"].as_u64());
            let local = v["host"].as_str().is_some_and(|h| {
                h == "localhost"
                    || h.parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
            local
                && pid == Some(target.pid as u64)
                && v["dcc_type"] == target.host
                && candidates.next().is_none()
        });
        attempt.finish(value.is_some()).await;
        let v = value.ok_or_else(|| ServerError::Conflict("no unique live host".into()))?;
        let mut result = json!({"host":target.host,"status":"available"});
        if let Some(s) = snapshot {
            let scene = v["scene"].as_str().filter(|n| !n.is_empty()).or_else(|| {
                match v["documents"].as_array()?.as_slice() {
                    [file] => file.as_str()?.rsplit(['/', '\\']).next(),
                    _ => None,
                }
            });
            let elapsed = Utc::now()
                .timestamp_millis()
                .saturating_sub(s.captured_at_ms);
            if !(0..=15_000).contains(&elapsed) || scene != Some(s.scene.as_str()) {
                return Err(ServerError::Conflict("stale scene or snapshot".into()));
            }
            result["scene"] = json!(s.scene);
            result["selection"] = json!(s.selection);
        }
        Ok(result)
    }
}
