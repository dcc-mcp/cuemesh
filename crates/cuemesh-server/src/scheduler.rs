//! Scheduler health is an observation of completed store operations, not an
//! assertion about availability based on the existence of a background task.
use super::*;

const LEASE_SECONDS: i64 = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
enum Fault {
    #[serde(rename = "recovery_failed")]
    Recovery,
    #[serde(rename = "claim_failed")]
    Claim,
    #[serde(rename = "schedule_dispatch_failed")]
    ScheduleDispatch,
}

#[derive(Default)]
pub(super) struct Health {
    last_tick: Option<String>,
    last_error_code: Option<Fault>,
}

impl Health {
    fn status(&self) -> &'static str {
        if self.last_error_code.is_some() {
            "degraded"
        } else if self.last_tick.is_some() {
            "running"
        } else {
            "starting"
        }
    }

    /// Return whether this is a transition worth logging (once per fault or
    /// restoration, not every 500 ms). Never receive raw database error text.
    fn observe(&mut self, tick: String, fault: Option<Fault>) -> bool {
        let changed = self.last_error_code != fault;
        self.last_tick = Some(tick);
        self.last_error_code = fault;
        changed
    }
}

pub(super) async fn get(State(state): State<AppState>) -> Json<Value> {
    let health = state.scheduler_health.lock().await;
    Json(json!({
        "product": "CueMesh", "status": health.status(), "mode": state.mode,
        "instance_id": state.instance_id, "last_tick": health.last_tick,
        "last_error_code": health.last_error_code, "recovery": "reclaim_expired_task_leases",
        "worker_model": "lease-per-instance", "task_lineage": ["source", "thread_id", "worker_id", "execution_dir"],
        "lease": state.store.database_backend(), "lease_seconds": LEASE_SECONDS
    }))
}

pub(super) fn start(state: &AppState) {
    let state = state.clone();
    tokio::spawn(async move {
        let mut recovered = false;
        loop {
            let tick = now();
            if !recovered {
                recovered = state.store.recover_running_tasks(&tick).await.is_ok();
            }
            let (fault, task) = if recovered {
                // A bot schedule failure should be visible but must not starve
                // independent queued work. A failed claim takes precedence.
                let schedule_fault = bots::dispatch_due(&state, Utc::now().timestamp())
                    .await
                    .err()
                    .map(|_| Fault::ScheduleDispatch);
                match state
                    .store
                    .claim_next_task(
                        &tick,
                        &timestamp_after_seconds(LEASE_SECONDS),
                        &state.instance_id,
                    )
                    .await
                {
                    Ok(task) => (schedule_fault, task),
                    Err(_) => (Some(Fault::Claim), None),
                }
            } else {
                (Some(Fault::Recovery), None)
            };
            if state.scheduler_health.lock().await.observe(tick, fault) {
                match fault {
                    Some(code) => eprintln!("CueMesh scheduler degraded: {code:?}"),
                    None => eprintln!("CueMesh scheduler recovered"),
                }
            }
            if let Some(task) = task {
                execute_task(&state, task).await;
            }
            tokio::select! {
                _ = state.scheduler_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_startup_failures_transitions_and_verified_recovery() {
        let mut health = Health::default();
        assert_eq!(health.status(), "starting");
        assert!(health.last_tick.is_none() && health.last_error_code.is_none());
        for (at, fault, status, changed) in [
            ("t1", Some(Fault::Recovery), "degraded", true),
            ("t2", Some(Fault::Recovery), "degraded", false),
            ("t3", Some(Fault::Claim), "degraded", true),
            ("t4", None, "running", true),
            ("t5", None, "running", false),
            ("t6", Some(Fault::ScheduleDispatch), "degraded", true),
            ("t7", None, "running", true),
        ] {
            assert_eq!(health.observe(at.into(), fault), changed);
            assert_eq!(health.status(), status);
            assert_eq!(health.last_tick.as_deref(), Some(at));
            assert_eq!(health.last_error_code, fault);
        }
        assert_eq!(json!(Fault::Claim), "claim_failed");
        assert_eq!(json!(Fault::Recovery), "recovery_failed");
        assert_eq!(json!(Fault::ScheduleDispatch), "schedule_dispatch_failed");
    }
}
