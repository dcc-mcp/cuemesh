//! Scheduler health is an observation of completed store operations, not an
//! assertion about availability based on the existence of a background task.
use super::*;

const LEASE_SECONDS: i64 = 120;

/// Independent queued tasks may run in parallel lanes; a lane keeps its permit
/// for the whole task so a completed lane wakes the loop for the next claim.
const MAX_CONCURRENT_LANES: usize = 6;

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

pub(super) fn start(
    state: &AppState,
    mut stopping: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let state = state.clone();
    let lanes = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LANES));
    tokio::spawn(async move {
        let mut recovered = false;
        let mut active_lanes: Vec<tokio::task::AbortHandle> = Vec::new();
        loop {
            active_lanes.retain(|handle| !handle.is_finished());
            if *stopping.borrow() {
                break;
            }
            let tick = now();
            if !recovered {
                recovered = state.store.recover_running_tasks(&tick).await.is_ok();
            }
            let mut fault = None;
            if recovered {
                // A bot schedule failure should be visible but must not starve
                // independent queued work. A failed claim takes precedence.
                if bots::dispatch_due(&state, Utc::now().timestamp())
                    .await
                    .is_err()
                {
                    fault = Some(Fault::ScheduleDispatch);
                }
                personal::tick_scheduler(&state).await;
                // Every active isolated account gets its own claim loop, bot
                // dispatch, personal tick and lane quota inside its own scoped
                // AppState, so schedules never cross account boundaries and one
                // noisy account cannot starve the others.
                let mut scoped_states = vec![state.clone()];
                for account_id in state.accounts.active_account_ids() {
                    if *stopping.borrow() {
                        break;
                    }
                    match state.for_account_id(&account_id).await {
                        Ok(acct_state) => {
                            let _ = acct_state.store.recover_running_tasks(&tick).await;
                            if bots::dispatch_due(&acct_state, Utc::now().timestamp())
                                .await
                                .is_err()
                            {
                                fault = Some(Fault::ScheduleDispatch);
                            }
                            personal::tick_scheduler_for(&acct_state).await;
                            scoped_states.push(acct_state);
                        }
                        Err(_) => {
                            fault = Some(Fault::Recovery);
                        }
                    }
                }
                for scoped in scoped_states {
                    if *stopping.borrow() {
                        break;
                    }
                    let account_lanes = scoped.lanes.clone();
                    while !*stopping.borrow()
                        && lanes.available_permits() > 0
                        && account_lanes.available_permits() > 0
                    {
                        // Each claim carries its own deadline: a claim that waited on
                        // a database lock must not shorten the next run's lease.
                        let lease_until = timestamp_after_seconds(LEASE_SECONDS);
                        let task = match scoped
                            .store
                            // The claim's own clock, not the tick's: schedule dispatch and
                            // earlier claims can run past a goal deadline in between.
                            .claim_next_task(&now(), &lease_until, &scoped.instance_id)
                            .await
                        {
                            Ok(task) => task,
                            Err(_) => {
                                fault = Some(Fault::Claim);
                                None
                            }
                        };
                        let Some(task) = task else { break };
                        // Both permits are released only when the lane finishes, so
                        // the loop stops claiming once the host or the account quota
                        // is saturated.
                        let Ok(permit) = lanes.clone().try_acquire_owned() else {
                            break;
                        };
                        let Ok(account_permit) = account_lanes.clone().try_acquire_owned() else {
                            break;
                        };
                        let lane_state = scoped.clone();
                        let lane = tokio::spawn(async move {
                            let _permit = permit;
                            let _account_permit = account_permit;
                            execute_task(&lane_state, task).await;
                            lane_state.scheduler_notify.notify_one();
                        });
                        active_lanes.push(lane.abort_handle());
                    }
                }
            } else {
                fault = Some(Fault::Recovery);
            }
            if state.scheduler_health.lock().await.observe(tick, fault) {
                match fault {
                    Some(code) => eprintln!("CueMesh scheduler degraded: {code:?}"),
                    None => eprintln!("CueMesh scheduler recovered"),
                }
            }
            if *stopping.borrow() {
                break;
            }
            tokio::select! {
                _ = stopping.changed() => {
                    if *stopping.borrow() {
                        break;
                    }
                }
                _ = state.scheduler_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
        // Abort all in-flight lane tasks so every running `AcpProcess` / `ContainedChild`
        // drops immediately and tears down its OS process tree on server shutdown.
        for handle in active_lanes {
            handle.abort();
        }
    })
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
