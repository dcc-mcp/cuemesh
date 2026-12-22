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

pub(super) struct SchedulerHandle {
    task: tokio::task::JoinHandle<()>,
    active_lanes: Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>,
}

impl SchedulerHandle {
    /// Stop the scheduler loop and deterministically abort every spawned lane task even if
    /// the loop itself had to be aborted on timeout.
    pub(super) async fn shutdown(self) {
        let mut task = self.task;
        if tokio::time::timeout(Duration::from_millis(1500), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = tokio::time::timeout(Duration::from_millis(200), task).await;
        }
        let lanes = {
            let mut guard = self.active_lanes.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in lanes {
            handle.abort();
        }
    }
}

pub(super) fn start(
    state: &AppState,
    mut stopping: tokio::sync::watch::Receiver<bool>,
) -> SchedulerHandle {
    let state = state.clone();
    let lanes = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LANES));
    let active_lanes: Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let lanes_for_task = active_lanes.clone();
    let task = tokio::spawn(async move {
        let mut recovered = false;
        loop {
            {
                let mut guard = lanes_for_task.lock().unwrap_or_else(|e| e.into_inner());
                guard.retain(|handle| !handle.is_finished());
            }
            if *stopping.borrow() {
                break;
            }
            let tick = now();
            if !recovered {
                recovered = state.store.recover_running_tasks(&tick).await.is_ok();
            }
            let mut fault = None;
            if recovered {
                // Reclaim stopped, delivered task worktrees before admitting new
                // lanes. Deferrals are persisted on the task and status registry
                // so the reason stays visible without blocking scheduling.
                if let Ok(results) = worktree_reclaim::reclaim_ready(&state).await {
                    for (task_id, decision) in results {
                        let (outcome, reason) = match &decision {
                            worktree_reclaim::ReclaimDecision::Removed => ("removed", None),
                            worktree_reclaim::ReclaimDecision::Deferred(reason) => {
                                ("deferred", Some(reason.as_str()))
                            }
                        };
                        if let Ok(Some(task)) = state.store.get_task(&task_id).await {
                            let _ = worktree_reclaim::record_deferral(
                                &state,
                                &task,
                                outcome,
                                reason,
                            )
                            .await;
                        }
                    }
                }
                // A bot schedule failure should be visible but must not starve
                // independent queued work. A failed claim takes precedence.
                let dispatch_res = tokio::select! {
                    _ = stopping.wait_for(|s| *s) => break,
                    res = bots::dispatch_due(&state, Utc::now().timestamp()) => res,
                };
                if dispatch_res.is_err() {
                    fault = Some(Fault::ScheduleDispatch);
                }
                tokio::select! {
                    _ = stopping.wait_for(|s| *s) => break,
                    _ = personal::tick_scheduler(&state) => {}
                }
                // Every active isolated account gets its own claim loop, bot
                // dispatch, personal tick and lane quota inside its own scoped
                // AppState, so schedules never cross account boundaries and one
                // noisy account cannot starve the others.
                let mut scoped_states = vec![state.clone()];
                let mut stop_requested = false;
                for account_id in state.accounts.active_account_ids() {
                    if *stopping.borrow() {
                        stop_requested = true;
                        break;
                    }
                    let acct_res = tokio::select! {
                        _ = stopping.wait_for(|s| *s) => {
                            stop_requested = true;
                            break;
                        }
                        res = state.for_account_id(&account_id) => res,
                    };
                    match acct_res {
                        Ok(acct_state) => {
                            let _ = acct_state.store.recover_running_tasks(&tick).await;
                            let acct_dispatch = tokio::select! {
                                _ = stopping.wait_for(|s| *s) => {
                                    stop_requested = true;
                                    break;
                                }
                                res = bots::dispatch_due(&acct_state, Utc::now().timestamp()) => res,
                            };
                            if acct_dispatch.is_err() {
                                fault = Some(Fault::ScheduleDispatch);
                            }
                            tokio::select! {
                                _ = stopping.wait_for(|s| *s) => {
                                    stop_requested = true;
                                    break;
                                }
                                _ = personal::tick_scheduler_for(&acct_state) => {}
                            }
                            if let Ok(results) = worktree_reclaim::reclaim_ready(&acct_state).await
                            {
                                for (task_id, decision) in results {
                                    let (outcome, reason) = match &decision {
                                        worktree_reclaim::ReclaimDecision::Removed => {
                                            ("removed", None)
                                        }
                                        worktree_reclaim::ReclaimDecision::Deferred(reason) => {
                                            ("deferred", Some(reason.as_str()))
                                        }
                                    };
                                    if let Ok(Some(task)) = acct_state.store.get_task(&task_id).await
                                    {
                                        let _ = worktree_reclaim::record_deferral(
                                            &acct_state,
                                            &task,
                                            outcome,
                                            reason,
                                        )
                                        .await;
                                    }
                                }
                            }
                            scoped_states.push(acct_state);
                        }
                        Err(_) => {
                            fault = Some(Fault::Recovery);
                        }
                    }
                }
                if stop_requested {
                    break;
                }
                for scoped in scoped_states {
                    if *stopping.borrow() {
                        break;
                    }
                    if handoff::dispatch_pending(&scoped).await.is_err() {
                        fault = Some(Fault::ScheduleDispatch);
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
                        lanes_for_task
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(lane.abort_handle());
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
                _ = stopping.wait_for(|s| *s) => break,
                _ = state.scheduler_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
        // Abort all in-flight lane tasks so every running `AcpProcess` / `ContainedChild`
        // drops immediately and tears down its OS process tree on server shutdown.
        let remaining = {
            let mut guard = lanes_for_task.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in remaining {
            handle.abort();
        }
    });
    SchedulerHandle { task, active_lanes }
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
