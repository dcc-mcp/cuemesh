//! Scheduler health is an observation of completed store operations, not an
//! assertion about availability based on the existence of a background task.
use super::*;

const LEASE_SECONDS: i64 = 120;

/// Independent queued tasks may run in parallel lanes; a lane keeps its permit
/// for the whole task so a completed lane wakes the loop for the next claim.
const MAX_CONCURRENT_LANES: usize = 6;
const CAPACITY_REASON: &str = cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY;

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
    waiting_for_runtime_capacity: Vec<String>,
}

/// Hot-reloadable per-runtime concurrency caps, keyed by agent/runtime id.
#[derive(Clone, Default)]
pub(super) struct RuntimeLimits(Arc<std::sync::Mutex<HashMap<String, usize>>>);

impl RuntimeLimits {
    fn replace(&self, limits: HashMap<String, usize>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = limits;
    }

    fn configured(&self) -> HashMap<String, usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// Active runtime/agent concurrency usage held by spawned lanes.
#[derive(Default, Clone)]
pub(super) struct RuntimeUsage(Arc<std::sync::Mutex<HashMap<String, usize>>>);

impl RuntimeUsage {
    fn decrement(&self, key: &str) {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = guard.get_mut(key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.remove(key);
            }
        }
    }

    fn snapshot(&self) -> HashMap<String, usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

pub(super) struct RuntimePermit {
    keys: Vec<String>,
    usage: RuntimeUsage,
}

impl RuntimePermit {
    /// All-or-nothing permit acquisition across the runtime and agent keys.
    fn try_acquire(
        keys: &[String],
        limits: &HashMap<String, usize>,
        usage: &RuntimeUsage,
    ) -> Option<Self> {
        let mut guard = usage.0.lock().unwrap_or_else(|e| e.into_inner());
        for key in keys {
            if let Some(limit) = limits.get(key) {
                if guard.get(key).copied().unwrap_or(0) >= *limit {
                    return None;
                }
            }
        }
        for key in keys {
            if limits.contains_key(key) {
                *guard.entry(key.clone()).or_insert(0) += 1;
            }
        }
        Some(Self {
            keys: keys.to_vec(),
            usage: usage.clone(),
        })
    }
}

impl Drop for RuntimePermit {
    fn drop(&mut self) {
        for key in &self.keys {
            self.usage.decrement(key);
        }
    }
}

/// Validate operator-supplied concurrency overrides before writing settings.
pub(super) fn validate_concurrency_settings(value: &Value) -> Result<(), &'static str> {
    let Some(overrides) = value.as_object() else {
        return Err("scheduler concurrency settings must be an object");
    };
    for (runtime, limit) in overrides {
        if runtime.is_empty() || runtime.len() > 128 {
            return Err("runtime names must be 1..=128 characters");
        }
        match limit.as_u64() {
            Some(limit) if limit > 0 && usize::try_from(limit).is_ok() => {}
            _ => return Err("max_concurrent_runs must be a positive integer"),
        }
    }
    Ok(())
}

/// Compose effective concurrency caps from the directory (manifests, custom
/// runtimes, agent settings) and global preferences overrides.
pub(super) async fn configured_limits(state: &AppState) -> HashMap<String, usize> {
    let mut limits = HashMap::new();
    let directory = custom_agents::directory(state)
        .await
        .unwrap_or_else(|_| std::borrow::Cow::Borrowed(&state.directory));
    let agent_keys: Vec<String> = directory
        .team()
        .agents
        .iter()
        .map(|agent| agent.id.clone())
        .collect();
    let agent_settings = state
        .store
        .settings_many(
            &agent_keys
                .iter()
                .map(|id| format!("agent:{id}"))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap_or_default();
    for (agent, settings) in directory.team().agents.iter().zip(agent_settings) {
        let mut limit = agent.max_concurrent_runs;
        if let Some(value) = settings
            .get("max_concurrent_runs")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0)
        {
            limit = Some(value);
        }
        if let Some(limit) = limit {
            limits.insert(agent.id.clone(), limit);
        }
    }
    if let Ok((_, settings)) = state.store.settings("preferences").await {
        if let Some(overrides) = settings
            .get("scheduler_concurrency")
            .and_then(Value::as_object)
        {
            for (key, value) in overrides {
                if let Some(limit) = value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .filter(|value| *value > 0)
                {
                    limits.insert(key.clone(), limit);
                }
            }
        }
    }
    limits
}

/// Required permit keys for a task: its agent/runtime id, plus an explicit
/// `runtime` from task context when that runtime also declares a limit.
fn permit_keys(task: &TaskRecord, limits: &HashMap<String, usize>) -> Vec<String> {
    let mut keys = vec![task.agent_id.clone()];
    if let Some(runtime) = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get("runtime"))
        .or_else(|| {
            task.context
                .as_ref()
                .and_then(|ctx| ctx.get("attrs"))
                .and_then(|attrs| attrs.get("runtime"))
        })
        .and_then(Value::as_str)
        .filter(|runtime| !runtime.is_empty() && limits.contains_key(*runtime))
    {
        if !keys.iter().any(|key| key == runtime) {
            keys.push(runtime.to_owned());
        }
    }
    keys
}

struct ClaimOutcome {
    task: Option<TaskRecord>,
    /// Id of the queue-head task skipped for capacity on this claim pass.
    skipped_head_id: Option<String>,
}

/// Claim the oldest eligible task that can acquire its runtime permits. Skipped
/// tasks are excluded for this pass only, so later eligible tasks still dispatch;
/// the queue head's `waiting_reason` is persisted so clients can see why it waits.
async fn claim_with_capacity(
    state: &AppState,
    scoped: &AppState,
    limits: &HashMap<String, usize>,
    usage: &RuntimeUsage,
    lease_until: &str,
    exclude_task_ids: &[String],
) -> Result<ClaimOutcome, PersistError> {
    let mut excluded: Vec<String> = exclude_task_ids.to_vec();
    let mut head_waiting_id: Option<String> = None;
    loop {
        let claim = state
            .store
            .claim_next_task_excluding(&now(), lease_until, &scoped.instance_id, &excluded)
            .await?;
        let Some(task) = claim else {
            break;
        };
        let keys = permit_keys(&task, limits);
        if RuntimePermit::try_acquire(&keys, limits, usage).is_some() {
            if let Some(id) = &head_waiting_id {
                let _ = state
                    .store
                    .set_task_waiting_reason(id, Some(CAPACITY_REASON))
                    .await;
            }
            return Ok(ClaimOutcome {
                task: Some(task),
                skipped_head_id: head_waiting_id,
            });
        }
        if head_waiting_id.is_none() {
            head_waiting_id = Some(task.id.clone());
        }
        let _ = state
            .store
            .set_task_waiting_reason(&task.id, Some(CAPACITY_REASON))
            .await;
        for key in &keys {
            if limits.contains_key(key) && !excluded.contains(key) {
                excluded.push(key.clone());
            }
        }
    }
    Ok(ClaimOutcome {
        task: None,
        skipped_head_id: head_waiting_id,
    })
}

impl Health {
    /// Refresh hot-reloadable runtime limits without interrupting active lanes.
    pub(super) async fn configure(state: &AppState) {
        state.runtime_limits.replace(configured_limits(state).await);
        state.scheduler_notify.notify_one();
    }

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
    fn observe(&mut self, tick: String, fault: Option<Fault>, waiting: Vec<String>) -> bool {
        let changed = self.last_error_code != fault;
        self.last_tick = Some(tick);
        self.last_error_code = fault;
        self.waiting_for_runtime_capacity = waiting;
        changed
    }
}

pub(super) async fn get(State(state): State<AppState>) -> Json<Value> {
    let health = state.scheduler_health.lock().await;
    let limits = state.runtime_limits.configured();
    let usage = state.runtime_usage.snapshot();
    let runtimes = limits
        .keys()
        .map(|runtime| {
            json!({
                "runtime": runtime,
                "limit": limits[runtime],
                "active": usage.get(runtime).copied().unwrap_or(0),
            })
        })
        .collect::<Vec<_>>();
    Json(json!({
        "product": "CueMesh", "status": health.status(), "mode": state.mode,
        "instance_id": state.instance_id, "last_tick": health.last_tick,
        "last_error_code": health.last_error_code, "recovery": "reclaim_expired_task_leases",
        "worker_model": "lease-per-instance", "task_lineage": ["source", "thread_id", "worker_id", "execution_dir"],
        "lease": state.store.database_backend(), "lease_seconds": LEASE_SECONDS,
        "waiting_reason": CAPACITY_REASON,
        "waiting_for_runtime_capacity": health.waiting_for_runtime_capacity,
        "runtime_capacity": runtimes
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
        Health::configure(&state).await;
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
            let mut waiting_ids: Vec<String> = Vec::new();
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
                        let _ =
                            worktree_reclaim::record_deferral(&state, &task_id, outcome, reason)
                                .await;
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
                                    let _ = worktree_reclaim::record_deferral(
                                        &acct_state,
                                        &task_id,
                                        outcome,
                                        reason,
                                    )
                                    .await;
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
                        let Ok(claim) = state.scheduler_gate.clone().try_read_owned() else {
                            break;
                        };
                        // Each claim carries its own deadline: a claim that waited on
                        // a database lock must not shorten the next run's lease.
                        let lease_until = timestamp_after_seconds(LEASE_SECONDS);
                        let limits = state.runtime_limits.configured();
                        let outcome = match claim_with_capacity(
                            &state,
                            &scoped,
                            &limits,
                            &state.runtime_usage,
                            &lease_until,
                            &[],
                        )
                        .await
                        {
                            Ok(outcome) => outcome,
                            Err(_) => {
                                fault = Some(Fault::Claim);
                                break;
                            }
                        };
                        let Some(task) = outcome.task else {
                            if let Some(id) = outcome.skipped_head_id {
                                waiting_ids.push(id);
                            }
                            break;
                        };
                        // Lane permits and the runtime permit are released only when
                        // the lane finishes, so the loop stops claiming once the host,
                        // account quota or runtime cap is saturated.
                        let Ok(permit) = lanes.clone().try_acquire_owned() else {
                            break;
                        };
                        let Ok(account_permit) = account_lanes.clone().try_acquire_owned() else {
                            break;
                        };
                        let Some(runtime_permit) = RuntimePermit::try_acquire(
                            &permit_keys(&task, &limits),
                            &limits,
                            &state.runtime_usage,
                        ) else {
                            break;
                        };
                        let lane_state = scoped.clone();
                        let lane = tokio::spawn(async move {
                            let _claim = claim;
                            let _permit = permit;
                            let _account_permit = account_permit;
                            let _runtime_permit = runtime_permit;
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
            if state
                .scheduler_health
                .lock()
                .await
                .observe(tick, fault, waiting_ids)
            {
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
            assert_eq!(health.observe(at.into(), fault, Vec::new()), changed);
            assert_eq!(health.status(), status);
            assert_eq!(health.last_tick.as_deref(), Some(at));
            assert_eq!(health.last_error_code, fault);
        }
        assert_eq!(json!(Fault::Claim), "claim_failed");
        assert_eq!(json!(Fault::Recovery), "recovery_failed");
        assert_eq!(json!(Fault::ScheduleDispatch), "schedule_dispatch_failed");
    }

    #[test]
    fn runtime_permits_enforce_limits_and_release_on_drop() {
        let limits = HashMap::from([("slow".to_owned(), 1), ("agent".to_owned(), 2)]);
        let usage = RuntimeUsage::default();
        let keys = vec!["slow".to_owned(), "agent".to_owned()];
        let first = RuntimePermit::try_acquire(&keys, &limits, &usage).unwrap();
        assert!(RuntimePermit::try_acquire(&keys, &limits, &usage).is_none());
        assert!(RuntimePermit::try_acquire(&["agent".to_owned()], &limits, &usage).is_some());
        drop(first);
        assert!(RuntimePermit::try_acquire(&keys, &limits, &usage).is_some());
    }

    #[test]
    fn validates_concurrency_settings() {
        assert!(validate_concurrency_settings(&json!({"claude": 2})).is_ok());
        assert!(validate_concurrency_settings(&json!({"claude": 0})).is_err());
        assert!(validate_concurrency_settings(&json!([])).is_err());
    }

    #[tokio::test]
    async fn capacity_limit_skips_saturated_runtime_and_dispatches_others() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: capacity\nagents:\n  - id: slow\n    type: claude\n    max_concurrent_runs: 1\n  - id: fast\n    type: claude\n",
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();
        Health::configure(&state).await;
        assert_eq!(state.runtime_limits.configured().get("slow"), Some(&1));
        assert_eq!(state.runtime_limits.configured().get("fast"), None);

        let at = "2026-01-01T00:00:00Z";
        let until = "2026-01-01T00:01:00Z";
        for (id, agent) in [("first", "slow"), ("second", "fast"), ("third", "slow")] {
            let task: TaskRecord = serde_json::from_value(json!({
                "id": id, "agent_id": agent, "kind": "prompt", "source": "api",
                "prompt": "work", "status": "queued", "attempts": 0, "max_attempts": 1,
                "run_after": at, "created_at": at, "updated_at": at
            }))
            .unwrap();
            store.enqueue_task(&task, None).await.unwrap();
        }
        let limits = state.runtime_limits.configured();
        let held =
            RuntimePermit::try_acquire(&["slow".into()], &limits, &state.runtime_usage).unwrap();
        let outcome = claim_with_capacity(&state, &state, &limits, &state.runtime_usage, until, &[])
            .await
            .unwrap();
        let second = outcome.task.unwrap();
        assert_eq!(second.id, "second");
        assert_eq!(
            outcome.skipped_head_id.as_deref(),
            Some("first"),
            "the saturated queue head is reported"
        );
        assert_eq!(
            store
                .get_task("first")
                .await
                .unwrap()
                .unwrap()
                .waiting_reason
                .as_deref(),
            Some(CAPACITY_REASON)
        );
        // Release the first run's permit via completion, then verify that the
        // next task for the limited runtime is claimed and cleared of the reason.
        // Lease recovery of the busy first run frees the permit for the next
        // run on the same limited runtime.
        assert_eq!(store.recover_running_tasks(until).await.unwrap(), 1);
        drop(held);
        drop(second);
        let outcome = claim_with_capacity(&state, &state, &limits, &state.runtime_usage, until, &[])
            .await
            .unwrap();
        let claimed = outcome.task.unwrap();
        assert_eq!(claimed.id, "third");
        assert_eq!(claimed.waiting_reason, None);
        assert_eq!(claimed.status, "running");
    }
}
