//! Scheduler health is an observation of completed store operations, not an
//! assertion about availability based on the existence of a background task.
use super::*;

const LEASE_SECONDS: i64 = 120;

/// Independent queued tasks may run in parallel lanes; a lane keeps its permit
/// for the whole task so a completed lane wakes the loop for the next claim.
pub(super) const MAX_CONCURRENT_LANES: usize = 6;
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
}

/// Hot-reloadable per-runtime concurrency caps, keyed by agent/runtime id.
#[derive(Clone, Default)]
pub(crate) struct RuntimeLimits(Arc<std::sync::Mutex<Option<HashMap<String, usize>>>>);

impl RuntimeLimits {
    fn replace(&self, limits: HashMap<String, usize>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(limits);
    }

    fn configured(&self) -> Option<HashMap<String, usize>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// Active runtime/agent concurrency usage held by spawned lanes.
#[derive(Default, Clone)]
pub(crate) struct RuntimeUsage {
    counts: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    claim_lock: Arc<tokio::sync::Mutex<()>>,
}

impl RuntimeUsage {
    /// Serialize in-process task claims against admission steps that must finish
    /// local workspace writes before a newly queued task becomes claimable.
    pub(crate) async fn lock_claims(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.claim_lock.lock().await
    }

    fn decrement(&self, key: &str) {
        let mut guard = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = guard.get_mut(key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.remove(key);
            }
        }
    }

    fn snapshot(&self) -> HashMap<String, usize> {
        self.counts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn saturated_keys(&self, limits: &HashMap<String, usize>) -> Vec<String> {
        let guard = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        let mut keys: Vec<String> = limits
            .iter()
            .filter(|(key, limit)| guard.get(*key).copied().unwrap_or(0) >= **limit)
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        keys
    }
}

pub(super) struct RuntimePermit {
    keys: Vec<String>,
    usage: RuntimeUsage,
}

impl RuntimePermit {
    fn acquire(keys: Vec<String>, usage: &RuntimeUsage) -> Self {
        {
            let mut guard = usage.counts.lock().unwrap_or_else(|e| e.into_inner());
            for key in &keys {
                *guard.entry(key.clone()).or_insert(0) += 1;
            }
        }
        Self {
            keys,
            usage: usage.clone(),
        }
    }

    /// All-or-nothing permit acquisition across the runtime and agent keys.
    /// Every key on the task is tracked in `RuntimeUsage` so limits added on a
    /// hot reload immediately account for already-running lanes without drift.
    #[cfg(test)]
    fn try_acquire(
        keys: &[String],
        limits: &HashMap<String, usize>,
        usage: &RuntimeUsage,
    ) -> Option<Self> {
        let mut guard = usage.counts.lock().unwrap_or_else(|e| e.into_inner());
        for key in keys {
            if let Some(limit) = limits.get(key) {
                if guard.get(key).copied().unwrap_or(0) >= *limit {
                    return None;
                }
            }
        }
        for key in keys {
            *guard.entry(key.clone()).or_insert(0) += 1;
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
/// A `null` entry clears an existing per-runtime override.
pub(super) fn validate_concurrency_settings(value: &Value) -> Result<(), &'static str> {
    let Some(overrides) = value.as_object() else {
        return Err("scheduler concurrency settings must be an object");
    };
    for (runtime, limit) in overrides {
        if runtime.is_empty() || runtime.len() > 128 {
            return Err("runtime names must be 1..=128 characters");
        }
        if limit.is_null() {
            continue;
        }
        match limit.as_u64() {
            Some(limit) if limit > 0 && usize::try_from(limit).is_ok() => {}
            _ => return Err("max_concurrent_runs must be a positive integer"),
        }
    }
    Ok(())
}

/// Compose effective concurrency caps from the directory (reloaded Cuefiles,
/// custom runtimes, agent settings) and account-scoped preferences overrides.
pub(super) async fn configured_limits(state: &AppState) -> HashMap<String, usize> {
    let mut limits = HashMap::new();
    let directory = custom_agents::directory(state)
        .await
        .unwrap_or_else(|_| std::borrow::Cow::Borrowed(&state.directory));
    let mut manifest_limits: std::collections::BTreeMap<String, Option<usize>> = directory
        .team()
        .agents
        .iter()
        .map(|agent| (agent.id.clone(), agent.max_concurrent_runs))
        .collect();
    if let Some(ref root) = state.manifest_dir {
        let root = root.clone();
        if let Ok(Ok(reloaded)) =
            tokio::task::spawn_blocking(move || cuemesh_manifest::ManifestSet::load(&root)).await
        {
            for agent in &state.directory.team().agents {
                if !state.directory.set().manifests_for(&agent.id).is_empty() {
                    manifest_limits.insert(agent.id.clone(), None);
                }
            }
            for agent in &reloaded.team.agents {
                manifest_limits.insert(agent.id.clone(), agent.max_concurrent_runs);
            }
        }
    }
    let agent_keys: Vec<String> = manifest_limits.keys().cloned().collect();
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
    for ((agent_id, base_limit), settings) in manifest_limits.into_iter().zip(agent_settings) {
        let mut limit = base_limit;
        if let Some(value) = settings
            .get("max_concurrent_runs")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0)
        {
            limit = Some(value);
        }
        if let Some(limit) = limit {
            limits.insert(agent_id, limit);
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

pub(super) async fn effective_limits(state: &AppState) -> HashMap<String, usize> {
    if let Some(limits) = state.runtime_limits.configured() {
        return limits;
    }
    let limits = configured_limits(state).await;
    state.runtime_limits.replace(limits.clone());
    limits
}

/// All runtime/agent keys held by a running task: its `agent_id`, plus any
/// explicit `runtime` declared in `context` or `context.attrs`.
fn task_runtime_keys(task: &TaskRecord) -> Vec<String> {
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
        .filter(|runtime| !runtime.is_empty())
    {
        if !keys.iter().any(|key| key == runtime) {
            keys.push(runtime.to_owned());
        }
    }
    keys
}

struct ScheduledPermit {
    _runtime: RuntimePermit,
    subject: cuemesh_persist::quota::Subject,
}

/// Claim the next eligible task in `scoped.store` whose runtime and agent
/// keys still have available capacity, returning the claimed task paired with
/// its held `RuntimePermit`. Saturated tasks remain `queued`/`retry_wait` with
/// `waiting_reason = "waiting_for_runtime_capacity"`.
async fn claim_with_capacity(
    scoped: &AppState,
    claim_at: &str,
    lease_until: &str,
) -> Result<Option<(TaskRecord, ScheduledPermit)>, PersistError> {
    let _claim_guard = scoped.runtime_usage.claim_lock.lock().await;
    let limits = effective_limits(scoped).await;
    let saturated = scoped.runtime_usage.saturated_keys(&limits);
    let claim = scoped
        .store
        .claim_scheduled(
            claim_at,
            lease_until,
            &scoped.instance_id,
            &saturated,
            quotas::lane_limits(scoped),
        )
        .await?;
    let Some((task, subject)) = claim else {
        return Ok(None);
    };
    let permit = RuntimePermit::acquire(task_runtime_keys(&task), &scoped.runtime_usage);
    Ok(Some((
        task,
        ScheduledPermit {
            _runtime: permit,
            subject,
        },
    )))
}

/// Round-robin across eligible accounts and resume after the last *grant*,
/// even when just one global lane is released between ticks. Registry hash
/// order, empty ticks and accounts opening or closing cannot reset priority.
fn claim_order<'a>(
    scopes: &'a [AppState],
    last: Option<&str>,
) -> std::collections::VecDeque<&'a AppState> {
    let mut ordered: Vec<_> = scopes.iter().collect();
    ordered.sort_unstable_by_key(|scope| &scope.account_id);
    if let Some(last) = last {
        let next = ordered.partition_point(|scope| scope.account_id.as_str() <= last);
        ordered.rotate_left(next);
    }
    ordered.into()
}

impl Health {
    /// Refresh hot-reloadable runtime limits for `state`'s account scope
    /// without interrupting active lanes.
    pub(super) async fn configure(state: &AppState) {
        let limits = configured_limits(state).await;
        state.runtime_limits.replace(limits.clone());
        let saturated = state.runtime_usage.saturated_keys(&limits);
        let _ = state
            .store
            .sync_waiting_for_runtime_capacity(&now(), &saturated)
            .await;
        state.scheduler_notify.notify_one();
    }

    /// Refresh host Cuefile limits across the default scope and every active
    /// isolated account scope.
    pub(super) async fn configure_all(state: &AppState) {
        Self::configure(state).await;
        for account_id in state.accounts.active_account_ids() {
            if let Ok(scoped) = state.for_account_id(&account_id).await {
                Self::configure(&scoped).await;
            }
        }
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
    fn observe(&mut self, tick: String, fault: Option<Fault>) -> bool {
        let changed = self.last_error_code != fault;
        self.last_tick = Some(tick);
        self.last_error_code = fault;
        changed
    }
}

pub(super) async fn get(accounts::ScopedState(state): accounts::ScopedState) -> Json<Value> {
    let health = state.scheduler_health.lock().await;
    let status = health.status();
    let last_tick = health.last_tick.clone();
    let last_error_code = health.last_error_code;
    drop(health);

    let limits = effective_limits(&state).await;
    let usage = state.runtime_usage.snapshot();
    let mut runtime_names: Vec<String> = limits.keys().cloned().collect();
    runtime_names.sort();
    let runtimes = runtime_names
        .into_iter()
        .map(|runtime| {
            let limit = limits[&runtime];
            let active = usage.get(&runtime).copied().unwrap_or(0);
            json!({
                "runtime": runtime,
                "limit": limit,
                "active": active,
            })
        })
        .collect::<Vec<_>>();
    let waiting = state
        .store
        .waiting_for_runtime_capacity_ids()
        .await
        .unwrap_or_default();
    Json(json!({
        "product": "CueMesh", "status": status, "mode": state.mode,
        "instance_id": state.instance_id, "last_tick": last_tick,
        "last_error_code": last_error_code, "recovery": "reclaim_expired_task_leases",
        "worker_model": "lease-per-instance", "task_lineage": ["source", "thread_id", "worker_id", "execution_dir"],
        "lease": state.store.database_backend(), "lease_seconds": LEASE_SECONDS,
        "waiting_reason": CAPACITY_REASON,
        "lane_limits": quotas::lane_limits(&state).map(|limits| json!({
            "global": MAX_CONCURRENT_LANES, "tenant": limits.tenant, "user": limits.user
        })),
        "waiting_for_runtime_capacity": waiting,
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

async fn dispatch_available_lanes<F, Fut>(
    state: &AppState,
    scoped_states: &[AppState],
    lanes: &Arc<tokio::sync::Semaphore>,
    lanes_for_task: &Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>,
    last_grant: &mut Option<String>,
    stopping: &tokio::sync::watch::Receiver<bool>,
    run_task: F,
) -> (usize, Option<Fault>)
where
    F: Fn(AppState, TaskRecord) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let mut dispatched = 0usize;
    let mut fault = None;
    let mut remaining = lanes.available_permits();
    let mut ready = claim_order(scoped_states, last_grant.as_deref());
    while let Some(scoped) = ready.pop_front() {
        if *stopping.borrow() || remaining == 0 {
            break;
        }
        // Secure every permit before a durable claim. A blocked
        // account drops out of this pass without consuming a lane.
        let Ok(permit) = lanes.clone().try_acquire_owned() else {
            break;
        };
        let Ok(account_permit) = scoped.lanes.clone().try_acquire_owned() else {
            continue;
        };
        let Ok(claim) = state.scheduler_gate.clone().try_read_owned() else {
            break;
        };
        let claim_at = now();
        rate_limit_hold::hold_due(scoped, &claim_at).await;
        let lease_until = timestamp_after_seconds(LEASE_SECONDS);
        let (mut task, scheduled) = match claim_with_capacity(scoped, &claim_at, &lease_until).await
        {
            Ok(Some(claimed)) => claimed,
            Ok(None) => continue,
            Err(_) => {
                fault = Some(Fault::Claim);
                continue;
            }
        };
        remaining -= 1;
        dispatched += 1;
        *last_grant = Some(scoped.account_id.clone());
        ready.push_back(scoped);
        rate_limit_hold::clear(scoped, &mut task).await;
        let lane_state = scoped.clone();
        let run_task = run_task.clone();
        let lane = tokio::spawn(async move {
            let _claim = claim;
            let _permit = permit;
            let _account_permit = account_permit;
            let _runtime_permit = scheduled._runtime;
            scheduled
                .subject
                .scope(run_task(lane_state.clone(), task))
                .await;
            drop((_runtime_permit, _account_permit, _permit, _claim));
            lane_state.scheduler_notify.notify_one();
        });
        lanes_for_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(lane.abort_handle());
    }
    (dispatched, fault)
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
        let mut last_grant: Option<String> = None;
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
                for scoped in &scoped_states {
                    if *stopping.borrow() {
                        break;
                    }
                    if handoff::dispatch_pending(scoped).await.is_err() {
                        fault = Some(Fault::ScheduleDispatch);
                    }
                    if external_wakes::dispatch_pending(scoped).await.is_err() {
                        fault = Some(Fault::ScheduleDispatch);
                    }
                    rate_limit_hold::release_expired(scoped).await;
                }
                // Bound each pass even if short jobs keep returning permits.
                // Rebuild the active account set before spending those grants.
                let (_, dispatch_fault) = dispatch_available_lanes(
                    &state,
                    &scoped_states,
                    &lanes,
                    &lanes_for_task,
                    &mut last_grant,
                    &stopping,
                    |lane_state, task| async move {
                        execute_task(&lane_state, task).await;
                    },
                )
                .await;
                if dispatch_fault.is_some() {
                    fault = dispatch_fault;
                }
                for scoped in scoped_states {
                    if *stopping.borrow() {
                        break;
                    }
                    // Update waiting reasons even for accounts that could
                    // not acquire a global permit in this pass.
                    let limits = effective_limits(&scoped).await;
                    let saturated = scoped.runtime_usage.saturated_keys(&limits);
                    let _ = scoped
                        .store
                        .sync_waiting_for_runtime_capacity(&now(), &saturated)
                        .await;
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
        assert!(validate_concurrency_settings(&json!({"claude": null})).is_ok());
        assert!(validate_concurrency_settings(&json!({"claude": 0})).is_err());
        assert!(validate_concurrency_settings(&json!([])).is_err());
    }

    #[tokio::test]
    async fn capacity_limit_skips_saturated_runtime_without_claiming_it() {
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
        .unwrap()
        .with_manifest_directory(dir.path().to_path_buf());
        Health::configure(&state).await;
        assert_eq!(effective_limits(&state).await.get("slow"), Some(&1));
        assert_eq!(effective_limits(&state).await.get("fast"), None);

        let at = "2026-01-01T00:00:00Z";
        // Future lease deadline relative to wall-clock `now()` used inside `claim_with_capacity`,
        // so `recover_expired` never masks a prematurely claimed task.
        let future_until = timestamp_after_seconds(LEASE_SECONDS);
        for (id, agent) in [("first", "slow"), ("second", "fast"), ("third", "slow")] {
            let task: TaskRecord = serde_json::from_value(json!({
                "id": id, "agent_id": agent, "kind": "prompt", "source": "api",
                "prompt": "work", "status": "queued", "attempts": 0, "max_attempts": 1,
                "run_after": at, "created_at": at, "updated_at": at
            }))
            .unwrap();
            store.enqueue_task(&task, None).await.unwrap();
        }

        // First claim acquires `first` (`slow`) and its 1/1 permit.
        let (first, first_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, "first");
        assert_eq!(first.status, "running");

        // Second claim sees `slow` saturated: it must skip `third` WITHOUT claiming it
        // as `running` (`status == "queued"`, `attempts == 0`), mark `third` with
        // `waiting_for_runtime_capacity`, and dispatch `second` (`fast`).
        let (second, second_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.id, "second");
        let third_waiting = store.get_task("third").await.unwrap().unwrap();
        assert_eq!(third_waiting.status, "queued");
        assert_eq!(third_waiting.attempts, 0);
        assert_eq!(third_waiting.lease_owner, None);
        assert_eq!(
            third_waiting.waiting_reason.as_deref(),
            Some(CAPACITY_REASON)
        );
        assert_eq!(
            store.waiting_for_runtime_capacity_ids().await.unwrap(),
            vec!["third".to_owned()]
        );

        // No further eligible task can be claimed while `slow` is still held.
        assert!(claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .is_none());
        let third_still_queued = store.get_task("third").await.unwrap().unwrap();
        assert_eq!(third_still_queued.status, "queued");
        assert_eq!(third_still_queued.attempts, 0);

        // Releasing `first`'s permit allows `third` to be claimed and clears `waiting_reason`.
        let mut first_done = first.clone();
        first_done.status = "completed".into();
        first_done.completed_at = Some(now());
        assert!(store
            .finish_claimed_task(&first_done, None, None)
            .await
            .unwrap());
        drop(first_permit);
        drop(second_permit);

        let (third, _third_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(third.id, "third");
        assert_eq!(third.status, "running");
        assert_eq!(third.attempts, 1);
        assert_eq!(third.waiting_reason, None);
        assert!(store
            .waiting_for_runtime_capacity_ids()
            .await
            .unwrap()
            .is_empty());
    }

    async fn http_call(
        app: &axum::Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        if_match: Option<&str>,
        payload: Option<Value>,
    ) -> (axum::http::StatusCode, Option<String>, Value) {
        use tower::ServiceExt as _;
        let mut builder = axum::http::Request::builder().method(method).uri(uri);
        if let Some(tok) = token {
            builder = builder.header("authorization", format!("Bearer {tok}"));
        }
        if let Some(etag) = if_match {
            builder = builder.header("if-match", etag);
        }
        let body = match payload {
            Some(value) => {
                builder = builder.header("content-type", "application/json");
                axum::body::Body::from(value.to_string())
            }
            None => axum::body::Body::empty(),
        };
        let response = app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let etag = response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, etag, json)
    }

    #[tokio::test]
    async fn hot_reload_tracks_inflight_runs_reads_back_and_clears_via_null() {
        let dir = tempfile::tempdir().unwrap();
        let manifest_dir = dir.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: hot-reload\nagents:\n  - id: slow\n    type: claude\n    max_concurrent_runs: 1\n    entrypoints:\n      acp:\n        command: [\"claude\"]\n  - id: fast\n    type: claude\n    entrypoints:\n      acp:\n        command: [\"claude\"]\n",
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(dir.path().join("runtimes"))
        .with_accounts_directory(dir.path().join("accounts"));
        Health::configure(&state).await;
        let app = crate::router(state.clone());

        let at = "2026-01-01T00:00:00Z";
        let future_until = timestamp_after_seconds(LEASE_SECONDS);
        for id in ["fast-1", "fast-2"] {
            let task: TaskRecord = serde_json::from_value(json!({
                "id": id, "agent_id": "fast", "kind": "prompt", "source": "api",
                "prompt": "work", "status": "queued", "attempts": 0, "max_attempts": 1,
                "run_after": at, "created_at": at, "updated_at": at
            }))
            .unwrap();
            store.enqueue_task(&task, None).await.unwrap();
        }

        // Start `fast-1` while `fast` has NO configured limit.
        let (fast1, fast1_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fast1.id, "fast-1");

        // Hot-reload `fast: 1` via PATCH /api/v1/settings/preferences without stopping `fast-1`.
        let (st, etag, prefs) = http_call(
            &app,
            "GET",
            "/api/v1/settings/preferences",
            None,
            None,
            None,
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(prefs["scheduler_concurrency"], json!({}));

        let (st, etag2, patched_prefs) = http_call(
            &app,
            "PATCH",
            "/api/v1/settings/preferences",
            None,
            etag.as_deref(),
            Some(json!({"scheduler_concurrency": {"fast": 1}})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(patched_prefs["scheduler_concurrency"], json!({"fast": 1}));

        // GET /api/v1/runtimes reflects the preferences override.
        let (_, _, runtimes) = http_call(&app, "GET", "/api/v1/runtimes", None, None, None).await;
        let fast_rt = runtimes["runtimes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["agent_id"] == "fast")
            .unwrap();
        assert_eq!(fast_rt["entrypoints"]["acp"]["max_concurrent_runs"], 1);

        // The already-running `fast-1` turn immediately counts toward `fast: 1`, so `fast-2` waits.
        assert!(claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .is_none());
        let (_, _, sched) = http_call(&app, "GET", "/api/v1/scheduler", None, None, None).await;
        assert_eq!(sched["waiting_for_runtime_capacity"], json!(["fast-2"]));
        let fast_cap = sched["runtime_capacity"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["runtime"] == "fast")
            .unwrap();
        assert_eq!(
            fast_cap,
            &json!({"runtime": "fast", "limit": 1, "active": 1})
        );

        // Clear `fast` via per-key `null` in preferences: `waiting_for_runtime_capacity` clears
        // immediately and `fast-2` becomes claimable while `fast-1` is still running.
        let (st, etag3, cleared_prefs) = http_call(
            &app,
            "PATCH",
            "/api/v1/settings/preferences",
            None,
            etag2.as_deref(),
            Some(json!({"scheduler_concurrency": {"fast": null}})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(cleared_prefs["scheduler_concurrency"], json!({}));
        let (_, _, sched_after_clear) =
            http_call(&app, "GET", "/api/v1/scheduler", None, None, None).await;
        assert_eq!(sched_after_clear["waiting_for_runtime_capacity"], json!([]));

        let (fast2, fast2_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fast2.id, "fast-2");

        // Dropping both permits leaves zero usage drift.
        drop(fast1_permit);
        drop(fast2_permit);
        assert!(state.runtime_usage.snapshot().is_empty());

        // Set and clear `scheduler_concurrency: null` at the top level too.
        let (st, etag4, _) = http_call(
            &app,
            "PATCH",
            "/api/v1/settings/preferences",
            None,
            etag3.as_deref(),
            Some(json!({"scheduler_concurrency": {"slow": 4}})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        let (st, _, top_cleared) = http_call(
            &app,
            "PATCH",
            "/api/v1/settings/preferences",
            None,
            etag4.as_deref(),
            Some(json!({"scheduler_concurrency": null})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(top_cleared["scheduler_concurrency"], json!({}));

        // Set and clear per-agent override via PATCH /api/v1/agents/{id} with `null`.
        let (_, agent_etag, _) =
            http_call(&app, "GET", "/api/v1/agents/fast", None, None, None).await;
        let (st, agent_etag2, agent_body) = http_call(
            &app,
            "PATCH",
            "/api/v1/agents/fast",
            None,
            agent_etag.as_deref(),
            Some(json!({"max_concurrent_runs": 2})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(agent_body["max_concurrent_runs"], 2);
        let (st, _, agent_cleared) = http_call(
            &app,
            "PATCH",
            "/api/v1/agents/fast",
            None,
            agent_etag2.as_deref(),
            Some(json!({"max_concurrent_runs": null})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert!(agent_cleared.get("max_concurrent_runs").is_none());

        // Cuefile edit reloads from `manifest_dir` immediately.
        let (st, _, _) = http_call(
            &app,
            "POST",
            "/api/v1/manifests/agents/changes",
            None,
            None,
            Some(json!({
                "action": "update",
                "id": "slow",
                "definition": {"max_concurrent_runs": 3}
            })),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(effective_limits(&state).await.get("slow"), Some(&3));

        // Custom runtime upsert / patch (`max_concurrent_runs` + `null`) / delete hot-reloads limits.
        let (st, _, _) = http_call(
            &app,
            "POST",
            "/api/v1/custom-runtimes",
            None,
            None,
            Some(json!({
                "id": "studio-bot",
                "name": "Studio Bot",
                "kind": "acp-cli",
                "enabled": true,
                "direction": "outbound",
                "auth_mode": "none",
                "chat_enabled": true,
                "delegate_enabled": true,
                "max_concurrent_runs": 2,
                "config": {"command": ["studio-bot"]}
            })),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::CREATED);
        assert_eq!(effective_limits(&state).await.get("studio-bot"), Some(&2));

        let (st, _, _) = http_call(
            &app,
            "PATCH",
            "/api/v1/custom-runtimes/studio-bot",
            None,
            None,
            Some(json!({"max_concurrent_runs": 5})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(effective_limits(&state).await.get("studio-bot"), Some(&5));

        let (st, _, _) = http_call(
            &app,
            "PATCH",
            "/api/v1/custom-runtimes/studio-bot",
            None,
            None,
            Some(json!({"max_concurrent_runs": null})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        assert_eq!(effective_limits(&state).await.get("studio-bot"), None);

        let (st, _, _) = http_call(
            &app,
            "DELETE",
            "/api/v1/custom-runtimes/studio-bot",
            None,
            None,
            None,
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
    }

    #[tokio::test]
    async fn multi_account_isolation_scopes_claims_limits_and_waiting_queues() {
        let dir = tempfile::tempdir().unwrap();
        let manifest_dir = dir.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: accounts\nagents:\n  - id: slow\n    type: claude\n    max_concurrent_runs: 1\n  - id: fast\n    type: claude\n",
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir)
        .with_accounts_directory(dir.path().join("accounts"));
        Health::configure(&state).await;
        let app = crate::router(state.clone());

        let (st, _, acct) = http_call(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            None,
            Some(json!({"id": "tenant-b"})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::CREATED);
        let token = acct["token"].as_str().unwrap().to_owned();

        // Tenant B overrides `slow: 3` and `fast: 2`; Default must remain `slow: 1` and `fast` unlimited.
        let (_, tenant_etag, _) = http_call(
            &app,
            "GET",
            "/api/v1/settings/preferences",
            Some(&token),
            None,
            None,
        )
        .await;
        let (st, _, _) = http_call(
            &app,
            "PATCH",
            "/api/v1/settings/preferences",
            Some(&token),
            tenant_etag.as_deref(),
            Some(json!({"scheduler_concurrency": {"slow": 3}})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);
        let (_, tenant_agent_etag, _) =
            http_call(&app, "GET", "/api/v1/agents/fast", Some(&token), None, None).await;
        let (st, _, _) = http_call(
            &app,
            "PATCH",
            "/api/v1/agents/fast",
            Some(&token),
            tenant_agent_etag.as_deref(),
            Some(json!({"max_concurrent_runs": 2})),
        )
        .await;
        assert_eq!(st, axum::http::StatusCode::OK);

        assert_eq!(effective_limits(&state).await.get("slow"), Some(&1));
        assert_eq!(effective_limits(&state).await.get("fast"), None);

        let tenant_state = state.for_account_id("tenant-b").await.unwrap();
        assert_eq!(effective_limits(&tenant_state).await.get("slow"), Some(&3));
        assert_eq!(effective_limits(&tenant_state).await.get("fast"), Some(&2));

        let at = "2026-01-01T00:00:00Z";
        let future_until = timestamp_after_seconds(LEASE_SECONDS);
        for id in ["default-1", "default-2"] {
            let task: TaskRecord = serde_json::from_value(json!({
                "id": id, "agent_id": "slow", "kind": "prompt", "source": "api",
                "prompt": "default work", "status": "queued", "attempts": 0, "max_attempts": 1,
                "run_after": at, "created_at": at, "updated_at": at
            }))
            .unwrap();
            state.store.enqueue_task(&task, None).await.unwrap();
        }
        let tenant_task: TaskRecord = serde_json::from_value(json!({
            "id": "tenant-1", "agent_id": "slow", "kind": "prompt", "source": "api",
            "prompt": "tenant work", "status": "queued", "attempts": 0, "max_attempts": 1,
            "run_after": at, "created_at": at, "updated_at": at
        }))
        .unwrap();
        tenant_state
            .store
            .enqueue_task(&tenant_task, None)
            .await
            .unwrap();

        // Claiming on Default claims `default-1`, saturating Default's `slow: 1` pool
        // and marking `default-2` waiting, without touching Tenant B's store.
        let (def1, _def1_permit) = claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(def1.id, "default-1");
        assert!(claim_with_capacity(&state, &now(), &future_until)
            .await
            .unwrap()
            .is_none());

        // Claiming on Tenant B claims `tenant-1` from Tenant B's isolated store
        // (never claiming Default's `default-2`).
        let (ten1, _ten1_permit) = claim_with_capacity(&tenant_state, &now(), &future_until)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ten1.id, "tenant-1");
        assert!(claim_with_capacity(&tenant_state, &now(), &future_until)
            .await
            .unwrap()
            .is_none());

        // GET /api/v1/scheduler stays strictly isolated per account token.
        let (_, _, default_sched) =
            http_call(&app, "GET", "/api/v1/scheduler", None, None, None).await;
        assert_eq!(
            default_sched["waiting_for_runtime_capacity"],
            json!(["default-2"])
        );
        assert_eq!(
            default_sched["runtime_capacity"],
            json!([{"runtime": "slow", "limit": 1, "active": 1}])
        );

        let (_, _, tenant_sched) =
            http_call(&app, "GET", "/api/v1/scheduler", Some(&token), None, None).await;
        assert_eq!(tenant_sched["waiting_for_runtime_capacity"], json!([]));
        assert_eq!(
            tenant_sched["runtime_capacity"],
            json!([
                {"runtime": "fast", "limit": 2, "active": 0},
                {"runtime": "slow", "limit": 3, "active": 1}
            ])
        );
    }

    #[tokio::test]
    async fn fake_runtime_and_channel_verify_claim_lease_capacity_and_dispatch() {
        #[derive(Default)]
        struct FakeRuntime {
            dispatched: Vec<(String, Option<String>)>,
        }

        impl FakeRuntime {
            fn execute(&mut self, task: &TaskRecord) -> String {
                self.dispatched
                    .push((task.id.clone(), task.lease_until.clone()));
                format!("fake-ok:{}", task.id)
            }
        }

        #[derive(Default)]
        struct FakeChannel {
            delivered: Vec<(String, String)>,
        }

        impl FakeChannel {
            fn send(&mut self, task_id: &str, body: String) {
                self.delivered.push((task_id.to_owned(), body));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let manifest_dir = dir.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: fake-core\nagents:\n  - id: fake-rt-a\n    type: claude\n    max_concurrent_runs: 1\n  - id: fake-rt-b\n    type: claude\n    max_concurrent_runs: 1\n",
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir);
        Health::configure(&state).await;

        let at = "2026-01-01T00:00:00Z";
        for (id, agent_id) in [
            ("task-a1", "fake-rt-a"),
            ("task-a2", "fake-rt-a"),
            ("task-b1", "fake-rt-b"),
        ] {
            let task: TaskRecord = serde_json::from_value(json!({
                "id": id,
                "agent_id": agent_id,
                "kind": "prompt",
                "source": "api",
                "prompt": "synthetic work",
                "status": "queued",
                "attempts": 0,
                "max_attempts": 1,
                "run_after": at,
                "created_at": at,
                "updated_at": at
            }))
            .unwrap();
            store.enqueue_task(&task, None).await.unwrap();
        }

        let runtime = Arc::new(std::sync::Mutex::new(FakeRuntime::default()));
        let channel = Arc::new(std::sync::Mutex::new(FakeChannel::default()));
        let started_tx = Arc::new(tokio::sync::Notify::new());
        let release_a1 = Arc::new(tokio::sync::Notify::new());
        let release_b1 = Arc::new(tokio::sync::Notify::new());
        let started_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let lanes = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LANES));
        let active_lanes: Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let (_stop_tx, stopping) = tokio::sync::watch::channel(false);
        let mut last_grant = None;
        let scoped_states = vec![state.clone()];

        let runner = {
            let runtime = runtime.clone();
            let channel = channel.clone();
            let started_tx = started_tx.clone();
            let release_a1 = release_a1.clone();
            let release_b1 = release_b1.clone();
            let started_count = started_count.clone();
            move |_lane_state: AppState, task: TaskRecord| {
                let runtime = runtime.clone();
                let channel = channel.clone();
                let started_tx = started_tx.clone();
                let release_a1 = release_a1.clone();
                let release_b1 = release_b1.clone();
                let started_count = started_count.clone();
                async move {
                    let reply = runtime.lock().unwrap().execute(&task);
                    started_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    started_tx.notify_one();
                    match task.id.as_str() {
                        "task-a1" => release_a1.notified().await,
                        "task-b1" => release_b1.notified().await,
                        _ => {}
                    }
                    channel.lock().unwrap().send(&task.id, reply);
                }
            }
        };

        // First production dispatch pass claims `task-a1` and `task-b1` in parallel
        // while leaving `task-a2` queued because `fake-rt-a` has limit 1.
        let (first_dispatched, first_fault) = dispatch_available_lanes(
            &state,
            &scoped_states,
            &lanes,
            &active_lanes,
            &mut last_grant,
            &stopping,
            runner.clone(),
        )
        .await;
        assert!(first_fault.is_none());
        assert_eq!(first_dispatched, 2);

        while started_count.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            started_tx.notified().await;
        }

        // A second pass while `fake-rt-a` still holds its permit must not claim `task-a2`.
        let (blocked_dispatched, blocked_fault) = dispatch_available_lanes(
            &state,
            &scoped_states,
            &lanes,
            &active_lanes,
            &mut last_grant,
            &stopping,
            runner.clone(),
        )
        .await;
        assert!(blocked_fault.is_none());
        assert_eq!(blocked_dispatched, 0);

        // Drain any permit left by `Health::configure` so `woken` observes
        // the production lane's own `scheduler_notify.notify_one()`.
        let _ = tokio::time::timeout(Duration::ZERO, state.scheduler_notify.notified()).await;

        // Allow `task-a1` to finish so the production lane releases its permit and wakes
        // the scheduler via `scheduler_notify`.
        let woken = state.scheduler_notify.notified();
        release_a1.notify_one();
        tokio::time::timeout(Duration::from_secs(2), woken)
            .await
            .expect("lane completion should notify the scheduler");

        // After the lane released `fake-rt-a`'s permit, the next pass dispatches `task-a2`.
        let (next_dispatched, next_fault) = dispatch_available_lanes(
            &state,
            &scoped_states,
            &lanes,
            &active_lanes,
            &mut last_grant,
            &stopping,
            runner,
        )
        .await;
        assert!(next_fault.is_none());
        assert_eq!(next_dispatched, 1);

        while started_count.load(std::sync::atomic::Ordering::SeqCst) < 3 {
            started_tx.notified().await;
        }

        // Let `task-b1` complete and wait for all spawned lane tasks to exit.
        release_b1.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let done = {
                    let guard = active_lanes.lock().unwrap();
                    guard.iter().all(|handle| handle.is_finished())
                };
                if done {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("all dispatched lanes should complete");

        let dispatched = runtime.lock().unwrap().dispatched.clone();
        assert_eq!(dispatched.len(), 3);
        let mut dispatched_ids: Vec<&str> = dispatched.iter().map(|(id, _)| id.as_str()).collect();
        dispatched_ids.sort_unstable();
        assert_eq!(dispatched_ids, vec!["task-a1", "task-a2", "task-b1"]);
        assert!(dispatched.iter().all(|(_, lease)| lease.is_some()));

        let mut delivered = channel.lock().unwrap().delivered.clone();
        delivered.sort_unstable();
        assert_eq!(
            delivered,
            vec![
                ("task-a1".to_owned(), "fake-ok:task-a1".to_owned()),
                ("task-a2".to_owned(), "fake-ok:task-a2".to_owned()),
                ("task-b1".to_owned(), "fake-ok:task-b1".to_owned()),
            ]
        );
    }
}
