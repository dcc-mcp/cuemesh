//! Hold queued runs while their target runtime reports an exhausted quota window.
//!
//! The scheduler asks this module before claiming a task. A hold is persisted on
//! the task as a delayed start (`run_after`) plus a visible deferral reason, so
//! it survives restarts and is reported in run status. Holding only ever delays
//! unclaimed queued/retry-wait work; a task that was already claimed is never revisited.

use crate::{context_budget, now, AppState, ServerError};
use chrono::{DateTime, Utc};
use cuemesh_core::TaskRecord;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;

pub(super) const SETTINGS_KEY: &str = "scheduler_rate_limit_hold";
pub(super) const CONTEXT_KEY: &str = "rate_limit_hold";
pub(super) const REASON_PREFIX: &str = "rate_limited_until:";

const DEFAULT_MAX_HOLD_SECONDS: i64 = 15 * 60;
const DEFAULT_UNKNOWN_RESET_BACKOFF_SECONDS: i64 = 15;
const DEFAULT_SNAPSHOT_MAX_AGE_SECONDS: i64 = 15 * 60;
const MIN_SECONDS: i64 = 1;
const MAX_SECONDS: i64 = 24 * 60 * 60;
/// Windows at or above this utilization are considered exhausted.
const EXHAUSTED_PERCENT: f64 = 100.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct HoldConfig {
    pub(super) enabled: bool,
    pub(super) max_hold_seconds: i64,
    pub(super) unknown_reset_backoff_seconds: i64,
    pub(super) snapshot_max_age_seconds: i64,
}

impl Default for HoldConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_hold_seconds: DEFAULT_MAX_HOLD_SECONDS,
            unknown_reset_backoff_seconds: DEFAULT_UNKNOWN_RESET_BACKOFF_SECONDS,
            snapshot_max_age_seconds: DEFAULT_SNAPSHOT_MAX_AGE_SECONDS,
        }
    }
}

impl HoldConfig {
    fn from_settings(value: &Value) -> Self {
        let mut config = Self::default();
        let Some(map) = value.as_object() else {
            return config;
        };
        let bounded = |raw: &Value, fallback: i64| -> i64 {
            raw.as_i64()
                .map(|n| n.clamp(MIN_SECONDS, MAX_SECONDS))
                .unwrap_or(fallback)
        };
        if let Some(enabled) = map.get("enabled").and_then(Value::as_bool) {
            config.enabled = enabled;
        }
        if let Some(raw) = map.get("maxHoldSeconds") {
            config.max_hold_seconds = bounded(raw, config.max_hold_seconds);
        }
        if let Some(raw) = map.get("unknownResetBackoffSeconds") {
            config.unknown_reset_backoff_seconds =
                bounded(raw, config.unknown_reset_backoff_seconds);
        }
        if let Some(raw) = map.get("snapshotMaxAgeSeconds") {
            config.snapshot_max_age_seconds = bounded(raw, config.snapshot_max_age_seconds);
        }
        config
    }
}

/// Why a queued task should be held, if at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum HoldDecision {
    Dispatch,
    Hold { until: String, reason: String },
}

fn timestamp_millis(raw: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|ts| ts.timestamp_millis())
}

fn timestamp_from_millis(ms: i64) -> Option<String> {
    DateTime::<Utc>::from_timestamp_millis(ms).map(|ts| ts.to_rfc3339())
}

fn is_due(run_after: &str, claim_at: &str) -> bool {
    match (
        DateTime::parse_from_rfc3339(run_after),
        DateTime::parse_from_rfc3339(claim_at),
    ) {
        (Ok(due), Ok(at)) => due <= at,
        _ => run_after <= claim_at,
    }
}

pub(super) async fn load_config(state: &AppState) -> HoldConfig {
    let Ok((_, settings)) = state.store.settings(SETTINGS_KEY).await else {
        return HoldConfig::default();
    };
    HoldConfig::from_settings(&settings)
}

fn is_fresh_snapshot(
    resolved: &context_budget::ResolvedAgentRateLimits,
    config: HoldConfig,
    now_ms: i64,
) -> bool {
    let Some(updated_at) = resolved.updated_at else {
        return false;
    };
    let max_age_ms = config.snapshot_max_age_seconds.saturating_mul(1000);
    updated_at > 0
        && updated_at <= now_ms.saturating_add(context_budget::FUTURE_SLACK_MS)
        && now_ms.saturating_sub(updated_at) <= max_age_ms
}

pub(super) fn has_active_exhausted_window(
    resolved: &context_budget::ResolvedAgentRateLimits,
    config: HoldConfig,
    now_ms: i64,
) -> bool {
    is_fresh_snapshot(resolved, config, now_ms)
        && resolved.limits.iter().any(|window| {
            window.used_percent >= EXHAUSTED_PERCENT
                && window.resets_at.is_none_or(|ts| ts <= 0 || ts > now_ms)
        })
}

/// Returns `true` when `task` declares an ordered `runtime_fallback` policy
/// with at least one enabled, promptable, available candidate whose quota
/// snapshot is not freshly exhausted. Such tasks bypass rate-limit holding so
/// the scheduler can immediately dispatch them down the fallback path.
fn has_available_fallback(
    state: &AppState,
    task: &TaskRecord,
    directory: Option<&cuemesh_manifest::TeamManifest>,
    discovery: Option<&crate::runtime_discovery::LocalDiscovery>,
    config: HoldConfig,
    now_ms: i64,
    resolved_cache: &mut HashMap<String, context_budget::ResolvedAgentRateLimits>,
) -> bool {
    let Some(policy) = crate::runtime_fallback::from_context(task.context.as_ref()) else {
        return false;
    };
    let Some(directory) = directory else {
        return false;
    };
    policy.runtimes.iter().any(|candidate| {
        if candidate == &task.agent_id {
            return false;
        }
        let promptable = directory
            .agents
            .iter()
            .find(|agent| agent.id == *candidate)
            .is_some_and(crate::runtime_fallback::is_promptable_runtime);
        if !promptable {
            return false;
        }
        let available = discovery
            .and_then(|report| report.available(candidate))
            .unwrap_or(true);
        if !available {
            return false;
        }
        let snapshot = resolved_cache
            .entry(candidate.clone())
            .or_insert_with(|| context_budget::resolve_limits_for_agent(state, candidate));
        !has_active_exhausted_window(snapshot, config, now_ms)
    })
}

fn has_exhausted(limits: &[context_budget::RateLimitWindow]) -> bool {
    limits
        .iter()
        .any(|window| window.used_percent >= EXHAUSTED_PERCENT)
}

/// Decide whether a due task must wait for its runtime's quota window.
///
/// A snapshot is only trusted when it is recent; a stale or missing snapshot
/// never holds work. When an exhausted window has no future reset timestamp, a
/// short backoff lets the runtime publish a newer snapshot before another claim.
pub(super) fn decide(
    task: &TaskRecord,
    resolved: Option<&context_budget::ResolvedAgentRateLimits>,
    config: HoldConfig,
    now_ms: i64,
) -> HoldDecision {
    if !config.enabled
        || task.attempts > 0
        || !matches!(task.status.as_str(), "queued" | "retry_wait")
        || task.agent_id.trim().is_empty()
        || ignores_hold(&task.options_json)
    {
        return HoldDecision::Dispatch;
    }
    let Some(resolved) = resolved.filter(|snapshot| is_fresh_snapshot(snapshot, config, now_ms))
    else {
        return HoldDecision::Dispatch;
    };
    if !has_exhausted(&resolved.limits) {
        return HoldDecision::Dispatch;
    }
    let future_reset_ms = resolved
        .limits
        .iter()
        .filter(|window| window.used_percent >= EXHAUSTED_PERCENT)
        .filter_map(|window| window.resets_at)
        .filter(|&ms| ms > now_ms)
        .max();
    let has_unknown_reset = resolved
        .limits
        .iter()
        .filter(|window| window.used_percent >= EXHAUSTED_PERCENT)
        .any(|window| window.resets_at.is_none_or(|ms| ms <= 0));
    let cap_ms = now_ms.saturating_add(config.max_hold_seconds.saturating_mul(1000));
    let backoff_until_ms =
        now_ms.saturating_add(config.unknown_reset_backoff_seconds.saturating_mul(1000));
    let (until_ms, known_reset) = match (future_reset_ms, has_unknown_reset) {
        (None, false) => return HoldDecision::Dispatch,
        (None, true) => (backoff_until_ms, false),
        (Some(reset_ms), false) => {
            let bounded = reset_ms.min(cap_ms);
            if bounded <= now_ms {
                return HoldDecision::Dispatch;
            }
            (bounded, true)
        }
        (Some(reset_ms), true) => {
            let bounded = reset_ms.min(cap_ms);
            if bounded >= backoff_until_ms && bounded > now_ms {
                (bounded, true)
            } else {
                (backoff_until_ms, false)
            }
        }
    };
    let Some(until) = timestamp_from_millis(until_ms) else {
        return HoldDecision::Dispatch;
    };
    let reason = if known_reset {
        format!("{REASON_PREFIX}{until}")
    } else {
        format!("{REASON_PREFIX}unknown:{until}")
    };
    HoldDecision::Hold { until, reason }
}

/// An explicit per-task or schedule option lets interactive turns opt out.
pub(super) fn ignores_hold(options_json: &Option<String>) -> bool {
    let Some(raw) = options_json.as_deref() else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    value
        .get("ignoreRateLimitHold")
        .or_else(|| value.get("ignore_rate_limit_hold"))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Persist a hold on an unclaimed queued task without overwriting concurrent
/// cancellations, claims, or unrelated context fields.
pub(super) async fn defer(
    state: &AppState,
    task: &TaskRecord,
    at: &str,
    until: &str,
    reason: &str,
) -> Result<bool, ServerError> {
    if timestamp_millis(until).is_none() {
        return Err(ServerError::InvalidRequest("invalid hold timestamp".into()));
    }
    let hold = json!({
        "reason": reason,
        "until": until,
        "agentId": task.agent_id,
    });
    Ok(state
        .store
        .defer_queued_task(&task.id, at, until, CONTEXT_KEY, &hold)
        .await?)
}

/// Evaluate due unclaimed tasks before `claim_next_task` consumes an attempt,
/// deferring any task whose target runtime quota window is currently exhausted.
pub(super) async fn hold_due(state: &AppState, claim_at: &str) {
    let (_, settings) = match state.store.settings(SETTINGS_KEY).await {
        Ok(value) => value,
        Err(_) => return,
    };
    let config = HoldConfig::from_settings(&settings);
    if !config.enabled {
        return;
    }
    let tasks = match state.store.list_tasks().await {
        Ok(tasks) => tasks,
        Err(_) => return,
    };
    let now_ms = timestamp_millis(claim_at).unwrap_or_else(|| Utc::now().timestamp_millis());
    let directory = crate::custom_agents::directory(state).await.ok();
    let discovery = if tasks
        .iter()
        .any(|task| crate::runtime_fallback::from_context(task.context.as_ref()).is_some())
    {
        crate::local_runtime_discovery(state, false).await
    } else {
        None
    };
    let mut resolved_cache: HashMap<String, context_budget::ResolvedAgentRateLimits> =
        HashMap::new();
    for task in tasks {
        if !matches!(task.status.as_str(), "queued" | "retry_wait")
            || task.attempts > 0
            || !is_due(&task.run_after, claim_at)
            || task.agent_id.trim().is_empty()
            || ignores_hold(&task.options_json)
        {
            continue;
        }
        let decision = {
            let resolved = resolved_cache
                .entry(task.agent_id.clone())
                .or_insert_with(|| context_budget::resolve_limits_for_agent(state, &task.agent_id));
            decide(&task, Some(resolved), config, now_ms)
        };
        if let HoldDecision::Hold { until, reason } = decision {
            if has_available_fallback(
                state,
                &task,
                directory.as_ref().map(|d| d.team()),
                discovery.as_ref(),
                config,
                now_ms,
                &mut resolved_cache,
            ) {
                continue;
            }
            let _ = defer(state, &task, claim_at, &until, &reason).await;
        }
    }
}

/// Clear any remaining hold metadata once a task is claimed for dispatch,
/// patching only `context_json` so concurrent cancellations stay intact.
pub(super) async fn clear(state: &AppState, task: &mut TaskRecord) {
    let has_live_hold = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get(CONTEXT_KEY))
        .is_some_and(|value| !value.is_null());
    if !has_live_hold {
        return;
    }
    let _ = state
        .store
        .patch_task_context(&task.id, CONTEXT_KEY, &Value::Null)
        .await;
    if let Some(map) = task.context.as_mut().and_then(Value::as_object_mut) {
        map.insert(CONTEXT_KEY.into(), Value::Null);
    }
}

/// Release unclaimed held tasks whose hold expired, whose runtime quota
/// recovered, or when rate-limit holding has been disabled.
pub(super) async fn release_expired(state: &AppState) {
    let (_, settings) = match state.store.settings(SETTINGS_KEY).await {
        Ok(value) => value,
        Err(_) => return,
    };
    let config = HoldConfig::from_settings(&settings);
    let tasks = match state.store.list_tasks().await {
        Ok(tasks) => tasks,
        Err(_) => return,
    };
    let now_ms = Utc::now().timestamp_millis();
    let now_text = now();
    let directory = crate::custom_agents::directory(state).await.ok();
    let discovery = if tasks
        .iter()
        .any(|task| crate::runtime_fallback::from_context(task.context.as_ref()).is_some())
    {
        crate::local_runtime_discovery(state, false).await
    } else {
        None
    };
    let mut resolved_cache: HashMap<String, context_budget::ResolvedAgentRateLimits> =
        HashMap::new();
    for task in tasks {
        if !matches!(task.status.as_str(), "queued" | "retry_wait") || task.attempts > 0 {
            continue;
        }
        let Some(hold) = task
            .context
            .as_ref()
            .and_then(|ctx| ctx.get(CONTEXT_KEY))
            .and_then(Value::as_object)
        else {
            continue;
        };
        let Some(reason) = hold.get("reason").and_then(Value::as_str) else {
            continue;
        };
        if !reason.starts_with(REASON_PREFIX) {
            continue;
        }
        let disabled = !config.enabled;
        let opted_out = ignores_hold(&task.options_json);
        let expired = hold
            .get("until")
            .and_then(Value::as_str)
            .and_then(timestamp_millis)
            .is_some_and(|until| now_ms >= until);
        let recovered = !disabled && !opted_out && !expired && {
            let primary_ok = {
                let snapshot = resolved_cache
                    .entry(task.agent_id.clone())
                    .or_insert_with(|| {
                        context_budget::resolve_limits_for_agent(state, &task.agent_id)
                    });
                is_fresh_snapshot(snapshot, config, now_ms)
                    && decide(&task, Some(snapshot), config, now_ms) == HoldDecision::Dispatch
            };
            primary_ok
                || has_available_fallback(
                    state,
                    &task,
                    directory.as_ref().map(|d| d.team()),
                    discovery.as_ref(),
                    config,
                    now_ms,
                    &mut resolved_cache,
                )
        };
        if !disabled && !opted_out && !expired && !recovered {
            continue;
        }
        let _ = state
            .store
            .release_queued_task_hold(&task.id, &now_text, CONTEXT_KEY)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use context_budget::{ExternalRateLimitEntry, RateLimitWindow};

    fn limits(used: f64, resets_at: Option<i64>) -> context_budget::ResolvedAgentRateLimits {
        context_budget::ResolvedAgentRateLimits {
            agent_id: "agent-1".into(),
            limits: vec![RateLimitWindow {
                label: "primary".into(),
                used_percent: used,
                resets_at,
                detail: None,
            }],
            updated_at: Some(1_700_000_000_000),
            source: None,
            external: false,
        }
    }

    fn task(options_json: Option<&str>) -> TaskRecord {
        TaskRecord {
            id: "run-1".into(),
            session_id: None,
            agent_id: "agent-1".into(),
            kind: "prompt".into(),
            source: "api".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            prompt: "hello".into(),
            options_json: options_json.map(str::to_owned),
            context: Some(json!({})),
            status: "queued".into(),
            attempts: 0,
            max_attempts: 2,
            run_after: "2026-01-01T00:00:00Z".into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            notification: None,
            last_error: None,
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            completed_at: None,
        }
    }

    #[test]
    fn holds_exhausted_window_until_reset_with_visible_reason() {
        let now_ms = 1_700_000_000_000;
        let reset = now_ms + 90_000;
        let decision = decide(
            &task(None),
            Some(&limits(100.0, Some(reset))),
            HoldConfig::default(),
            now_ms,
        );
        let HoldDecision::Hold { until, reason } = decision else {
            panic!("expected hold");
        };
        assert_eq!(timestamp_millis(&until), Some(reset));
        assert_eq!(reason, format!("{REASON_PREFIX}{until}"));
    }

    #[test]
    fn caps_hold_at_configured_maximum() {
        let now_ms = 1_700_000_000_000;
        let config = HoldConfig {
            max_hold_seconds: 60,
            ..HoldConfig::default()
        };
        let HoldDecision::Hold { until, .. } = decide(
            &task(None),
            Some(&limits(100.0, Some(now_ms + 600_000))),
            config,
            now_ms,
        ) else {
            panic!("expected hold");
        };
        assert_eq!(timestamp_millis(&until), Some(now_ms + 60_000));
    }

    #[test]
    fn unknown_reset_uses_short_backoff() {
        let now_ms = 1_700_000_000_000;
        let config = HoldConfig {
            unknown_reset_backoff_seconds: 20,
            ..HoldConfig::default()
        };
        let HoldDecision::Hold { until, reason } =
            decide(&task(None), Some(&limits(100.0, None)), config, now_ms)
        else {
            panic!("expected hold");
        };
        assert_eq!(timestamp_millis(&until), Some(now_ms + 20_000));
        assert!(reason.starts_with(&format!("{REASON_PREFIX}unknown:")));
    }

    #[test]
    fn past_reset_does_not_mask_unknown_reset_exhausted_window() {
        let now_ms = 1_700_000_000_000;
        let config = HoldConfig {
            unknown_reset_backoff_seconds: 20,
            ..HoldConfig::default()
        };
        let mixed = context_budget::ResolvedAgentRateLimits {
            agent_id: "agent-1".into(),
            limits: vec![
                RateLimitWindow {
                    label: "hourly".into(),
                    used_percent: 100.0,
                    resets_at: Some(now_ms - 5_000),
                    detail: None,
                },
                RateLimitWindow {
                    label: "daily".into(),
                    used_percent: 100.0,
                    resets_at: None,
                    detail: None,
                },
            ],
            updated_at: Some(now_ms),
            source: None,
            external: false,
        };
        let HoldDecision::Hold { until, reason } =
            decide(&task(None), Some(&mixed), config, now_ms)
        else {
            panic!("expected unknown-reset backoff hold");
        };
        assert_eq!(timestamp_millis(&until), Some(now_ms + 20_000));
        assert!(reason.starts_with(&format!("{REASON_PREFIX}unknown:")));

        // When every exhausted window has only past resets, dispatch proceeds.
        let all_past = context_budget::ResolvedAgentRateLimits {
            limits: vec![
                RateLimitWindow {
                    label: "hourly".into(),
                    used_percent: 100.0,
                    resets_at: Some(now_ms - 5_000),
                    detail: None,
                },
                RateLimitWindow {
                    label: "daily".into(),
                    used_percent: 100.0,
                    resets_at: Some(now_ms - 1_000),
                    detail: None,
                },
            ],
            ..mixed
        };
        assert_eq!(
            decide(&task(None), Some(&all_past), config, now_ms),
            HoldDecision::Dispatch
        );
    }

    #[test]
    fn stale_missing_and_healthy_snapshots_do_not_hold() {
        let now_ms = 1_700_000_000_000;
        let config = HoldConfig {
            snapshot_max_age_seconds: 60,
            ..HoldConfig::default()
        };
        let mut stale = limits(100.0, Some(now_ms + 90_000));
        stale.updated_at = Some(now_ms - 61_000);
        assert_eq!(
            decide(&task(None), Some(&stale), config, now_ms),
            HoldDecision::Dispatch
        );
        assert_eq!(
            decide(&task(None), None, config, now_ms),
            HoldDecision::Dispatch
        );
        assert_eq!(
            decide(
                &task(None),
                Some(&limits(80.0, Some(now_ms + 90_000))),
                config,
                now_ms
            ),
            HoldDecision::Dispatch
        );
        let mut no_timestamp = limits(100.0, Some(now_ms + 90_000));
        no_timestamp.updated_at = None;
        assert_eq!(
            decide(&task(None), Some(&no_timestamp), config, now_ms),
            HoldDecision::Dispatch
        );
    }

    #[test]
    fn opt_out_disabled_and_dispatched_tasks_dispatch() {
        let now_ms = 1_700_000_000_000;
        let snapshot = limits(100.0, Some(now_ms + 90_000));
        assert_eq!(
            decide(
                &task(Some(r#"{"ignoreRateLimitHold":true}"#)),
                Some(&snapshot),
                HoldConfig::default(),
                now_ms
            ),
            HoldDecision::Dispatch
        );
        assert_eq!(
            decide(
                &task(Some(r#"{"ignore_rate_limit_hold":true}"#)),
                Some(&snapshot),
                HoldConfig::default(),
                now_ms
            ),
            HoldDecision::Dispatch
        );
        let mut claimed = task(None);
        claimed.attempts = 1;
        assert_eq!(
            decide(&claimed, Some(&snapshot), HoldConfig::default(), now_ms),
            HoldDecision::Dispatch
        );
        assert_eq!(
            decide(
                &task(None),
                Some(&snapshot),
                HoldConfig {
                    enabled: false,
                    ..HoldConfig::default()
                },
                now_ms
            ),
            HoldDecision::Dispatch
        );
    }

    #[test]
    fn parses_bounded_hold_config() {
        let config = HoldConfig::from_settings(&json!({
            "enabled": false,
            "maxHoldSeconds": 100_000,
            "unknownResetBackoffSeconds": 0,
            "snapshotMaxAgeSeconds": 30
        }));
        assert!(!config.enabled);
        assert_eq!(config.max_hold_seconds, MAX_SECONDS);
        assert_eq!(config.unknown_reset_backoff_seconds, MIN_SECONDS);
        assert_eq!(config.snapshot_max_age_seconds, 30);
    }

    #[test]
    fn resolver_uses_newer_external_capacity() {
        let now_ms = 1_700_000_000_000;
        let resolved = context_budget::resolve_agent_rate_limits(
            "agent-1",
            Some((&limits(100.0, Some(now_ms + 90_000)).limits, now_ms - 1000)),
            Some(&ExternalRateLimitEntry {
                limits: vec![RateLimitWindow {
                    label: "primary".into(),
                    used_percent: 10.0,
                    resets_at: None,
                    detail: None,
                }],
                updated_at: Some(now_ms),
                source: Some("test".into()),
                override_native: false,
            }),
            now_ms,
        );
        assert_eq!(
            decide(&task(None), Some(&resolved), HoldConfig::default(), now_ms),
            HoldDecision::Dispatch
        );
    }

    #[test]
    fn has_active_exhausted_window_treats_non_positive_reset_as_unknown() {
        let now_ms = 1_700_000_000_000;
        let config = HoldConfig::default();
        for reset in [Some(0), Some(-1), None] {
            let mut snapshot = limits(100.0, reset);
            snapshot.updated_at = Some(now_ms);
            assert!(
                has_active_exhausted_window(&snapshot, config, now_ms),
                "resets_at={reset:?} must be treated as unknown exhausted window"
            );
        }
        let mut past_reset = limits(100.0, Some(now_ms - 1_000));
        past_reset.updated_at = Some(now_ms);
        assert!(!has_active_exhausted_window(&past_reset, config, now_ms));
    }
}
