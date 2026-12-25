//! Activity-aware timeout policy shared by ACP and Claude CLI turns.
//!
//! A turn is bounded by silence rather than a single wall clock: a runtime that
//! keeps reporting progress stays alive up to an absolute limit, while a silent
//! runtime fails on the idle limit. Both limits pause while the turn waits for
//! an approval or a user input request, and the approval TTL stays
//! authoritative for the wait itself.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) const DEFAULT_IDLE_LIMIT_MS: u64 = 120_000;
pub(super) const DEFAULT_TURN_LIMIT_MS: u64 = 1_800_000;
pub(super) const DEFAULT_TOOL_IDLE_LIMIT_MS: u64 = 900_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TimeoutReason {
    Idle,
    Absolute,
}

impl TimeoutReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Absolute => "absolute",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct TurnTimeout {
    pub(super) reason: TimeoutReason,
    pub(super) limit: Duration,
    pub(super) open_tools: usize,
}

impl TurnTimeout {
    pub(super) fn error(self, runtime: &str) -> ServerError {
        let what = match (self.reason, self.open_tools > 0) {
            (TimeoutReason::Idle, true) => "tool call",
            (TimeoutReason::Idle, false) => "turn",
            (TimeoutReason::Absolute, _) => "turn exceeded",
        };
        let message = match self.reason {
            TimeoutReason::Idle => format!(
                "{runtime} {what} produced no output for {}s (timeout=idle)",
                self.limit.as_secs()
            ),
            TimeoutReason::Absolute => format!(
                "{runtime} turn exceeded its {}s limit (timeout=absolute)",
                self.limit.as_secs()
            ),
        };
        ServerError::Timeout(message)
    }
}

/// Shared activity signal for a single turn and its timeout watchdog.
#[derive(Clone)]
pub(super) struct TurnActivity {
    progress: Arc<Notify>,
    open_tools: Arc<AtomicUsize>,
    waiting: Arc<std::sync::atomic::AtomicBool>,
}

impl Default for TurnActivity {
    fn default() -> Self {
        Self {
            progress: Arc::new(Notify::new()),
            open_tools: Arc::new(AtomicUsize::new(0)),
            waiting: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
}

impl TurnActivity {
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// Any frame or durable event proves the runtime is alive.
    pub(super) fn notify(&self) {
        self.progress.notify_one();
    }


    pub(super) fn open_tool(&self) {
        self.open_tools.fetch_add(1, Ordering::SeqCst);
        self.notify();
    }

    pub(super) fn close_tool(&self) {
        let _ = self
            .open_tools
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        self.notify();
    }

    pub(super) fn open_tools(&self) -> usize {
        self.open_tools.load(Ordering::SeqCst)
    }

    /// Set while a human approval or steered input is blocking the turn.
    pub(super) fn set_waiting(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::SeqCst);
        self.progress.notify_one();
    }

    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::SeqCst)
    }
}

/// Limits for ACP turns: `CUEMESH_CLAUDE_TIMEOUT_MS` is the compatibility
/// absolute override, with explicit idle and tool-idle settings alongside it.
pub(super) fn acp_turn_timeouts(lookup: impl Fn(&str) -> Option<String>) -> TurnLimits {
    let absolute = duration_from("CUEMESH_CLAUDE_TIMEOUT_MS", DEFAULT_TURN_LIMIT_MS, &lookup);
    let idle = duration_from("CUEMESH_CLAUDE_IDLE_TIMEOUT_MS", DEFAULT_IDLE_LIMIT_MS, &lookup);
    let tool_idle = tool_silence_limit(
        idle.min(absolute),
        absolute,
        "CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS",
        &lookup,
    );
    TurnLimits {
        idle: idle.min(absolute),
        absolute,
        tool_idle,
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct TurnLimits {
    pub(super) idle: Duration,
    pub(super) absolute: Duration,
    pub(super) tool_idle: Duration,
}

impl TurnLimits {
    /// Fixed limit for protocol setup and option requests (no turn activity).
    pub(super) fn fixed(limit: Duration) -> Self {
        Self {
            idle: limit,
            absolute: limit,
            tool_idle: limit,
        }
    }

    pub(super) fn silence(&self, open_tools: usize) -> Duration {
        if open_tools > 0 {
            self.tool_idle
        } else {
            self.idle
        }
    }
}

pub(super) fn duration_from(
    name: &str,
    default_ms: u64,
    lookup: impl Fn(&str) -> Option<String>,
) -> Duration {
    lookup(name)
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map_or(Duration::from_millis(default_ms), Duration::from_millis)
}

pub(super) fn tool_silence_limit(
    idle: Duration,
    absolute: Duration,
    name: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Duration {
    duration_from(name, DEFAULT_TOOL_IDLE_LIMIT_MS, &lookup)
        .max(idle)
        .min(absolute)
}

/// Resolves when the runtime has been silent past the limit that applies now,
/// or `None` if a pause or a new event invalidated this slice.
async fn silence_slice(
    activity: &TurnActivity,
    limits: TurnLimits,
) -> Option<TurnTimeout> {
    loop {
        if activity.is_waiting() {
            return None;
        }
        let notified = activity.progress.notified();
        if activity.is_waiting() {
            return None;
        }
        let open_tools = activity.open_tools();
        let limit = limits.silence(open_tools);
        tokio::select! {
            biased;
            _ = notified => return None,
            _ = tokio::time::sleep(limit) => {
                if activity.is_waiting() {
                    return None;
                }
                return Some(TurnTimeout {
                    reason: TimeoutReason::Idle,
                    limit,
                    open_tools,
                });
            }
        }
    }
}

/// Outer absolute limit + inner silence watchdog. Both pause while waiting.
pub(super) async fn turn_watchdog(
    activity: TurnActivity,
    limits: TurnLimits,
) -> TurnTimeout {
    let mut active = Duration::ZERO;
    loop {
        if activity.is_waiting() {
            let notified = activity.progress.notified();
            if activity.is_waiting() {
                notified.await;
            }
            continue;
        }
        let notified = activity.progress.notified();
        if activity.is_waiting() {
            continue;
        }
        let remaining = limits.absolute.saturating_sub(active);
        let absolute_at = tokio::time::Instant::now() + remaining;
        let started = tokio::time::Instant::now();
        let absolute_sleep = tokio::time::sleep_until(absolute_at);
        tokio::select! {
            biased;
            _ = notified => {
                active += started.elapsed();
                if absolute_at <= tokio::time::Instant::now() {
                    return TurnTimeout {
                        reason: TimeoutReason::Absolute,
                        limit: limits.absolute,
                        open_tools: activity.open_tools(),
                    };
                }
            }
            result = silence_slice(&activity, limits) => {
                active += started.elapsed();
                if let Some(timeout) = result {
                    return timeout;
                }
            }
            _ = absolute_sleep => {
                if activity.is_waiting() {
                    active += started.elapsed();
                    continue;
                }
                return TurnTimeout {
                    reason: TimeoutReason::Absolute,
                    limit: limits.absolute,
                    open_tools: activity.open_tools(),
                };
            }
        }
    }
}

/// Record the timeout cause in the run's event stream so recovery and
/// reconciliation can classify the failure.
pub(super) async fn record_timeout(
    sink: Option<DeltaSink<'_>>,
    timeout: TurnTimeout,
    reason: Option<&str>,
    produced_output: bool,
    runtime: &str,
) -> ServerError {
    let error = timeout.error(runtime);
    if let Some(sink) = sink {
        if let Some(session) = sink.task.session_id.as_deref() {
            let mut data = json!({
                "run_id": sink.task.id,
                "attempt": sink.task.attempts,
                "provider": runtime,
                "timeout": timeout.reason.as_str(),
                "produced_output": produced_output,
                "error": error.to_string(),
            });
            if let Some(reason) = reason.filter(|value| !value.is_empty()) {
                data["reason"] = json!(reason);
            }
            let ev = event(session, "prompt.timed_out", data);
            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
        }
    }
    error
}

#[cfg(test)]
mod tests;
