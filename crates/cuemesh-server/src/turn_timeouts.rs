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
pub(super) const DEFAULT_HTTP_ACP_PROMPT_LIMIT_MS: u64 = 300_000;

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

    /// Pause timeout accounting until the returned guard is dropped.
    pub(super) fn begin_waiting(&self) -> WaitingGuard<'_> {
        self.set_waiting(true);
        WaitingGuard(self)
    }

    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::SeqCst)
    }
}

pub(super) struct WaitingGuard<'a>(&'a TurnActivity);

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        self.0.set_waiting(false);
    }
}

fn entrypoint_env_or_process(
    entrypoint: &cuemesh_manifest::Entrypoint,
    name: &str,
) -> Option<String> {
    entrypoint
        .extra
        .get("env")
        .and_then(Value::as_object)
        .and_then(|map| map.get(name))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| std::env::var(name).ok())
}

/// Limits for ACP turns: `CUEMESH_CLAUDE_TIMEOUT_MS` is the compatibility
/// absolute override, with explicit idle and tool-idle settings alongside it.
pub(super) fn acp_turn_timeouts(lookup: impl Fn(&str) -> Option<String>) -> TurnLimits {
    let absolute = duration_from("CUEMESH_CLAUDE_TIMEOUT_MS", DEFAULT_TURN_LIMIT_MS, &lookup);
    let idle = duration_from(
        "CUEMESH_CLAUDE_IDLE_TIMEOUT_MS",
        DEFAULT_IDLE_LIMIT_MS,
        &lookup,
    );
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

pub(super) fn entrypoint_acp_turn_timeouts(
    entrypoint: &cuemesh_manifest::Entrypoint,
) -> TurnLimits {
    acp_turn_timeouts(|name| entrypoint_env_or_process(entrypoint, name))
}

/// Compatibility wall-clock timeout for non-managed HTTP ACP `session/prompt`.
pub(super) fn http_acp_prompt_timeout(lookup: impl Fn(&str) -> Option<String>) -> Duration {
    duration_from(
        "CUEMESH_CLAUDE_TIMEOUT_MS",
        DEFAULT_HTTP_ACP_PROMPT_LIMIT_MS,
        lookup,
    )
}

pub(super) fn entrypoint_http_acp_prompt_timeout_ms(
    entrypoint: &cuemesh_manifest::Entrypoint,
) -> u64 {
    http_acp_prompt_timeout(|name| entrypoint_env_or_process(entrypoint, name))
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

    pub(super) fn with_request_timeout(self, timeout_ms: Option<u64>) -> Self {
        match timeout_ms.filter(|ms| *ms > 0).map(Duration::from_millis) {
            Some(absolute) => Self {
                idle: self.idle.min(absolute),
                absolute,
                tool_idle: self.tool_idle.min(absolute),
            },
            None => self,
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

/// Outer absolute limit + inner silence watchdog. Both pause while waiting.
pub(super) async fn turn_watchdog(activity: TurnActivity, limits: TurnLimits) -> TurnTimeout {
    let mut active = Duration::ZERO;
    loop {
        let notified = activity.progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if activity.is_waiting() {
            notified.await;
            continue;
        }

        let remaining = limits.absolute.saturating_sub(active);
        if remaining.is_zero() {
            return TurnTimeout {
                reason: TimeoutReason::Absolute,
                limit: limits.absolute,
                open_tools: activity.open_tools(),
            };
        }

        let open_tools = activity.open_tools();
        let silence_limit = limits.silence(open_tools);
        let started = tokio::time::Instant::now();

        tokio::select! {
            biased;
            _ = &mut notified => {
                active += started.elapsed();
                if !activity.is_waiting() && active >= limits.absolute {
                    return TurnTimeout {
                        reason: TimeoutReason::Absolute,
                        limit: limits.absolute,
                        open_tools: activity.open_tools(),
                    };
                }
            }
            _ = tokio::time::sleep(silence_limit) => {
                active += started.elapsed();
                if activity.is_waiting() {
                    continue;
                }
                return TurnTimeout {
                    reason: TimeoutReason::Idle,
                    limit: silence_limit,
                    open_tools,
                };
            }
            _ = tokio::time::sleep(remaining) => {
                active += started.elapsed();
                if activity.is_waiting() {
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
