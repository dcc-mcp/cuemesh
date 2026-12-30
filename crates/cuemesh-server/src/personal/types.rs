use cuemesh_core::notification::NotificationPolicy;
use serde::{Deserialize, Serialize};

pub const MEMORY_MAX_LINES: usize = 200;
pub const MEMORY_MAX_BYTES: usize = 24 * 1024;
pub const TAIL_WINDOW_MESSAGES: usize = 18;
pub const TAIL_WINDOW_MAX_BYTES: usize = 28 * 1024;
pub const RECALL_MAX_CHARS: usize = 6_500;
pub const IDLE_EPISODE_GAP_SECONDS: i64 = 30 * 60;

pub(crate) fn default_true() -> bool {
    true
}

pub(crate) fn default_personal_source() -> String {
    "desktop".to_string()
}

pub(crate) fn default_trigger_kind() -> String {
    "idle".to_string()
}

pub(crate) fn default_pending_status() -> String {
    "pending".to_string()
}

pub(crate) fn default_normal_priority() -> String {
    "normal".to_string()
}

pub(crate) fn default_schedule_revision() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeSummary {
    pub id: String,
    pub start_seq: i64,
    pub end_seq: i64,
    pub created_at: String,
    pub reason: String,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryGauge {
    pub lines: usize,
    pub max_lines: usize,
    pub bytes: usize,
    pub max_bytes: usize,
    pub pct: u8,
    pub status: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicMeta {
    pub name: String,
    pub path: String,
    pub title: String,
    pub description: String,
    pub bytes: usize,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextAssemblyReceipt {
    pub identity_bytes: usize,
    pub soul_bytes: usize,
    pub memory_lines: usize,
    pub memory_bytes: usize,
    pub topics_indexed: usize,
    pub recalled_passages: usize,
    pub episodes_injected: usize,
    pub tail_messages: usize,
    pub tail_bytes: usize,
    pub idle_compacted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersonalScheduleItem {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<NotificationPolicy>,
    pub name: String,
    pub schedule_expr: String,
    pub prompt: String,
    pub target_dcc: Option<String>,
    /// Optional IANA timezone for the five-field cron expression; `None` uses
    /// the host's local time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Optional opt-out from the scheduler's quota rate-limit hold.
    #[serde(
        default,
        alias = "ignoreRateLimitHold",
        skip_serializing_if = "Option::is_none"
    )]
    pub ignore_rate_limit_hold: Option<bool>,
    /// Optional ordered fallback runtime/agent IDs for runs dispatched by this
    /// schedule when the primary runtime cannot start safely.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::runtime_fallback::deserialize_optional_runtimes"
    )]
    pub runtime_fallback: Option<Vec<String>>,
    pub enabled: bool,
    /// Monotonic configuration revision. Legacy records without this field
    /// default to `1`. Only configuration edits increment it; scheduler runtime
    /// bookkeeping (`last_run_*`, `run_count`) leaves it unchanged.
    #[serde(default = "default_schedule_revision")]
    pub revision: u64,
    pub created_at: String,
    pub last_run_at: Option<String>,
    pub last_run_id: Option<String>,
    pub last_minute_key: Option<String>,
    pub run_count: u64,
}

/// One event emitted by a script watcher. `wake_agent` is the only bridge from
/// a zero-token poll to the LLM scheduler; without it the event is recorded
/// and broadcast but no agent lane is consumed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScriptWatcherEvent {
    #[serde(default)]
    pub id: String,
    pub event_type: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub wake_agent: Option<bool>,
}

/// A deterministic, zero-token polling task. Stored per personal agent in
/// `watchers.json` and ticked by the shared CueMesh scheduler.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptWatcherItem {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<NotificationPolicy>,
    pub name: String,
    /// Program to execute (shell/Python/Node/CLI). Arguments are passed
    /// verbatim, never through a shell.
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    /// Optional 5-field cron expression. When set, it overrides `interval_seconds`
    /// for scheduling.
    #[serde(default)]
    pub schedule: Option<String>,
    #[serde(default = "default_watcher_interval")]
    pub interval_seconds: u64,
    #[serde(default)]
    pub working_dir: Option<String>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    #[serde(default = "default_watcher_timeout")]
    pub timeout_seconds: u64,
    /// Never overlap two runs of the same watcher on this instance.
    #[serde(default = "default_true")]
    pub single_flight: bool,
    /// Cap for exponential backoff after consecutive failures.
    #[serde(default = "default_watcher_backoff")]
    pub max_backoff_seconds: u64,
    /// Default `wake_agent` for events that do not set it explicitly.
    #[serde(default)]
    pub wake_agent: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub last_run: Option<ScriptWatcherLastRun>,
}

fn default_watcher_interval() -> u64 {
    60
}

fn default_watcher_timeout() -> u64 {
    30
}

fn default_watcher_backoff() -> u64 {
    600
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptWatcherLastRun {
    pub ran_at: Option<String>,
    pub status: String,
    pub events: usize,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub consecutive_failures: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProactiveConfig {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<NotificationPolicy>,
    #[serde(default)]
    pub auto_on_delta: bool,
    /// Optional application to watch for an offline-to-online transition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_dcc: Option<String>,
    #[serde(default = "default_true")]
    pub silent_when_ok: bool,
    pub interval_minutes: u64,
    pub quiet_start_hour: Option<u8>,
    pub quiet_end_hour: Option<u8>,
    pub last_pulse_at: Option<String>,
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_delta: Option<String>,
    pub pulse_count: u64,
    #[serde(default)]
    pub silent_ok_count: u64,
}

impl Default for ProactiveConfig {
    fn default() -> Self {
        Self {
            // Opt-in only: unattended background heartbeats must never burn tokens unless
            // explicitly enabled by the user.
            enabled: false,
            notification: None,
            auto_on_delta: false,
            target_dcc: None,
            silent_when_ok: true,
            interval_minutes: 30,
            quiet_start_hour: Some(23),
            quiet_end_hour: Some(8),
            last_pulse_at: None,
            last_run_id: None,
            last_delta: None,
            pulse_count: 0,
            silent_ok_count: 0,
        }
    }
}

#[cfg(test)]
mod proactive_default_tests {
    use super::ProactiveConfig;

    #[test]
    fn proactive_heartbeats_are_opt_in_by_default() {
        let cfg = ProactiveConfig::default();
        assert!(!cfg.enabled);
        assert!(!cfg.auto_on_delta);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousTaskItem {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<NotificationPolicy>,
    pub title: String,
    pub goal: String,
    #[serde(default = "default_trigger_kind")]
    pub trigger_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_dcc: Option<String>,
    #[serde(default = "default_pending_status")]
    pub status: String,
    #[serde(default = "default_normal_priority")]
    pub priority: String,
    #[serde(default)]
    pub origin_node_id: String,
    pub created_at: String,
    #[serde(default)]
    pub due_at: Option<String>,
    #[serde(default)]
    pub completed_at: Option<String>,
    #[serde(default)]
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_result: Option<String>,
}

/// One outstanding change per personal workspace. Store identities, never task prompts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingDccDelta {
    pub key: String,
    pub baseline: String,
    pub task_keys: std::collections::BTreeSet<String>,
    pub target_dcc: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorldSensorState {
    pub checked_at: String,
    pub live_dcc_signature: String,
    pub live_dcc_count: usize,
    #[serde(default)]
    pub live_dcc_apps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_dcc_delta: Option<PendingDccDelta>,
    pub memory_lines: usize,
    pub pending_autonomy_tasks: usize,
    pub last_delta: Option<String>,
    pub silent_heartbeat_count: u64,
}
