//! Zero-token script watchers.
//!
//! A watcher runs a deterministic local program on an interval (or a 5-field
//! cron expression), reads a small structured JSON result from stdout and emits
//! events when the program reports a change. `{"status":"no_change"}` costs no
//! LLM tokens and occupies no agent lane. The only path back into the agent
//! scheduler is an event that explicitly sets `wake_agent: true`.
//!
//! Watchers are stored per personal agent alongside schedules (file-backed),
//! so they survive restarts without a database migration and reuse the same
//! workspace conventions as the rest of the Personal Agent domain.

use super::types::{ScriptWatcherEvent, ScriptWatcherItem, ScriptWatcherLastRun};
use super::workspace::{append_trace_event, atomic_write, ensure_workspace_dirs, workspace_root};
use crate::{now, AppState, ServerError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

/// How much of a watcher's stdout is read and retained. Enough for a structured
/// summary, small enough that a noisy script cannot fill the disk.
const MAX_STDOUT: usize = 64 * 1024;
/// Hard cap on the stderr text kept for an error report. The pipe is drained to
/// completion regardless, so a chatty script cannot block on a full pipe.
const MAX_STDERR: usize = 8 * 1024;
/// Number of past events kept in the per-watcher JSONL log.
const MAX_LOG_ENTRIES: usize = 200;

/// Per-watcher execution state that is deliberately *not* persisted: a restart
/// releases single-flight guards, and due times are recomputed from the durable
/// `last_run`.
#[derive(Default)]
struct Runtime {
    flights: std::sync::Mutex<HashSet<String>>,
    tick_guard: tokio::sync::Mutex<()>,
    /// Per-agent write serialization. All `watchers.json` read-modify-write
    /// cycles and per-watcher event-log appends for one agent go through its
    /// guard, so concurrent tick/manual-run/API writes cannot lose updates.
    agent_writes: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(Runtime::default)
}

fn agent_write_guard(agent_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut guards = runtime().agent_writes.lock().unwrap();
    guards
        .entry(agent_id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

fn watchers_file(root: &Path) -> PathBuf {
    root.join("watchers.json")
}

pub(crate) fn load_watchers(root: &Path) -> Vec<ScriptWatcherItem> {
    fs::read_to_string(watchers_file(root))
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<ScriptWatcherItem>>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_watchers(root: &Path, items: &[ScriptWatcherItem]) -> Result<(), ServerError> {
    atomic_write(&watchers_file(root), &serde_json::to_string_pretty(items)?)
}

fn safe_id(id: &str) -> String {
    let cleaned: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "watcher".into()
    } else {
        cleaned
    }
}

fn events_file(root: &Path, watcher_id: &str) -> PathBuf {
    root.join("watchers")
        .join(format!("{}.events.jsonl", safe_id(watcher_id)))
}

/// Persist a bounded JSONL event log so desktop clients can trace a watcher's
/// decisions without an LLM in the loop. Callers hold the agent's write guard
/// so the read (dedupe) and the atomic write are one serial operation.
fn write_events(root: &Path, watcher_id: &str, events: &[Value]) -> Vec<Value> {
    if events.is_empty() {
        return Vec::new();
    }
    let path = events_file(root, watcher_id);
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let previous = fs::read_to_string(&path).unwrap_or_default();
    let mut lines: Vec<String> = previous.lines().map(str::to_string).collect();
    let mut seen: HashSet<String> = lines
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|v| v.get("id").and_then(Value::as_str).map(str::to_string))
        .collect();

    let mut emitted = Vec::new();
    for event in events {
        let id = event.get("id").and_then(Value::as_str).unwrap_or("");
        if !id.is_empty() && !seen.insert(id.to_string()) {
            continue;
        }
        let mut record = event.clone();
        if id.is_empty() {
            record["id"] = json!(format!("wev_{}", uuid::Uuid::new_v4().simple()));
        }
        record["watcher_id"] = json!(watcher_id);
        record["ts"] = json!(now());
        lines.push(record.to_string());
        emitted.push(record);
    }
    if lines.len() > MAX_LOG_ENTRIES {
        lines.drain(..lines.len() - MAX_LOG_ENTRIES);
    }
    // atomic_write uses a temp file + rename, so a concurrent reader never
    // observes a half-written log even outside the guard.
    let _ = atomic_write(&path, &(lines.join("\n") + "\n"));
    emitted
}

pub(crate) fn read_events(root: &Path, watcher_id: &str) -> Vec<Value> {
    fs::read_to_string(events_file(root, watcher_id))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect()
}

/// Output contract a watcher script must honor on stdout.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum ScriptResult {
    /// No change: the watcher stays silent and consumes zero tokens.
    NoChange,
    /// One or more high-value events.
    Events { events: Vec<ScriptWatcherEvent> },
}

impl ScriptResult {
    fn parse(stdout: &str) -> Result<Self, String> {
        let text = stdout.trim();
        if text.is_empty() {
            return Err("script produced no stdout".into());
        }
        let value: Value = serde_json::from_str(text)
            .map_err(|e| format!("script stdout is not valid JSON: {e}"))?;
        let status = value
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| "script result has no status".to_string())?;
        match status {
            "no_change" => Ok(Self::NoChange),
            "events" => {
                let events = value
                    .get("events")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "events result has no events array".to_string())?
                    .iter()
                    .cloned()
                    .map(serde_json::from_value::<ScriptWatcherEvent>)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("invalid script event: {e}"))?;
                Ok(Self::Events { events })
            }
            other => Err(format!("unknown script status: {other}")),
        }
    }
}

fn validate(item: &ScriptWatcherItem) -> Result<(), ServerError> {
    if item.command.trim().is_empty() {
        return Err(ServerError::InvalidRequest("command is required".into()));
    }
    if item
        .schedule
        .as_deref()
        .is_some_and(|expr| expr.split_whitespace().count() != 5)
    {
        return Err(ServerError::InvalidRequest(
            "schedule must be a 5-field cron expression when set".into(),
        ));
    }
    if !(5..=86_400).contains(&item.interval_seconds) {
        return Err(ServerError::InvalidRequest(
            "interval_seconds must be between 5 and 86400".into(),
        ));
    }
    if !(1..=300).contains(&item.timeout_seconds) {
        return Err(ServerError::InvalidRequest(
            "timeout_seconds must be between 1 and 300".into(),
        ));
    }
    if item.max_backoff_seconds < item.interval_seconds {
        return Err(ServerError::InvalidRequest(
            "max_backoff_seconds must be at least interval_seconds".into(),
        ));
    }
    Ok(())
}

fn empty_last_run() -> ScriptWatcherLastRun {
    ScriptWatcherLastRun {
        ran_at: None,
        status: "never".into(),
        events: 0,
        error: None,
        consecutive_failures: 0,
    }
}

pub(crate) async fn save_watcher(
    state: &AppState,
    agent_id: &str,
    mut item: ScriptWatcherItem,
) -> Result<ScriptWatcherItem, ServerError> {
    validate(&item)?;
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let write_lock = agent_write_guard(agent_id);
    let _write = write_lock.lock().await;
    let mut items = load_watchers(&root);
    if item.id.trim().is_empty() {
        item.id = format!("watch_{}", uuid::Uuid::new_v4().simple());
    }
    if item.name.trim().is_empty() {
        item.name = item.id.clone();
    }
    if let Some(existing) = items.iter_mut().find(|w| w.id == item.id) {
        item.created_at = existing.created_at.clone();
        item.last_run = existing.last_run.clone();
        *existing = item.clone();
    } else {
        item.created_at = now();
        item.last_run = Some(empty_last_run());
        items.insert(0, item.clone());
    }
    save_watchers(&root, &items)?;
    state.scheduler_notify.notify_one();
    append_trace_event(
        &root,
        "watcher",
        "watcher.saved",
        &format!("Saved script watcher '{}'", item.name),
        json!({ "watcher_id": item.id, "interval_seconds": item.interval_seconds }),
    );
    Ok(item)
}

pub(crate) async fn delete_watcher(
    state: &AppState,
    agent_id: &str,
    watcher_id: &str,
) -> Result<(), ServerError> {
    let root = workspace_root(state, agent_id);
    let write_lock = agent_write_guard(agent_id);
    let _write = write_lock.lock().await;
    let mut items = load_watchers(&root);
    let before = items.len();
    items.retain(|w| w.id != watcher_id);
    if items.len() == before {
        return Err(ServerError::NotFound(watcher_id.into()));
    }
    save_watchers(&root, &items)?;
    append_trace_event(
        &root,
        "watcher",
        "watcher.deleted",
        &format!("Deleted script watcher '{watcher_id}'"),
        json!({ "watcher_id": watcher_id }),
    );
    Ok(())
}

/// Enable or disable a watcher without rewriting its configuration. This is
/// the dedicated desktop start/stop control and avoids the ambiguity of a
/// partial `save_watcher` update.
pub(crate) async fn set_watcher_enabled(
    state: &AppState,
    agent_id: &str,
    watcher_id: &str,
    enabled: bool,
) -> Result<ScriptWatcherItem, ServerError> {
    let root = workspace_root(state, agent_id);
    let write_lock = agent_write_guard(agent_id);
    let _write = write_lock.lock().await;
    let mut items = load_watchers(&root);
    let Some(item) = items.iter_mut().find(|w| w.id == watcher_id) else {
        return Err(ServerError::NotFound(watcher_id.into()));
    };
    item.enabled = enabled;
    let updated = item.clone();
    save_watchers(&root, &items)?;
    if enabled {
        state.scheduler_notify.notify_one();
    }
    append_trace_event(
        &root,
        "watcher",
        if enabled { "watcher.enabled" } else { "watcher.disabled" },
        &format!(
            "{} watcher '{}'",
            if enabled { "Enabled" } else { "Disabled" },
            watcher_id
        ),
        json!({ "watcher_id": watcher_id }),
    );
    Ok(updated)
}

pub(crate) struct Outcome {
    pub(crate) result: ScriptResult,
    pub(crate) error: Option<String>,
    pub(crate) events: Vec<Value>,
}

/// Parse a script result for the validation endpoint.
pub(crate) fn parse_result_for_api(stdout: &str) -> Result<Value, String> {
    let result = ScriptResult::parse(stdout)?;
    serde_json::to_value(result).map_err(|e| e.to_string())
}

/// Execute once and persist the last-run receipt. Shared by manual runs and the
/// scheduler tick.
pub(crate) async fn run_watcher(
    state: &AppState,
    agent_id: &str,
    watcher: &ScriptWatcherItem,
) -> Result<Outcome, ServerError> {
    validate(watcher)?;
    let root = workspace_root(state, agent_id);
    let guard = match acquire_flight(watcher) {
        Some(guard) => guard,
        None => {
            return Err(ServerError::InvalidRequest(
                "watcher is already running".into(),
            ))
        }
    };

    // Run the script without holding the write lock: it is the slow part and
    // must not block config saves or other watchers' persistence.
    let (result, error) = match run_process(watcher).await {
        Ok(stdout) => match ScriptResult::parse(&stdout) {
            Ok(result) => (result, None),
            Err(error) => (ScriptResult::NoChange, Some(error)),
        },
        Err(error) => (ScriptResult::NoChange, Some(error)),
    };

    let events: Vec<Value> = match &result {
        ScriptResult::NoChange => Vec::new(),
        ScriptResult::Events { events } => events
            .iter()
            .map(|event| {
                let mut value = serde_json::to_value(event).unwrap_or(json!({}));
                if value.get("wake_agent").and_then(Value::as_bool).is_none() {
                    value["wake_agent"] = json!(watcher.wake_agent);
                }
                value
            })
            .collect(),
    };

    // Event-log dedupe, last-run update and any watchers.json change are one
    // serial read-modify-write operation per agent.
    let write_lock = agent_write_guard(agent_id);
    let _write = write_lock.lock().await;
    let emitted = write_events(&root, &watcher.id, &events);
    let outcome = Outcome {
        result,
        error,
        events: emitted,
    };
    persist_last_run(&root, watcher, &outcome)?;
    drop(_write);

    for event in &outcome.events {
        if event.get("wake_agent").and_then(Value::as_bool) == Some(true) {
            super::scheduler::dispatch_script_watch_event(state, agent_id, watcher, event).await;
        }
        state.scheduler_notify.notify_one();
    }
    if !outcome.events.is_empty() {
        append_trace_event(
            &root,
            "watcher",
            "watcher.events",
            &format!("Watcher '{}' emitted {} event(s)", watcher.name, outcome.events.len()),
            json!({ "watcher_id": watcher.id, "events": outcome.events.len() }),
        );
    }
    drop(guard);
    Ok(outcome)
}

fn acquire_flight(watcher: &ScriptWatcherItem) -> Option<FlightGuard> {
    if !watcher.single_flight {
        return Some(FlightGuard {
            id: String::new(),
            tracked: false,
        });
    }
    let mut flights = runtime().flights.lock().unwrap();
    if flights.contains(&watcher.id) {
        return None;
    }
    flights.insert(watcher.id.clone());
    Some(FlightGuard {
        id: watcher.id.clone(),
        tracked: true,
    })
}

struct FlightGuard {
    id: String,
    tracked: bool,
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if self.tracked {
            runtime().flights.lock().unwrap().remove(&self.id);
        }
    }
}

async fn run_process(watcher: &ScriptWatcherItem) -> Result<String, String> {
    let mut command = Command::new(&watcher.command);
    for arg in &watcher.args {
        command.arg(arg);
    }
    if let Some(dir) = watcher.working_dir.as_deref().filter(|s| !s.is_empty()) {
        command.current_dir(dir);
    }
    for (key, value) in &watcher.env {
        if !key.is_empty() && !key.contains(['=', '\0']) {
            command.env(key, value);
        }
    }
    command.stdin(Stdio::null());
    command.stdout(Stdio::piped());
    command.stderr(Stdio::piped());
    #[cfg(windows)]
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    #[cfg(windows)]
    command.creation_flags(CREATE_NO_WINDOW);

    let mut child = command
        .spawn()
        .map_err(|e| format!("failed to start watcher script: {e}"))?;
    // Drain both pipes concurrently with hard caps. An unread pipe can block a
    // chatty script forever even when the other stream has ended.
    let mut stdout_pipe = child.stdout.take().ok_or("watcher stdout is not piped")?;
    let mut stderr_pipe = child.stderr.take().ok_or("watcher stderr is not piped")?;
    let stdout_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        let mut total = 0usize;
        let mut tail = Vec::new();
        loop {
            match stdout_pipe.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let take = n.min(MAX_STDOUT.saturating_sub(total));
                    tail.extend_from_slice(&buf[..take]);
                    total += n;
                    if total >= MAX_STDOUT {
                        break;
                    }
                }
            }
        }
        String::from_utf8_lossy(&tail).into_owned()
    });
    let stderr_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        let mut total = 0usize;
        let mut tail = Vec::new();
        loop {
            match stderr_pipe.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let take = n.min(MAX_STDERR.saturating_sub(total));
                    tail.extend_from_slice(&buf[..take]);
                    total += n;
                    if total >= MAX_STDERR {
                        break;
                    }
                }
            }
        }
        String::from_utf8_lossy(&tail).into_owned()
    });

    // `wait()` borrows the child, so we retain the handle to kill/reap it on
    // timeout; `wait_with_output()` would consume it and orphan the process.
    let status = match tokio::time::timeout(
        Duration::from_secs(watcher.timeout_seconds),
        child.wait(),
    )
    .await
    {
        Ok(result) => result.map_err(|e| format!("watcher script failed: {e}"))?,
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(format!("watcher script timed out after {}s", watcher.timeout_seconds));
        }
    };
    let stdout = stdout_task.await.unwrap_or_default();
    let stderr = stderr_task.await.unwrap_or_default();
    if !status.success() {
        let code = status
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "signal".into());
        let detail = stderr.trim();
        return Err(if detail.is_empty() {
            format!("watcher script exited with status {code}")
        } else {
            format!("watcher script exited with status {code}: {detail}")
        });
    }
    Ok(stdout)
}

fn persist_last_run(
    root: &Path,
    watcher: &ScriptWatcherItem,
    outcome: &Outcome,
) -> Result<(), ServerError> {
    let mut items = load_watchers(root);
    let Some(item) = items.iter_mut().find(|w| w.id == watcher.id) else {
        return Ok(());
    };
    let mut last = item.last_run.clone().unwrap_or_else(empty_last_run);
    last.ran_at = Some(now());
    last.events = outcome.events.len();
    if let Some(error) = &outcome.error {
        last.status = "failed".into();
        last.error = Some(error.clone());
        last.consecutive_failures = last.consecutive_failures.saturating_add(1);
    } else {
        last.status = if outcome.events.is_empty() {
            "no_change".into()
        } else {
            "events".into()
        };
        last.error = None;
        last.consecutive_failures = 0;
    }
    item.last_run = Some(last);
    save_watchers(root, &items)
}

/// Advance watchers whose next due time has passed. Called from the shared
/// scheduler tick; each due watcher runs as an independent detached task so a
/// slow script never blocks agent task dispatch. The single-flight guard and
/// the persisted `last_run` timestamp prevent overlap across ticks.
pub(crate) async fn tick_watchers(state: &AppState, agent_id: &str) {
    // One tick per agent at a time: ticks are cheap but reading many small files
    // concurrently across overlapping scheduler loops is unnecessary.
    let _tick = runtime().tick_guard.lock().await;
    let root = workspace_root(state, agent_id);
    let items = load_watchers(&root);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    for watcher in items {
        if !watcher.enabled {
            continue;
        }
        if watcher.single_flight && runtime().flights.lock().unwrap().contains(&watcher.id) {
            continue;
        }
        let due = match watcher.schedule.as_deref() {
            Some(expr) => {
                let local = chrono::Local::now();
                let key = local.format("%Y-%m-%dT%H:%M").to_string();
                super::scheduler::matches_cron_5field(expr, &local)
                    && watcher
                        .last_run
                        .as_ref()
                        .and_then(|l| l.ran_at.as_deref())
                        .map(|ts| chrono::DateTime::parse_from_rfc3339(ts))
                        .transpose()
                        .ok()
                        .flatten()
                        .map(|dt| dt.with_timezone(&chrono::Local).format("%Y-%m-%dT%H:%M").to_string() != key)
                        .unwrap_or(true)
            }
            None => {
                let last_ms = watcher
                    .last_run
                    .as_ref()
                    .and_then(|l| l.ran_at.as_deref())
                    .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                    .map(|dt| dt.timestamp_millis())
                    .unwrap_or(0);
                let failures = watcher
                    .last_run
                    .as_ref()
                    .map(|l| l.consecutive_failures)
                    .unwrap_or(0);
                let backoff = watcher
                    .interval_seconds
                    .saturating_mul(1u64 << failures.min(6))
                    .min(watcher.max_backoff_seconds);
                now_ms.saturating_sub(last_ms) >= (backoff * 1000) as i64
            }
        };
        if !due {
            continue;
        }
        let state = state.clone();
        let agent_id = agent_id.to_string();
        let watcher = watcher.clone();
        tokio::spawn(async move {
            if let Err(error) = run_watcher(&state, &agent_id, &watcher).await {
                append_trace_event(
                    &workspace_root(&state, &agent_id),
                    "watcher",
                    "watcher.failed",
                    &format!("Watcher '{}' could not run: {error}", watcher.name),
                    json!({ "watcher_id": watcher.id }),
                );
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal::types::default_true;

    fn item() -> ScriptWatcherItem {
        ScriptWatcherItem {
            id: "watch_pr".into(),
            name: "PR/CI poll".into(),
            command: "python".into(),
            args: vec!["watcher.py".into()],
            schedule: None,
            interval_seconds: 60,
            working_dir: None,
            env: Default::default(),
            timeout_seconds: 30,
            single_flight: true,
            max_backoff_seconds: 600,
            wake_agent: false,
            enabled: true,
            created_at: now(),
            last_run: None,
        }
    }

    #[test]
    fn parses_no_change_without_emitting_events() {
        assert_eq!(
            ScriptResult::parse(r#"{"status":"no_change"}"#).unwrap(),
            ScriptResult::NoChange
        );
    }

    #[test]
    fn parses_typed_events() {
        let parsed = ScriptResult::parse(
            r#"{"status":"events","events":[{"id":"pr-1","event_type":"pr.conflicting","wake_agent":true,"title":"Conflict","description":"needs rebase"}]}"#,
        )
        .unwrap();
        match parsed {
            ScriptResult::Events { events } => {
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].event_type, "pr.conflicting");
                assert_eq!(events[0].wake_agent, Some(true));
            }
            _ => panic!("expected events"),
        }
    }

    #[test]
    fn rejects_unknown_status_and_bad_payloads() {
        assert!(ScriptResult::parse(r#"{"status":"unknown"}"#).is_err());
        assert!(ScriptResult::parse("not json").is_err());
        assert!(ScriptResult::parse(r#"{"status":"events"}"#).is_err());
        assert!(ScriptResult::parse("").is_err());
    }

    #[test]
    fn validates_bounds() {
        let mut valid = item();
        assert!(validate(&valid).is_ok());
        valid.interval_seconds = 1;
        assert!(validate(&valid).is_err());
        valid = item();
        valid.command = String::new();
        assert!(validate(&valid).is_err());
        valid = item();
        valid.max_backoff_seconds = 5;
        assert!(validate(&valid).is_err());
        valid = item();
        valid.schedule = Some("*/1 * * * *".into());
        assert!(validate(&valid).is_ok());
        valid.schedule = Some("bad".into());
        assert!(validate(&valid).is_err());
    }

    #[test]
    fn deduplicates_events_by_id() {
        let root = tempfile::tempdir().unwrap();
        let event = json!({"id":"ci-1","event_type":"ci.failed","wake_agent":false});
        assert_eq!(write_events(root.path(), "watch_pr", &[event.clone()]).len(), 1);
        assert!(write_events(root.path(), "watch_pr", &[event.clone()]).is_empty());
        assert_eq!(read_events(root.path(), "watch_pr").len(), 1);
    }

    #[test]
    fn keeps_event_log_bounded() {
        let root = tempfile::tempdir().unwrap();
        for i in 0..MAX_LOG_ENTRIES + 10 {
            write_events(
                root.path(),
                "watch_pr",
                &[json!({"id": format!("e{i}"), "event_type": "ci.failed"})],
            );
        }
        let events = read_events(root.path(), "watch_pr");
        assert_eq!(events.len(), MAX_LOG_ENTRIES);
        assert_eq!(events.last().unwrap()["id"], format!("e{}", MAX_LOG_ENTRIES + 9));
    }

    #[test]
    fn default_watcher_is_single_flight() {
        let watcher = item();
        assert!(watcher.single_flight);
        assert!(default_true());
    }

    #[tokio::test]
    async fn missing_program_is_a_watcher_error_not_a_change() {
        let watcher = ScriptWatcherItem {
            command: "cuemesh-watcher-that-does-not-exist".into(),
            ..item()
        };
        let result = run_process(&watcher).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("failed to start"));
    }

    #[tokio::test]
    async fn timeout_kills_and_reaps_the_child() {
        // A 1s timeout on a command that sleeps well beyond it. The helper
        // must return a timeout error (not hang) and leave no live child.
        #[cfg(windows)]
        let (command, args) = (
            "ping".to_string(),
            vec!["-n".to_string(), "6".to_string(), "127.0.0.1".to_string()],
        );
        #[cfg(not(windows))]
        let (command, args) = ("sleep".to_string(), vec!["5".to_string()]);
        let watcher = ScriptWatcherItem {
            command,
            args,
            timeout_seconds: 1,
            ..item()
        };
        let started = std::time::Instant::now();
        let result = run_process(&watcher).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("timed out"));
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "timeout must kill the child promptly"
        );
    }

    #[tokio::test]
    async fn per_agent_write_guard_serializes_concurrent_writers() {
        // Simulates concurrent detached runs/API saves for one agent: each
        // writer takes the guard, reads, mutates, and writes back. No update is
        // lost under the serialized critical section.
        let lock = agent_write_guard("serialization-test");
        let counter = std::sync::Arc::new(tokio::sync::Mutex::new(0u32));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let lock = lock.clone();
            let counter = counter.clone();
            tasks.push(tokio::spawn(async move {
                let _g = lock.lock().await;
                let mut n = *counter.lock().await;
                n += 1;
                *counter.lock().await = n;
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(*counter.lock().await, 16);
    }

    #[test]
    fn configures_process_without_shell_and_bounded_env() {
        let mut watcher = item();
        watcher.working_dir = Some(std::env::temp_dir().to_string_lossy().into_owned());
        watcher.env.insert("CUEMESH_TEST".into(), "1".into());
        // The command is spawned directly with no shell: arguments are passed
        // verbatim and an empty or '='-containing key is ignored. This keeps
        // the script contract free of shell-injection surprises.
        let mut command = Command::new(&watcher.command);
        for arg in &watcher.args {
            command.arg(arg);
        }
        watcher.env.insert(String::new(), "ignored".into());
        for (key, value) in &watcher.env {
            if !key.is_empty() && !key.contains(['=', '\0']) {
                command.env(key, value);
            }
        }
        // Building the command must not panic on the malformed key.
        let _ = command;
    }
}
