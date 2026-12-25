//! Unified session token occupancy, dual-mode context compaction, rate-limit
//! resolution, protocol drift diagnostics, and bounded wire-log capture.
//!
//! Ownership contract:
//! - CueMesh owns canonical token math (`last_turn` window occupancy, never
//!   cumulative totals), compaction checkpoints (preserving full raw transcript
//!   in storage for scrollback/audit), rate-limit resolution, and diagnostics.
//! - Clients (Desktop, Web, Mobile, Live Voice) render these projections via
//!   `GET /api/v1/sessions/{id}/usage`, `POST /api/v1/sessions/{id}/compact`,
//!   `GET /api/v1/runtime/rate-limits`, `GET /api/v1/sessions/{id}/wire-log`,
//!   and `GET /api/v1/runtime/drift`.

use super::*;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Mutex as StdMutex, OnceLock};

const MAX_EXTERNAL_RATE_LIMITS_BYTES: u64 = 512 * 1024;
const MAX_RATE_LIMITS_PER_AGENT: usize = 16;
const MIN_MILLIS: i64 = 1_000_000_000_000;
const MAX_MILLIS: i64 = 4_102_444_800_000;
pub(super) const FUTURE_SLACK_MS: i64 = 5 * 60 * 1000;

const MAX_DRIFT_ENTRIES: usize = 256;
const MAX_WIRE_SESSIONS: usize = 32;
const MAX_WIRE_PREFIX_FRAMES: usize = 8;
const MAX_WIRE_BYTES_PER_SESSION: usize = 256 * 1024;
const DEFAULT_AUTO_COMPACT_THRESHOLD: u8 = 85;
const DEFAULT_KEEP_RECENT: usize = 6;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_micros: Option<i64>,
}

impl TokenUsageSnapshot {
    pub fn is_empty(&self) -> bool {
        self.input_tokens.is_none()
            && self.cached_input_tokens.is_none()
            && self.output_tokens.is_none()
            && self.reasoning_tokens.is_none()
            && self.context_used.is_none()
            && self.context_window.is_none()
    }

    pub fn effective_context_used(&self) -> Option<u64> {
        self.context_used.or(self.input_tokens)
    }

    pub fn accumulate(&mut self, delta: &TokenUsageSnapshot) {
        self.input_tokens = add_opt(self.input_tokens, delta.input_tokens);
        self.cached_input_tokens = add_opt(self.cached_input_tokens, delta.cached_input_tokens);
        self.output_tokens = add_opt(self.output_tokens, delta.output_tokens);
        self.reasoning_tokens = add_opt(self.reasoning_tokens, delta.reasoning_tokens);
        if delta.context_window.is_some() {
            self.context_window = delta.context_window;
        }
        if let Some(cost) = delta.cost_micros {
            self.cost_micros = Some(self.cost_micros.unwrap_or(0).saturating_add(cost));
        }
    }
}

fn add_opt(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        _ => left.or(right),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionConfig {
    #[serde(default = "default_true_flag")]
    pub auto_compact_enabled: bool,
    #[serde(default = "default_threshold")]
    pub auto_compact_threshold: u8,
    #[serde(default = "default_keep_recent")]
    pub keep_recent: usize,
}

fn default_true_flag() -> bool {
    true
}
fn default_threshold() -> u8 {
    DEFAULT_AUTO_COMPACT_THRESHOLD
}
fn default_keep_recent() -> usize {
    DEFAULT_KEEP_RECENT
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            auto_compact_enabled: true,
            auto_compact_threshold: DEFAULT_AUTO_COMPACT_THRESHOLD,
            keep_recent: DEFAULT_KEEP_RECENT,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionCheckpoint {
    pub count: u32,
    pub mode: String,
    pub compacted_through_seq: i64,
    pub compacted_through_id: String,
    pub messages_compacted: usize,
    pub estimated_tokens_before: u64,
    pub estimated_tokens_after: u64,
    pub saved_tokens: u64,
    pub summary: String,
    pub compacted_at: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsageState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn: Option<TokenUsageSnapshot>,
    #[serde(default)]
    pub total: TokenUsageSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_percent: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_hit_percent: Option<u8>,
    #[serde(default)]
    pub turn_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RateLimitWindow {
    pub label: String,
    pub used_percent: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedAgentRateLimits {
    pub agent_id: String,
    pub limits: Vec<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub external: bool,
}

#[derive(Clone, Debug)]
struct NativeRateLimitSnapshot {
    limits: Vec<RateLimitWindow>,
    updated_at: i64,
}

#[derive(Clone, Debug)]
pub struct ExternalRateLimitEntry {
    pub limits: Vec<RateLimitWindow>,
    pub updated_at: Option<i64>,
    pub source: Option<String>,
    pub override_native: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WireFrame {
    pub seq: u64,
    pub ts: String,
    pub direction: String,
    pub payload: String,
}

struct SessionWireBuffer {
    next_seq: u64,
    prefix: Vec<WireFrame>,
    ring: VecDeque<WireFrame>,
    bytes: usize,
    last_touched: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriftDiagnostic {
    pub agent: String,
    pub kind: String,
    pub shape: String,
    pub first_seen_at: String,
}

#[derive(Default)]
struct RuntimeTelemetry {
    native_rate_limits: HashMap<String, NativeRateLimitSnapshot>,
    drift_seen: HashSet<(String, String, String)>,
    drift_entries: Vec<DriftDiagnostic>,
    wire_clock: u64,
    wire_sessions: HashMap<String, SessionWireBuffer>,
}

static TELEMETRY: OnceLock<StdMutex<RuntimeTelemetry>> = OnceLock::new();

fn telemetry() -> &'static StdMutex<RuntimeTelemetry> {
    TELEMETRY.get_or_init(|| StdMutex::new(RuntimeTelemetry::default()))
}

pub fn default_context_window_for_model(model: Option<&str>) -> u64 {
    let s = model.unwrap_or("").trim().to_ascii_lowercase();
    if s.contains("gemini") {
        return 1_000_000;
    }
    if s.contains("[1m]") || s.contains("1m") {
        return 1_000_000;
    }
    if s.contains("gpt-6") {
        return 400_000;
    }
    if s.contains("gpt-5") || s.contains("codex") {
        return 272_000;
    }
    if s.contains("claude") || s == "sonnet" || s == "opus" || s == "haiku" {
        return 200_000;
    }
    if s.contains("o3") || s.contains("o4") || s.contains("o1") {
        return 200_000;
    }
    if s.contains("deepseek") || s.contains("qwen") || s.contains("glm") || s.contains("kimi") {
        return 128_000;
    }
    200_000
}

pub fn compute_used_percent(used: Option<u64>, window: Option<u64>) -> Option<u8> {
    let u = used?;
    let w = window.filter(|w| *w > 0)?;
    let ratio = ((u as f64 / w as f64) * 100.0).round();
    Some(ratio.clamp(0.0, 100.0) as u8)
}

pub fn compute_cache_hit_percent(input: Option<u64>, cached: Option<u64>) -> Option<u8> {
    let total_in = input.filter(|v| *v > 0)?;
    let hit = cached?;
    let ratio = ((hit as f64 / total_in as f64) * 100.0).round();
    Some(ratio.clamp(0.0, 100.0) as u8)
}

pub fn record_drift(agent: &str, kind: &str, shape: Option<&str>) {
    let shape_str = shape.unwrap_or("unknown").trim();
    let key = (
        agent.trim().to_string(),
        kind.trim().to_string(),
        shape_str.to_string(),
    );
    let Ok(mut guard) = telemetry().lock() else {
        return;
    };
    if guard.drift_entries.len() >= MAX_DRIFT_ENTRIES || !guard.drift_seen.insert(key.clone()) {
        return;
    }
    guard.drift_entries.push(DriftDiagnostic {
        agent: key.0,
        kind: key.1,
        shape: key.2,
        first_seen_at: now(),
    });
}

pub fn list_drift_diagnostics() -> Vec<DriftDiagnostic> {
    telemetry()
        .lock()
        .map(|g| g.drift_entries.clone())
        .unwrap_or_default()
}

pub fn append_wire_frame(session_id: &str, direction: &str, raw: &str) {
    let clean_sid = session_id.trim();
    if clean_sid.is_empty() {
        return;
    }
    let redacted = redact_wire_payload(raw);
    let frame_bytes = redacted.len() + 64;
    let Ok(mut guard) = telemetry().lock() else {
        return;
    };
    guard.wire_clock = guard.wire_clock.saturating_add(1);
    let clock = guard.wire_clock;

    if !guard.wire_sessions.contains_key(clean_sid)
        && guard.wire_sessions.len() >= MAX_WIRE_SESSIONS
    {
        if let Some(oldest_key) = guard
            .wire_sessions
            .iter()
            .min_by_key(|(_, buf)| buf.last_touched)
            .map(|(k, _)| k.clone())
        {
            guard.wire_sessions.remove(&oldest_key);
        }
    }

    let entry = guard
        .wire_sessions
        .entry(clean_sid.to_string())
        .or_insert_with(|| SessionWireBuffer {
            next_seq: 0,
            prefix: Vec::with_capacity(MAX_WIRE_PREFIX_FRAMES),
            ring: VecDeque::new(),
            bytes: 0,
            last_touched: clock,
        });
    entry.last_touched = clock;
    entry.next_seq = entry.next_seq.saturating_add(1);
    let frame = WireFrame {
        seq: entry.next_seq,
        ts: now(),
        direction: direction.to_string(),
        payload: redacted,
    };

    if entry.prefix.len() < MAX_WIRE_PREFIX_FRAMES {
        entry.bytes = entry.bytes.saturating_add(frame_bytes);
        entry.prefix.push(frame);
        return;
    }

    entry.bytes = entry.bytes.saturating_add(frame_bytes);
    entry.ring.push_back(frame);
    while entry.bytes > MAX_WIRE_BYTES_PER_SESSION {
        let Some(dropped) = entry.ring.pop_front() else {
            break;
        };
        entry.bytes = entry.bytes.saturating_sub(dropped.payload.len() + 64);
    }
}

pub fn get_session_wire_log(session_id: &str) -> Vec<WireFrame> {
    let Ok(guard) = telemetry().lock() else {
        return Vec::new();
    };
    let Some(buf) = guard.wire_sessions.get(session_id) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(buf.prefix.len() + buf.ring.len());
    out.extend(buf.prefix.iter().cloned());
    out.extend(buf.ring.iter().cloned());
    out
}

fn redact_wire_payload(raw: &str) -> String {
    let bounded: String = raw.trim().chars().take(4096).collect();
    let mut cleaned = redact_secrets(&bounded);
    if let Ok(mut val) = serde_json::from_str::<Value>(&cleaned) {
        redact_json_secrets(&mut val);
        if let Ok(serialized) = serde_json::to_string(&val) {
            cleaned = serialized;
        }
    }
    cleaned
}

fn redact_json_secrets(val: &mut Value) {
    match val {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                let low = k.to_ascii_lowercase();
                if low == "env"
                    || low.contains("token")
                    || low.contains("secret")
                    || low.contains("api_key")
                    || low.contains("apikey")
                    || low.contains("authorization")
                    || low.contains("password")
                {
                    *v = Value::String("[REDACTED]".into());
                } else {
                    redact_json_secrets(v);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                redact_json_secrets(item);
            }
        }
        _ => {}
    }
}

pub fn record_native_rate_limits(agent_id: &str, limits: Vec<RateLimitWindow>) {
    if limits.is_empty() {
        return;
    }
    let clean = agent_id.trim().to_string();
    if clean.is_empty() {
        return;
    }
    if let Ok(mut guard) = telemetry().lock() {
        guard.native_rate_limits.insert(
            clean,
            NativeRateLimitSnapshot {
                limits: limits.into_iter().take(MAX_RATE_LIMITS_PER_AGENT).collect(),
                updated_at: Utc::now().timestamp_millis(),
            },
        );
    }
}

pub fn parse_codex_rate_limits(params: &Value) -> Vec<RateLimitWindow> {
    let mut out = Vec::new();
    let bucket = params.get("rateLimits").unwrap_or(params);
    let label_prefix = bucket
        .get("limitName")
        .or_else(|| bucket.get("limitId"))
        .and_then(Value::as_str)
        .unwrap_or("codex");
    for key in ["primary", "secondary"] {
        let Some(window) = bucket.get(key) else {
            continue;
        };
        if window.is_null() {
            continue;
        }
        let Some(used) = window.get("usedPercent").and_then(Value::as_f64) else {
            record_drift("codex", "rate_limits", Some(key));
            continue;
        };
        let duration = match window.get("windowDurationMins").and_then(Value::as_u64) {
            Some(mins) if mins > 0 && mins % 1440 == 0 => format!("{}d", mins / 1440),
            Some(mins) if mins > 0 && mins % 60 == 0 => format!("{}h", mins / 60),
            Some(mins) if mins > 0 => format!("{mins}m"),
            _ => key.to_string(),
        };
        let resets_at = window.get("resetsAt").and_then(Value::as_i64).map(|ts| {
            if ts < MIN_MILLIS {
                ts.saturating_mul(1000)
            } else {
                ts
            }
        });
        out.push(RateLimitWindow {
            label: format!("{label_prefix} ({duration})"),
            used_percent: used.clamp(0.0, 100.0),
            resets_at,
            detail: None,
        });
    }
    out
}

pub fn parse_claude_rate_limits(row: &Value) -> Vec<RateLimitWindow> {
    let mut out = Vec::new();
    let info = row.get("rate_limit_info").unwrap_or(row);
    if let Some(windows) = info.get("unifiedWindows").and_then(Value::as_object) {
        for (name, w) in windows {
            let Some(util) = w
                .get("utilization")
                .and_then(Value::as_f64)
                .or_else(|| w.get("usedPercent").and_then(Value::as_f64))
            else {
                record_drift("claude", "rate_limit_event", Some("unifiedWindows"));
                continue;
            };
            let pct = if util <= 1.0 && w.get("utilization").is_some() {
                util * 100.0
            } else {
                util
            };
            let resets_at = w.get("resetsAt").and_then(Value::as_i64).map(|ts| {
                if ts < MIN_MILLIS {
                    ts.saturating_mul(1000)
                } else {
                    ts
                }
            });
            out.push(RateLimitWindow {
                label: name.replace('_', " "),
                used_percent: pct.clamp(0.0, 100.0),
                resets_at,
                detail: None,
            });
        }
    }
    out
}

/// Resolve an agent's rate limits with Verre's rule:
/// - External feed with `override_native: true` always wins.
/// - Otherwise the newer timestamp wins (with >5m future clock skew rejected).
/// - Either source fills in when the other is missing.
pub fn resolve_agent_rate_limits(
    agent_id: &str,
    native: Option<(&[RateLimitWindow], i64)>,
    external: Option<&ExternalRateLimitEntry>,
    now_ms: i64,
) -> ResolvedAgentRateLimits {
    let valid_ext_ts = |ts: Option<i64>| {
        ts.filter(|v| (MIN_MILLIS..=MAX_MILLIS).contains(v) && *v <= now_ms + FUTURE_SLACK_MS)
    };
    let native_list = native.map(|(l, _)| l).unwrap_or(&[]);
    let native_ts = native.map(|(_, ts)| ts);

    if let Some(ext) = external {
        let ext_ts = valid_ext_ts(ext.updated_at);
        let ext_wins = ext.override_native
            || native_list.is_empty()
            || matches!((ext_ts, native_ts), (Some(e), Some(n)) if e >= n)
            || (ext_ts.is_some() && native_ts.is_none());
        if ext_wins && !ext.limits.is_empty() {
            return ResolvedAgentRateLimits {
                agent_id: agent_id.to_string(),
                limits: ext.limits.clone(),
                updated_at: ext_ts,
                source: ext.source.clone(),
                external: true,
            };
        }
    }

    ResolvedAgentRateLimits {
        agent_id: agent_id.to_string(),
        limits: native_list.to_vec(),
        updated_at: native_ts,
        source: None,
        external: false,
    }
}

/// Resolve the active agent's rate-limit windows from the native stream
/// telemetry and the external feed, using the same precedence as the API.
pub(super) fn resolve_limits_for_agent(
    state: &AppState,
    agent_id: &str,
) -> ResolvedAgentRateLimits {
    let now_ms = Utc::now().timestamp_millis();
    let native_snapshot = telemetry()
        .lock()
        .ok()
        .and_then(|g| g.native_rate_limits.get(agent_id).cloned());
    let external_map = external_rate_limits_path(state)
        .map(|p| load_external_rate_limits_feed(&p))
        .unwrap_or_default();
    let native_ref = native_snapshot
        .as_ref()
        .map(|s| (s.limits.as_slice(), s.updated_at));
    resolve_agent_rate_limits(agent_id, native_ref, external_map.get(agent_id), now_ms)
}

pub fn load_external_rate_limits_feed(path: &FsPath) -> BTreeMap<String, ExternalRateLimitEntry> {
    let mut out = BTreeMap::new();
    let Ok(meta) = std::fs::metadata(path) else {
        return out;
    };
    if !meta.is_file() || meta.len() > MAX_EXTERNAL_RATE_LIMITS_BYTES {
        return out;
    }
    let Ok(raw) = std::fs::read_to_string(path) else {
        return out;
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return out;
    };
    let feed_updated = val.get("updatedAt").and_then(Value::as_i64);
    let Some(agents) = val.get("agents").and_then(Value::as_object) else {
        return out;
    };
    for (agent_id, entry) in agents {
        let Some(raw_limits) = entry.get("limits").and_then(Value::as_array) else {
            continue;
        };
        let mut limits = Vec::new();
        for item in raw_limits.iter().take(MAX_RATE_LIMITS_PER_AGENT) {
            let Some(label) = item
                .get("label")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let Some(used) = item.get("usedPercent").and_then(Value::as_f64) else {
                continue;
            };
            limits.push(RateLimitWindow {
                label: label.chars().take(64).collect(),
                used_percent: used.clamp(0.0, 100.0),
                resets_at: item.get("resetsAt").and_then(Value::as_i64),
                detail: item
                    .get("detail")
                    .and_then(Value::as_str)
                    .map(|s| s.trim().chars().take(160).collect()),
            });
        }
        if limits.is_empty() {
            continue;
        }
        out.insert(
            agent_id.clone(),
            ExternalRateLimitEntry {
                limits,
                updated_at: entry
                    .get("updatedAt")
                    .and_then(Value::as_i64)
                    .or(feed_updated),
                source: entry
                    .get("source")
                    .and_then(Value::as_str)
                    .map(|s| s.trim().chars().take(64).collect()),
                override_native: entry
                    .get("override")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            },
        );
    }
    out
}

fn usage_scope(session_id: &str) -> String {
    format!("session:{session_id}:usage")
}

fn compaction_scope(session_id: &str) -> String {
    format!("session:{session_id}:compaction")
}

fn compaction_config_scope(session_id: &str) -> String {
    format!("session:{session_id}:compaction_config")
}

pub(super) async fn load_session_usage(state: &AppState, session_id: &str) -> SessionUsageState {
    match state.store.settings(&usage_scope(session_id)).await {
        Ok((_, val)) if !val.is_null() => serde_json::from_value(val).unwrap_or_default(),
        _ => SessionUsageState::default(),
    }
}

pub(super) async fn load_compaction_checkpoint(
    state: &AppState,
    session_id: &str,
) -> Option<CompactionCheckpoint> {
    match state.store.settings(&compaction_scope(session_id)).await {
        Ok((_, val)) if !val.is_null() => serde_json::from_value(val).ok(),
        _ => None,
    }
}

pub(super) async fn load_compaction_config(state: &AppState, session_id: &str) -> CompactionConfig {
    match state
        .store
        .settings(&compaction_config_scope(session_id))
        .await
    {
        Ok((_, val)) if !val.is_null() => serde_json::from_value(val).unwrap_or_default(),
        _ => CompactionConfig::default(),
    }
}

/// Record normalized token usage for a turn, persist on the session, emit
/// `session.usage.updated`, and trigger auto-compaction when the threshold is
/// reached.
pub(super) async fn record_turn_usage(
    state: &AppState,
    session_id: &str,
    provider: Option<&str>,
    model: Option<&str>,
    last_turn: TokenUsageSnapshot,
    total_override: Option<TokenUsageSnapshot>,
    emit_sse: bool,
) -> SessionUsageState {
    let scope = usage_scope(session_id);
    let (revision, raw) = state
        .store
        .settings(&scope)
        .await
        .unwrap_or((0, Value::Null));
    let mut current: SessionUsageState = if raw.is_null() {
        SessionUsageState::default()
    } else {
        serde_json::from_value(raw).unwrap_or_default()
    };

    if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
        current.model = Some(m.to_string());
    }
    if let Some(p) = provider.map(str::trim).filter(|s| !s.is_empty()) {
        current.provider = Some(p.to_string());
    }

    let resolved_window = last_turn
        .context_window
        .or_else(|| total_override.as_ref().and_then(|t| t.context_window))
        .or(current.context_window)
        .unwrap_or_else(|| default_context_window_for_model(current.model.as_deref()));

    let mut normalized_turn = last_turn;
    if normalized_turn.context_window.is_none() {
        normalized_turn.context_window = Some(resolved_window);
    }

    if let Some(mut total) = total_override {
        if total.context_window.is_none() {
            total.context_window = Some(resolved_window);
        }
        current.total = total;
    } else if !normalized_turn.is_empty() {
        current.total.accumulate(&normalized_turn);
    }

    let context_used = normalized_turn
        .effective_context_used()
        .or(current.context_used);
    current.context_used = context_used;
    current.context_window = Some(resolved_window);
    current.used_percent = compute_used_percent(context_used, Some(resolved_window));
    current.cache_hit_percent = compute_cache_hit_percent(
        normalized_turn.input_tokens,
        normalized_turn.cached_input_tokens,
    );
    current.last_turn = Some(normalized_turn);
    current.turn_count = current.turn_count.saturating_add(1);
    current.updated_at = Some(now());

    if let Ok(val) = serde_json::to_value(&current) {
        let _ = state
            .store
            .merge_settings(&scope, revision, val.clone())
            .await;
        if emit_sse {
            let _ = state
                .store
                .append_event(&event(session_id, "session.usage.updated", val))
                .await;
        }
    }

    // Check auto-compact threshold asynchronously without blocking turn completion.
    if let Some(pct) = current.used_percent {
        let cfg = load_compaction_config(state, session_id).await;
        if cfg.auto_compact_enabled && pct >= cfg.auto_compact_threshold {
            let state_clone = state.clone();
            let sid = session_id.to_string();
            let keep_recent = cfg.keep_recent;
            tokio::spawn(async move {
                let _ =
                    compact_session_managed(&state_clone, &sid, keep_recent, None, "auto").await;
            });
        }
    }

    current
}

/// Apply an existing compaction checkpoint to a session's message history for
/// LLM prompt construction without altering the full stored transcript.
pub(super) async fn apply_compaction_checkpoint(
    state: &AppState,
    session_id: &str,
    history: &[MessageRecord],
) -> (Vec<MessageRecord>, Option<CompactionCheckpoint>) {
    let Some(cp) = load_compaction_checkpoint(state, session_id).await else {
        return (history.to_vec(), None);
    };
    let tail: Vec<MessageRecord> = history
        .iter()
        .filter(|m| m.seq > cp.compacted_through_seq)
        .cloned()
        .collect();
    if tail.len() == history.len() {
        return (history.to_vec(), Some(cp));
    }
    let mut out = Vec::with_capacity(tail.len() + 1);
    out.push(MessageRecord {
        id: format!("compact_cp_{}", cp.count),
        session_id: session_id.to_string(),
        seq: cp.compacted_through_seq,
        role: "assistant".to_string(),
        content: format!(
            "[Compacted Context Checkpoint ({} earlier turns summarized)]\n{}",
            cp.messages_compacted, cp.summary
        ),
        context: Some(json!({ "kind": "compact_summary", "count": cp.count })),
        created_at: cp.compacted_at.clone(),
    });
    out.extend(tail);
    (out, Some(cp))
}

fn is_system_noise_message(msg: &MessageRecord) -> bool {
    let c = msg.content.as_str();
    c.contains("[HEARTBEAT_OK]")
        || c.starts_with("[Proactive Check-in")
        || c.contains("World Sensor Snapshot:")
}

/// Deterministic structured extractive compaction summary (fast, offline-safe,
/// preserves decisions, file paths, errors, and recent conclusions).
pub fn build_structured_compaction_summary(
    older: &[MessageRecord],
    previous_summary: Option<&str>,
    instructions: Option<&str>,
) -> String {
    let mut user_goals = Vec::<String>::new();
    let mut assistant_outcomes = Vec::<String>::new();
    let mut file_refs = Vec::<String>::new();
    let mut seen_refs = HashSet::<String>::new();

    for msg in older {
        if is_system_noise_message(msg) {
            continue;
        }
        let clean = msg.content.trim();
        if clean.is_empty() {
            continue;
        }
        // Extract backticked paths/identifiers/commands as high-signal anchors.
        let mut rest = clean;
        while let Some(start) = rest.find('`') {
            let after = &rest[start + 1..];
            let Some(end) = after.find('`') else {
                break;
            };
            let tok = after[..end].trim();
            if tok.len() >= 3
                && tok.len() <= 96
                && (tok.contains('/')
                    || tok.contains('\\')
                    || tok.contains('.')
                    || tok.contains('_'))
                && seen_refs.insert(tok.to_string())
                && file_refs.len() < 18
            {
                file_refs.push(tok.to_string());
            }
            rest = &after[end + 1..];
        }

        let first_line = clean
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or(clean)
            .trim();
        let snippet: String = first_line.chars().take(180).collect();
        if msg.role == "user" {
            user_goals.push(snippet);
        } else {
            assistant_outcomes.push(snippet);
        }
    }

    let mut out = String::new();
    if let Some(prev) = previous_summary.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str("### Prior Checkpoint\n");
        out.push_str(&prev.chars().take(900).collect::<String>());
        out.push_str("\n\n");
    }
    if let Some(focus) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str(&format!("### Compaction Focus\n- {focus}\n\n"));
    }
    if !user_goals.is_empty() {
        out.push_str("### User Requests & Goals\n");
        for item in user_goals.iter().rev().take(8).rev() {
            out.push_str(&format!("- {item}\n"));
        }
        out.push('\n');
    }
    if !assistant_outcomes.is_empty() {
        out.push_str("### Completed Work & Decisions\n");
        for item in assistant_outcomes.iter().rev().take(8).rev() {
            out.push_str(&format!("- {item}\n"));
        }
        out.push('\n');
    }
    if !file_refs.is_empty() {
        out.push_str("### Referenced Files & Symbols\n");
        out.push_str(
            &file_refs
                .iter()
                .map(|r| format!("`{r}`"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        out.push('\n');
    }
    if out.trim().is_empty() {
        out.push_str("Earlier conversation turns were compacted to preserve context budget.");
    }
    out.chars().take(2800).collect()
}

pub(super) async fn compact_session_managed(
    state: &AppState,
    session_id: &str,
    keep_recent: usize,
    instructions: Option<&str>,
    mode: &str,
) -> Result<CompactionCheckpoint, ServerError> {
    let keep = keep_recent.clamp(2, 24);
    let messages = state.store.list_messages(session_id).await?;
    let existing_cp = load_compaction_checkpoint(state, session_id).await;
    let prev_seq = existing_cp
        .as_ref()
        .map(|c| c.compacted_through_seq)
        .unwrap_or(-1);

    let uncompacted: Vec<MessageRecord> =
        messages.into_iter().filter(|m| m.seq > prev_seq).collect();

    if uncompacted.len() <= keep {
        if let Some(cp) = existing_cp {
            return Ok(cp);
        }
        return Err(ServerError::InvalidRequest(format!(
            "Session has only {} turns; nothing to compact yet (keeping recent {keep})",
            uncompacted.len()
        )));
    }

    let split_idx = uncompacted.len() - keep;
    let to_compact = &uncompacted[..split_idx];
    let tail = &uncompacted[split_idx..];

    let before_tokens: u64 = to_compact
        .iter()
        .chain(tail.iter())
        .map(|m| estimate_tokens(&m.content).max(1) as u64)
        .sum::<u64>()
        + existing_cp
            .as_ref()
            .map(|c| estimate_tokens(&c.summary).max(0) as u64)
            .unwrap_or(0);

    let summary = build_structured_compaction_summary(
        to_compact,
        existing_cp.as_ref().map(|c| c.summary.as_str()),
        instructions,
    );

    let after_tokens: u64 = (estimate_tokens(&summary).max(1) as u64)
        + tail
            .iter()
            .map(|m| estimate_tokens(&m.content).max(1) as u64)
            .sum::<u64>();
    let saved_tokens = before_tokens.saturating_sub(after_tokens);

    let last_compacted = to_compact.last().expect("split_idx > 0");
    let checkpoint = CompactionCheckpoint {
        count: existing_cp.as_ref().map(|c| c.count + 1).unwrap_or(1),
        mode: mode.to_string(),
        compacted_through_seq: last_compacted.seq,
        compacted_through_id: last_compacted.id.clone(),
        messages_compacted: existing_cp
            .as_ref()
            .map(|c| c.messages_compacted)
            .unwrap_or(0)
            + to_compact.len(),
        estimated_tokens_before: before_tokens,
        estimated_tokens_after: after_tokens,
        saved_tokens,
        summary,
        compacted_at: now(),
    };

    let scope = compaction_scope(session_id);
    let (rev, _) = state
        .store
        .settings(&scope)
        .await
        .unwrap_or((0, Value::Null));
    let cp_val = serde_json::to_value(&checkpoint)?;
    state
        .store
        .merge_settings(&scope, rev, cp_val.clone())
        .await?;

    // Refresh the session's reported `context_used` down to `after_tokens` so
    // the UI occupancy gauge immediately reflects the reclaimed context window.
    let u_scope = usage_scope(session_id);
    let (u_rev, u_raw) = state
        .store
        .settings(&u_scope)
        .await
        .unwrap_or((0, Value::Null));
    let mut usage_state: SessionUsageState = if u_raw.is_null() {
        SessionUsageState::default()
    } else {
        serde_json::from_value(u_raw).unwrap_or_default()
    };
    let window = usage_state
        .context_window
        .unwrap_or_else(|| default_context_window_for_model(usage_state.model.as_deref()));
    usage_state.context_used = Some(after_tokens);
    usage_state.context_window = Some(window);
    usage_state.used_percent = compute_used_percent(Some(after_tokens), Some(window));
    usage_state.updated_at = Some(now());
    if let Ok(u_val) = serde_json::to_value(&usage_state) {
        let _ = state
            .store
            .merge_settings(&u_scope, u_rev, u_val.clone())
            .await;
        let _ = state
            .store
            .append_event(&event(session_id, "session.usage.updated", u_val))
            .await;
    }

    let _ = state
        .store
        .append_event(&event(session_id, "session.compacted", cp_val))
        .await;

    Ok(checkpoint)
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct CompactSessionRequest {
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub keep_recent: Option<usize>,
    #[serde(default)]
    pub instructions: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct UpdateCompactionConfigRequest {
    #[serde(default)]
    pub auto_compact_enabled: Option<bool>,
    #[serde(default)]
    pub auto_compact_threshold: Option<u8>,
    #[serde(default)]
    pub keep_recent: Option<usize>,
}

pub(super) async fn get_session_usage_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_session(&state, &id).await?;
    let mut usage = load_session_usage(&state, &id).await;
    let compaction = load_compaction_checkpoint(&state, &id).await;
    let config = load_compaction_config(&state, &id).await;

    // If no live turn usage has been reported yet, estimate current context from stored messages.
    if usage.context_used.is_none() {
        let messages = state.store.list_messages(&id).await.unwrap_or_default();
        if !messages.is_empty() {
            let (effective, _) = apply_compaction_checkpoint(&state, &id, &messages).await;
            let est: u64 = effective
                .iter()
                .map(|m| estimate_tokens(&m.content).max(1) as u64)
                .sum();
            let window = usage
                .context_window
                .unwrap_or_else(|| default_context_window_for_model(usage.model.as_deref()));
            usage.context_used = Some(est);
            usage.context_window = Some(window);
            usage.used_percent = compute_used_percent(Some(est), Some(window));
        }
    }

    let limits = resolve_limits_for_agent(&state, &session.agent_id);
    Ok(Json(json!({
        "sessionId": id,
        "agentId": session.agent_id,
        "usage": usage,
        "compaction": compaction,
        "config": config,
        "rateLimits": limits,
    })))
}

pub(super) async fn patch_compaction_config_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Json(req): Json<UpdateCompactionConfigRequest>,
) -> Result<Json<CompactionConfig>, ServerError> {
    ensure_session(&state, &id).await?;
    let scope = compaction_config_scope(&id);
    let (rev, _) = state
        .store
        .settings(&scope)
        .await
        .unwrap_or((0, Value::Null));
    let mut cfg = load_compaction_config(&state, &id).await;
    if let Some(enabled) = req.auto_compact_enabled {
        cfg.auto_compact_enabled = enabled;
    }
    if let Some(threshold) = req.auto_compact_threshold {
        cfg.auto_compact_threshold = threshold.clamp(50, 98);
    }
    if let Some(keep) = req.keep_recent {
        cfg.keep_recent = keep.clamp(2, 24);
    }
    state
        .store
        .merge_settings(&scope, rev, serde_json::to_value(&cfg)?)
        .await?;
    Ok(Json(cfg))
}

pub(super) async fn compact_session_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Json(req): Json<CompactSessionRequest>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_session(&state, &id).await?;
    let cfg = load_compaction_config(&state, &id).await;
    let keep = req.keep_recent.unwrap_or(cfg.keep_recent);
    let mode = req
        .mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("managed");

    let checkpoint =
        compact_session_managed(&state, &session.id, keep, req.instructions.as_deref(), mode)
            .await?;
    let usage = load_session_usage(&state, &session.id).await;
    Ok(Json(json!({
        "ok": true,
        "sessionId": session.id,
        "compaction": checkpoint,
        "usage": usage,
    })))
}

fn external_rate_limits_path(state: &AppState) -> Option<PathBuf> {
    state
        .manifest_dir
        .as_deref()
        .map(|d| d.join("rate-limits.json"))
}

pub(super) fn is_agent_quota_exhausted_with_config(
    state: &AppState,
    agent_id: &str,
    config: crate::rate_limit_hold::HoldConfig,
) -> bool {
    let now_ms = Utc::now().timestamp_millis();
    let resolved = resolve_limits_for_agent(state, agent_id);
    crate::rate_limit_hold::has_active_exhausted_window(&resolved, config, now_ms)
}

#[cfg(test)]
pub(super) fn is_agent_quota_exhausted(state: &AppState, agent_id: &str) -> bool {
    is_agent_quota_exhausted_with_config(
        state,
        agent_id,
        crate::rate_limit_hold::HoldConfig::default(),
    )
}

pub(super) async fn get_rate_limits_handler(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let now_ms = Utc::now().timestamp_millis();
    let native_map = telemetry()
        .lock()
        .map(|g| g.native_rate_limits.clone())
        .unwrap_or_default();
    let external_map = external_rate_limits_path(&state)
        .map(|p| load_external_rate_limits_feed(&p))
        .unwrap_or_default();

    let mut ids = HashSet::<String>::new();
    for a in &state.directory.team().agents {
        ids.insert(a.id.clone());
    }
    for k in native_map.keys() {
        ids.insert(k.clone());
    }
    for k in external_map.keys() {
        ids.insert(k.clone());
    }

    let mut agents = Vec::new();
    for id in ids {
        let native_ref = native_map
            .get(&id)
            .map(|s| (s.limits.as_slice(), s.updated_at));
        let resolved = resolve_agent_rate_limits(&id, native_ref, external_map.get(&id), now_ms);
        if !resolved.limits.is_empty() {
            agents.push(resolved);
        }
    }
    agents.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
    Ok(Json(json!({ "agents": agents })))
}

pub(super) async fn get_session_wire_log_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &id).await?;
    let frames = get_session_wire_log(&id);
    Ok(Json(json!({
        "sessionId": id,
        "count": frames.len(),
        "frames": frames,
    })))
}

pub(super) async fn get_drift_diagnostics_handler(
    accounts::ScopedState(_state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let items = list_drift_diagnostics();
    Ok(Json(json!({
        "count": items.len(),
        "diagnostics": items,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_occupancy_uses_last_turn_not_cumulative_total() {
        let turn1 = TokenUsageSnapshot {
            input_tokens: Some(40_000),
            cached_input_tokens: Some(30_000),
            output_tokens: Some(1_000),
            context_window: Some(200_000),
            ..Default::default()
        };
        assert_eq!(
            compute_used_percent(turn1.effective_context_used(), turn1.context_window),
            Some(20)
        );
        assert_eq!(
            compute_cache_hit_percent(turn1.input_tokens, turn1.cached_input_tokens),
            Some(75)
        );

        let mut total = TokenUsageSnapshot::default();
        for _ in 0..8 {
            total.accumulate(&turn1);
        }
        // Total input is 320k (>200k), whereas true window occupancy stays 20% from last_turn.
        assert_eq!(total.input_tokens, Some(320_000));
        assert_eq!(
            compute_used_percent(turn1.effective_context_used(), turn1.context_window),
            Some(20)
        );
    }

    #[test]
    fn rate_limit_resolver_honors_override_and_rejects_future_skew() {
        let now_ms = 1_750_000_000_000i64;
        let native = vec![RateLimitWindow {
            label: "codex (5h)".into(),
            used_percent: 22.0,
            resets_at: None,
            detail: None,
        }];
        let future_ext = ExternalRateLimitEntry {
            limits: vec![RateLimitWindow {
                label: "ext".into(),
                used_percent: 99.0,
                resets_at: None,
                detail: None,
            }],
            updated_at: Some(now_ms + FUTURE_SLACK_MS + 60_000),
            source: Some("clock-skewed".into()),
            override_native: false,
        };
        let resolved = resolve_agent_rate_limits(
            "codex",
            Some((&native, now_ms - 10_000)),
            Some(&future_ext),
            now_ms,
        );
        assert!(!resolved.external);
        assert_eq!(resolved.limits[0].label, "codex (5h)");

        let override_ext = ExternalRateLimitEntry {
            override_native: true,
            ..future_ext
        };
        let resolved_override = resolve_agent_rate_limits(
            "codex",
            Some((&native, now_ms)),
            Some(&override_ext),
            now_ms,
        );
        assert!(resolved_override.external);
        assert_eq!(resolved_override.limits[0].label, "ext");
    }

    #[test]
    fn wire_log_redacts_secrets_and_preserves_handshake_prefix() {
        let sid = format!("test_wire_{}", Uuid::new_v4().simple());
        append_wire_frame(
            &sid,
            "tx",
            r#"{"method":"initialize","env":{"API_KEY":"secret123"},"token":"tok_abc"}"#,
        );
        for i in 0..40 {
            append_wire_frame(
                &sid,
                "rx",
                &format!(r#"{{"seq":{i},"data":"{}"}}"#, "x".repeat(8000)),
            );
        }
        let frames = get_session_wire_log(&sid);
        assert!(!frames.is_empty());
        assert_eq!(frames[0].seq, 1);
        assert!(frames[0].payload.contains("[REDACTED]"));
        assert!(!frames[0].payload.contains("secret123"));
        assert!(!frames[0].payload.contains("tok_abc"));
    }

    #[test]
    fn structured_compaction_summary_preserves_anchors_and_skips_heartbeats() {
        let msgs = vec![
            MessageRecord {
                id: "m1".into(),
                session_id: "s1".into(),
                seq: 1,
                role: "user".into(),
                content: "Inspect `src/live_call.rs` and fix voice dispatch".into(),
                context: None,
                created_at: now(),
            },
            MessageRecord {
                id: "m2".into(),
                session_id: "s1".into(),
                seq: 2,
                role: "assistant".into(),
                content: "[HEARTBEAT_OK]".into(),
                context: None,
                created_at: now(),
            },
            MessageRecord {
                id: "m3".into(),
                session_id: "s1".into(),
                seq: 3,
                role: "assistant".into(),
                content:
                    "Found head-of-line queue blocking in `crates/cuemesh-server/src/live_call.rs`."
                        .into(),
                context: None,
                created_at: now(),
            },
        ];
        let summary = build_structured_compaction_summary(&msgs, None, None);
        assert!(summary.contains("src/live_call.rs"));
        assert!(!summary.contains("HEARTBEAT_OK"));
    }
}
