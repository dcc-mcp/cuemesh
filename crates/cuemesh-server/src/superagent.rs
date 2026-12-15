//! Unified Super Agent Orchestration Layer built natively on CueMesh v0.9.0:
//! - Account-scoped via `accounts::ScopedState` (ADR 0008)
//! - Native durable runs via `conversations::enqueue_admitted_turn` with ADR 0006
//!   (`parent_run_id` cascade cancel) and ADR 0007 (`goal` limits)
//! - Closed-loop integration with `evolution_engine` (Gear ACE/GEPA/RRSI/OPRO/DarwinX/Curriculum):
//!   - Reads **ONLY reviewed, explicitly promoted** `ExecutionPlaybook` strategies & `skills` suggestions
//!   - Records secret-free `ExecutionEvidence` on terminal outcomes
//!   - Feeds verified failures into the Gear `CurriculumSuite` regression benchmark
//! - Anti-recursion `CallLineage` guard (`X-CueMesh-Call-Depth`, `X-CueMesh-Call-Chain`,
//!   `X-CueMesh-Caller` -> HTTP 409 Conflict)

use crate::accounts::{self, ScopedState};
use crate::conversations::{
    self, enqueue_admitted_turn, prompt_run, request_cancel, run_output, terminal, TurnRequest,
};
use crate::{
    context_recall, custom_agents, evolution_engine, mcp_skills, now, open_session_for_agent,
    run_options, settings, AppState, ServerError,
};
use axum::extract::{Path, Query};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use cuemesh_core::platform::{AuditOutcome, Principal};
use cuemesh_evolution::{
    ExecutionEvidence, ExecutionMode, FailureClass, RunOutcome, StrategyRule,
};
use cuemesh_manifest::AgentType;
use cuemesh_persist::{Admission, GoalLimits, PersistError};
use futures_util::stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::{Duration, Instant};
use uuid::Uuid;

const SUPER_RUN_INDEX_KEY: &str = "super-runs:v1:index";
const MAX_SUPER_RUN_INDEX: usize = 200;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/super/discover", get(discover_handler))
        .route(
            "/api/v1/super/runs",
            get(list_super_runs).post(create_super_run),
        )
        .route("/api/v1/super/runs/{id}", get(get_super_run))
        .route("/api/v1/super/runs/{id}/cancel", post(cancel_super_run))
        .route("/api/v1/super/runs/{id}/events", get(super_run_events))
}

// ---------------------------------------------------------------------------
// Anti-recursion CallLineage guard
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CallLineage {
    #[serde(default)]
    pub depth: u32,
    #[serde(default)]
    pub chain: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
}

impl CallLineage {
    pub(crate) fn from_headers_and_body(headers: &HeaderMap, body: Option<Self>) -> Self {
        let mut out = body.unwrap_or_default();
        if let Some(depth) = headers
            .get("x-cuemesh-call-depth")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u32>().ok())
        {
            out.depth = out.depth.max(depth);
        }
        if let Some(raw_chain) = headers
            .get("x-cuemesh-call-chain")
            .and_then(|v| v.to_str().ok())
        {
            for item in raw_chain.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if !out.chain.iter().any(|existing| existing == item) {
                    out.chain.push(item.to_owned());
                }
            }
        }
        if out.caller.is_none() {
            out.caller = headers
                .get("x-cuemesh-caller")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if let Some(caller) = &out.caller {
            if !out.chain.iter().any(|existing| existing == caller) {
                out.chain.push(caller.clone());
            }
        }
        out
    }

    pub(crate) fn check_and_advance(
        &self,
        state: &AppState,
        target_agent: &str,
    ) -> Result<Self, ServerError> {
        let max_depth = state.harness.max_call_depth();
        let next_depth = self.depth.saturating_add(1);
        if next_depth > max_depth {
            return Err(ServerError::Conflict(format!(
                "call depth {} exceeds max_call_depth {}",
                next_depth, max_depth
            )));
        }
        if state.harness.reject_call_cycles()
            && self
                .chain
                .iter()
                .any(|entry| entry.eq_ignore_ascii_case(target_agent))
        {
            return Err(ServerError::Conflict(format!(
                "recursive call cycle detected for target agent '{target_agent}' in chain [{}]",
                self.chain.join(" -> ")
            )));
        }
        let mut next_chain = self.chain.clone();
        if !next_chain
            .iter()
            .any(|e| e.eq_ignore_ascii_case(target_agent))
        {
            next_chain.push(target_agent.to_owned());
        }
        Ok(Self {
            depth: next_depth,
            chain: next_chain,
            caller: self.caller.clone(),
        })
    }
}

// ---------------------------------------------------------------------------
// Request / Record schemas
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum SuperMode {
    #[default]
    Auto,
    Fast,
    Fanout,
    Hyra,
}

impl SuperMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Fast => "fast",
            Self::Fanout => "fanout",
            Self::Hyra => "hyra",
        }
    }

    fn to_evolution_mode(self) -> ExecutionMode {
        match self {
            Self::Auto => ExecutionMode::Auto,
            Self::Fast => ExecutionMode::Fast,
            Self::Fanout => ExecutionMode::Fanout,
            Self::Hyra => ExecutionMode::Hyra,
        }
    }

    fn from_evolution_mode(mode: ExecutionMode) -> Self {
        match mode {
            ExecutionMode::Auto => Self::Auto,
            ExecutionMode::Fast => Self::Fast,
            ExecutionMode::Fanout => Self::Fanout,
            ExecutionMode::Hyra => Self::Hyra,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct DccTargetSpec {
    #[serde(default)]
    pub app: Option<String>,
    #[serde(default)]
    pub instance_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SubagentTaskSpec {
    #[serde(default)]
    pub role: Option<String>,
    pub instruction: String,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct SuperBudget {
    #[serde(default)]
    pub max_runs: Option<i64>,
    #[serde(default)]
    pub max_subagents: Option<usize>,
    #[serde(default)]
    pub max_iterations: Option<u8>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SuperRunRequest {
    pub goal: String,
    #[serde(default)]
    pub mode: SuperMode,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub context_refs: Vec<String>,
    #[serde(default, alias = "target")]
    pub dcc_target: Option<DccTargetSpec>,
    #[serde(default)]
    pub workers: Vec<SubagentTaskSpec>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub use_evolution: Option<bool>,
    #[serde(default)]
    pub record_evidence: Option<bool>,
    #[serde(default)]
    pub intent_tag: Option<String>,
    #[serde(default)]
    pub budget: SuperBudget,
    #[serde(default)]
    pub wait: bool,
    #[serde(default)]
    pub call_lineage: Option<CallLineage>,
    #[serde(default)]
    pub source: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct EvolutionApplied {
    pub strategy_revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy_rule_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_skill_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SuperRunRecord {
    pub id: String,
    pub goal: String,
    pub intent_tag: String,
    pub requested_mode: String,
    pub effective_mode: String,
    pub status: String,
    pub primary_agent_id: String,
    pub root_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_run_id: Option<String>,
    #[serde(default)]
    pub child_run_ids: Vec<String>,
    #[serde(default)]
    pub iterations: u8,
    #[serde(default)]
    pub max_iterations: u8,
    pub call_lineage: CallLineage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evolution_applied: Option<EvolutionApplied>,
    #[serde(default)]
    pub evidence_recorded: bool,
    #[serde(default)]
    pub curriculum_case_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hydrated_context_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
}

// ---------------------------------------------------------------------------
// Discovery & Capability Routing (consulting promoted Gear strategies)
// ---------------------------------------------------------------------------

pub(crate) async fn discover_snapshot(state: &AppState) -> Result<Value, ServerError> {
    let agents = settings::agent_views(state).await?;
    let dcc_enabled = state.harness.kernel.is_enabled("dcc-capabilities");
    let dcc_instances = if dcc_enabled {
        state
            .dcc_mcp_adapter
            .live_instances()
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let dcc_profiles = if dcc_enabled {
        state.harness.dcc_profiles()
    } else {
        Vec::new()
    };
    let topology = state.harness.kernel.topology();
    let skills = mcp_skills::skill_summaries(state).await;
    let evolution = evolution_engine::summary_snapshot(state).await;
    let subscriptions_count = state
        .store
        .subscriptions()
        .await
        .map(|items| items.len())
        .unwrap_or(0);
    let recent_feed_count = list_sorted_feed(state, None, 20, false, "latest")
        .await
        .map(|items| items.len())
        .unwrap_or(0);
    let surface_snap = state.surface_bridge.snapshot().await;
    let surface_subscribers = state.surface_bridge.subscriber_count();
    let desktop_hotspots_count = surface_snap.as_ref().map(|s| s.hotspots.len()).unwrap_or(0);
    let desktop_surface = json!({
        "connected": surface_subscribers > 0 || surface_snap.is_some(),
        "subscribers": surface_subscribers,
        "app_name": surface_snap.as_ref().map(|s| s.app_name.as_str()),
        "workspace_mode": surface_snap.as_ref().and_then(|s| s.workspace_mode.as_deref()),
        "active_view": surface_snap.as_ref().and_then(|s| s.active_view.as_deref()),
        "open_tabs_count": surface_snap.as_ref().map(|s| s.open_tabs.len()).unwrap_or(0),
        "online_dccs_count": surface_snap.as_ref().map(|s| s.online_dccs.len()).unwrap_or(0),
        "hotspot_count": desktop_hotspots_count,
        "supported_actions": surface_snap
            .as_ref()
            .map(|s| s.supported_actions.clone())
            .unwrap_or_default(),
    });
    let mcp_tool_groups: Vec<String> = state
        .harness
        .kernel
        .plugin_config("mcp-server")
        .and_then(|cfg| cfg.get("tool_groups").and_then(Value::as_array).cloned())
        .map(|arr| {
            arr.into_iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_else(|| {
            vec![
                "superagent".into(),
                "feeds".into(),
                "memory".into(),
                "mesh".into(),
                "dcc".into(),
                "surface".into(),
                "artifacts".into(),
            ]
        });
    let workflows: Vec<Value> = state
        .directory
        .team()
        .workflows
        .iter()
        .map(|wf| {
            json!({
                "id": wf.id,
                "name": wf.name,
                "app": wf.app,
                "steps": wf.steps.len(),
            })
        })
        .collect();
    Ok(json!({
        "product": "CueMesh",
        "version": env!("CARGO_PKG_VERSION"),
        "profile": topology.profile,
        "harness_revision": topology.revision,
        "mcp_tool_groups": mcp_tool_groups,
        "agents": agents,
        "dcc_enabled": dcc_enabled,
        "dcc_instances": dcc_instances,
        "dcc_profiles": dcc_profiles,
        "desktop_surface": desktop_surface,
        "subscriptions_count": subscriptions_count,
        "recent_feed_count": recent_feed_count,
        "desktop_hotspots_count": desktop_hotspots_count,
        "workflows": workflows,
        "skills": skills,
        "evolution": evolution,
        "seams": topology.seams,
    }))
}

pub(crate) async fn route_agent(
    state: &AppState,
    goal: &str,
    capabilities: &[String],
    dcc_target: Option<&DccTargetSpec>,
    explicit_agent: Option<&str>,
    promoted_rule: Option<&StrategyRule>,
) -> Result<String, ServerError> {
    let directory = custom_agents::directory(state).await?;
    let is_promptable = |agent: &cuemesh_manifest::AgentManifest| {
        agent.enabled != Some(false)
            && (agent.agent_type == AgentType::ModelApi || agent.entrypoints.contains_key("acp"))
    };

    if let Some(explicit) = explicit_agent.filter(|id| !id.trim().is_empty() && *id != "auto") {
        let agent = directory
            .agent(explicit)
            .map_err(|_| ServerError::NotFound(format!("agent '{explicit}'")))?;
        if !is_promptable(agent) {
            return Err(ServerError::InvalidRequest(format!(
                "agent '{explicit}' is not promptable or disabled"
            )));
        }
        return Ok(agent.id.clone());
    }

    // 1. Honor a reviewed, explicitly promoted ExecutionPlaybook strategy rule when valid.
    if let Some(rule) = promoted_rule {
        if let Some(preferred) = &rule.preferred_agent {
            if let Ok(agent) = directory.agent(preferred) {
                if is_promptable(agent) {
                    return Ok(agent.id.clone());
                }
            }
        }
    }

    // 2. Score all enabled promptable agents by capability, role, tags, DCC target, and preference.
    let candidates: Vec<&cuemesh_manifest::AgentManifest> = directory
        .team()
        .agents
        .iter()
        .filter(|a| is_promptable(a))
        .collect();
    if candidates.is_empty() {
        return Err(ServerError::InvalidRequest(
            "no promptable agents available for routing".into(),
        ));
    }

    let goal_lower = goal.to_lowercase();
    let preferred_order: Vec<String> = state
        .harness
        .kernel
        .plugin_config("super-router")
        .and_then(|cfg| cfg.get("preferred_order").and_then(Value::as_array).cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| v.as_str().map(|s| s.to_lowercase()))
        .collect();

    let mut best: Option<(i32, String)> = None;
    for agent in candidates {
        let mut score: i32 = 0;
        let id_low = agent.id.to_lowercase();
        let desc_low = agent.description.as_deref().unwrap_or("").to_lowercase();
        let role_low = agent.role.as_deref().unwrap_or("").to_lowercase();
        let tags_low: Vec<String> = agent.tags.iter().map(|t| t.to_lowercase()).collect();

        for cap in capabilities {
            let cap_low = cap.to_lowercase();
            if id_low.contains(&cap_low) || role_low.contains(&cap_low) {
                score += 30;
            }
            if tags_low.iter().any(|t| t == &cap_low || t.contains(&cap_low)) {
                score += 25;
            }
            if desc_low.contains(&cap_low) {
                score += 10;
            }
        }
        if let Some(app) = dcc_target.and_then(|d| d.app.as_deref()) {
            let app_low = app.to_lowercase();
            if id_low.contains(&app_low)
                || role_low.contains(&app_low)
                || tags_low.iter().any(|t| t.contains(&app_low))
            {
                score += 40;
            }
        }
        if !role_low.is_empty() && goal_lower.contains(&role_low) {
            score += 20;
        }
        for tag in &tags_low {
            if tag.len() >= 2 && goal_lower.contains(tag) {
                score += 15;
            }
        }
        if let Some(pos) = preferred_order.iter().position(|p| id_low.contains(p)) {
            score += (10 - (pos as i32)).max(1);
        }
        let replace = match &best {
            None => true,
            Some((b_score, b_id)) => score > *b_score || (score == *b_score && agent.id < *b_id),
        };
        if replace {
            best = Some((score, agent.id.clone()));
        }
    }

    best.map(|(_, id)| id)
        .ok_or_else(|| ServerError::InvalidRequest("failed to route agent".into()))
}

// ---------------------------------------------------------------------------
// SuperRun persistence helpers (SQLite + Postgres parity via store.settings)
// ---------------------------------------------------------------------------

fn super_run_key(id: &str) -> String {
    format!("super-run:v1:{id}")
}

async fn save_super_run(state: &AppState, record: &SuperRunRecord) -> Result<(), ServerError> {
    let key = super_run_key(&record.id);
    for _ in 0..5 {
        let (rev, _) = state.store.settings(&key).await?;
        match state
            .store
            .merge_settings(&key, rev, serde_json::to_value(record)?)
            .await
        {
            Ok(_) => break,
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    for _ in 0..5 {
        let (rev, data) = state.store.settings(SUPER_RUN_INDEX_KEY).await?;
        let mut ids: Vec<String> = data
            .get("ids")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        if !ids.iter().any(|existing| existing == &record.id) {
            ids.insert(0, record.id.clone());
            ids.truncate(MAX_SUPER_RUN_INDEX);
            match state
                .store
                .merge_settings(SUPER_RUN_INDEX_KEY, rev, json!({ "ids": ids }))
                .await
            {
                Ok(_) => break,
                Err(PersistError::StaleRevision) => continue,
                Err(err) => return Err(err.into()),
            }
        } else {
            break;
        }
    }
    Ok(())
}

pub(crate) async fn load_super_run(
    state: &AppState,
    id: &str,
) -> Result<SuperRunRecord, ServerError> {
    let (rev, data) = state.store.settings(&super_run_key(id)).await?;
    if rev == 0 || data.is_null() {
        return Err(ServerError::NotFound(format!("super run '{id}'")));
    }
    let mut record: SuperRunRecord = serde_json::from_value(data)?;
    reconcile_super_run(state, &mut record).await?;
    Ok(record)
}

async fn reconcile_super_run(
    state: &AppState,
    record: &mut SuperRunRecord,
) -> Result<(), ServerError> {
    if terminal(&record.status) || record.child_run_ids.is_empty() {
        return Ok(());
    }
    // For `hyra` iterative refinement, terminal success/failure is determined by the
    // latest iteration while retaining prior attempts in `child_run_ids` for full provenance.
    let ids_to_check: Vec<&str> = if record.effective_mode == "hyra" {
        record.child_run_ids.last().map(String::as_str).into_iter().collect()
    } else {
        record.child_run_ids.iter().map(String::as_str).collect()
    };

    let mut all_terminal = true;
    let mut any_failed = false;
    let mut any_cancelled = false;
    let mut last_error = None;

    for run_id in ids_to_check {
        if let Some(task) = state.store.get_task(run_id).await? {
            if !terminal(&task.status) {
                all_terminal = false;
            } else if task.status == "failed" {
                any_failed = true;
                if last_error.is_none() {
                    last_error = task.last_error.clone();
                }
            } else if task.status == "cancelled" {
                any_cancelled = true;
            }
        }
    }

    if all_terminal {
        let next_status = if any_failed {
            "failed"
        } else if any_cancelled {
            "cancelled"
        } else {
            "completed"
        };
        if record.status != next_status {
            record.status = next_status.into();
            record.error = last_error;
            let ts = now();
            record.updated_at = ts.clone();
            record.completed_at = Some(ts);
            let _ = save_super_run(state, record).await;
        }
    }
    Ok(())
}

pub(crate) async fn super_run_receipt(state: &AppState, record: &SuperRunRecord) -> Value {
    let mut runs = Vec::new();
    let mut latest_output = None;
    for run_id in &record.child_run_ids {
        if let Ok(Some(task)) = state.store.get_task(run_id).await {
            let mut view = prompt_run(&task);
            if task.status == "completed" {
                if let Ok(Some(text)) = run_output(state, &task).await {
                    latest_output = Some(text.clone());
                    view["output"] = json!(text);
                }
            }
            runs.push(view);
        }
    }
    json!({
        "id": record.id,
        "goal": record.goal,
        "intent_tag": record.intent_tag,
        "requested_mode": record.requested_mode,
        "effective_mode": record.effective_mode,
        "status": record.status,
        "primary_agent_id": record.primary_agent_id,
        "root_session_id": record.root_session_id,
        "root_run_id": record.root_run_id,
        "iterations": record.iterations,
        "max_iterations": record.max_iterations,
        "call_lineage": record.call_lineage,
        "evolution_applied": record.evolution_applied,
        "evidence_recorded": record.evidence_recorded,
        "curriculum_case_ids": record.curriculum_case_ids,
        "hydrated_context_refs": record.hydrated_context_refs,
        "output": latest_output,
        "error": record.error,
        "runs": runs,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "completed_at": record.completed_at,
    })
}

// ---------------------------------------------------------------------------
// Core delegation orchestrator (Fast / Fanout / Hyra + Gear Evolution loop)
// ---------------------------------------------------------------------------

fn sanitize_intent_slug(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_sep = true;
    for b in raw.trim().bytes() {
        let ch = b as char;
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_sep = false;
        } else if matches!(ch, '-' | '_' | '.' | '/') && !prev_sep {
            out.push(ch);
            prev_sep = true;
        } else if !prev_sep {
            out.push('-');
            prev_sep = true;
        }
        if out.len() >= 64 {
            break;
        }
    }
    let trimmed = out.trim_matches(|c| matches!(c, '-' | '_' | '.' | '/'));
    if trimmed.len() >= 2 {
        trimmed.to_owned()
    } else {
        "general-task".into()
    }
}

fn derive_intent_tag(goal: &str, explicit: Option<&str>) -> String {
    if let Some(tag) = explicit.map(str::trim).filter(|s| s.len() >= 2 && s.len() <= 96) {
        return sanitize_intent_slug(tag);
    }
    let words: Vec<&str> = goal.split_whitespace().take(4).collect();
    sanitize_intent_slug(&words.join("-"))
}

fn is_highlight_style(style: Option<&str>) -> bool {
    matches!(
        style,
        Some("highlight" | "breaking" | "pinned" | "alert" | "featured")
    )
}

/// Parse heterogeneous timestamps (RFC 3339 with arbitrary offsets/fractional
/// seconds, RFC 2822 RSS `pubDate`, naive ISO/slash datetimes, or Unix epoch
/// seconds/milliseconds) into UTC epoch milliseconds for accurate ordering.
pub(crate) fn parse_timestamp_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_millis());
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(s) {
        return Some(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(ndt.and_utc().timestamp_millis());
        }
    }
    for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, fmt) {
            if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
                return Some(ndt.and_utc().timestamp_millis());
            }
        }
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(val) = s.parse::<i64>() {
            if (1_000_000_000_000..=99_999_999_999_999).contains(&val) {
                return Some(val);
            }
            if (1_000_000_000..=99_999_999_999).contains(&val) {
                return Some(val.saturating_mul(1000));
            }
        }
    }
    None
}

fn feed_entry_effective_ts_ms(entry: &cuemesh_persist::FeedEntry) -> Option<i64> {
    if entry.observed_at_ms > 0 {
        Some(entry.observed_at_ms)
    } else {
        parse_timestamp_ms(&entry.created_at)
    }
}

pub(crate) fn compare_created_at_desc(a: &str, b: &str) -> std::cmp::Ordering {
    let ta = parse_timestamp_ms(a);
    let tb = parse_timestamp_ms(b);
    tb.is_some()
        .cmp(&ta.is_some())
        .then_with(|| tb.cmp(&ta))
        .then_with(|| b.cmp(a))
}

/// Deterministically sort feed entries so multi-device sync `seq` inversions or
/// delayed backfills never float older items above newer ones.
pub(crate) fn sort_feed_entries(items: &mut [cuemesh_persist::FeedEntry], sort_mode: &str) {
    match sort_mode {
        "seq" => items.sort_by_key(|a| std::cmp::Reverse(a.seq)),
        "highlight_first" | "liked_first" => items.sort_by(|a, b| {
            let ta = feed_entry_effective_ts_ms(a);
            let tb = feed_entry_effective_ts_ms(b);
            is_highlight_style(b.entry.style.as_deref())
                .cmp(&is_highlight_style(a.entry.style.as_deref()))
                .then_with(|| tb.is_some().cmp(&ta.is_some()))
                .then_with(|| tb.cmp(&ta))
                .then_with(|| compare_created_at_desc(&a.created_at, &b.created_at))
                .then_with(|| b.seq.cmp(&a.seq))
        }),
        _ => items.sort_by(|a, b| {
            let ta = feed_entry_effective_ts_ms(a);
            let tb = feed_entry_effective_ts_ms(b);
            tb.is_some()
                .cmp(&ta.is_some())
                .then_with(|| tb.cmp(&ta))
                .then_with(|| compare_created_at_desc(&a.created_at, &b.created_at))
                .then_with(|| b.seq.cmp(&a.seq))
        }),
    }
}

/// Fetch feed entries with deterministic newest-first ordering and optional
/// filtering of internal `cuemesh.run` completion noise.
pub(crate) async fn list_sorted_feed(
    state: &AppState,
    agent_id: Option<&str>,
    limit: usize,
    include_runs: bool,
    sort_mode: &str,
) -> Result<Vec<cuemesh_persist::FeedEntry>, ServerError> {
    let fetch_limit = if include_runs {
        limit.clamp(1, 100)
    } else {
        limit.saturating_mul(4).clamp(limit, 100)
    };
    let page = state.store.list_feed(agent_id, None, fetch_limit).await?;
    let mut items: Vec<_> = page
        .items
        .into_iter()
        .filter(|e| include_runs || e.entry.source != "cuemesh.run")
        .collect();
    sort_feed_entries(&mut items, sort_mode);
    items.truncate(limit.clamp(1, 100));
    Ok(items)
}

struct UnifiedHotTopic {
    ts_ms: Option<i64>,
    seq: i64,
    highlighted: bool,
    created_raw: String,
    payload: Value,
}

/// Aggregate active saved subscriptions (plus mirrored desktop hotspots when a
/// surface client is connected) into a deduplicated, deterministically ordered
/// hot-topic list (falling back to non-run feed entries when no subscriptions
/// are configured).
pub(crate) async fn collect_hot_topics(
    state: &AppState,
    agent_id: Option<&str>,
    limit: usize,
    include_runs: bool,
    sort_mode: &str,
) -> Result<Vec<Value>, ServerError> {
    let subs = state.store.subscriptions().await?;
    let active_subs: Vec<_> = subs.into_iter().filter(|s| s.config.active).collect();
    let per_sub_limit = limit.saturating_mul(2).clamp(limit, 100);
    let mut merged: BTreeMap<(String, String, String), (cuemesh_persist::FeedEntry, Vec<String>)> =
        BTreeMap::new();

    for sub in &active_subs {
        if let Ok(page) = state
            .store
            .subscription_history(&sub.id, sub.revision, None, per_sub_limit)
            .await
        {
            for item in page.items {
                if !include_runs && item.entry.source == "cuemesh.run" {
                    continue;
                }
                if let Some(aid) = agent_id {
                    if item.entry.agent_id.as_deref() != Some(aid) {
                        continue;
                    }
                }
                let key = (
                    item.entry.agent_id.clone().unwrap_or_default(),
                    item.entry.source.clone(),
                    item.entry.event_key.clone(),
                );
                let entry = merged
                    .entry(key)
                    .or_insert_with(|| (item.clone(), Vec::new()));
                if !entry.1.contains(&sub.id) {
                    entry.1.push(sub.id.clone());
                }
            }
        }
    }

    // Fallback to general non-run feed entries if no active subscriptions matched.
    if merged.is_empty() {
        for item in list_sorted_feed(state, agent_id, limit, include_runs, sort_mode).await? {
            let key = (
                item.entry.agent_id.clone().unwrap_or_default(),
                item.entry.source.clone(),
                item.entry.event_key.clone(),
            );
            merged.entry(key).or_insert_with(|| (item, Vec::new()));
        }
    }

    let mut seen_titles: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut unified: Vec<UnifiedHotTopic> = Vec::new();

    for (item, matched_subscriptions) in merged.into_values() {
        seen_titles.insert((
            item.entry.source.trim().to_ascii_lowercase(),
            item.entry.title.trim().to_ascii_lowercase(),
        ));
        let ts_ms = feed_entry_effective_ts_ms(&item);
        let highlighted = is_highlight_style(item.entry.style.as_deref());
        let seq = item.seq;
        let created_raw = item.created_at.clone();
        let mut v = serde_json::to_value(&item).unwrap_or_else(|_| json!({}));
        if let Some(obj) = v.as_object_mut() {
            obj.insert(
                "matched_subscriptions".into(),
                json!(matched_subscriptions),
            );
            obj.insert("origin".into(), json!("cuemesh_feed"));
        }
        unified.push(UnifiedHotTopic {
            ts_ms,
            seq,
            highlighted,
            created_raw,
            payload: v,
        });
    }

    // Also include mirrored desktop surface hotspots when querying global hot
    // topics so external agents (e.g. WorkBuddy) see both CueMesh subscriptions
    // and live desktop curated hotspots in one deterministically sorted stream.
    if agent_id.is_none() {
        if let Some(snap) = state.surface_bridge.snapshot().await {
            for h in snap.hotspots {
                let src_key = h
                    .source
                    .as_deref()
                    .unwrap_or("desktop_feed")
                    .trim()
                    .to_ascii_lowercase();
                let title_key = h.title.trim().to_ascii_lowercase();
                if !seen_titles.insert((src_key, title_key)) {
                    continue;
                }
                let ts_ms = h.published_at.as_deref().and_then(parse_timestamp_ms);
                let created_raw = h.published_at.clone().unwrap_or_default();
                let payload = json!({
                    "id": h.id,
                    "title": h.title,
                    "body": h.summary.as_deref().unwrap_or(""),
                    "summary": h.summary,
                    "topic_tag": h.topic_tag,
                    "source": h.source.as_deref().unwrap_or("desktop_feed"),
                    "link_url": h.link_url,
                    "published_at": h.published_at,
                    "created_at": h.published_at.as_deref().unwrap_or(""),
                    "observed_at_ms": ts_ms.unwrap_or(0),
                    "liked": h.liked,
                    "origin": "desktop_feed",
                    "matched_subscriptions": ["desktop_surface"],
                });
                unified.push(UnifiedHotTopic {
                    ts_ms,
                    seq: 0,
                    highlighted: h.liked,
                    created_raw,
                    payload,
                });
            }
        }
    }

    match sort_mode {
        "seq" => unified.sort_by(|a, b| {
            b.seq
                .cmp(&a.seq)
                .then_with(|| b.ts_ms.is_some().cmp(&a.ts_ms.is_some()))
                .then_with(|| b.ts_ms.cmp(&a.ts_ms))
        }),
        "highlight_first" | "liked_first" => unified.sort_by(|a, b| {
            b.highlighted
                .cmp(&a.highlighted)
                .then_with(|| b.ts_ms.is_some().cmp(&a.ts_ms.is_some()))
                .then_with(|| b.ts_ms.cmp(&a.ts_ms))
                .then_with(|| compare_created_at_desc(&a.created_raw, &b.created_raw))
                .then_with(|| b.seq.cmp(&a.seq))
        }),
        _ => unified.sort_by(|a, b| {
            b.ts_ms
                .is_some()
                .cmp(&a.ts_ms.is_some())
                .then_with(|| b.ts_ms.cmp(&a.ts_ms))
                .then_with(|| compare_created_at_desc(&a.created_raw, &b.created_raw))
                .then_with(|| b.seq.cmp(&a.seq))
        }),
    }
    unified.truncate(limit.clamp(1, 100));

    Ok(unified.into_iter().map(|u| u.payload).collect())
}

async fn hydrate_context_refs(state: &AppState, refs: &[String]) -> (Vec<String>, Option<String>) {
    const MAX_REFS: usize = 8;
    const MAX_CHARS: usize = 4096;
    if refs.is_empty() {
        return (Vec::new(), None);
    }
    let mut hydrated = Vec::new();
    let mut sections = Vec::new();
    let mut total_chars = 0usize;

    for raw in refs.iter().take(MAX_REFS) {
        let trimmed = raw.trim();
        if trimmed.is_empty() || total_chars >= MAX_CHARS {
            continue;
        }
        let mut block = String::new();
        if let Some(sub_id) = trimmed.strip_prefix("subscription:") {
            if let Ok(sub) = state.store.subscription(sub_id.trim()).await {
                if let Ok(mut page) = state
                    .store
                    .subscription_history(&sub.id, sub.revision, None, 12)
                    .await
                {
                    page.items.retain(|e| e.entry.source != "cuemesh.run");
                    sort_feed_entries(&mut page.items, "latest");
                    page.items.truncate(5);
                    if !page.items.is_empty() {
                        block.push_str(&format!("### Subscription `{}`\n", sub.id));
                        for item in page.items {
                            block.push_str(&format!(
                                "- [seq={} | {}] {}: {}\n",
                                item.seq, item.created_at, item.entry.title, item.entry.body
                            ));
                        }
                    }
                }
            }
        } else if trimmed == "hot_topics" || trimmed.starts_with("hot_topics:") {
            let lim = trimmed
                .strip_prefix("hot_topics:")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(5)
                .clamp(1, 10);
            if let Ok(items) = collect_hot_topics(state, None, lim, false, "latest").await {
                if !items.is_empty() {
                    block.push_str("### Subscribed Hot Topics (newest first)\n");
                    for item in items {
                        let title = item["title"].as_str().unwrap_or("");
                        let body = item["body"]
                            .as_str()
                            .or_else(|| item["summary"].as_str())
                            .unwrap_or("");
                        let created = item["created_at"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .or_else(|| item["published_at"].as_str())
                            .unwrap_or("");
                        let link = item["link_url"]
                            .as_str()
                            .map(|u| format!(" ({u})"))
                            .unwrap_or_default();
                        block.push_str(&format!("- [{}] {}: {}{}\n", created, title, body, link));
                    }
                }
            }
        } else if let Some(seq_str) = trimmed.strip_prefix("feed:") {
            if let Ok(seq) = seq_str.trim().parse::<i64>() {
                if let Ok(page) = state.store.list_feed(None, None, 100).await {
                    if let Some(item) = page.items.into_iter().find(|e| e.seq == seq) {
                        block.push_str(&format!(
                            "### Feed Entry seq={}\n- [{}] {}: {}\n",
                            item.seq, item.created_at, item.entry.title, item.entry.body
                        ));
                    }
                }
            }
        } else if let Some(aid) = trimmed.strip_prefix("memory:") {
            let aid = aid.trim();
            if !aid.is_empty() {
                if let Ok(page) = state.hot_memory.load(state.store.as_ref(), aid, 8).await {
                    let mut items = page.items.clone();
                    items.sort_by(|a, b| {
                        b.memory
                            .priority
                            .cmp(&a.memory.priority)
                            .then_with(|| compare_created_at_desc(&a.created_at, &b.created_at))
                            .then_with(|| b.id.cmp(&a.id))
                    });
                    if !items.is_empty() {
                        block.push_str(&format!("### Hot Memory (`{aid}`)\n"));
                        for m in items {
                            block.push_str(&format!(
                                "- [priority={}] {}\n",
                                m.memory.priority, m.memory.content
                            ));
                        }
                    }
                }
            }
        }
        if !block.is_empty() {
            let remaining = MAX_CHARS.saturating_sub(total_chars);
            let clipped: String = block.chars().take(remaining).collect();
            total_chars += clipped.chars().count();
            sections.push(clipped);
            hydrated.push(trimmed.to_owned());
        }
    }

    if sections.is_empty() {
        (Vec::new(), None)
    } else {
        (
            hydrated,
            Some(format!(
                "[CueMesh Referenced Context]\n{}\n[Task Goal]\n",
                sections.join("\n")
            )),
        )
    }
}

fn build_dcc_context(dcc: Option<&DccTargetSpec>, lineage: &CallLineage) -> Value {
    let mut attrs = serde_json::Map::new();
    attrs.insert(
        "call_lineage".into(),
        json!({
            "depth": lineage.depth,
            "chain": lineage.chain,
            "caller": lineage.caller,
        }),
    );
    if let Some(target) = dcc {
        if let Some(inst) = target
            .instance_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            attrs.insert("gateway_session".into(), json!(inst));
        }
        let app = target
            .app
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("dcc");
        return json!({
            "kind": "dcc",
            "app": app,
            "attrs": attrs,
        });
    }
    json!({
        "kind": "runtime",
        "app": "cuemesh-superagent",
        "attrs": attrs,
    })
}

async fn wait_for_task(
    state: &AppState,
    task_id: &str,
    timeout: Duration,
) -> Result<cuemesh_core::TaskRecord, ServerError> {
    let deadline = Instant::now() + timeout;
    loop {
        let task = state
            .store
            .get_task(task_id)
            .await?
            .ok_or_else(|| ServerError::NotFound(task_id.into()))?;
        if terminal(&task.status) || Instant::now() >= deadline {
            return Ok(task);
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

pub(crate) async fn delegate_internal(
    state: &AppState,
    req: SuperRunRequest,
    lineage: CallLineage,
    idempotency_key: Option<&str>,
    principal: Option<&Principal>,
) -> Result<(StatusCode, Value), ServerError> {
    if !state.harness.kernel.is_enabled("super-router") {
        return Err(ServerError::Unavailable(
            "super-router plugin is disabled in the active harness profile".into(),
        ));
    }
    if req.goal.trim().is_empty() {
        return Err(ServerError::InvalidRequest("goal cannot be empty".into()));
    }

    let use_evolution = req
        .use_evolution
        .unwrap_or_else(|| state.harness.use_promoted_strategies());
    let record_evidence = req.record_evidence.unwrap_or(true);
    let intent_tag = derive_intent_tag(&req.goal, req.intent_tag.as_deref());

    // 1. Consult ONLY reviewed, explicitly promoted ExecutionPlaybook (never raw unreviewed data).
    let promoted = if use_evolution {
        match evolution_engine::match_active_strategy(state, &req.goal)
            .await
            .ok()
            .flatten()
        {
            Some(found) => Some(found),
            None if req
                .intent_tag
                .as_deref()
                .is_some_and(|t| !t.trim().is_empty()) =>
            {
                evolution_engine::match_active_strategy(state, &intent_tag)
                    .await
                    .ok()
                    .flatten()
            }
            None => None,
        }
    } else {
        None
    };

    // 2. Route primary agent. For explicit fanout workers without a top-level agent_id,
    // honor the first worker's explicit agent_id so unrelated preferred_order agents never
    // hijack primary_agent_id or pollute call_lineage.
    let explicit_or_worker_agent = req.agent_id.as_deref().or_else(|| {
        if matches!(req.mode, SuperMode::Fanout | SuperMode::Auto) && !req.workers.is_empty() {
            req.workers
                .iter()
                .find_map(|w| w.agent_id.as_deref().filter(|s| !s.trim().is_empty()))
        } else {
            None
        }
    });
    let primary_agent = route_agent(
        state,
        &req.goal,
        &req.capabilities,
        req.dcc_target.as_ref(),
        explicit_or_worker_agent,
        promoted.as_ref().map(|(_, r)| r),
    )
    .await?;

    // 3. Anti-recursion CallLineage enforcement -> HTTP 409 on depth/cycle breach.
    let next_lineage = match lineage.check_and_advance(state, &primary_agent) {
        Ok(next) => next,
        Err(err) => {
            if record_evidence && state.harness.kernel.is_enabled("evolution-engine") {
                let _ = evolution_engine::record_evidence_internal(
                    state,
                    ExecutionEvidence {
                        run_id: format!("blocked_{}", Uuid::new_v4().simple()),
                        agent_id: primary_agent.clone(),
                        mode: req.mode.to_evolution_mode(),
                        intent_tag: intent_tag.clone(),
                        skill_ids: req.skill_ids.clone(),
                        outcome: RunOutcome::RecursionBlocked,
                        failure_class: Some(FailureClass::RecursionBlocked),
                        duration_ms: 0,
                        iterations: 1,
                        tool_calls: 0,
                        verified: true,
                    },
                )
                .await;
            }
            return Err(err);
        }
    };

    // 4. Determine effective execution mode & promoted skill recommendations.
    let mut effective_mode = req.mode;
    if effective_mode == SuperMode::Auto {
        if !req.workers.is_empty() {
            effective_mode = SuperMode::Fanout;
        } else if let Some((_, rule)) = &promoted {
            if let Some(m) = rule.preferred_mode {
                effective_mode = SuperMode::from_evolution_mode(m);
            }
        }
        if effective_mode == SuperMode::Auto {
            effective_mode = if req.budget.max_iterations.unwrap_or(1) > 1 {
                SuperMode::Hyra
            } else {
                match state.harness.default_super_mode().as_str() {
                    "hyra" => SuperMode::Hyra,
                    "fanout" => SuperMode::Fanout,
                    _ => SuperMode::Fast,
                }
            };
        }
    }

    let mut effective_skills = req.skill_ids.clone();
    let mut suggested_skill_id = None;
    if effective_skills.is_empty() && use_evolution {
        if let Some((_, rule)) = &promoted {
            effective_skills.extend(rule.skill_ids.clone());
        }
        if effective_skills.is_empty() {
            if let Ok(suggestion) =
                context_recall::evolution::suggestion(state, &primary_agent, &req.goal).await
            {
                if let Some(skill) = suggestion.skill_id {
                    suggested_skill_id = Some(skill.clone());
                    effective_skills.push(skill);
                }
            }
        }
    }

    // Filter skill_ids against what is actually enabled for primary_agent to prevent invalid turn errors.
    if !effective_skills.is_empty() {
        if let Ok(dir) = custom_agents::directory(state).await {
            if let Ok(allowed) = crate::subagents::prompt_guidance_ids(&dir, &primary_agent) {
                effective_skills.retain(|id| allowed.iter().any(|a| a == id));
            }
        }
    }

    let evolution_applied = if promoted.is_some() || suggested_skill_id.is_some() {
        Some(EvolutionApplied {
            strategy_revision: promoted.as_ref().map_or(0, |(rev, _)| *rev),
            strategy_rule_id: promoted.as_ref().map(|(_, r)| r.id.clone()),
            suggested_skill_id,
        })
    } else {
        None
    };

    let max_iterations = if effective_mode == SuperMode::Hyra {
        req.budget
            .max_iterations
            .or_else(|| promoted.as_ref().and_then(|(_, r)| r.max_iterations))
            .unwrap_or_else(|| state.harness.max_hyra_iterations())
            .clamp(1, 5)
    } else {
        1
    };

    let timeout_secs = req.budget.timeout_secs.unwrap_or(120).clamp(5, 600);
    let root_session = match &req.session_id {
        Some(sid) => state
            .store
            .get_session(sid)
            .await?
            .ok_or_else(|| ServerError::NotFound(format!("session '{sid}'")))?,
        None => open_session_for_agent(state, &primary_agent).await?,
    };

    let (hydrated_context_refs, hydrated_prefix) =
        hydrate_context_refs(state, &req.context_refs).await;
    let effective_goal = match &hydrated_prefix {
        Some(prefix) => format!("{prefix}{}", req.goal),
        None => req.goal.clone(),
    };

    let super_id = format!("super_{}", Uuid::new_v4().simple());
    let started_at = Instant::now();
    let ts = now();
    let mut record = SuperRunRecord {
        id: super_id.clone(),
        goal: req.goal.clone(),
        intent_tag: intent_tag.clone(),
        requested_mode: req.mode.as_str().into(),
        effective_mode: effective_mode.as_str().into(),
        status: "running".into(),
        primary_agent_id: primary_agent.clone(),
        root_session_id: root_session.id.clone(),
        root_run_id: None,
        child_run_ids: Vec::new(),
        iterations: 0,
        max_iterations,
        call_lineage: next_lineage.clone(),
        evolution_applied,
        evidence_recorded: false,
        curriculum_case_ids: Vec::new(),
        hydrated_context_refs,
        error: None,
        created_at: ts.clone(),
        updated_at: ts,
        completed_at: None,
    };

    let source = req.source.as_deref().unwrap_or("superagent");
    let turn_context = build_dcc_context(req.dcc_target.as_ref(), &next_lineage);
    let base_options = run_options::RunOptions {
        skill_ids: (!effective_skills.is_empty()).then_some(effective_skills.clone()),
        ..Default::default()
    };

    match effective_mode {
        SuperMode::Fast | SuperMode::Auto => {
            let task = enqueue_admitted_turn(
                state,
                &root_session,
                TurnRequest {
                    content: &effective_goal,
                    context: Some(turn_context),
                    options: base_options,
                    source,
                    key: idempotency_key,
                    thread_id: None,
                    max_attempts: 1,
                    run_after: None,
                },
                &Admission {
                    goal: Some((
                        req.goal.clone(),
                        GoalLimits {
                            max_runs: req.budget.max_runs.or(Some(4)),
                            ..Default::default()
                        },
                    )),
                    parent: None,
                },
            )
            .await?;
            record.root_run_id = Some(task.id.clone());
            record.child_run_ids.push(task.id.clone());
            record.iterations = 1;
            save_super_run(state, &record).await?;

            if req.wait {
                let done = wait_for_task(state, &task.id, Duration::from_secs(timeout_secs)).await?;
                reconcile_super_run(state, &mut record).await?;
                record_super_outcome_evidence(
                    state,
                    &mut record,
                    &done.status,
                    started_at.elapsed().as_millis() as u64,
                    &effective_skills,
                    record_evidence,
                )
                .await;
            }
        }
        SuperMode::Fanout => {
            let max_sub = req.budget.max_subagents.unwrap_or(6).clamp(1, 12);
            let specs: Vec<SubagentTaskSpec> = if req.workers.is_empty() {
                vec![SubagentTaskSpec {
                    role: Some("primary".into()),
                    instruction: req.goal.clone(),
                    agent_id: Some(primary_agent.clone()),
                    capabilities: req.capabilities.clone(),
                }]
            } else {
                req.workers.iter().take(max_sub).cloned().collect()
            };

            let mut root_run_id: Option<String> = None;
            for (idx, worker) in specs.iter().enumerate() {
                let target_agent = route_agent(
                    state,
                    &worker.instruction,
                    &worker.capabilities,
                    req.dcc_target.as_ref(),
                    worker.agent_id.as_deref(),
                    None,
                )
                .await?;
                let child_session = open_session_for_agent(state, &target_agent).await?;
                let admission = if idx == 0 {
                    Admission {
                        goal: Some((
                            req.goal.clone(),
                            GoalLimits {
                                max_runs: Some((specs.len() as i64) + 2),
                                ..Default::default()
                            },
                        )),
                        parent: None,
                    }
                } else {
                    Admission {
                        goal: None,
                        parent: root_run_id
                            .clone()
                            .map(|rid| (rid, cuemesh_persist::REQUEST_CANCEL.to_owned())),
                    }
                };
                let seed_key = idempotency_key.map(|k| format!("{k}-w{idx}"));
                let worker_content = match &hydrated_prefix {
                    Some(prefix) => format!("{prefix}{}", worker.instruction),
                    None => worker.instruction.clone(),
                };
                let task = enqueue_admitted_turn(
                    state,
                    &child_session,
                    TurnRequest {
                        content: &worker_content,
                        context: Some(turn_context.clone()),
                        options: base_options.clone(),
                        source,
                        key: seed_key.as_deref(),
                        thread_id: None,
                        max_attempts: 1,
                        run_after: None,
                    },
                    &admission,
                )
                .await?;
                if root_run_id.is_none() {
                    root_run_id = Some(task.id.clone());
                }
                record.child_run_ids.push(task.id);
            }
            record.root_run_id = root_run_id;
            record.iterations = 1;
            save_super_run(state, &record).await?;

            if req.wait {
                let deadline = Instant::now() + Duration::from_secs(timeout_secs);
                for cid in &record.child_run_ids {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    let _ = wait_for_task(state, cid, rem).await;
                }
                reconcile_super_run(state, &mut record).await?;
                let status_clone = record.status.clone();
                record_super_outcome_evidence(
                    state,
                    &mut record,
                    &status_clone,
                    started_at.elapsed().as_millis() as u64,
                    &effective_skills,
                    record_evidence,
                )
                .await;
            }
        }
        SuperMode::Hyra => {
            // Iterative refinement loop: execute -> verify -> diagnose & ingest Curriculum on failure -> retry!
            let deadline = Instant::now() + Duration::from_secs(timeout_secs);
            let mut prompt_text = effective_goal.clone();
            let mut root_run_id: Option<String> = None;

            for iter_idx in 1..=max_iterations {
                let iter_session = if iter_idx == 1 {
                    root_session.clone()
                } else {
                    open_session_for_agent(state, &primary_agent).await?
                };
                let admission = if iter_idx == 1 {
                    Admission {
                        goal: Some((
                            req.goal.clone(),
                            GoalLimits {
                                max_runs: Some(i64::from(max_iterations) + 1),
                                ..Default::default()
                            },
                        )),
                        parent: None,
                    }
                } else {
                    Admission {
                        goal: None,
                        parent: root_run_id
                            .clone()
                            .map(|rid| (rid, cuemesh_persist::REQUEST_CANCEL.to_owned())),
                    }
                };
                let seed_key = idempotency_key.map(|k| format!("{k}-iter{iter_idx}"));
                let task = enqueue_admitted_turn(
                    state,
                    &iter_session,
                    TurnRequest {
                        content: &prompt_text,
                        context: Some(turn_context.clone()),
                        options: base_options.clone(),
                        source,
                        key: seed_key.as_deref(),
                        thread_id: None,
                        max_attempts: 1,
                        run_after: None,
                    },
                    &admission,
                )
                .await?;
                if root_run_id.is_none() {
                    root_run_id = Some(task.id.clone());
                    record.root_run_id = root_run_id.clone();
                }
                record.child_run_ids.push(task.id.clone());
                record.iterations = iter_idx;
                save_super_run(state, &record).await?;

                if !req.wait {
                    break;
                }

                let rem = deadline.saturating_duration_since(Instant::now());
                let finished = wait_for_task(state, &task.id, rem).await?;
                if finished.status == "completed" {
                    record.status = "completed".into();
                    record.error = None;
                    let done_ts = now();
                    record.updated_at = done_ts.clone();
                    record.completed_at = Some(done_ts);
                    record_super_outcome_evidence(
                        state,
                        &mut record,
                        "completed",
                        started_at.elapsed().as_millis() as u64,
                        &effective_skills,
                        record_evidence,
                    )
                    .await;
                    break;
                }

                // Iteration failed/cancelled/timed out -> record failure evidence & feed Gear Curriculum!
                let err_msg = finished
                    .last_error
                    .clone()
                    .unwrap_or_else(|| format!("iteration {iter_idx} ended with status {}", finished.status));
                if record_evidence && state.harness.kernel.is_enabled("evolution-engine") {
                    let fail_ev = ExecutionEvidence {
                        run_id: finished.id.clone(),
                        agent_id: primary_agent.clone(),
                        mode: ExecutionMode::Hyra,
                        intent_tag: intent_tag.clone(),
                        skill_ids: effective_skills.clone(),
                        outcome: if finished.status == "cancelled" {
                            RunOutcome::Cancelled
                        } else {
                            RunOutcome::Failed
                        },
                        failure_class: Some(FailureClass::ToolError),
                        duration_ms: started_at.elapsed().as_millis() as u64,
                        iterations: iter_idx,
                        tool_calls: 0,
                        verified: true,
                    };
                    let _ = evolution_engine::record_evidence_internal(state, fail_ev.clone()).await;
                    record.evidence_recorded = true;
                    if state.harness.auto_ingest_curriculum() {
                        if let Ok(touched) =
                            evolution_engine::ingest_curriculum_from_evidence(state, &[fail_ev])
                                .await
                        {
                            for cid in touched {
                                if !record.curriculum_case_ids.contains(&cid) {
                                    record.curriculum_case_ids.push(cid);
                                }
                            }
                        }
                    }
                }

                if finished.status == "cancelled" || iter_idx == max_iterations || Instant::now() >= deadline {
                    record.status = if finished.status == "cancelled" {
                        "cancelled".into()
                    } else {
                        "failed".into()
                    };
                    record.error = Some(err_msg);
                    let done_ts = now();
                    record.updated_at = done_ts.clone();
                    record.completed_at = Some(done_ts);
                    save_super_run(state, &record).await?;
                    break;
                }

                prompt_text = format!(
                    "{}\n\n[Hyra retry {}/{}] Previous attempt failed ({}). Diagnose root cause and resolve cleanly.",
                    req.goal,
                    iter_idx + 1,
                    max_iterations,
                    err_msg
                );
            }
        }
    }

    if let Some(p) = principal {
        accounts::record_audit(
            state,
            p,
            "superagent.delegate",
            &record.id,
            AuditOutcome::Allowed,
            BTreeMap::from([
                ("agent_id".into(), json!(record.primary_agent_id)),
                ("mode".into(), json!(record.effective_mode)),
                ("status".into(), json!(record.status)),
            ]),
        )
        .await;
    }

    let status_code = if terminal(&record.status) {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    let receipt = super_run_receipt(state, &record).await;
    Ok((status_code, receipt))
}

async fn record_super_outcome_evidence(
    state: &AppState,
    record: &mut SuperRunRecord,
    final_status: &str,
    duration_ms: u64,
    skills: &[String],
    enabled: bool,
) {
    if !enabled || !state.harness.kernel.is_enabled("evolution-engine") {
        let _ = save_super_run(state, record).await;
        return;
    }
    let outcome = match final_status {
        "completed" => RunOutcome::Succeeded,
        "cancelled" => RunOutcome::Cancelled,
        _ => RunOutcome::Failed,
    };
    let failure_class = (outcome == RunOutcome::Failed).then_some(FailureClass::ToolError);
    let ev = ExecutionEvidence {
        run_id: record
            .child_run_ids
            .last()
            .cloned()
            .unwrap_or_else(|| record.id.clone()),
        agent_id: record.primary_agent_id.clone(),
        mode: match record.effective_mode.as_str() {
            "hyra" => ExecutionMode::Hyra,
            "fanout" => ExecutionMode::Fanout,
            "fast" => ExecutionMode::Fast,
            _ => ExecutionMode::Auto,
        },
        intent_tag: record.intent_tag.clone(),
        skill_ids: skills.to_vec(),
        outcome,
        failure_class,
        duration_ms,
        iterations: record.iterations.max(1),
        tool_calls: 0,
        verified: true,
    };
    if evolution_engine::record_evidence_internal(state, ev.clone())
        .await
        .is_ok()
    {
        record.evidence_recorded = true;
    }
    if outcome == RunOutcome::Failed && state.harness.auto_ingest_curriculum() {
        if let Ok(touched) =
            evolution_engine::ingest_curriculum_from_evidence(state, &[ev]).await
        {
            for cid in touched {
                if !record.curriculum_case_ids.contains(&cid) {
                    record.curriculum_case_ids.push(cid);
                }
            }
        }
    }
    let _ = save_super_run(state, record).await;
}

pub(crate) async fn cancel_super_run_internal(
    state: &AppState,
    id: &str,
) -> Result<Value, ServerError> {
    let mut record = load_super_run(state, id).await?;
    for cid in &record.child_run_ids {
        let _ = request_cancel(state, cid).await;
    }
    record.status = "cancelled".into();
    let ts = now();
    record.updated_at = ts.clone();
    record.completed_at = Some(ts);
    save_super_run(state, &record).await?;
    Ok(super_run_receipt(state, &record).await)
}

// ---------------------------------------------------------------------------
// HTTP Handlers
// ---------------------------------------------------------------------------

async fn discover_handler(ScopedState(state): ScopedState) -> Result<Json<Value>, ServerError> {
    Ok(Json(discover_snapshot(&state).await?))
}

async fn create_super_run(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Json(req): Json<SuperRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let lineage = CallLineage::from_headers_and_body(&headers, req.call_lineage.clone());
    let idem = conversations::request_key(&headers)?;
    let (code, receipt) =
        delegate_internal(&state, req, lineage, idem, principal.as_deref()).await?;
    Ok((code, Json(receipt)))
}

#[derive(Deserialize, Default)]
struct ListSuperRunsQuery {
    limit: Option<usize>,
}

async fn list_super_runs(
    ScopedState(state): ScopedState,
    Query(query): Query<ListSuperRunsQuery>,
) -> Result<Json<Value>, ServerError> {
    let limit = query.limit.unwrap_or(30).clamp(1, 100);
    let (_, data) = state.store.settings(SUPER_RUN_INDEX_KEY).await?;
    let ids: Vec<String> = data
        .get("ids")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let mut items = Vec::new();
    for id in ids.into_iter().take(limit) {
        if let Ok(rec) = load_super_run(&state, &id).await {
            items.push(super_run_receipt(&state, &rec).await);
        }
    }
    Ok(Json(json!({
        "count": items.len(),
        "runs": items
    })))
}

async fn get_super_run(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let rec = load_super_run(&state, &id).await?;
    Ok(Json(super_run_receipt(&state, &rec).await))
}

async fn cancel_super_run(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(cancel_super_run_internal(&state, &id).await?))
}

async fn super_run_events(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let initial = load_super_run(&state, &id).await?;
    let stream = stream::unfold(
        (state, id, Some(initial), 0usize),
        |(state, id, first, mut ticks)| async move {
            if let Some(rec) = first {
                let payload = super_run_receipt(&state, &rec).await;
                let done = terminal(&rec.status);
                let ev = Event::default().event("super_run.snapshot").data(payload.to_string());
                if done {
                    return Some((Ok(ev), (state, id, None, usize::MAX)));
                }
                return Some((Ok(ev), (state, id, None, ticks + 1)));
            }
            if ticks >= 300 {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            ticks += 1;
            match load_super_run(&state, &id).await {
                Ok(rec) => {
                    let done = terminal(&rec.status);
                    let payload = super_run_receipt(&state, &rec).await;
                    let ev = Event::default()
                        .event(if done { "super_run.terminal" } else { "super_run.update" })
                        .data(payload.to_string());
                    let next_ticks = if done { usize::MAX } else { ticks };
                    Some((Ok(ev), (state, id, None, next_ticks)))
                }
                Err(_) => None,
            }
        },
    );
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_persist::{FeedEntry, NewFeedEntry};

    fn sample_entry(seq: i64, key: &str, observed_at_ms: i64, created_at: &str, style: Option<&str>) -> FeedEntry {
        FeedEntry {
            seq,
            entry: NewFeedEntry {
                agent_id: Some("agent-a".into()),
                source: "hot-topics".into(),
                event_key: key.into(),
                kind: "digest".into(),
                style: style.map(str::to_owned),
                title: key.into(),
                body: String::new(),
            },
            created_at: created_at.into(),
            observed_at_ms,
        }
    }

    #[test]
    fn sort_feed_entries_fixes_multi_device_sync_seq_inversion_and_highlight_mode() {
        // Multi-device sync case: older entry arrived later and received higher local seq=10,
        // while newer entry has smaller local seq=3.
        let mut items = vec![
            sample_entry(10, "synced-old-highlight", 1_000_000, "2026-12-15T08:00:00Z", Some("highlight")),
            sample_entry(3, "local-newest", 3_000_000, "2026-12-15T12:00:00Z", None),
            sample_entry(7, "local-mid", 2_000_000, "2026-12-15T10:00:00Z", None),
        ];

        // Default `latest` must sort strictly by (observed_at_ms DESC, created_at DESC, seq DESC).
        sort_feed_entries(&mut items, "latest");
        let keys: Vec<&str> = items.iter().map(|e| e.entry.event_key.as_str()).collect();
        assert_eq!(keys, vec!["local-newest", "local-mid", "synced-old-highlight"]);

        // `highlight_first` pins editorial highlights first, then strictly newest-first.
        sort_feed_entries(&mut items, "highlight_first");
        let hi_keys: Vec<&str> = items.iter().map(|e| e.entry.event_key.as_str()).collect();
        assert_eq!(hi_keys, vec!["synced-old-highlight", "local-newest", "local-mid"]);

        // `seq` preserves raw cursor ordering when explicitly requested.
        sort_feed_entries(&mut items, "seq");
        let seq_keys: Vec<&str> = items.iter().map(|e| e.entry.event_key.as_str()).collect();
        assert_eq!(seq_keys, vec!["synced-old-highlight", "local-mid", "local-newest"]);
    }

    #[test]
    fn parse_timestamp_ms_normalizes_heterogeneous_formats_for_accurate_ordering() {
        // RFC 3339 with +08:00 offset (02:00 UTC) vs Z (05:00 UTC): naive string compare
        // wrongly puts "10:00:00+08:00" ahead of "05:00:00Z".
        let cn_older = parse_timestamp_ms("2026-12-15T10:00:00+08:00").unwrap();
        let utc_newer = parse_timestamp_ms("2026-12-15T05:00:00Z").unwrap();
        assert!(utc_newer > cn_older);

        // Fractional seconds: ".500Z" is 500ms newer than "Z" even though '.' < 'Z' in ASCII.
        let frac_newer = parse_timestamp_ms("2026-12-15T05:00:00.500Z").unwrap();
        assert_eq!(frac_newer - utc_newer, 500);

        // RFC 2822 RSS pubDate: Friday Dec 18 > Tuesday Dec 15 even though "Fri" < "Tue".
        let rss_tue = parse_timestamp_ms("Tue, 15 Dec 2026 08:00:00 GMT").unwrap();
        let rss_fri = parse_timestamp_ms("Fri, 18 Dec 2026 01:00:00 +0000").unwrap();
        assert!(rss_fri > rss_tue);

        // Naive date & Unix epoch seconds/ms.
        let unix_s = parse_timestamp_ms("1765785600").unwrap();
        let unix_ms = parse_timestamp_ms("1765785600500").unwrap();
        assert_eq!(unix_ms - unix_s, 500);
        assert!(parse_timestamp_ms("2026-12-15 09:30:00").is_some());
        assert!(parse_timestamp_ms("2026-12-15").is_some());
        assert_eq!(parse_timestamp_ms("3 hours ago"), None);
        assert_eq!(parse_timestamp_ms(""), None);
    }
}
