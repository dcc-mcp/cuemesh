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
    let dcc_instances = state
        .dcc_mcp_adapter
        .live_instances()
        .await
        .unwrap_or_default();
    let dcc_profiles = state.harness.dcc_profiles();
    let topology = state.harness.kernel.topology();
    let skills = mcp_skills::skill_summaries(state).await;
    let evolution = evolution_engine::summary_snapshot(state).await;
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
        "agents": agents,
        "dcc_instances": dcc_instances,
        "dcc_profiles": dcc_profiles,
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

fn derive_intent_tag(goal: &str, explicit: Option<&str>) -> String {
    if let Some(tag) = explicit.map(str::trim).filter(|s| s.len() >= 2 && s.len() <= 96) {
        return tag.to_lowercase();
    }
    let cleaned: String = goal
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, ' ' | '-' | '_') {
                c
            } else {
                ' '
            }
        })
        .collect();
    let words: Vec<&str> = cleaned.split_whitespace().take(4).collect();
    let candidate = words.join(" ").to_lowercase();
    if candidate.len() >= 2 {
        candidate.chars().take(64).collect()
    } else {
        "general task".into()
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
        evolution_engine::match_active_strategy(state, &req.goal)
            .await
            .ok()
            .flatten()
    } else {
        None
    };

    // 2. Route primary agent.
    let primary_agent = route_agent(
        state,
        &req.goal,
        &req.capabilities,
        req.dcc_target.as_ref(),
        req.agent_id.as_deref(),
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
                    content: &req.goal,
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
                let task = enqueue_admitted_turn(
                    state,
                    &child_session,
                    TurnRequest {
                        content: &worker.instruction,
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
            let mut prompt_text = req.goal.clone();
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
