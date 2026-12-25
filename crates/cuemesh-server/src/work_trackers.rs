//! Unified WorkTracker integration seam & Orca-inspired `Needs You` inbox.
//!
//! Connects CueMesh to CG/VFX/game production trackers (`dcc-mcp-fpt`, `fpt-cli`,
//! CGWire Kitsu, Ynput AYON, ftrack) and software issue trackers (Multica,
//! Linear, Jira, GitHub, generic HTTP/MCP bridges) configured strictly inside
//! `$CUEMESH_HOME/runtimes/*.yaml` (`kind: work-tracker`).
//!
//! Key guarantees:
//! - AYON-inspired canonical hierarchy (`Project -> Folder -> Task -> Product -> Version -> Representation`)
//! - Unified `WorkStatusState` normalization with per-tracker studio overrides
//! - Safe `dry_run: true` default for every write (`transition`, `comment`) + PolicyGuard + AuditSink
//! - Linear-inspired `TrackerAgentSession` live bindings (`dispatch` WorkItem -> SuperRun)
//! - Orca-inspired `Needs You` unified inbox aggregating pending approvals, failed runs & blocked items

use crate::accounts::{self, ScopedState};
use crate::{now, superagent, AppState, ServerError};
use axum::extract::{Path, Query};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use cuemesh_core::platform::{
    AuditEvent, AuditOutcome, AuditSink, PolicyDecision, PolicyRequest, Principal,
};
use cuemesh_core::runtime_registry::{CustomRuntimeKind, CustomRuntimeSpec};
use cuemesh_core::work_tracker::{
    AgentSessionState, IssueBridgeCapabilities, TrackerAgentSession, TrackerWritePlan, WorkFolder,
    WorkItem, WorkItemKind, WorkProduct, WorkRepresentation, WorkStatusState, WorkVersion,
};
use cuemesh_persist::PersistError;
use reqwest::redirect::Policy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

const TRACKER_SESSIONS_KEY: &str = "tracker-sessions:v1:bindings";
const MAX_TRACKER_BINDINGS: usize = 200;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/trackers", get(list_trackers_handler))
        .route("/api/v1/trackers/{id}/items", get(list_items_handler))
        .route(
            "/api/v1/trackers/{id}/items/{external_id}",
            get(get_item_handler),
        )
        .route(
            "/api/v1/trackers/{id}/items/{external_id}/transition",
            post(transition_item_handler),
        )
        .route(
            "/api/v1/trackers/{id}/items/{external_id}/comment",
            post(comment_item_handler),
        )
        .route(
            "/api/v1/trackers/{id}/items/{external_id}/dispatch",
            post(dispatch_item_handler),
        )
        .route("/api/v1/inbox/needs-you", get(needs_you_handler))
}

// ---------------------------------------------------------------------------
// Stored Linear-inspired TrackerAgentSession bindings (account-scoped)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredTrackerBinding {
    tracker_id: String,
    external_id: String,
    title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folder_path: Option<String>,
    session: TrackerAgentSession,
}

fn binding_key(tracker_id: &str, external_id: &str) -> String {
    format!("{tracker_id}::{external_id}")
}

async fn load_bindings(
    state: &AppState,
) -> Result<BTreeMap<String, StoredTrackerBinding>, ServerError> {
    let (_, raw) = state.store.settings(TRACKER_SESSIONS_KEY).await?;
    let Some(obj) = raw.as_object() else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        if let Ok(binding) = serde_json::from_value::<StoredTrackerBinding>(v.clone()) {
            out.insert(k.clone(), binding);
        }
    }
    Ok(out)
}

async fn save_binding(state: &AppState, binding: StoredTrackerBinding) -> Result<(), ServerError> {
    let key = binding_key(&binding.tracker_id, &binding.external_id);
    for _ in 0..5 {
        let (rev, raw) = state.store.settings(TRACKER_SESSIONS_KEY).await?;
        let mut map = raw.as_object().cloned().unwrap_or_default();
        map.insert(key.clone(), serde_json::to_value(&binding)?);
        if map.len() > MAX_TRACKER_BINDINGS {
            let excess = map.len() - MAX_TRACKER_BINDINGS;
            let mut candidates: Vec<(String, String)> = map
                .iter()
                .filter(|(k, _)| k.as_str() != key.as_str())
                .map(|(k, v)| {
                    let ts = v
                        .pointer("/session/updated_at")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    (k.clone(), ts)
                })
                .collect();
            candidates.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            for (evict_key, _) in candidates.into_iter().take(excess) {
                map.remove(&evict_key);
            }
        }
        match state
            .store
            .replace_settings(TRACKER_SESSIONS_KEY, rev, Value::Object(map))
            .await
        {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Tracker binding changed concurrently").into())
}

async fn reconcile_session_state(
    state: &AppState,
    session: &TrackerAgentSession,
) -> TrackerAgentSession {
    let mut next = session.clone();
    let pending_session_approvals = state
        .pending_run_approvals
        .for_session(&session.session_id)
        .await;
    if !pending_session_approvals.is_empty() {
        next.state = AgentSessionState::NeedsInput;
        return next;
    }
    if let Some(super_id) = &session.super_run_id {
        if let Ok(rec) = superagent::load_super_run(state, super_id).await {
            next.state = match rec.status.as_str() {
                "completed" => AgentSessionState::Completed,
                "failed" | "cancelled" => AgentSessionState::Failed,
                _ => AgentSessionState::Working,
            };
            next.updated_at = rec.updated_at;
        }
    }
    next
}

// ---------------------------------------------------------------------------
// Helpers: tracker lookup, secret ref resolution, safe HTTP client, status map
// ---------------------------------------------------------------------------

fn tracker_spec(state: &AppState, tracker_id: &str) -> Result<CustomRuntimeSpec, ServerError> {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return Err(ServerError::Forbidden);
    }
    let spec = state
        .custom_runtimes
        .get(tracker_id)
        .ok_or_else(|| ServerError::NotFound(format!("work tracker '{tracker_id}'")))?;
    if spec.kind != CustomRuntimeKind::WorkTracker {
        return Err(ServerError::InvalidRequest(format!(
            "custom runtime '{tracker_id}' is kind '{}', not 'work-tracker'",
            spec.kind.as_str()
        )));
    }
    if !spec.enabled {
        return Err(ServerError::InvalidRequest(format!(
            "work tracker '{tracker_id}' is disabled"
        )));
    }
    // Enforce CWE-319 transport guard at execution time as well as registration time.
    if cfg_str(&spec, &["secret_ref", "token_env"]).is_some() {
        for url_key in ["base_url", "url", "gateway_url"] {
            if let Some(url) = cfg_str(&spec, &[url_key]) {
                if url
                    .get(..7)
                    .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
                {
                    return Err(ServerError::InvalidRequest(format!(
                        "work tracker '{tracker_id}' refuses to transmit credentials over cleartext http:// ({url_key})"
                    )));
                }
            }
        }
    }
    Ok(spec)
}

fn cfg_str<'a>(spec: &'a CustomRuntimeSpec, keys: &[&str]) -> Option<&'a str> {
    let obj = spec.config.as_object()?;
    for key in keys {
        if let Some(val) = obj
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(val);
        }
    }
    None
}

fn driver_of(spec: &CustomRuntimeSpec) -> String {
    cfg_str(spec, &["driver"])
        .unwrap_or("generic")
        .to_ascii_lowercase()
}

fn resolve_secret_token(state: &AppState, spec: &CustomRuntimeSpec) -> Option<String> {
    let raw_ref = cfg_str(spec, &["secret_ref", "token_env"])?;
    let env_name = raw_ref.strip_prefix("env:").unwrap_or(raw_ref);
    crate::model_api::resolve_env_secret(&state.scope, env_name)
}

fn tracker_destination_fingerprint(spec: &CustomRuntimeSpec) -> String {
    let driver = driver_of(spec);
    let endpoint = cfg_str(
        spec,
        &["base_url", "url", "gateway_url", "binary_path", "repo"],
    )
    .unwrap_or("")
    .trim_end_matches('/');
    format!("{driver}@{endpoint}")
}

fn compute_write_fingerprint(
    spec: &CustomRuntimeSpec,
    action: &str,
    external_id: &str,
    project: Option<&str>,
    payload: &Value,
) -> String {
    let canonical = json!({
        "action": action,
        "tracker_id": spec.id,
        "destination": tracker_destination_fingerprint(spec),
        "external_id": external_id,
        "project": project.map(str::trim).filter(|s| !s.is_empty()),
        "payload": payload,
    });
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string().as_bytes());
    let digest = hasher.finalize();
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

fn custom_status_map(spec: &CustomRuntimeSpec) -> Option<BTreeMap<String, WorkStatusState>> {
    let map = spec.config.get("status_map")?.as_object()?;
    let mut out = BTreeMap::new();
    for (k, v) in map {
        if let Some(s) = v.as_str() {
            if let Ok(state) = serde_json::from_value::<WorkStatusState>(json!(s)) {
                out.insert(k.clone(), state);
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

fn build_tracker_http_client(base_url: &str) -> Result<reqwest::Client, ServerError> {
    let mut builder = reqwest::Client::builder()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(10));
    if base_url.starts_with("http://") {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|e| ServerError::Unavailable(format!("failed to build tracker HTTP client: {e}")))
}

fn parse_ts_ms(raw: Option<&str>) -> i64 {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return chrono::Utc::now().timestamp_millis();
    };
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return dt.timestamp_millis();
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
        return ndt.and_utc().timestamp_millis();
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
        return ndt.and_utc().timestamp_millis();
    }
    if let Ok(num) = s.parse::<i64>() {
        return if num > 10_000_000_000 {
            num
        } else {
            num * 1000
        };
    }
    chrono::Utc::now().timestamp_millis()
}

fn infer_dcc_app(task_type: Option<&str>, title: &str) -> Option<String> {
    let combined = format!("{} {}", task_type.unwrap_or(""), title).to_ascii_lowercase();
    for (kw, app) in [
        ("unreal", "unreal"),
        ("ue5", "unreal"),
        ("speedtree", "speedtree"),
        ("houdini", "houdini"),
        ("fx", "houdini"),
        ("blender", "blender"),
        ("maya", "maya"),
        ("3dsmax", "3dsmax"),
        ("max", "3dsmax"),
        ("nuke", "nuke"),
        ("comp", "nuke"),
        ("photoshop", "photoshop"),
        ("godot", "godot"),
    ] {
        if combined.contains(kw) {
            return Some(app.into());
        }
    }
    None
}

// ---------------------------------------------------------------------------
// PolicyGuard check for external tracker writes (`dry_run: false`)
// ---------------------------------------------------------------------------

enum TrackerWriteGate {
    Proceed {
        approved_record: Option<cuemesh_core::ApprovalRecord>,
    },
    Blocked(Value),
}

async fn consume_tracker_approval(
    state: &AppState,
    approved_record: Option<cuemesh_core::ApprovalRecord>,
) {
    if let Some(mut rec) = approved_record {
        rec.status = "consumed".into();
        let _ = state.store.upsert_approval(&rec).await;
    }
}

async fn enforce_tracker_write_policy(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    spec: &CustomRuntimeSpec,
    action: &str,
    external_id: &str,
    project: Option<&str>,
    payload: &Value,
    approval_id: Option<&str>,
) -> Result<TrackerWriteGate, ServerError> {
    let tracker_id = spec.id.as_str();
    let principal_id = principal
        .map(|p| p.subject_id.clone())
        .or_else(|| {
            headers
                .get("x-cuemesh-caller")
                .and_then(|v| v.to_str().ok())
                .map(|s| format!("caller:{}", s.trim()))
        })
        .unwrap_or_else(|| "local-owner".into());
    let tenant_id = principal
        .map(|p| p.tenant_id.clone())
        .unwrap_or_else(|| "local".into());
    let resource = format!("{tracker_id}:{external_id}");

    let eval = {
        let engine = state
            .harness
            .policy_engine
            .read()
            .map_err(|_| ServerError::Unavailable("policy engine lock poisoned".into()))?;
        engine.evaluate(
            &PolicyRequest {
                app: Some(tracker_id.to_owned()),
                origin: Some("work-tracker".into()),
                title: Some(resource.clone()),
                category: "work_tracker".into(),
                action: action.to_owned(),
            },
            chrono::Utc::now(),
        )
    };

    match eval.decision {
        PolicyDecision::Allow => Ok(TrackerWriteGate::Proceed {
            approved_record: None,
        }),
        PolicyDecision::Deny => {
            state
                .harness
                .audit_sink
                .record(AuditEvent {
                    timestamp: chrono::Utc::now(),
                    request_id: None,
                    principal_id,
                    tenant_id,
                    workspace_id: "default".into(),
                    action: format!("work_tracker.{action}"),
                    resource,
                    outcome: AuditOutcome::Denied,
                    metadata: BTreeMap::from([(
                        "matched_rule_id".into(),
                        json!(eval.matched_rule_id),
                    )]),
                })
                .await;
            Err(ServerError::Forbidden)
        }
        PolicyDecision::Ask => {
            let fingerprint =
                compute_write_fingerprint(spec, action, external_id, project, payload);
            let expected_summary = format!("work_tracker:{action}:{resource}#fp:{fingerprint}");
            if let Some(aid) = approval_id.map(str::trim).filter(|s| !s.is_empty()) {
                if let Some(rec) = state.store.get_approval(aid).await? {
                    if matches!(rec.status.as_str(), "approved" | "allow" | "allowed")
                        && rec.summary == expected_summary
                    {
                        return Ok(TrackerWriteGate::Proceed {
                            approved_record: Some(rec),
                        });
                    }
                    return Err(ServerError::InvalidRequest(format!(
                        "approval '{aid}' is not valid for '{expected_summary}' (status: {}, bound: {})",
                        rec.status, rec.summary
                    )));
                }
                return Err(ServerError::NotFound(format!("approval '{aid}'")));
            }
            let record = cuemesh_core::ApprovalRecord {
                id: format!("apr_{}", Uuid::new_v4().simple()),
                session_id: None,
                run_id: None,
                status: "pending".into(),
                summary: expected_summary.clone(),
                created_at: now(),
                decided_at: None,
                decided_by: None,
            };
            state.store.upsert_approval(&record).await?;
            state
                .harness
                .audit_sink
                .record(AuditEvent {
                    timestamp: chrono::Utc::now(),
                    request_id: None,
                    principal_id,
                    tenant_id,
                    workspace_id: "default".into(),
                    action: format!("work_tracker.{action}"),
                    resource,
                    outcome: AuditOutcome::Denied,
                    metadata: BTreeMap::from([
                        ("decision".into(), json!("ask")),
                        ("approval_id".into(), json!(record.id)),
                        ("write_fingerprint".into(), json!(fingerprint)),
                    ]),
                })
                .await;
            Ok(TrackerWriteGate::Blocked(json!({
                "status": "requires_approval",
                "approval_id": record.id,
                "summary": expected_summary,
                "write_fingerprint": fingerprint,
                "message": "External WorkTracker write gated by PolicyGuard. Approve via `cuemesh_approve` or `/api/v1/approvals/{id}` and retry the exact same write with `approval_id`.",
            })))
        }
    }
}

// ---------------------------------------------------------------------------
// Driver query & normalization logic
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct ListItemsFilter {
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub assignee: Option<String>,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

async fn resolve_fpt_gateway_instance(
    client: &reqwest::Client,
    gateway_url: &str,
) -> Result<(String, String), ServerError> {
    let url = format!("{}/v1/instances", gateway_url.trim_end_matches('/'));
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| ServerError::BadGateway(format!("DCC-MCP Gateway unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(ServerError::BadGateway(format!(
            "DCC-MCP Gateway /v1/instances returned HTTP {}",
            resp.status().as_u16()
        )));
    }
    let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    let instances = body
        .get("instances")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let found = instances
        .into_iter()
        .find(|i| {
            let dcc = i
                .get("dcc_type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            dcc.contains("shotgrid") || dcc.contains("fpt")
        })
        .ok_or_else(|| {
            ServerError::Unavailable(
                "no live dcc-mcp-fpt (shotgrid) instance registered on DCC-MCP Gateway".into(),
            )
        })?;
    let dcc_type = found
        .get("dcc_type")
        .and_then(Value::as_str)
        .unwrap_or("shotgrid")
        .to_owned();
    let short_id = found
        .get("instance_short")
        .or_else(|| found.get("instance_id"))
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    Ok((dcc_type, short_id))
}

async fn call_fpt_gateway_tool(
    client: &reqwest::Client,
    gateway_url: &str,
    dcc_type: &str,
    instance_short: &str,
    tool_name: &str,
    arguments: Value,
) -> Result<Value, ServerError> {
    let slug = format!("{dcc_type}.{instance_short}.{tool_name}");
    let url = format!("{}/v1/call", gateway_url.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .json(&json!({
            "tool_slug": slug,
            "arguments": arguments,
            "response_format": "json"
        }))
        .send()
        .await
        .map_err(|e| ServerError::BadGateway(format!("dcc-mcp-fpt gateway call failed: {e}")))?;
    if !resp.status().is_success() {
        return Err(ServerError::BadGateway(format!(
            "dcc-mcp-fpt gateway call '{slug}' returned HTTP {}",
            resp.status().as_u16()
        )));
    }
    resp.json::<Value>()
        .await
        .map_err(|e| ServerError::BadGateway(format!("invalid JSON from dcc-mcp-fpt: {e}")))
}

fn normalize_shotgrid_task(
    tracker_id: &str,
    row: &Value,
    custom_map: Option<&BTreeMap<String, WorkStatusState>>,
) -> WorkItem {
    let id_str = row
        .get("id")
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_else(|| "0".into());
    let external_id = if id_str.starts_with("Task:") {
        id_str
    } else {
        format!("Task:{id_str}")
    };
    let title = row
        .get("content")
        .or_else(|| row.get("name"))
        .or_else(|| row.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Untitled Task")
        .to_owned();
    let raw_status = row
        .get("sg_status_list")
        .or_else(|| row.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("wtg")
        .to_owned();
    let step_name = row
        .pointer("/step/name")
        .or_else(|| row.get("task_type"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let project_name = row
        .pointer("/project/name")
        .or_else(|| row.get("project_name"))
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    let entity_type = row
        .pointer("/entity/type")
        .and_then(Value::as_str)
        .unwrap_or("Shot");
    let entity_name = row
        .pointer("/entity/name")
        .and_then(Value::as_str)
        .unwrap_or("root");
    let entity_id = row.pointer("/entity/id").map(|v| {
        format!(
            "{entity_type}:{}",
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        )
    });
    let folder = Some(WorkFolder {
        project: project_name,
        folder_type: entity_type.to_owned(),
        path: format!("/{}/{}", entity_type.to_ascii_lowercase(), entity_name),
        external_id: entity_id,
        parent_id: None,
    });
    let assignee = row
        .get("task_assignees")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|a| a.get("name").and_then(Value::as_str))
        .or_else(|| row.get("assignee").and_then(Value::as_str))
        .map(str::to_owned);
    let dcc_app = infer_dcc_app(step_name.as_deref(), &title);

    WorkItem {
        tracker_id: tracker_id.to_owned(),
        external_id,
        kind: WorkItemKind::DccTask,
        raw_type: Some("Task".into()),
        parent_id: None,
        parent_key: None,
        title,
        description: row
            .get("description")
            .or_else(|| row.get("sg_description"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        status_state: WorkStatusState::normalize(&raw_status, custom_map),
        raw_status,
        task_type: step_name,
        dcc_app,
        assignee,
        priority: row
            .get("sg_priority_1")
            .or_else(|| row.get("priority"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        labels: Vec::new(),
        url: row.get("url").and_then(Value::as_str).map(str::to_owned),
        folder,
        products: Vec::new(),
        agent_session: None,
        updated_at_ms: parse_ts_ms(row.get("updated_at").and_then(Value::as_str)),
        metadata: BTreeMap::new(),
    }
}

fn normalize_kitsu_task(
    tracker_id: &str,
    base_url: &str,
    row: &Value,
    custom_map: Option<&BTreeMap<String, WorkStatusState>>,
) -> WorkItem {
    let external_id = row
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_owned();
    let entity_name = row
        .get("entity_name")
        .and_then(Value::as_str)
        .unwrap_or("item");
    let task_type = row
        .get("task_type_name")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let title = row
        .get("name")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| match &task_type {
            Some(tt) => format!("{entity_name} · {tt}"),
            None => entity_name.to_owned(),
        });
    let raw_status = row
        .get("task_status_short_name")
        .or_else(|| row.get("task_status_name"))
        .or_else(|| row.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("todo")
        .to_owned();
    let project = row
        .get("project_name")
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    let folder_type = row
        .get("entity_type_name")
        .and_then(Value::as_str)
        .unwrap_or("Shot")
        .to_owned();
    let seq = row.get("sequence_name").and_then(Value::as_str);
    let path = match seq {
        Some(s) if !s.is_empty() => format!("/{s}/{entity_name}"),
        _ => format!("/{}/{entity_name}", folder_type.to_ascii_lowercase()),
    };
    let mut products = Vec::new();
    if let Some(prev_id) = row.get("last_preview_file_id").and_then(Value::as_str) {
        let trimmed_base = base_url.trim_end_matches('/');
        products.push(WorkProduct {
            name: "kitsuPreview".into(),
            product_type: "review".into(),
            latest_version: Some(WorkVersion {
                version: row
                    .get("last_preview_file_revision")
                    .and_then(Value::as_u64)
                    .unwrap_or(1) as u32,
                hero: false,
                raw_status: raw_status.clone(),
                status_state: WorkStatusState::normalize(&raw_status, custom_map),
                thumbnail_url: Some(format!(
                    "{trimmed_base}/api/pictures/thumbnails/preview-files/{prev_id}.png"
                )),
                representations: vec![WorkRepresentation {
                    name: "preview".into(),
                    ext: "mp4".into(),
                    uri: format!("{trimmed_base}/api/movies/originals/preview-files/{prev_id}.mp4"),
                    mime_type: Some("video/mp4".into()),
                    gateway_review_id: None,
                }],
            }),
        });
    }
    let dcc_app = infer_dcc_app(task_type.as_deref(), &title);

    WorkItem {
        tracker_id: tracker_id.to_owned(),
        external_id,
        kind: WorkItemKind::DccTask,
        raw_type: task_type.clone().or_else(|| Some("Task".into())),
        parent_id: None,
        parent_key: None,
        title,
        description: row
            .get("entity_description")
            .or_else(|| row.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        status_state: WorkStatusState::normalize(&raw_status, custom_map),
        raw_status,
        task_type,
        dcc_app,
        assignee: row
            .get("assignees")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(Value::as_str)
            .map(str::to_owned),
        priority: row.get("priority").map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        }),
        labels: Vec::new(),
        url: None,
        folder: Some(WorkFolder {
            project,
            folder_type,
            path,
            external_id: row
                .get("entity_id")
                .and_then(Value::as_str)
                .map(str::to_owned),
            parent_id: row
                .get("sequence_id")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }),
        products,
        agent_session: None,
        updated_at_ms: parse_ts_ms(row.get("updated_at").and_then(Value::as_str)),
        metadata: BTreeMap::new(),
    }
}

fn normalize_ayon_task(
    tracker_id: &str,
    project: &str,
    row: &Value,
    custom_map: Option<&BTreeMap<String, WorkStatusState>>,
) -> WorkItem {
    let external_id = row
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_owned();
    let name = row
        .get("label")
        .or_else(|| row.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("Untitled AYON Task")
        .to_owned();
    let raw_status = row
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("Not ready")
        .to_owned();
    let task_type = row
        .get("taskType")
        .or_else(|| row.get("task_type"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let folder_path = row
        .get("folderPath")
        .or_else(|| row.pointer("/folder/path"))
        .and_then(Value::as_str)
        .unwrap_or("/")
        .to_owned();
    let folder_type = row
        .get("folderType")
        .or_else(|| row.pointer("/folder/folderType"))
        .and_then(Value::as_str)
        .unwrap_or("Folder")
        .to_owned();
    let dcc_app = infer_dcc_app(task_type.as_deref(), &name);

    WorkItem {
        tracker_id: tracker_id.to_owned(),
        external_id,
        kind: WorkItemKind::DccTask,
        raw_type: task_type.clone().or_else(|| Some("Task".into())),
        parent_id: None,
        parent_key: None,
        title: name,
        description: row
            .pointer("/attrib/description")
            .or_else(|| row.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        status_state: WorkStatusState::normalize(&raw_status, custom_map),
        raw_status,
        task_type,
        dcc_app,
        assignee: row
            .get("assignees")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(Value::as_str)
            .map(str::to_owned),
        priority: row
            .pointer("/attrib/priority")
            .and_then(Value::as_str)
            .map(str::to_owned),
        labels: row
            .get("tags")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
        url: None,
        folder: Some(WorkFolder {
            project: project.to_owned(),
            folder_type,
            path: folder_path,
            external_id: row
                .get("folderId")
                .and_then(Value::as_str)
                .map(str::to_owned),
            parent_id: None,
        }),
        products: Vec::new(),
        agent_session: None,
        updated_at_ms: parse_ts_ms(
            row.get("updatedAt")
                .or_else(|| row.get("updated_at"))
                .and_then(Value::as_str),
        ),
        metadata: BTreeMap::new(),
    }
}

/// Extract plain text from either a plain string or an Atlassian Document Format (ADF) JSON object.
fn extract_jira_text(value: Option<&Value>) -> String {
    let Some(v) = value else {
        return String::new();
    };
    if let Some(s) = v.as_str() {
        return s.to_owned();
    }
    let mut parts = Vec::new();
    fn walk(node: &Value, out: &mut Vec<String>) {
        if let Some(txt) = node.get("text").and_then(Value::as_str) {
            if !txt.trim().is_empty() {
                out.push(txt.to_owned());
            }
        }
        if let Some(arr) = node.get("content").and_then(Value::as_array) {
            for child in arr {
                walk(child, out);
            }
        }
    }
    walk(v, &mut parts);
    parts.join(" ")
}

/// Normalize a Jira issue row — supports both official Atlassian REST API v3 nested
/// `{ key, fields: { summary, issuetype, parent, status, priority, assignee, project, labels } }`
/// payloads and simplified flat proxy rows.
fn normalize_jira_issue(
    tracker_id: &str,
    row: &Value,
    custom_map: Option<&BTreeMap<String, WorkStatusState>>,
) -> WorkItem {
    let Some(fields) = row.get("fields").and_then(Value::as_object) else {
        return normalize_generic_issue(tracker_id, row, custom_map);
    };
    let external_id = row
        .get("key")
        .or_else(|| row.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_owned();
    let title = fields
        .get("summary")
        .or_else(|| fields.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Untitled Jira Issue")
        .to_owned();
    let description = extract_jira_text(fields.get("description"));
    let issue_type_obj = fields.get("issuetype");
    let raw_type = issue_type_obj
        .and_then(|t| t.get("name").and_then(Value::as_str).or_else(|| t.as_str()))
        .map(str::to_owned);
    let is_subtask = issue_type_obj
        .and_then(|t| t.get("subtask").and_then(Value::as_bool))
        .unwrap_or(false);
    let kind = raw_type
        .as_deref()
        .map(|rt| WorkItemKind::normalize(rt, is_subtask))
        .unwrap_or(if is_subtask {
            WorkItemKind::Subtask
        } else {
            WorkItemKind::Issue
        });
    let parent_id = fields
        .get("parent")
        .and_then(|p| p.get("id").and_then(Value::as_str))
        .map(str::to_owned);
    let parent_key = fields
        .get("parent")
        .and_then(|p| p.get("key").and_then(Value::as_str))
        .map(str::to_owned);
    let raw_status = fields
        .get("status")
        .and_then(|s| s.get("name").and_then(Value::as_str).or_else(|| s.as_str()))
        .unwrap_or("To Do")
        .to_owned();
    let priority = fields
        .get("priority")
        .and_then(|p| p.get("name").and_then(Value::as_str).or_else(|| p.as_str()))
        .map(str::to_owned);
    let assignee = fields
        .get("assignee")
        .and_then(|a| {
            a.get("displayName")
                .or_else(|| a.get("name"))
                .or_else(|| a.get("emailAddress"))
                .and_then(Value::as_str)
                .or_else(|| a.as_str())
        })
        .map(str::to_owned);
    let labels = fields
        .get("labels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let project_key = fields
        .get("project")
        .and_then(|p| {
            p.get("key")
                .or_else(|| p.get("name"))
                .and_then(Value::as_str)
        })
        .map(str::to_owned);
    let folder = project_key.as_ref().map(|pk| WorkFolder {
        project: pk.clone(),
        folder_type: "Project".into(),
        path: format!("/{pk}"),
        external_id: fields
            .get("project")
            .and_then(|p| p.get("id").and_then(Value::as_str))
            .map(str::to_owned),
        parent_id: None,
    });
    let mut metadata = BTreeMap::new();
    if let Some(pk) = &project_key {
        metadata.insert("project".into(), json!(pk));
    }
    if let Some(level) = issue_type_obj.and_then(|t| t.get("hierarchyLevel")) {
        metadata.insert("jira_hierarchy_level".into(), level.clone());
    }
    let dcc_app = infer_dcc_app(raw_type.as_deref(), &title);

    WorkItem {
        tracker_id: tracker_id.to_owned(),
        external_id,
        kind,
        raw_type,
        parent_id,
        parent_key,
        title,
        description,
        status_state: WorkStatusState::normalize(&raw_status, custom_map),
        raw_status,
        task_type: None,
        dcc_app,
        assignee,
        priority,
        labels,
        url: row.get("self").and_then(Value::as_str).map(str::to_owned),
        folder,
        products: Vec::new(),
        agent_session: None,
        updated_at_ms: parse_ts_ms(fields.get("updated").and_then(Value::as_str)),
        metadata,
    }
}

fn normalize_generic_issue(
    tracker_id: &str,
    row: &Value,
    custom_map: Option<&BTreeMap<String, WorkStatusState>>,
) -> WorkItem {
    let external_id = row
        .get("identifier")
        .or_else(|| row.get("key"))
        .or_else(|| row.get("number"))
        .or_else(|| row.get("id"))
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_else(|| "unknown".into());
    let title = row
        .get("title")
        .or_else(|| row.get("summary"))
        .or_else(|| row.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("Untitled Issue")
        .to_owned();
    let raw_status = row
        .get("status")
        .or_else(|| row.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("todo")
        .to_owned();
    let raw_type = row
        .get("raw_type")
        .or_else(|| row.get("issue_type"))
        .or_else(|| row.get("issuetype"))
        .or_else(|| row.get("type"))
        .or_else(|| row.get("kind"))
        .and_then(|v| v.as_str().or_else(|| v.get("name").and_then(Value::as_str)))
        .map(str::to_owned);
    let is_subtask = row.get("subtask").and_then(Value::as_bool).unwrap_or(false);
    let kind = raw_type
        .as_deref()
        .map(|rt| WorkItemKind::normalize(rt, is_subtask))
        .unwrap_or(if is_subtask {
            WorkItemKind::Subtask
        } else {
            WorkItemKind::Issue
        });
    let parent_id = row
        .get("parent_id")
        .or_else(|| row.get("story_id"))
        .or_else(|| row.pointer("/parent/id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let parent_key = row
        .get("parent_key")
        .or_else(|| row.pointer("/parent/key"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let labels = row
        .get("labels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| {
                    v.as_str()
                        .or_else(|| v.get("name").and_then(Value::as_str))
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default();

    WorkItem {
        tracker_id: tracker_id.to_owned(),
        external_id,
        kind,
        raw_type,
        parent_id,
        parent_key,
        title,
        description: row
            .get("description")
            .or_else(|| row.get("body"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        status_state: WorkStatusState::normalize(&raw_status, custom_map),
        raw_status,
        task_type: None,
        dcc_app: None,
        assignee: row
            .get("assignee")
            .and_then(|v| v.as_str().or_else(|| v.get("name").and_then(Value::as_str)))
            .map(str::to_owned),
        priority: row
            .get("priority")
            .and_then(Value::as_str)
            .map(str::to_owned),
        labels,
        url: row
            .get("url")
            .or_else(|| row.get("html_url"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        folder: None,
        products: Vec::new(),
        agent_session: None,
        updated_at_ms: parse_ts_ms(
            row.get("updated_at")
                .or_else(|| row.get("updatedAt"))
                .and_then(Value::as_str),
        ),
        metadata: BTreeMap::new(),
    }
}

async fn read_list_response(mut resp: reqwest::Response) -> Result<Value, ServerError> {
    const LIMIT: usize = 2 * 1024 * 1024;
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|_| ServerError::BadGateway("tracker list read failed".into()))?
    {
        if chunk.len() > LIMIT - bytes.len() {
            return Err(ServerError::BadGateway("tracker list exceeds 2 MiB".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| ServerError::BadGateway("invalid tracker list JSON".into()))
}

fn http_list_rows(body: &Value) -> Result<&[Value], ServerError> {
    extract_rows(body)
        .filter(|rows| rows.iter().all(Value::is_object))
        .ok_or_else(|| ServerError::BadGateway("invalid tracker list format".into()))
}

fn extract_rows(body: &Value) -> Option<&[Value]> {
    if let Some(arr) = body.as_array() {
        return Some(arr);
    }
    for key in ["items", "tasks", "issues", "entities", "data", "result"] {
        if let Some(arr) = body.get(key).and_then(Value::as_array) {
            return Some(arr);
        }
        if let Some(arr) = body
            .get(key)
            .and_then(|v| {
                v.get("entities")
                    .or_else(|| v.get("items"))
                    .or_else(|| v.get("tasks"))
            })
            .and_then(Value::as_array)
        {
            return Some(arr);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Core programmatic functions (shared by HTTP routes & `cuemesh_tracker` MCP)
// ---------------------------------------------------------------------------

pub(crate) fn list_trackers(state: &AppState) -> Value {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return json!({
            "count": 0,
            "trackers": [],
        });
    }
    let specs: Vec<CustomRuntimeSpec> = state
        .custom_runtimes
        .list()
        .into_iter()
        .filter(|s| s.kind == CustomRuntimeKind::WorkTracker)
        .collect();
    let trackers: Vec<Value> = specs
        .into_iter()
        .map(|spec| {
            let driver = driver_of(&spec);
            let health = state.custom_runtimes.health_of(&spec.id);
            json!({
                "id": spec.id,
                "name": spec.name,
                "driver": driver,
                "enabled": spec.enabled,
                "direction": spec.direction,
                "capabilities": ["list_items", "get_item", "transition", "comment", "dispatch"],
                "bridge_capabilities": IssueBridgeCapabilities::for_driver(&driver),
                "health": health,
            })
        })
        .collect();
    json!({
        "count": trackers.len(),
        "trackers": trackers,
    })
}

pub(crate) async fn list_items(
    state: &AppState,
    tracker_id: &str,
    filter: ListItemsFilter,
) -> Result<Value, ServerError> {
    let spec = tracker_spec(state, tracker_id)?;
    let driver = driver_of(&spec);
    let custom_map = custom_status_map(&spec);
    let limit = filter.limit.unwrap_or(30).clamp(1, 100);
    let token = resolve_secret_token(state, &spec);

    let mut items: Vec<WorkItem> = match driver.as_str() {
        "dcc-mcp-fpt" => {
            let gw =
                cfg_str(&spec, &["gateway_url", "base_url"]).unwrap_or("http://127.0.0.1:9765");
            let client = build_tracker_http_client(gw)?;
            let (dcc_type, inst_short) = resolve_fpt_gateway_instance(&client, gw).await?;
            let mut args = json!({
                "entity_type": "Task",
                "fields": ["id", "content", "sg_status_list", "entity", "step", "task_assignees", "project", "updated_at", "description"],
                "limit": limit,
            });
            if let Some(proj) = filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["default_project"]))
            {
                args["project"] = json!(proj);
            }
            let body = call_fpt_gateway_tool(
                &client,
                gw,
                &dcc_type,
                &inst_short,
                "shotgrid-crud__find_entities",
                args,
            )
            .await?;
            extract_rows(&body)
                .unwrap_or_default()
                .iter()
                .map(|row| normalize_shotgrid_task(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "fpt-cli" => {
            let bin = cfg_str(&spec, &["binary_path"]).unwrap_or("fpt");
            let mut cmd = tokio::process::Command::new(bin);
            cmd.args(["entity", "find", "Task", "--limit", &limit.to_string()]);
            if let Some(proj) = filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["default_project"]))
            {
                cmd.args(["--project", proj]);
            }
            let out = timeout(Duration::from_secs(10), cmd.output())
                .await
                .map_err(|_| ServerError::BadGateway("fpt-cli timed out".into()))?
                .map_err(|e| ServerError::BadGateway(format!("failed to invoke fpt-cli: {e}")))?;
            if !out.status.success() {
                let err_txt = String::from_utf8_lossy(&out.stderr);
                return Err(ServerError::BadGateway(format!(
                    "fpt-cli returned non-zero: {}",
                    err_txt.trim()
                )));
            }
            let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|_| json!([]));
            extract_rows(&parsed)
                .unwrap_or_default()
                .iter()
                .map(|row| normalize_shotgrid_task(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "kitsu" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("kitsu tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let url = match filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["default_project"]))
            {
                Some(proj) => format!("{base}/api/data/projects/{proj}/tasks"),
                None => format!("{base}/api/data/user/tasks"),
            };
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("kitsu request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "kitsu returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_kitsu_task(&spec.id, base, row, custom_map.as_ref()))
                .collect()
        }
        "ayon" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("ayon tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let project = filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["default_project"]))
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "ayon tracker requires 'project' param or config.default_project".into(),
                    )
                })?;
            let client = build_tracker_http_client(base)?;
            let url = format!("{base}/api/projects/{project}/tasks");
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.header("X-Api-Key", tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("ayon request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "ayon returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_ayon_task(&spec.id, project, row, custom_map.as_ref()))
                .collect()
        }
        "jira" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("jira tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let url = match filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["default_project"]))
            {
                Some(proj) => {
                    format!("{base}/rest/api/3/search?jql=project={proj}&maxResults={limit}")
                }
                None => format!("{base}/rest/api/3/search?maxResults={limit}"),
            };
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("jira request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "jira returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_jira_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "tapd" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("tapd tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let url = match filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["workspace_id", "default_project"]))
            {
                Some(wid) => format!("{base}/stories?workspace_id={wid}&limit={limit}"),
                None => format!("{base}/stories?limit={limit}"),
            };
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("tapd request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "tapd returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_generic_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "ftrack" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("ftrack tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let url = format!("{base}/tasks?limit={limit}");
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.header("ftrack-api-key", tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("ftrack request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "ftrack returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_generic_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "multica" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("multica tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let url = match cfg_str(&spec, &["workspace_id"]) {
                Some(wid) => format!("{base}/api/v1/workspaces/{wid}/issues"),
                None => format!("{base}/v1/issues"),
            };
            let mut req = client.get(&url);
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("multica request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "multica returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_generic_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        "github" => {
            let base = cfg_str(&spec, &["base_url"])
                .unwrap_or("https://api.github.com")
                .trim_end_matches('/');
            let repo = filter
                .project
                .as_deref()
                .or_else(|| cfg_str(&spec, &["repo", "default_project"]))
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "github tracker requires config.repo (owner/name)".into(),
                    )
                })?;
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .get(format!("{base}/repos/{repo}/issues?per_page={limit}"))
                .header("User-Agent", "cuemesh-work-tracker");
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("github request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "github returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_generic_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
        _ => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest(format!(
                        "tracker '{driver}' requires config.base_url"
                    ))
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client.get(format!("{base}/items"));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("tracker request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "tracker returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let body = read_list_response(resp).await?;
            http_list_rows(&body)?
                .iter()
                .map(|row| normalize_generic_issue(&spec.id, row, custom_map.as_ref()))
                .collect()
        }
    };

    // Hydrate live Linear-inspired AgentSession bindings onto every matching WorkItem.
    let bindings = load_bindings(state).await.unwrap_or_default();
    for item in &mut items {
        let bk = binding_key(&item.tracker_id, &item.external_id);
        if let Some(b) = bindings.get(&bk) {
            item.agent_session = Some(reconcile_session_state(state, &b.session).await);
        }
    }

    // Apply client filters (status, assignee, query) and deterministic newest-first sorting.
    if let Some(status_q) = filter
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let norm = WorkStatusState::normalize(status_q, custom_map.as_ref());
        items.retain(|i| i.status_state == norm || i.raw_status.eq_ignore_ascii_case(status_q));
    }
    if let Some(assignee_q) = filter
        .assignee
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let low = assignee_q.to_ascii_lowercase();
        items.retain(|i| {
            i.assignee
                .as_deref()
                .is_some_and(|a| a.to_ascii_lowercase().contains(&low))
        });
    }
    if let Some(q) = filter
        .query
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let low = q.to_ascii_lowercase();
        items.retain(|i| {
            i.title.to_ascii_lowercase().contains(&low)
                || i.description.to_ascii_lowercase().contains(&low)
                || i.external_id.to_ascii_lowercase().contains(&low)
                || i.folder
                    .as_ref()
                    .is_some_and(|f| f.path.to_ascii_lowercase().contains(&low))
        });
    }
    items.sort_by(|a, b| {
        b.updated_at_ms
            .cmp(&a.updated_at_ms)
            .then_with(|| a.external_id.cmp(&b.external_id))
    });
    items.truncate(limit);

    Ok(json!({
        "tracker_id": spec.id,
        "driver": driver,
        "count": items.len(),
        "items": items,
    }))
}

pub(crate) async fn get_item(
    state: &AppState,
    tracker_id: &str,
    external_id: &str,
    project: Option<String>,
) -> Result<WorkItem, ServerError> {
    let spec = tracker_spec(state, tracker_id)?;
    let driver = driver_of(&spec);
    let custom_map = custom_status_map(&spec);
    let token = resolve_secret_token(state, &spec);

    // Prefer direct item lookup endpoints so issues beyond the first search page
    // are always reachable; fall back to list_items when a simplified proxy only
    // exposes collection routes (HTTP 404/405).
    match driver.as_str() {
        "jira" => {
            if let Some(base) = cfg_str(&spec, &["base_url", "url"]) {
                let base = base.trim_end_matches('/');
                let client = build_tracker_http_client(base)?;
                let mut req = client.get(format!("{base}/rest/api/3/issue/{external_id}"));
                if let Some(tok) = &token {
                    req = req.bearer_auth(tok);
                }
                match req.send().await {
                    Ok(resp) if resp.status().is_success() => {
                        if let Ok(body) = resp.json::<Value>().await {
                            if body.is_object()
                                && (body.get("key").is_some() || body.get("id").is_some())
                            {
                                let mut item =
                                    normalize_jira_issue(&spec.id, &body, custom_map.as_ref());
                                let bindings = load_bindings(state).await.unwrap_or_default();
                                if let Some(b) =
                                    bindings.get(&binding_key(&spec.id, &item.external_id))
                                {
                                    item.agent_session =
                                        Some(reconcile_session_state(state, &b.session).await);
                                }
                                return Ok(item);
                            }
                        }
                    }
                    Ok(resp) if matches!(resp.status().as_u16(), 404 | 405) => {}
                    Ok(resp) => {
                        return Err(ServerError::BadGateway(format!(
                            "jira get_item returned HTTP {}",
                            resp.status().as_u16()
                        )));
                    }
                    Err(e) => {
                        return Err(ServerError::BadGateway(format!(
                            "jira get_item failed: {e}"
                        )));
                    }
                }
            }
        }
        "kitsu" => {
            if let Some(base) = cfg_str(&spec, &["base_url", "url"]) {
                let base = base.trim_end_matches('/');
                let client = build_tracker_http_client(base)?;
                let mut req = client.get(format!("{base}/api/data/tasks/{external_id}"));
                if let Some(tok) = &token {
                    req = req.bearer_auth(tok);
                }
                if let Ok(resp) = req.send().await {
                    if resp.status().is_success() {
                        if let Ok(body) = resp.json::<Value>().await {
                            if body.is_object() && body.get("id").is_some() {
                                let mut item = normalize_kitsu_task(
                                    &spec.id,
                                    base,
                                    &body,
                                    custom_map.as_ref(),
                                );
                                let bindings = load_bindings(state).await.unwrap_or_default();
                                if let Some(b) =
                                    bindings.get(&binding_key(&spec.id, &item.external_id))
                                {
                                    item.agent_session =
                                        Some(reconcile_session_state(state, &b.session).await);
                                }
                                return Ok(item);
                            }
                        }
                    }
                }
            }
        }
        "ayon" => {
            if let (Some(base), Some(proj)) = (
                cfg_str(&spec, &["base_url", "url"]),
                project
                    .as_deref()
                    .or_else(|| cfg_str(&spec, &["default_project"])),
            ) {
                let base = base.trim_end_matches('/');
                let client = build_tracker_http_client(base)?;
                let mut req = client.get(format!("{base}/api/projects/{proj}/tasks/{external_id}"));
                if let Some(tok) = &token {
                    req = req.header("X-Api-Key", tok);
                }
                if let Ok(resp) = req.send().await {
                    if resp.status().is_success() {
                        if let Ok(body) = resp.json::<Value>().await {
                            if body.is_object() && body.get("id").is_some() {
                                let mut item =
                                    normalize_ayon_task(&spec.id, proj, &body, custom_map.as_ref());
                                let bindings = load_bindings(state).await.unwrap_or_default();
                                if let Some(b) =
                                    bindings.get(&binding_key(&spec.id, &item.external_id))
                                {
                                    item.agent_session =
                                        Some(reconcile_session_state(state, &b.session).await);
                                }
                                return Ok(item);
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }

    let listed = list_items(
        state,
        tracker_id,
        ListItemsFilter {
            project,
            limit: Some(100),
            ..Default::default()
        },
    )
    .await?;
    let items: Vec<WorkItem> = serde_json::from_value(listed["items"].clone()).unwrap_or_default();
    items
        .into_iter()
        .find(|i| {
            i.external_id == external_id
                || i.external_id
                    .strip_prefix("Task:")
                    .is_some_and(|tail| tail == external_id)
        })
        .ok_or_else(|| {
            ServerError::NotFound(format!(
                "work item '{external_id}' in tracker '{tracker_id}'"
            ))
        })
}

#[derive(Deserialize)]
pub(crate) struct TransitionInput {
    pub status: String,
    #[serde(default = "default_true")]
    pub dry_run: bool,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub approval_id: Option<String>,
}

fn default_true() -> bool {
    true
}

pub(crate) async fn transition_item(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    tracker_id: &str,
    external_id: &str,
    input: TransitionInput,
) -> Result<Value, ServerError> {
    let spec = tracker_spec(state, tracker_id)?;
    let driver = driver_of(&spec);
    let target_status = input.status.trim();
    if target_status.is_empty() {
        return Err(ServerError::InvalidRequest("status cannot be empty".into()));
    }
    let effective_project = input
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| cfg_str(&spec, &["default_project"]))
        .map(str::to_owned);
    if driver == "ayon" && effective_project.is_none() {
        return Err(ServerError::InvalidRequest(
            "ayon transition requires project".into(),
        ));
    }
    let normalized_state =
        WorkStatusState::normalize(target_status, custom_status_map(&spec).as_ref());
    let plan = TrackerWritePlan {
        tracker_id: spec.id.clone(),
        action: "transition".into(),
        external_id: external_id.to_owned(),
        dry_run: input.dry_run,
        changes: json!({
            "driver": driver,
            "project": effective_project,
            "raw_status": target_status,
            "normalized_status_state": normalized_state,
        }),
        approval_id: input.approval_id.clone(),
    };
    if input.dry_run {
        return Ok(json!({ "executed": false, "plan": plan }));
    }
    let write_payload = json!({ "status": target_status });
    let approved_record = match enforce_tracker_write_policy(
        state,
        principal,
        headers,
        &spec,
        "transition",
        external_id,
        effective_project.as_deref(),
        &write_payload,
        input.approval_id.as_deref(),
    )
    .await?
    {
        TrackerWriteGate::Blocked(gate) => return Ok(gate),
        TrackerWriteGate::Proceed { approved_record } => approved_record,
    };

    let token = resolve_secret_token(state, &spec);
    let driver_response = match driver.as_str() {
        "dcc-mcp-fpt" => {
            let gw =
                cfg_str(&spec, &["gateway_url", "base_url"]).unwrap_or("http://127.0.0.1:9765");
            let client = build_tracker_http_client(gw)?;
            let (dcc_type, inst_short) = resolve_fpt_gateway_instance(&client, gw).await?;
            let numeric_id = external_id.strip_prefix("Task:").unwrap_or(external_id);
            let id_val: Value = numeric_id
                .parse::<i64>()
                .map(|n| json!(n))
                .unwrap_or_else(|_| json!(numeric_id));
            call_fpt_gateway_tool(
                &client,
                gw,
                &dcc_type,
                &inst_short,
                "shotgrid-crud__update_entity",
                json!({
                    "entity_type": "Task",
                    "entity_id": id_val,
                    "data": { "sg_status_list": target_status }
                }),
            )
            .await?
        }
        "kitsu" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("kitsu requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .post(format!("{base}/api/actions/tasks/{external_id}/comment"))
                .json(&json!({ "task_status_short_name": target_status, "comment": "" }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("kitsu transition failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "kitsu transition returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        "ayon" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| ServerError::InvalidRequest("ayon requires config.base_url".into()))?
                .trim_end_matches('/');
            let project = effective_project.as_deref().ok_or_else(|| {
                ServerError::InvalidRequest("ayon transition requires project".into())
            })?;
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .patch(format!("{base}/api/projects/{project}/tasks/{external_id}"))
                .json(&json!({ "status": target_status }));
            if let Some(tok) = &token {
                req = req.header("X-Api-Key", tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("ayon transition failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "ayon transition returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        "jira" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| ServerError::InvalidRequest("jira requires config.base_url".into()))?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            // Standard Atlassian Jira REST API v3 transition workflow:
            // GET /rest/api/3/issue/{key}/transitions -> POST matching transition ID.
            // Falls back to flat PATCH /items/{key} ONLY when the native transitions
            // endpoint is unsupported (HTTP 404 or 405).
            let trans_url = format!("{base}/rest/api/3/issue/{external_id}/transitions");
            let mut list_req = client.get(&trans_url);
            if let Some(tok) = &token {
                list_req = list_req.bearer_auth(tok);
            }
            let list_resp = list_req.send().await.map_err(|e| {
                ServerError::BadGateway(format!("jira transitions lookup failed: {e}"))
            })?;
            if list_resp.status().is_success() {
                let body = list_resp
                    .json::<Value>()
                    .await
                    .unwrap_or_else(|_| json!({}));
                let tid = body
                    .get("transitions")
                    .and_then(Value::as_array)
                    .and_then(|arr| {
                        arr.iter().find_map(|t| {
                            let id = t.get("id").and_then(Value::as_str)?;
                            let name = t.get("name").and_then(Value::as_str).unwrap_or("");
                            let to_name = t
                                .pointer("/to/name")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if name.eq_ignore_ascii_case(target_status)
                                || to_name.eq_ignore_ascii_case(target_status)
                            {
                                Some(id.to_owned())
                            } else {
                                None
                            }
                        })
                    })
                    .ok_or_else(|| {
                        ServerError::InvalidRequest(format!(
                            "no Jira transition matches status '{target_status}' for '{external_id}'"
                        ))
                    })?;
                let mut post_req = client
                    .post(&trans_url)
                    .json(&json!({ "transition": { "id": tid } }));
                if let Some(tok) = &token {
                    post_req = post_req.bearer_auth(tok);
                }
                let resp = post_req
                    .send()
                    .await
                    .map_err(|e| ServerError::BadGateway(format!("jira transition failed: {e}")))?;
                if !resp.status().is_success() {
                    return Err(ServerError::BadGateway(format!(
                        "jira transition returned HTTP {}",
                        resp.status().as_u16()
                    )));
                }
                json!({ "ok": true, "jira_transition_id": tid, "api": "jira-v3" })
            } else if matches!(list_resp.status().as_u16(), 404 | 405) {
                let mut req = client
                    .patch(format!("{base}/items/{external_id}"))
                    .json(&json!({ "status": target_status }));
                if let Some(tok) = &token {
                    req = req.bearer_auth(tok);
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| ServerError::BadGateway(format!("jira transition failed: {e}")))?;
                if !resp.status().is_success() {
                    return Err(ServerError::BadGateway(format!(
                        "jira transition returned HTTP {}",
                        resp.status().as_u16()
                    )));
                }
                resp.json::<Value>()
                    .await
                    .unwrap_or_else(|_| json!({ "ok": true }))
            } else {
                return Err(ServerError::BadGateway(format!(
                    "jira transitions lookup returned HTTP {}",
                    list_resp.status().as_u16()
                )));
            }
        }
        "multica" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("multica requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .patch(format!("{base}/v1/issues/{external_id}"))
                .json(&json!({ "status": target_status }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("multica transition failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "multica transition returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        _ => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .patch(format!("{base}/items/{external_id}"))
                .json(&json!({ "status": target_status }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("tracker transition failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "tracker transition returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
    };

    consume_tracker_approval(state, approved_record).await;

    if let Some(p) = principal {
        accounts::record_audit(
            state,
            p,
            "work_tracker.transition",
            &format!("{tracker_id}:{external_id}"),
            AuditOutcome::Allowed,
            BTreeMap::from([("status".into(), json!(target_status))]),
        )
        .await;
    }

    Ok(json!({
        "executed": true,
        "plan": plan,
        "result": driver_response,
    }))
}

#[derive(Deserialize)]
pub(crate) struct CommentInput {
    pub body: String,
    #[serde(default = "default_true")]
    pub dry_run: bool,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub approval_id: Option<String>,
}

pub(crate) async fn comment_item(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    tracker_id: &str,
    external_id: &str,
    input: CommentInput,
) -> Result<Value, ServerError> {
    let spec = tracker_spec(state, tracker_id)?;
    let driver = driver_of(&spec);
    let body_text = input.body.trim();
    if body_text.is_empty() {
        return Err(ServerError::InvalidRequest(
            "comment body cannot be empty".into(),
        ));
    }
    let effective_project = input
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| cfg_str(&spec, &["default_project"]))
        .map(str::to_owned);
    if driver == "ayon" && effective_project.is_none() {
        return Err(ServerError::InvalidRequest(
            "ayon comment requires project".into(),
        ));
    }
    let plan = TrackerWritePlan {
        tracker_id: spec.id.clone(),
        action: "comment".into(),
        external_id: external_id.to_owned(),
        dry_run: input.dry_run,
        changes: json!({
            "driver": driver,
            "project": effective_project,
            "body": body_text,
        }),
        approval_id: input.approval_id.clone(),
    };
    if input.dry_run {
        return Ok(json!({ "executed": false, "plan": plan }));
    }
    let write_payload = json!({ "body": body_text });
    let approved_record = match enforce_tracker_write_policy(
        state,
        principal,
        headers,
        &spec,
        "comment",
        external_id,
        effective_project.as_deref(),
        &write_payload,
        input.approval_id.as_deref(),
    )
    .await?
    {
        TrackerWriteGate::Blocked(gate) => return Ok(gate),
        TrackerWriteGate::Proceed { approved_record } => approved_record,
    };

    let token = resolve_secret_token(state, &spec);
    let driver_response = match driver.as_str() {
        "dcc-mcp-fpt" => {
            let gw =
                cfg_str(&spec, &["gateway_url", "base_url"]).unwrap_or("http://127.0.0.1:9765");
            let client = build_tracker_http_client(gw)?;
            let (dcc_type, inst_short) = resolve_fpt_gateway_instance(&client, gw).await?;
            let numeric_id = external_id.strip_prefix("Task:").unwrap_or(external_id);
            let id_val: Value = numeric_id
                .parse::<i64>()
                .map(|n| json!(n))
                .unwrap_or_else(|_| json!(numeric_id));
            call_fpt_gateway_tool(
                &client,
                gw,
                &dcc_type,
                &inst_short,
                "shotgrid-note__create_note",
                json!({
                    "note_links": [{ "type": "Task", "id": id_val }],
                    "content": body_text,
                    "subject": format!("CueMesh Update ({external_id})")
                }),
            )
            .await?
        }
        "kitsu" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("kitsu requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .post(format!("{base}/api/actions/tasks/{external_id}/comment"))
                .json(&json!({ "comment": body_text }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("kitsu comment failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "kitsu comment returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        "ayon" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| ServerError::InvalidRequest("ayon requires config.base_url".into()))?
                .trim_end_matches('/');
            let project = effective_project.as_deref().ok_or_else(|| {
                ServerError::InvalidRequest("ayon comment requires project".into())
            })?;
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .post(format!(
                    "{base}/api/projects/{project}/tasks/{external_id}/activities"
                ))
                .json(&json!({ "activityType": "comment", "body": body_text }));
            if let Some(tok) = &token {
                req = req.header("X-Api-Key", tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("ayon comment failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "ayon comment returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        "jira" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| ServerError::InvalidRequest("jira requires config.base_url".into()))?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let v3_url = format!("{base}/rest/api/3/issue/{external_id}/comment");
            let adf_body = json!({
                "body": {
                    "type": "doc",
                    "version": 1,
                    "content": [{
                        "type": "paragraph",
                        "content": [{ "type": "text", "text": body_text }]
                    }]
                }
            });
            let mut v3_req = client.post(&v3_url).json(&adf_body);
            if let Some(tok) = &token {
                v3_req = v3_req.bearer_auth(tok);
            }
            match v3_req.send().await {
                Ok(resp) if resp.status().is_success() => resp
                    .json::<Value>()
                    .await
                    .unwrap_or_else(|_| json!({ "ok": true, "api": "jira-v3" })),
                Ok(resp) if matches!(resp.status().as_u16(), 404 | 405) => {
                    let mut req = client
                        .post(format!("{base}/items/{external_id}/comments"))
                        .json(&json!({ "body": body_text }));
                    if let Some(tok) = &token {
                        req = req.bearer_auth(tok);
                    }
                    let fallback = req.send().await.map_err(|e| {
                        ServerError::BadGateway(format!("jira comment failed: {e}"))
                    })?;
                    if !fallback.status().is_success() {
                        return Err(ServerError::BadGateway(format!(
                            "jira comment returned HTTP {}",
                            fallback.status().as_u16()
                        )));
                    }
                    fallback
                        .json::<Value>()
                        .await
                        .unwrap_or_else(|_| json!({ "ok": true }))
                }
                Ok(resp) => {
                    return Err(ServerError::BadGateway(format!(
                        "jira comment returned HTTP {}",
                        resp.status().as_u16()
                    )));
                }
                Err(e) => {
                    return Err(ServerError::BadGateway(format!("jira comment failed: {e}")));
                }
            }
        }
        "multica" => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("multica requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .post(format!("{base}/v1/issues/{external_id}/comments"))
                .json(&json!({ "body": body_text }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("multica comment failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "multica comment returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
        _ => {
            let base = cfg_str(&spec, &["base_url", "url"])
                .ok_or_else(|| {
                    ServerError::InvalidRequest("tracker requires config.base_url".into())
                })?
                .trim_end_matches('/');
            let client = build_tracker_http_client(base)?;
            let mut req = client
                .post(format!("{base}/items/{external_id}/comments"))
                .json(&json!({ "body": body_text }));
            if let Some(tok) = &token {
                req = req.bearer_auth(tok);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServerError::BadGateway(format!("tracker comment failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServerError::BadGateway(format!(
                    "tracker comment returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            resp.json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": true }))
        }
    };

    consume_tracker_approval(state, approved_record).await;

    if let Some(p) = principal {
        accounts::record_audit(
            state,
            p,
            "work_tracker.comment",
            &format!("{tracker_id}:{external_id}"),
            AuditOutcome::Allowed,
            BTreeMap::new(),
        )
        .await;
    }

    Ok(json!({
        "executed": true,
        "plan": plan,
        "result": driver_response,
    }))
}

#[derive(Deserialize, Default)]
pub(crate) struct DispatchItemInput {
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub instruction: Option<String>,
    #[serde(default)]
    pub mode: superagent::SuperMode,
    #[serde(default)]
    pub wait: bool,
}

pub(crate) async fn dispatch_item(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    tracker_id: &str,
    external_id: &str,
    input: DispatchItemInput,
) -> Result<Value, ServerError> {
    let item = get_item(state, tracker_id, external_id, input.project.clone()).await?;
    let folder_line = item
        .folder
        .as_ref()
        .map(|f| format!("\nFolder: {} ({} / {})", f.path, f.project, f.folder_type))
        .unwrap_or_default();
    let extra = input
        .instruction
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("\nOperator instruction: {s}"))
        .unwrap_or_default();
    let goal = format!(
        "[WorkItem {}/{}] {} (status: {} / {:?}){}\n{}{}",
        item.tracker_id,
        item.external_id,
        item.title,
        item.raw_status,
        item.status_state,
        folder_line,
        item.description,
        extra
    );
    let dcc_target = item.dcc_app.as_ref().map(|app| superagent::DccTargetSpec {
        app: Some(app.clone()),
        instance_id: None,
    });
    let lineage = superagent::CallLineage::from_headers_and_body(headers, None);
    let req = superagent::SuperRunRequest {
        goal,
        mode: input.mode,
        agent_id: input.agent_id,
        capabilities: item
            .task_type
            .iter()
            .cloned()
            .chain(item.dcc_app.iter().cloned())
            .collect(),
        skill_ids: Vec::new(),
        context_refs: Vec::new(),
        dcc_target,
        workers: Vec::new(),
        session_id: None,
        use_evolution: None,
        record_evidence: Some(true),
        intent_tag: Some(format!("tracker:{tracker_id}")),
        budget: Default::default(),
        wait: input.wait,
        call_lineage: None,
        source: Some(format!("tracker:{tracker_id}")),
        runtime_fallback: None,
    };
    let (_, receipt) = superagent::delegate_internal(state, req, lineage, None, principal).await?;

    let super_run_id = receipt
        .get("id")
        .or_else(|| receipt.pointer("/super_run/id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let session_id = receipt
        .get("root_session_id")
        .or_else(|| receipt.pointer("/super_run/root_session_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let agent_id = receipt
        .get("primary_agent_id")
        .or_else(|| receipt.pointer("/super_run/primary_agent_id"))
        .and_then(Value::as_str)
        .unwrap_or("auto")
        .to_owned();

    let agent_session = TrackerAgentSession {
        session_id,
        super_run_id,
        agent_id,
        state: AgentSessionState::Working,
        updated_at: now(),
    };
    save_binding(
        state,
        StoredTrackerBinding {
            tracker_id: item.tracker_id.clone(),
            external_id: item.external_id.clone(),
            title: item.title.clone(),
            folder_path: item.folder.as_ref().map(|f| f.path.clone()),
            session: agent_session.clone(),
        },
    )
    .await?;

    Ok(json!({
        "work_item": item,
        "agent_session": agent_session,
        "super_run": receipt,
    }))
}

// ---------------------------------------------------------------------------
// Orca-inspired Unified `Needs You` Inbox
// ---------------------------------------------------------------------------

pub(crate) async fn needs_you_inbox(state: &AppState, limit: usize) -> Result<Value, ServerError> {
    let limit = limit.clamp(1, 100);
    let mut entries: Vec<(u8, i64, Value)> = Vec::new();
    let mut approval_count = 0usize;
    let mut failed_run_count = 0usize;
    let mut tracker_attention_count = 0usize;

    // 1. Pending durable PolicyGuard / tool approvals.
    if let Ok(approvals) = state.store.list_approvals().await {
        for apr in approvals.into_iter().filter(|a| a.status == "pending") {
            approval_count += 1;
            let ts = parse_ts_ms(Some(&apr.created_at));
            entries.push((
                0,
                ts,
                json!({
                    "kind": "approval",
                    "priority": "urgent",
                    "id": apr.id,
                    "title": format!("Approval needed: {}", apr.summary),
                    "summary": apr.summary,
                    "session_id": apr.session_id,
                    "run_id": apr.run_id,
                    "created_at": apr.created_at,
                    "ts_ms": ts,
                }),
            ));
        }
    }

    // 2. Linked WorkTracker AgentSessions needing input or failed.
    if let Ok(bindings) = load_bindings(state).await {
        for b in bindings.into_values() {
            let reconciled = reconcile_session_state(state, &b.session).await;
            if matches!(
                reconciled.state,
                AgentSessionState::NeedsInput | AgentSessionState::Failed
            ) {
                tracker_attention_count += 1;
                let ts = parse_ts_ms(Some(&reconciled.updated_at));
                entries.push((
                    1,
                    ts,
                    json!({
                        "kind": "tracker_attention",
                        "priority": if reconciled.state == AgentSessionState::NeedsInput { "high" } else { "normal" },
                        "tracker_id": b.tracker_id,
                        "external_id": b.external_id,
                        "title": b.title,
                        "folder_path": b.folder_path,
                        "agent_session": reconciled,
                        "ts_ms": ts,
                    }),
                ));
            }
        }
    }

    // 3. Recent failed SuperRuns needing human decision / retry.
    if let Ok((_, idx)) = state.store.settings("super-runs:v1:index").await {
        let ids: Vec<String> = idx
            .get("ids")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        for rid in ids.into_iter().take(40) {
            if let Ok(rec) = superagent::load_super_run(state, &rid).await {
                if rec.status == "failed" {
                    failed_run_count += 1;
                    let ts = parse_ts_ms(Some(&rec.updated_at));
                    entries.push((
                        2,
                        ts,
                        json!({
                            "kind": "super_run_failed",
                            "priority": "normal",
                            "id": rec.id,
                            "title": rec.goal,
                            "agent_id": rec.primary_agent_id,
                            "session_id": rec.root_session_id,
                            "error": rec.error,
                            "updated_at": rec.updated_at,
                            "ts_ms": ts,
                        }),
                    ));
                }
            }
        }
    }

    entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    let items: Vec<Value> = entries.into_iter().take(limit).map(|(_, _, v)| v).collect();

    Ok(json!({
        "total": items.len(),
        "counts": {
            "approvals": approval_count,
            "tracker_attention": tracker_attention_count,
            "failed_runs": failed_run_count,
        },
        "items": items,
    }))
}

// ---------------------------------------------------------------------------
// Axum HTTP handlers
// ---------------------------------------------------------------------------

async fn list_trackers_handler(ScopedState(state): ScopedState) -> Json<Value> {
    Json(list_trackers(&state))
}

async fn list_items_handler(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
    Query(filter): Query<ListItemsFilter>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(list_items(&state, &id, filter).await?))
}

#[derive(Deserialize, Default)]
struct ItemQuery {
    #[serde(default)]
    project: Option<String>,
}

async fn get_item_handler(
    ScopedState(state): ScopedState,
    Path((id, external_id)): Path<(String, String)>,
    Query(q): Query<ItemQuery>,
) -> Result<Json<WorkItem>, ServerError> {
    Ok(Json(get_item(&state, &id, &external_id, q.project).await?))
}

async fn transition_item_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path((id, external_id)): Path<(String, String)>,
    Json(input): Json<TransitionInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        transition_item(
            &state,
            principal.as_deref(),
            &headers,
            &id,
            &external_id,
            input,
        )
        .await?,
    ))
}

async fn comment_item_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path((id, external_id)): Path<(String, String)>,
    Json(input): Json<CommentInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        comment_item(
            &state,
            principal.as_deref(),
            &headers,
            &id,
            &external_id,
            input,
        )
        .await?,
    ))
}

async fn dispatch_item_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path((id, external_id)): Path<(String, String)>,
    Json(input): Json<DispatchItemInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        dispatch_item(
            &state,
            principal.as_deref(),
            &headers,
            &id,
            &external_id,
            input,
        )
        .await?,
    ))
}

#[derive(Deserialize, Default)]
struct NeedsYouQuery {
    #[serde(default)]
    limit: Option<usize>,
}

async fn needs_you_handler(
    ScopedState(state): ScopedState,
    Query(q): Query<NeedsYouQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(needs_you_inbox(&state, q.limit.unwrap_or(30)).await?))
}
