//! Lean, context-efficient **`super-agent`** Streamable HTTP MCP provider (`/mcp/super-agent`).
//!
//! Designed for headless external agent platforms (**Codex CLI**, **Claude Code**,
//! **WorkBuddy**, **Cursor**, **DeepSeek**, **Kimi**, etc.) when no frontend is running:
//! - Consolidates CueMesh's full capability surface into **6 core + 1 optional (`sa_dcc`) =
//!   at most 7 action-dispatched meta-tools**, cutting initial tool-schema token overhead
//!   by ~65–75% compared to legacy `/mcp` (25 flat tools) while adding full headless parity
//!   for Issues (`CM-xxx` + 7-platform bridges + PR links + extensible metadata), Global
//!   Deliverable Library, and Custom Runtime probing/handshakes.
//! - Pairs with **SEP-2640 (`io.modelcontextprotocol/skills`)** progressive disclosure
//!   (`skills/list` → `skills/get` → `resources/read` / `resources/directory/read`).
//! - Preserves CueMesh's security invariants:
//!   - External tracker writes default to `dry_run: true` and enforce `PolicyGuard` approvals.
//!   - Gear evolution on MCP stays read-only (promotions require reviewed HTTP/CLI CAS).
//!   - Runtime handshake over MCP is preview-only (`apply: false`).
//!   - Anti-recursion `CallLineage` headers propagate automatically.

use crate::accounts::ScopedState;
use crate::artifacts::mcp_provider::{
    dispatch_tool as dispatch_legacy_tool, json_rpc_error_value, json_rpc_ok_value,
    mcp_group_enabled, resolve_external_origin, tool_error_payload, tool_success_payload,
};
use crate::artifacts::store::ArtifactStore;
use crate::{
    issues, library, mcp_skills, runtime_registry, settings, superagent, work_trackers, AppState,
    ServerError,
};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use cuemesh_core::library::OutputAssetKind;
use cuemesh_core::platform::Principal;
use cuemesh_core::work_tracker::{SyncDirection, WorkItemKind};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";
pub(crate) const SERVER_NAME: &str = "super-agent";

const SUPER_AGENT_INSTRUCTIONS: &str = "\
You are connected to CueMesh `super-agent` — a local-first Super Agent orchestration, \
Issue-spine, Deliverable-library, Memory/Feed, and DCC control plane.\n\
CONTRACT RULES:\n\
1. Progressive disclosure (SEP-2640): Call `sa_discover` first to see live agents, custom \
runtimes, DCCs, and issues; load detailed playbooks on demand via `skills/list` -> \
`skills/get` -> `resources/read` instead of guessing schemas.\n\
2. Issue-driven execution: Track multi-step tasks, subagents, and PRs through `sa_issue` \
(`create`, `import_external`, `link_pr`, `patch`) or pass `auto_create_issue: true` when \
spawning workers with `sa_dispatch`.\n\
3. Deliverable Library: Register generated videos, renders, screenshots, reports, or 3D \
files with `sa_library(action=\"register_output\")` (and publish interactive HTML apps via \
`publish_space`) so Desktop, Web, Mobile, and DCC clients locate outputs by Issue or turn.\n\
4. Safety & verification: External tracker writes default to `dry_run: true` and respect \
PolicyGuard (`sa_run(action=\"needs_you\" | \"approve\")`); set `strict_model: true` on \
`sa_dispatch` when exact worker model receipts are required; Gear evolution in `sa_context` \
is read-only (promotions require reviewed HTTP/CLI approval).";

pub(crate) async fn handle_delete() -> StatusCode {
    StatusCode::NO_CONTENT
}

pub(crate) async fn handle_get(ScopedState(state): ScopedState) -> impl IntoResponse {
    let descriptors = super_agent_tool_descriptors_for(&state);
    let tool_names: Vec<&str> = descriptors
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str))
        .collect();
    (
        StatusCode::OK,
        Json(json!({
            "name": SERVER_NAME,
            "version": env!("CARGO_PKG_VERSION"),
            "mode": "super-agent",
            "transport": "streamable-http",
            "skillsExtension": mcp_skills::SKILLS_EXTENSION_ID,
            "toolCount": tool_names.len(),
            "tools": tool_names,
        })),
    )
}

pub(crate) async fn handle_post(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if !state.harness.kernel.is_enabled("mcp-server") {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "mcp-server plugin is disabled in the active harness profile" })),
        )
            .into_response();
    }

    let session_header = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("sa_mcp_{}", Uuid::new_v4().simple()));
    let base_url = resolve_external_origin(&state, &headers);
    let principal_ref = principal.as_deref();

    if let Some(batch) = payload.as_array() {
        let mut replies = Vec::new();
        for item in batch {
            if let Some(resp) =
                dispatch_rpc_item(&state, principal_ref, &headers, &base_url, item).await
            {
                replies.push(resp);
            }
        }
        if replies.is_empty() {
            return (StatusCode::ACCEPTED, [("mcp-session-id", session_header)]).into_response();
        }
        return (
            StatusCode::OK,
            [
                (header::CACHE_CONTROL.as_str(), "no-store".to_string()),
                ("mcp-session-id", session_header),
            ],
            Json(Value::Array(replies)),
        )
            .into_response();
    }

    match dispatch_rpc_item(&state, principal_ref, &headers, &base_url, &payload).await {
        Some(reply) => (
            StatusCode::OK,
            [
                (header::CACHE_CONTROL.as_str(), "no-store".to_string()),
                ("mcp-session-id", session_header),
            ],
            Json(reply),
        )
            .into_response(),
        None => (StatusCode::ACCEPTED, [("mcp-session-id", session_header)]).into_response(),
    }
}

async fn dispatch_rpc_item(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    base_url: &str,
    request: &Value,
) -> Option<Value> {
    let id = request.get("id").cloned();
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return Some(json_rpc_error_value(
            id,
            -32600,
            "Invalid JSON-RPC request: missing method",
        ));
    };

    if id.is_none() || method.starts_with("notifications/") {
        return None;
    }

    let params = request.get("params").cloned().unwrap_or_else(|| json!({}));

    Some(match method {
        "initialize" => {
            let version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .filter(|v| {
                    matches!(
                        *v,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | "2025-11-25"
                    )
                })
                .unwrap_or(DEFAULT_PROTOCOL_VERSION);
            let mcp_cfg = state
                .harness
                .kernel
                .plugin_config("mcp-server")
                .unwrap_or_default();
            let skills_enabled = state.harness.kernel.is_enabled("skills-provider")
                && mcp_cfg["skills_extension"].as_bool().unwrap_or(true);
            let directory_read = state
                .harness
                .kernel
                .plugin_config("skills-provider")
                .and_then(|c| c["directory_read"].as_bool())
                .unwrap_or(true);
            let list_changed = mcp_cfg["tools_list_changed"].as_bool().unwrap_or(true);
            let mut capabilities = json!({
                "tools": { "listChanged": list_changed },
                "resources": {},
            });
            if skills_enabled {
                capabilities["extensions"] = json!({
                    mcp_skills::SKILLS_EXTENSION_ID: {
                        "directoryRead": directory_read
                    }
                });
            }
            json_rpc_ok_value(
                id,
                json!({
                    "protocolVersion": version,
                    "serverInfo": {
                        "name": SERVER_NAME,
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": SUPER_AGENT_INSTRUCTIONS,
                    "capabilities": capabilities
                }),
            )
        }
        "ping" => json_rpc_ok_value(id, json!({})),
        "tools/list" => {
            json_rpc_ok_value(id, json!({ "tools": super_agent_tool_descriptors_for(state) }))
        }
        "skills/list" => match mcp_skills::handle_skills_list(state, &params).await {
            Ok(res) => json_rpc_ok_value(id, res),
            Err((code, msg)) => json_rpc_error_value(id, code, &msg),
        },
        "skills/get" => match mcp_skills::handle_skills_get(state, &params).await {
            Ok(res) => json_rpc_ok_value(id, res),
            Err((code, msg)) => json_rpc_error_value(id, code, &msg),
        },
        "resources/list" => match mcp_skills::handle_resources_list(state).await {
            Ok(res) => json_rpc_ok_value(id, res),
            Err((code, msg)) => json_rpc_error_value(id, code, &msg),
        },
        "resources/read" => match mcp_skills::handle_resources_read(state, &params).await {
            Ok(res) => json_rpc_ok_value(id, res),
            Err((code, msg)) => json_rpc_error_value(id, code, &msg),
        },
        "resources/directory/read" => match mcp_skills::handle_directory_read(state, &params).await {
            Ok(res) => json_rpc_ok_value(id, res),
            Err((code, msg)) => json_rpc_error_value(id, code, &msg),
        },
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(json_rpc_error_value(
                    id,
                    -32602,
                    "tools/call requires params.name",
                ));
            };
            if !super_agent_tool_enabled(state, name) {
                return Some(json_rpc_ok_value(
                    id,
                    tool_error_payload(&format!(
                        "tool '{name}' is disabled or not exposed on /mcp/super-agent"
                    )),
                ));
            }
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let store = match state.artifact_store() {
                Ok(s) => s,
                Err(err) => {
                    return Some(json_rpc_ok_value(id, tool_error_payload(&err.to_string())));
                }
            };
            match dispatch_sa_tool(state, principal, headers, &store, base_url, name, args).await {
                Ok(payload) => json_rpc_ok_value(id, tool_success_payload(payload)),
                Err(err) => json_rpc_ok_value(id, tool_error_payload(&err)),
            }
        }
        _ => json_rpc_error_value(id, -32601, &format!("Method not found: {method}")),
    })
}

fn dcc_tool_enabled(state: &AppState) -> bool {
    (mcp_group_enabled(state, "dcc") && state.harness.kernel.is_enabled("dcc-capabilities"))
        || mcp_group_enabled(state, "surface")
}

fn super_agent_tool_enabled(state: &AppState, name: &str) -> bool {
    match name {
        "sa_discover" | "sa_dispatch" | "sa_run" | "sa_issue" | "sa_library" | "sa_context" => true,
        "sa_dcc" => dcc_tool_enabled(state),
        _ => false,
    }
}

fn with_action(args: &Value, action: &str) -> Value {
    let mut map = args.as_object().cloned().unwrap_or_default();
    map.insert("action".into(), json!(action));
    Value::Object(map)
}

fn req_str<'a>(args: &'a Value, key: &str, ctx: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("{ctx} requires '{key}'"))
}

fn opt_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn opt_usize(args: &Value, key: &str) -> Option<usize> {
    args.get(key).and_then(Value::as_u64).map(|n| n as usize)
}

async fn dispatch_sa_tool(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    match name {
        "sa_discover" => handle_sa_discover(state, principal, headers, store, base_url, args).await,
        "sa_dispatch" => handle_sa_dispatch(state, principal, headers, store, base_url, args).await,
        "sa_run" => handle_sa_run(state, principal, headers, store, base_url, args).await,
        "sa_issue" => handle_sa_issue(state, principal, headers, store, base_url, args).await,
        "sa_library" => handle_sa_library(state, principal, headers, store, base_url, args).await,
        "sa_context" => handle_sa_context(state, principal, headers, store, base_url, args).await,
        "sa_dcc" => handle_sa_dcc(state, principal, headers, store, base_url, args).await,
        other => Err(format!("unknown super-agent tool: {other}")),
    }
}

async fn handle_sa_discover(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    match action {
        "overview" => {
            let mut snap = superagent::discover_snapshot(state)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(obj) = snap.as_object_mut() {
                obj.insert("issues".into(), issues::counts_summary(state).await);
                obj.insert(
                    "super_agent_mcp".into(),
                    json!(format!("{base_url}/mcp/super-agent")),
                );
            }
            Ok(snap)
        }
        "runtimes" => Ok(runtime_registry::list_runtimes_value(state)),
        "probe_runtime" => {
            let rid = req_str(&args, "runtime_id", "sa_discover(probe_runtime)")?;
            runtime_registry::probe_runtime_by_id(state, rid)
                .await
                .map_err(|e| e.to_string())
        }
        "handshake_runtime" => {
            let rid = req_str(&args, "runtime_id", "sa_discover(handshake_runtime)")?;
            // Over MCP, handshake is strictly preview-only (`apply: false`) to avoid
            // modifying arbitrary local host files without explicit user confirmation.
            let resp = runtime_registry::handshake_runtime_by_id(
                state,
                principal,
                rid,
                runtime_registry::HandshakeRequest {
                    format: opt_str(&args, "format"),
                    mode: Some(opt_str(&args, "mode").unwrap_or_else(|| "super-agent".into())),
                    cuemesh_url: opt_str(&args, "cuemesh_url").or_else(|| Some(base_url.to_owned())),
                    apply: false,
                    target_path: None,
                },
            )
            .await
            .map_err(|e| e.to_string())?;
            serde_json::to_value(resp).map_err(|e| e.to_string())
        }
        "agents" => {
            let agents = settings::agent_views(state)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({ "count": agents.len(), "agents": agents }))
        }
        "mesh_nodes" => {
            dispatch_legacy_tool(state, principal, headers, store, base_url, "mesh_list_nodes", args)
                .await
        }
        other => Err(format!(
            "unknown sa_discover action '{other}' (use overview, runtimes, probe_runtime, handshake_runtime, agents, or mesh_nodes)"
        )),
    }
}

async fn handle_sa_dispatch(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("delegate");
    match action {
        "delegate" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_delegate",
                args,
            )
            .await
        }
        "subagent_spawn" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_subagent",
                with_action(&args, "spawn"),
            )
            .await
        }
        "subagent_list" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_subagent",
                with_action(&args, "list"),
            )
            .await
        }
        "subagent_inspect" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_subagent",
                with_action(&args, "inspect"),
            )
            .await
        }
        "subagent_send" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_subagent",
                with_action(&args, "send"),
            )
            .await
        }
        "subagent_cancel" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_subagent",
                with_action(&args, "cancel"),
            )
            .await
        }
        "mesh_delegate" => {
            dispatch_legacy_tool(state, principal, headers, store, base_url, "mesh_delegate", args)
                .await
        }
        "mesh_batch" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "mesh_batch_delegate",
                args,
            )
            .await
        }
        other => Err(format!(
            "unknown sa_dispatch action '{other}' (use delegate, subagent_spawn, subagent_list, subagent_inspect, subagent_send, subagent_cancel, mesh_delegate, or mesh_batch)"
        )),
    }
}

async fn handle_sa_run(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("status");
    match action {
        "status" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_status",
                args,
            )
            .await
        }
        "cancel" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_cancel",
                args,
            )
            .await
        }
        "needs_you" => {
            let limit = opt_usize(&args, "limit").unwrap_or(30).clamp(1, 100);
            work_trackers::needs_you_inbox(state, limit)
                .await
                .map_err(|e| e.to_string())
        }
        "approvals" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_approve",
                with_action(&args, "list"),
            )
            .await
        }
        "approve" | "deny" => {
            let mut forwarded = args.as_object().cloned().unwrap_or_default();
            forwarded.insert("action".into(), json!("decide"));
            forwarded.insert(
                "decision".into(),
                json!(if action == "approve" { "allow" } else { "deny" }),
            );
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_approve",
                Value::Object(forwarded),
            )
            .await
        }
        other => Err(format!(
            "unknown sa_run action '{other}' (use status, cancel, needs_you, approvals, approve, or deny)"
        )),
    }
}

async fn handle_sa_issue(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args.get("action").and_then(Value::as_str).unwrap_or("list");
    let map_err = |e: ServerError| e.to_string();
    match action {
        "list" => issues::list_issues(
            state,
            issues::ListIssuesQuery {
                source: opt_str(&args, "source"),
                project: opt_str(&args, "project"),
                kind: opt_str(&args, "kind"),
                parent_id: opt_str(&args, "parent_id"),
                status: opt_str(&args, "status"),
                priority: opt_str(&args, "priority"),
                q: opt_str(&args, "q").or_else(|| opt_str(&args, "query")),
                session_id: opt_str(&args, "session_id"),
                has_pr: args.get("has_pr").and_then(Value::as_bool),
                compact: args.get("compact").and_then(Value::as_bool),
                limit: opt_usize(&args, "limit"),
            },
        )
        .await
        .map_err(map_err),
        "list_prs" => issues::list_prs(
            state,
            issues::ListPrsQuery {
                status: opt_str(&args, "pr_status").or_else(|| opt_str(&args, "status")),
                ci_status: opt_str(&args, "ci_status"),
                repo: opt_str(&args, "repo"),
                q: opt_str(&args, "q").or_else(|| opt_str(&args, "query")),
                limit: opt_usize(&args, "limit"),
            },
        )
        .await
        .map_err(map_err),
        "create" => {
            let title = req_str(&args, "title", "sa_issue(create)")?.to_owned();
            let kind: Option<WorkItemKind> = args
                .get("kind")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid kind: {e}"))?;
            let labels: Vec<String> = args
                .get("labels")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid labels: {e}"))?
                .unwrap_or_default();
            let metadata: BTreeMap<String, Value> = args
                .get("metadata")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid metadata: {e}"))?
                .unwrap_or_default();
            issues::create_issue(
                state,
                principal,
                issues::CreateIssueInput {
                    title,
                    description: opt_str(&args, "description").unwrap_or_default(),
                    kind,
                    raw_type: opt_str(&args, "raw_type"),
                    parent_id: opt_str(&args, "parent_id"),
                    parent_key: None,
                    status: opt_str(&args, "status"),
                    priority: opt_str(&args, "priority"),
                    assignee: opt_str(&args, "assignee"),
                    dcc_app: opt_str(&args, "dcc_app"),
                    task_type: opt_str(&args, "task_type"),
                    folder: None,
                    labels,
                    external_binding: None,
                    session_binding: None,
                    pr: None,
                    metadata,
                    source_surface: opt_str(&args, "source_surface")
                        .or_else(|| Some("mcp-super-agent".into())),
                },
            )
            .await
            .map_err(map_err)
        }
        "get" => {
            let id = req_str(&args, "id", "sa_issue(get)")?;
            issues::get_issue(state, id).await.map_err(map_err)
        }
        "patch" => {
            let id = req_str(&args, "id", "sa_issue(patch)")?;
            let kind: Option<WorkItemKind> = args
                .get("kind")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid kind: {e}"))?;
            let labels: Option<Vec<String>> = args
                .get("labels")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid labels: {e}"))?;
            let metadata: Option<BTreeMap<String, Value>> = args
                .get("metadata")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid metadata: {e}"))?;
            issues::patch_issue(
                state,
                principal,
                id,
                issues::PatchIssueInput {
                    title: opt_str(&args, "title"),
                    description: args
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    kind,
                    raw_type: args
                        .get("raw_type")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    parent_id: args
                        .get("parent_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    status: opt_str(&args, "status"),
                    priority: args
                        .get("priority")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    assignee: args
                        .get("assignee")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    labels,
                    metadata,
                },
            )
            .await
            .map_err(map_err)
        }
        "import_external" => {
            let tracker_id = req_str(&args, "tracker_id", "sa_issue(import_external)")?.to_owned();
            let external_id = req_str(&args, "external_id", "sa_issue(import_external)")?.to_owned();
            let sync_direction: Option<SyncDirection> = args
                .get("direction")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid direction: {e}"))?;
            issues::import_external(
                state,
                principal,
                issues::ImportExternalInput {
                    tracker_id,
                    external_id,
                    project: opt_str(&args, "project"),
                    sync_direction,
                },
            )
            .await
            .map_err(map_err)
        }
        "sync" => {
            let id = req_str(&args, "id", "sa_issue(sync)")?;
            let direction: SyncDirection = args
                .get("direction")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid direction: {e}"))?
                .unwrap_or_default();
            issues::sync_issue(
                state,
                principal,
                headers,
                id,
                issues::SyncIssueInput {
                    tracker_id: opt_str(&args, "tracker_id"),
                    direction,
                    dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(true),
                    status: opt_str(&args, "status"),
                    approval_id: opt_str(&args, "approval_id"),
                },
            )
            .await
            .map_err(map_err)
        }
        "link_pr" => {
            let id = req_str(&args, "id", "sa_issue(link_pr)")?;
            let repo = req_str(&args, "repo", "sa_issue(link_pr)")?.to_owned();
            let number = args
                .get("number")
                .and_then(Value::as_u64)
                .ok_or_else(|| "sa_issue(link_pr) requires integer 'number'".to_string())?;
            let title = req_str(&args, "title", "sa_issue(link_pr)")?.to_owned();
            let url = req_str(&args, "url", "sa_issue(link_pr)")?.to_owned();
            issues::link_pr(
                state,
                principal,
                id,
                issues::LinkPrInput {
                    repo,
                    number,
                    title,
                    url,
                    branch: opt_str(&args, "branch"),
                    status: opt_str(&args, "pr_status").or_else(|| opt_str(&args, "status")),
                    ci_status: opt_str(&args, "ci_status"),
                },
            )
            .await
            .map_err(map_err)
        }
        "unlink_pr" => {
            let id = req_str(&args, "id", "sa_issue(unlink_pr)")?;
            let pr_id = req_str(&args, "pr_id", "sa_issue(unlink_pr)")?;
            issues::unlink_pr(state, principal, id, pr_id)
                .await
                .map_err(map_err)
        }
        "bind_session" => {
            let id = req_str(&args, "id", "sa_issue(bind_session)")?;
            let session_id = req_str(&args, "session_id", "sa_issue(bind_session)")?.to_owned();
            let agent_id = opt_str(&args, "agent_id").unwrap_or_else(|| "auto".into());
            issues::bind_session(
                state,
                principal,
                id,
                issues::BindSessionInput {
                    session_id,
                    parent_session_id: opt_str(&args, "parent_session_id"),
                    agent_id,
                    label: opt_str(&args, "label"),
                    role: opt_str(&args, "role"),
                    relation: opt_str(&args, "relation"),
                },
            )
            .await
            .map_err(map_err)
        }
        "comment" => {
            let id = req_str(&args, "id", "sa_issue(comment)")?;
            let body = req_str(&args, "body", "sa_issue(comment)")?.to_owned();
            issues::add_comment(
                state,
                principal,
                headers,
                id,
                issues::AddCommentInput {
                    body,
                    author: opt_str(&args, "author"),
                    sync_external: args
                        .get("sync_external")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(true),
                    approval_id: opt_str(&args, "approval_id"),
                },
            )
            .await
            .map_err(map_err)
        }
        "dispatch" => {
            let id = req_str(&args, "id", "sa_issue(dispatch)")?;
            issues::dispatch_issue(
                state,
                principal,
                id,
                issues::DispatchIssueInput {
                    parent_session_id: opt_str(&args, "parent_session_id"),
                    agent_id: opt_str(&args, "agent_id"),
                    label: opt_str(&args, "label"),
                    role: opt_str(&args, "role"),
                    model: opt_str(&args, "model"),
                    effort: opt_str(&args, "effort"),
                    strict_model: args
                        .get("strict_model")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    open_in_pane: args
                        .get("open_in_pane")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    prompt: opt_str(&args, "prompt"),
                },
            )
            .await
            .map_err(map_err)
        }
        "trackers" => Ok(work_trackers::list_trackers(state)),
        "tracker_items" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_tracker",
                with_action(&args, "list_items"),
            )
            .await
        }
        "tracker_transition" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_tracker",
                with_action(&args, "transition"),
            )
            .await
        }
        "tracker_comment" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_tracker",
                with_action(&args, "comment"),
            )
            .await
        }
        other => Err(format!(
            "unknown sa_issue action '{other}' (use list, list_prs, create, get, patch, import_external, sync, link_pr, unlink_pr, bind_session, comment, dispatch, trackers, tracker_items, tracker_transition, or tracker_comment)"
        )),
    }
}

async fn handle_sa_library(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("search_outputs");
    let map_err = |e: ServerError| e.to_string();
    match action {
        "search_outputs" => library::list_global_outputs(
            state,
            library::LibraryQuery {
                q: opt_str(&args, "q").or_else(|| opt_str(&args, "query")),
                kind: opt_str(&args, "kind"),
                session_id: opt_str(&args, "session_id"),
                issue_id: opt_str(&args, "issue_id"),
                limit: opt_usize(&args, "limit"),
            },
        )
        .await
        .map_err(map_err),
        "session_outputs" => {
            let sid = req_str(&args, "session_id", "sa_library(session_outputs)")?;
            library::list_session_outputs(
                state,
                sid,
                library::SessionOutputsQuery {
                    q: opt_str(&args, "q").or_else(|| opt_str(&args, "query")),
                    kind: opt_str(&args, "kind"),
                    include_subagents: args
                        .get("include_subagents")
                        .and_then(Value::as_bool)
                        .unwrap_or(true),
                    limit: opt_usize(&args, "limit"),
                },
            )
            .await
            .map_err(map_err)
        }
        "register_output" => {
            let sid = req_str(&args, "session_id", "sa_library(register_output)")?;
            let title = req_str(&args, "title", "sa_library(register_output)")?.to_owned();
            let path = req_str(&args, "path", "sa_library(register_output)")?.to_owned();
            let kind: Option<OutputAssetKind> = args
                .get("kind")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid kind: {e}"))?;
            let metadata: BTreeMap<String, Value> = args
                .get("metadata")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| format!("invalid metadata: {e}"))?
                .unwrap_or_default();
            library::register_session_output(
                state,
                principal,
                sid,
                library::RegisterOutputInput {
                    title,
                    path,
                    kind,
                    preview_url: opt_str(&args, "preview_url"),
                    mime_type: opt_str(&args, "mime_type"),
                    size_bytes: args.get("size_bytes").and_then(Value::as_u64),
                    duration_ms: args.get("duration_ms").and_then(Value::as_u64),
                    parent_session_id: opt_str(&args, "parent_session_id"),
                    session_title: opt_str(&args, "session_title"),
                    message_id: opt_str(&args, "message_id"),
                    turn_index: args.get("turn_index").and_then(Value::as_u64),
                    agent_id: opt_str(&args, "agent_id"),
                    issue_id: opt_str(&args, "issue_id"),
                    snippet: opt_str(&args, "snippet"),
                    metadata,
                },
            )
            .await
            .map_err(map_err)
        }
        "publish_space" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "publish_artifact",
                args,
            )
            .await
        }
        "read_space" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "read_artifact",
                args,
            )
            .await
        }
        "list_spaces" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "list_artifacts",
                args,
            )
            .await
        }
        "open_space" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "open_artifact",
                args,
            )
            .await
        }
        "space_data" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "artifact_data",
                args,
            )
            .await
        }
        "space_comments" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "artifact_comments",
                args,
            )
            .await
        }
        "delete_space" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "delete_artifact",
                args,
            )
            .await
        }
        "space_guide" => {
            let guide_args = if let Some(caps) = args.get("guide_capabilities") {
                json!({ "capabilities": caps })
            } else {
                args
            };
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "artifact_guide",
                guide_args,
            )
            .await
        }
        other => Err(format!(
            "unknown sa_library action '{other}' (use search_outputs, session_outputs, register_output, publish_space, read_space, list_spaces, open_space, space_data, space_comments, delete_space, or space_guide)"
        )),
    }
}

async fn handle_sa_context(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("feed_overview");
    match action {
        "feed_overview" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_feed",
                with_action(&args, "overview"),
            )
            .await
        }
        "hot_topics" | "feed" | "subscriptions" | "subscription_history" | "inbox"
        | "hot_memory" | "watchers" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_feed",
                args,
            )
            .await
        }
        "memory_search" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "memory_search",
                args,
            )
            .await
        }
        "memory_read" => {
            dispatch_legacy_tool(state, principal, headers, store, base_url, "memory_read", args)
                .await
        }
        "memory_query" => {
            dispatch_legacy_tool(state, principal, headers, store, base_url, "memory_query", args)
                .await
        }
        "evolution_summary" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_evolution",
                with_action(&args, "summary"),
            )
            .await
        }
        "suggest_strategy" | "suggest_skill" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_evolution",
                args,
            )
            .await
        }
        other => Err(format!(
            "unknown sa_context action '{other}' (use feed_overview, hot_topics, feed, subscriptions, subscription_history, inbox, hot_memory, watchers, memory_search, memory_read, memory_query, evolution_summary, suggest_strategy, or suggest_skill)"
        )),
    }
}

async fn handle_sa_dcc(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    store: &ArtifactStore,
    base_url: &str,
    args: Value,
) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("instances");
    match action {
        "instances" | "inspect" | "skills" | "search" | "canvas" | "activate_skill" | "call"
        | "workflows" | "run_workflow" => {
            dispatch_legacy_tool(state, principal, headers, store, base_url, "cuemesh_dcc", args)
                .await
        }
        "surface_state" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_surface",
                with_action(&args, "state"),
            )
            .await
        }
        "surface_hotspots" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_surface",
                with_action(&args, "hotspots"),
            )
            .await
        }
        "surface_dispatch" => {
            dispatch_legacy_tool(
                state,
                principal,
                headers,
                store,
                base_url,
                "cuemesh_surface",
                with_action(&args, "dispatch"),
            )
            .await
        }
        other => Err(format!(
            "unknown sa_dcc action '{other}' (use instances, inspect, skills, search, canvas, activate_skill, call, workflows, run_workflow, surface_state, surface_hotspots, or surface_dispatch)"
        )),
    }
}

fn props(entries: &[(&str, Value)]) -> Value {
    let mut map = serde_json::Map::with_capacity(entries.len());
    for (k, v) in entries {
        map.insert((*k).to_owned(), v.clone());
    }
    Value::Object(map)
}

fn s_str() -> Value {
    json!({ "type": "string" })
}

fn s_bool() -> Value {
    json!({ "type": "boolean" })
}

fn s_int() -> Value {
    json!({ "type": "integer" })
}

fn s_obj() -> Value {
    json!({ "type": "object" })
}

fn s_str_arr() -> Value {
    json!({ "type": "array", "items": { "type": "string" } })
}

fn s_enum(values: &[&str], default: Option<&str>) -> Value {
    match default {
        Some(d) => json!({ "type": "string", "enum": values, "default": d }),
        None => json!({ "type": "string", "enum": values }),
    }
}

/// Compact tool descriptors for `/mcp/super-agent` (6 core + 1 optional `sa_dcc`).
/// Deliberately concise to keep LLM context overhead small (~65–75% smaller than `/mcp`).
pub(crate) fn super_agent_tool_descriptors_for(state: &AppState) -> Vec<Value> {
    let mut tools = vec![
        json!({
            "name": "sa_discover",
            "description": "Discover CueMesh ecosystem overview, local custom runtimes (probe & handshake preview), projected agents, and Personal Mesh nodes.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&["overview", "runtimes", "probe_runtime", "handshake_runtime", "agents", "mesh_nodes"], Some("overview"))),
                    ("runtime_id", s_str()),
                    ("format", s_enum(&["codex_toml", "mcp_json", "stdio_cli", "a2a_card"], None)),
                    ("mode", s_enum(&["super-agent", "legacy"], Some("super-agent"))),
                    ("cuemesh_url", s_str()),
                    ("tenant_id", s_str()),
                ]),
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": "sa_dispatch",
            "description": "Delegate Super Runs (auto/fast/fanout/hyra), orchestrate Codex-style named subagents (per-worker model/effort + strict_model + issue binding), or dispatch across Personal Mesh nodes.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&["delegate", "subagent_spawn", "subagent_list", "subagent_inspect", "subagent_send", "subagent_cancel", "mesh_delegate", "mesh_batch"], Some("delegate"))),
                    ("goal", s_str()),
                    ("mode", s_enum(&["auto", "fast", "fanout", "hyra", "agent", "mcp_tool", "dcc_action"], None)),
                    ("agent_id", s_str()),
                    ("session_id", s_str()),
                    ("parent_session_id", s_str()),
                    ("child_session_id", s_str()),
                    ("label", s_str()),
                    ("role", s_str()),
                    ("task", s_str()),
                    ("message", s_str()),
                    ("instructions", s_str()),
                    ("model", s_str()),
                    ("effort", s_str()),
                    ("strict_model", s_bool()),
                    ("open_in_pane", s_bool()),
                    ("issue_id", s_str()),
                    ("auto_create_issue", s_bool()),
                    ("capabilities", s_str_arr()),
                    ("skill_ids", s_str_arr()),
                    ("context_refs", s_str_arr()),
                    ("dcc_target", s_obj()),
                    ("workers", json!({ "type": "array", "items": { "type": "object" } })),
                    ("budget", s_obj()),
                    ("use_evolution", s_bool()),
                    ("record_evidence", s_bool()),
                    ("intent_tag", s_str()),
                    ("wait", s_bool()),
                    ("parent_run_id", s_str()),
                    ("idempotency_key", s_str()),
                    ("caller", s_str()),
                    ("call_depth", s_int()),
                    ("call_chain", s_str_arr()),
                    ("tenant_id", s_str()),
                    ("target_node", s_str()),
                    ("expected_instance_id", s_str()),
                    ("tool", s_str()),
                    ("arguments", s_obj()),
                    ("tasks", json!({ "type": "array", "items": { "type": "object" } })),
                ]),
                "additionalProperties": false
            }
        }),
        json!({
            "name": "sa_run",
            "description": "Inspect/poll or cascade-cancel runs, read the Orca-style Needs You inbox, and approve or deny PolicyGuard / ACP approvals.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&["status", "cancel", "needs_you", "approvals", "approve", "deny"], Some("status"))),
                    ("id", s_str()),
                    ("wait_secs", json!({ "type": "integer", "minimum": 0, "maximum": 120 })),
                    ("run_id", s_str()),
                    ("session_id", s_str()),
                    ("approval_id", s_str()),
                    ("option_id", s_str()),
                    ("decided_by", s_str()),
                    ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 100 })),
                ]),
                "additionalProperties": false
            }
        }),
        json!({
            "name": "sa_issue",
            "description": "Unified Issue Spine (CM-xxx), PR index, 7-platform bidirectional bridge (Jira/TAPD/Multica/ftrack/FPT/Kitsu/AYON), subagent dispatch, and safe dry_run tracker sync.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&[
                        "list", "list_prs", "create", "get", "patch", "import_external", "sync",
                        "link_pr", "unlink_pr", "bind_session", "comment", "dispatch",
                        "trackers", "tracker_items", "tracker_transition", "tracker_comment"
                    ], Some("list"))),
                    ("id", s_str()),
                    ("source", s_str()),
                    ("status", s_str()),
                    ("priority", s_str()),
                    ("q", s_str()),
                    ("compact", s_bool()),
                    ("has_pr", s_bool()),
                    ("title", s_str()),
                    ("description", s_str()),
                    ("kind", s_enum(&["epic", "story", "task", "bug", "subtask", "dcc_task", "review_note", "issue"], None)),
                    ("raw_type", s_str()),
                    ("parent_id", s_str()),
                    ("assignee", s_str()),
                    ("dcc_app", s_str()),
                    ("task_type", s_str()),
                    ("labels", s_str_arr()),
                    ("metadata", s_obj()),
                    ("source_surface", s_str()),
                    ("tracker_id", s_str()),
                    ("external_id", s_str()),
                    ("project", s_str()),
                    ("direction", s_enum(&["pull", "push", "bidirectional"], None)),
                    ("dry_run", json!({ "type": "boolean", "default": true })),
                    ("approval_id", s_str()),
                    ("sync_external", s_bool()),
                    ("pr_id", s_str()),
                    ("repo", s_str()),
                    ("number", s_int()),
                    ("url", s_str()),
                    ("branch", s_str()),
                    ("pr_status", s_str()),
                    ("ci_status", s_str()),
                    ("session_id", s_str()),
                    ("parent_session_id", s_str()),
                    ("agent_id", s_str()),
                    ("label", s_str()),
                    ("role", s_str()),
                    ("relation", s_str()),
                    ("model", s_str()),
                    ("effort", s_str()),
                    ("strict_model", s_bool()),
                    ("open_in_pane", s_bool()),
                    ("prompt", s_str()),
                    ("body", s_str()),
                    ("author", s_str()),
                    ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 200 })),
                ]),
                "additionalProperties": false
            }
        }),
        json!({
            "name": "sa_library",
            "description": "Global Deliverable Library & thread output locator (videos/images/docs/3D) plus Magpie-compatible interactive HTML Spaces.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&[
                        "search_outputs", "session_outputs", "register_output",
                        "publish_space", "read_space", "list_spaces", "open_space",
                        "space_data", "space_comments", "delete_space", "space_guide"
                    ], Some("search_outputs"))),
                    ("q", s_str()),
                    ("kind", s_enum(&["video", "image", "audio", "document", "space", "model3d", "code"], None)),
                    ("session_id", s_str()),
                    ("parent_session_id", s_str()),
                    ("issue_id", s_str()),
                    ("include_subagents", s_bool()),
                    ("title", s_str()),
                    ("path", s_str()),
                    ("preview_url", s_str()),
                    ("mime_type", s_str()),
                    ("size_bytes", s_int()),
                    ("duration_ms", s_int()),
                    ("session_title", s_str()),
                    ("message_id", s_str()),
                    ("turn_index", s_int()),
                    ("agent_id", s_str()),
                    ("snippet", s_str()),
                    ("metadata", s_obj()),
                    ("id", s_str()),
                    ("version", s_int()),
                    ("label", s_str()),
                    ("description", s_str()),
                    ("html", s_str()),
                    ("file_path", s_str()),
                    ("files", s_obj()),
                    ("capabilities", s_obj()),
                    ("project_id", s_str()),
                    ("job_id", s_str()),
                    ("gateway_review_id", s_str()),
                    ("include_html", s_bool()),
                    ("op", s_str()),
                    ("collection", s_str()),
                    ("doc_id", s_str()),
                    ("data", json!({})),
                    ("target_kind", s_str()),
                    ("body", s_str()),
                    ("author", s_str()),
                    ("status", s_str()),
                    ("anchor", s_obj()),
                    ("guide_capabilities", s_str_arr()),
                    ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 300 })),
                ]),
                "additionalProperties": false
            }
        }),
        json!({
            "name": "sa_context",
            "description": "Read-only access to subscribed hot topics (UTC-sorted), feeds, inbox, watchers, historical memory FTS/SQL, and reviewed Gear evolution guidance.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&[
                        "feed_overview", "hot_topics", "feed", "subscriptions",
                        "subscription_history", "inbox", "hot_memory", "watchers",
                        "memory_search", "memory_read", "memory_query",
                        "evolution_summary", "suggest_strategy", "suggest_skill"
                    ], Some("feed_overview"))),
                    ("query", s_str()),
                    ("sql", s_str()),
                    ("session_id", s_str()),
                    ("from_seq", s_int()),
                    ("to_seq", s_int()),
                    ("subscription_id", s_str()),
                    ("agent_id", s_str()),
                    ("client_id", s_str()),
                    ("prompt", s_str()),
                    ("sort", s_enum(&["latest", "highlight_first", "seq"], None)),
                    ("include_runs", s_bool()),
                    ("view", s_enum(&["all", "unread", "archived"], None)),
                    ("kind", s_str()),
                    ("before", s_int()),
                    ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 200 })),
                ]),
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
    ];

    if dcc_tool_enabled(state) {
        tools.push(json!({
            "name": "sa_dcc",
            "description": "Progressive live DCC-MCP Gateway control (instances/skills/search/call/workflows) and connected Desktop UI surface actions.",
            "inputSchema": {
                "type": "object",
                "properties": props(&[
                    ("action", s_enum(&[
                        "instances", "inspect", "skills", "search", "canvas",
                        "activate_skill", "call", "workflows", "run_workflow",
                        "surface_state", "surface_hotspots", "surface_dispatch"
                    ], Some("instances"))),
                    ("app", s_str()),
                    ("dcc_type", s_str()),
                    ("instance_id", s_str()),
                    ("query", s_str()),
                    ("topic", s_str()),
                    ("skill", s_str()),
                    ("capability", s_str()),
                    ("arguments", s_obj()),
                    ("workflow_id", s_str()),
                    ("input", s_obj()),
                    ("approval_id", s_str()),
                    ("idempotency_key", s_str()),
                    ("ui_action", s_str()),
                    ("params", s_obj()),
                    ("sort", s_enum(&["latest", "liked_first"], None)),
                    ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 60 })),
                ]),
                "additionalProperties": false
            }
        }));
    }

    tools
}
