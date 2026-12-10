//! Multi-Node Personal Agent Mesh Registry & Parallel Cross-Machine Dispatch.
//!
//! Enables a user's main Personal Agent controller to list all online/known nodes
//! in their tenant (`PC8`, `PC3`, `local`, etc.) and dispatch single or parallel
//! batch tasks across machines over the outbound Cloud Relay reverse tunnel (or
//! locally when targeting self).

use super::connector::{load_relay_config, resolve_node_identity};
use super::types::{RelayRequestKind, MESH_LOCAL_EXECUTE_PATH};
use crate::{now, AppState, TaskRecord};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use cuemesh_core::mesh::{
    MeshBatchDispatchRequest, MeshBatchDispatchResult, MeshDispatchMode, MeshDispatchRequest,
    MeshDispatchResult, MeshNodeDescriptor, NodeStatus, NodeTransportKind,
};
use cuemesh_core::platform::{PolicyDecision, PolicyEngine, PolicyRequest, DEFAULT_TENANT_ID};
use futures_util::future::join_all;
use serde_json::json;
use std::collections::HashSet;
use uuid::Uuid;

pub(crate) fn extract_tenant_id(headers: &HeaderMap, state: &AppState) -> String {
    // Non-default isolated accounts are strictly bound to their authenticated
    // account_id and cannot spoof another tenant via x-cuemesh-tenant-id.
    if state.account_id != crate::accounts::DEFAULT_ACCOUNT_ID {
        return state.account_id.clone();
    }
    if let Some(hdr) = headers
        .get("x-cuemesh-tenant-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return hdr.to_string();
    }
    let cfg = load_relay_config(state);
    if !cfg.tenant_id.trim().is_empty() {
        return cfg.tenant_id;
    }
    DEFAULT_TENANT_ID.to_string()
}

/// Build the complete tenant-scoped node roster: local workstation + live Relay tunnels +
/// offline federation peers.
pub async fn list_mesh_nodes(state: &AppState, tenant_id: &str) -> Vec<MeshNodeDescriptor> {
    let cfg = load_relay_config(state);
    let (local_node_id, local_label, _agent_uid, _secret, hostname) =
        resolve_node_identity(state, &cfg);
    let personal_root = crate::personal::workspace_root(state, "voxy-lead");
    let fed = crate::federation::load_or_init_config(&personal_root);

    let runtimes: Vec<String> = state
        .directory
        .agent_views()
        .into_iter()
        .map(|a| a.id)
        .collect();

    let mut nodes = Vec::new();
    let mut seen = HashSet::new();

    // 1. Always include the local node (`is_local = true`).
    seen.insert(local_node_id.clone());
    nodes.push(MeshNodeDescriptor {
        tenant_id: tenant_id.to_string(),
        node_id: local_node_id,
        alias: cfg.alias.clone(),
        node_label: local_label,
        hostname,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        tags: cfg.tags.clone(),
        runtimes,
        capabilities: vec![format!("os:{}", std::env::consts::OS)],
        live_dcc_sessions: Vec::new(),
        transports: vec![NodeTransportKind::Local],
        status: NodeStatus::Online,
        latency_ms: Some(0),
        last_seen_at: Some(now()),
        is_local: true,
    });

    // 2. Include all live remote nodes connected to this Hub in the same tenant.
    for peer in state.relay_hub.list_hosted_for_tenant(tenant_id).await {
        if !seen.insert(peer.node_id.clone()) {
            continue;
        }
        nodes.push(MeshNodeDescriptor {
            tenant_id: peer.tenant_id,
            node_id: peer.node_id,
            alias: peer.alias,
            node_label: peer.node_label,
            hostname: peer.hostname,
            os: peer.os,
            arch: String::new(),
            tags: peer.tags,
            runtimes: peer.runtimes,
            capabilities: peer.capabilities,
            live_dcc_sessions: peer.live_dcc_sessions,
            transports: vec![NodeTransportKind::CloudRelay],
            status: NodeStatus::Online,
            latency_ms: None,
            last_seen_at: Some(peer.connected_at),
            is_local: false,
        });
    }

    // 3. Include known federation peers that are currently offline.
    for peer in fed.known_peers {
        if !seen.insert(peer.node_id.clone()) {
            continue;
        }
        nodes.push(MeshNodeDescriptor {
            tenant_id: tenant_id.to_string(),
            node_id: peer.node_id,
            alias: None,
            node_label: peer.node_label,
            hostname: peer.hostname,
            os: peer.os,
            arch: String::new(),
            tags: Vec::new(),
            runtimes: Vec::new(),
            capabilities: peer.capabilities,
            live_dcc_sessions: Vec::new(),
            transports: vec![NodeTransportKind::CloudRelay],
            status: NodeStatus::Offline,
            latency_ms: None,
            last_seen_at: Some(peer.last_seen_at),
            is_local: false,
        });
    }

    nodes
}

/// Format a concise L0 context block listing available mesh nodes for the Personal Agent.
pub fn compile_mesh_roster_context_sync(state: &AppState) -> String {
    let cfg = load_relay_config(state);
    let (local_node_id, local_label, _, _, _) = resolve_node_identity(state, &cfg);
    let alias_hint = cfg
        .alias
        .as_deref()
        .map(|a| format!(" (alias={a})"))
        .unwrap_or_default();
    format!(
        "MULTI-MACHINE MESH DISPATCH: This workstation is `{local_node_id}`{alias_hint} [{local_label}]. Use `mesh_list_nodes`, `mesh_delegate(target_node, goal)`, and `mesh_batch_delegate(tasks)` to dispatch parallel work across connected machines (e.g. PC8, PC3, local).\n"
    )
}

/// Execute a mesh dispatch request directly on THIS workstation.
pub async fn execute_local_mesh_request(
    state: &AppState,
    req: &MeshDispatchRequest,
    resolved_node_id: String,
    resolved_alias: Option<String>,
) -> MeshDispatchResult {
    let agent_id = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            state
                .directory
                .agent_views()
                .into_iter()
                .next()
                .map(|a| a.id)
        })
        .unwrap_or_else(|| "default".to_string());

    match req.mode {
        MeshDispatchMode::Agent => {
            let session_id = crate::personal::personal_session_id(&agent_id);
            if state
                .store
                .get_session(&session_id)
                .await
                .ok()
                .flatten()
                .is_none()
            {
                let ts = now();
                let session = crate::SessionRecord {
                    id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    status: "open".to_string(),
                    created_at: ts.clone(),
                    updated_at: ts,
                    closed_at: None,
                };
                if let Err(err) = state.store.upsert_session(&session).await {
                    return MeshDispatchResult {
                        ok: false,
                        resolved_node_id,
                        resolved_alias,
                        transport: NodeTransportKind::Local,
                        task_id: None,
                        session_id: Some(session_id),
                        status: "failed".to_string(),
                        output: None,
                        error: Some(format!("failed to ensure personal session: {err}")),
                    };
                }
            }
            let ts = now();
            let task_id = format!("mesh_task_{}", Uuid::new_v4().simple());
            let thread_id = format!("mesh:{resolved_node_id}");
            let task = TaskRecord {
                id: task_id.clone(),
                session_id: Some(session_id.clone()),
                agent_id: agent_id.clone(),
                kind: "prompt".to_string(),
                source: "mesh".to_string(),
                thread_id: Some(thread_id),
                worker_id: Some(resolved_node_id.clone()),
                execution_dir: None,
                options_json: None,
                context: Some(json!({
                    "app": "mesh",
                    "attrs": {
                        "origin_node_id": resolved_node_id,
                        "origin_alias": resolved_alias,
                        "target_node": req.target_node,
                    }
                })),
                prompt: req.goal.clone(),
                status: "queued".to_string(),
                attempts: 0,
                max_attempts: 3,
                run_after: ts.clone(),
                lease_until: None,
                lease_owner: None,
                lease_generation: 0,
                last_error: None,
                created_at: ts.clone(),
                updated_at: ts,
                completed_at: None,
            };
            let idempotency = req
                .idempotency_key
                .as_deref()
                .map(|k| (session_id.as_str(), k));
            match state.store.enqueue_task(&task, idempotency).await {
                Ok((saved, created)) => MeshDispatchResult {
                    ok: true,
                    resolved_node_id,
                    resolved_alias,
                    transport: NodeTransportKind::Local,
                    task_id: Some(saved.id),
                    session_id: Some(session_id),
                    status: saved.status,
                    output: Some(json!({
                        "enqueued": true,
                        "deduplicated": !created,
                        "agent_id": agent_id,
                        "goal": req.goal,
                    })),
                    error: None,
                },
                Err(err) => MeshDispatchResult {
                    ok: false,
                    resolved_node_id,
                    resolved_alias,
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: Some(session_id),
                    status: "failed".to_string(),
                    output: None,
                    error: Some(err.to_string()),
                },
            }
        }
        MeshDispatchMode::McpTool | MeshDispatchMode::DccAction => {
            let tool_name = req
                .tool
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("memory_search");
            let args = req.arguments.clone().unwrap_or_else(|| json!({}));
            match crate::artifacts::mcp_provider::invoke_builtin_tool(state, tool_name, args).await
            {
                Ok(out) => MeshDispatchResult {
                    ok: true,
                    resolved_node_id,
                    resolved_alias,
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: None,
                    status: "completed".to_string(),
                    output: Some(out),
                    error: None,
                },
                Err(err) => MeshDispatchResult {
                    ok: false,
                    resolved_node_id,
                    resolved_alias,
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: None,
                    status: "failed".to_string(),
                    output: None,
                    error: Some(err),
                },
            }
        }
    }
}

/// Resolve target node (by alias, node_id, hostname, tag, or `"local"`), evaluate policy,
/// and dispatch either locally or over the tenant-isolated Cloud Relay tunnel.
pub async fn dispatch_mesh_task(
    state: &AppState,
    tenant_id: &str,
    req: MeshDispatchRequest,
) -> MeshDispatchResult {
    let nodes = list_mesh_nodes(state, tenant_id).await;
    let Some(target) = nodes.iter().find(|n| n.matches_target(&req.target_node)) else {
        return MeshDispatchResult {
            ok: false,
            resolved_node_id: req.target_node.clone(),
            resolved_alias: None,
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: "node_not_found".to_string(),
            output: None,
            error: Some(format!(
                "No mesh node matching '{}' found in tenant '{}'",
                req.target_node, tenant_id
            )),
        };
    };

    // Enforce PolicyEngine boundary before executing cross-machine dispatch.
    let policy_engine = PolicyEngine::default();
    let policy_outcome = policy_engine.evaluate(
        &PolicyRequest {
            app: Some("cuemesh-mesh".to_string()),
            origin: Some(target.node_id.clone()),
            title: Some(req.goal.clone()),
            category: "mesh_dispatch".to_string(),
            action: format!("mesh.dispatch.{:?}", req.mode).to_ascii_lowercase(),
        },
        chrono::Utc::now(),
    );
    if policy_outcome.decision == PolicyDecision::Deny {
        return MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: if target.is_local {
                NodeTransportKind::Local
            } else {
                NodeTransportKind::CloudRelay
            },
            task_id: None,
            session_id: None,
            status: "denied".to_string(),
            output: None,
            error: Some(format!(
                "policy denied mesh dispatch (rule={:?})",
                policy_outcome.matched_rule_id
            )),
        };
    }

    if target.is_local {
        return execute_local_mesh_request(
            state,
            &req,
            target.node_id.clone(),
            target.alias.clone(),
        )
        .await;
    }

    if target.status != NodeStatus::Online {
        return MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: "offline".to_string(),
            output: None,
            error: Some(format!("Node '{}' is currently offline", target.node_id)),
        };
    }

    // Remote execution over the tenant-isolated Cloud Relay reverse WebSocket tunnel.
    match state
        .relay_hub
        .invoke_json(
            tenant_id,
            &target.node_id,
            RelayRequestKind::MeshExecute,
            "POST",
            MESH_LOCAL_EXECUTE_PATH,
            json!(req),
        )
        .await
    {
        Ok((status, body)) if status < 400 => {
            if let Ok(mut remote_res) = serde_json::from_value::<MeshDispatchResult>(body.clone()) {
                remote_res.transport = NodeTransportKind::CloudRelay;
                remote_res.resolved_node_id = target.node_id.clone();
                if remote_res.resolved_alias.is_none() {
                    remote_res.resolved_alias = target.alias.clone();
                }
                remote_res
            } else {
                MeshDispatchResult {
                    ok: true,
                    resolved_node_id: target.node_id.clone(),
                    resolved_alias: target.alias.clone(),
                    transport: NodeTransportKind::CloudRelay,
                    task_id: None,
                    session_id: None,
                    status: "completed".to_string(),
                    output: Some(body),
                    error: None,
                }
            }
        }
        Ok((status, body)) => MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: format!("http_{status}"),
            output: Some(body),
            error: Some(format!("Remote node returned HTTP {status}")),
        },
        Err(err) => MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: "transport_error".to_string(),
            output: None,
            error: Some(err),
        },
    }
}

/// Execute multiple cross-machine tasks concurrently (e.g. PC8 + PC3 + local in parallel).
pub async fn dispatch_mesh_batch(
    state: &AppState,
    tenant_id: &str,
    batch: MeshBatchDispatchRequest,
) -> MeshBatchDispatchResult {
    let futures = batch
        .tasks
        .into_iter()
        .map(|req| dispatch_mesh_task(state, tenant_id, req));
    let results = join_all(futures).await;
    let total = results.len();
    let succeeded = results.iter().filter(|r| r.ok).count();
    MeshBatchDispatchResult {
        total,
        succeeded,
        failed: total.saturating_sub(succeeded),
        results,
    }
}

/// `GET /api/v1/mesh/nodes`
pub async fn http_list_mesh_nodes(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
) -> impl IntoResponse {
    let tenant_id = extract_tenant_id(&headers, &state);
    let nodes = list_mesh_nodes(&state, &tenant_id).await;
    Json(json!({
        "ok": true,
        "tenant_id": tenant_id,
        "total": nodes.len(),
        "nodes": nodes,
    }))
}

/// `POST /api/v1/mesh/dispatch`
pub async fn http_dispatch_mesh_task(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Json(req): Json<MeshDispatchRequest>,
) -> impl IntoResponse {
    let tenant_id = extract_tenant_id(&headers, &state);
    let res = dispatch_mesh_task(&state, &tenant_id, req).await;
    let code = if res.ok {
        StatusCode::OK
    } else if res.status == "node_not_found" {
        StatusCode::NOT_FOUND
    } else if res.status == "denied" {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_GATEWAY
    };
    (code, Json(res))
}

/// `POST /api/v1/mesh/dispatch/batch`
pub async fn http_dispatch_mesh_batch(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Json(batch): Json<MeshBatchDispatchRequest>,
) -> impl IntoResponse {
    let tenant_id = extract_tenant_id(&headers, &state);
    let res = dispatch_mesh_batch(&state, &tenant_id, batch).await;
    (StatusCode::OK, Json(res))
}

/// `POST /api/v1/mesh/local-execute` — invoked on a worker workstation over its reverse tunnel.
pub async fn http_local_execute(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Json(req): Json<MeshDispatchRequest>,
) -> impl IntoResponse {
    let cfg = load_relay_config(&state);
    let (node_id, _, _, _, _) = resolve_node_identity(&state, &cfg);
    let res = execute_local_mesh_request(&state, &req, node_id, cfg.alias).await;
    let code = if res.ok {
        StatusCode::OK
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (code, Json(res))
}
