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

pub(crate) fn extract_tenant_id(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<String, crate::ServerError> {
    let requested = headers
        .get("x-cuemesh-tenant-id")
        .map(|value| {
            value
                .to_str()
                .map_err(|_| crate::ServerError::InvalidRequest("invalid tenant header".into()))
        })
        .transpose()?;
    tenant_for(state, requested)
}

/// HTTP and MCP requests use the same authenticated tenant. Only the instance
/// owner may explicitly select another namespace on a shared hub.
pub(crate) fn tenant_for(
    state: &AppState,
    requested: Option<&str>,
) -> Result<String, crate::ServerError> {
    if state.account_id != crate::accounts::DEFAULT_ACCOUNT_ID {
        return Ok(state.account_id.clone());
    }
    let id = requested.map(|id| id.trim().to_owned()).unwrap_or_else(|| {
        let configured = load_relay_config(state).tenant_id;
        if configured.trim().is_empty() {
            DEFAULT_TENANT_ID.into()
        } else {
            configured.trim().to_owned()
        }
    });
    if !super::types::valid_relay_node_id(&id) {
        return Err(crate::ServerError::InvalidRequest(
            "invalid mesh tenant".into(),
        ));
    }
    Ok(id)
}

/// Resolve the advertised execution target of a node before dispatching work.
/// SSH and sandbox nodes require a declared node identity; a local mesh node
/// is never a substitute for an isolated remote workspace.
fn execution_target_of(node: &MeshNodeDescriptor) -> Option<&str> {
    node.capabilities
        .iter()
        .find_map(|cap| cap.strip_prefix("execution_node:"))
        .filter(|target| !target.trim().is_empty())
}

/// Whether the selected node exposes an interactive desktop on the exact
/// instance, as opposed to CLI/headless-only execution.
fn desktop_capability_of(node: &MeshNodeDescriptor) -> &'static str {
    if node
        .capabilities
        .iter()
        .any(|cap| cap == "desktop:interactive")
    {
        "interactive_desktop"
    } else {
        "headless"
    }
}

/// Build the complete tenant-scoped node roster: local workstation + live Relay tunnels +
/// offline federation peers.
pub async fn list_mesh_nodes(state: &AppState, tenant_id: &str) -> Vec<MeshNodeDescriptor> {
    let cfg = load_relay_config(state);
    let fed = super::connector::node_config(state, &cfg);
    let runtimes: Vec<String> = state
        .directory
        .agent_views()
        .into_iter()
        .map(|a| a.id)
        .collect();

    let mut nodes = Vec::new();
    let mut seen = HashSet::new();

    // 1. Always include the local node (`is_local = true`).
    seen.insert(fed.node_id.clone());
    nodes.push(MeshNodeDescriptor {
        tenant_id: tenant_id.to_string(),
        node_id: fed.node_id,
        instance_id: Some(state.instance_id.clone()),
        alias: cfg.alias.clone(),
        node_label: fed.node_label,
        hostname: fed.hostname,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        tags: cfg.tags.clone(),
        runtimes,
        capabilities: vec![
            format!("os:{}", std::env::consts::OS),
            "execution_node:local".to_string(),
        ],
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
            instance_id: peer.instance_id,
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
            instance_id: None,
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

/// Node-contract fields supported by this workstation's local worker.
///
/// A local worker never impersonates an SSH host or a sandbox guest, and it
/// does not consume a versioned remote runtime, task-owned remote workspace,
/// DCC instance binding or forwarded MCP endpoint. Reject any such scope
/// explicitly instead of silently executing against the desktop's own tools.
fn local_node_contract_error(req: &MeshDispatchRequest) -> Option<(&'static str, &'static str)> {
    if let Some(node) = req
        .execution_node
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        if node != "local" {
            return Some((
                "execution_node_unavailable",
                "This worker is a local node and cannot satisfy an SSH or sandbox execution target; no local fallback",
            ));
        }
    }
    if req.runtime_version.is_some()
        || req.workspace.is_some()
        || req.dcc_instance_id.is_some()
        || req.mcp_endpoint.is_some()
    {
        return Some((
            "unsupported_node_contract",
            "Local worker does not support runtime_version, workspace, dcc_instance_id or mcp_endpoint; no local fallback",
        ));
    }
    None
}

/// Fill the node-contract receipt on every result returned by a local worker.
fn with_local_receipt(mut res: MeshDispatchResult, execution_node: &str) -> MeshDispatchResult {
    res.execution_node = Some(execution_node.to_owned());
    res.desktop_capability = Some("headless".to_owned());
    res.local_fallback = Some(false);
    res
}

/// Execute a mesh dispatch request directly on THIS workstation.
pub async fn execute_local_mesh_request(
    state: &AppState,
    req: &MeshDispatchRequest,
    resolved_node_id: String,
    resolved_alias: Option<String>,
) -> MeshDispatchResult {
    if let Some((status, reason)) = local_node_contract_error(req) {
        return with_local_receipt(rejected(&resolved_node_id, true, status, reason), "local");
    }
    if req
        .expected_instance_id
        .as_ref()
        .is_some_and(|id| id != &state.instance_id)
    {
        return with_local_receipt(
            rejected(
                &resolved_node_id,
                true,
                "instance_changed",
                "Refresh the mesh roster",
            ),
            "local",
        );
    }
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

    let result = match req.mode {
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
                    return with_local_receipt(
                        MeshDispatchResult {
                            ok: false,
                            resolved_node_id,
                            resolved_alias,
                            resolved_instance_id: Some(state.instance_id.clone()),
                            transport: NodeTransportKind::Local,
                            task_id: None,
                            session_id: Some(session_id),
                            status: "failed".to_string(),
                            output: None,
                            error: Some(format!("failed to ensure personal session: {err}")),
                            execution_node: None,
                            desktop_capability: None,
                            local_fallback: None,
                        },
                        "local",
                    );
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
                waiting_reason: None,
                notification: None,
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
                    resolved_instance_id: Some(state.instance_id.clone()),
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
                    execution_node: None,
                    desktop_capability: None,
                    local_fallback: None,
                },
                Err(err) => MeshDispatchResult {
                    ok: false,
                    resolved_node_id,
                    resolved_alias,
                    resolved_instance_id: Some(state.instance_id.clone()),
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: Some(session_id),
                    status: "failed".to_string(),
                    output: None,
                    error: Some(err.to_string()),
                    execution_node: None,
                    desktop_capability: None,
                    local_fallback: None,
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
                    resolved_instance_id: Some(state.instance_id.clone()),
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: None,
                    status: "completed".to_string(),
                    output: Some(out),
                    error: None,
                    execution_node: None,
                    desktop_capability: None,
                    local_fallback: None,
                },
                Err(err) => MeshDispatchResult {
                    ok: false,
                    resolved_node_id,
                    resolved_alias,
                    resolved_instance_id: Some(state.instance_id.clone()),
                    transport: NodeTransportKind::Local,
                    task_id: None,
                    session_id: None,
                    status: "failed".to_string(),
                    output: None,
                    error: Some(err),
                    execution_node: None,
                    desktop_capability: None,
                    local_fallback: None,
                },
            }
        }
    };
    with_local_receipt(result, "local")
}

fn rejected(node: &str, local: bool, status: &str, reason: &str) -> MeshDispatchResult {
    MeshDispatchResult {
        ok: false,
        resolved_node_id: node.to_owned(),
        resolved_instance_id: None,
        resolved_alias: None,
        transport: if local {
            NodeTransportKind::Local
        } else {
            NodeTransportKind::CloudRelay
        },
        task_id: None,
        session_id: None,
        status: status.into(),
        output: None,
        error: Some(reason.into()),
        execution_node: None,
        desktop_capability: None,
        local_fallback: None,
    }
}

/// Reserved local selectors and exact node IDs take precedence. Aliases,
/// hostnames and tags must identify one node, even if a peer is offline.
fn resolve<'a>(
    nodes: &'a [MeshNodeDescriptor],
    target: &str,
) -> Result<&'a MeshNodeDescriptor, &'static str> {
    let key = target.trim();
    let local = key.eq_ignore_ascii_case("local") || key.eq_ignore_ascii_case("self");
    let exact = key.strip_prefix("node:");
    if local || exact.is_some() {
        return nodes
            .iter()
            .find(|node| {
                if local {
                    node.is_local
                } else {
                    Some(node.node_id.as_str()) == exact
                }
            })
            .ok_or("node_not_found");
    }
    if let Some(node) = nodes.iter().find(|node| node.node_id == key) {
        return Ok(node);
    }
    let mut matches = nodes.iter().filter(|node| node.matches_target(key));
    let node = matches.next().ok_or("node_not_found")?;
    if matches.next().is_some() {
        return Err("ambiguous_target");
    }
    Ok(node)
}

pub async fn dispatch_mesh_task(
    state: &AppState,
    tenant_id: &str,
    req: MeshDispatchRequest,
) -> MeshDispatchResult {
    let nodes = list_mesh_nodes(state, tenant_id).await;
    dispatch_from_roster(state, tenant_id, &nodes, req).await
}

async fn dispatch_from_roster(
    state: &AppState,
    tenant_id: &str,
    nodes: &[MeshNodeDescriptor],
    req: MeshDispatchRequest,
) -> MeshDispatchResult {
    let target = match resolve(nodes, &req.target_node) {
        Ok(node) => node,
        Err(status) => {
            return rejected(
                &req.target_node,
                false,
                status,
                "Select a unique node from the current tenant with node:<node_id>",
            )
        }
    };
    let reject = |code: &str, reason: &str, execution_node: Option<&str>| {
        let mut res = rejected(&target.node_id, target.is_local, code, reason);
        res.execution_node = execution_node.map(str::to_owned);
        res.desktop_capability = Some("unavailable".into());
        res.local_fallback = Some(false);
        res
    };
    if req.expected_instance_id.is_some() && req.expected_instance_id != target.instance_id {
        return reject(
            "instance_changed",
            "Refresh the mesh roster before dispatch",
            execution_target_of(target),
        );
    }

    // Pin the exact execution node before any action. A remote scope
    // (SSH host or sandbox instance) must never be silently served from the
    // desktop's local runtime or workspace.
    let advertised = execution_target_of(target);
    let remote_requested = req
        .execution_node
        .as_deref()
        .map(|node| node != "local")
        .unwrap_or(false);
    if target.is_local
        && (remote_requested || req.workspace.is_some() || req.mcp_endpoint.is_some())
    {
        return reject(
            "execution_node_unavailable",
            "Requested remote execution node or scoped workspace is unavailable on the local node; no local fallback",
            req.execution_node.as_deref(),
        );
    }
    if let Some(requested) = req.execution_node.as_deref() {
        if advertised != Some(requested) {
            return reject(
                "execution_node_mismatch",
                "Selected node does not advertise the requested execution target",
                advertised,
            );
        }
    }
    let pinned_node = if target.is_local {
        "local".to_string()
    } else {
        match advertised {
            Some(node) => node.to_string(),
            None => {
                return reject(
                    "execution_node_unavailable",
                    "Selected remote node does not declare an SSH or sandbox execution target",
                    None,
                )
            }
        }
    };
    let pinned_reject = |code: &str, reason: &str| reject(code, reason, Some(pinned_node.as_str()));

    // Pin the inferred target on the outbound request before any remote work is
    // enqueued. Otherwise a worker that accepts `execution_node: None` can
    // execute tools/tasks with side effects before the hub detects the mismatch.
    let mut remote_req = req.clone();
    remote_req.execution_node = Some(pinned_node.clone());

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
        return pinned_reject(
            "denied",
            &format!(
                "policy denied mesh dispatch (rule={:?})",
                policy_outcome.matched_rule_id
            ),
        );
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
        return pinned_reject("offline", "Selected node is offline");
    }

    // Send on the exact tunnel we checked. A new alias match must never
    // replace a node that disconnected after resolution.
    let Some(tunnel) = state.relay_hub.get(tenant_id, &target.node_id).await else {
        return pinned_reject("offline", "Selected node disconnected");
    };
    if tunnel.meta.instance_id != target.instance_id {
        return pinned_reject(
            "instance_changed",
            "Selected node reconnected with a different instance",
        );
    }
    match tunnel
        .invoke_json(
            RelayRequestKind::MeshExecute,
            "POST",
            MESH_LOCAL_EXECUTE_PATH,
            json!(remote_req),
        )
        .await
    {
        Ok((409, body)) if body["status"] == "instance_changed" => pinned_reject(
            "instance_changed",
            "The receiving service rejected the stale instance",
        ),
        Ok((status, body)) if status < 400 => {
            let mut res = if let Ok(mut remote_res) =
                serde_json::from_value::<MeshDispatchResult>(body.clone())
            {
                remote_res.transport = NodeTransportKind::CloudRelay;
                remote_res.resolved_node_id = target.node_id.clone();
                remote_res.resolved_instance_id = target.instance_id.clone();
                if remote_res.resolved_alias.is_none() {
                    remote_res.resolved_alias = target.alias.clone();
                }
                remote_res
            } else {
                MeshDispatchResult {
                    ok: true,
                    resolved_node_id: target.node_id.clone(),
                    resolved_instance_id: target.instance_id.clone(),
                    resolved_alias: target.alias.clone(),
                    transport: NodeTransportKind::CloudRelay,
                    task_id: None,
                    session_id: None,
                    status: "completed".to_string(),
                    output: Some(body),
                    error: None,
                    execution_node: None,
                    desktop_capability: None,
                    local_fallback: None,
                }
            };
            // Verify the worker's receipt rather than overwriting it. A worker
            // that ignores the pinned contract must not be reported as satisfied.
            if res.execution_node.as_deref() != Some(pinned_node.as_str())
                || res.local_fallback != Some(false)
            {
                res.ok = false;
                res.status = "node_contract_mismatch".to_string();
                res.desktop_capability = Some("unavailable".to_string());
                res.error = Some(
                    "Remote node did not confirm the pinned execution target; no local fallback"
                        .to_string(),
                );
            }
            res
        }
        Ok((status, body)) => MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_instance_id: target.instance_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: format!("http_{status}"),
            output: Some(body),
            error: Some(format!("Remote node returned HTTP {status}")),
            execution_node: Some(pinned_node),
            desktop_capability: Some("unavailable".into()),
            local_fallback: Some(false),
        },
        Err(err) => MeshDispatchResult {
            ok: false,
            resolved_node_id: target.node_id.clone(),
            resolved_instance_id: target.instance_id.clone(),
            resolved_alias: target.alias.clone(),
            transport: NodeTransportKind::CloudRelay,
            task_id: None,
            session_id: None,
            status: "transport_error".to_string(),
            output: None,
            error: Some(err),
            execution_node: Some(pinned_node),
            desktop_capability: Some("unavailable".into()),
            local_fallback: Some(false),
        },
    }
}

/// Execute multiple cross-machine tasks concurrently (e.g. PC8 + PC3 + local in parallel).
pub async fn dispatch_mesh_batch(
    state: &AppState,
    tenant_id: &str,
    batch: MeshBatchDispatchRequest,
) -> MeshBatchDispatchResult {
    // Resolve one batch against one roster. Individual sends still verify the
    // live tunnel after resolution.
    let nodes = list_mesh_nodes(state, tenant_id).await;
    let futures = batch
        .tasks
        .into_iter()
        .map(|req| dispatch_from_roster(state, tenant_id, &nodes, req));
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
) -> Result<impl IntoResponse, crate::ServerError> {
    let tenant_id = extract_tenant_id(&headers, &state)?;
    let nodes = list_mesh_nodes(&state, &tenant_id).await;
    Ok(Json(json!({
        "ok": true,
        "tenant_id": tenant_id,
        "total": nodes.len(),
        "nodes": nodes,
    })))
}

/// `POST /api/v1/mesh/dispatch`
pub async fn http_dispatch_mesh_task(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Json(req): Json<MeshDispatchRequest>,
) -> Result<impl IntoResponse, crate::ServerError> {
    let tenant_id = extract_tenant_id(&headers, &state)?;
    let res = dispatch_mesh_task(&state, &tenant_id, req).await;
    let code = if res.ok {
        StatusCode::OK
    } else if res.status == "node_not_found" {
        StatusCode::NOT_FOUND
    } else if matches!(res.status.as_str(), "ambiguous_target" | "instance_changed") {
        StatusCode::CONFLICT
    } else if res.status == "denied" {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_GATEWAY
    };
    Ok((code, Json(res)))
}

/// `POST /api/v1/mesh/dispatch/batch`
pub async fn http_dispatch_mesh_batch(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Json(batch): Json<MeshBatchDispatchRequest>,
) -> Result<impl IntoResponse, crate::ServerError> {
    let tenant_id = extract_tenant_id(&headers, &state)?;
    let res = dispatch_mesh_batch(&state, &tenant_id, batch).await;
    Ok((StatusCode::OK, Json(res)))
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
    } else if res.status == "instance_changed" {
        StatusCode::CONFLICT
    } else if matches!(
        res.status.as_str(),
        "execution_node_unavailable" | "unsupported_node_contract"
    ) {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (code, Json(res))
}

#[cfg(test)]
mod routing_tests {
    use super::*;
    use std::sync::Arc;

    fn node(id: &str, local: bool) -> MeshNodeDescriptor {
        serde_json::from_value(json!({
            "tenant_id": "tenant", "node_id": id, "is_local": local, "status": "online",
            "node_label": "Lab", "hostname": "shared-host", "os": "test",
            "alias": if local { "render" } else { "self" }, "tags": ["gpu"],
        }))
        .unwrap()
    }

    #[test]
    fn routing_is_independent_of_order_and_reserves_local_names() {
        let mut nodes = [
            node("desk", true),
            node("render", false),
            node("self", false),
        ];
        nodes[2].status = NodeStatus::Offline;
        for _ in 0..2 {
            assert!(resolve(&nodes, "self").unwrap().is_local);
            assert!(resolve(&nodes, "LOCAL").unwrap().is_local);
            assert_eq!(resolve(&nodes, "render").unwrap().node_id, "render");
            assert_eq!(
                resolve(&nodes, "node:self").unwrap().status,
                NodeStatus::Offline
            );
            for selector in ["shared-host", "GPU", "Lab"] {
                assert_eq!(resolve(&nodes, selector), Err("ambiguous_target"));
            }
            assert_eq!(resolve(&nodes, "node:gpu"), Err("node_not_found"));
            nodes.reverse();
        }
    }

    fn dispatch_request(target_node: &str) -> MeshDispatchRequest {
        serde_json::from_value(json!({
            "target_node": target_node,
            "goal": "verify execution target pinning",
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn remote_execution_never_falls_back_to_local() {
        use cuemesh_core::Directory;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: []\n",
        )
        .unwrap();
        let store: Arc<dyn cuemesh_persist::Store> = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = crate::AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();

        // A pinned SSH/sandbox node cannot be satisfied by the local desktop.
        let mut req = dispatch_request("local");
        req.execution_node = Some("ssh:lab-linux".into());
        req.workspace = Some("/tmp/task-owned".into());
        let res = dispatch_from_roster(&state, "default", &[], req).await;
        assert_eq!(res.status, "node_not_found");
        assert_ne!(res.status, "completed");

        // Requesting a remote workspace on the local node reports unavailability
        // explicitly instead of executing against the desktop checkout.
        let nodes = vec![node("desk", true)];
        let mut req = dispatch_request("local");
        req.workspace = Some("/tmp/task-owned".into());
        let res = dispatch_from_roster(&state, "default", &nodes, req).await;
        assert_eq!(res.status, "execution_node_unavailable");
        assert_eq!(res.local_fallback, Some(false));
        assert!(!res.ok);
    }

    #[test]
    fn execution_target_requires_explicit_capability() {
        let mut ssh = node("lab", false);
        ssh.status = NodeStatus::Online;
        ssh.capabilities = vec!["os:linux".into(), "execution_node:ssh:lab-linux".into()];
        assert_eq!(execution_target_of(&ssh), Some("ssh:lab-linux"));
        assert_eq!(desktop_capability_of(&ssh), "headless");
        assert!(NodeTransportKind::CloudRelay.is_remote_execution());
        assert!(!NodeTransportKind::Local.is_remote_execution());

        ssh.capabilities.push("desktop:interactive".into());
        assert_eq!(desktop_capability_of(&ssh), "interactive_desktop");
    }

    /// Install a fake tunnel whose worker records the outbound request and
    /// rejects it without executing any side-effecting task or tool.
    async fn install_contract_probe_tunnel(
        state: &AppState,
        node_id: &str,
        instance_id: &str,
        advertised_target: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<serde_json::Value> {
        use crate::relay::hub::{ActiveTunnel, PendingRelayReply};
        use crate::relay::types::{HostedTunnelPeer, RelayFrame, MESH_LOCAL_EXECUTE_PATH};
        use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
        use chrono::Utc;
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<RelayFrame>();
        let (probe_tx, probe_rx) = mpsc::unbounded_channel::<serde_json::Value>();
        let tunnel = ActiveTunnel {
            meta: HostedTunnelPeer {
                tenant_id: "default".to_string(),
                node_id: node_id.to_string(),
                alias: None,
                instance_id: Some(instance_id.to_string()),
                node_label: "Lab".to_string(),
                hostname: "shared-host".to_string(),
                agent_uid: "agent".to_string(),
                os: "linux".to_string(),
                tags: Vec::new(),
                capabilities: vec![format!("execution_node:{advertised_target}")],
                runtimes: Vec::new(),
                live_dcc_sessions: Vec::new(),
                connected_at: Utc::now().to_rfc3339(),
            },
            tx,
            pending: Default::default(),
        };
        let pending = tunnel.pending.clone();
        let node_id = node_id.to_string();
        assert!(state.relay_hub.insert_tunnel_for_test(tunnel).await);
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let RelayFrame::HttpRequest {
                    request_id,
                    path_and_query,
                    body_base64,
                    ..
                } = frame
                else {
                    continue;
                };
                if path_and_query != MESH_LOCAL_EXECUTE_PATH {
                    continue;
                }
                let bytes = BASE64.decode(body_base64).unwrap_or_default();
                let req: MeshDispatchRequest =
                    serde_json::from_slice(&bytes).expect("valid mesh request");
                probe_tx
                    .send(json!({
                        "execution_node": req.execution_node,
                        "workspace": req.workspace,
                    }))
                    .ok();
                let rejection = rejected(&node_id, false, "execution_node_unavailable", "probe");
                let body = serde_json::to_vec(&rejection).unwrap_or_default();
                if let Some(ch) = pending.lock().await.remove(&request_id) {
                    let _ = ch.send(PendingRelayReply::Buffered {
                        status: 400,
                        headers: Vec::new(),
                        body,
                    });
                }
            }
        });
        probe_rx
    }

    #[tokio::test]
    async fn inferred_execution_node_is_pinned_before_remote_dispatch() {
        use cuemesh_core::Directory;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: []\n",
        )
        .unwrap();
        let store: Arc<dyn cuemesh_persist::Store> = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = crate::AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();
        let mut probe =
            install_contract_probe_tunnel(&state, "lab", "probe-instance", "ssh:lab-linux").await;

        // The caller omits `execution_node`; the hub must still pin the inferred
        // target on the outbound request before any worker side effects occur.
        let mut req = dispatch_request("lab");
        req.execution_node = None;
        let nodes = list_mesh_nodes(&state, "default").await;
        let res = dispatch_from_roster(&state, "default", &nodes, req).await;
        assert_eq!(res.status, "http_400");
        assert_eq!(res.execution_node.as_deref(), Some("ssh:lab-linux"));
        let outbound = probe.try_recv().expect("worker received the request");
        assert_eq!(outbound["execution_node"], "ssh:lab-linux");
    }
}
