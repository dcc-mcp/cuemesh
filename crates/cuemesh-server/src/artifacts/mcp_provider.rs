//! Permanent Streamable HTTP MCP provider (`/mcp`) exposing Magpie-compatible
//! interactive artifact tools (`publish_artifact`, `read_artifact`, `list_artifacts`,
//! `open_artifact`, `artifact_data`, `delete_artifact`, `artifact_guide`,
//! `artifact_comments`) to all local and remote Agents.

use super::store::ArtifactStoreError;
use super::types::*;
use crate::accounts::ScopedState;
use crate::{
    context_recall, conversations, evolution_engine, mcp_skills, superagent, surface_bridge,
    workflows, AppState, ServerError,
};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use cuemesh_core::platform::{
    AuditEvent, AuditOutcome, AuditSink, PolicyDecision, PolicyRequest, Principal,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;
use uuid::Uuid;

const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

pub async fn handle_mcp_delete() -> StatusCode {
    StatusCode::NO_CONTENT
}

pub async fn handle_mcp_get() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "name": "cuemesh-artifacts",
            "version": env!("CARGO_PKG_VERSION"),
            "transport": "streamable-http",
            "skillsExtension": mcp_skills::SKILLS_EXTENSION_ID,
            "capabilities": [
                "publish_artifact", "read_artifact", "list_artifacts", "open_artifact",
                "artifact_data", "delete_artifact", "artifact_guide", "artifact_comments",
                "read_tool_output",
                "cuemesh_discover", "cuemesh_delegate", "cuemesh_subagent", "cuemesh_tracker",
                "cuemesh_status", "cuemesh_cancel", "cuemesh_approve", "cuemesh_evolution",
                "cuemesh_feed", "cuemesh_dcc", "cuemesh_surface"
            ]
        })),
    )
}

pub async fn handle_mcp_post(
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
        .unwrap_or_else(|| format!("mcp_{}", Uuid::new_v4().simple()));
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
            let include_artifacts = mcp_group_enabled(state, "artifacts");
            let include_dcc = mcp_group_enabled(state, "dcc")
                && state.harness.kernel.is_enabled("dcc-capabilities");
            let include_surface = mcp_group_enabled(state, "surface");
            let server_name = if include_artifacts {
                "cuemesh-artifacts"
            } else {
                "cuemesh"
            };
            let mut extra_tools = Vec::new();
            if include_dcc {
                extra_tools.push("`cuemesh_dcc` for progressive live DCC discovery/search/invocation & workflows");
            }
            if include_surface {
                extra_tools
                    .push("`cuemesh_surface` to inspect/control the connected Desktop UI surface");
            }
            let extra_suffix = if extra_tools.is_empty() {
                String::new()
            } else {
                format!("; {}", extra_tools.join("; "))
            };
            let instructions = if include_artifacts {
                format!(
                    "{ARTIFACT_SERVER_INSTRUCTIONS}\n\nSuper Agent & SEP-2640 Skills: Use `skills/list`, `skills/get`, `resources/read`, and `resources/directory/read` for progressive disclosure, `cuemesh_feed` for subscribed hot topics/feeds/inbox/watchers/hot memory, and `cuemesh_discover` / `cuemesh_delegate` / `cuemesh_status` / `cuemesh_cancel` / `cuemesh_approve` / `cuemesh_evolution` for Super Agent orchestration and reviewed Gear evolution{extra_suffix}."
                )
            } else {
                format!(
                    "CueMesh Super Agent MCP: Use `skills/list`, `skills/get`, `resources/list`, and `resources/read` for progressive skill & feed disclosure; `cuemesh_discover` to inspect the full ecosystem (agents, DCCs, Desktop surface, skills, evolution); `cuemesh_feed` for subscribed hot topics, feeds, inbox, watchers, and hot memory; `memory_search`/`memory_read` for historical memory; `cuemesh_delegate` / `cuemesh_status` / `cuemesh_cancel` / `cuemesh_approve` / `cuemesh_evolution` for multi-agent orchestration and Gear evolution{extra_suffix}."
                )
            };
            json_rpc_ok_value(
                id,
                json!({
                    "protocolVersion": version,
                    "serverInfo": {
                        "name": server_name,
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": instructions,
                    "capabilities": capabilities
                }),
            )
        }
        "ping" => json_rpc_ok_value(id, json!({})),
        "tools/list" => json_rpc_ok_value(id, json!({ "tools": mcp_tool_descriptors_for(state) })),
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
        "resources/directory/read" => match mcp_skills::handle_directory_read(state, &params).await
        {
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
            if !mcp_tool_enabled(state, name) {
                return Some(json_rpc_ok_value(
                    id,
                    tool_error_payload("tool disabled by the active harness profile"),
                ));
            }
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match dispatch_tool(state, principal, headers, base_url, name, args).await {
                Ok(payload) => json_rpc_ok_value(id, tool_success_payload(payload)),
                Err(err) => json_rpc_ok_value(id, tool_error_payload(&err)),
            }
        }
        _ => json_rpc_error_value(id, -32601, &format!("Method not found: {method}")),
    })
}

pub(crate) fn json_rpc_ok_value(id: Option<Value>, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "result": result
    })
}

pub(crate) fn json_rpc_error_value(id: Option<Value>, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": {
            "code": code,
            "message": message
        }
    })
}

/// Invoke a built-in CueMesh MCP tool directly in-process (used by local mesh dispatch).
pub(crate) async fn invoke_builtin_tool(
    state: &AppState,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    let base_url = format!("http://{}", state.bind);
    let headers = HeaderMap::new();
    Box::pin(dispatch_tool(state, None, &headers, &base_url, name, args)).await
}

fn mesh_tenant(state: &AppState, args: &Value) -> Result<String, String> {
    let requested = args
        .get("tenant_id")
        .map(|id| id.as_str().ok_or("invalid tenant_id"))
        .transpose()?;
    crate::relay::mesh::tenant_for(state, requested).map_err(|error| error.to_string())
}

pub(crate) async fn dispatch_tool(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    base_url: &str,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    match name {
        "cuemesh_discover" => superagent::discover_snapshot(state)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_delegate" => call_super_delegate(state, principal, headers, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_subagent" => call_super_subagent(state, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_tracker" => call_super_tracker(state, principal, headers, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_status" => call_super_status(state, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_cancel" => call_super_cancel(state, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_approve" => call_super_approve(state, principal, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_evolution" => call_super_evolution(state, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_feed" => call_super_feed(state, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_dcc" => call_super_dcc(state, principal, headers, &args)
            .await
            .map_err(|e| e.to_string()),
        "cuemesh_surface" => call_super_surface(state, principal, headers, &args)
            .await
            .map_err(|e| e.to_string()),
        "mesh_list_nodes" => {
            let tenant_id = mesh_tenant(state, &args)?;
            let nodes = crate::relay::mesh::list_mesh_nodes(state, &tenant_id).await;
            Ok(json!({
                "tenant_id": tenant_id,
                "total": nodes.len(),
                "nodes": nodes,
            }))
        }
        "mesh_delegate" => {
            let tenant_id = mesh_tenant(state, &args)?;
            let req: cuemesh_core::mesh::MeshDispatchRequest = serde_json::from_value(args)
                .map_err(|e| format!("invalid mesh_delegate args: {e}"))?;
            let res = crate::relay::mesh::dispatch_mesh_task(state, &tenant_id, req).await;
            serde_json::to_value(res).map_err(|e| e.to_string())
        }
        "mesh_batch_delegate" => {
            let tenant_id = mesh_tenant(state, &args)?;
            let req: cuemesh_core::mesh::MeshBatchDispatchRequest = serde_json::from_value(args)
                .map_err(|e| format!("invalid mesh_batch_delegate args: {e}"))?;
            let res = crate::relay::mesh::dispatch_mesh_batch(state, &tenant_id, req).await;
            serde_json::to_value(res).map_err(|e| e.to_string())
        }
        "memory_records" => {
            let mut args = args;
            let agent = args
                .as_object_mut()
                .and_then(|o| o.remove("agent_id"))
                .ok_or("memory_records requires agent_id")?;
            let req =
                serde_json::from_value(args).map_err(|_| "invalid memory_records arguments")?;
            crate::memory_provider::execute(
                state,
                principal,
                headers,
                agent.as_str().ok_or("invalid agent_id")?,
                req,
            )
            .await
            .map_err(|e| e.to_string())
        }
        "memory_search" => {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .ok_or_else(|| "memory_search requires `query`".to_string())?;
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(20)
                .clamp(1, 100);
            let hits = state
                .store
                .search_messages_fts(session_id, query, limit)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({
                "query": query,
                "session_id": session_id,
                "total": hits.len(),
                "hits": hits,
            }))
        }
        "memory_read" => {
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("personal_default");
            let from_seq = args
                .get("from_seq")
                .and_then(Value::as_i64)
                .ok_or_else(|| "memory_read requires integer `from_seq`".to_string())?;
            let to_seq = args
                .get("to_seq")
                .and_then(Value::as_i64)
                .ok_or_else(|| "memory_read requires integer `to_seq`".to_string())?;
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(50)
                .clamp(1, 200);
            let messages = state
                .store
                .read_message_window(session_id, from_seq, to_seq, limit)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({
                "session_id": session_id,
                "from_seq": from_seq,
                "to_seq": to_seq,
                "total_returned": messages.len(),
                "messages": messages,
            }))
        }
        "memory_query" => {
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or_else(|| "memory_query requires `sql`".to_string())?;
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(50)
                .clamp(1, 200);
            state
                .store
                .query_memory_readonly(sql, limit)
                .await
                .map_err(|e| e.to_string())
        }
        "artifact_guide" => {
            let requested = args
                .get("capabilities")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                });
            Ok(build_artifact_guide(requested.as_deref()))
        }
        "publish_artifact" => {
            let req: PublishArtifactRequest =
                serde_json::from_value(args).map_err(|e| format!("invalid arguments: {e}"))?;
            let reads_host_files = req
                .file_path
                .as_deref()
                .is_some_and(|p| !p.trim().is_empty())
                || req
                    .files
                    .values()
                    .any(|f| matches!(f, Some(super::types::ArtifactFileInput::LocalPath(_))));
            if reads_host_files && !crate::runtime_registry::is_host_admin(state, principal) {
                return Err(
                    "server-side file_path and LocalPath file entries require host-admin authority; pass inline 'html' and inline {text|base64} 'files' instead"
                        .into(),
                );
            }
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            let manifest = store.publish(req, base_url).map_err(format_store_err)?;
            state.broadcast_artifact_event(json!({
                "kind": "artifact_published",
                "artifact_id": manifest.summary.id,
                "version": manifest.summary.version,
                "title": manifest.summary.title,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url
            }));
            Ok(json!({
                "id": manifest.summary.id,
                "version": manifest.summary.version,
                "head_version": manifest.summary.head_version,
                "title": manifest.summary.title,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url,
                "path": manifest.summary.path,
                "version_path": manifest.summary.version_path,
                "files": manifest.files
            }))
        }
        "read_artifact" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "read_artifact requires id".to_string())?;
            let version = args.get("version").and_then(Value::as_i64);
            let include_html = args
                .get("include_html")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            let manifest = store
                .read(target, version, include_html, base_url)
                .map_err(format_store_err)?;
            serde_json::to_value(manifest).map_err(|e| e.to_string())
        }
        "read_tool_output" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "read_tool_output requires id".to_string())?;
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .ok_or_else(|| "read_tool_output requires session_id".to_string())?;
            let read_token = args
                .get("read_token")
                .and_then(Value::as_str)
                .ok_or_else(|| "read_tool_output requires read_token".to_string())?;
            if crate::ensure_session(state, session_id).await.is_err() {
                return Err("session is not accessible".to_string());
            }
            let start = args.get("start_line").and_then(Value::as_u64).unwrap_or(0) as usize;
            let end = args
                .get("end_line")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or_else(|| start.saturating_add(399));
            let store = state.tool_output_store().map_err(|e| e.to_string())?;
            let params = crate::tool_output_preview::ToolOutputRange {
                id: &super::store::extract_id_from_address(target),
                session_id,
                read_token,
                file: args.get("file").and_then(Value::as_str),
                start_line: start,
                end_line: end,
                char_offset: args.get("char_offset").and_then(Value::as_u64).unwrap_or(0) as usize,
            };
            crate::tool_output_preview::read_tool_output_range(&store, &params)
                .map_err(|e| e.to_string())
        }
        "list_artifacts" => {
            let project_id = args.get("project_id").and_then(Value::as_str);
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(30)
                .clamp(1, 200) as usize;
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            if let Some(target_id) = args.get("id").and_then(Value::as_str) {
                let versions = store
                    .list_versions(target_id, base_url)
                    .map_err(format_store_err)?;
                Ok(json!({ "artifacts": versions }))
            } else {
                let items = store
                    .list(project_id, limit, base_url)
                    .map_err(format_store_err)?;
                Ok(json!({ "artifacts": items }))
            }
        }
        "open_artifact" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "open_artifact requires id".to_string())?;
            let version = args.get("version").and_then(Value::as_i64);
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            let manifest = store
                .read(target, version, false, base_url)
                .map_err(format_store_err)?;
            state.broadcast_artifact_event(json!({
                "kind": "artifact_open_requested",
                "artifact_id": manifest.summary.id,
                "version": manifest.summary.version,
                "title": manifest.summary.title,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url
            }));
            Ok(json!({
                "opened": true,
                "id": manifest.summary.id,
                "version": manifest.summary.version,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url
            }))
        }
        "artifact_data" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "artifact_data requires id".to_string())?;
            let req = ArtifactDataRequest {
                op: args
                    .get("op")
                    .and_then(Value::as_str)
                    .unwrap_or("list")
                    .to_string(),
                collection: args
                    .get("collection")
                    .and_then(Value::as_str)
                    .unwrap_or("default")
                    .to_string(),
                doc_id: args
                    .get("doc_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                data: args.get("data").cloned(),
            };
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            let out = store
                .mutate_data(target, req.clone())
                .map_err(format_store_err)?;
            state.broadcast_artifact_runtime_event(
                &super::store::extract_id_from_address(target),
                json!({
                    "kind": "db",
                    "collection": req.collection,
                    "doc_id": req.doc_id
                }),
            );
            Ok(out)
        }
        "delete_artifact" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "delete_artifact requires id".to_string())?;
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            let deleted = store.delete(target).map_err(format_store_err)?;
            Ok(json!({ "id": target, "deleted": deleted }))
        }
        "artifact_comments" => {
            let target = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "artifact_comments requires id".to_string())?;
            let target_kind = args
                .get("target_kind")
                .and_then(Value::as_str)
                .unwrap_or("artifact");
            let store = state.artifact_store().map_err(|e| e.to_string())?;
            if let Some(body) = args.get("body").and_then(Value::as_str) {
                let cmt = store
                    .add_comment(
                        target_kind,
                        target,
                        CreateCommentRequest {
                            version: args.get("version").and_then(Value::as_i64),
                            author: args
                                .get("author")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            surface: Some("agent".to_string()),
                            anchor: args.get("anchor").cloned(),
                            body: body.to_string(),
                            status: args
                                .get("status")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                        },
                    )
                    .map_err(format_store_err)?;
                Ok(json!({ "comment": cmt }))
            } else {
                let list = store
                    .list_comments(target_kind, target)
                    .map_err(format_store_err)?;
                Ok(json!({ "comments": list }))
            }
        }
        other => Err(format!("unknown tool: {other}")),
    }
}

async fn call_super_delegate(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    args: &Value,
) -> Result<Value, ServerError> {
    let goal = args
        .get("goal")
        .and_then(Value::as_str)
        .ok_or_else(|| ServerError::InvalidRequest("cuemesh_delegate requires 'goal'".into()))?
        .to_string();
    let mode: superagent::SuperMode = args
        .get("mode")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let capabilities: Vec<String> = args
        .get("capabilities")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let skill_ids: Vec<String> = args
        .get("skill_ids")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let context_refs: Vec<String> = args
        .get("context_refs")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let dcc_target: Option<superagent::DccTargetSpec> = args
        .get("dcc_target")
        .or_else(|| args.get("target"))
        .cloned()
        .map(serde_json::from_value)
        .transpose()?;
    let workers: Vec<superagent::SubagentTaskSpec> = args
        .get("workers")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let budget: superagent::SuperBudget = args
        .get("budget")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let caller = args
        .get("caller")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let call_depth = args.get("call_depth").and_then(Value::as_u64).unwrap_or(0) as u32;
    let call_chain: Vec<String> = args
        .get("call_chain")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let lineage = superagent::CallLineage::from_headers_and_body(
        headers,
        Some(superagent::CallLineage {
            depth: call_depth,
            chain: call_chain,
            caller,
        }),
    );
    let req = superagent::SuperRunRequest {
        goal,
        mode,
        agent_id: args
            .get("agent_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        capabilities,
        skill_ids,
        context_refs,
        dcc_target,
        workers,
        session_id: args
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        use_evolution: args.get("use_evolution").and_then(Value::as_bool),
        record_evidence: args.get("record_evidence").and_then(Value::as_bool),
        intent_tag: args
            .get("intent_tag")
            .and_then(Value::as_str)
            .map(str::to_owned),
        budget,
        wait: args.get("wait").and_then(Value::as_bool).unwrap_or(true),
        call_lineage: None,
        source: Some("mcp".into()),
        runtime_fallback: args
            .get("runtime_fallback")
            .cloned()
            .map(serde_json::from_value)
            .transpose()?,
    };
    let idem = args.get("idempotency_key").and_then(Value::as_str);
    let (_, receipt) = superagent::delegate_internal(state, req, lineage, idem, principal).await?;
    Ok(receipt)
}

async fn call_super_subagent(state: &AppState, args: &Value) -> Result<Value, ServerError> {
    let action = args.get("action").and_then(Value::as_str).unwrap_or("list");
    match action {
        "spawn" => {
            let task = args
                .get("task")
                .or_else(|| args.get("instruction"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_subagent spawn requires 'task'".into())
                })?
                .to_owned();
            let label = args
                .get("label")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Worker")
                .to_owned();
            // Legacy standalone spawn creates its own root and historically
            // selects a worker automatically. An existing parent must still
            // identify the next owner so missing ownership is audited.
            let agent_id = match args.get("agent_id") {
                None if args.get("parent_session_id").is_none()
                    && args.get("parent_run_id").is_none() =>
                {
                    "auto"
                }
                other => other.and_then(Value::as_str).unwrap_or_default(),
            }
            .to_owned();
            let skill_ids: Vec<String> = args
                .get("skill_ids")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let req = crate::subagents::SpawnNamedSubagentRequest {
                parent_session_id: args
                    .get("parent_session_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                agent_id,
                label,
                task,
                role: args.get("role").and_then(Value::as_str).map(str::to_owned),
                instructions: args
                    .get("instructions")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                skill_ids,
                model: args.get("model").and_then(Value::as_str).map(str::to_owned),
                effort: args
                    .get("effort")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                strict_model: args
                    .get("strict_model")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                open_in_pane: args
                    .get("open_in_pane")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                key: args
                    .get("idempotency_key")
                    .or_else(|| args.get("key"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                parent_run_id: args
                    .get("parent_run_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                issue_id: args
                    .get("issue_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                auto_create_issue: args
                    .get("auto_create_issue")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                runtime_fallback: args
                    .get("runtime_fallback")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?,
            };
            crate::subagents::spawn_named_subagent(state, req).await
        }
        "list" => {
            let parent_session_id = args
                .get("parent_session_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "cuemesh_subagent list requires 'parent_session_id'".into(),
                    )
                })?;
            crate::subagents::list_subagents(state, parent_session_id).await
        }
        "inspect" => {
            let child_session_id = args
                .get("child_session_id")
                .or_else(|| args.get("session_id"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "cuemesh_subagent inspect requires 'child_session_id'".into(),
                    )
                })?;
            crate::subagents::inspect_subagent(state, child_session_id).await
        }
        "send" => {
            let child_session_id = args
                .get("child_session_id")
                .or_else(|| args.get("session_id"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "cuemesh_subagent send requires 'child_session_id'".into(),
                    )
                })?;
            let message = args
                .get("message")
                .or_else(|| args.get("task"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_subagent send requires 'message'".into())
                })?;
            crate::subagents::send_subagent_followup(
                state,
                child_session_id,
                message,
                args.get("model").and_then(Value::as_str).map(str::to_owned),
                args.get("effort")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            )
            .await
        }
        "cancel" => {
            let child_session_id = args
                .get("child_session_id")
                .or_else(|| args.get("session_id"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "cuemesh_subagent cancel requires 'child_session_id'".into(),
                    )
                })?;
            crate::subagents::cancel_subagent(state, child_session_id).await
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown subagent action '{other}' (use spawn, list, inspect, send, or cancel)"
        ))),
    }
}

async fn call_super_tracker(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    args: &Value,
) -> Result<Value, ServerError> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("list_trackers");
    match action {
        "list_trackers" => Ok(crate::work_trackers::list_trackers(state)),
        "needs_you" => {
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(30)
                .clamp(1, 100) as usize;
            crate::work_trackers::needs_you_inbox(state, limit).await
        }
        "list_items" => {
            let tracker_id = args
                .get("tracker_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker list_items requires 'tracker_id'".into())
                })?;
            let filter = crate::work_trackers::ListItemsFilter {
                project: args.get("project").and_then(Value::as_str).map(str::to_owned),
                status: args.get("status").and_then(Value::as_str).map(str::to_owned),
                assignee: args.get("assignee").and_then(Value::as_str).map(str::to_owned),
                query: args.get("query").and_then(Value::as_str).map(str::to_owned),
                limit: args.get("limit").and_then(Value::as_u64).map(|n| n as usize),
            };
            crate::work_trackers::list_items(state, tracker_id, filter).await
        }
        "get_item" => {
            let tracker_id = args
                .get("tracker_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker get_item requires 'tracker_id'".into())
                })?;
            let external_id = args
                .get("external_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker get_item requires 'external_id'".into())
                })?;
            let item = crate::work_trackers::get_item(
                state,
                tracker_id,
                external_id,
                args.get("project").and_then(Value::as_str).map(str::to_owned),
            )
            .await?;
            Ok(serde_json::to_value(item)?)
        }
        "transition" => {
            let tracker_id = args
                .get("tracker_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker transition requires 'tracker_id'".into())
                })?;
            let external_id = args
                .get("external_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker transition requires 'external_id'".into())
                })?;
            let status = args
                .get("status")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker transition requires 'status'".into())
                })?
                .to_owned();
            let input = crate::work_trackers::TransitionInput {
                status,
                dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(true),
                project: args.get("project").and_then(Value::as_str).map(str::to_owned),
                approval_id: args
                    .get("approval_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            };
            crate::work_trackers::transition_item(
                state,
                principal,
                headers,
                tracker_id,
                external_id,
                input,
            )
            .await
        }
        "comment" => {
            let tracker_id = args
                .get("tracker_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker comment requires 'tracker_id'".into())
                })?;
            let external_id = args
                .get("external_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker comment requires 'external_id'".into())
                })?;
            let body = args
                .get("body")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker comment requires 'body'".into())
                })?
                .to_owned();
            let input = crate::work_trackers::CommentInput {
                body,
                dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(true),
                project: args.get("project").and_then(Value::as_str).map(str::to_owned),
                approval_id: args
                    .get("approval_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            };
            crate::work_trackers::comment_item(
                state,
                principal,
                headers,
                tracker_id,
                external_id,
                input,
            )
            .await
        }
        "dispatch" => {
            let tracker_id = args
                .get("tracker_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker dispatch requires 'tracker_id'".into())
                })?;
            let external_id = args
                .get("external_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("cuemesh_tracker dispatch requires 'external_id'".into())
                })?;
            let mode: superagent::SuperMode = args
                .get("mode")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let input = crate::work_trackers::DispatchItemInput {
                project: args.get("project").and_then(Value::as_str).map(str::to_owned),
                agent_id: args.get("agent_id").and_then(Value::as_str).map(str::to_owned),
                instruction: args
                    .get("instruction")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                mode,
                wait: args.get("wait").and_then(Value::as_bool).unwrap_or(false),
            };
            crate::work_trackers::dispatch_item(
                state,
                principal,
                headers,
                tracker_id,
                external_id,
                input,
            )
            .await
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown tracker action '{other}' (use list_trackers, list_items, get_item, transition, comment, dispatch, or needs_you)"
        ))),
    }
}

async fn call_super_status(state: &AppState, args: &Value) -> Result<Value, ServerError> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| ServerError::InvalidRequest("cuemesh_status requires 'id'".into()))?;
    let wait_secs = args
        .get("wait_secs")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(120);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait_secs);
    loop {
        if id.starts_with("super_") {
            let rec = superagent::load_super_run(state, id).await?;
            if conversations::terminal(&rec.status) || tokio::time::Instant::now() >= deadline {
                return Ok(superagent::super_run_receipt(state, &rec).await);
            }
        } else {
            let task = state
                .store
                .get_task(id)
                .await?
                .ok_or_else(|| ServerError::NotFound(id.into()))?;
            if conversations::terminal(&task.status) || tokio::time::Instant::now() >= deadline {
                let mut view = conversations::prompt_run(&task);
                if task.status == "completed" {
                    view["output"] = json!(conversations::run_output(state, &task).await?);
                }
                return Ok(view);
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn call_super_cancel(state: &AppState, args: &Value) -> Result<Value, ServerError> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| ServerError::InvalidRequest("cuemesh_cancel requires 'id'".into()))?;
    if id.starts_with("super_") {
        return superagent::cancel_super_run_internal(state, id).await;
    }
    let cancelled = conversations::request_cancel(state, id).await?;
    Ok(conversations::prompt_run(&cancelled))
}

pub(crate) fn require_human_approval_actor(
    principal: Option<&cuemesh_core::platform::Principal>,
) -> Result<String, ServerError> {
    let principal = principal.ok_or(ServerError::Forbidden)?;
    if !principal.has_role("owner") {
        return Err(ServerError::Forbidden);
    }
    Ok(principal.subject_id.clone())
}

async fn call_super_approve(
    state: &AppState,
    principal: Option<&cuemesh_core::platform::Principal>,
    args: &Value,
) -> Result<Value, ServerError> {
    let action = args.get("action").and_then(Value::as_str).unwrap_or("list");
    match action {
        "list" => {
            require_human_approval_actor(principal)?;
            let target =
                crate::owner_approval_scope(state, args.get("account_id").and_then(Value::as_str))
                    .await?;
            let run_filter = args.get("run_id").and_then(Value::as_str);
            let session_filter = args.get("session_id").and_then(Value::as_str);
            let durable: Vec<cuemesh_core::ApprovalRecord> = target
                .store
                .list_approvals()
                .await?
                .into_iter()
                .filter(|item| run_filter.is_none_or(|run| item.run_id.as_deref() == Some(run)))
                .collect();
            let pending_run = if let Some(sid) = session_filter {
                target.pending_run_approvals.for_session(sid).await
            } else {
                Vec::new()
            };
            Ok(json!({
                "approvals": durable,
                "pending_run_approvals": pending_run
            }))
        }
        "decide" => {
            let actor = require_human_approval_actor(principal)?;
            let target =
                crate::owner_approval_scope(state, args.get("account_id").and_then(Value::as_str))
                    .await?;
            let approval_id = args
                .get("approval_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("approval_id is required for decide".into())
                })?;
            let decision = args.get("decision").and_then(Value::as_str);
            if let Some(dec) = decision {
                if dec != "allow" && dec != "deny" {
                    return Err(ServerError::InvalidRequest(
                        "decision must be allow or deny".into(),
                    ));
                }
            }
            if let Some(run_id) = args.get("run_id").and_then(Value::as_str) {
                let option_id = args.get("option_id").and_then(Value::as_str);
                if let Some(chosen_option) = target
                    .pending_run_approvals
                    .resolve_pending_with_decision(
                        &target,
                        run_id,
                        approval_id,
                        option_id,
                        decision,
                        "mcp",
                        &actor,
                    )
                    .await?
                {
                    return Ok(json!({
                        "resolved": true,
                        "run_id": run_id,
                        "approval_id": approval_id,
                        "option_id": chosen_option,
                        "decided_by": actor,
                    }));
                }
            }
            let decision = decision.ok_or_else(|| {
                ServerError::InvalidRequest("decision ('allow' or 'deny') is required".into())
            })?;
            let mut approval = target
                .store
                .get_approval(approval_id)
                .await?
                .ok_or_else(|| ServerError::NotFound(approval_id.into()))?;
            if approval.status != "pending" {
                return Err(ServerError::InvalidRequest(format!(
                    "approval '{approval_id}' is already decided (status: {})",
                    approval.status
                )));
            }
            approval.status = if decision == "allow" {
                "approved".into()
            } else {
                "denied".into()
            };
            approval.decided_by = Some(actor);
            approval.decided_at = Some(crate::now());
            if !target.store.decide_pending_approval(&approval).await? {
                return Err(ServerError::Conflict("approval already decided".into()));
            }
            Ok(json!({ "approval": approval }))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown approval action: {other}"
        ))),
    }
}

async fn call_super_evolution(state: &AppState, args: &Value) -> Result<Value, ServerError> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("summary");
    match action {
        "summary" => Ok(evolution_engine::summary_snapshot(state).await),
        "suggest_strategy" => {
            let prompt = args
                .get("prompt")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("suggest_strategy requires 'prompt'".into())
                })?;
            let (rev, book) = evolution_engine::active_strategy_playbook(state).await?;
            Ok(json!({
                "revision": rev,
                "rule": book.match_intent(prompt)
            }))
        }
        "suggest_skill" => {
            let client_id = args
                .get("client_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("suggest_skill requires 'client_id'".into())
                })?;
            let prompt = args
                .get("prompt")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ServerError::InvalidRequest("suggest_skill requires 'prompt'".into())
                })?;
            let found = context_recall::evolution::suggestion(state, client_id, prompt).await?;
            Ok(json!({
                "revision": found.revision,
                "skillId": found.skill_id
            }))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown evolution action '{other}' (use summary, suggest_strategy, or suggest_skill; promotions require reviewed HTTP/CLI approval)"
        ))),
    }
}

async fn call_super_feed(state: &AppState, args: &Value) -> Result<Value, ServerError> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(20)
        .clamp(1, 100) as usize;
    let include_runs = args
        .get("include_runs")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let sort_mode = args.get("sort").and_then(Value::as_str).unwrap_or("latest");
    let agent_id = args
        .get("agent_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match action {
        "overview" => {
            let feed_items =
                superagent::list_sorted_feed(state, agent_id, limit, include_runs, sort_mode)
                    .await?;
            let hot_topics =
                superagent::collect_hot_topics(state, agent_id, limit, include_runs, sort_mode)
                    .await?;
            let subscriptions = state.store.subscriptions().await?;
            let inbox = state
                .store
                .inbox_page(cuemesh_persist::InboxFilter {
                    view: Some("unread".into()),
                    kind: None,
                    agent_id: agent_id.map(str::to_owned),
                    limit: limit.min(30),
                    before: None,
                })
                .await?;
            let hot_memory = if let Some(aid) = agent_id {
                state
                    .hot_memory
                    .load(state.store.as_ref(), aid, limit.min(16))
                    .await
                    .ok()
                    .map(|p| {
                        let mut items = p.items.clone();
                        items.sort_by(|a, b| {
                            b.memory
                                .priority
                                .cmp(&a.memory.priority)
                                .then_with(|| {
                                    superagent::compare_created_at_desc(
                                        &a.created_at,
                                        &b.created_at,
                                    )
                                })
                                .then_with(|| b.id.cmp(&a.id))
                        });
                        json!({ "revision": p.revision, "items": items })
                    })
            } else {
                None
            };
            Ok(json!({
                "sort": sort_mode,
                "include_runs": include_runs,
                "hot_topics": hot_topics,
                "feed": { "items": feed_items },
                "subscriptions": subscriptions,
                "inbox": inbox,
                "hot_memory": hot_memory,
            }))
        }
        "hot_topics" => {
            let items =
                superagent::collect_hot_topics(state, agent_id, limit, include_runs, sort_mode)
                    .await?;
            Ok(json!({
                "sort": sort_mode,
                "count": items.len(),
                "items": items,
            }))
        }
        "feed" => {
            let before = args.get("before").and_then(Value::as_i64);
            let mut page = if before.is_some() {
                state.store.list_feed(agent_id, before, limit).await?
            } else {
                let items =
                    superagent::list_sorted_feed(state, agent_id, limit, include_runs, sort_mode)
                        .await?;
                cuemesh_persist::FeedPage {
                    next_before: items.iter().map(|e| e.seq).min(),
                    items,
                }
            };
            if before.is_some() {
                if !include_runs {
                    page.items.retain(|e| e.entry.source != "cuemesh.run");
                }
                superagent::sort_feed_entries(&mut page.items, sort_mode);
            }
            Ok(serde_json::to_value(page).unwrap_or_else(|_| json!({})))
        }
        "subscriptions" => {
            let items = state.store.subscriptions().await?;
            Ok(json!({ "count": items.len(), "items": items }))
        }
        "subscription_history" => {
            let sub_id = args
                .get("subscription_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "subscription_history requires 'subscription_id'".into(),
                    )
                })?;
            let sub = state.store.subscription(sub_id).await?;
            let before = args.get("before").and_then(Value::as_i64);
            let mut page = state
                .store
                .subscription_history(sub_id, sub.revision, before, limit)
                .await?;
            if !include_runs {
                page.items.retain(|e| e.entry.source != "cuemesh.run");
            }
            superagent::sort_feed_entries(&mut page.items, sort_mode);
            Ok(json!({
                "sort": sort_mode,
                "subscription": sub,
                "history": page,
            }))
        }
        "inbox" => {
            let view = args
                .get("view")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| Some("all".into()));
            let kind = args.get("kind").and_then(Value::as_str).map(str::to_owned);
            let page = state
                .store
                .inbox_page(cuemesh_persist::InboxFilter {
                    view,
                    kind,
                    agent_id: agent_id.map(str::to_owned),
                    limit,
                    before: None,
                })
                .await?;
            Ok(page)
        }
        "hot_memory" => {
            let aid = agent_id.unwrap_or("personal_default");
            let page = state
                .hot_memory
                .load(state.store.as_ref(), aid, limit.min(32))
                .await?;
            let mut items = page.items.clone();
            items.sort_by(|a, b| {
                b.memory
                    .priority
                    .cmp(&a.memory.priority)
                    .then_with(|| superagent::compare_created_at_desc(&a.created_at, &b.created_at))
                    .then_with(|| b.id.cmp(&a.id))
            });
            Ok(json!({ "revision": page.revision, "items": items }))
        }
        "watchers" => {
            let aid = agent_id.unwrap_or("personal_default");
            let root = crate::personal::workspace::workspace_root(state, aid);
            let watchers = crate::personal::script_watcher::load_watchers(&root);
            let items: Vec<Value> = watchers
                .into_iter()
                .map(|w| {
                    let mut indexed: Vec<(usize, Value)> =
                        crate::personal::script_watcher::read_events(&root, &w.id)
                            .into_iter()
                            .enumerate()
                            .collect();
                    // Sort newest-first by parsed UTC timestamp DESC, then reverse append index.
                    indexed.sort_by(|(idx_a, a), (idx_b, b)| {
                        let ts_a = a.get("ts").and_then(Value::as_str).unwrap_or("");
                        let ts_b = b.get("ts").and_then(Value::as_str).unwrap_or("");
                        superagent::compare_created_at_desc(ts_a, ts_b)
                            .then_with(|| idx_b.cmp(idx_a))
                    });
                    let recent_events: Vec<Value> = indexed
                        .into_iter()
                        .take(limit.min(20))
                        .map(|(_, ev)| ev)
                        .collect();
                    json!({
                        "watcher": w,
                        "recent_events": recent_events,
                    })
                })
                .collect();
            Ok(json!({ "agent_id": aid, "count": items.len(), "watchers": items }))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown feed action '{other}' (use overview, hot_topics, feed, subscriptions, subscription_history, inbox, hot_memory, or watchers)"
        ))),
    }
}

fn is_readonly_dcc_capability(capability: &str) -> bool {
    let tool = capability
        .rsplit('.')
        .next()
        .unwrap_or(capability)
        .rsplit("__")
        .next()
        .unwrap_or(capability)
        .to_ascii_lowercase();
    tool.starts_with("get_")
        || tool.starts_with("list_")
        || tool.starts_with("inspect_")
        || tool.starts_with("read_")
        || tool.starts_with("describe_")
        || tool.starts_with("query_")
        || tool.starts_with("search_")
        || tool.starts_with("find_")
        || tool.contains("scene_info")
        || tool.contains("instance_info")
        || matches!(tool.as_str(), "status" | "health" | "info" | "ping")
}

async fn check_ecosystem_policy(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    app: Option<&str>,
    category: &str,
    action: &str,
    resource: &str,
    readonly: bool,
    approval_id: Option<&str>,
) -> Result<Option<Value>, ServerError> {
    let principal_id = principal
        .map(|p| p.subject_id.clone())
        .or_else(|| {
            headers
                .get("x-cuemesh-caller")
                .and_then(|v| v.to_str().ok())
                .map(|s| format!("caller:{}", s.trim()))
        })
        .unwrap_or_else(|| "mcp-client".into());
    let tenant_id = state.account_id.clone();

    let allow_readonly = state
        .harness
        .kernel
        .plugin_config("policy-guard")
        .and_then(|cfg| {
            cfg.get("allow_readonly_dcc")
                .or_else(|| cfg.get("allow_readonly_tools"))
                .and_then(Value::as_bool)
        })
        .unwrap_or(true);
    if readonly && allow_readonly {
        return Ok(None);
    }

    let eval = {
        let engine = state
            .harness
            .policy_engine
            .read()
            .map_err(|_| ServerError::Unavailable("policy engine lock poisoned".into()))?;
        engine.evaluate(
            &PolicyRequest {
                app: app.map(str::to_owned),
                origin: Some("mcp".into()),
                title: Some(resource.to_owned()),
                category: category.to_owned(),
                action: action.to_owned(),
            },
            chrono::Utc::now(),
        )
    };

    match eval.decision {
        PolicyDecision::Allow => Ok(None),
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
                    action: format!("{category}.{action}"),
                    resource: resource.to_owned(),
                    outcome: AuditOutcome::Denied,
                    metadata: BTreeMap::from([
                        ("matched_rule_id".into(), json!(eval.matched_rule_id)),
                        ("decision".into(), json!("deny")),
                    ]),
                })
                .await;
            Err(ServerError::Forbidden)
        }
        PolicyDecision::Ask => {
            let expected_summary = format!("{category}:{action}:{resource}");
            if let Some(aid) = approval_id.map(str::trim).filter(|s| !s.is_empty()) {
                if let Some(record) = state.store.get_approval(aid).await? {
                    if record.status == "approved" && record.summary == expected_summary {
                        return Ok(None);
                    }
                    return Err(ServerError::InvalidRequest(format!(
                        "approval '{aid}' is not approved for '{expected_summary}' (status: {})",
                        record.status
                    )));
                }
                return Err(ServerError::NotFound(format!("approval {aid}")));
            }
            let record = cuemesh_core::ApprovalRecord {
                id: format!("apr_{}", Uuid::new_v4().simple()),
                session_id: None,
                run_id: None,
                status: "pending".into(),
                summary: expected_summary.clone(),
                created_at: crate::now(),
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
                    action: format!("{category}.{action}"),
                    resource: resource.to_owned(),
                    outcome: AuditOutcome::Denied,
                    metadata: BTreeMap::from([
                        ("approval_id".into(), json!(record.id)),
                        ("decision".into(), json!("ask")),
                    ]),
                })
                .await;
            Ok(Some(json!({
                "requires_approval": true,
                "approval_id": record.id,
                "summary": expected_summary,
                "message": "Action requires policy approval. Approve via `cuemesh_approve` (or CueMesh Inbox) and retry with `approval_id`."
            })))
        }
    }
}

async fn record_mcp_audit(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    action: &str,
    resource: &str,
    outcome: AuditOutcome,
    metadata: BTreeMap<String, Value>,
) {
    let principal_id = principal
        .map(|p| p.subject_id.clone())
        .or_else(|| {
            headers
                .get("x-cuemesh-caller")
                .and_then(|v| v.to_str().ok())
                .map(|s| format!("caller:{}", s.trim()))
        })
        .unwrap_or_else(|| "mcp-client".into());
    let tenant_id = state.account_id.clone();
    state
        .harness
        .audit_sink
        .record(AuditEvent {
            timestamp: chrono::Utc::now(),
            request_id: None,
            principal_id,
            tenant_id,
            workspace_id: "default".into(),
            action: action.to_owned(),
            resource: resource.to_owned(),
            outcome,
            metadata,
        })
        .await;
}

async fn call_super_dcc(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    args: &Value,
) -> Result<Value, ServerError> {
    if !state.harness.kernel.is_enabled("dcc-capabilities") || !mcp_group_enabled(state, "dcc") {
        return Err(ServerError::InvalidRequest(
            "cuemesh_dcc is disabled in the active harness profile (use --profile superagent or desktop)".into(),
        ));
    }
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("instances");
    let approval_id = args.get("approval_id").and_then(Value::as_str);

    match action {
        "instances" => {
            let instances = state
                .dcc_mcp_adapter
                .live_instances()
                .await
                .unwrap_or_default();
            let profiles = state.harness.dcc_profiles();
            Ok(json!({
                "gateway_url": state.dcc_mcp_adapter.base_url(),
                "count": instances.len(),
                "instances": instances,
                "profiles": profiles,
            }))
        }
        "inspect" => {
            let app = args
                .get("app")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ServerError::InvalidRequest("inspect requires 'app'".into()))?;
            let instance_id = args
                .get("instance_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("inspect requires 'instance_id'".into())
                })?;
            let info = state
                .dcc_mcp_adapter
                .inspect_instance(app, instance_id)
                .await?;
            let instances = state
                .dcc_mcp_adapter
                .live_instances()
                .await
                .unwrap_or_default();
            let scene = state
                .dcc_mcp_adapter
                .capture_scene_context(&instances, app, instance_id)
                .await
                .ok()
                .flatten()
                .map(|ctx| {
                    json!({
                        "file": ctx.file,
                        "unsaved": ctx.unsaved,
                        "scene": ctx.scene,
                        "version": ctx.version,
                    })
                });
            Ok(json!({
                "instance": info,
                "scene_context": scene,
            }))
        }
        "skills" => {
            let instance_id = args
                .get("instance_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("skills requires 'instance_id'".into())
                })?;
            let skills = state.dcc_mcp_adapter.instance_skills(instance_id).await?;
            Ok(json!({
                "instance_id": instance_id,
                "count": skills.len(),
                "skills": skills,
            }))
        }
        "search" => {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ServerError::InvalidRequest("search requires 'query'".into()))?;
            let dcc_type = args
                .get("dcc_type")
                .or_else(|| args.get("app"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(15)
                .clamp(1, 50) as usize;
            let res = state
                .dcc_mcp_adapter
                .search_capabilities(query, dcc_type, limit)
                .await?;
            Ok(res)
        }
        "canvas" => {
            let instance_id = args
                .get("instance_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("canvas requires 'instance_id'".into())
                })?;
            Ok(state.dcc_mcp_adapter.instance_canvas(instance_id).await?)
        }
        "activate_skill" => {
            let instance_id = args
                .get("instance_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("activate_skill requires 'instance_id'".into())
                })?;
            let skill = args
                .get("skill")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("activate_skill requires 'skill'".into())
                })?;
            state
                .dcc_mcp_adapter
                .activate_instance_skill(instance_id, skill)
                .await?;
            record_mcp_audit(
                state,
                principal,
                headers,
                "dcc.activate_skill",
                &format!("{instance_id}:{skill}"),
                AuditOutcome::Allowed,
                BTreeMap::new(),
            )
            .await;
            Ok(json!({ "activated": true, "instance_id": instance_id, "skill": skill }))
        }
        "call" => {
            let capability = args
                .get("capability")
                .or_else(|| args.get("tool"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("call requires 'capability'".into())
                })?;
            let dcc_type = args
                .get("dcc_type")
                .or_else(|| args.get("app"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let readonly = is_readonly_dcc_capability(capability);
            if let Some(gate) = check_ecosystem_policy(
                state,
                principal,
                headers,
                dcc_type,
                "dcc",
                "call",
                capability,
                readonly,
                approval_id,
            )
            .await?
            {
                return Ok(gate);
            }
            let call_args = args
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let res = state
                .dcc_mcp_adapter
                .call_discovered_capability(dcc_type, capability, &call_args)
                .await;
            record_mcp_audit(
                state,
                principal,
                headers,
                "dcc.call",
                capability,
                if res.is_ok() {
                    AuditOutcome::Allowed
                } else {
                    AuditOutcome::Failed
                },
                BTreeMap::from([
                    ("dcc_type".into(), json!(dcc_type)),
                    ("readonly".into(), json!(readonly)),
                ]),
            )
            .await;
            Ok(res?)
        }
        "workflows" => {
            let items: Vec<Value> = state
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
            Ok(json!({ "count": items.len(), "workflows": items }))
        }
        "run_workflow" => {
            let workflow_id = args
                .get("workflow_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("run_workflow requires 'workflow_id'".into())
                })?;
            let instance_id = args
                .get("instance_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("run_workflow requires 'instance_id'".into())
                })?;
            if let Some(gate) = check_ecosystem_policy(
                state,
                principal,
                headers,
                None,
                "dcc",
                "run_workflow",
                workflow_id,
                false,
                approval_id,
            )
            .await?
            {
                return Ok(gate);
            }
            let input: BTreeMap<String, Value> = args
                .get("input")
                .and_then(Value::as_object)
                .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default();
            let idem = args.get("idempotency_key").and_then(Value::as_str);
            let (_, Json(view)) = workflows::submit(
                state,
                workflow_id,
                workflows::StartRequest {
                    instance_id: instance_id.to_owned(),
                    input,
                },
                idem,
                None,
            )
            .await?;
            record_mcp_audit(
                state,
                principal,
                headers,
                "dcc.run_workflow",
                workflow_id,
                AuditOutcome::Allowed,
                BTreeMap::from([("instance_id".into(), json!(instance_id))]),
            )
            .await;
            Ok(view)
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown dcc action '{other}' (use instances, inspect, skills, search, canvas, activate_skill, call, workflows, or run_workflow)"
        ))),
    }
}

async fn call_super_surface(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    args: &Value,
) -> Result<Value, ServerError> {
    if !mcp_group_enabled(state, "surface") {
        return Err(ServerError::InvalidRequest(
            "cuemesh_surface is disabled in the active harness profile".into(),
        ));
    }
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("state");
    match action {
        "state" => {
            let snap = state.surface_bridge.snapshot().await;
            let subscribers = state.surface_bridge.subscriber_count();
            Ok(json!({
                "connected": subscribers > 0 || snap.is_some(),
                "subscribers": subscribers,
                "state": snap,
            }))
        }
        "hotspots" => {
            let query = args.get("query").and_then(Value::as_str);
            let topic = args.get("topic").and_then(Value::as_str);
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(15)
                .clamp(1, 60) as usize;
            let sort = args.get("sort").and_then(Value::as_str);
            Ok(surface_bridge::query_hotspots_core(state, query, topic, limit, sort).await)
        }
        "dispatch" => {
            let ui_action = args
                .get("ui_action")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("dispatch requires 'ui_action'".into())
                })?;
            let params = args.get("params").cloned().unwrap_or_else(|| json!({}));
            let caller = headers
                .get("x-cuemesh-caller")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            let (ev, delivered) = state
                .surface_bridge
                .dispatch(ui_action, params, caller, None, None)
                .await?;
            record_mcp_audit(
                state,
                principal,
                headers,
                "surface.dispatch",
                ui_action,
                AuditOutcome::Allowed,
                BTreeMap::from([("delivered_subscribers".into(), json!(delivered))]),
            )
            .await;
            Ok(json!({
                "dispatched": true,
                "delivered_subscribers": delivered,
                "event": ev,
            }))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unknown surface action '{other}' (use state, hotspots, or dispatch)"
        ))),
    }
}

fn format_store_err(err: ArtifactStoreError) -> String {
    err.to_string()
}

pub fn resolve_external_origin(state: &AppState, headers: &HeaderMap) -> String {
    if let Some(relay_origin) = headers
        .get("x-cuemesh-relay-origin")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
    {
        return relay_origin.trim_end_matches('/').to_string();
    }
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .filter(|s| matches!(*s, "http" | "https"))
        .unwrap_or("http");
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        if !host.trim().is_empty() {
            return format!("{scheme}://{}", host.trim());
        }
    }
    let bind = if state.bind.starts_with("0.0.0.0:") {
        state.bind.replacen("0.0.0.0:", "127.0.0.1:", 1)
    } else {
        state.bind.clone()
    };
    format!("http://{bind}")
}

pub(crate) fn tool_success_payload(payload: Value) -> Value {
    let pretty = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": pretty }],
        "structuredContent": payload,
        "isError": false
    })
}

pub(crate) fn tool_error_payload(message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": message }],
        "isError": true
    })
}

const ARTIFACT_SERVER_INSTRUCTIONS: &str = "CueMesh Magpie-compatible Interactive Artifact Server. \
Use `publish_artifact` whenever an interactive HTML page, 3D/DCC inspector, live parameter control pad, \
dashboard, chart, prototype, or collaborative tool is clearer than plain text. \
ROUTING RULE WITH DCC-MCP GATEWAY (`dcc-mcp-core#3069`): \
For passive, zero-JS, immutable DCC `FileRef` production sign-off ledgers indexed by `project_id` and `job_id`, \
use the DCC-MCP Gateway capability `artefact_publication__publish` (`/reviews/`). \
Use CueMesh `publish_artifact` (`/a/<id>/`) whenever the page executes JavaScript, uses `cuemesh.use(...)` / `claude.use(...)` \
(`db`, `comments`, `mcp`, `assets`, `room`, `downloads`), streams >4 MiB 3D/video assets, or powers Desktop, DCC AuroraView Dock, and Mobile HTTP micro-apps.";

fn build_artifact_guide(filter: Option<&[String]>) -> Value {
    let include = |name: &str| {
        filter
            .map(|list| list.is_empty() || list.iter().any(|item| item == name))
            .unwrap_or(true)
    };
    let mut caps = serde_json::Map::new();
    if include("db") {
        caps.insert(
            "db".into(),
            json!({
                "declare": { "db": {} },
                "usage": "const db = await cuemesh.use('db'); // (`await claude.use('db')` is also supported)\nawait db.doc('settings/theme').set({ dark: true });\nconst snap = await db.collection('tasks').get();\ndb.collection('tasks').onSnapshot(({ docs }) => console.log(docs));"
            }),
        );
    }
    if include("comments") {
        caps.insert(
            "comments".into(),
            json!({
                "declare": { "comments": {} },
                "usage": "const comments = await cuemesh.use('comments');\nawait comments.create({ body: 'Frame 24 rim light approved', status: 'approved' });\nconst list = await comments.list();"
            }),
        );
    }
    if include("mcp") {
        caps.insert(
            "mcp".into(),
            json!({
                "declare": { "mcp": { "servers": [{ "server": "dcc-mcp", "tools": ["*"] }] } },
                "usage": "const mcp = await cuemesh.use('mcp');\nconst res = await mcp.callTool('dcc-mcp', 'maya_scene__get_scene_info', {});"
            }),
        );
    }
    if include("assets") {
        caps.insert(
            "assets".into(),
            json!({
                "declare": { "assets": {} },
                "usage": "const assets = await cuemesh.use('assets');\nconst { id, url } = await assets.upload(blob);"
            }),
        );
    }
    if include("artifact") {
        caps.insert(
            "artifact".into(),
            json!({
                "declare": { "artifact": {} },
                "usage": "const art = await cuemesh.use('artifact');\nawait art.publish(document.documentElement.outerHTML);"
            }),
        );
    }
    if include("room") {
        caps.insert(
            "room".into(),
            json!({
                "declare": { "room": {} },
                "usage": "const room = await cuemesh.use('room');\nroom.on('camera', (pose) => syncCamera(pose));\nawait room.emit('camera', { yaw: 45, pitch: 18 });"
            }),
        );
    }
    json!({
        "runtime_globals": ["window.cuemesh.use(name)", "window.claude.use(name)"],
        "sandbox_model": "Opaque-origin `<iframe sandbox=\"allow-scripts allow-forms allow-downloads\">` with HMAC capability token scoped exclusively to declared capabilities.",
        "gateway_coexistence_rule": {
            "gateway_publications": "Use `artefact_publication__publish` on `dcc-mcp` Gateway (`dcc-mcp-core#3069`, `/reviews/`) for passive, zero-JS, immutable DCC `FileRef` production sign-off ledgers (<=4 MiB per attachment).",
            "cuemesh_artifacts": "Use `publish_artifact` on CueMesh (`/a/<id>/`) for interactive JS/HTML tools, Three.js 3D/EXR viewers, live DCC parameter panels (`mcp`), stateful apps (`db`), and Desktop + Mobile HTTP collaborative boards (`comments`, `room`). You may link or overlay Gateway `gateway_review_id` without duplicating files."
        },
        "capabilities": caps
    })
}

pub(crate) fn mcp_group_enabled(state: &AppState, group: &str) -> bool {
    let Some(cfg) = state.harness.kernel.plugin_config("mcp-server") else {
        return false;
    };
    let Some(groups) = cfg.get("tool_groups").and_then(Value::as_array) else {
        return true;
    };
    groups
        .iter()
        .filter_map(Value::as_str)
        .any(|g| g.eq_ignore_ascii_case(group))
}

fn mcp_tool_enabled(state: &AppState, name: &str) -> bool {
    let group = match name {
        "cuemesh_feed" => "feeds",
        "cuemesh_dcc" if !state.harness.kernel.is_enabled("dcc-capabilities") => return false,
        "cuemesh_dcc" => "dcc",
        "cuemesh_surface" => "surface",
        _ if name.starts_with("cuemesh_") => "superagent",
        _ if name.starts_with("memory_") => "memory",
        _ if name.starts_with("mesh_") => "mesh",
        _ => "artifacts",
    };
    mcp_group_enabled(state, group)
}

fn mcp_tool_descriptors_for(state: &AppState) -> Vec<Value> {
    mcp_tool_descriptors()
        .into_iter()
        .filter(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| mcp_tool_enabled(state, name))
        })
        .collect()
}

fn mcp_tool_descriptors() -> Vec<Value> {
    vec![
        json!({
            "name": "publish_artifact",
            "description": "Publish or update a versioned, self-contained interactive HTML artifact hosted by CueMesh for Desktop, DCC AuroraView docks, and Mobile HTTP browsers. Compatible with Magpie `claude.use` and `cuemesh.use` capabilities. For passive, zero-JS DCC FileRef production sign-off ledgers, use Gateway `artefact_publication__publish` instead.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string", "description": "Existing artifact ID or URL to publish a new version; omit to create a new artifact." },
                    "version": { "type": "integer", "description": "Expected base version to prevent overwriting newer revisions." },
                    "title": { "type": "string", "description": "2-6 word human-readable title." },
                    "label": { "type": "string", "description": "Short version label (e.g. 'Add lighting sliders')." },
                    "description": { "type": "string", "description": "One-sentence summary." },
                    "html": { "type": "string", "description": "Self-contained HTML document." },
                    "file_path": { "type": "string", "description": "Local `.html` file path on this machine (alternative to `html`)." },
                    "files": { "type": "object", "description": "Supporting relative files (`app.js`, `model.glb`, etc.) mapped to local path, `{\"text\":\"...\"}`, `{\"base64\":\"...\"}`, or `null` to delete." },
                    "capabilities": { "type": "object", "description": "Declared runtime capabilities: `db`, `user`, `artifact`, `assets`, `comments`, `downloads`, `mcp`, `room`." },
                    "project_id": { "type": "string" },
                    "job_id": { "type": "string" },
                    "gateway_review_id": { "type": "string", "description": "Optional 32-hex `dcc-mcp-core#3069` Gateway publication ID linked to this interactive tool/overlay." }
                }
            }
        }),
        json!({
            "name": "read_artifact",
            "description": "Read the manifest, file map, capabilities, and HTML of the latest or a specific historical version of an artifact.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "version": { "type": "integer" },
                    "include_html": { "type": "boolean" }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "read_tool_output",
            "description": "Read a bounded line/character range of a large DCC tool output that was truncated into an artifact. Resolve by the artifact id carried in the tool result / trace event, never a file path. The session id and read token bound at publish time are both required; a different session or a caller without the reference is denied.",
            "inputSchema": {
                "type": "object",
                "required": ["id", "session_id", "read_token"],
                "properties": {
                    "id": { "type": "string", "description": "Artifact id from the tool-output reference." },
                    "session_id": { "type": "string", "description": "Session that produced the tool output." },
                    "read_token": { "type": "string", "description": "Capability token from the tool-output reference." },
                    "file": { "type": "string", "description": "Optional artifact file name; defaults to tool-output.txt." },
                    "start_line": { "type": "integer", "description": "Zero-based inclusive start line (default 0)." },
                    "end_line": { "type": "integer", "description": "Inclusive end line (server-capped page size)." },
                    "char_offset": { "type": "integer", "description": "Character offset within start_line to continue a page truncated by the character budget." }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "list_artifacts",
            "description": "List recent interactive artifacts (or version history when `id` is supplied).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "project_id": { "type": "string" },
                    "limit": { "type": "integer" }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "open_artifact",
            "description": "Broadcast an open request so connected Desktop / Mobile workbenches focus the artifact tab immediately, and return its URL.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "version": { "type": "integer" }
                }
            }
        }),
        json!({
            "name": "artifact_data",
            "description": "Read, list, set, update, seed, or delete structured `db` documents belonging to an interactive artifact.",
            "inputSchema": {
                "type": "object",
                "required": ["id", "op"],
                "properties": {
                    "id": { "type": "string" },
                    "op": { "type": "string", "enum": ["get", "list", "set", "update", "seed", "delete"] },
                    "collection": { "type": "string" },
                    "doc_id": { "type": "string" },
                    "data": {}
                }
            }
        }),
        json!({
            "name": "artifact_comments",
            "description": "List or post viewer review comments and approvals on a CueMesh artifact (`target_kind='artifact'`) or an immutable Gateway review (`target_kind='gateway_review'`).",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "target_kind": { "type": "string", "enum": ["artifact", "gateway_review"] },
                    "version": { "type": "integer" },
                    "body": { "type": "string" },
                    "status": { "type": "string", "enum": ["open", "resolved", "approved", "changes_requested"] }
                }
            }
        }),
        json!({
            "name": "delete_artifact",
            "description": "Soft-delete an artifact when explicitly requested by the user.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "artifact_guide",
            "description": "Return the JavaScript SDK signatures for `cuemesh.use` / `claude.use` capabilities and the coexistence contract with `dcc-mcp-core#3069` Gateway review publications.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "capabilities": { "type": "array", "items": { "type": "string" } }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "memory_records",
            "description": "Retained facts for an agent. Write with immutable event source and text, search by query, read or forget by returned source ID. Results are untrusted history. Requires an authorized account token.",
            "inputSchema": {
                "type":"object","required":["agent_id","op"],"additionalProperties":false,
                "properties":{
                    "agent_id":{"type":"string"},
                    "op":{"enum":["write","search","read","forget"]},
                    "source":{"type":"string"},"text":{"type":"string"},"query":{"type":"string"},
                    "limit":{"type":"integer","minimum":1,"maximum":50}
                }
            },
            "annotations":{"readOnlyHint":false,"destructiveHint":true,"idempotentHint":true}
        }),
        json!({
            "name": "memory_search",
            "description": "Closed-loop L1/L2 SQLite FTS5 full-text search across immutable historical messages, returning ranked snippets with session_id, seq, and origin_node_id.",
            "inputSchema": {
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": { "type": "string", "description": "Search keywords or phrase" },
                    "session_id": { "type": "string", "description": "Optional session scope (omit to search across all sessions)" },
                    "limit": { "type": "integer", "description": "Max hits (1..100, default 20)" }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "memory_read",
            "description": "Read a lossless verbatim window of messages (from_seq..=to_seq) from a session in the immutable L2 event log.",
            "inputSchema": {
                "type": "object",
                "required": ["from_seq", "to_seq"],
                "properties": {
                    "session_id": { "type": "string", "description": "Session ID (defaults to personal_default)" },
                    "from_seq": { "type": "integer" },
                    "to_seq": { "type": "integer" },
                    "limit": { "type": "integer" }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "memory_query",
            "description": "Run a strictly read-only SELECT/WITH SQL query against the local immutable memory event log tables (sessions, messages, events, runs, tasks).",
            "inputSchema": {
                "type": "object",
                "required": ["sql"],
                "properties": {
                    "sql": { "type": "string", "description": "Read-only SELECT or WITH SQL query" },
                    "limit": { "type": "integer", "description": "Max rows (1..200, default 50)" }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "cuemesh_discover",
            "description": "Inspect live CueMesh agents, capabilities, online DCC instances, declarative DCC profiles, workflows, active harness seams, SEP-2640 skills, and Gear evolution status in one call.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true }
        }),
        json!({
            "name": "cuemesh_delegate",
            "description": "Delegate a goal to the CueMesh Super Agent (auto/fast/fanout/hyra), consulting reviewed Gear evolution strategies, binding optional DCC targets, and enforcing anti-recursion call-chain safety.",
            "inputSchema": {
                "type": "object",
                "required": ["goal"],
                "properties": {
                    "goal": { "type": "string", "description": "Task or objective to complete." },
                    "mode": { "type": "string", "enum": ["auto", "fast", "fanout", "hyra"], "default": "auto" },
                    "agent_id": { "type": "string", "description": "Target agent ID or 'auto'." },
                    "capabilities": { "type": "array", "items": { "type": "string" } },
                    "skill_ids": { "type": "array", "items": { "type": "string" } },
                    "context_refs": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional CueMesh context refs to hydrate automatically into the delegated prompt: 'hot_topics', 'subscription:<id>', 'feed:<seq>', or 'memory:<agent_id>'."
                    },
                    "target": {
                        "type": "object",
                        "properties": {
                            "app": { "type": "string" },
                            "instance_id": { "type": "string" }
                        }
                    },
                    "dcc_target": {
                        "type": "object",
                        "properties": {
                            "app": { "type": "string" },
                            "instance_id": { "type": "string" }
                        }
                    },
                    "workers": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["instruction"],
                            "properties": {
                                "role": { "type": "string" },
                                "instruction": { "type": "string" },
                                "agent_id": { "type": "string" },
                                "capabilities": { "type": "array", "items": { "type": "string" } },
                                "runtime_fallback": { "type": "array", "items": { "type": "string" } }
                            }
                        }
                    },
                    "runtime_fallback": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional ordered fallback runtime/agent IDs tried when the selected runtime cannot start safely."
                    },
                    "session_id": { "type": "string" },
                    "use_evolution": { "type": "boolean" },
                    "record_evidence": { "type": "boolean" },
                    "intent_tag": { "type": "string" },
                    "wait": { "type": "boolean", "default": true },
                    "budget": {
                        "type": "object",
                        "properties": {
                            "max_runs": { "type": "integer" },
                            "max_subagents": { "type": "integer" },
                            "max_iterations": { "type": "integer" },
                            "timeout_secs": { "type": "integer" }
                        }
                    },
                    "idempotency_key": { "type": "string" },
                    "caller": { "type": "string" },
                    "call_depth": { "type": "integer" },
                    "call_chain": { "type": "array", "items": { "type": "string" } }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_status",
            "description": "Inspect or long-poll a CueMesh super_run_id or run_id and return its structured receipt and outputs.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "wait_secs": { "type": "integer", "minimum": 0, "maximum": 120, "default": 0 }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true }
        }),
        json!({
            "name": "cuemesh_cancel",
            "description": "Cascade-cancel a CueMesh super run or prompt run and stop child runs via ADR 0006 lineage.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": { "id": { "type": "string" } },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_approve",
            "description": "List pending approvals or decide an approval ID (bridging both durable approvals and live ACP run permissions).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["list", "decide"], "default": "list" },
                    "run_id": { "type": "string" },
                    "session_id": { "type": "string" },
                    "approval_id": { "type": "string" },
                    "option_id": { "type": "string" },
                    "decision": { "type": "string", "enum": ["allow", "deny"] },
                    "account_id": { "type": "string", "description": "Isolated account scope to resolve after owner authentication." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_evolution",
            "description": "Read-only inspection of CueMesh Gear evolution status, promoted strategy routing advice, and reviewed skill suggestions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["summary", "suggest_strategy", "suggest_skill"], "default": "summary" },
                    "client_id": { "type": "string" },
                    "prompt": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "cuemesh_feed",
            "description": "Read-only access to CueMesh subscribed hot topics (deterministically sorted newest-first without run-completion noise), saved subscriptions, subscription history, inbox items, hot agent memory, and script watchers.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["overview", "hot_topics", "feed", "subscriptions", "subscription_history", "inbox", "hot_memory", "watchers"],
                        "default": "overview"
                    },
                    "subscription_id": { "type": "string", "description": "Required when action='subscription_history'." },
                    "agent_id": { "type": "string", "description": "Optional agent scope for feed, inbox, hot_memory, or watchers." },
                    "sort": { "type": "string", "enum": ["latest", "highlight_first", "seq"], "default": "latest", "description": "Deterministic ordering: 'latest' sorts by (observed_at_ms DESC, created_at DESC, seq DESC)." },
                    "include_runs": { "type": "boolean", "default": false, "description": "Include internal cuemesh.run completion entries (excluded by default so hot topics stay on top)." },
                    "view": { "type": "string", "enum": ["all", "unread", "archived"] },
                    "kind": { "type": "string", "enum": ["conversation", "approval", "run_outcome", "delivery_issue"] },
                    "before": { "type": "integer" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20 }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "cuemesh_dcc",
            "description": "Progressive gateway into the live DCC-MCP ecosystem (Unreal, SpeedTree, Maya, Blender, Houdini, 3ds Max, Godot, Photoshop, Nuke, ComfyUI) and team workflows. Discover instances/skills/tools on demand without loading hundreds of raw DCC schemas; mutating calls enforce PolicyGuard and durable approvals.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["instances", "inspect", "skills", "search", "canvas", "activate_skill", "call", "workflows", "run_workflow"],
                        "default": "instances"
                    },
                    "app": { "type": "string", "description": "DCC app name (e.g. unreal, speedtree, blender, maya, houdini, 3dsmax, godot, photoshop)." },
                    "dcc_type": { "type": "string", "description": "Optional DCC filter for search/call (alias for app)." },
                    "instance_id": { "type": "string", "description": "Live DCC gateway instance_id from action='instances'." },
                    "query": { "type": "string", "description": "Search query for action='search' (progressive DCC tool discovery)." },
                    "skill": { "type": "string", "description": "DCC skill name for action='activate_skill'." },
                    "capability": { "type": "string", "description": "Discovered capability/tool name or full slug for action='call'." },
                    "arguments": { "type": "object", "description": "JSON arguments for action='call'." },
                    "workflow_id": { "type": "string", "description": "Team workflow ID for action='run_workflow'." },
                    "input": { "type": "object", "description": "Workflow input parameters for action='run_workflow'." },
                    "approval_id": { "type": "string", "description": "Approved CueMesh approval_id when retrying a policy-gated call." },
                    "idempotency_key": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50, "default": 15 }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_subagent",
            "description": "Codex-style named subagent orchestration with independent per-subagent model/effort overrides, live model verification receipts (`model_verified`), interactive follow-ups, and optional right split-pane opening (`open_in_pane`). Works across Claude, Codex, custom local runtimes, and Model API agents.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["spawn", "list", "inspect", "send", "cancel"],
                        "default": "list"
                    },
                    "parent_session_id": { "type": "string", "description": "Parent coordinator session ID (auto-created on spawn if omitted)." },
                    "child_session_id": { "type": "string", "description": "Subagent session ID for inspect, send, or cancel." },
                    "label": { "type": "string", "description": "Human-readable worker name (e.g. 'Laplace', 'Reviewer')." },
                    "role": { "type": "string", "description": "Optional role label (e.g. 'vision-tester', 'worker')." },
                    "agent_id": { "type": "string", "description": "For spawn, supply a target agent or custom runtime ID, or explicitly request 'auto' routing." },
                    "task": { "type": "string", "description": "Subagent task instruction for action='spawn'." },
                    "message": { "type": "string", "description": "Follow-up prompt for action='send'." },
                    "instructions": { "type": "string", "description": "Optional scoped system instructions for the subagent." },
                    "model": { "type": "string", "description": "Explicit per-subagent model override (e.g. 'gpt-6.1-terra')." },
                    "effort": { "type": "string", "description": "Explicit reasoning effort override (low, medium, high, xhigh, max)." },
                    "strict_model": { "type": "boolean", "default": false, "description": "Record strict model-verification intent on this subagent." },
                    "open_in_pane": { "type": "boolean", "default": false, "description": "Dispatch open_session_tab to open the subagent interactively in the right split pane." },
                    "skill_ids": { "type": "array", "items": { "type": "string" } },
                    "parent_run_id": { "type": "string", "description": "Optional parent run ID for ADR 0006 cascade cancellation." },
                    "issue_id": { "type": "string", "description": "Optional CueMesh Issue ID or key (e.g. 'CM-101') to bind to this subagent." },
                    "auto_create_issue": { "type": "boolean", "default": false, "description": "Auto-create a CueMesh Issue bound to this subagent when no issue_id is supplied." },
                    "runtime_fallback": { "type": "array", "items": { "type": "string" }, "description": "Optional ordered fallback runtime/agent IDs tried when the selected runtime cannot start safely." },
                    "idempotency_key": { "type": "string" }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_tracker",
            "description": "Unified WorkTracker gateway across CG production trackers (dcc-mcp-fpt, fpt-cli, CGWire Kitsu, Ynput AYON, ftrack) and software issue trackers (Multica, Linear, Jira, GitHub) using AYON-style canonical hierarchy (`Project -> Folder -> Task -> Product -> Version`), safe `dry_run` write previews with PolicyGuard, one-click WorkItem->SuperRun dispatch with AgentSession binding, and the Orca-style `Needs You` unified inbox.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list_trackers", "list_items", "get_item", "transition", "comment", "dispatch", "needs_you"],
                        "default": "list_trackers"
                    },
                    "tracker_id": { "type": "string", "description": "Registered work-tracker custom runtime ID." },
                    "external_id": { "type": "string", "description": "External task/issue ID (e.g. 'Task:4821', 'ENG-42')." },
                    "project": { "type": "string", "description": "Optional project filter or AYON/GitHub project slug." },
                    "status": { "type": "string", "description": "Filter status for list_items, or target status for transition." },
                    "assignee": { "type": "string" },
                    "query": { "type": "string" },
                    "body": { "type": "string", "description": "Comment text for action='comment'." },
                    "dry_run": { "type": "boolean", "default": true, "description": "Preview write plan without mutating the external tracker (defaults to true)." },
                    "approval_id": { "type": "string", "description": "Approved CueMesh approval_id when retrying a PolicyGuard-gated write." },
                    "agent_id": { "type": "string", "description": "Target agent for action='dispatch'." },
                    "instruction": { "type": "string", "description": "Extra operator guidance for action='dispatch'." },
                    "mode": { "type": "string", "enum": ["auto", "fast", "fanout", "hyra"], "default": "auto" },
                    "wait": { "type": "boolean", "default": false },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 30 }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cuemesh_surface",
            "description": "Inspect and drive connected Desktop UI surfaces (DCC Buddy Desktop, AuroraView DCC docks, Web UI): read live workspace state, query UTC-sorted hotspots, or dispatch validated UI actions (open_report, open_url, open_file, open_artifact, open_session_tab, navigate_view, toggle_right_pane, switch_workspace_mode, refresh_feed).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["state", "hotspots", "dispatch"],
                        "default": "state"
                    },
                    "query": { "type": "string", "description": "Keyword filter for action='hotspots'." },
                    "topic": { "type": "string", "description": "Topic filter for action='hotspots'." },
                    "sort": { "type": "string", "enum": ["latest", "liked_first"], "default": "latest" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 60, "default": 15 },
                    "ui_action": {
                        "type": "string",
                        "enum": ["open_report", "open_url", "open_file", "open_artifact", "open_session_tab", "navigate_view", "toggle_right_pane", "toggle_sidebar", "switch_workspace_mode", "refresh_feed"],
                        "description": "Allowlisted Desktop UI command for action='dispatch'."
                    },
                    "params": { "type": "object", "description": "Action parameters for action='dispatch' (e.g. {title, markdown} for open_report or {session_id, label, model, pane} for open_session_tab)." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "mesh_list_nodes",
            "description": "List all online and known machines in this user's Personal Agent Mesh (including local workstation, PC8, PC3, aliases, OS, tags, and live DCC sessions).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tenant_id": { "type": "string", "description": "Owner override. Account tokens always use their assigned tenant." }
                }
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true }
        }),
        json!({
            "name": "mesh_delegate",
            "description": "Dispatch a goal or MCP tool invocation to a specific machine in the Personal Agent Mesh by alias (e.g. 'PC8', 'PC3', 'local'), node_id, hostname, or tag.",
            "inputSchema": {
                "type": "object",
                "required": ["target_node", "goal"],
                "properties": {
                    "tenant_id": { "type": "string" },
                    "target_node": { "type": "string", "description": "local, node:<node_id>, node_id, or a unique alias, hostname or tag" },
                    "expected_instance_id": { "type": "string", "description": "Optional live instance_id from mesh_list_nodes. Reject if the service restarts." },
                    "agent_id": { "type": "string" },
                    "goal": { "type": "string" },
                    "mode": { "type": "string", "enum": ["agent", "mcp_tool", "dcc_action"] },
                    "tool": { "type": "string" },
                    "arguments": { "type": "object" },
                    "idempotency_key": { "type": "string" },
                    "execution_node": { "type": "string", "description": "Pinned execution target (local, ssh:<host>, sandbox:<instance>); must match the selected node." },
                    "runtime_version": { "type": "string", "description": "Required versioned remote runtime." },
                    "workspace": { "type": "string", "description": "Task-owned remote workspace path." },
                    "dcc_instance_id": { "type": "string", "description": "Exact DCC gateway/instance bound to the run." },
                    "mcp_endpoint": { "type": "string", "description": "Scoped loopback MCP endpoint retaining authentication." }
                }
            }
        }),
        json!({
            "name": "mesh_batch_delegate",
            "description": "Concurrently fan out multiple tasks across different machines in the Personal Agent Mesh (e.g. PC8, PC3, and local in parallel).",
            "inputSchema": {
                "type": "object",
                "required": ["tasks"],
                "properties": {
                    "tenant_id": { "type": "string" },
                    "tasks": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["target_node", "goal"],
                            "properties": {
                                "target_node": { "type": "string" },
                                "expected_instance_id": { "type": "string" },
                                "goal": { "type": "string" },
                                "mode": { "type": "string", "enum": ["agent", "mcp_tool", "dcc_action"] },
                                "tool": { "type": "string" },
                                "arguments": { "type": "object" },
                                "execution_node": { "type": "string" },
                                "runtime_version": { "type": "string" },
                                "workspace": { "type": "string" },
                                "dcc_instance_id": { "type": "string" },
                                "mcp_endpoint": { "type": "string" }
                            }
                        }
                    }
                }
            }
        }),
    ]
}
