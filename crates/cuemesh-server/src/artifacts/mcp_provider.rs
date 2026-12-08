//! Permanent Streamable HTTP MCP provider (`/mcp`) exposing Magpie-compatible
//! interactive artifact tools (`publish_artifact`, `read_artifact`, `list_artifacts`,
//! `open_artifact`, `artifact_data`, `delete_artifact`, `artifact_guide`,
//! `artifact_comments`) to all local and remote Agents.

use super::store::{ArtifactStore, ArtifactStoreError};
use super::types::*;
use crate::AppState;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

pub async fn handle_mcp_get() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "name": "cuemesh-artifacts",
            "version": env!("CARGO_PKG_VERSION"),
            "transport": "streamable-http",
            "capabilities": ["publish_artifact", "read_artifact", "list_artifacts", "open_artifact", "artifact_data", "delete_artifact", "artifact_guide", "artifact_comments"]
        })),
    )
}

pub async fn handle_mcp_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> Response {
    let id = request.get("id").cloned();
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return json_rpc_error(id, -32600, "Invalid JSON-RPC request: missing method");
    };

    if method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }

    let base_url = resolve_external_origin(&state, &headers);
    let params = request.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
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
            json_rpc_ok(
                id,
                json!({
                    "protocolVersion": version,
                    "serverInfo": {
                        "name": "cuemesh-artifacts",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": ARTIFACT_SERVER_INSTRUCTIONS,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    }
                }),
            )
        }
        "ping" => json_rpc_ok(id, json!({})),
        "tools/list" => json_rpc_ok(id, json!({ "tools": mcp_tool_descriptors() })),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return json_rpc_error(id, -32602, "tools/call requires params.name");
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let store = match state.artifact_store() {
                Ok(s) => s,
                Err(err) => {
                    return json_rpc_ok(id, tool_error_payload(&err.to_string()));
                }
            };
            match dispatch_tool(&state, &store, &base_url, name, args).await {
                Ok(payload) => json_rpc_ok(id, tool_success_payload(payload)),
                Err(err) => json_rpc_ok(id, tool_error_payload(&err)),
            }
        }
        _ => json_rpc_error(id, -32601, &format!("Method not found: {method}")),
    }
}

/// Invoke a built-in CueMesh MCP tool directly in-process (used by local mesh dispatch).
pub(crate) async fn invoke_builtin_tool(
    state: &AppState,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    let store = state.artifact_store().map_err(|e| e.to_string())?;
    let base_url = format!("http://{}", state.bind);
    Box::pin(dispatch_tool(state, &store, &base_url, name, args)).await
}

async fn dispatch_tool(
    state: &AppState,
    store: &ArtifactStore,
    base_url: &str,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    match name {
        "mesh_list_nodes" => {
            let tenant_id = args
                .get("tenant_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(cuemesh_core::platform::DEFAULT_TENANT_ID);
            let nodes = crate::relay::mesh::list_mesh_nodes(state, tenant_id).await;
            Ok(json!({
                "tenant_id": tenant_id,
                "total": nodes.len(),
                "nodes": nodes,
            }))
        }
        "mesh_delegate" => {
            let tenant_id = args
                .get("tenant_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(cuemesh_core::platform::DEFAULT_TENANT_ID)
                .to_string();
            let req: cuemesh_core::mesh::MeshDispatchRequest = serde_json::from_value(args)
                .map_err(|e| format!("invalid mesh_delegate args: {e}"))?;
            let res = crate::relay::mesh::dispatch_mesh_task(state, &tenant_id, req).await;
            serde_json::to_value(res).map_err(|e| e.to_string())
        }
        "mesh_batch_delegate" => {
            let tenant_id = args
                .get("tenant_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(cuemesh_core::platform::DEFAULT_TENANT_ID)
                .to_string();
            let req: cuemesh_core::mesh::MeshBatchDispatchRequest = serde_json::from_value(args)
                .map_err(|e| format!("invalid mesh_batch_delegate args: {e}"))?;
            let res = crate::relay::mesh::dispatch_mesh_batch(state, &tenant_id, req).await;
            serde_json::to_value(res).map_err(|e| e.to_string())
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
            let manifest = store
                .read(target, version, include_html, base_url)
                .map_err(format_store_err)?;
            serde_json::to_value(manifest).map_err(|e| e.to_string())
        }
        "list_artifacts" => {
            let project_id = args.get("project_id").and_then(Value::as_str);
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(30)
                .clamp(1, 200) as usize;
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

fn tool_success_payload(payload: Value) -> Value {
    let pretty = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": pretty }],
        "structuredContent": payload,
        "isError": false
    })
}

fn tool_error_payload(message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": message }],
        "isError": true
    })
}

fn json_rpc_ok(id: Option<Value>, result: Value) -> Response {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": result
        })),
    )
        .into_response()
}

fn json_rpc_error(id: Option<Value>, code: i32, message: &str) -> Response {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "error": { "code": code, "message": message }
        })),
    )
        .into_response()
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
            }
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
            }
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
            }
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
            }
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
            }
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
            }
        }),
        json!({
            "name": "mesh_list_nodes",
            "description": "List all online and known machines in this user's Personal Agent Mesh (including local workstation, PC8, PC3, aliases, OS, tags, and live DCC sessions).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tenant_id": { "type": "string", "description": "Optional tenant namespace (defaults to 'default')" }
                }
            }
        }),
        json!({
            "name": "mesh_delegate",
            "description": "Dispatch a goal or MCP tool invocation to a specific machine in the Personal Agent Mesh by alias (e.g. 'PC8', 'PC3', 'local'), node_id, hostname, or tag.",
            "inputSchema": {
                "type": "object",
                "required": ["target_node", "goal"],
                "properties": {
                    "tenant_id": { "type": "string" },
                    "target_node": { "type": "string", "description": "Node alias (e.g. PC8, PC3, local), node_id, hostname, or tag" },
                    "agent_id": { "type": "string" },
                    "goal": { "type": "string" },
                    "mode": { "type": "string", "enum": ["agent", "mcp_tool", "dcc_action"] },
                    "tool": { "type": "string" },
                    "arguments": { "type": "object" },
                    "idempotency_key": { "type": "string" }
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
                                "goal": { "type": "string" },
                                "mode": { "type": "string", "enum": ["agent", "mcp_tool", "dcc_action"] },
                                "tool": { "type": "string" },
                                "arguments": { "type": "object" }
                            }
                        }
                    }
                }
            }
        }),
    ]
}
