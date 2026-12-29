//! Single-port proxy and non-destructive comment overlay for `dcc-mcp-core#3069`
//! Gateway review publications (`artefact_publication__list` / `artefact_publication__read`),
//! plus HTTP `Range` streaming for large (>4 MiB) local 3D/EXR/video workspace assets.

use super::types::{guess_mime_from_path, valid_relative_file_path, CreateCommentRequest};
use crate::AppState;
use axum::body::Body;
use axum::extract::{Path, Query};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::{Component, Path as StdPath, PathBuf};
use tokio::io::AsyncReadExt;

#[derive(Default, Deserialize)]
pub struct GatewayReviewsQuery {
    pub id: Option<String>,
    pub project_id: Option<String>,
    pub job_id: Option<String>,
    pub limit: Option<usize>,
    pub before: Option<i64>,
    pub version: Option<i64>,
}

/// `GET /api/v1/gateway/reviews`
/// Queries `dcc-mcp-core#3069` `artefact_publication__list` on the configured
/// DCC-MCP Gateway (`dcc_type = "gateway"`) without duplicating `publications.sqlite3`,
/// and attaches CueMesh comment counts and single-port mobile-safe links.
pub async fn list_gateway_reviews(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Query(query): Query<GatewayReviewsQuery>,
) -> Response {
    let mut args = serde_json::Map::new();
    if let Some(id) = query.id.filter(|s| !s.trim().is_empty()) {
        args.insert("id".into(), json!(id));
    }
    if let Some(project_id) = query.project_id.filter(|s| !s.trim().is_empty()) {
        args.insert("project_id".into(), json!(project_id));
    }
    if let Some(job_id) = query.job_id.filter(|s| !s.trim().is_empty()) {
        args.insert("job_id".into(), json!(job_id));
    }
    if let Some(before) = query.before {
        args.insert("before".into(), json!(before));
    }
    args.insert(
        "limit".into(),
        json!(query.limit.unwrap_or(20).clamp(1, 100)),
    );

    if let Err(err) = state.require_dcc(None, crate::Operation::Read) {
        return err.into_response();
    }
    let raw = match state
        .dcc_mcp_adapter
        .call_discovered_capability(
            Some("gateway"),
            "artefact_publication__list",
            &Value::Object(args),
        )
        .await
    {
        Ok(val) => val,
        Err(err) => {
            return (
                StatusCode::OK,
                Json(json!({
                    "available": false,
                    "gateway_url": state.dcc_mcp_adapter.base_url(),
                    "detail": err.to_string(),
                    "publications": []
                })),
            )
                .into_response();
        }
    };

    let payload = extract_gateway_payload(&raw);
    let store = state.artifact_store().ok();
    let mut publications = payload
        .get("publications")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    for pub_item in &mut publications {
        if let Some(obj) = pub_item.as_object_mut() {
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let ver = obj.get("version").and_then(Value::as_i64).unwrap_or(1);
            let comment_count = store
                .as_ref()
                .map(|s| s.count_comments("gateway_review", &id))
                .unwrap_or(0);
            obj.insert("comment_count".into(), json!(comment_count));
            obj.insert(
                "proxy_manifest_path".into(),
                json!(format!("/api/v1/gateway/reviews/{id}?version={ver}")),
            );
            obj.insert(
                "proxy_page_path".into(),
                json!(format!(
                    "/api/v1/gateway/reviews/{id}/{ver}/files/index.html"
                )),
            );
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "available": true,
            "gateway_url": state.dcc_mcp_adapter.base_url(),
            "publications": publications,
            "next_cursor": payload.get("next_cursor").cloned().unwrap_or(Value::Null)
        })),
    )
        .into_response()
}

/// `GET /api/v1/gateway/reviews/{id}`
/// Reads a specific `dcc-mcp-core#3069` Gateway publication manifest via
/// `artefact_publication__read`, rewrites all attachment URLs to CueMesh's
/// single-port proxy (avoiding `:9765` mobile firewall blocks and `frame-ancestors 'none'`
/// iframe blocks), and appends non-destructive CueMesh review comments.
pub async fn read_gateway_review(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<GatewayReviewsQuery>,
) -> Response {
    let mut args = serde_json::Map::new();
    args.insert("id".into(), json!(id));
    if let Some(ver) = query.version {
        args.insert("version".into(), json!(ver));
    }

    if let Err(err) = state.require_dcc(None, crate::Operation::Read) {
        return err.into_response();
    }
    let raw = match state
        .dcc_mcp_adapter
        .call_discovered_capability(
            Some("gateway"),
            "artefact_publication__read",
            &Value::Object(args),
        )
        .await
    {
        Ok(val) => val,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    let mut manifest = extract_gateway_payload(&raw);
    let version = manifest
        .get("version")
        .and_then(Value::as_i64)
        .or(query.version)
        .unwrap_or(1);

    if let Some(files_obj) = manifest.get_mut("files").and_then(Value::as_object_mut) {
        for (rel_name, meta) in files_obj.iter_mut() {
            if let Some(meta_obj) = meta.as_object_mut() {
                meta_obj.insert(
                    "proxy_url".into(),
                    json!(format!(
                        "/api/v1/gateway/reviews/{id}/{version}/files/{rel_name}"
                    )),
                );
            }
        }
    }

    let comments = state
        .artifact_store()
        .ok()
        .and_then(|s| s.list_comments("gateway_review", &id).ok())
        .unwrap_or_default();

    if let Some(obj) = manifest.as_object_mut() {
        obj.insert("comments".into(), json!(comments));
    }

    (StatusCode::OK, Json(manifest)).into_response()
}

/// `GET /api/v1/gateway/reviews/{id}/{version}/files/{*name}`
/// Streams an immutable attachment from Gateway `/reviews/{id}/{version}/{name}`
/// over CueMesh's single authenticated HTTP port.
pub async fn proxy_gateway_review_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((id, version, name)): Path<(String, i64, String)>,
) -> Response {
    if !valid_relative_file_path(&name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid attachment path" })),
        )
            .into_response();
    }
    if let Err(err) = state.require_dcc(None, crate::Operation::Read) {
        return err.into_response();
    }
    match state
        .dcc_mcp_adapter
        .fetch_gateway_review_file(&id, version, &name)
        .await
    {
        Ok((content_type, bytes)) => {
            let mime = if content_type == "application/octet-stream" {
                guess_mime_from_path(&name).to_string()
            } else {
                content_type
            };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, mime),
                    (header::CACHE_CONTROL, "private, max-age=300".to_string()),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
                ],
                bytes,
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// `GET /api/v1/gateway/reviews/{id}/comments` & `POST /api/v1/gateway/reviews/{id}/comments`
/// Non-destructive external comment & approval overlay for immutable Gateway reviews.
pub async fn list_gateway_review_comments(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
) -> Response {
    let Ok(store) = state.artifact_store() else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "artifact store unavailable" })),
        )
            .into_response();
    };
    match store.list_comments("gateway_review", &id) {
        Ok(comments) => (StatusCode::OK, Json(json!({ "comments": comments }))).into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn post_gateway_review_comment(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Json(req): Json<CreateCommentRequest>,
) -> Response {
    let Ok(store) = state.artifact_store() else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "artifact store unavailable" })),
        )
            .into_response();
    };
    match store.add_comment("gateway_review", &id, req) {
        Ok(comment) => {
            state.broadcast_artifact_event(json!({
                "kind": "gateway_review_comment_created",
                "review_id": id,
                "comment": comment
            }));
            (StatusCode::CREATED, Json(comment)).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub struct FileStreamQuery {
    pub path: String,
}

/// `GET /api/v1/files/stream?path=...`
/// Single-port HTTP `Range`-capable stream for large (>4 MiB) 3D models (`.glb`, `.fbx`, `.obj`),
/// HDR `.exr` textures, and `.mp4` turntables inside permitted workspace directories,
/// enabling smooth mobile Safari/Chrome & desktop WebGL previews over HTTP.
pub async fn stream_workspace_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Query(query): Query<FileStreamQuery>,
) -> Response {
    // Canonicalization, file metadata and initial seek can wait on a slow
    // project drive. Keep that work off the service's asynchronous workers.
    tokio::task::spawn_blocking(move || {
        let Some(canonical) = authorize_streamable_path(&state, &query.path) else {
            let error = "file path is outside permitted workspace roots or unsupported";
            return (StatusCode::FORBIDDEN, Json(json!({ "error": error }))).into_response();
        };
        let file_name = canonical
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("asset.bin");
        let mime = guess_mime_from_path(file_name);
        stream_file_with_range(&canonical, mime, &headers)
    })
    .await
    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub fn stream_file_with_range(path: &StdPath, mime: &str, headers: &HeaderMap) -> Response {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(_) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "file not found" })),
            )
                .into_response();
        }
    };
    let total_len = match file.metadata() {
        Ok(m) if m.is_file() => m.len(),
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "not a regular file" })),
            )
                .into_response();
        }
    };

    let requested = headers.get(header::RANGE);
    let (status, start, length) = if let Some(header) = requested {
        let Some((start, end)) = header
            .to_str()
            .ok()
            .and_then(|range| parse_byte_range(range, total_len))
        else {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{total_len}"))],
                Body::empty(),
            )
                .into_response();
        };
        if start != 0 && file.seek(SeekFrom::Start(start)).is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        (StatusCode::PARTIAL_CONTENT, start, end - start + 1)
    } else {
        (StatusCode::OK, 0, total_len)
    };
    // Keep one handle for the whole response. Each poll reads a bounded chunk
    // and dropping the body stops future reads, including on a seek or close.
    let file = tokio::fs::File::from_std(file);
    let chunks = futures_util::stream::try_unfold((file, length), |(mut file, left)| async move {
        if left == 0 {
            return Ok::<_, std::io::Error>(None);
        }
        let count = left.min(128 * 1024) as usize;
        let mut bytes = vec![0; count];
        file.read_exact(&mut bytes).await?;
        Ok(Some((bytes, (file, left - count as u64))))
    });
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, mime.to_string()),
            (header::ACCEPT_RANGES, "bytes".to_string()),
            (header::CONTENT_LENGTH, length.to_string()),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
        ],
        Body::from_stream(chunks),
    )
        .into_response();
    if requested.is_some() {
        let end = start + (length - 1);
        response.headers_mut().insert(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total_len}")
                .parse()
                .expect("numeric range"),
        );
    }
    response
}

fn parse_byte_range(header_val: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    let first = spec.split(',').next()?.trim();
    let (start_s, end_s) = first.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: u64 = start_s.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if end_s.is_empty() {
            total - 1
        } else {
            end_s.parse::<u64>().ok()?.min(total - 1)
        };
        (start <= end).then_some((start, end))
    }
}

// A drive letter is not a list separator. In particular, splitting on
// both delimiters on Windows can accidentally authorize a relative directory.
fn stream_roots(value: &str) -> impl Iterator<Item = &str> {
    #[cfg(windows)]
    let parts = value.split(';');
    #[cfg(not(windows))]
    let parts = value.split([';', ':']);
    parts.map(str::trim).filter(|part| !part.is_empty())
}

fn authorize_streamable_path(state: &AppState, raw_path: &str) -> Option<PathBuf> {
    let requested = PathBuf::from(raw_path.trim());
    if requested
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    let canonical = std::fs::canonicalize(&requested).ok()?;
    if !canonical.is_file() {
        return None;
    }

    // Restrict extensions to safe media / 3D / document preview formats (never credentials/keys/sqlite).
    let ext = canonical
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let allowed_ext = matches!(
        ext.as_str(),
        "png"
            | "jpg"
            | "jpeg"
            | "webp"
            | "gif"
            | "svg"
            | "mp4"
            | "webm"
            | "mov"
            | "mp3"
            | "wav"
            | "ogg"
            | "glb"
            | "gltf"
            | "obj"
            | "mtl"
            | "fbx"
            | "stl"
            | "ply"
            | "usd"
            | "usda"
            | "usdc"
            | "usdz"
            | "hdr"
            | "exr"
            | "md"
            | "txt"
            | "pdf"
            | "csv"
            | "json"
    );
    if !allowed_ext {
        return None;
    }

    let mut allowed_roots: Vec<PathBuf> = Vec::new();
    if let Ok(ws) = std::env::var("CUEMESH_WORKSPACE") {
        if let Ok(c) = std::fs::canonicalize(ws) {
            allowed_roots.push(c);
        }
    }
    if let Ok(extra) = std::env::var("CUEMESH_STREAM_ROOTS") {
        for part in stream_roots(&extra) {
            if let Ok(c) = std::fs::canonicalize(part) {
                allowed_roots.push(c);
            }
        }
    }
    if let Some(ref manifest_dir) = state.manifest_dir {
        if let Some(parent) = manifest_dir.parent() {
            if let Ok(c) = std::fs::canonicalize(parent) {
                allowed_roots.push(c);
            }
        }
    }
    if let Ok(tmp) = std::fs::canonicalize(std::env::temp_dir()) {
        allowed_roots.push(tmp);
    }
    if let Ok(cwd) = std::env::current_dir().and_then(std::fs::canonicalize) {
        allowed_roots.push(cwd);
    }
    if PathBuf::from("P:\\tmp").is_dir() {
        if let Ok(ptmp) = std::fs::canonicalize("P:\\tmp") {
            allowed_roots.push(ptmp);
        }
    }

    allowed_roots
        .iter()
        .any(|root| canonical.starts_with(root))
        .then_some(canonical)
}

fn extract_gateway_payload(raw: &Value) -> Value {
    if let Some(sc) = raw
        .pointer("/result/structuredContent")
        .or_else(|| raw.get("structuredContent"))
    {
        return sc.clone();
    }
    if let Some(out) = raw.get("output") {
        if let Some(sc) = out.get("structuredContent") {
            return sc.clone();
        }
        return out.clone();
    }
    if let Some(text) = raw
        .pointer("/content/0/text")
        .or_else(|| raw.pointer("/result/content/0/text"))
        .and_then(Value::as_str)
    {
        if let Ok(parsed) = serde_json::from_str::<Value>(text) {
            return parsed;
        }
    }
    raw.clone()
}

#[cfg(test)]
#[path = "workspace_stream_tests.rs"]
mod workspace_stream_tests;
