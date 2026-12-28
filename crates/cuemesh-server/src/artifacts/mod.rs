//! CueMesh Magpie-compatible Interactive Artifact module family:
//! - `types`: DTOs, capability maps, and validation helpers.
//! - `store`: SQLite metadata + SHA-256 Content-Addressable Blob storage.
//! - `runtime_sdk`: Opaque-origin sandboxed `<iframe sandbox="allow-scripts">` shell,
//!   HMAC-SHA256 scoped capability tokens, and `cuemesh.use` / `claude.use` JS runtime.
//! - `mcp_provider`: Permanent Streamable HTTP MCP endpoint (`/mcp`).
//! - `gateway_reviews`: Single-port proxy & overlay comments for `dcc-mcp-core#3069`
//!   Gateway publications (`/reviews/`) and `Range`-capable >4 MiB 3D/EXR/video streams.

pub mod gateway_reviews;
mod html_source;
pub mod mcp_provider;
pub mod runtime_sdk;
pub mod store;
#[cfg(test)]
mod tests;
pub mod types;

use crate::AppState;
use axum::extract::{Path, Query};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{sse::Event, Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use futures_util::stream;
use mcp_provider::resolve_external_origin;
use runtime_sdk::{
    inject_runtime_into_html, mint_capability_token, peek_capability_token_account,
    render_outer_host_shell, verify_capability_token, RUNTIME_JS,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use store::{extract_id_from_address, ArtifactStoreError};
use types::*;

/// Authenticated REST & MCP routes (mounted BEFORE the global `authenticate` layer).
pub(crate) fn protected_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/mcp",
            get(mcp_provider::handle_mcp_get)
                .post(mcp_provider::handle_mcp_post)
                .delete(mcp_provider::handle_mcp_delete),
        )
        .route(
            "/mcp/super-agent",
            get(crate::super_agent_mcp::handle_get)
                .post(crate::super_agent_mcp::handle_post)
                .delete(crate::super_agent_mcp::handle_delete),
        )
        .route(
            "/api/v1/artifacts",
            get(list_artifacts).post(publish_artifact),
        )
        .route("/api/v1/artifacts/events", get(artifact_workspace_events))
        .route(
            "/api/v1/artifacts/{id}",
            get(read_artifact).delete(delete_artifact),
        )
        .route(
            "/api/v1/artifacts/{id}/versions",
            get(list_artifact_versions),
        )
        .route("/api/v1/artifacts/{id}/open", post(open_artifact))
        .route(
            "/api/v1/artifacts/{id}/data",
            get(get_artifact_data).post(mutate_artifact_data),
        )
        .route(
            "/api/v1/artifacts/{id}/tool-output/range",
            get(read_tool_output_range),
        )
        .route(
            "/api/v1/artifacts/{id}/comments",
            get(list_artifact_comments).post(post_artifact_comment),
        )
        .route(
            "/api/v1/gateway/reviews",
            get(gateway_reviews::list_gateway_reviews),
        )
        .route(
            "/api/v1/gateway/reviews/{id}",
            get(gateway_reviews::read_gateway_review),
        )
        .route(
            "/api/v1/gateway/reviews/{id}/comments",
            get(gateway_reviews::list_gateway_review_comments)
                .post(gateway_reviews::post_gateway_review_comment),
        )
        .route(
            "/api/v1/gateway/reviews/{id}/{version}/files/{*name}",
            get(gateway_reviews::proxy_gateway_review_file),
        )
        .route(
            "/api/v1/files/stream",
            get(gateway_reviews::stream_workspace_file),
        )
        .route("/api/v1/files/html-source", get(html_source::get_source))
}

/// Public / capability-token-scoped routes (mounted outside the host Bearer/Cookie
/// admin middleware so opaque-origin `<iframe sandbox="allow-scripts">` pages can
/// load `/_cuemesh/runtime.js`, `/_blob/{sha256}`, supporting relative files, and
/// invoke ONLY `/api/v1/artifact-runtime/{id}/*` with their HMAC capability token).
/// Viewing `/a/{id}` itself still enforces host authorization when `state.token` is set!
pub(crate) fn sandbox_and_viewer_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        .route("/_cuemesh/runtime.js", get(serve_runtime_js))
        .route("/_blob/{sha256}", get(serve_blob))
        .route("/a/{id}", get(redirect_artifact_slash))
        .route("/a/{id}/", get(serve_artifact_head))
        .route("/a/{id}/v/{version}", get(redirect_artifact_version_slash))
        .route("/a/{id}/v/{version}/", get(serve_artifact_version))
        .route(
            "/a/{id}/v/{version}/{*file}",
            get(serve_artifact_supporting_file),
        )
        .route("/api/v1/artifact-runtime/{id}/db", post(runtime_db))
        .route("/api/v1/artifact-runtime/{id}/user", get(runtime_user))
        .route(
            "/api/v1/artifact-runtime/{id}/self-publish",
            post(runtime_self_publish),
        )
        .route(
            "/api/v1/artifact-runtime/{id}/assets",
            post(runtime_upload_asset),
        )
        .route(
            "/api/v1/artifact-runtime/{id}/comments",
            get(runtime_list_comments).post(runtime_create_comment),
        )
        .route(
            "/api/v1/artifact-runtime/{id}/mcp-call",
            post(runtime_mcp_call),
        )
        .route(
            "/api/v1/artifact-runtime/{id}/room",
            post(runtime_room_emit),
        )
        .route(
            "/api/v1/artifact-runtime/{id}/events",
            get(runtime_events_sse),
        )
        // Every route above resolves its account scope fail-closed. A request
        // without host credentials, an account token or a valid artifact
        // capability token is rejected here rather than silently falling back
        // to the `"default"` account.
        .layer(middleware::from_fn_with_state(
            state.clone(),
            crate::accounts::artifact_scope,
        ))
}

/// Authenticate before opening a tenant or charging its quota. Handlers
/// separately require a match with the requested artifact and version.
pub(crate) fn capability_token_account(
    master: uuid::Uuid,
    headers: &HeaderMap,
    request: &axum::http::Request<axum::body::Body>,
) -> Result<Option<String>, StatusCode> {
    let Some(presented) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .or_else(|| {
            request
                .uri()
                .query()
                .and_then(|q| q.split('&').find_map(|pair| pair.strip_prefix("token=")))
        })
    else {
        return Ok(None);
    };
    let account = peek_capability_token_account(presented).ok_or(StatusCode::UNAUTHORIZED)?;
    let artifact = presented
        .split('.')
        .nth(1)
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let key = crate::accounts::derive_capability_key(master, account);
    verify_capability_token(key, presented, account, artifact).ok_or(StatusCode::UNAUTHORIZED)?;
    Ok(Some(account.to_owned()))
}
#[derive(Default, Deserialize)]
struct ListQuery {
    project_id: Option<String>,
    limit: Option<usize>,
    version: Option<i64>,
    include_html: Option<bool>,
    collection: Option<String>,
    doc_id: Option<String>,
}

async fn list_artifacts(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Query(query): Query<ListQuery>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    match store.list(
        query.project_id.as_deref(),
        query.limit.unwrap_or(40),
        &origin,
    ) {
        Ok(items) => (StatusCode::OK, Json(json!({ "artifacts": items }))).into_response(),
        Err(err) => store_err_response(err),
    }
}

async fn publish_artifact(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    principal: Option<axum::Extension<cuemesh_core::platform::Principal>>,
    headers: HeaderMap,
    Json(req): Json<PublishArtifactRequest>,
) -> Response {
    let reads_host_files = req
        .file_path
        .as_deref()
        .is_some_and(|p| !p.trim().is_empty())
        || req
            .files
            .values()
            .any(|f| matches!(f, Some(types::ArtifactFileInput::LocalPath(_))));
    if reads_host_files && !crate::runtime_registry::is_host_admin(&state, principal.as_deref()) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "server-side file_path and LocalPath file entries require host-admin authority; pass inline 'html' and inline {text|base64} 'files' instead"
            })),
        )
            .into_response();
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    match store.publish(req, &origin) {
        Ok(manifest) => {
            state.broadcast_artifact_event(json!({
                "kind": "artifact_published",
                "artifact_id": manifest.summary.id,
                "version": manifest.summary.version,
                "title": manifest.summary.title,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url
            }));
            (StatusCode::CREATED, Json(manifest)).into_response()
        }
        Err(err) => store_err_response(err),
    }
}

async fn read_artifact(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ListQuery>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    match store.read(
        &id,
        query.version,
        query.include_html.unwrap_or(true),
        &origin,
    ) {
        Ok(manifest) => (StatusCode::OK, Json(manifest)).into_response(),
        Err(err) => store_err_response(err),
    }
}

async fn list_artifact_versions(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    match store.list_versions(&id, &origin) {
        Ok(versions) => (StatusCode::OK, Json(json!({ "versions": versions }))).into_response(),
        Err(err) => store_err_response(err),
    }
}

async fn open_artifact(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ListQuery>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    match store.read(&id, query.version, false, &origin) {
        Ok(manifest) => {
            state.broadcast_artifact_event(json!({
                "kind": "artifact_open_requested",
                "artifact_id": manifest.summary.id,
                "version": manifest.summary.version,
                "title": manifest.summary.title,
                "url": manifest.summary.url,
                "version_url": manifest.summary.version_url
            }));
            (
                StatusCode::OK,
                Json(json!({
                    "opened": true,
                    "id": manifest.summary.id,
                    "version": manifest.summary.version,
                    "url": manifest.summary.url
                })),
            )
                .into_response()
        }
        Err(err) => store_err_response(err),
    }
}

async fn delete_artifact(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    match store.delete(&id) {
        Ok(deleted) => (
            StatusCode::OK,
            Json(json!({ "id": id, "deleted": deleted })),
        )
            .into_response(),
        Err(err) => store_err_response(err),
    }
}

async fn get_artifact_data(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<ListQuery>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let req = ArtifactDataRequest {
        op: if query.doc_id.is_some() {
            "get".to_string()
        } else {
            "list".to_string()
        },
        collection: query.collection.unwrap_or_else(|| "default".to_string()),
        doc_id: query.doc_id,
        data: None,
    };
    match store.mutate_data(&id, req) {
        Ok(val) => (StatusCode::OK, Json(val)).into_response(),
        Err(err) => store_err_response(err),
    }
}

#[derive(Default, Deserialize)]
struct ToolOutputRangeQuery {
    /// Session that must own the stored output; a mismatch is forbidden.
    session_id: String,
    /// Capability token carried by the tool-output reference.
    read_token: String,
    /// Optional file name inside the artifact; defaults to `tool-output.txt`.
    file: Option<String>,
    /// Zero-based inclusive start line (default 0).
    start_line: Option<usize>,
    /// Inclusive end line (default start + 399, capped by the server).
    end_line: Option<usize>,
    /// Character offset within `start_line` to continue a truncated page.
    char_offset: Option<usize>,
}

/// Read a bounded line/character range of a stored DCC tool output, resolved by
/// artifact id (never a caller-supplied path). Both the bound session and the
/// capability token carried by the reference are required, so a different
/// session or a caller without the reference cannot read another run's log.
async fn read_tool_output_range(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<ToolOutputRangeQuery>,
) -> Response {
    if query.session_id.trim().is_empty() || query.read_token.trim().is_empty() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "session_id and read_token are required" })),
        )
            .into_response();
    }
    if crate::ensure_session(&state, &query.session_id)
        .await
        .is_err()
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "session is not accessible" })),
        )
            .into_response();
    }
    let store = match state.tool_output_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let start = query.start_line.unwrap_or(0);
    let end = query.end_line.unwrap_or(start.saturating_add(399));
    let params = crate::tool_output_preview::ToolOutputRange {
        id: &extract_id_from_address(&id),
        session_id: &query.session_id,
        read_token: &query.read_token,
        file: query.file.as_deref(),
        start_line: start,
        end_line: end,
        char_offset: query.char_offset.unwrap_or(0),
    };
    match crate::tool_output_preview::read_tool_output_range(&store, &params) {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(crate::tool_output_preview::ToolOutputError::Forbidden) => (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "output belongs to another session" })),
        )
            .into_response(),
        Err(crate::tool_output_preview::ToolOutputError::NotFound) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "tool output not found" })),
        )
            .into_response(),
        Err(crate::tool_output_preview::ToolOutputError::InvalidRequest(message)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": message }))).into_response()
        }
        Err(crate::tool_output_preview::ToolOutputError::Storage(message)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": message })),
        )
            .into_response(),
    }
}

async fn mutate_artifact_data(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Json(req): Json<ArtifactDataRequest>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let collection = req.collection.clone();
    let doc_id = req.doc_id.clone();
    match store.mutate_data(&id, req) {
        Ok(val) => {
            state.broadcast_artifact_runtime_event(
                &extract_id_from_address(&id),
                json!({ "kind": "db", "collection": collection, "doc_id": doc_id }),
            );
            (StatusCode::OK, Json(val)).into_response()
        }
        Err(err) => store_err_response(err),
    }
}

async fn list_artifact_comments(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    match store.list_comments("artifact", &id) {
        Ok(comments) => (StatusCode::OK, Json(json!({ "comments": comments }))).into_response(),
        Err(err) => store_err_response(err),
    }
}

async fn post_artifact_comment(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(id): Path<String>,
    Json(req): Json<CreateCommentRequest>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    match store.add_comment("artifact", &id, req) {
        Ok(comment) => {
            state.broadcast_artifact_event(json!({
                "kind": "artifact_comment_created",
                "artifact_id": id,
                "comment": comment
            }));
            (StatusCode::CREATED, Json(comment)).into_response()
        }
        Err(err) => store_err_response(err),
    }
}

fn broadcast_to_sse_stream(
    rx: cuemesh_persist::live::Subscription<Value>,
) -> impl futures_util::Stream<Item = Result<Event, Infallible>> {
    stream::unfold(rx, |mut receiver| async move {
        loop {
            match receiver.recv().await {
                Ok(payload) => {
                    return Some((Ok(Event::default().data(payload.to_string())), receiver));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
}

#[derive(Deserialize)]
struct ArtifactEventsQuery {
    artifact_id: Option<String>,
}

async fn artifact_workspace_events(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Query(query): Query<ArtifactEventsQuery>,
) -> Response {
    if query
        .artifact_id
        .as_deref()
        .is_some_and(|id| !valid_artifact_id(id))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid artifact_id"})),
        )
            .into_response();
    }
    let rx = state.subscribe_artifact_events(query.artifact_id.as_deref());
    crate::live_updates::sse(
        broadcast_to_sse_stream(rx),
        state.artifact_topics.keepalive(),
    )
    .into_response()
}

async fn serve_runtime_js() -> impl IntoResponse {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        RUNTIME_JS,
    )
}

async fn serve_blob(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(sha256): Path<String>,
    Query(query): Query<RuntimeSseQuery>,
) -> Response {
    // A CAS blob is content-addressed and not secret, but it still belongs to
    // exactly one account. Accept either host credentials or a valid artifact
    // capability token whose version actually references this blob; never serve
    // anonymously.
    if !viewer_authorized(&state, &headers)
        && !blob_referenced_by_capability(&state, &sha256, query.token.as_deref())
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "artifact capability token required" })),
        )
            .into_response();
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let Some(path) = store.blob_path(&sha256) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "blob not found" })),
        )
            .into_response();
    };
    let mut resp =
        gateway_reviews::stream_file_with_range(&path, "application/octet-stream", &headers);
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        "*".parse().expect("valid header"),
    );
    resp
}

/// Confirm a presented capability token is cryptographically valid for this
/// account and names an artifact version that actually references `sha256`, so
/// a token for artifact A cannot read artifact B's blob.
fn blob_referenced_by_capability(state: &AppState, sha256: &str, token: Option<&str>) -> bool {
    let Some(token) = token.map(str::trim).filter(|t| !t.is_empty()) else {
        return false;
    };
    let mut parts = token.split('.');
    let (Some(_account), Some(artifact_id), None) = (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let Some((_, version)) =
        verify_capability_token(state.capability_key, token, &state.account_id, artifact_id)
    else {
        return false;
    };
    let Ok(store) = state.artifact_store() else {
        return false;
    };
    let Ok(manifest) = store.read(artifact_id, Some(version), false, "http://localhost") else {
        return false;
    };
    manifest.files.values().any(|f| f.sha256 == sha256)
}

async fn redirect_artifact_slash(Path(id): Path<String>) -> impl IntoResponse {
    Redirect::temporary(&format!("/a/{id}/"))
}

async fn redirect_artifact_version_slash(
    Path((id, version)): Path<(String, i64)>,
) -> impl IntoResponse {
    Redirect::temporary(&format!("/a/{id}/v/{version}/"))
}

fn viewer_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    // The account scope is resolved by `accounts::artifact_scope`; here we only
    // confirm the caller presented host credentials rather than an artifact
    // capability token.
    state.allows_anonymous_owner()
        || crate::has_api_token(state, headers)
        || crate::web_chat::browser_cookie_valid(state, headers)
}

async fn serve_artifact_head(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !viewer_authorized(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    render_artifact_page(&state, &headers, &id, None)
}

async fn serve_artifact_version(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path((id, version)): Path<(String, i64)>,
) -> Response {
    if !viewer_authorized(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    render_artifact_page(&state, &headers, &id, Some(version))
}

fn render_artifact_page(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    version: Option<i64>,
) -> Response {
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(state, headers);
    let manifest = match store.read(id, version, true, &origin) {
        Ok(m) => m,
        Err(err) => return store_err_response(err),
    };
    let raw_html = manifest.html.unwrap_or_default();
    let cap_token = mint_capability_token(
        state.capability_key,
        &state.account_id,
        &manifest.summary.id,
        manifest.summary.version,
    );
    let sandboxed_html = inject_runtime_into_html(
        &raw_html,
        &origin,
        &manifest.summary.id,
        manifest.summary.version,
        &manifest.summary.capabilities,
        &cap_token,
    );
    let outer_html = render_outer_host_shell(
        &manifest.summary.title,
        &manifest.summary.id,
        manifest.summary.version,
        manifest.summary.head_version,
        &sandboxed_html,
    );

    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; frame-src 'self' data: blob:; img-src 'self' data: blob:;",
            ),
        ],
        Html(outer_html),
    )
        .into_response()
}

async fn serve_artifact_supporting_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path((id, version, file)): Path<(String, i64, String)>,
) -> Response {
    if !valid_relative_file_path(&file) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    // A supporting file is part of a published artifact version and must not be
    // readable without host credentials or that artifact's capability token.
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.starts_with(crate::accounts::ACCOUNT_TOKEN_PREFIX));
    if !viewer_authorized(&state, &headers)
        && verify_capability_token(
            state.capability_key,
            token.unwrap_or_default(),
            &state.account_id,
            &id,
        )
        .is_none()
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "artifact capability token required" })),
        )
            .into_response();
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return store_err_response(err),
    };
    let origin = resolve_external_origin(&state, &headers);
    let manifest = match store.read(&id, Some(version), false, &origin) {
        Ok(m) => m,
        Err(err) => return store_err_response(err),
    };
    let Some(entry) = manifest.files.get(&file) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(blob_path) = store.blob_path(&entry.sha256) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = gateway_reviews::stream_file_with_range(&blob_path, &entry.mime, &headers);
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        "*".parse().expect("valid header"),
    );
    resp
}

// ============================================================================
// Sandboxed Runtime Endpoints (`/api/v1/artifact-runtime/{id}/*`)
// Authorized strictly by HMAC capability token + declared `capabilities` check!
// ============================================================================

fn verify_runtime_request(
    state: &AppState,
    headers: &HeaderMap,
    artifact_id: &str,
    required_capability: Option<&str>,
    query_token: Option<&str>,
) -> Result<(ArtifactManifest, i64), Response> {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .or(query_token)
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "missing artifact capability token" })),
            )
                .into_response()
        })?;

    let (_, version) =
        verify_capability_token(state.capability_key, bearer, &state.account_id, artifact_id)
            .ok_or_else(|| {
                (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "invalid or expired artifact capability token" })),
                )
                    .into_response()
            })?;

    let store = state.artifact_store().map_err(store_err_response)?;
    let origin = resolve_external_origin(state, headers);
    let manifest = store
        .read(artifact_id, Some(version), false, &origin)
        .map_err(store_err_response)?;

    if let Some(cap) = required_capability {
        let allowed = manifest
            .summary
            .capabilities
            .get(cap)
            .is_some_and(|v| !v.is_null() && v != &Value::Bool(false));
        if !allowed {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "error": format!("artifact did not declare capability '{cap}'") })),
            )
                .into_response());
        }
    }

    Ok((manifest, version))
}

fn with_runtime_cors(mut resp: Response) -> Response {
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        "*".parse().expect("valid header"),
    );
    resp
}

async fn runtime_db(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ArtifactDataRequest>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, Some("db"), None) {
        return with_runtime_cors(err);
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return with_runtime_cors(store_err_response(err)),
    };
    let is_write = matches!(req.op.as_str(), "set" | "update" | "delete" | "seed");
    let collection = req.collection.clone();
    let doc_id = req.doc_id.clone();
    let resp = match store.mutate_data(&id, req) {
        Ok(val) => {
            if is_write {
                state.broadcast_artifact_runtime_event(
                    &id,
                    json!({ "kind": "db", "collection": collection, "doc_id": doc_id }),
                );
            }
            (StatusCode::OK, Json(val)).into_response()
        }
        Err(err) => store_err_response(err),
    };
    with_runtime_cors(resp)
}

async fn runtime_user(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, Some("user"), None) {
        return with_runtime_cors(err);
    }
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let surface = if ua.contains("iphone") || ua.contains("android") || ua.contains("mobile") {
        "mobile"
    } else {
        "desktop"
    };
    with_runtime_cors(
        (
            StatusCode::OK,
            Json(json!({
                "id": "owner",
                "name": "Studio Owner",
                "role": "owner",
                "surface": surface
            })),
        )
            .into_response(),
    )
}

#[derive(Deserialize)]
struct SelfPublishPayload {
    html: Option<String>,
    #[serde(default)]
    files: std::collections::BTreeMap<String, Option<String>>,
}

async fn runtime_self_publish(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(payload): Json<SelfPublishPayload>,
) -> Response {
    let (manifest, _) = match verify_runtime_request(&state, &headers, &id, Some("artifact"), None)
    {
        Ok(v) => v,
        Err(err) => return with_runtime_cors(err),
    };
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return with_runtime_cors(store_err_response(err)),
    };
    let files = payload
        .files
        .into_iter()
        .map(|(k, v)| (k, v.map(|text| ArtifactFileInput::Text { text })))
        .collect();
    let origin = resolve_external_origin(&state, &headers);
    let resp = match store.publish(
        PublishArtifactRequest {
            id: Some(id.clone()),
            html: payload.html,
            files,
            capabilities: Some(manifest.summary.capabilities),
            label: Some("Self-saved state".to_string()),
            ..Default::default()
        },
        &origin,
    ) {
        Ok(updated) => {
            state.broadcast_artifact_event(json!({
                "kind": "artifact_published",
                "artifact_id": updated.summary.id,
                "version": updated.summary.version,
                "title": updated.summary.title,
                "url": updated.summary.url
            }));
            (
                StatusCode::OK,
                Json(json!({
                    "id": updated.summary.id,
                    "version": updated.summary.version,
                    "url": updated.summary.url
                })),
            )
                .into_response()
        }
        Err(err) => store_err_response(err),
    };
    with_runtime_cors(resp)
}

#[derive(Deserialize)]
struct RuntimeAssetUpload {
    base64: String,
    mime: Option<String>,
}

async fn runtime_upload_asset(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(payload): Json<RuntimeAssetUpload>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, Some("assets"), None) {
        return with_runtime_cors(err);
    }
    let Ok(bytes) = BASE64.decode(payload.base64.trim()) else {
        return with_runtime_cors(
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "invalid base64" })),
            )
                .into_response(),
        );
    };
    if bytes.len() > 20 * 1024 * 1024 {
        return with_runtime_cors(
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(json!({ "error": "asset exceeds 20 MiB" })),
            )
                .into_response(),
        );
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return with_runtime_cors(store_err_response(err)),
    };
    let resp = match store.write_blob(&bytes) {
        Ok(sha256) => (
            StatusCode::CREATED,
            Json(json!({
                "sha256": sha256,
                "size_bytes": bytes.len(),
                "mime": payload.mime.unwrap_or_else(|| "application/octet-stream".into())
            })),
        )
            .into_response(),
        Err(err) => store_err_response(err),
    };
    with_runtime_cors(resp)
}

async fn runtime_list_comments(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, Some("comments"), None) {
        return with_runtime_cors(err);
    }
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return with_runtime_cors(store_err_response(err)),
    };
    let resp = match store.list_comments("artifact", &id) {
        Ok(comments) => (StatusCode::OK, Json(json!({ "comments": comments }))).into_response(),
        Err(err) => store_err_response(err),
    };
    with_runtime_cors(resp)
}

async fn runtime_create_comment(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<CreateCommentRequest>,
) -> Response {
    let (_, ver) = match verify_runtime_request(&state, &headers, &id, Some("comments"), None) {
        Ok(v) => v,
        Err(err) => return with_runtime_cors(err),
    };
    let store = match state.artifact_store() {
        Ok(s) => s,
        Err(err) => return with_runtime_cors(store_err_response(err)),
    };
    let mut enriched = req;
    if enriched.version.is_none() {
        enriched.version = Some(ver);
    }
    let resp = match store.add_comment("artifact", &id, enriched) {
        Ok(comment) => {
            state.broadcast_artifact_event(json!({
                "kind": "artifact_comment_created",
                "artifact_id": id,
                "comment": comment
            }));
            (StatusCode::CREATED, Json(comment)).into_response()
        }
        Err(err) => store_err_response(err),
    };
    with_runtime_cors(resp)
}

#[derive(Deserialize)]
struct RuntimeMcpCall {
    server: String,
    tool: String,
    #[serde(default)]
    arguments: Value,
}

async fn runtime_mcp_call(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(call): Json<RuntimeMcpCall>,
) -> Response {
    let (manifest, _) = match verify_runtime_request(&state, &headers, &id, Some("mcp"), None) {
        Ok(v) => v,
        Err(err) => return with_runtime_cors(err),
    };

    if !mcp_tool_declared(&manifest.summary.capabilities, &call.server, &call.tool) {
        return with_runtime_cors(
            (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": format!("tool '{}:{}' is not allowlisted in artifact capabilities.mcp.servers", call.server, call.tool)
                })),
            )
                .into_response(),
        );
    }

    let check = state
        .require_mcp(&call.server, Some(&call.tool))
        .and_then(|_| {
            let op = state.policy()?.operation(&call.server, &call.tool);
            state.require_dcc(None, op)
        });
    if let Err(error) = check {
        return with_runtime_cors(error.into_response());
    }
    let dcc_filter = match call.server.as_str() {
        "gateway" => Some("gateway"),
        "dcc-mcp" | "dcc" => None,
        other => Some(other),
    };
    let resp = match state
        .dcc_mcp_adapter
        .call_discovered_capability(dcc_filter, &call.tool, &call.arguments)
        .await
    {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response(),
    };
    with_runtime_cors(resp)
}

fn mcp_tool_declared(caps: &ArtifactCapabilities, server: &str, tool: &str) -> bool {
    let Some(servers) = caps
        .get("mcp")
        .and_then(|v| v.get("servers"))
        .and_then(Value::as_array)
    else {
        return false;
    };
    servers.iter().any(|entry| {
        let srv_ok = entry
            .get("server")
            .and_then(Value::as_str)
            .is_some_and(|s| s == server || s == "*");
        if !srv_ok {
            return false;
        }
        entry
            .get("tools")
            .and_then(Value::as_array)
            .map(|tools| {
                tools
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|t| t == "*" || t == tool)
            })
            .unwrap_or(false)
    })
}

#[derive(Deserialize)]
struct RuntimeRoomPayload {
    topic: String,
    #[serde(default)]
    data: Value,
}

async fn runtime_room_emit(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(payload): Json<RuntimeRoomPayload>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, Some("room"), None) {
        return with_runtime_cors(err);
    }
    state.broadcast_artifact_runtime_event(
        &id,
        json!({
            "kind": "room",
            "topic": payload.topic,
            "data": payload.data
        }),
    );
    with_runtime_cors((StatusCode::OK, Json(json!({ "emitted": true }))).into_response())
}

#[derive(Deserialize)]
struct RuntimeSseQuery {
    token: Option<String>,
}

async fn runtime_events_sse(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<RuntimeSseQuery>,
) -> Response {
    if let Err(err) = verify_runtime_request(&state, &headers, &id, None, query.token.as_deref()) {
        return with_runtime_cors(err);
    }
    let rx = state.subscribe_artifact_runtime_events(&id);
    let mut resp = crate::live_updates::sse(
        broadcast_to_sse_stream(rx),
        state.artifact_topics.keepalive(),
    )
    .into_response();
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        "*".parse().expect("valid header"),
    );
    resp
}

fn store_err_response(err: ArtifactStoreError) -> Response {
    let status = match err {
        ArtifactStoreError::NotFound(_) => StatusCode::NOT_FOUND,
        ArtifactStoreError::VersionConflict { .. } => StatusCode::CONFLICT,
        ArtifactStoreError::InvalidRequest(_) => StatusCode::BAD_REQUEST,
        ArtifactStoreError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}
