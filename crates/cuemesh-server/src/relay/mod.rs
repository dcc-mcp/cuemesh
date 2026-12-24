//! Monica-style Outbound Cloud Relay Reverse WebSocket Tunnel (`relay` module).
//!
//! Enables zero-port-forwarding 4G/5G public mobile HTTP, SSE, and Magpie Artifact
//! access to NAT-isolated local CueMesh workstations:
//! - `types`: Multiplexed `RelayFrame` wire protocol, `RelayConfig`, and `RelayStatusSnapshot`.
//! - `hub`: Cloud Relay WebSocket acceptor (`/api/v1/relay/tunnel`) and multi-tenant
//!   reverse HTTP/SSE proxy (`/r/{node_id}` & `/r/{node_id}/{*rest}`).
//! - `connector`: Workstation persistent outbound WebSocket dialer & local router bridge.

pub mod connector;
pub mod hub;
pub mod mesh;
#[cfg(test)]
mod tests;
pub mod types;

use crate::AppState;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{any, get, post, put};
use axum::{Json, Router};
use serde_json::json;
use types::*;

/// Protected owner management routes (mounted BEFORE `authenticate` middleware).
pub(crate) fn owner_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/relay/status", get(get_relay_status))
        .route("/api/v1/relay/config", put(put_relay_config))
        .route("/api/v1/relay/reconnect", post(post_relay_reconnect))
}

pub(crate) fn protected_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/mesh/nodes", get(mesh::http_list_mesh_nodes))
        .route("/api/v1/mesh/dispatch", post(mesh::http_dispatch_mesh_task))
        .route(
            "/api/v1/mesh/dispatch/batch",
            post(mesh::http_dispatch_mesh_batch),
        )
        .route(MESH_LOCAL_EXECUTE_PATH, post(mesh::http_local_execute))
}

/// Public Cloud Relay ingress & tunnel upgrade routes (mounted AFTER `authenticate`
/// middleware because `/api/v1/relay/tunnel` authenticates the workstation handshake
/// itself and `/r/{node_id}/*` forwards mobile browser cookies to the workstation's
/// own `authenticate` layer).
pub(crate) fn public_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/relay/tunnel", get(hub::accept_tunnel_upgrade))
        .route("/r/{node_id}", any(hub::proxy_node_root))
        .route("/r/{node_id}/", any(hub::proxy_node_root))
        .route("/r/{node_id}/{*rest}", any(hub::proxy_node_subpath))
        .route(
            "/r/t/{tenant_id}/{node_id}",
            any(hub::proxy_tenant_node_root),
        )
        .route(
            "/r/t/{tenant_id}/{node_id}/",
            any(hub::proxy_tenant_node_root),
        )
        .route(
            "/r/t/{tenant_id}/{node_id}/{*rest}",
            any(hub::proxy_tenant_node_subpath),
        )
}

async fn get_relay_status(State(state): State<AppState>) -> impl IntoResponse {
    Json(connector::relay_status_snapshot(&state).await)
}

async fn put_relay_config(
    State(state): State<AppState>,
    Json(patch): Json<UpdateRelayConfigRequest>,
) -> impl IntoResponse {
    let mut cfg = connector::load_relay_config(&state);
    if let Some(enabled) = patch.enabled {
        cfg.enabled = enabled;
    }
    if let Some(raw_url) = patch.relay_url {
        cfg.relay_url = normalize_relay_http_url(&raw_url);
    }
    if patch.clear_relay_token.unwrap_or(false) {
        cfg.relay_token = None;
    } else if let Some(tok) = patch.relay_token {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            cfg.relay_token = Some(trimmed.to_string());
        }
    }
    if let Some(id) = patch.node_id_override {
        let id = id.trim();
        if !id.is_empty() && !valid_relay_node_id(id) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid node_id_override"})),
            )
                .into_response();
        }
        cfg.node_id_override = (!id.is_empty()).then(|| id.to_owned());
    }
    if let Some(label) = patch.node_label_override {
        let trimmed = label.trim();
        cfg.node_label_override = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }
    if let Some(tenant) = patch.tenant_id {
        let trimmed = tenant.trim();
        if !valid_relay_node_id(trimmed) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid tenant_id"})),
            )
                .into_response();
        }
        cfg.tenant_id = trimmed.to_string();
    }
    if let Some(alias) = patch.alias {
        let trimmed = alias.trim();
        cfg.alias = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }
    if let Some(node) = patch.execution_node {
        let trimmed = node.trim();
        if !trimmed.is_empty()
            && trimmed != "local"
            && !trimmed.starts_with("ssh:")
            && !trimmed.starts_with("sandbox:")
        {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid execution_node"})),
            )
                .into_response();
        }
        cfg.execution_node = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }
    if let Some(tags) = patch.tags {
        cfg.tags = tags
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
    }

    if let Err(err) = connector::save_relay_config(&state, &cfg) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err })),
        )
            .into_response();
    }

    state.relay_runtime.trigger_reconnect();
    Json(connector::relay_status_snapshot(&state).await).into_response()
}

async fn post_relay_reconnect(State(state): State<AppState>) -> impl IntoResponse {
    state.relay_runtime.trigger_reconnect();
    Json(connector::relay_status_snapshot(&state).await)
}
