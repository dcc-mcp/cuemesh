//! Cloud Relay Hub (`GET /api/v1/relay/tunnel` & `ANY /r/{node_id}/{*path}`).
//!
//! Accepts outbound reverse WebSocket tunnels from NAT-isolated CueMesh workstations
//! (authenticated via Bearer token or `cmfed1` sovereign HMAC-SHA256 headers) and
//! multiplexes public 4G/5G mobile HTTP + real-time SSE streams over the active WebSocket.

use super::types::*;
use crate::AppState;
use axum::body::{to_bytes, Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use hyper_util::rt::TokioIo;
use serde_json::json;
use sha2::Sha256;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::timeout;
use tokio_tungstenite::{
    tungstenite::{handshake::derive_accept_key, protocol::Role, Message},
    WebSocketStream,
};
use uuid::Uuid;

pub enum PendingRelayReply {
    Buffered {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    Stream {
        status: u16,
        headers: Vec<(String, String)>,
        rx: mpsc::UnboundedReceiver<Result<Bytes, std::io::Error>>,
    },
}

struct RelayBodyStream {
    request_id: String,
    rx: mpsc::UnboundedReceiver<Result<Bytes, std::io::Error>>,
    abort_tx: mpsc::UnboundedSender<RelayFrame>,
    ended: bool,
}

impl futures_util::Stream for RelayBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                self.ended = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for RelayBodyStream {
    fn drop(&mut self) {
        if !self.ended {
            let _ = self.abort_tx.send(RelayFrame::HttpStreamAbort {
                request_id: self.request_id.clone(),
            });
        }
    }
}

#[derive(Clone)]
pub(crate) struct ActiveTunnel {
    pub(crate) meta: HostedTunnelPeer,
    pub(crate) tx: mpsc::UnboundedSender<RelayFrame>,
    pub(crate) pending: Arc<Mutex<HashMap<String, oneshot::Sender<PendingRelayReply>>>>,
}

#[derive(Clone, Default)]
pub struct RelayHub {
    /// Multi-tenant map keyed by `(tenant_id, node_id)`.
    tunnels: Arc<Mutex<HashMap<(String, String), ActiveTunnel>>>,
}

impl RelayHub {
    pub async fn list_hosted(&self) -> Vec<HostedTunnelPeer> {
        let guard = self.tunnels.lock().await;
        let mut list: Vec<HostedTunnelPeer> = guard.values().map(|t| t.meta.clone()).collect();
        list.sort_by(|a, b| {
            a.tenant_id
                .cmp(&b.tenant_id)
                .then(a.node_id.cmp(&b.node_id))
        });
        list
    }

    pub async fn list_hosted_for_tenant(&self, tenant_id: &str) -> Vec<HostedTunnelPeer> {
        let guard = self.tunnels.lock().await;
        let mut list: Vec<HostedTunnelPeer> = guard
            .values()
            .filter(|t| t.meta.tenant_id == tenant_id)
            .map(|t| t.meta.clone())
            .collect();
        list.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        list
    }

    #[cfg(test)]
    pub(crate) async fn insert_tunnel_for_test(&self, tunnel: ActiveTunnel) -> bool {
        self.register(tunnel).await
    }

    /// First live owner wins. Two processes configured with the same node ID
    /// cannot take turns silently replacing each other's connection.
    async fn register(&self, tunnel: ActiveTunnel) -> bool {
        let key = (tunnel.meta.tenant_id.clone(), tunnel.meta.node_id.clone());
        let mut guard = self.tunnels.lock().await;
        let std::collections::hash_map::Entry::Vacant(entry) = guard.entry(key) else {
            return false;
        };
        entry.insert(tunnel);
        true
    }

    async fn update_meta(
        &self,
        tenant_id: &str,
        node_id: &str,
        expected_connected_at: &str,
        updater: impl FnOnce(&mut HostedTunnelPeer),
    ) {
        let mut guard = self.tunnels.lock().await;
        if let Some(cur) = guard.get_mut(&(tenant_id.to_string(), node_id.to_string())) {
            if cur.meta.connected_at == expected_connected_at {
                updater(&mut cur.meta);
            }
        }
    }

    async fn unregister(&self, tenant_id: &str, node_id: &str, expected_connected_at: &str) {
        let mut guard = self.tunnels.lock().await;
        let key = (tenant_id.to_string(), node_id.to_string());
        if guard
            .get(&key)
            .is_some_and(|cur| cur.meta.connected_at == expected_connected_at)
        {
            guard.remove(&key);
        }
    }

    pub(crate) async fn get(&self, tenant_id: &str, node_id: &str) -> Option<ActiveTunnel> {
        self.tunnels
            .lock()
            .await
            .get(&(tenant_id.to_string(), node_id.to_string()))
            .cloned()
    }

    /// Resolve a target by `node_id`, friendly `alias` (e.g. `PC8`), `hostname`, `node_label`, or `tag`
    /// strictly inside `tenant_id`.
    pub(crate) async fn resolve_target(
        &self,
        tenant_id: &str,
        target: &str,
    ) -> Option<ActiveTunnel> {
        let q = target.trim();
        if q.is_empty() {
            return None;
        }
        let guard = self.tunnels.lock().await;
        if let Some(exact) = guard.get(&(tenant_id.to_string(), q.to_string())) {
            return Some(exact.clone());
        }
        let mut matches = guard.values().filter(|t| {
            t.meta.tenant_id == tenant_id
                && (t.meta.node_id.eq_ignore_ascii_case(q)
                    || t.meta
                        .alias
                        .as_deref()
                        .is_some_and(|a| a.eq_ignore_ascii_case(q))
                    || t.meta.hostname.eq_ignore_ascii_case(q)
                    || t.meta.node_label.eq_ignore_ascii_case(q)
                    || t.meta.tags.iter().any(|tag| tag.eq_ignore_ascii_case(q)))
        });
        let first = matches.next()?;
        matches.next().is_none().then(|| first.clone())
    }
}

impl ActiveTunnel {
    /// Invoke a JSON HTTP endpoint on a connected workstation over its reverse WebSocket tunnel.
    ///
    /// Only the hub's own mesh dispatch passes [`RelayRequestKind::MeshExecute`].
    pub(crate) async fn invoke_json(
        &self,
        kind: RelayRequestKind,
        method: &str,
        path_and_query: &str,
        payload: serde_json::Value,
    ) -> Result<(u16, serde_json::Value), String> {
        let tunnel = self;
        let tenant_id = &self.meta.tenant_id;
        let request_id = format!("mesh_{}", Uuid::new_v4().simple());
        let (reply_tx, reply_rx) = oneshot::channel();
        tunnel
            .pending
            .lock()
            .await
            .insert(request_id.clone(), reply_tx);

        let body_bytes = serde_json::to_vec(&payload).map_err(|e| e.to_string())?;
        let mut headers = vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-cuemesh-tenant-id".to_string(), tenant_id.to_string()),
        ];
        if kind == RelayRequestKind::MeshExecute {
            headers.push((LEGACY_MESH_INTERNAL_HEADER.to_string(), "1".to_string()));
        }
        let frame = RelayFrame::HttpRequest {
            request_id: request_id.clone(),
            kind,
            method: method.to_string(),
            path_and_query: path_and_query.to_string(),
            headers,
            body_base64: BASE64.encode(&body_bytes),
        };
        if tunnel.tx.send(frame).is_err() {
            tunnel.pending.lock().await.remove(&request_id);
            return Err("relay tunnel closed while sending mesh request".to_string());
        }

        let reply = match timeout(Duration::from_secs(RELAY_REQUEST_TIMEOUT_SECS), reply_rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => return Err("relay tunnel dropped before replying".to_string()),
            Err(_) => {
                tunnel.pending.lock().await.remove(&request_id);
                return Err("relay mesh dispatch timed out".to_string());
            }
        };

        match reply {
            PendingRelayReply::Buffered { status, body, .. } => {
                let val = serde_json::from_slice(&body)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&body) }));
                Ok((status, val))
            }
            PendingRelayReply::Stream { status, .. } => {
                Ok((status, json!({ "ok": status < 400, "streaming": true })))
            }
        }
    }
}

/// Verify outbound workstation tunnel handshake and resolve the tenant it may
/// register under.
///
/// Authentication accepts, in order:
/// 1. `state.token` via `Authorization: Bearer <token>` or `x-cuemesh-token` — the
///    relay operator, who may register a tunnel under any tenant.
/// 2. Local `federation.json` `shared_secret` via `cmfed1` HMAC-SHA256 headers
///    (`x-cuemesh-node-id`, `x-cuemesh-agent-uid`, `x-cuemesh-timestamp`,
///    `x-cuemesh-signature`) — a sovereign peer, whose tenant is pinned to the
///    tenant recorded in its own federation config.
/// 3. An unauthenticated dev relay when `state.token` is unset.
///
/// The tenant is **never** taken from a client header on its own: a header can
/// only select a tenant the presented credential already authorizes.
fn verify_tunnel_handshake(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String), StatusCode> {
    let node_id = headers
        .get("x-cuemesh-node-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|id| valid_relay_node_id(id))
        .ok_or(StatusCode::BAD_REQUEST)?
        .to_string();

    let requested_tenant = headers
        .get("x-cuemesh-tenant-id")
        .map(|value| {
            value
                .to_str()
                .ok()
                .map(str::trim)
                .filter(|s| valid_relay_node_id(s))
                .map(str::to_string)
                .ok_or(StatusCode::BAD_REQUEST)
        })
        .transpose()?;

    if crate::has_api_token(state, headers) {
        // The relay operator token authorizes any tenant.
        return Ok((
            node_id,
            requested_tenant
                .unwrap_or_else(|| cuemesh_core::platform::DEFAULT_TENANT_ID.to_string()),
        ));
    }

    if let (Some(agent_uid), Some(ts_str), Some(sig_hex)) = (
        headers
            .get("x-cuemesh-agent-uid")
            .and_then(|v| v.to_str().ok()),
        headers
            .get("x-cuemesh-timestamp")
            .and_then(|v| v.to_str().ok()),
        headers
            .get("x-cuemesh-signature")
            .and_then(|v| v.to_str().ok()),
    ) {
        if let Ok(ts) = ts_str.parse::<i64>() {
            if (Utc::now().timestamp() - ts).abs() <= 300 {
                let personal_root = crate::personal::workspace_root(state, "voxy-lead");
                let fed = crate::federation::load_or_init_config(&personal_root);
                if fed.agent_uid == agent_uid && !fed.shared_secret.is_empty() {
                    if let Ok(provided) = hex::decode(sig_hex.trim()) {
                        let mut mac = Hmac::<Sha256>::new_from_slice(fed.shared_secret.as_bytes())
                            .expect("HMAC key");
                        mac.update(
                            format!("relay-tunnel-v1:{agent_uid}:{node_id}:{ts}").as_bytes(),
                        );
                        let expected = mac.finalize().into_bytes();
                        if provided.len() == expected.len() && bool::from(provided.ct_eq(&expected))
                        {
                            // A federation peer may only register under the tenant
                            // its own local relay configuration declares; a header
                            // cannot escalate it to another account's namespace.
                            let pinned = super::connector::load_relay_config(state)
                                .tenant_id
                                .trim()
                                .to_string();
                            let pinned = if valid_relay_node_id(&pinned) {
                                pinned
                            } else {
                                cuemesh_core::platform::DEFAULT_TENANT_ID.to_string()
                            };
                            if let Some(requested) = requested_tenant {
                                if requested != pinned {
                                    return Err(StatusCode::FORBIDDEN);
                                }
                            }
                            return Ok((node_id, pinned));
                        }
                    }
                }
            }
        }
    }

    if state.token.is_none() {
        return Ok((
            node_id,
            requested_tenant
                .unwrap_or_else(|| cuemesh_core::platform::DEFAULT_TENANT_ID.to_string()),
        ));
    }

    Err(StatusCode::UNAUTHORIZED)
}

/// `GET /api/v1/relay/tunnel`
/// Upgrades an authenticated workstation outbound dial into a persistent reverse WebSocket tunnel.
pub async fn accept_tunnel_upgrade(
    State(state): State<AppState>,
    mut request: Request<Body>,
) -> Response<Body> {
    let (node_id, tenant_id) = match verify_tunnel_handshake(&state, request.headers()) {
        Ok(pair) => pair,
        Err(code) => {
            return (code, Json(json!({ "error": "unauthorized relay tunnel" }))).into_response();
        }
    };

    let Some(ws_key) = request
        .headers()
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return (
            StatusCode::UPGRADE_REQUIRED,
            Json(json!({ "error": "WebSocket upgrade required" })),
        )
            .into_response();
    };

    let instance_id = request
        .headers()
        .get("x-cuemesh-instance-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| valid_relay_node_id(s))
        .map(str::to_owned);
    let cfg = super::connector::load_relay_config(&state);
    let (local_id, ..) = super::connector::resolve_node_identity(&state, &cfg);
    if node_id == local_id || state.relay_hub.get(&tenant_id, &node_id).await.is_some() {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error":"node_id already in use"})),
        )
            .into_response();
    }
    let alias = request
        .headers()
        .get("x-cuemesh-node-alias")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let node_label = request
        .headers()
        .get("x-cuemesh-node-label")
        .and_then(|v| v.to_str().ok())
        .unwrap_or(&node_id)
        .to_string();
    let agent_uid = request
        .headers()
        .get("x-cuemesh-agent-uid")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("voxy-lead")
        .to_string();
    let hostname = request
        .headers()
        .get("x-cuemesh-hostname")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("workstation")
        .to_string();

    let accept_val = derive_accept_key(ws_key.as_bytes());
    let on_upgrade = hyper::upgrade::on(&mut request);
    let hub = state.relay_hub.clone();

    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let ws = WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
        let (mut ws_sink, mut ws_stream) = ws.split();

        let (tx, mut rx) = mpsc::unbounded_channel::<RelayFrame>();
        let pending: Arc<Mutex<HashMap<String, oneshot::Sender<PendingRelayReply>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let streams: Arc<
            Mutex<HashMap<String, mpsc::UnboundedSender<Result<Bytes, std::io::Error>>>>,
        > = Arc::new(Mutex::new(HashMap::new()));
        let connected_at = Utc::now().to_rfc3339();

        let active = ActiveTunnel {
            meta: HostedTunnelPeer {
                instance_id,
                tenant_id: tenant_id.clone(),
                node_id: node_id.clone(),
                alias,
                node_label,
                agent_uid,
                hostname,
                os: String::new(),
                tags: Vec::new(),
                capabilities: Vec::new(),
                runtimes: Vec::new(),
                live_dcc_sessions: Vec::new(),
                connected_at: connected_at.clone(),
            },
            tx: tx.clone(),
            pending: pending.clone(),
        };
        // Check again after the asynchronous upgrade to close the race between two dials.
        if !hub.register(active).await {
            return;
        }

        let writer = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let Ok(serialized) = serde_json::to_string(&frame) else {
                    continue;
                };
                if ws_sink
                    .send(Message::Text(serialized.into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        while let Some(Ok(msg)) = ws_stream.next().await {
            match msg {
                Message::Text(text) => {
                    let Ok(frame) = serde_json::from_str::<RelayFrame>(&text) else {
                        continue;
                    };
                    match frame {
                        RelayFrame::HttpResponse {
                            request_id,
                            status,
                            headers,
                            body_base64,
                        } => {
                            let sender = pending.lock().await.remove(&request_id);
                            if let Some(ch) = sender {
                                let body = BASE64.decode(body_base64).unwrap_or_default();
                                let _ = ch.send(PendingRelayReply::Buffered {
                                    status,
                                    headers,
                                    body,
                                });
                            }
                        }
                        RelayFrame::HttpStreamStart {
                            request_id,
                            status,
                            headers,
                        } => {
                            let sender = pending.lock().await.remove(&request_id);
                            if let Some(ch) = sender {
                                let (chunk_tx, chunk_rx) = mpsc::unbounded_channel();
                                streams.lock().await.insert(request_id, chunk_tx);
                                let _ = ch.send(PendingRelayReply::Stream {
                                    status,
                                    headers,
                                    rx: chunk_rx,
                                });
                            }
                        }
                        RelayFrame::HttpStreamChunk {
                            request_id,
                            chunk_base64,
                        } => {
                            let decoded = BASE64.decode(chunk_base64).unwrap_or_default();
                            let tx_opt = streams.lock().await.get(&request_id).cloned();
                            if let Some(chunk_tx) = tx_opt {
                                if chunk_tx.send(Ok(Bytes::from(decoded))).is_err() {
                                    streams.lock().await.remove(&request_id);
                                }
                            }
                        }
                        RelayFrame::HttpStreamEnd { request_id } => {
                            streams.lock().await.remove(&request_id);
                        }
                        RelayFrame::Hello {
                            node_label,
                            hostname,
                            alias,
                            os,
                            tags,
                            capabilities,
                            runtimes,
                            live_dcc_sessions,
                            ..
                        } => {
                            hub.update_meta(&tenant_id, &node_id, &connected_at, |meta| {
                                if !node_label.trim().is_empty() {
                                    meta.node_label = node_label;
                                }
                                if !hostname.trim().is_empty() {
                                    meta.hostname = hostname;
                                }
                                if alias.is_some() {
                                    meta.alias = alias;
                                }
                                if !os.is_empty() {
                                    meta.os = os;
                                }
                                meta.tags = tags;
                                meta.capabilities = capabilities;
                                meta.runtimes = runtimes;
                                meta.live_dcc_sessions = live_dcc_sessions;
                            })
                            .await;
                        }
                        RelayFrame::Heartbeat {
                            alias,
                            tags,
                            capabilities,
                            runtimes,
                            live_dcc_sessions,
                            ..
                        } => {
                            hub.update_meta(&tenant_id, &node_id, &connected_at, |meta| {
                                if alias.is_some() {
                                    meta.alias = alias;
                                }
                                if !tags.is_empty() {
                                    meta.tags = tags;
                                }
                                meta.capabilities = capabilities;
                                meta.runtimes = runtimes;
                                meta.live_dcc_sessions = live_dcc_sessions;
                            })
                            .await;
                        }
                        RelayFrame::Ping { ts_ms } => {
                            let _ = tx.send(RelayFrame::Pong { ts_ms });
                        }
                        _ => {}
                    }
                }
                Message::Ping(_) => {}
                Message::Close(_) => break,
                _ => {}
            }
        }

        writer.abort();
        streams.lock().await.clear();
        hub.unregister(&tenant_id, &node_id, &connected_at).await;
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_ACCEPT, accept_val)
        .body(Body::empty())
        .expect("valid 101 response")
}

/// `ANY /r/{node_id}` -> redirects cleanly to `/r/{node_id}/` so relative asset URLs resolve.
pub async fn proxy_node_root(
    State(state): State<AppState>,
    Path(node_id): Path<String>,
    request: Request<Body>,
) -> Response<Body> {
    let default_tenant = cuemesh_core::platform::DEFAULT_TENANT_ID.to_string();
    if request.uri().path().ends_with('/') {
        return forward_to_workstation(
            state,
            default_tenant,
            node_id,
            "/".to_string(),
            None,
            request,
        )
        .await;
    }
    let loc = match request.uri().query() {
        Some(q) => format!("/r/{node_id}/?{q}"),
        None => format!("/r/{node_id}/"),
    };
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, loc)
        .body(Body::empty())
        .expect("redirect")
}

/// `ANY /r/{node_id}/{*rest}`
/// Forwards mobile/remote HTTP & SSE traffic through the workstation's active reverse WebSocket tunnel.
pub async fn proxy_node_subpath(
    State(state): State<AppState>,
    Path((node_id, rest)): Path<(String, String)>,
    request: Request<Body>,
) -> Response<Body> {
    let default_tenant = cuemesh_core::platform::DEFAULT_TENANT_ID.to_string();
    let clean_sub = format!("/{}", rest.trim_start_matches('/'));
    forward_to_workstation(state, default_tenant, node_id, clean_sub, None, request).await
}

/// `ANY /r/t/{tenant_id}/{node_id}` -> tenant-scoped redirect to `/r/t/{tenant_id}/{node_id}/`.
pub async fn proxy_tenant_node_root(
    State(state): State<AppState>,
    Path((tenant_id, node_id)): Path<(String, String)>,
    request: Request<Body>,
) -> Response<Body> {
    let prefix = format!("/r/t/{tenant_id}/{node_id}");
    if request.uri().path().ends_with('/') {
        return forward_to_workstation(
            state,
            tenant_id,
            node_id,
            "/".to_string(),
            Some(prefix),
            request,
        )
        .await;
    }
    let loc = match request.uri().query() {
        Some(q) => format!("{prefix}/?{q}"),
        None => format!("{prefix}/"),
    };
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, loc)
        .body(Body::empty())
        .expect("redirect")
}

/// `ANY /r/t/{tenant_id}/{node_id}/{*rest}` -> multi-account / multi-tenant isolated proxy.
pub async fn proxy_tenant_node_subpath(
    State(state): State<AppState>,
    Path((tenant_id, node_id, rest)): Path<(String, String, String)>,
    request: Request<Body>,
) -> Response<Body> {
    let prefix = format!("/r/t/{tenant_id}/{node_id}");
    let clean_sub = format!("/{}", rest.trim_start_matches('/'));
    forward_to_workstation(state, tenant_id, node_id, clean_sub, Some(prefix), request).await
}

/// Whether the hub passes a caller's header on to the workstation. Hop-by-hop
/// headers describe this connection, and hub-controlled headers only ever carry
/// values the hub sets itself.
pub(super) fn forwards_header(name: &str) -> bool {
    !matches!(
        name,
        "host" | "origin" | "connection" | "upgrade" | "content-length" | "transfer-encoding"
    ) && !is_hub_controlled_header(name)
}

async fn forward_to_workstation(
    state: AppState,
    tenant_id: String,
    node_id: String,
    subpath: String,
    prefix_override: Option<String>,
    request: Request<Body>,
) -> Response<Body> {
    let Some(tunnel) = state.relay_hub.get(&tenant_id, &node_id).await else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "error": "workstation_offline",
                "tenant_id": tenant_id,
                "node_id": node_id,
                "message": "Target CueMesh workstation is currently offline or disconnected from Cloud Relay."
            })),
        )
            .into_response();
    };

    let method = request.method().as_str().to_string();
    let path_and_query = match request.uri().query() {
        Some(q) if !q.is_empty() => format!("{subpath}?{q}"),
        _ => subpath,
    };

    let scheme = request
        .headers()
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .filter(|s| matches!(*s, "http" | "https"))
        .unwrap_or("http")
        .to_string();
    let relay_host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| state.bind.clone());
    let prefix = prefix_override.unwrap_or_else(|| format!("/r/{node_id}"));
    let relay_origin = format!("{scheme}://{relay_host}{prefix}");

    let mut forwarded_headers = Vec::new();
    for (name, val) in request.headers() {
        let key = name.as_str();
        if !forwards_header(key) {
            continue;
        }
        if let Ok(v) = val.to_str() {
            forwarded_headers.push((key.to_string(), v.to_string()));
        }
    }
    forwarded_headers.push(("x-cuemesh-relay-origin".to_string(), relay_origin));
    if !forwarded_headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("x-forwarded-proto"))
    {
        forwarded_headers.push(("x-forwarded-proto".to_string(), scheme));
    }

    let body_bytes = match to_bytes(request.into_body(), MAX_RELAY_BODY_BYTES).await {
        Ok(b) => b,
        Err(_) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(json!({ "error": "request body exceeds relay 32 MiB limit" })),
            )
                .into_response();
        }
    };

    let request_id = format!("rreq_{}", Uuid::new_v4().simple());
    let (reply_tx, reply_rx) = oneshot::channel();
    tunnel
        .pending
        .lock()
        .await
        .insert(request_id.clone(), reply_tx);

    let send_res = tunnel.tx.send(RelayFrame::HttpRequest {
        request_id: request_id.clone(),
        kind: RelayRequestKind::Proxy,
        method,
        path_and_query,
        headers: forwarded_headers,
        body_base64: BASE64.encode(&body_bytes),
    });

    if send_res.is_err() {
        tunnel.pending.lock().await.remove(&request_id);
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": "workstation tunnel closed" })),
        )
            .into_response();
    }

    let reply = match timeout(Duration::from_secs(RELAY_REQUEST_TIMEOUT_SECS), reply_rx).await {
        Ok(Ok(r)) => r,
        _ => {
            tunnel.pending.lock().await.remove(&request_id);
            return (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({ "error": "timed out waiting for workstation response over relay" })),
            )
                .into_response();
        }
    };

    match reply {
        PendingRelayReply::Buffered {
            status,
            headers,
            body,
        } => build_proxied_buffered_response(&prefix, status, headers, body),
        PendingRelayReply::Stream {
            status,
            headers,
            rx,
        } => {
            let builder = apply_proxied_headers(
                Response::builder()
                    .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY)),
                &prefix,
                headers,
            );
            let stream = RelayBodyStream {
                request_id,
                rx,
                abort_tx: tunnel.tx.clone(),
                ended: false,
            };
            builder
                .body(Body::from_stream(stream))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

fn apply_proxied_headers(
    mut builder: axum::http::response::Builder,
    prefix: &str,
    headers: Vec<(String, String)>,
) -> axum::http::response::Builder {
    for (k, v) in headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "content-length" | "transfer-encoding" | "connection"
        ) {
            continue;
        }
        let adjusted_val = if lower == "location" && v.starts_with('/') && !v.starts_with(prefix) {
            format!("{prefix}{v}")
        } else if lower == "set-cookie" {
            v.replace("Path=/;", &format!("Path={prefix};"))
                .replace("Path=/api/v1;", &format!("Path={prefix}/api/v1;"))
        } else {
            v
        };
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&adjusted_val),
        ) {
            builder = builder.header(hn, hv);
        }
    }
    builder
}

fn build_proxied_buffered_response(
    prefix: &str,
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> Response<Body> {
    let mut is_html = false;
    for (k, v) in &headers {
        if k.eq_ignore_ascii_case("content-type") && v.to_ascii_lowercase().contains("text/html") {
            is_html = true;
        }
    }

    let builder = apply_proxied_headers(
        Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY)),
        prefix,
        headers,
    );

    // Rewrite root-absolute asset references (`/assets/`, `/dcc-logos/`, `/manifest.webmanifest`, `/_cuemesh/`)
    // inside proxied HTML so the SPA & Magpie Artifacts load every bundle cleanly under `/r/{node_id}/`.
    let final_body = if is_html {
        if let Ok(html_str) = String::from_utf8(body.clone()) {
            let rewritten = html_str
                .replace("src=\"/assets/", &format!("src=\"{prefix}/assets/"))
                .replace("src=&quot;/assets/", &format!("src=&quot;{prefix}/assets/"))
                .replace("href=\"/assets/", &format!("href=\"{prefix}/assets/"))
                .replace(
                    "href=&quot;/assets/",
                    &format!("href=&quot;{prefix}/assets/"),
                )
                .replace("src=\"/dcc-logos/", &format!("src=\"{prefix}/dcc-logos/"))
                .replace(
                    "src=&quot;/dcc-logos/",
                    &format!("src=&quot;{prefix}/dcc-logos/"),
                )
                .replace("href=\"/dcc-logos/", &format!("href=\"{prefix}/dcc-logos/"))
                .replace(
                    "href=\"/manifest.webmanifest\"",
                    &format!("href=\"{prefix}/manifest.webmanifest\""),
                )
                .replace("src=\"/_cuemesh/", &format!("src=\"{prefix}/_cuemesh/"))
                .replace(
                    "src=&quot;/_cuemesh/",
                    &format!("src=&quot;{prefix}/_cuemesh/"),
                );
            rewritten.into_bytes()
        } else {
            body
        }
    } else {
        body
    };

    builder
        .body(Body::from(final_body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
