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
struct ActiveTunnel {
    meta: HostedTunnelPeer,
    tx: mpsc::UnboundedSender<RelayFrame>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<PendingRelayReply>>>>,
}

#[derive(Clone, Default)]
pub struct RelayHub {
    tunnels: Arc<Mutex<HashMap<String, ActiveTunnel>>>,
}

impl RelayHub {
    pub async fn list_hosted(&self) -> Vec<HostedTunnelPeer> {
        let guard = self.tunnels.lock().await;
        let mut list: Vec<HostedTunnelPeer> = guard.values().map(|t| t.meta.clone()).collect();
        list.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        list
    }

    async fn register(&self, tunnel: ActiveTunnel) {
        let mut guard = self.tunnels.lock().await;
        guard.insert(tunnel.meta.node_id.clone(), tunnel);
    }

    async fn unregister(&self, node_id: &str, expected_connected_at: &str) {
        let mut guard = self.tunnels.lock().await;
        if guard
            .get(node_id)
            .is_some_and(|cur| cur.meta.connected_at == expected_connected_at)
        {
            guard.remove(node_id);
        }
    }

    async fn get(&self, node_id: &str) -> Option<ActiveTunnel> {
        self.tunnels.lock().await.get(node_id).cloned()
    }
}

/// Verify outbound workstation tunnel handshake:
/// 1. Matches `state.token` via `Authorization: Bearer <token>` or `x-cuemesh-token`, OR
/// 2. Matches local `federation.json` `shared_secret` via `cmfed1` HMAC-SHA256 headers
///    (`x-cuemesh-node-id`, `x-cuemesh-agent-uid`, `x-cuemesh-timestamp`, `x-cuemesh-signature`), OR
/// 3. Unauthenticated dev relay without `state.token`.
fn verify_tunnel_handshake(state: &AppState, headers: &HeaderMap) -> Result<String, StatusCode> {
    let node_id = headers
        .get("x-cuemesh-node-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|id| valid_relay_node_id(id))
        .ok_or(StatusCode::BAD_REQUEST)?
        .to_string();

    if crate::has_api_token(state, headers) {
        return Ok(node_id);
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
                            return Ok(node_id);
                        }
                    }
                }
            }
        }
    }

    if state.token.is_none() {
        return Ok(node_id);
    }

    Err(StatusCode::UNAUTHORIZED)
}

/// `GET /api/v1/relay/tunnel`
/// Upgrades an authenticated workstation outbound dial into a persistent reverse WebSocket tunnel.
pub async fn accept_tunnel_upgrade(
    State(state): State<AppState>,
    mut request: Request<Body>,
) -> Response<Body> {
    let node_id = match verify_tunnel_handshake(&state, request.headers()) {
        Ok(id) => id,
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
                node_id: node_id.clone(),
                node_label,
                agent_uid,
                hostname,
                connected_at: connected_at.clone(),
            },
            tx: tx.clone(),
            pending: pending.clone(),
        };
        hub.register(active).await;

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
        hub.unregister(&node_id, &connected_at).await;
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
    if request.uri().path().ends_with('/') {
        return forward_to_workstation(state, node_id, "/".to_string(), request).await;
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
    let clean_sub = format!("/{}", rest.trim_start_matches('/'));
    forward_to_workstation(state, node_id, clean_sub, request).await
}

async fn forward_to_workstation(
    state: AppState,
    node_id: String,
    subpath: String,
    request: Request<Body>,
) -> Response<Body> {
    let Some(tunnel) = state.relay_hub.get(&node_id).await else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "error": "workstation_offline",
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
    let prefix = format!("/r/{node_id}");
    let relay_origin = format!("{scheme}://{relay_host}{prefix}");

    let mut forwarded_headers = Vec::new();
    for (name, val) in request.headers() {
        let key = name.as_str();
        if matches!(
            key,
            "host"
                | "origin"
                | "connection"
                | "upgrade"
                | "content-length"
                | "transfer-encoding"
                | "x-cuemesh-relay-origin"
        ) {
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
