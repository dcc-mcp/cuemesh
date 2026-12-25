//! Outbound Cloud Relay Connector (`relay.json` + persistent reverse WebSocket supervisor).
//!
//! Allows any local CueMesh workstation behind NAT / home / studio firewall (with zero
//! public IP or port-forwarding) to dial outbound `ws(s)://<relay>/api/v1/relay/tunnel`
//! and serve 4G/5G mobile HTTP, real-time SSE, and Magpie Artifacts via `/r/{node_id}/*`.

use super::types::*;
use crate::AppState;
use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderName, HeaderValue, Method, Request};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex, Notify};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Default)]
struct RelayRuntimeInner {
    connected: bool,
    active_public_base: Option<String>,
    last_connected_at: Option<String>,
    last_latency_ms: Option<i64>,
    last_error: Option<String>,
}

#[derive(Clone, Default)]
pub struct RelayRuntimeState {
    inner: Arc<Mutex<RelayRuntimeInner>>,
    notify: Arc<Notify>,
}

impl RelayRuntimeState {
    pub fn trigger_reconnect(&self) {
        self.notify.notify_waiters();
    }

    pub async fn active_public_base(&self) -> Option<String> {
        let guard = self.inner.lock().await;
        guard.active_public_base.clone().filter(|_| guard.connected)
    }
}

fn relay_config_path(state: &AppState) -> PathBuf {
    crate::personal::workspace_root_for_state(state, "voxy-lead").join("relay.json")
}

fn write_atomic(path: &Path, content: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("mkdir failed: {e}"))?;
    }
    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, content.as_bytes()).map_err(|e| format!("write failed: {e}"))?;
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("rename failed: {e}")
    })
}

pub fn load_relay_config(state: &AppState) -> RelayConfig {
    let path = relay_config_path(state);
    if let Ok(raw) = fs::read_to_string(&path) {
        if let Ok(mut cfg) = serde_json::from_str::<RelayConfig>(&raw) {
            if cfg.relay_url.is_none() {
                cfg.relay_url = std::env::var("CUEMESH_RELAY_URL")
                    .ok()
                    .and_then(|v| normalize_relay_http_url(&v));
            }
            if cfg.relay_token.is_none() {
                cfg.relay_token = std::env::var("CUEMESH_RELAY_TOKEN")
                    .ok()
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty());
            }
            return cfg;
        }
    }

    let env_url = std::env::var("CUEMESH_RELAY_URL")
        .ok()
        .and_then(|v| normalize_relay_http_url(&v));
    let env_token = std::env::var("CUEMESH_RELAY_TOKEN")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());

    RelayConfig {
        enabled: env_url.is_some(),
        relay_url: env_url,
        relay_token: env_token,
        node_id_override: None,
        node_label_override: None,
        tenant_id: std::env::var("CUEMESH_TENANT_ID")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| cuemesh_core::platform::DEFAULT_TENANT_ID.to_string()),
        alias: std::env::var("CUEMESH_NODE_ALIAS")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty()),
        execution_node: std::env::var("CUEMESH_EXECUTION_NODE")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty()),
        tags: Vec::new(),
    }
}

pub fn save_relay_config(state: &AppState, cfg: &RelayConfig) -> Result<(), String> {
    let path = relay_config_path(state);
    let body = serde_json::to_string_pretty(cfg).map_err(|e| e.to_string())?;
    write_atomic(&path, &body)
}

/// Apply configured presentation overrides to a single federation snapshot.
/// Never write relay overrides back into the underlying federation identity.
pub(super) fn node_config(
    state: &AppState,
    cfg: &RelayConfig,
) -> crate::federation::FederationConfig {
    let root = crate::personal::workspace_root(state, "voxy-lead");
    let mut fed = crate::federation::load_or_init_config(&root);
    if let Some(id) = cfg
        .node_id_override
        .as_deref()
        .map(str::trim)
        .filter(|id| valid_relay_node_id(id))
    {
        fed.node_id = id.to_owned();
    }
    if let Some(label) = cfg
        .node_label_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        fed.node_label = label.to_owned();
    }
    fed
}

pub fn resolve_node_identity(
    state: &AppState,
    cfg: &RelayConfig,
) -> (String, String, String, String, String) {
    let fed = node_config(state, cfg);
    (
        fed.node_id,
        fed.node_label,
        fed.agent_uid,
        fed.shared_secret,
        fed.hostname,
    )
}

pub async fn relay_status_snapshot(state: &AppState) -> RelayStatusSnapshot {
    let cfg = load_relay_config(state);
    let (node_id, node_label, agent_uid, _, _) = resolve_node_identity(state, &cfg);
    let normalized_http = cfg.relay_url.as_deref().and_then(normalize_relay_http_url);
    let public_base_url = normalized_http
        .as_ref()
        .filter(|_| cfg.enabled)
        .and_then(|base| public_node_url(base, &cfg.tenant_id, &node_id));
    let public_mobile_url = public_base_url
        .as_ref()
        .map(|base| format!("{base}/?mobile=1"));

    let rt = state.relay_runtime.inner.lock().await;
    let hosted_tunnels = state.relay_hub.list_hosted().await;

    RelayStatusSnapshot {
        enabled: cfg.enabled,
        connected: rt.connected && cfg.enabled,
        relay_url: normalized_http,
        relay_token_configured: cfg
            .relay_token
            .as_ref()
            .is_some_and(|t| !t.trim().is_empty()),
        node_id,
        node_label,
        agent_uid,
        public_base_url,
        public_mobile_url,
        last_connected_at: rt.last_connected_at.clone(),
        last_latency_ms: rt.last_latency_ms,
        last_error: rt.last_error.clone(),
        hosted_tunnels,
    }
}

/// Starts the background outbound Cloud Relay supervisor task.
pub fn start_relay_connector(state: &AppState) -> tokio::task::JoinHandle<()> {
    let state = state.clone();
    tokio::spawn(async move {
        let notify = state.relay_runtime.notify.clone();
        loop {
            let cfg = load_relay_config(&state);
            let relay_http = cfg.relay_url.as_deref().and_then(normalize_relay_http_url);
            let ws_url = relay_http.as_deref().and_then(relay_ws_tunnel_url);

            if !cfg.enabled || ws_url.is_none() {
                {
                    let mut guard = state.relay_runtime.inner.lock().await;
                    guard.connected = false;
                    guard.active_public_base = None;
                }
                tokio::select! {
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                continue;
            }

            let relay_http = relay_http.expect("checked Some");
            let ws_url = ws_url.expect("checked Some");
            let (node_id, node_label, agent_uid, shared_secret, hostname) =
                resolve_node_identity(&state, &cfg);

            match run_single_tunnel_session(
                &state,
                &cfg,
                &ws_url,
                &relay_http,
                &node_id,
                &node_label,
                &agent_uid,
                &shared_secret,
                &hostname,
                cfg.relay_token.as_deref(),
            )
            .await
            {
                Ok(()) => {
                    let mut guard = state.relay_runtime.inner.lock().await;
                    guard.connected = false;
                }
                Err(err) => {
                    let mut guard = state.relay_runtime.inner.lock().await;
                    guard.connected = false;
                    guard.last_error = Some(err);
                }
            }

            tokio::select! {
                _ = notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    })
}

/// Capabilities advertised by the outbound connector in its Relay Hello frame.
///
/// The connector only handles `MeshExecute` through `execute_local_mesh_request`,
/// which rejects non-local execution targets. Even when `execution_node` is
/// configured to an SSH or sandbox target, the connector must advertise `local`
/// so the roster never routes work it cannot execute to this node.
fn advertised_mesh_capabilities(os: &str, configured_target: Option<&str>) -> Vec<String> {
    if let Some(target) = configured_target
        .map(str::trim)
        .filter(|target| !target.is_empty() && *target != "local")
    {
        eprintln!(
            "relay connector: configured execution_node={target} is not supported locally; advertising local only"
        );
    }
    vec![format!("os:{os}"), "execution_node:local".to_string()]
}

#[allow(clippy::too_many_arguments)]
async fn run_single_tunnel_session(
    state: &AppState,
    cfg: &RelayConfig,
    ws_url: &str,
    relay_http: &str,
    node_id: &str,
    node_label: &str,
    agent_uid: &str,
    shared_secret: &str,
    hostname: &str,
    relay_token: Option<&str>,
) -> Result<(), String> {
    let mut req = ws_url
        .into_client_request()
        .map_err(|e| format!("invalid relay WS URL: {e}"))?;

    let tenant_id = if cfg.tenant_id.trim().is_empty() {
        cuemesh_core::platform::DEFAULT_TENANT_ID
    } else {
        cfg.tenant_id.trim()
    };

    let ts = Utc::now().timestamp();
    let mut mac =
        Hmac::<Sha256>::new_from_slice(shared_secret.as_bytes()).map_err(|e| e.to_string())?;
    mac.update(format!("relay-tunnel-v1:{agent_uid}:{node_id}:{ts}").as_bytes());
    let sig_hex = hex::encode(mac.finalize().into_bytes());

    let headers = req.headers_mut();
    if !valid_relay_node_id(tenant_id) {
        return Err("invalid relay tenant".into());
    }
    insert_header(headers, "x-cuemesh-tenant-id", tenant_id);
    insert_header(headers, "x-cuemesh-instance-id", &state.instance_id);
    if let Some(alias) = cfg
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        insert_header(headers, "x-cuemesh-node-alias", alias);
    }
    insert_header(headers, "x-cuemesh-node-id", node_id);
    insert_header(headers, "x-cuemesh-node-label", node_label);
    insert_header(headers, "x-cuemesh-agent-uid", agent_uid);
    insert_header(headers, "x-cuemesh-hostname", hostname);
    insert_header(headers, "x-cuemesh-timestamp", &ts.to_string());
    insert_header(headers, "x-cuemesh-signature", &sig_hex);
    if let Some(tok) = relay_token.map(str::trim).filter(|s| !s.is_empty()) {
        insert_header(headers, "authorization", &format!("Bearer {tok}"));
        insert_header(headers, "x-cuemesh-token", tok);
    }

    let (ws_stream, _) = connect_async(req)
        .await
        .map_err(|e| format!("relay connect failed: {e}"))?;
    let (mut ws_sink, mut ws_rx) = ws_stream.split();

    let runtimes: Vec<String> = state
        .directory
        .agent_views()
        .into_iter()
        .map(|a| a.id)
        .collect();
    // This connector's only MeshExecute handler is `execute_local_mesh_request`,
    // which rejects any non-local execution target. Never advertise an SSH or
    // sandbox target the workstation cannot actually satisfy.
    let capabilities =
        advertised_mesh_capabilities(std::env::consts::OS, cfg.execution_node.as_deref());
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<RelayFrame>();
    let _ = out_tx.send(RelayFrame::Hello {
        node_id: node_id.to_string(),
        node_label: node_label.to_string(),
        agent_uid: agent_uid.to_string(),
        hostname: hostname.to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        tenant_id: tenant_id.to_string(),
        alias: cfg.alias.clone(),
        os: std::env::consts::OS.to_string(),
        tags: cfg.tags.clone(),
        capabilities,
        runtimes,
        live_dcc_sessions: Vec::new(),
    });
    let _ = out_tx.send(RelayFrame::Ping {
        ts_ms: Utc::now().timestamp_millis(),
    });

    {
        let mut guard = state.relay_runtime.inner.lock().await;
        guard.connected = true;
        guard.active_public_base = public_node_url(relay_http, tenant_id, node_id);
        guard.last_connected_at = Some(Utc::now().to_rfc3339());
        guard.last_error = None;
    }

    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    struct AbortAllOnDrop(Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>);
    impl Drop for AbortAllOnDrop {
        fn drop(&mut self) {
            let handles = {
                let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *guard)
            };
            for handle in handles {
                handle.abort();
            }
        }
    }

    let writer = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            let Ok(text) = serde_json::to_string(&frame) else {
                continue;
            };
            if ws_sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });
    let _writer_guard = AbortOnDrop(writer.abort_handle());

    let ping_tx = out_tx.clone();
    let pinger = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(20));
        interval.tick().await;
        loop {
            interval.tick().await;
            if ping_tx
                .send(RelayFrame::Ping {
                    ts_ms: Utc::now().timestamp_millis(),
                })
                .is_err()
            {
                break;
            }
        }
    });
    let _pinger_guard = AbortOnDrop(pinger.abort_handle());

    let request_tasks = Arc::new(std::sync::Mutex::new(Vec::<tokio::task::AbortHandle>::new()));
    let _requests_guard = AbortAllOnDrop(request_tasks.clone());

    let active_streams: Arc<Mutex<HashMap<String, oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let notify = state.relay_runtime.notify.clone();

    loop {
        tokio::select! {
            _ = notify.notified() => {
                // Configuration changed or explicit reconnect requested.
                break;
            }
            msg_opt = ws_rx.next() => {
                let Some(msg_res) = msg_opt else {
                    break;
                };
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        return Err(format!("relay tunnel dropped: {e}"));
                    }
                };
                match msg {
                    Message::Text(text) => {
                        let Ok(frame) = serde_json::from_str::<RelayFrame>(&text) else {
                            continue;
                        };
                        match frame {
                            RelayFrame::HttpRequest {
                                request_id,
                                kind,
                                method,
                                path_and_query,
                                headers,
                                body_base64,
                            } => {
                                let state_clone = state.clone();
                                let reply_tx = out_tx.clone();
                                let streams_map = active_streams.clone();
                                let req_task = tokio::spawn(async move {
                                    dispatch_local_request(
                                        state_clone,
                                        reply_tx,
                                        streams_map,
                                        request_id,
                                        kind,
                                        method,
                                        path_and_query,
                                        headers,
                                        body_base64,
                                    )
                                    .await;
                                });
                                let mut guard =
                                    request_tasks.lock().unwrap_or_else(|e| e.into_inner());
                                guard.retain(|h| !h.is_finished());
                                guard.push(req_task.abort_handle());
                            }
                            RelayFrame::HttpStreamAbort { request_id } => {
                                if let Some(cancel) = active_streams.lock().await.remove(&request_id) {
                                    let _ = cancel.send(());
                                }
                            }
                            RelayFrame::Pong { ts_ms } => {
                                let rtt = (Utc::now().timestamp_millis() - ts_ms).max(0);
                                state.relay_runtime.inner.lock().await.last_latency_ms = Some(rtt);
                            }
                            RelayFrame::Ping { ts_ms } => {
                                let _ = out_tx.send(RelayFrame::Pong { ts_ms });
                            }
                            _ => {}
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

/// Run a hub's mesh dispatch on this workstation.
async fn execute_mesh_request(state: &AppState, body: &[u8]) -> (u16, Vec<u8>) {
    let cfg = load_relay_config(state);
    let (node_id, _, _, _, _) = resolve_node_identity(state, &cfg);
    match serde_json::from_slice::<cuemesh_core::mesh::MeshDispatchRequest>(body) {
        Ok(mesh_req) => {
            let res =
                super::mesh::execute_local_mesh_request(state, &mesh_req, node_id, cfg.alias).await;
            let code = if res.ok {
                200
            } else if res.status == "instance_changed" {
                409
            } else if matches!(
                res.status.as_str(),
                "execution_node_unavailable" | "unsupported_node_contract"
            ) {
                400
            } else {
                500
            };
            (
                code,
                serde_json::to_vec(&res).unwrap_or_else(|_| b"{}".to_vec()),
            )
        }
        Err(err) => (
            400,
            serde_json::to_vec(&serde_json::json!({ "error": err.to_string() }))
                .unwrap_or_else(|_| b"{}".to_vec()),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_local_request(
    state: AppState,
    reply_tx: mpsc::UnboundedSender<RelayFrame>,
    streams_map: Arc<Mutex<HashMap<String, oneshot::Sender<()>>>>,
    request_id: String,
    kind: RelayRequestKind,
    method: String,
    path_and_query: String,
    headers: Vec<(String, String)>,
    body_base64: String,
) {
    let parsed_method = Method::from_bytes(method.as_bytes()).unwrap_or(Method::GET);
    let uri = if path_and_query.starts_with('/') {
        path_and_query
    } else {
        format!("/{path_and_query}")
    };
    let body_bytes = BASE64.decode(body_base64).unwrap_or_default();

    // Only the hub's authenticated mesh dispatch sends this kind, and no header
    // selects it, so a caller of the public proxy cannot reach this branch.
    if kind == RelayRequestKind::MeshExecute {
        let supported = parsed_method == Method::POST && uri == MESH_LOCAL_EXECUTE_PATH;
        let (status, out_bytes) = if supported {
            execute_mesh_request(&state, &body_bytes).await
        } else {
            (400, br#"{"error":"unsupported mesh request"}"#.to_vec())
        };
        let _ = reply_tx.send(RelayFrame::HttpResponse {
            request_id,
            status,
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            body_base64: BASE64.encode(&out_bytes),
        });
        return;
    }

    let mut builder = Request::builder()
        .method(parsed_method)
        .uri(&uri)
        .header(header::HOST, "127.0.0.1");

    for (k, v) in headers {
        if matches!(
            k.to_ascii_lowercase().as_str(),
            "host" | "origin" | "content-length" | "transfer-encoding" | "connection"
        ) {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(hn, hv);
        }
    }

    let Ok(local_req) = builder.body(Body::from(body_bytes)) else {
        let _ = reply_tx.send(RelayFrame::HttpResponse {
            request_id,
            status: 400,
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            body_base64: BASE64.encode(br#"{"error":"invalid relayed request"}"#),
        });
        return;
    };

    // A proxied request acts for a remote caller: it enters over loopback but
    // never inherits a tokenless service's trust in its loopback callers.
    let resp = crate::router(state.relay_ingress())
        .oneshot(local_req)
        .await
        .expect("infallible router");

    let status = resp.status().as_u16();
    let mut is_event_stream = false;
    let mut resp_headers = Vec::new();
    for (name, value) in resp.headers() {
        if let Ok(v) = value.to_str() {
            if name == header::CONTENT_TYPE && v.to_ascii_lowercase().contains("text/event-stream")
            {
                is_event_stream = true;
            }
            resp_headers.push((name.as_str().to_string(), v.to_string()));
        }
    }

    if is_event_stream {
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        streams_map
            .lock()
            .await
            .insert(request_id.clone(), cancel_tx);

        if reply_tx
            .send(RelayFrame::HttpStreamStart {
                request_id: request_id.clone(),
                status,
                headers: resp_headers,
            })
            .is_err()
        {
            streams_map.lock().await.remove(&request_id);
            return;
        }

        let mut data_stream = resp.into_body().into_data_stream();
        loop {
            tokio::select! {
                _ = &mut cancel_rx => {
                    break;
                }
                chunk_opt = data_stream.next() => {
                    match chunk_opt {
                        Some(Ok(bytes)) if !bytes.is_empty() => {
                            if reply_tx
                                .send(RelayFrame::HttpStreamChunk {
                                    request_id: request_id.clone(),
                                    chunk_base64: BASE64.encode(&bytes),
                                })
                                .is_err()
                            {
                                break;
                            }
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    }
                }
            }
        }

        streams_map.lock().await.remove(&request_id);
        let _ = reply_tx.send(RelayFrame::HttpStreamEnd { request_id });
    } else {
        let out_bytes = to_bytes(resp.into_body(), MAX_RELAY_BODY_BYTES)
            .await
            .unwrap_or_default();
        let _ = reply_tx.send(RelayFrame::HttpResponse {
            request_id,
            status,
            headers: resp_headers,
            body_base64: BASE64.encode(&out_bytes),
        });
    }
}

fn insert_header(headers: &mut axum::http::HeaderMap, name: &'static str, value: &str) {
    if let Ok(hv) = HeaderValue::from_str(value) {
        headers.insert(HeaderName::from_static(name), hv);
    }
}

#[cfg(test)]
mod tests {
    use super::advertised_mesh_capabilities;

    #[test]
    fn connector_advertises_only_local_execution_even_with_remote_config() {
        for configured in [
            None,
            Some("local"),
            Some("ssh:lab-linux"),
            Some("sandbox:win-1"),
        ] {
            let caps = advertised_mesh_capabilities("linux", configured);
            assert_eq!(
                caps,
                vec!["os:linux".to_string(), "execution_node:local".to_string()]
            );
            assert!(caps
                .iter()
                .all(|cap| !cap.starts_with("execution_node:ssh:")
                    && !cap.starts_with("execution_node:sandbox:")));
        }
    }
}
