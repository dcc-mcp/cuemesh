//! Protocol frames, persistent configuration, and runtime status types for
//! CueMesh's Monica-style outbound Cloud Relay reverse WebSocket tunnel.

use cuemesh_core::mesh::LiveDccSummary;
use cuemesh_core::platform::DEFAULT_TENANT_ID;
use serde::{Deserialize, Serialize};

fn default_tenant_id() -> String {
    DEFAULT_TENANT_ID.to_string()
}

/// Maximum buffered proxied HTTP body over the reverse WebSocket tunnel (32 MiB).
pub const MAX_RELAY_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Request timeout waiting for the remote workstation response header over the reverse tunnel.
pub const RELAY_REQUEST_TIMEOUT_SECS: u64 = 60;
/// Workstation route that runs a hub's mesh dispatch.
pub const MESH_LOCAL_EXECUTE_PATH: &str = "/api/v1/mesh/local-execute";

/// Marks mesh frames for workstations that predate [`RelayRequestKind`]. A
/// current workstation never reads it.
pub(crate) const LEGACY_MESH_INTERNAL_HEADER: &str = "x-cuemesh-mesh-internal";

/// Headers whose value only a hub may set. A hub drops any copy a caller sends.
const HUB_CONTROLLED_HEADERS: [&str; 3] = [
    "x-cuemesh-relay-origin",
    "x-cuemesh-tenant-id",
    LEGACY_MESH_INTERNAL_HEADER,
];

pub(crate) fn is_hub_controlled_header(name: &str) -> bool {
    HUB_CONTROLLED_HEADERS
        .iter()
        .any(|controlled| name.eq_ignore_ascii_case(controlled))
}

/// How a workstation handles a [`RelayFrame::HttpRequest`].
///
/// A hub sets it from the route that produced the request, never from the
/// request's headers, so a caller of the public `/r/...` proxy cannot choose it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RelayRequestKind {
    /// A request through the public proxy, or from a hub that predates this
    /// field. The workstation authenticates it as a remote caller.
    #[default]
    Proxy,
    /// A mesh dispatch from the hub's authenticated owner API.
    MeshExecute,
}

/// Multiplexed frame exchanged over the outbound reverse WebSocket between a
/// NAT-isolated local workstation (`connector`) and a public Cloud Relay (`hub`).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RelayFrame {
    Hello {
        node_id: String,
        node_label: String,
        agent_uid: String,
        hostname: String,
        version: String,
        #[serde(default = "default_tenant_id")]
        tenant_id: String,
        #[serde(default)]
        alias: Option<String>,
        #[serde(default)]
        os: String,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        capabilities: Vec<String>,
        #[serde(default)]
        runtimes: Vec<String>,
        #[serde(default)]
        live_dcc_sessions: Vec<LiveDccSummary>,
    },
    Heartbeat {
        node_id: String,
        #[serde(default)]
        alias: Option<String>,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        capabilities: Vec<String>,
        #[serde(default)]
        runtimes: Vec<String>,
        #[serde(default)]
        live_dcc_sessions: Vec<LiveDccSummary>,
    },
    HttpRequest {
        request_id: String,
        #[serde(default)]
        kind: RelayRequestKind,
        method: String,
        path_and_query: String,
        headers: Vec<(String, String)>,
        body_base64: String,
    },
    HttpResponse {
        request_id: String,
        status: u16,
        headers: Vec<(String, String)>,
        body_base64: String,
    },
    HttpStreamStart {
        request_id: String,
        status: u16,
        headers: Vec<(String, String)>,
    },
    HttpStreamChunk {
        request_id: String,
        chunk_base64: String,
    },
    HttpStreamEnd {
        request_id: String,
    },
    HttpStreamAbort {
        request_id: String,
    },
    Ping {
        ts_ms: i64,
    },
    Pong {
        ts_ms: i64,
    },
}

/// Persistent workstation configuration for outbound Cloud Relay dialing (`relay.json`).
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct RelayConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub relay_url: Option<String>,
    /// Optional Bearer token for the Cloud Relay (`CUEMESH_TOKEN` on the relay node).
    /// When omitted, authenticates via `cmfed1` sovereign HMAC-SHA256 headers.
    #[serde(default)]
    pub relay_token: Option<String>,
    #[serde(default)]
    pub node_id_override: Option<String>,
    #[serde(default)]
    pub node_label_override: Option<String>,
    /// Multi-account / multi-tenant isolation namespace (defaults to `"default"`).
    #[serde(default = "default_tenant_id")]
    pub tenant_id: String,
    /// Human-friendly short alias for cross-machine dispatch (e.g. `"PC8"`, `"PC3"`).
    #[serde(default)]
    pub alias: Option<String>,
    /// Advertised execution target for this node (`local`, `ssh:<host>`,
    /// `sandbox:<instance>`). Unset on desktop relay peers; remote targets
    /// are declared only by an SSH or sandbox node adapter.
    #[serde(default)]
    pub execution_node: Option<String>,
    /// Optional routing tags (e.g. `["gpu", "blender", "render"]`).
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Patch payload accepted by `PUT /api/v1/relay/config`.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct UpdateRelayConfigRequest {
    pub enabled: Option<bool>,
    pub relay_url: Option<String>,
    pub relay_token: Option<String>,
    pub clear_relay_token: Option<bool>,
    /// Stable per-tenant routing ID. An empty string restores the generated ID.
    pub node_id_override: Option<String>,
    pub node_label_override: Option<String>,
    pub tenant_id: Option<String>,
    pub alias: Option<String>,
    pub execution_node: Option<String>,
    pub tags: Option<Vec<String>>,
}

/// Connected workstation summary hosted by a Cloud Relay instance.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HostedTunnelPeer {
    #[serde(default = "default_tenant_id")]
    pub tenant_id: String,
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub alias: Option<String>,
    pub node_label: String,
    pub agent_uid: String,
    pub hostname: String,
    #[serde(default)]
    pub os: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub runtimes: Vec<String>,
    #[serde(default)]
    pub live_dcc_sessions: Vec<LiveDccSummary>,
    pub connected_at: String,
}

/// Live status returned by `GET /api/v1/relay/status`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RelayStatusSnapshot {
    pub enabled: bool,
    pub connected: bool,
    pub relay_url: Option<String>,
    pub relay_token_configured: bool,
    pub node_id: String,
    pub node_label: String,
    pub agent_uid: String,
    pub public_base_url: Option<String>,
    pub public_mobile_url: Option<String>,
    pub last_connected_at: Option<String>,
    pub last_latency_ms: Option<i64>,
    pub last_error: Option<String>,
    pub hosted_tunnels: Vec<HostedTunnelPeer>,
}

pub fn valid_relay_node_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 80
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// Keep legacy links only for the default namespace.
pub(super) fn public_node_url(base: &str, tenant: &str, node: &str) -> Option<String> {
    let base = base.trim_end_matches('/');
    if !valid_relay_node_id(node) {
        return None;
    }
    match tenant.trim() {
        "" | DEFAULT_TENANT_ID => Some(format!("{base}/r/{node}")),
        id if valid_relay_node_id(id) => Some(format!("{base}/r/t/{id}/{node}")),
        _ => None,
    }
}

pub fn normalize_relay_http_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("wss://") {
        return Some(format!("https://{rest}"));
    }
    if let Some(rest) = trimmed.strip_prefix("ws://") {
        return Some(format!("http://{rest}"));
    }
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        return Some(trimmed.to_string());
    }
    Some(format!("https://{trimmed}"))
}

pub fn relay_ws_tunnel_url(http_base: &str) -> Option<String> {
    let normalized = normalize_relay_http_url(http_base)?;
    if let Some(rest) = normalized.strip_prefix("https://") {
        Some(format!("wss://{rest}/api/v1/relay/tunnel"))
    } else if let Some(rest) = normalized.strip_prefix("http://") {
        Some(format!("ws://{rest}/api/v1/relay/tunnel"))
    } else {
        None
    }
}
