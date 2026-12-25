//! Provider-neutral seams for the Multi-Node Personal Agent Mesh,
//! Bitter-Lesson L0/L1/L2 memory retrieval, E2EE relay envelopes,
//! and multi-platform channel/client adapters.
//!
//! All types and traits in this module carry zero external runtime
//! dependencies so CueMesh's default local-first binary stays minimal
//! while enabling future transports (Direct LAN, Tailscale), E2EE ciphers,
//! and cross-platform IM/device bridges to plug in cleanly.

use crate::platform::{Principal, DEFAULT_TENANT_ID};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use thiserror::Error;

// ---------------------------------------------------------------------------
// 1. Mesh Node Registry, Transport & Cross-Machine Dispatch Seams
// ---------------------------------------------------------------------------

/// Transport path used to reach a peer node in the Personal Agent Mesh.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeTransportKind {
    Local,
    CloudRelay,
    DirectLan,
    Tailscale,
    Custom(String),
}

impl NodeTransportKind {
    /// Whether this transport can reach a separate SSH host or sandbox guest.
    /// Local execution is never a stand-in for an isolated remote workspace.
    pub fn is_remote_execution(&self) -> bool {
        !matches!(self, Self::Local)
    }
}

/// Liveness state of a mesh node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Online,
    Offline,
    Degraded,
}

/// Summary of an active DCC application running on a mesh node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveDccSummary {
    pub app: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

/// Complete descriptor of a workstation or cloud node in a tenant's mesh.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeshNodeDescriptor {
    #[serde(default = "default_tenant")]
    pub tenant_id: String,
    pub node_id: String,
    /// One service lifetime. Offline nodes and older peers have no live ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    /// Human-friendly short alias (e.g. `PC8`, `PC3`, `MacBook`, `local`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    pub node_label: String,
    pub hostname: String,
    pub os: String,
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub runtimes: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub live_dcc_sessions: Vec<LiveDccSummary>,
    #[serde(default)]
    pub transports: Vec<NodeTransportKind>,
    pub status: NodeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<String>,
    #[serde(default)]
    pub is_local: bool,
}

fn default_tenant() -> String {
    DEFAULT_TENANT_ID.to_string()
}

impl MeshNodeDescriptor {
    /// Returns true if `target` matches this node's `node_id`, `alias`, `hostname`, or `node_label`
    /// (case-insensitive for aliases/hostnames, plus `"local"` / `"self"` when `is_local`).
    pub fn matches_target(&self, target: &str) -> bool {
        let q = target.trim();
        if q.is_empty() {
            return false;
        }
        if self.is_local && (q.eq_ignore_ascii_case("local") || q.eq_ignore_ascii_case("self")) {
            return true;
        }
        if self.node_id == q || self.node_id.eq_ignore_ascii_case(q) {
            return true;
        }
        if self
            .alias
            .as_deref()
            .is_some_and(|a| a.eq_ignore_ascii_case(q))
        {
            return true;
        }
        if self.hostname.eq_ignore_ascii_case(q) || self.node_label.eq_ignore_ascii_case(q) {
            return true;
        }
        self.tags.iter().any(|t| t.eq_ignore_ascii_case(q))
    }
}

/// How a dispatched mesh task should be executed on the target node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MeshDispatchMode {
    /// Delegate a semantic goal to the target node's Personal Agent runtime.
    #[default]
    Agent,
    /// Invoke a specific MCP tool on the target node.
    McpTool,
    /// Invoke a DCC-MCP action on the target node's live DCC gateway.
    DccAction,
}

/// Request to execute a task on a specific node in the mesh (`PC8`, `PC3`, `local`, etc.).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshDispatchRequest {
    /// Node ID, friendly alias (`PC8`), hostname, or `"local"`.
    pub target_node: String,
    /// Reject a restarted, replaced or unidentifiable service before enqueue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_instance_id: Option<String>,
    /// Personal Agent ID on the target node (defaults to `"default"` / caller's personal agent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Natural-language goal or prompt (for `Agent` mode) or human summary (for `McpTool`/`DccAction`).
    pub goal: String,
    #[serde(default)]
    pub mode: MeshDispatchMode,
    /// Optional tool name when `mode` is `McpTool` or `DccAction`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// Optional structured arguments for `McpTool` or `DccAction`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
    /// Whether to wait for the remote node to enqueue/complete or return immediately.
    #[serde(default = "default_true")]
    pub wait_for_ack: bool,
    /// Optional idempotency key for safe retries across flaky WAN/4G links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Execution node advertised by the selected host (`local`, `ssh:<host>`,
    /// `sandbox:<instance>`). Pin a run to this node rather than inferring it
    /// from the desktop's PATH or local checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_node: Option<String>,
    /// Versioned remote runtime required by the selected execution node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_version: Option<String>,
    /// Task-owned remote workspace path. Never substituted with a local path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// Exact DCC gateway or instance bound to the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dcc_instance_id: Option<String>,
    /// Scope for loopback forwarding of remote MCP services; must retain auth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_endpoint: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Outcome of dispatching a task to a mesh node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshDispatchResult {
    pub ok: bool,
    pub resolved_node_id: String,
    /// The service that handled admission. A queued task can run later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_alias: Option<String>,
    pub transport: NodeTransportKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Exact execution target enforced for this dispatch, if one was pinned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_node: Option<String>,
    /// Capability of the selected node (`headless`, `interactive_desktop`,
    /// `unavailable`, or `unsupported`). Never inferred from the host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop_capability: Option<String>,
    /// Whether the run stayed on the pinned node instead of falling back locally.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_fallback: Option<bool>,
}

/// Parallel fan-out batch request (e.g. dispatch to PC8, PC3, and local in one call).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshBatchDispatchRequest {
    pub tasks: Vec<MeshDispatchRequest>,
}

/// Aggregated results of a parallel batch dispatch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshBatchDispatchResult {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub results: Vec<MeshDispatchResult>,
}

#[derive(Debug, Error)]
pub enum MeshError {
    #[error("mesh node not found or offline: {0}")]
    NodeNotFound(String),
    #[error("mesh transport unavailable ({transport}): {message}")]
    TransportUnavailable { transport: String, message: String },
    #[error("mesh policy denied dispatch to {node}: {reason}")]
    PolicyDenied { node: String, reason: String },
    #[error("mesh encryption error: {0}")]
    Cipher(String),
    #[error("mesh dispatch failed: {0}")]
    Dispatch(String),
}

/// Pluggable transport seam for reaching peer mesh nodes (Cloud Relay, Direct LAN, Tailscale, etc.).
#[async_trait]
pub trait MeshTransport: Send + Sync {
    fn transport_kind(&self) -> NodeTransportKind;

    async fn list_nodes(&self, principal: &Principal)
        -> Result<Vec<MeshNodeDescriptor>, MeshError>;

    async fn dispatch(
        &self,
        principal: &Principal,
        node: &MeshNodeDescriptor,
        request: &MeshDispatchRequest,
    ) -> Result<MeshDispatchResult, MeshError>;
}

/// Future seam for direct LAN mDNS / Tailscale / WireGuard peer-to-peer transport.
#[derive(Debug, Clone)]
pub struct StubDirectPeerTransport {
    kind: NodeTransportKind,
}

impl StubDirectPeerTransport {
    pub fn direct_lan() -> Self {
        Self {
            kind: NodeTransportKind::DirectLan,
        }
    }

    pub fn tailscale() -> Self {
        Self {
            kind: NodeTransportKind::Tailscale,
        }
    }
}

#[async_trait]
impl MeshTransport for StubDirectPeerTransport {
    fn transport_kind(&self) -> NodeTransportKind {
        self.kind.clone()
    }

    async fn list_nodes(
        &self,
        _principal: &Principal,
    ) -> Result<Vec<MeshNodeDescriptor>, MeshError> {
        Ok(Vec::new())
    }

    async fn dispatch(
        &self,
        _principal: &Principal,
        node: &MeshNodeDescriptor,
        _request: &MeshDispatchRequest,
    ) -> Result<MeshDispatchResult, MeshError> {
        Err(MeshError::TransportUnavailable {
            transport: format!("{:?}", self.kind),
            message: format!(
                "direct peer transport for {} is not enabled; fall back to CloudRelay",
                node.node_id
            ),
        })
    }
}

// ---------------------------------------------------------------------------
// 2. Bitter-Lesson Memory Hierarchy & Event Log Watermark Seams
// ---------------------------------------------------------------------------

/// Memory tier in the CPU-cache-inspired hierarchy over the immutable event log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryTier {
    /// Zero-hop hot cache (`IDENTITY.md`, `SOUL.md`, bounded `MEMORY.md` with provenance).
    L0HotCache,
    /// One-hop high-scent index (local SQLite FTS5 / PG tsvector, compact episode directory).
    L1Index,
    /// Lossless append-only source of truth (`sessions`, `messages`, `events`, `runs`).
    L2EventLog,
}

/// Ranked full-text search hit returned by closed-loop `memory_search`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemorySearchHit {
    pub message_id: String,
    pub session_id: String,
    pub seq: i64,
    pub role: String,
    pub snippet: String,
    pub created_at: String,
    pub score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_node_id: Option<String>,
}

/// Verbatim message window returned by closed-loop `memory_read`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryReadWindow {
    pub session_id: String,
    pub from_seq: i64,
    pub to_seq: i64,
    pub total_returned: usize,
    pub messages: Vec<Value>,
}

/// Per-origin-node watermark vector clock for conflict-free L2 event log replication.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventLogWatermark {
    /// Maps `origin_node_id` -> highest observed `origin_seq` (or monotonic cursor).
    #[serde(default)]
    pub nodes: BTreeMap<String, i64>,
}

impl EventLogWatermark {
    pub fn observe(&mut self, origin_node_id: &str, seq: i64) {
        if origin_node_id.trim().is_empty() || seq <= 0 {
            return;
        }
        let entry = self.nodes.entry(origin_node_id.to_string()).or_insert(0);
        if seq > *entry {
            *entry = seq;
        }
    }

    pub fn seq_for(&self, origin_node_id: &str) -> i64 {
        self.nodes.get(origin_node_id).copied().unwrap_or(0)
    }

    /// Pointwise maximum merge (join-semilattice, commutative, associative, idempotent).
    pub fn merge(&mut self, other: &Self) {
        for (node_id, seq) in &other.nodes {
            self.observe(node_id, *seq);
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Zero-Knowledge / End-to-End Encrypted Relay Envelope Seam
// ---------------------------------------------------------------------------

/// Wire envelope carried over an untrusted Cloud Relay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptedEnvelope {
    pub scheme: String,
    pub key_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce_base64: Option<String>,
    pub payload: Vec<u8>,
}

/// Pluggable encryption seam for zero-knowledge Cloud Relay transport and sync.
pub trait EnvelopeCipher: Send + Sync {
    fn scheme(&self) -> &'static str;

    fn seal(&self, key_id: &str, plaintext: &[u8]) -> Result<EncryptedEnvelope, MeshError>;

    fn open(&self, envelope: &EncryptedEnvelope) -> Result<Vec<u8>, MeshError>;
}

/// Default pass-through cipher for local/TLS-trusted deployments.
#[derive(Debug, Clone, Default)]
pub struct PlaintextEnvelopeCipher;

impl EnvelopeCipher for PlaintextEnvelopeCipher {
    fn scheme(&self) -> &'static str {
        "plaintext-v1"
    }

    fn seal(&self, key_id: &str, plaintext: &[u8]) -> Result<EncryptedEnvelope, MeshError> {
        Ok(EncryptedEnvelope {
            scheme: self.scheme().to_string(),
            key_id: key_id.to_string(),
            nonce_base64: None,
            payload: plaintext.to_vec(),
        })
    }

    fn open(&self, envelope: &EncryptedEnvelope) -> Result<Vec<u8>, MeshError> {
        if envelope.scheme != self.scheme() {
            return Err(MeshError::Cipher(format!(
                "unsupported envelope scheme '{}', expected '{}'",
                envelope.scheme,
                self.scheme()
            )));
        }
        Ok(envelope.payload.clone())
    }
}

/// Stub seam for future X25519 + AES-256-GCM / ChaCha20-Poly1305 end-to-end encryption.
#[derive(Debug, Clone)]
pub struct UnconfiguredE2eeCipher {
    pub scheme_name: String,
}

impl Default for UnconfiguredE2eeCipher {
    fn default() -> Self {
        Self {
            scheme_name: "x25519-chacha20poly1305-v1".to_string(),
        }
    }
}

impl EnvelopeCipher for UnconfiguredE2eeCipher {
    fn scheme(&self) -> &'static str {
        "x25519-chacha20poly1305-v1"
    }

    fn seal(&self, _key_id: &str, _plaintext: &[u8]) -> Result<EncryptedEnvelope, MeshError> {
        Err(MeshError::Cipher(format!(
            "E2EE cipher '{}' requires key provisioning before sealing envelopes",
            self.scheme_name
        )))
    }

    fn open(&self, _envelope: &EncryptedEnvelope) -> Result<Vec<u8>, MeshError> {
        Err(MeshError::Cipher(format!(
            "E2EE cipher '{}' requires key provisioning before opening envelopes",
            self.scheme_name
        )))
    }
}

// ---------------------------------------------------------------------------
// 4. Multi-Platform Client & IM Channel Adapter Seam
// ---------------------------------------------------------------------------

/// Platforms that can talk to a user's Personal Agent Mesh.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlatformKind {
    Desktop,
    Web,
    Mobile,
    DccPanel,
    WeCom,
    WeChat,
    Feishu,
    Slack,
    Discord,
    Telegram,
    Custom(String),
}

/// Declared capabilities of a platform channel adapter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlatformCapabilities {
    pub streaming_replies: bool,
    pub rich_cards: bool,
    pub file_attachments: bool,
    pub approval_buttons: bool,
    pub voice_notes: bool,
    pub proactive_push: bool,
}

/// Normalized inbound message from any client or IM platform.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundPlatformMessage {
    pub platform: PlatformKind,
    pub platform_event_id: String,
    pub tenant_id: String,
    pub conversation_id: String,
    pub sender_id: String,
    pub text: String,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

/// Normalized outbound message sent back to a client or IM platform.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundPlatformMessage {
    pub platform: PlatformKind,
    pub conversation_id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_event_id: Option<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

/// Pluggable seam for multi-platform IM and device integrations (Slack, Discord, Telegram, Feishu, WeCom, etc.).
#[async_trait]
pub trait PlatformChannelAdapter: Send + Sync {
    fn platform(&self) -> PlatformKind;

    fn capabilities(&self) -> PlatformCapabilities;

    async fn send(&self, message: &OutboundPlatformMessage) -> Result<Value, MeshError>;
}

/// Registry holding configured multi-platform channel adapters.
#[derive(Default, Clone)]
pub struct PlatformAdapterRegistry {
    adapters: BTreeMap<PlatformKind, Arc<dyn PlatformChannelAdapter>>,
}

impl PlatformAdapterRegistry {
    pub fn register(&mut self, adapter: Arc<dyn PlatformChannelAdapter>) {
        self.adapters.insert(adapter.platform(), adapter);
    }

    pub fn get(&self, platform: &PlatformKind) -> Option<Arc<dyn PlatformChannelAdapter>> {
        self.adapters.get(platform).cloned()
    }

    pub fn list_platforms(&self) -> Vec<(PlatformKind, PlatformCapabilities)> {
        self.adapters
            .iter()
            .map(|(k, v)| (k.clone(), v.capabilities()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockSlackAdapter;

    #[async_trait]
    impl PlatformChannelAdapter for MockSlackAdapter {
        fn platform(&self) -> PlatformKind {
            PlatformKind::Slack
        }

        fn capabilities(&self) -> PlatformCapabilities {
            PlatformCapabilities {
                streaming_replies: true,
                rich_cards: true,
                file_attachments: true,
                approval_buttons: true,
                voice_notes: false,
                proactive_push: true,
            }
        }

        async fn send(&self, message: &OutboundPlatformMessage) -> Result<Value, MeshError> {
            Ok(serde_json::json!({
                "ok": true,
                "platform": "slack",
                "conversation_id": message.conversation_id,
            }))
        }
    }

    #[test]
    fn mesh_node_matches_alias_hostname_and_local() {
        let pc8 = MeshNodeDescriptor {
            instance_id: None,
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            node_id: "node_pc8_abc".to_string(),
            alias: Some("PC8".to_string()),
            node_label: "Workstation PC8 (windows)".to_string(),
            hostname: "STUDIO-PC8".to_string(),
            os: "windows".to_string(),
            arch: "x86_64".to_string(),
            tags: vec!["gpu".to_string(), "render".to_string()],
            runtimes: vec!["claude".to_string()],
            capabilities: vec!["dcc:maya".to_string()],
            live_dcc_sessions: vec![],
            transports: vec![NodeTransportKind::CloudRelay],
            status: NodeStatus::Online,
            latency_ms: Some(18),
            last_seen_at: None,
            is_local: false,
        };
        assert!(pc8.matches_target("pc8"));
        assert!(pc8.matches_target("PC8"));
        assert!(pc8.matches_target("node_pc8_abc"));
        assert!(pc8.matches_target("studio-pc8"));
        assert!(pc8.matches_target("render"));
        assert!(!pc8.matches_target("local"));
        assert!(!pc8.matches_target("PC3"));
    }

    #[test]
    fn event_log_watermark_merge_is_monotonic_join_semilattice() {
        let mut a = EventLogWatermark::default();
        a.observe("node_pc8", 12);
        a.observe("node_pc3", 5);

        let mut b = EventLogWatermark::default();
        b.observe("node_pc8", 9);
        b.observe("node_pc3", 18);
        b.observe("node_local", 4);

        a.merge(&b);
        assert_eq!(a.seq_for("node_pc8"), 12);
        assert_eq!(a.seq_for("node_pc3"), 18);
        assert_eq!(a.seq_for("node_local"), 4);
    }

    #[test]
    fn plaintext_cipher_roundtrip_and_e2ee_stub_rejects_unprovisioned() {
        let plain = PlaintextEnvelopeCipher;
        let env = plain.seal("k1", b"hello mesh").unwrap();
        assert_eq!(plain.open(&env).unwrap(), b"hello mesh");

        let e2ee = UnconfiguredE2eeCipher::default();
        assert!(e2ee.seal("k1", b"secret").is_err());
    }

    #[tokio::test]
    async fn platform_registry_registers_and_dispatches_adapters() {
        let mut reg = PlatformAdapterRegistry::default();
        reg.register(Arc::new(MockSlackAdapter));
        let listed = reg.list_platforms();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0, PlatformKind::Slack);
        assert!(listed[0].1.approval_buttons);

        let adapter = reg.get(&PlatformKind::Slack).unwrap();
        let resp = adapter
            .send(&OutboundPlatformMessage {
                platform: PlatformKind::Slack,
                conversation_id: "C123".to_string(),
                text: "Render finished on PC8".to_string(),
                reply_to_event_id: None,
                metadata: BTreeMap::new(),
            })
            .await
            .unwrap();
        assert_eq!(resp["ok"], true);
    }
}
