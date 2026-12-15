//! Pluggable platform boundaries for Local-First and Enterprise Cloud deployments.
//!
//! These traits keep the default local DCC runtime zero-dependency while allowing
//! cloud/enterprise deployments to plug in OSS/S3 object storage, OIDC/SSO auth,
//! centralized audit sinks, and declarative DCC host capability profiles.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use thiserror::Error;

pub const DEFAULT_TENANT_ID: &str = "default";
pub const DEFAULT_WORKSPACE_ID: &str = "default";
pub const LOCAL_OWNER_SUBJECT: &str = "local-owner";

/// Errors produced by pluggable blob/object storage backends.
#[derive(Debug, Error)]
pub enum BlobError {
    #[error("invalid blob key: {0}")]
    InvalidKey(String),
    #[error("blob not found: {0}")]
    NotFound(String),
    #[error("blob storage I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("blob storage backend error: {0}")]
    Backend(String),
}

/// Metadata stored in relational databases instead of raw binary payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobMeta {
    pub key: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub content_type: String,
    pub backend: String,
}

/// Reference returned after writing an object to a [`BlobStore`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub meta: BlobMeta,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub presigned_url: Option<String>,
}

/// Backend-neutral object storage seam (LocalFS by default; S3/OSS/COS/MinIO in cloud).
#[async_trait]
pub trait BlobStore: Send + Sync {
    fn backend_name(&self) -> &'static str;

    async fn put(
        &self,
        namespace: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<BlobRef, BlobError>;

    async fn get(&self, key: &str) -> Result<Vec<u8>, BlobError>;

    async fn delete(&self, key: &str) -> Result<bool, BlobError>;

    async fn exists(&self, key: &str) -> Result<bool, BlobError>;
}

/// Content-addressed local filesystem [`BlobStore`] under `<root>/<namespace>/<sha256>`.
#[derive(Debug, Clone)]
pub struct LocalFsBlobStore {
    root: PathBuf,
}

impl LocalFsBlobStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn validate_segment(segment: &str) -> Result<(), BlobError> {
        if segment.is_empty()
            || segment.len() > 128
            || !segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || segment == "."
            || segment == ".."
        {
            return Err(BlobError::InvalidKey(segment.to_string()));
        }
        Ok(())
    }

    fn resolve_key(&self, key: &str) -> Result<PathBuf, BlobError> {
        let mut parts = key.split('/');
        let namespace = parts
            .next()
            .ok_or_else(|| BlobError::InvalidKey(key.to_string()))?;
        let digest = parts
            .next()
            .ok_or_else(|| BlobError::InvalidKey(key.to_string()))?;
        if parts.next().is_some() {
            return Err(BlobError::InvalidKey(key.to_string()));
        }
        Self::validate_segment(namespace)?;
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(BlobError::InvalidKey(key.to_string()));
        }
        Ok(self.root.join(namespace).join(digest))
    }
}

#[async_trait]
impl BlobStore for LocalFsBlobStore {
    fn backend_name(&self) -> &'static str {
        "localfs"
    }

    async fn put(
        &self,
        namespace: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<BlobRef, BlobError> {
        Self::validate_segment(namespace)?;
        let digest = hex::encode(Sha256::digest(bytes));
        let key = format!("{namespace}/{digest}");
        let path = self.resolve_key(&key)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if !path.exists() {
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, bytes)?;
            std::fs::rename(&tmp, &path)?;
        }
        Ok(BlobRef {
            meta: BlobMeta {
                key,
                sha256: digest,
                size_bytes: bytes.len() as u64,
                content_type: content_type.to_string(),
                backend: self.backend_name().to_string(),
            },
            presigned_url: None,
        })
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>, BlobError> {
        let path = self.resolve_key(key)?;
        match std::fs::read(&path) {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Err(BlobError::NotFound(key.to_string()))
            }
            Err(err) => Err(BlobError::Io(err)),
        }
    }

    async fn delete(&self, key: &str) -> Result<bool, BlobError> {
        let path = self.resolve_key(key)?;
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(BlobError::Io(err)),
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, BlobError> {
        let path = self.resolve_key(key)?;
        Ok(path.is_file())
    }
}

/// How the caller authenticated to CueMesh.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMethod {
    Loopback,
    StaticToken,
    DeviceGrant,
    OidcJwt,
    ExternalGateway,
}

/// Unified caller identity injected across local and multi-tenant enterprise routes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    pub subject_id: String,
    pub tenant_id: String,
    pub workspace_id: String,
    pub roles: Vec<String>,
    pub scopes: Vec<String>,
    pub auth_method: AuthMethod,
}

impl Principal {
    pub fn local_owner() -> Self {
        Self {
            subject_id: LOCAL_OWNER_SUBJECT.to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            workspace_id: DEFAULT_WORKSPACE_ID.to_string(),
            roles: vec!["owner".to_string()],
            scopes: vec!["*".to_string()],
            auth_method: AuthMethod::Loopback,
        }
    }

    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r == role || r == "owner")
    }
}

/// Request metadata passed to an [`AuthProvider`].
#[derive(Debug, Clone, Default)]
pub struct AuthContext {
    pub bearer_token: Option<String>,
    pub api_token: Option<String>,
    pub is_loopback: bool,
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("unauthorized")]
    Unauthorized,
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("auth provider error: {0}")]
    Provider(String),
}

/// Pluggable authentication seam (loopback/static token locally; OIDC/SSO in cloud).
#[async_trait]
pub trait AuthProvider: Send + Sync {
    fn provider_name(&self) -> &'static str;

    async fn authenticate(&self, ctx: &AuthContext) -> Result<Principal, AuthError>;
}

/// Default local-first authenticator: allows loopback callers as `local-owner` with zero setup.
#[derive(Debug, Clone, Default)]
pub struct LoopbackOwnerAuth;

#[async_trait]
impl AuthProvider for LoopbackOwnerAuth {
    fn provider_name(&self) -> &'static str {
        "loopback-owner"
    }

    async fn authenticate(&self, ctx: &AuthContext) -> Result<Principal, AuthError> {
        if ctx.is_loopback {
            Ok(Principal::local_owner())
        } else {
            Err(AuthError::Unauthorized)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutcome {
    Allowed,
    Denied,
    Failed,
}

/// Structured audit record for sensitive actions (runs, approvals, DCC plans, grants).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub timestamp: DateTime<Utc>,
    pub request_id: Option<String>,
    pub principal_id: String,
    pub tenant_id: String,
    pub workspace_id: String,
    pub action: String,
    pub resource: String,
    pub outcome: AuditOutcome,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
}

/// Pluggable audit log destination (no-op or local JSONL locally; SIEM/SLS/OTel in cloud).
#[async_trait]
pub trait AuditSink: Send + Sync {
    async fn record(&self, event: AuditEvent);
}

#[derive(Debug, Clone, Default)]
pub struct NoopAuditSink;

#[async_trait]
impl AuditSink for NoopAuditSink {
    async fn record(&self, _event: AuditEvent) {}
}

/// Bounded in-memory ring-buffer [`AuditSink`] (optionally teeing to a local JSONL file)
/// so Desktop, CLI, and MCP clients can inspect live audit history without external infra.
#[derive(Clone)]
pub struct MemoryAuditSink {
    events: Arc<RwLock<VecDeque<AuditEvent>>>,
    max_events: usize,
    jsonl_path: Option<PathBuf>,
}

impl MemoryAuditSink {
    pub fn new(max_events: usize, jsonl_path: Option<PathBuf>) -> Self {
        Self {
            events: Arc::new(RwLock::new(VecDeque::with_capacity(max_events.min(256)))),
            max_events: max_events.max(1),
            jsonl_path,
        }
    }

    pub fn recent_for_tenant(&self, tenant: &str, limit: usize) -> Vec<AuditEvent> {
        let Ok(guard) = self.events.read() else {
            return Vec::new();
        };
        guard
            .iter()
            .rev()
            .filter(|event| event.tenant_id == tenant)
            .take(limit)
            .cloned()
            .collect()
    }
}

#[async_trait]
impl AuditSink for MemoryAuditSink {
    async fn record(&self, event: AuditEvent) {
        if let Some(path) = &self.jsonl_path {
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(line) = serde_json::to_string(&event) {
                use std::io::Write;
                if let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                {
                    let _ = writeln!(file, "{line}");
                }
            }
        }
        if let Ok(mut guard) = self.events.write() {
            if guard.len() >= self.max_events {
                guard.pop_front();
            }
            guard.push_back(event);
        }
    }
}

/// Declarative registry of [`DccCapabilityProfile`] entries across creative DCC hosts.
#[derive(Debug, Clone, Default)]
pub struct DccCapabilityRegistry {
    profiles: BTreeMap<String, DccCapabilityProfile>,
}

impl DccCapabilityRegistry {
    pub fn with_builtins() -> Self {
        let mut registry = Self::default();
        for profile in builtin_dcc_profiles() {
            registry.register(profile);
        }
        registry
    }

    pub fn register(&mut self, profile: DccCapabilityProfile) {
        self.profiles
            .insert(profile.app.to_ascii_lowercase(), profile);
    }

    pub fn get(&self, app: &str) -> Option<&DccCapabilityProfile> {
        self.profiles.get(&app.to_ascii_lowercase())
    }

    pub fn all(&self) -> Vec<&DccCapabilityProfile> {
        self.profiles.values().collect()
    }

    pub fn supports_app(&self, app: &str) -> bool {
        self.get(app).is_some()
    }
}

/// Built-in declarative DCC capability profiles aligned with `studio/inventory.rs` and DCC-MCP adapters.
pub fn builtin_dcc_profiles() -> Vec<DccCapabilityProfile> {
    let binding = |skill: &str, tool: &str| DccToolBinding {
        skill: skill.into(),
        tool: tool.into(),
    };
    vec![
        DccCapabilityProfile {
            app: "maya".into(),
            scene_list: Some(binding("maya-scene", "maya_scene__list_objects")),
            viewport_capture: Some(binding(
                "maya-render",
                "maya_render__capture_viewport_frame",
            )),
            actions: BTreeMap::from([
                (
                    "create_sphere".into(),
                    binding("maya-primitives", "maya_primitives__create_sphere"),
                ),
                (
                    "create_cube".into(),
                    binding("maya-primitives", "maya_primitives__create_cube"),
                ),
                (
                    "create_cylinder".into(),
                    binding("maya-primitives", "maya_primitives__create_cylinder"),
                ),
                (
                    "set_transform".into(),
                    binding("maya-primitives", "maya_primitives__set_transform"),
                ),
            ]),
        },
        DccCapabilityProfile {
            app: "blender".into(),
            scene_list: Some(binding("blender-scene", "blender_scene__list_objects")),
            viewport_capture: Some(binding(
                "blender-render",
                "blender_render__capture_viewport_frame",
            )),
            actions: BTreeMap::from([
                (
                    "create".into(),
                    binding("blender-objects", "blender_objects__create_object"),
                ),
                (
                    "move".into(),
                    binding("blender-objects", "blender_objects__move_object"),
                ),
                (
                    "delete".into(),
                    binding("blender-objects", "blender_objects__delete_object"),
                ),
            ]),
        },
        DccCapabilityProfile {
            app: "houdini".into(),
            scene_list: Some(binding("houdini-scene", "houdini_scene__list_obj_nodes")),
            viewport_capture: Some(binding(
                "houdini-render",
                "houdini_render__capture_viewport_frame",
            )),
            actions: BTreeMap::new(),
        },
        DccCapabilityProfile {
            app: "3dsmax".into(),
            scene_list: Some(binding("3dsmax-scene", "3dsmax_scene__list_scene_nodes")),
            viewport_capture: Some(binding(
                "3dsmax-render",
                "3dsmax_render__capture_viewport_frame",
            )),
            actions: BTreeMap::new(),
        },
        DccCapabilityProfile {
            app: "unreal".into(),
            scene_list: Some(binding("unreal-actors", "unreal_actors__list_actors")),
            viewport_capture: Some(binding(
                "unreal-render",
                "unreal_render__capture_viewport_frame",
            )),
            actions: BTreeMap::new(),
        },
        DccCapabilityProfile {
            app: "photoshop".into(),
            scene_list: Some(binding("photoshop-layers", "photoshop_layers__list_layers")),
            viewport_capture: Some(binding(
                "photoshop-document",
                "photoshop_document__export_preview",
            )),
            actions: BTreeMap::new(),
        },
        DccCapabilityProfile {
            app: "nuke".into(),
            scene_list: Some(binding("nuke-nodes", "nuke_nodes__list_nodes")),
            viewport_capture: Some(binding("nuke-viewer", "nuke_viewer__capture_frame")),
            actions: BTreeMap::new(),
        },
    ]
}

/// Tool mapping for a specific capability inside a DCC host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DccToolBinding {
    pub skill: String,
    pub tool: String,
}

/// Declarative DCC capability profile allowing any DCC host to plug into Studio features
/// without hardcoding host enums in `cuemesh-server`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DccCapabilityProfile {
    pub app: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene_list: Option<DccToolBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub viewport_capture: Option<DccToolBinding>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub actions: BTreeMap<String, DccToolBinding>,
}

impl DccCapabilityProfile {
    pub fn supports_scene_inspection(&self) -> bool {
        self.scene_list.is_some()
    }

    pub fn supports_viewport_preview(&self) -> bool {
        self.viewport_capture.is_some()
    }
}

pub const POLICY_SCHEMA_V1: &str = "cuemesh.policy.v1";
pub const ENV_CUEMESH_POLICY_ENFORCEMENT: &str = "CUEMESH_POLICY_ENFORCEMENT";
pub const ENV_DCC_MCP_POLICY_ENFORCEMENT: &str = "DCC_MCP_POLICY_ENFORCEMENT";

/// Global policy enforcement mode. Defaults to [`PolicyEnforcementMode::Enforce`] (enabled).
/// Can be overridden via config or environment variables (`CUEMESH_POLICY_ENFORCEMENT` /
/// `DCC_MCP_POLICY_ENFORCEMENT`) for enterprise gateways or trusted local environments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyEnforcementMode {
    #[default]
    Enforce,
    AuditOnly,
    Disabled,
}

impl PolicyEnforcementMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "enforce" | "on" | "true" | "1" => Some(Self::Enforce),
            "audit_only" | "audit" | "permissive" => Some(Self::AuditOnly),
            "disabled" | "off" | "false" | "0" => Some(Self::Disabled),
            _ => None,
        }
    }
}

/// Decision returned by [`PolicyEngine::evaluate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyDecision {
    Allow,
    #[default]
    Ask,
    Deny,
}

/// Match predicates for a user-configured [`PolicyRule`]. Empty fields act as wildcards.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_contains: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub categories: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<String>,
}

/// One declarative allow/ask/deny rule reusable across CueMesh, `dcc-cua`, and `dcc-mcp-core`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyRule {
    pub id: String,
    #[serde(rename = "match")]
    pub matcher: PolicyMatch,
    pub decision: PolicyDecision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Declarative policy configuration loaded from a user-owned JSON/YAML file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyConfig {
    #[serde(default = "default_policy_schema")]
    pub schema: String,
    #[serde(default)]
    pub enforcement: PolicyEnforcementMode,
    #[serde(default)]
    pub default_decision: PolicyDecision,
    #[serde(default)]
    pub rules: Vec<PolicyRule>,
}

fn default_policy_schema() -> String {
    POLICY_SCHEMA_V1.to_string()
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            schema: POLICY_SCHEMA_V1.to_string(),
            enforcement: PolicyEnforcementMode::Enforce,
            default_decision: PolicyDecision::Ask,
            rules: Vec::new(),
        }
    }
}

impl PolicyConfig {
    /// Apply `CUEMESH_POLICY_ENFORCEMENT` or fallback `DCC_MCP_POLICY_ENFORCEMENT` if set.
    pub fn with_env_override(mut self) -> Self {
        let env_val = std::env::var(ENV_CUEMESH_POLICY_ENFORCEMENT)
            .ok()
            .or_else(|| std::env::var(ENV_DCC_MCP_POLICY_ENFORCEMENT).ok());
        if let Some(mode) = env_val.as_deref().and_then(PolicyEnforcementMode::parse) {
            self.enforcement = mode;
        }
        self
    }

    pub fn load_json_file(path: &Path) -> Result<Self, std::io::Error> {
        match std::fs::read_to_string(path) {
            Ok(raw) => serde_json::from_str(&raw)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(err),
        }
    }
}

/// Request context evaluated against a [`PolicyEngine`].
#[derive(Debug, Clone, Default)]
pub struct PolicyRequest {
    pub app: Option<String>,
    pub origin: Option<String>,
    pub title: Option<String>,
    pub category: String,
    pub action: String,
}

/// Structured evaluation outcome preserving both effective decision and matched rule ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyEvaluation {
    pub decision: PolicyDecision,
    pub raw_decision: PolicyDecision,
    pub enforcement: PolicyEnforcementMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_rule_id: Option<String>,
}

/// Reusable policy evaluator for CueMesh, `dcc-cua`, and `dcc-mcp-core`.
#[derive(Debug, Clone, Default)]
pub struct PolicyEngine {
    config: PolicyConfig,
}

impl PolicyEngine {
    pub fn new(config: PolicyConfig) -> Self {
        Self { config }
    }

    pub fn from_json_file(path: &Path) -> Result<Self, std::io::Error> {
        Ok(Self::new(
            PolicyConfig::load_json_file(path)?.with_env_override(),
        ))
    }

    pub fn config(&self) -> &PolicyConfig {
        &self.config
    }

    pub fn evaluate(&self, req: &PolicyRequest, now: DateTime<Utc>) -> PolicyEvaluation {
        if self.config.enforcement == PolicyEnforcementMode::Disabled {
            return PolicyEvaluation {
                decision: PolicyDecision::Allow,
                raw_decision: PolicyDecision::Allow,
                enforcement: PolicyEnforcementMode::Disabled,
                matched_rule_id: None,
            };
        }

        let mut matched_rule_id = None;
        let mut raw_decision = self.config.default_decision;

        for rule in &self.config.rules {
            if let Some(exp) = rule.expires_at {
                if exp < now {
                    continue;
                }
            }
            if Self::matches(&rule.matcher, req) {
                matched_rule_id = Some(rule.id.clone());
                raw_decision = rule.decision;
                break;
            }
        }

        let decision = match self.config.enforcement {
            PolicyEnforcementMode::Enforce => raw_decision,
            PolicyEnforcementMode::AuditOnly | PolicyEnforcementMode::Disabled => {
                PolicyDecision::Allow
            }
        };

        PolicyEvaluation {
            decision,
            raw_decision,
            enforcement: self.config.enforcement,
            matched_rule_id,
        }
    }

    fn matches(m: &PolicyMatch, req: &PolicyRequest) -> bool {
        if let Some(app) = &m.app {
            match &req.app {
                Some(req_app) if req_app.eq_ignore_ascii_case(app) => {}
                _ => return false,
            }
        }
        if let Some(origin) = &m.origin {
            match &req.origin {
                Some(req_origin)
                    if req_origin.eq_ignore_ascii_case(origin)
                        || req_origin
                            .to_ascii_lowercase()
                            .starts_with(&origin.to_ascii_lowercase()) => {}
                _ => return false,
            }
        }
        if let Some(needle) = &m.title_contains {
            match &req.title {
                Some(title)
                    if title
                        .to_ascii_lowercase()
                        .contains(&needle.to_ascii_lowercase()) => {}
                _ => return false,
            }
        }
        if !m.categories.is_empty()
            && !m
                .categories
                .iter()
                .any(|c| c.eq_ignore_ascii_case(&req.category))
        {
            return false;
        }
        if !m.actions.is_empty()
            && !m
                .actions
                .iter()
                .any(|a| a.eq_ignore_ascii_case(&req.action))
        {
            return false;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_blob_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("cuemesh-blob-test-{label}-{nanos}"))
    }

    #[tokio::test]
    async fn local_fs_blob_store_roundtrip_and_rejects_traversal() {
        let dir = temp_blob_dir("roundtrip");
        let store = LocalFsBlobStore::new(&dir);
        let payload = b"hello cuemesh oss seam";

        let written = store
            .put("artifacts", "text/plain", payload)
            .await
            .expect("put blob");
        assert_eq!(written.meta.backend, "localfs");
        assert_eq!(written.meta.size_bytes, payload.len() as u64);
        assert!(store.exists(&written.meta.key).await.expect("exists"));

        let loaded = store.get(&written.meta.key).await.expect("get blob");
        assert_eq!(loaded, payload);

        let err = store.get("../etc/passwd").await.unwrap_err();
        assert!(matches!(err, BlobError::InvalidKey(_)));

        assert!(store.delete(&written.meta.key).await.expect("delete"));
        assert!(!store
            .exists(&written.meta.key)
            .await
            .expect("exists after delete"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn loopback_owner_auth_allows_loopback_and_rejects_remote() {
        let auth = LoopbackOwnerAuth;
        let ok = auth
            .authenticate(&AuthContext {
                is_loopback: true,
                ..Default::default()
            })
            .await
            .expect("loopback allowed");
        assert_eq!(ok.subject_id, LOCAL_OWNER_SUBJECT);
        assert_eq!(ok.tenant_id, DEFAULT_TENANT_ID);
        assert!(ok.has_role("operator"));

        let err = auth
            .authenticate(&AuthContext {
                is_loopback: false,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::Unauthorized));
    }

    #[test]
    fn dcc_capability_profile_describes_arbitrary_dcc_host() {
        let profile = DccCapabilityProfile {
            app: "houdini".to_string(),
            scene_list: Some(DccToolBinding {
                skill: "houdini-scene".to_string(),
                tool: "houdini_scene__list_nodes".to_string(),
            }),
            viewport_capture: Some(DccToolBinding {
                skill: "houdini-render".to_string(),
                tool: "houdini_render__capture_viewport".to_string(),
            }),
            actions: BTreeMap::new(),
        };
        assert!(profile.supports_scene_inspection());
        assert!(profile.supports_viewport_preview());
    }

    #[test]
    fn policy_engine_enforces_by_default_and_honors_allow_rules_and_ttl() {
        let now = Utc::now();
        let future = now + chrono::Duration::hours(1);
        let past = now - chrono::Duration::minutes(5);

        let config = PolicyConfig {
            rules: vec![
                PolicyRule {
                    id: "expired-allow".to_string(),
                    matcher: PolicyMatch {
                        app: Some("chrome.exe".to_string()),
                        origin: Some("https://pypi.org".to_string()),
                        ..Default::default()
                    },
                    decision: PolicyDecision::Allow,
                    expires_at: Some(past),
                    note: None,
                },
                PolicyRule {
                    id: "allow-pypi-dcc-mcp".to_string(),
                    matcher: PolicyMatch {
                        app: Some("chrome.exe".to_string()),
                        origin: Some("https://pypi.org".to_string()),
                        title_contains: Some("dcc-mcp".to_string()),
                        categories: vec!["publishing".to_string()],
                        actions: vec!["click".to_string(), "type".to_string()],
                    },
                    decision: PolicyDecision::Allow,
                    expires_at: Some(future),
                    note: Some("Trusted PyPI publisher setup".to_string()),
                },
            ],
            ..Default::default()
        };

        let engine = PolicyEngine::new(config);
        let allowed = engine.evaluate(
            &PolicyRequest {
                app: Some("chrome.exe".to_string()),
                origin: Some(
                    "https://pypi.org/manage/organization/dcc-mcp/publishing/".to_string(),
                ),
                title: Some("Trusted Publisher Management for 'dcc-mcp' · PyPI".to_string()),
                category: "publishing".to_string(),
                action: "click".to_string(),
            },
            now,
        );
        assert_eq!(allowed.decision, PolicyDecision::Allow);
        assert_eq!(
            allowed.matched_rule_id.as_deref(),
            Some("allow-pypi-dcc-mcp")
        );

        let unmatched = engine.evaluate(
            &PolicyRequest {
                app: Some("chrome.exe".to_string()),
                origin: Some("https://example.com".to_string()),
                title: Some("Other".to_string()),
                category: "publishing".to_string(),
                action: "click".to_string(),
            },
            now,
        );
        assert_eq!(unmatched.decision, PolicyDecision::Ask);
        assert_eq!(unmatched.matched_rule_id, None);
    }

    #[test]
    fn policy_engine_supports_audit_only_and_disabled_modes() {
        let now = Utc::now();
        let req = PolicyRequest {
            app: Some("maya.exe".to_string()),
            category: "destructive_write".to_string(),
            action: "delete_scene".to_string(),
            ..Default::default()
        };

        let audit = PolicyEngine::new(PolicyConfig {
            enforcement: PolicyEnforcementMode::AuditOnly,
            default_decision: PolicyDecision::Deny,
            ..Default::default()
        })
        .evaluate(&req, now);
        assert_eq!(audit.decision, PolicyDecision::Allow);
        assert_eq!(audit.raw_decision, PolicyDecision::Deny);

        let disabled = PolicyEngine::new(PolicyConfig {
            enforcement: PolicyEnforcementMode::Disabled,
            default_decision: PolicyDecision::Deny,
            ..Default::default()
        })
        .evaluate(&req, now);
        assert_eq!(disabled.decision, PolicyDecision::Allow);
        assert_eq!(
            PolicyEnforcementMode::parse("off"),
            Some(PolicyEnforcementMode::Disabled)
        );
        assert_eq!(
            PolicyEnforcementMode::parse("audit_only"),
            Some(PolicyEnforcementMode::AuditOnly)
        );
        assert_eq!(
            PolicyEnforcementMode::parse("enforce"),
            Some(PolicyEnforcementMode::Enforce)
        );
    }
}
