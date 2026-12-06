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
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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
        assert!(!store.exists(&written.meta.key).await.expect("exists after delete"));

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
}
