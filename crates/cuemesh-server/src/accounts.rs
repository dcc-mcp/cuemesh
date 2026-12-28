//! Local multi-account isolation on a single CueMesh service.
//!
//! When one local CueMesh server serves two or more accounts (e.g. `personal`
//! and `work`, or multiple external integrations sharing one local daemon), each
//! non-default account is assigned:
//! - A cryptographically random bearer token (`cm_acct_<id>_<secret>`), stored
//!   only as a SHA-256 digest and verified in constant time.
//! - A private SQLite database (`<accounts_dir>/<id>/cuemesh.db`) or a
//!   guarded schema in the service's shared PostgreSQL pool.
//! - A physically separate personal workspace (`<accounts_dir>/<id>/personal/`)
//!   and artifact store (`<accounts_dir>/<id>/artifacts/`).
//! - An isolated [`AccountScope`] holding every account-private resource (store,
//!   personal/artifact directories, in-memory runtime sessions, hot memory,
//!   approval queues, identity locks, SSE channels, per-account lane quota,
//!   per-account artifact capability key, and per-account `model-api` secrets).
//!
//! The `"default"` account continues to map directly to the legacy root database
//! and directories so existing single-user local installations require zero
//! configuration or migration.
//!
//! ## Fail-closed scoping
//!
//! [`ScopedState`] is the only extractor that yields an account-scoped
//! `AppState`. It **requires** a `ScopedAppState` request extension produced by
//! an authentication middleware. A handler that is reachable without such a
//! middleware fails closed with `401 Unauthorized` instead of silently falling
//! back to the `"default"` account.

use super::*;
use aes::Aes256;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use cuemesh_core::platform::{
    AuditEvent, AuditOutcome, AuditSink, AuthMethod, NoopAuditSink, Principal, DEFAULT_WORKSPACE_ID,
};
use cuemesh_persist::RelationalStore;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};
use subtle::ConstantTimeEq;

pub const ACCOUNT_TOKEN_PREFIX: &str = "cm_acct_";
pub const DEFAULT_ACCOUNT_ID: &str = "default";

/// Resolve an offline migration through the selected registry. Never
/// provision an account or infer a tenant from a source filename.
pub fn migration_source(directory: &FsPath, id: &str) -> Result<(Principal, PathBuf), ServerError> {
    validate_account_id(id)?;
    let records = load_records_from_dir(directory).ok_or_else(|| {
        ServerError::InvalidRequest("cannot read migration account registry".into())
    })?;
    let principal = records
        .get(id)
        .filter(|rec| !rec.revoked)
        .ok_or_else(|| ServerError::NotFound("active migration account".into()))?
        .principal();
    Ok((principal, directory.join(id)))
}

/// Per-account concurrency quota so one noisy account cannot starve the others.
pub(crate) const DEFAULT_ACCOUNT_LANES: usize = 6;

/// Environment variable naming the base64/hex master key used to encrypt
/// per-account secrets at rest. When unset, secrets are stored in a
/// permission-restricted per-account file with a warning (see ADR 0008).
pub(crate) const ACCOUNTS_KEY_ENV: &str = "CUEMESH_ACCOUNTS_KEY";

#[derive(Clone)]
pub(crate) struct ScopedAppState(pub(crate) AppState);

/// Axum extractor that resolves the request's account-scoped `AppState`.
///
/// The `authenticate` (or [`artifact_scope`]) middleware resolves the caller's
/// `Principal` and inserts `ScopedAppState(state.for_principal(&principal))`
/// into request extensions. Handlers extracting `ScopedState(state)` operate
/// against the caller's isolated database, personal workspace, artifact store
/// and memory.
///
/// This extractor is **fail-closed**: without a resolved scope the request is
/// rejected with `401 Unauthorized`. It never silently falls back to the
/// `"default"` account.
pub struct ScopedState(pub AppState);

impl FromRequestParts<AppState> for ScopedState {
    type Rejection = ServerError;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<ScopedAppState>()
            .map(|scoped| ScopedState(scoped.0.clone()))
            .ok_or(ServerError::Unauthorized)
    }
}

/// Every account-private resource on a CueMesh service.
///
/// `AppState` derefs to this scope, so `state.store`, `state.acp_sessions`,
/// `state.account_secrets` and friends resolve through the active account. Host
/// globals (manifest directory, adapters, relay hub, master keys) stay on
/// `AppState` itself.
pub struct AccountScope {
    pub account_id: String,
    pub store: Arc<dyn Store>,
    pub personal_dir_override: Option<PathBuf>,
    pub artifact_dir_override: Option<PathBuf>,
    pub artifact_store_cache: Arc<OnceLock<artifacts::store::ArtifactStore>>,
    pub artifact_topics: cuemesh_persist::live::Topics<Value>,
    pub schedule_events_tx: tokio::sync::broadcast::Sender<Value>,
    pub(crate) user_schedule_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) acp_sessions: Arc<Mutex<HashMap<AcpSessionKey, Arc<Mutex<AcpProcess>>>>>,
    /// Agent capabilities returned by ACP `initialize`, readable without
    /// waiting on an in-flight `AcpProcess` prompt lock.
    pub(crate) acp_agent_capabilities: Arc<std::sync::RwLock<HashMap<AcpSessionKey, Value>>>,
    pub(crate) bot_sessions: openmausbot::Sessions,
    pub(crate) runtime_sessions: session_runtime::Sessions,
    pub(crate) discovery: OnceLock<Arc<Mutex<crate::runtime_discovery::LocalDiscovery>>>,
    pub(crate) surface_bridge: surface_bridge::SurfaceBridgeRegistry,
    pub(crate) hot_memory: Arc<leader_recall::HotCache>,
    pub(crate) pending_run_approvals: run_approvals::PendingRunApprovals,
    pub(crate) mcp_apps: Arc<mcp_apps::Apps>,
    /// Account-private live voice sessions and their upstream process handles.
    pub(crate) live_calls: live_call::LiveCallRegistry,
    pub identity_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    pub account_secrets: Arc<RwLock<BTreeMap<String, String>>>,
    /// Whether this account may fall back to the host process environment for
    /// `model-api` secrets. `true` only for `"default"` unless explicitly opted
    /// in. Interior-mutable so a live `PUT /secrets` flips it without
    /// re-creating the scope that in-flight requests already hold.
    pub inherit_host_secrets: Arc<std::sync::atomic::AtomicBool>,
    /// Per-account derived HMAC key for artifact capability tokens.
    pub capability_key: Uuid,
    /// Per-account lane quota so a noisy account cannot starve the others.
    pub lanes: Arc<tokio::sync::Semaphore>,
    /// Account-scoped per-runtime concurrency caps and active permit usage.
    pub(crate) runtime_limits: scheduler::RuntimeLimits,
    pub(crate) runtime_usage: scheduler::RuntimeUsage,
    /// A replay competes only with other experiments in this account.
    pub(crate) recall_experiment: Mutex<()>,
}

impl AccountScope {
    pub(crate) fn new_root(store: Arc<dyn Store>, master_key: Uuid, account_id: &str) -> Arc<Self> {
        let (schedule_events_tx, _) = tokio::sync::broadcast::channel(128);
        Arc::new(Self {
            account_id: account_id.to_string(),
            store: store.clone(),
            personal_dir_override: None,
            artifact_dir_override: None,
            artifact_store_cache: Arc::new(OnceLock::new()),
            artifact_topics: Default::default(),
            schedule_events_tx,
            user_schedule_lock: Arc::new(tokio::sync::Mutex::new(())),
            acp_sessions: Arc::new(Mutex::new(HashMap::new())),
            acp_agent_capabilities: Arc::new(std::sync::RwLock::new(HashMap::new())),
            bot_sessions: openmausbot::Sessions::default(),
            runtime_sessions: session_runtime::Sessions::default(),
            discovery: OnceLock::new(),
            surface_bridge: surface_bridge::SurfaceBridgeRegistry::with_store(store),
            hot_memory: Default::default(),
            pending_run_approvals: run_approvals::PendingRunApprovals::default(),
            mcp_apps: Default::default(),
            live_calls: live_call::LiveCallRegistry::default(),
            identity_locks: Arc::new(Mutex::new(HashMap::new())),
            account_secrets: Arc::new(RwLock::new(BTreeMap::new())),
            inherit_host_secrets: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            capability_key: derive_capability_key(master_key, account_id),
            lanes: Arc::new(tokio::sync::Semaphore::new(DEFAULT_ACCOUNT_LANES)),
            runtime_limits: Default::default(),
            runtime_usage: Default::default(),
            recall_experiment: Mutex::new(()),
        })
    }

    pub(crate) fn inherits_host_secrets(&self) -> bool {
        self.inherit_host_secrets
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn set_inherits_host_secrets(&self, inherit: bool) {
        self.inherit_host_secrets
            .store(inherit, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Derive a per-account HMAC key from the process master key so an artifact
/// capability token minted for one account can never verify under another.
pub(crate) fn derive_capability_key(master: Uuid, account_id: &str) -> Uuid {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(master.as_bytes()).expect("UUID is a valid HMAC key");
    mac.update(b"cuemesh-artifact-cap-key-v1:");
    mac.update(account_id.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AccountRecord {
    id: String,
    // Process-local revision of the scope, never persisted with credentials.
    #[serde(skip, default = "Uuid::new_v4")]
    generation: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    token_hash: String,
    /// Signed assertions issued at or before the last rotation cannot be reused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_revoked_through: Option<i64>,
    created_at: String,
    updated_at: String,
    #[serde(default)]
    revoked: bool,
    /// Allow this account to fall back to the host process environment for
    /// `model-api` secrets. Defaults to `false` (strict isolation).
    #[serde(default)]
    inherit_host_secrets: bool,
    /// AES-256-CBC + HMAC-SHA256 encrypted secret bundle (base64 `iv||ct||mac`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secrets_enc: Option<String>,
    /// Legacy plaintext secrets. Only read for backward compatibility; new writes
    /// always use `secrets_enc` when a master key is configured.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    secrets: BTreeMap<String, String>,
}

impl AccountRecord {
    fn principal(&self) -> Principal {
        Principal {
            subject_id: format!("account:{}", self.id),
            tenant_id: self.id.clone(),
            workspace_id: DEFAULT_WORKSPACE_ID.into(),
            roles: vec!["account-user".into()],
            scopes: vec!["account:read".into(), "account:write".into()],
            auth_method: AuthMethod::StaticToken,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountPublicView {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub revoked: bool,
    pub inherit_host_secrets: bool,
    pub secrets_encrypted_at_rest: bool,
    pub secret_keys: Vec<String>,
}

impl AccountPublicView {
    fn from_record(rec: &AccountRecord, secret_keys: Vec<String>) -> Self {
        Self {
            id: rec.id.clone(),
            label: rec.label.clone(),
            created_at: rec.created_at.clone(),
            updated_at: rec.updated_at.clone(),
            revoked: rec.revoked,
            inherit_host_secrets: rec.inherit_host_secrets,
            secrets_encrypted_at_rest: rec.secrets_enc.is_some(),
            secret_keys,
        }
    }
}

pub(crate) struct AccountEnv {
    pub(crate) scope: Arc<AccountScope>,
    generation: Uuid,
}

pub struct AccountRegistry {
    shared_store: Option<Arc<dyn Store>>,
    members: Arc<quotas::Members>,
    base_dir: RwLock<Option<PathBuf>>,
    master_key: Uuid,
    records: RwLock<HashMap<String, AccountRecord>>,
    envs: Mutex<HashMap<String, Arc<AccountEnv>>>,
}

impl AccountRegistry {
    pub fn new(base_dir: Option<PathBuf>, master_key: Uuid) -> Self {
        let resolved_dir = base_dir.or_else(|| {
            std::env::var("CUEMESH_ACCOUNTS_DIR")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .or_else(|| {
                    std::env::var_os("CUEMESH_HOME")
                        .filter(|v| !v.is_empty())
                        .map(|home| PathBuf::from(home).join("accounts"))
                })
        });
        let records = resolved_dir
            .as_deref()
            .and_then(load_records_from_dir)
            .unwrap_or_default();
        Self {
            shared_store: None,
            members: Default::default(),
            base_dir: RwLock::new(resolved_dir),
            master_key,
            records: RwLock::new(records),
            envs: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn with_backend(mut self, store: Arc<dyn Store>, members: quotas::Members) -> Self {
        if store.tenants().is_some() {
            self.shared_store = Some(store);
        }
        self.members = Arc::new(members);
        self
    }

    /// A directory override must re-read that registry and start with no
    /// cached scopes. Retain the service backend, and only retain the
    /// operator's member grants when selecting their original home (or
    /// assigning a directory for the first time).
    pub(crate) fn in_directory(&self, directory: PathBuf) -> Self {
        let same_home = self
            .base_dir
            .read()
            .is_ok_and(|base| base.as_ref().is_none_or(|current| current == &directory));
        let mut registry = Self::new(Some(directory), self.master_key);
        registry.shared_store = self.shared_store.clone();
        if same_home {
            registry.members = self.members.clone();
        }
        registry
    }

    pub(crate) fn single_user(&self) -> bool {
        self.shared_store.is_none() && !self.members.configured() && !self.has_active_accounts()
    }

    pub(crate) fn has_active_accounts(&self) -> bool {
        self.records
            .read()
            .map(|r| r.values().any(|account| !account.revoked))
            .unwrap_or(true)
    }

    fn shared(&self) -> Option<&dyn cuemesh_persist::TenantStorage> {
        self.shared_store.as_deref().and_then(Store::tenants)
    }

    pub(crate) fn prepare_tenants(&self) -> Result<(), ServerError> {
        if let Some(shared) = self.shared() {
            if self.has_active_accounts() || self.members.configured() {
                shared.validate_role()?;
            }
        }
        Ok(())
    }

    pub fn set_base_dir(&self, dir: PathBuf) {
        if let Ok(mut guard) = self.base_dir.write() {
            *guard = Some(dir.clone());
        }
        if let Some(loaded) = load_records_from_dir(&dir) {
            if let Ok(mut recs) = self.records.write() {
                for (k, v) in loaded {
                    recs.entry(k).or_insert(v);
                }
            }
        }
    }

    fn effective_base_dir(&self) -> Result<PathBuf, ServerError> {
        if let Ok(guard) = self.base_dir.read() {
            if let Some(dir) = guard.as_ref() {
                return Ok(dir.clone());
            }
        }
        // A path discovered only on first write has never been loaded and
        // could contain another service's account registry.
        Err(ServerError::Unavailable(
            "Configure the account directory before provisioning accounts".into(),
        ))
    }

    pub fn authenticate_token(&self, token: &str) -> Option<Principal> {
        if !token.starts_with(ACCOUNT_TOKEN_PREFIX) {
            return None;
        }
        let candidate_hash = sha256_hex(token);
        let guard = self.records.read().ok()?;
        // The dot cannot occur in an account ID or an account-token secret.
        if let Some(secret) = token.strip_prefix("cm_acct_u.") {
            if secret.len() < 32 {
                return None;
            }
            let principal = self.members.resolve(&candidate_hash)?;
            return (!guard.get(&principal.tenant_id)?.revoked).then_some(principal);
        }
        for rec in guard.values() {
            if rec.revoked {
                continue;
            }
            if bool::from(rec.token_hash.as_bytes().ct_eq(candidate_hash.as_bytes())) {
                return Some(rec.principal());
            }
        }
        None
    }

    pub(crate) fn accepts_external(&self, id: &str, issued_at: Option<i64>) -> bool {
        self.records.read().is_ok_and(|records| {
            records.get(id).is_some_and(|record| {
                !record.revoked
                    && record
                        .external_revoked_through
                        .is_none_or(|cutoff| issued_at.is_some_and(|at| at > cutoff))
            })
        })
    }

    pub fn list_accounts(&self) -> Vec<AccountPublicView> {
        let Ok(guard) = self.records.read() else {
            return Vec::new();
        };
        let mut items: Vec<AccountPublicView> = guard
            .values()
            .map(|rec| AccountPublicView::from_record(rec, self.secret_keys_of(rec)))
            .collect();
        items.sort_by(|a, b| a.id.cmp(&b.id));
        items
    }

    pub fn active_account_ids(&self) -> Vec<String> {
        let Ok(guard) = self.records.read() else {
            return Vec::new();
        };
        guard
            .values()
            .filter(|rec| !rec.revoked)
            .map(|rec| rec.id.clone())
            .collect()
    }

    /// Stop live voice transports owned by every already-open isolated account.
    ///
    /// The default account is held by `AppState::scope` and is stopped by the
    /// server shutdown path. Non-default scopes live in this registry, so they
    /// need the same explicit teardown to avoid leaving provider processes
    /// behind during a graceful shutdown.
    pub(crate) async fn stop_all_live_calls(&self) {
        let scopes: Vec<Arc<AccountScope>> = self
            .envs
            .lock()
            .await
            .values()
            .map(|env| env.scope.clone())
            .collect();
        for scope in scopes {
            scope.live_calls.stop_all().await;
        }
    }

    fn secret_keys_of(&self, rec: &AccountRecord) -> Vec<String> {
        decrypt_secrets(rec)
            .map(|map| map.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn create_account(
        &self,
        id: &str,
        label: Option<String>,
        secrets: BTreeMap<String, String>,
        inherit_host_secrets: bool,
    ) -> Result<(AccountPublicView, String), ServerError> {
        validate_account_id(id)?;
        validate_secrets(&secrets)?;
        if let Some(shared) = self.shared() {
            shared.validate_role()?;
        }
        let base_dir = self.effective_base_dir()?;
        let root_dir = base_dir.join(id);
        let mut guard = self
            .records
            .write()
            .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
        if guard.contains_key(id) {
            return Err(ServerError::InvalidRequest(format!(
                "account '{id}' already exists"
            )));
        }
        let _lease = lock_registry(&base_dir, &guard)?;
        if root_dir
            .try_exists()
            .map_err(|_| ServerError::Unavailable("cannot check account directory".into()))?
        {
            return Err(ServerError::Conflict(
                "account directory already exists without a registration; reconcile it before provisioning".into(),
            ));
        }
        fs::create_dir_all(root_dir.join("personal")).map_err(|err| {
            ServerError::InvalidRequest(format!("failed to create account directory: {err}"))
        })?;
        fs::create_dir_all(root_dir.join("artifacts")).map_err(|err| {
            ServerError::InvalidRequest(format!("failed to create account artifacts dir: {err}"))
        })?;

        let plaintext = format!(
            "{ACCOUNT_TOKEN_PREFIX}{id}_{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        );
        let ts = now();
        // Never persist a secret bundle as empty when encryption is unavailable:
        // that would silently drop the account's credentials. Without a master
        // key the bundle is stored in the permission-restricted plaintext file
        // and reported as `secrets_encrypted_at_rest: false`.
        let (secrets_enc, secrets_plain) = match encrypt_secrets(&secrets)? {
            Some(encoded) => (Some(encoded), BTreeMap::new()),
            None => (None, secrets.clone()),
        };
        let record = AccountRecord {
            id: id.to_string(),
            generation: Uuid::new_v4(),
            label,
            token_hash: sha256_hex(&plaintext),
            external_revoked_through: None,
            created_at: ts.clone(),
            updated_at: ts,
            revoked: false,
            inherit_host_secrets,
            secrets_enc,
            secrets: secrets_plain,
        };
        let view = AccountPublicView::from_record(&record, secrets.keys().cloned().collect());
        publish_record(&base_dir, &mut guard, record)?;
        Ok((view, plaintext))
    }

    fn update_record<T>(
        &self,
        id: &str,
        edit: impl FnOnce(&mut AccountRecord) -> Result<T, ServerError>,
    ) -> Result<T, ServerError> {
        let base_dir = self.effective_base_dir()?;
        let mut guard = self
            .records
            .write()
            .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
        let mut next = guard
            .get(id)
            .cloned()
            .ok_or_else(|| ServerError::NotFound(format!("account '{id}' not found")))?;
        let _lease = lock_registry(&base_dir, &guard)?;
        let result = edit(&mut next)?;
        publish_record(&base_dir, &mut guard, next)?;
        Ok(result)
    }

    pub fn rotate_token(&self, id: &str) -> Result<String, ServerError> {
        self.update_record(id, |rec| {
            if rec.revoked {
                return Err(ServerError::InvalidRequest(format!(
                    "account '{id}' is revoked"
                )));
            }
            let plaintext = format!(
                "{ACCOUNT_TOKEN_PREFIX}{id}_{}{}",
                Uuid::new_v4().simple(),
                Uuid::new_v4().simple()
            );
            rec.token_hash = sha256_hex(&plaintext);
            let cutoff = Utc::now().timestamp();
            rec.external_revoked_through =
                Some(rec.external_revoked_through.unwrap_or(cutoff).max(cutoff));
            rec.updated_at = now();
            Ok(plaintext)
        })
    }

    pub async fn update_secrets(
        &self,
        id: &str,
        secrets: BTreeMap<String, String>,
        inherit_host_secrets: Option<bool>,
    ) -> Result<AccountPublicView, ServerError> {
        validate_secrets(&secrets)?;
        let mut envs = self.envs.lock().await;
        let (view, inherit, generation) = self.update_record(id, |rec| {
            // See `create_account`: an unencrypted bundle must still be stored.
            let (secrets_enc, secrets_plain) = match encrypt_secrets(&secrets)? {
                Some(encoded) => (Some(encoded), BTreeMap::new()),
                None => (None, secrets.clone()),
            };
            rec.secrets_enc = secrets_enc;
            rec.secrets = secrets_plain;
            rec.generation = Uuid::new_v4();
            if let Some(inherit) = inherit_host_secrets {
                rec.inherit_host_secrets = inherit;
            }
            rec.updated_at = now();
            let view = AccountPublicView::from_record(rec, secrets.keys().cloned().collect());
            Ok((view, rec.inherit_host_secrets, rec.generation))
        })?;
        if let Some(env) = envs.get_mut(id) {
            *env.scope
                .account_secrets
                .write()
                .map_err(|_| ServerError::Unavailable("account secrets lock poisoned".into()))? =
                secrets;
            env.scope.set_inherits_host_secrets(inherit);
            *env = Arc::new(AccountEnv {
                scope: env.scope.clone(),
                generation,
            });
        }
        Ok(view)
    }

    pub async fn revoke_account(&self, id: &str, purge: bool) -> Result<(), ServerError> {
        let base_dir = self.effective_base_dir()?;
        self.update_record(id, |rec| {
            rec.revoked = true;
            rec.generation = Uuid::new_v4();
            rec.updated_at = now();
            Ok(())
        })?;
        let account_scope = self.envs.lock().await.get(id).map(|env| env.scope.clone());
        if let Some(scope) = account_scope {
            scope.live_calls.stop_all().await;
        }
        self.envs.lock().await.remove(id);
        if purge {
            if let Some(root) = self.shared() {
                root.purge_tenant(id).await?;
            }
            let root_dir = base_dir.join(id);
            // Preserve the local SQLite contract when outstanding reader
            // handles keep the file open on Windows. Shared deployments must
            // also report a partial purge of the account's blob directory.
            if root_dir.exists() {
                let cleanup = fs::remove_dir_all(&root_dir);
                if self.shared().is_some() {
                    cleanup.map_err(|_| {
                        ServerError::Unavailable(
                            "account revoked but its files could not be purged".into(),
                        )
                    })?;
                }
            }
        }
        Ok(())
    }

    /// A new account with a recycled ID must never inherit a running proxy.
    pub(super) async fn owns_scope(&self, scope: &Arc<AccountScope>) -> bool {
        if scope.account_id == DEFAULT_ACCOUNT_ID {
            return true;
        }
        let envs = self.envs.lock().await;
        let Some(env) = envs.get(&scope.account_id) else {
            return false;
        };
        Arc::ptr_eq(&env.scope, scope)
            && self.records.read().is_ok_and(|records| {
                records
                    .get(&scope.account_id)
                    .is_some_and(|r| !r.revoked && r.generation == env.generation)
            })
    }

    pub(crate) async fn get_or_open_env(
        &self,
        account_id: &str,
    ) -> Result<Arc<AccountEnv>, ServerError> {
        let (secrets, inherit, generation) = {
            let envs = self.envs.lock().await;
            let guard = self
                .records
                .read()
                .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
            let rec = guard.get(account_id).ok_or(ServerError::Unauthorized)?;
            if rec.revoked {
                return Err(ServerError::Unauthorized);
            }
            if let Some(env) = envs.get(account_id) {
                if env.generation != rec.generation {
                    return Err(ServerError::Unauthorized);
                }
                return Ok(env.clone());
            }
            // An encrypted bundle that cannot be authenticated must fail loudly
            // rather than silently degrading to "no secrets configured".
            let secrets = if rec.secrets_enc.is_some() {
                decrypt_secrets(rec).ok_or_else(|| {
                    ServerError::Unavailable(format!(
                        "account '{account_id}' secrets could not be decrypted; verify {ACCOUNTS_KEY_ENV}"
                    ))
                })?
            } else {
                rec.secrets.clone()
            };
            (secrets, rec.inherit_host_secrets, rec.generation)
        };

        let env = self
            .open_env(account_id, secrets, inherit, generation)
            .await?;
        self.publish_env(env).await
    }

    async fn open_env(
        &self,
        account_id: &str,
        secrets: BTreeMap<String, String>,
        inherit: bool,
        generation: Uuid,
    ) -> Result<Arc<AccountEnv>, ServerError> {
        let base_dir = self.effective_base_dir()?;
        let root_dir = base_dir.join(account_id);
        let personal_dir = root_dir.join("personal");
        let artifact_dir = root_dir.join("artifacts");
        fs::create_dir_all(&personal_dir).map_err(|err| {
            ServerError::Unavailable(format!("failed to prepare account personal dir: {err}"))
        })?;
        fs::create_dir_all(&artifact_dir).map_err(|err| {
            ServerError::Unavailable(format!("failed to prepare account artifact dir: {err}"))
        })?;

        let store: Arc<dyn Store> = if let Some(root) = self.shared() {
            // Re-resolve from the trusted registry for cold opens, including
            // scheduled jobs. Never choose a schema from a path, header or body.
            let principal = self
                .records
                .read()
                .map_err(|_| ServerError::Unauthorized)?
                .get(account_id)
                .filter(|rec| !rec.revoked && rec.generation == generation)
                .ok_or(ServerError::Unauthorized)?
                .principal();
            root.open_tenant(&principal).await?
        } else {
            Arc::new(RelationalStore::open(&root_dir.join("cuemesh.db"))?)
        };
        store.migrate().await?;

        let (schedule_events_tx, _) = tokio::sync::broadcast::channel(128);
        let scope = Arc::new(AccountScope {
            account_id: account_id.to_string(),
            store: store.clone(),
            personal_dir_override: Some(personal_dir),
            artifact_dir_override: Some(artifact_dir),
            artifact_store_cache: Arc::new(OnceLock::new()),
            artifact_topics: Default::default(),
            schedule_events_tx,
            user_schedule_lock: Arc::new(tokio::sync::Mutex::new(())),
            acp_sessions: Arc::new(Mutex::new(HashMap::new())),
            acp_agent_capabilities: Arc::new(std::sync::RwLock::new(HashMap::new())),
            bot_sessions: openmausbot::Sessions::default(),
            runtime_sessions: session_runtime::Sessions::default(),
            discovery: OnceLock::new(),
            surface_bridge: surface_bridge::SurfaceBridgeRegistry::with_store(store),
            hot_memory: Default::default(),
            pending_run_approvals: run_approvals::PendingRunApprovals::default(),
            mcp_apps: Default::default(),
            live_calls: live_call::LiveCallRegistry::default(),
            identity_locks: Arc::new(Mutex::new(HashMap::new())),
            account_secrets: Arc::new(RwLock::new(secrets)),
            inherit_host_secrets: Arc::new(std::sync::atomic::AtomicBool::new(inherit)),
            capability_key: derive_capability_key(self.master_key, account_id),
            lanes: Arc::new(tokio::sync::Semaphore::new(DEFAULT_ACCOUNT_LANES)),
            runtime_limits: Default::default(),
            runtime_usage: Default::default(),
            recall_experiment: Mutex::new(()),
        });

        Ok(Arc::new(AccountEnv { scope, generation }))
    }

    async fn publish_env(&self, env: Arc<AccountEnv>) -> Result<Arc<AccountEnv>, ServerError> {
        let account_id = &env.scope.account_id;
        let mut envs = self.envs.lock().await;
        // Migration runs without either lock. Keep the record read lock through
        // insertion so revocation cannot slip between validation and publication.
        let records = self
            .records
            .read()
            .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
        let rec = records.get(account_id).ok_or(ServerError::Unauthorized)?;
        if rec.revoked || rec.generation != env.generation {
            return Err(ServerError::Unauthorized);
        }
        let cached = envs.entry(account_id.clone()).or_insert(env);
        if cached.generation != rec.generation {
            return Err(ServerError::Unauthorized);
        }
        Ok(cached.clone())
    }
}

pub(crate) fn validate_account_id(id: &str) -> Result<(), ServerError> {
    if id.is_empty()
        || id.len() > 64
        || matches!(id, "default" | "me" | "system" | "owner")
        || !id
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        || !id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
    {
        return Err(ServerError::InvalidRequest(
            "account id must be 1-64 lowercase alphanumeric characters, '-' or '_', and not reserved"
                .into(),
        ));
    }
    Ok(())
}

fn validate_secrets(secrets: &BTreeMap<String, String>) -> Result<(), ServerError> {
    for key in secrets.keys() {
        if !cuemesh_manifest::is_valid_env_var_name(key) {
            return Err(ServerError::InvalidRequest(format!(
                "invalid secret environment variable name '{key}'"
            )));
        }
    }
    Ok(())
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

// ---------------------------------------------------------------------------
// Secret encryption at rest (AES-256-CBC + HMAC-SHA256, encrypt-then-MAC)
// ---------------------------------------------------------------------------

/// Resolve the accounts master key exactly once per process.
///
/// Reading the environment per call would let a mid-process change (or a
/// concurrent test) encrypt with one key and decrypt with another, silently
/// dropping every account secret. Pinning it makes encryption and decryption
/// consistent for the lifetime of the service.
fn accounts_master_key() -> Option<[u8; 32]> {
    static KEY: OnceLock<Option<[u8; 32]>> = OnceLock::new();
    *KEY.get_or_init(|| {
        let raw = std::env::var(ACCOUNTS_KEY_ENV).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let decoded = hex::decode(trimmed)
            .or_else(|_| BASE64.decode(trimmed))
            .ok()?;
        if decoded.is_empty() {
            return None;
        }
        Some(Sha256::digest(&decoded).into())
    })
}

fn encrypt_secrets(secrets: &BTreeMap<String, String>) -> Result<Option<String>, ServerError> {
    encrypt_secrets_with(accounts_master_key(), secrets)
}

/// Encrypt a secret bundle under an explicit key. Returns `None` when no key is
/// available so the caller stores the plaintext bundle instead of dropping it.
fn encrypt_secrets_with(
    key: Option<[u8; 32]>,
    secrets: &BTreeMap<String, String>,
) -> Result<Option<String>, ServerError> {
    if secrets.is_empty() {
        return Ok(None);
    }
    let Some(key) = key else {
        // No master key configured: secrets fall back to the permission-
        // restricted plaintext file. Callers are informed via `secrets_encrypted_at_rest`.
        return Ok(None);
    };
    let plaintext = serde_json::to_vec(secrets)?;
    let iv: [u8; 16] = *Uuid::new_v4().as_bytes();
    let mut buffer = vec![0u8; plaintext.len() + 16];
    buffer[..plaintext.len()].copy_from_slice(&plaintext);
    let ct_len = cbc::Encryptor::<Aes256>::new_from_slices(&key, &iv)
        .map_err(|_| ServerError::Unavailable("invalid accounts encryption key".into()))?
        .encrypt_padded_mut::<Pkcs7>(&mut buffer, plaintext.len())
        .map_err(|_| ServerError::Unavailable("failed to encrypt account secrets".into()))?
        .len();
    let ciphertext = &buffer[..ct_len];

    let mut mac = Hmac::<Sha256>::new_from_slice(&key).expect("32-byte HMAC key");
    mac.update(&iv);
    mac.update(ciphertext);
    let tag = mac.finalize().into_bytes();

    let mut bundle = Vec::with_capacity(16 + ciphertext.len() + tag.len());
    bundle.extend_from_slice(&iv);
    bundle.extend_from_slice(ciphertext);
    bundle.extend_from_slice(&tag);
    Ok(Some(BASE64.encode(bundle)))
}

fn decrypt_secrets(rec: &AccountRecord) -> Option<BTreeMap<String, String>> {
    decrypt_secrets_with(accounts_master_key(), rec)
}

/// Authenticate and decrypt a secret bundle under an explicit key. A bundle that
/// fails MAC verification, decryption or JSON parsing returns `None`.
fn decrypt_secrets_with(
    key: Option<[u8; 32]>,
    rec: &AccountRecord,
) -> Option<BTreeMap<String, String>> {
    if !rec.secrets.is_empty() {
        return Some(rec.secrets.clone());
    }
    let encoded = rec.secrets_enc.as_deref()?;
    let key = key?;
    let bundle = BASE64.decode(encoded).ok()?;
    if bundle.len() < 16 + 32 + 16 {
        return None;
    }
    let (iv, rest) = bundle.split_at(16);
    let (ciphertext, tag) = rest.split_at(rest.len() - 32);

    let mut mac = Hmac::<Sha256>::new_from_slice(&key).ok()?;
    mac.update(iv);
    mac.update(ciphertext);
    let expected = mac.finalize().into_bytes();
    if !bool::from(expected.as_slice().ct_eq(tag)) {
        return None;
    }

    let mut buffer = ciphertext.to_vec();
    let plaintext = cbc::Decryptor::<Aes256>::new_from_slices(&key, iv)
        .ok()?
        .decrypt_padded_mut::<Pkcs7>(&mut buffer)
        .ok()?;
    serde_json::from_slice(plaintext).ok()
}

// ---------------------------------------------------------------------------
// Persistence of account metadata
// ---------------------------------------------------------------------------

fn load_records_from_dir(dir: &FsPath) -> Option<HashMap<String, AccountRecord>> {
    let path = dir.join("accounts.json");
    let raw = fs::read_to_string(path).ok()?;
    let list: Vec<AccountRecord> = serde_json::from_str(&raw).ok()?;
    let mut records = HashMap::new();
    for record in list {
        validate_account_id(&record.id).ok()?;
        if records.insert(record.id.clone(), record).is_some() {
            return None;
        }
    }
    Some(records)
}

/// Serialize writers sharing an account directory, even when they use
/// different service homes. The lock lives beside the replaceable JSON file.
fn lock_registry(
    dir: &FsPath,
    current: &HashMap<String, AccountRecord>,
) -> Result<fs::File, ServerError> {
    fs::create_dir_all(dir).map_err(|err| {
        ServerError::Unavailable(format!("failed to create accounts directory: {err}"))
    })?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(".accounts.lock"))
        .map_err(|_| ServerError::Unavailable("cannot open account registry lock".into()))?;
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => {
            ServerError::Conflict("another account update is in progress".into())
        }
        std::fs::TryLockError::Error(_) => {
            ServerError::Unavailable("cannot lock account registry".into())
        }
    })?;
    let exists = dir
        .join("accounts.json")
        .try_exists()
        .map_err(|_| ServerError::Unavailable("cannot check account registry".into()))?;
    let unchanged = if exists {
        let saved = load_records_from_dir(dir).ok_or_else(|| {
            ServerError::Unavailable("cannot read the existing account registry".into())
        })?;
        // Compare all persisted fields. The per-process generation is skipped
        // by serde and must not invalidate an otherwise identical registry.
        serde_json::to_value(saved)? == serde_json::to_value(current)?
    } else {
        current.is_empty()
    };
    if !unchanged {
        return Err(ServerError::Conflict(
            "account registry changed on disk; reload before updating".into(),
        ));
    }
    Ok(file)
}

/// Publish the new credential to this process only after the file commit.
fn publish_record(
    dir: &FsPath,
    records: &mut HashMap<String, AccountRecord>,
    next: AccountRecord,
) -> Result<(), ServerError> {
    let mut list: Vec<&AccountRecord> = records.values().filter(|r| r.id != next.id).collect();
    list.push(&next);
    list.sort_by(|a, b| a.id.cmp(&b.id));
    let body = serde_json::to_string_pretty(&list)?;
    let tmp = dir.join(format!("accounts.{}.tmp", Uuid::new_v4().simple()));
    let target = dir.join("accounts.json");
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    {
        use std::io::Write;
        let mut file = options.open(&tmp).map_err(|err| {
            ServerError::Unavailable(format!("failed to create accounts metadata: {err}"))
        })?;
        if let Err(err) = file
            .write_all(body.as_bytes())
            .and_then(|_| file.sync_all())
        {
            drop(file);
            let _ = fs::remove_file(&tmp);
            return Err(ServerError::Unavailable(format!(
                "failed to write accounts metadata: {err}"
            )));
        }
    }
    fs::rename(&tmp, &target).map_err(|err| {
        let _ = fs::remove_file(&tmp);
        ServerError::Unavailable(format!("failed to commit accounts metadata: {err}"))
    })?;
    restrict_file_permissions(&target);
    records.insert(next.id.clone(), next);
    Ok(())
}

/// Keep Unix metadata private. Windows inherits the account directory ACL.
fn restrict_file_permissions(path: &FsPath) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(windows)]
    {
        let _ = path;
    }
}

// ---------------------------------------------------------------------------
// Request scoping middleware for routes mounted outside `authenticate`
// ---------------------------------------------------------------------------

/// Resolve an account scope for routes that are intentionally mounted outside
/// the global `authenticate` layer (the sandboxed artifact viewer/runtime).
///
/// Accepts, in order:
/// 1. An isolated account bearer token (`cm_acct_...`).
/// 2. Owner credentials (owner token, browser/mobile cookie, or zero-login loopback).
/// 3. An artifact capability token whose first segment names the account. The
///    handler still verifies the HMAC with that account's derived key, so a
///    forged account segment cannot read anything.
///
/// Anything else is rejected with `401 Unauthorized`.
pub(crate) async fn artifact_scope(
    State(state): State<AppState>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if !identity::isolate_viewer_credentials(&state, request.headers_mut()) {
        return unauthorized_response();
    }
    let headers = request.headers();
    if let Some(presented) = extract_presented_account_token(headers, &request) {
        let Some(principal) = state.accounts.authenticate_token(&presented) else {
            return unauthorized_response();
        };
        return match state.for_principal(&principal).await {
            Ok(scoped) => quotas::authenticated(scoped, principal, request, next).await,
            Err(err) => err.into_response(),
        };
    }

    if has_api_token(&state, headers)
        || web_chat::browser_authorized(&state, headers)
        || web_chat::browser_cookie_valid(&state, headers)
    {
        let mut principal = Principal::local_owner();
        principal.auth_method = AuthMethod::StaticToken;
        return quotas::authenticated(state, principal, request, next).await;
    }

    let Ok(capability) =
        artifacts::capability_token_account(state.web_session_key, headers, &request)
    else {
        return unauthorized_response();
    };
    if let Some(account_id) = capability {
        let principal = Principal {
            subject_id: format!("artifact-capability:{account_id}"),
            tenant_id: account_id,
            workspace_id: DEFAULT_WORKSPACE_ID.to_string(),
            roles: vec!["artifact-capability".into()],
            scopes: vec!["artifact:runtime".into()],
            auth_method: AuthMethod::ExternalGateway,
        };
        let Ok(scoped) = state.for_principal(&principal).await else {
            return unauthorized_response();
        };
        return quotas::authenticated(scoped, principal, request, next).await;
    }

    if state.allows_anonymous_owner() {
        let principal = Principal::local_owner();
        return quotas::authenticated(state, principal, request, next).await;
    }

    unauthorized_response()
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "unauthorized" })),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Audit
// ---------------------------------------------------------------------------

pub(crate) fn audit_event(
    principal: &Principal,
    action: &str,
    resource: &str,
    outcome: AuditOutcome,
    metadata: BTreeMap<String, Value>,
) -> AuditEvent {
    AuditEvent {
        timestamp: Utc::now(),
        request_id: None,
        principal_id: principal.subject_id.clone(),
        tenant_id: principal.tenant_id.clone(),
        workspace_id: principal.workspace_id.clone(),
        action: action.to_string(),
        resource: resource.to_string(),
        outcome,
        metadata,
    }
}

pub(crate) async fn record_audit(
    state: &AppState,
    principal: &Principal,
    action: &str,
    resource: &str,
    outcome: AuditOutcome,
    metadata: BTreeMap<String, Value>,
) {
    state
        .audit
        .record(audit_event(principal, action, resource, outcome, metadata))
        .await;
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

pub(crate) fn require_owner(principal: &Principal) -> Result<(), ServerError> {
    if principal.roles.iter().any(|r| r == "owner") {
        Ok(())
    } else {
        Err(ServerError::Forbidden)
    }
}

#[derive(Deserialize)]
pub(crate) struct CreateAccountRequest {
    id: String,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    secrets: BTreeMap<String, String>,
    #[serde(default)]
    inherit_host_secrets: bool,
}

#[derive(Deserialize)]
pub(crate) struct UpdateSecretsRequest {
    secrets: BTreeMap<String, String>,
    #[serde(default)]
    inherit_host_secrets: Option<bool>,
}

#[derive(Deserialize, Default)]
pub(crate) struct DeleteAccountQuery {
    #[serde(default)]
    purge: bool,
    /// Purging an account's data is destructive and must be confirmed explicitly.
    #[serde(default)]
    confirm: Option<String>,
}

pub(crate) async fn get_me(
    ScopedState(state): ScopedState,
    axum::Extension(principal): axum::Extension<Principal>,
) -> Result<Json<Value>, ServerError> {
    let mut view = json!({
        "account_id": state.account_id,
        "subject_id": principal.subject_id,
        "roles": principal.roles,
        "scopes": principal.scopes,
        "auth_method": principal.auth_method,
    });
    // Preserve the legacy response for local and static-token clients.
    if matches!(
        principal.auth_method,
        AuthMethod::OidcJwt | AuthMethod::ExternalGateway
    ) {
        view["tenant_id"] = json!(principal.tenant_id);
        view["workspace_id"] = json!(principal.workspace_id);
    }
    if let Some(home) = state.runtime_home()? {
        view["workspace_root"] = json!(home.workspace);
    }
    Ok(Json(view))
}

pub(crate) async fn list_accounts(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    Ok(Json(json!({
        "accounts": state.accounts.list_accounts(),
    })))
}

pub(crate) async fn create_account(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Json(req): Json<CreateAccountRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    require_owner(&principal)?;
    let (account, token) =
        state
            .accounts
            .create_account(&req.id, req.label, req.secrets, req.inherit_host_secrets)?;
    record_audit(
        &state,
        &principal,
        "account.create",
        &format!("account:{}", req.id),
        AuditOutcome::Allowed,
        BTreeMap::new(),
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "account": account,
            "token": token,
        })),
    ))
}

pub(crate) async fn rotate_account_token(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    let token = state.accounts.rotate_token(&id)?;
    record_audit(
        &state,
        &principal,
        "account.rotate_token",
        &format!("account:{id}"),
        AuditOutcome::Allowed,
        BTreeMap::new(),
    )
    .await;
    Ok(Json(json!({ "id": id, "token": token })))
}

pub(crate) async fn update_account_secrets(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Json(req): Json<UpdateSecretsRequest>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    let account = state
        .accounts
        .update_secrets(&id, req.secrets, req.inherit_host_secrets)
        .await?;
    record_audit(
        &state,
        &principal,
        "account.update_secrets",
        &format!("account:{id}"),
        AuditOutcome::Allowed,
        BTreeMap::new(),
    )
    .await;
    Ok(Json(json!({ "account": account })))
}

pub(crate) async fn delete_account(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<DeleteAccountQuery>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    if query.purge && query.confirm.as_deref() != Some(&id) {
        return Err(ServerError::InvalidRequest(format!(
            "purging account '{id}' is destructive; repeat the request with confirm={id}"
        )));
    }
    state.accounts.revoke_account(&id, query.purge).await?;
    record_audit(
        &state,
        &principal,
        if query.purge {
            "account.purge"
        } else {
            "account.revoke"
        },
        &format!("account:{id}"),
        AuditOutcome::Allowed,
        BTreeMap::from([("purged".into(), Value::Bool(query.purge))]),
    )
    .await;
    Ok(Json(
        json!({ "id": id, "revoked": true, "purged": query.purge }),
    ))
}

#[cfg(test)]
thread_local! {
    static TEST_LIVE_CALL_BACKEND: std::cell::RefCell<
        Option<Arc<dyn crate::live_call::LiveCallBackend>>,
    > = const { std::cell::RefCell::new(None) };
}

/// Override the live-call transport for tests that exercise account-scoped HTTP routes.
#[cfg(test)]
pub(crate) fn set_test_live_call_backend(backend: Arc<dyn crate::live_call::LiveCallBackend>) {
    TEST_LIVE_CALL_BACKEND.with(|slot| *slot.borrow_mut() = Some(backend));
}

#[cfg(test)]
pub(crate) fn test_live_call_backend() -> Option<Arc<dyn crate::live_call::LiveCallBackend>> {
    TEST_LIVE_CALL_BACKEND.with(|slot| slot.borrow().clone())
}

#[allow(dead_code)]
pub(crate) fn noop_audit_sink() -> Arc<dyn AuditSink> {
    Arc::new(NoopAuditSink)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header::AUTHORIZATION, header::CONTENT_TYPE, Request, StatusCode};
    use cuemesh_manifest::ManifestSet;
    use tempfile::tempdir;
    use tower::ServiceExt;

    async fn build_multi_account_app() -> (tempfile::TempDir, AppState, Router) {
        let dir = tempdir().unwrap();
        let manifest_dir = dir.path().join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(
            manifest_dir.join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: local-studio
agents:
  - id: muse
    type: model-api
    name: Muse
    model: muse-wonder-1.0
    entrypoints:
      model:
        base_url: https://api.meta.ai/v1
        token_env: CUEMESH_TEST_ISOLATION_MODEL_KEY
        protocol: responses
    capabilities:
      sessions: supported
"#,
        )
        .unwrap();
        let set = ManifestSet::load(&manifest_dir).unwrap();
        let directory = Directory::new(set);
        let db_path = dir.path().join("cuemesh.db");
        let relational = RelationalStore::open(&db_path).unwrap();
        relational.migrate().await.unwrap();
        let store = Arc::new(relational);
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifest_dir)
            .with_accounts_directory(dir.path().join("accounts"));
        let app = router(state.clone());
        (dir, state, app)
    }

    async fn req_json(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(tok) = token {
            builder = builder.header(AUTHORIZATION, format!("Bearer {tok}"));
        }
        let req = if let Some(b) = body {
            builder
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(b.to_string()))
                .unwrap()
        } else {
            builder.body(Body::empty()).unwrap()
        };
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, val)
    }

    #[tokio::test]
    async fn harness_mutations_require_owner_and_audit_is_account_scoped() {
        let (_dir, state, app) = build_multi_account_app().await;
        let (_, alice) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({"id": "alice"})),
        )
        .await;
        let token = alice["token"].as_str().unwrap();
        let plugins = "/api/v1/harness/plugins";
        let skills = "/api/v1/harness/plugins/skills-provider";
        for (method, path, body) in [
            ("PATCH", skills, Some(json!({"enabled": false}))),
            ("POST", plugins, Some(json!({"id": "test", "name": "test"}))),
            ("DELETE", skills, None),
        ] {
            let (status, _) = req_json(&app, method, path, Some(token), body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method}");
        }
        assert!(state.harness.kernel.is_enabled("skills-provider"));
        let principal = state.accounts.authenticate_token(token).unwrap();
        record_audit(
            &state,
            &principal,
            "test.alice",
            "fixture",
            AuditOutcome::Allowed,
            BTreeMap::new(),
        )
        .await;
        let (status, _) =
            req_json(&app, "PATCH", skills, None, Some(json!({"enabled": false}))).await;
        assert_eq!(status, StatusCode::OK);
        let (status, audit) = req_json(
            &app,
            "GET",
            "/api/v1/harness/audit?limit=1",
            Some(token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(audit["count"], 1);
        assert_eq!(audit["events"][0]["action"], "test.alice");
    }

    #[tokio::test]
    async fn desktop_snapshots_are_scoped_to_the_connected_account() {
        let (_dir, _state, app) = build_multi_account_app().await;
        let (_, account) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({"id":"alpha"})),
        )
        .await;
        let token = Some(account["token"].as_str().unwrap());
        let path = "/api/v1/client/state";
        let (status, _) = req_json(
            &app,
            "POST",
            path,
            token,
            Some(json!({"appName":"studio-alpha"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (_, own) = req_json(&app, "GET", path, token, None).await;
        let (_, other) = req_json(&app, "GET", path, None, None).await;
        assert_eq!(own["connected"], true);
        assert_eq!(other["connected"], false);
        assert!(other["state"].is_null());
    }

    #[tokio::test]
    async fn client_action_results_validate_correlate_and_enforce_auth_and_scope() {
        let (_dir, state, app) = build_multi_account_app().await;
        let (_, account) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({"id":"alpha"})),
        )
        .await;
        let token = Some(account["token"].as_str().unwrap());

        // Snapshot stores appearance and action catalog fields.
        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/state",
            token,
            Some(json!({
                "appName": "DCC Buddy",
                "themePreference": "system",
                "effectiveTheme": "dark",
                "actionCatalogVersion": "1.0.0",
                "actionCatalog": [{ "id": "get_appearance", "callable": true }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (_, snap) = req_json(&app, "GET", "/api/v1/client/state", token, None).await;
        assert_eq!(snap["state"]["themePreference"], "system");
        assert_eq!(snap["state"]["effectiveTheme"], "dark");
        assert_eq!(snap["state"]["actionCatalogVersion"], "1.0.0");
        assert_eq!(snap["state"]["actionCatalog"].as_array().unwrap().len(), 1);

        // Dispatch newly allowlisted actions.
        let (status, dispatched) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions",
            token,
            Some(json!({ "action": "set_appearance", "params": { "theme": "light" } })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let action_id = dispatched["event"]["id"].as_str().unwrap();
        let seq = dispatched["event"]["seq"].as_u64().unwrap();

        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions",
            token,
            Some(json!({ "action": "collapse_side_panels", "params": { "left": true } })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions",
            token,
            Some(json!({ "action": "get_appearance", "params": {} })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions",
            token,
            Some(json!({ "action": "set_appearance", "params": { "theme": "invalid" } })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Unknown actionId is rejected with 404 and never stored.
        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions/result",
            token,
            Some(json!({
                "actionId": "act_unknown_http",
                "seq": 1,
                "action": "get_appearance",
                "ok": true
            })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = req_json(
            &app,
            "GET",
            "/api/v1/client/actions/act_unknown_http/result",
            token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Reject invalid and mismatched receipt payloads.
        let (status, _) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions/result",
            token,
            Some(json!({
                "actionId": action_id,
                "seq": seq + 1,
                "action": "set_appearance",
                "ok": true
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Valid receipt is readable only by the owning account.
        let (status, posted) = req_json(
            &app,
            "POST",
            "/api/v1/client/actions/result",
            token,
            Some(json!({
                "actionId": action_id,
                "seq": seq,
                "action": "set_appearance",
                "ok": true,
                "result": { "preference": "light", "effectiveTheme": "light" }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(posted["ok"], true);

        let result_path = format!("/api/v1/client/actions/{action_id}/result");
        let (status, own_res) = req_json(&app, "GET", &result_path, token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(own_res["result"]["actionId"], action_id);
        assert_eq!(own_res["result"]["result"]["effectiveTheme"], "light");

        let (status, _) = req_json(&app, "GET", &result_path, None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Token-protected router rejects unauthenticated receipt reads/writes.
        let protected_set = ManifestSet::load(&_dir.path().join("manifests")).unwrap();
        let protected_state = AppState::new(
            Directory::new(protected_set),
            state.store.clone(),
            "local",
            "127.0.0.1:0",
            Some("secret-token".into()),
        )
        .unwrap();
        let protected_app = router(protected_state);
        let (status, _) = req_json(
            &protected_app,
            "POST",
            "/api/v1/client/actions/result",
            None,
            Some(json!({
                "actionId": "act_unauth",
                "seq": 1,
                "action": "get_appearance",
                "ok": true
            })),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = req_json(
            &protected_app,
            "GET",
            "/api/v1/client/actions/act_unauth/result",
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn harness_replaces_profile_skill_roots_and_preserves_cli_roots() {
        let (_dir, state, app) = build_multi_account_app().await;
        state.harness.add_skill_dirs(vec!["cli".into()]);
        for (dirs, expected) in [
            (
                json!(["profile", "cli"]),
                vec![PathBuf::from("profile"), PathBuf::from("cli")],
            ),
            (json!([]), vec![PathBuf::from("cli")]),
        ] {
            let (status, _) = req_json(
                &app,
                "PATCH",
                "/api/v1/harness/plugins/skills-provider",
                None,
                Some(json!({"config": {"dirs": dirs}})),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(state.harness.skill_dirs(), expected);
        }
    }

    #[tokio::test]
    async fn mesh_http_and_mcp_share_account_scope_and_relay_admin_is_owner_only() {
        let (_dir, state, app) = build_multi_account_app().await;
        let (status, created) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({"id":"alice","label":"Studio A"})),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let token = Some(created["token"].as_str().unwrap());
        let (status, roster) = req_json(&app, "GET", "/api/v1/mesh/nodes", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(roster["tenant_id"], "alice");
        assert_eq!(roster["nodes"][0]["instance_id"], state.instance_id);
        let (status, rpc) = req_json(
            &app,
            "POST",
            "/mcp",
            token,
            Some(json!({
                "jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":"mesh_list_nodes","arguments":{"tenant_id":"bob"}}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let view = &rpc["result"]["structuredContent"];
        assert_eq!(view["tenant_id"], "alice", "{rpc}");
        assert_eq!(view["nodes"][0]["node_id"], roster["nodes"][0]["node_id"]);
        for (method, path) in [("GET", "status"), ("PUT", "config"), ("POST", "reconnect")] {
            let (status, _) = req_json(
                &app,
                method,
                &format!("/api/v1/relay/{path}"),
                token,
                Some(json!({"tenant_id":"bob"})),
            )
            .await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn accounts_are_strictly_isolated_across_sessions_sql_artifacts_secrets_and_admin() {
        std::env::remove_var("CUEMESH_TEST_ISOLATION_MODEL_KEY");
        let (_dir, state, app) = build_multi_account_app().await;

        // 1. Owner provisions two accounts: alice (with model key) and bob (without)
        let (st, alice_created) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({
                "id": "alice",
                "label": "Alice Work",
                "secrets": { "CUEMESH_TEST_ISOLATION_MODEL_KEY": "sk-alice-only-key" }
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{alice_created}");
        let alice_tok = alice_created["token"].as_str().unwrap().to_string();
        assert!(alice_tok.starts_with(ACCOUNT_TOKEN_PREFIX));

        let (st, bob_created) = req_json(
            &app,
            "POST",
            "/api/v1/accounts",
            None,
            Some(json!({ "id": "bob", "label": "Bob Personal" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{bob_created}");
        let bob_tok = bob_created["token"].as_str().unwrap().to_string();

        // 2. Principal identity & invalid token rejection (never falls through to anonymous!)
        let (st, me) = req_json(&app, "GET", "/api/v1/accounts/me", Some(&alice_tok), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(me["account_id"], "alice");

        let (st, _) = req_json(
            &app,
            "GET",
            "/api/v1/accounts/me",
            Some("cm_acct_alice_forged_invalid_token"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        // 3. Non-owner account cannot administer other accounts
        let (st, _) = req_json(&app, "GET", "/api/v1/accounts", Some(&alice_tok), None).await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        let (st, _) = req_json(
            &app,
            "DELETE",
            "/api/v1/accounts/bob",
            Some(&alice_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        // 4. Per-account model-api secret isolation (alice available=true, bob available=false)
        let (st, alice_agents) =
            req_json(&app, "GET", "/api/v1/agents", Some(&alice_tok), None).await;
        assert_eq!(st, StatusCode::OK);
        let alice_muse = alice_agents["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == "muse")
            .unwrap();
        assert_eq!(alice_muse["available"], true);

        let (st, bob_agents) = req_json(&app, "GET", "/api/v1/agents", Some(&bob_tok), None).await;
        assert_eq!(st, StatusCode::OK);
        let bob_muse = bob_agents["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == "muse")
            .unwrap();
        assert_eq!(bob_muse["available"], false);

        // 5. Session & message isolation
        let (st, alice_sess) = req_json(
            &app,
            "POST",
            "/api/v1/sessions",
            Some(&alice_tok),
            Some(json!({ "agent_id": "muse", "title": "Alice Secret Thread" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{alice_sess}");
        let alice_sid = alice_sess["id"].as_str().unwrap().to_string();

        let (st, _) = req_json(
            &app,
            "POST",
            &format!("/api/v1/sessions/{alice_sid}/messages"),
            Some(&alice_tok),
            Some(json!({ "role": "user", "content": "ALICE_TOP_SECRET_ALPHA" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        // Bob cannot list or access Alice's session or messages
        let (st, bob_sessions) =
            req_json(&app, "GET", "/api/v1/sessions", Some(&bob_tok), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(bob_sessions["sessions"].as_array().unwrap().len(), 0);

        let (st, _) = req_json(
            &app,
            "GET",
            &format!("/api/v1/sessions/{alice_sid}"),
            Some(&bob_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        let (st, _) = req_json(
            &app,
            "GET",
            &format!("/api/v1/sessions/{alice_sid}/messages"),
            Some(&bob_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        // Default owner does not see Alice's isolated session either
        let (st, owner_sessions) = req_json(&app, "GET", "/api/v1/sessions", None, None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(owner_sessions["sessions"].as_array().unwrap().len(), 0);

        // 6. SQLite FTS5 & query_memory_readonly physical isolation!
        let bob_scoped = state.for_account_id("bob").await.unwrap();
        let sql_rows = bob_scoped
            .store
            .query_memory_readonly("SELECT content FROM messages", 100)
            .await
            .unwrap();
        let rows = sql_rows["rows"].as_array().cloned().unwrap_or_default();
        assert!(
            rows.is_empty(),
            "Bob must physically see 0 rows from Alice's SQLite DB, got {sql_rows:?}"
        );

        let fts_hits = bob_scoped
            .store
            .search_messages_fts(None, "ALICE_TOP_SECRET_ALPHA", 10)
            .await
            .unwrap();
        assert!(fts_hits.is_empty());

        // 7. Artifact isolation
        let (st, art) = req_json(
            &app,
            "POST",
            "/api/v1/artifacts",
            Some(&alice_tok),
            Some(json!({
                "title": "Alice Report",
                "html": "<h1>Alice Only</h1>"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{art}");
        let art_id = art["id"].as_str().unwrap().to_string();

        let (st, bob_arts) = req_json(&app, "GET", "/api/v1/artifacts", Some(&bob_tok), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(bob_arts["artifacts"].as_array().unwrap().len(), 0);

        let (st, _) = req_json(
            &app,
            "GET",
            &format!("/api/v1/artifacts/{art_id}"),
            Some(&bob_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        // 8. Relay/Mesh tenant spoofing blocked
        let alice_scoped = state.for_account_id("alice").await.unwrap();
        let mut spoof_headers = HeaderMap::new();
        spoof_headers.insert("x-cuemesh-tenant-id", "bob".parse().unwrap());
        assert_eq!(
            relay::mesh::extract_tenant_id(&spoof_headers, &alice_scoped).unwrap(),
            "alice"
        );

        // 9. Token rotation & revocation
        let (st, rotated) = req_json(
            &app,
            "POST",
            "/api/v1/accounts/alice/rotate-token",
            None,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let new_alice_tok = rotated["token"].as_str().unwrap().to_string();
        let (st, _) = req_json(&app, "GET", "/api/v1/accounts/me", Some(&alice_tok), None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, _) = req_json(
            &app,
            "GET",
            "/api/v1/accounts/me",
            Some(&new_alice_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Purge requires explicit confirmation
        let (st, body) = req_json(
            &app,
            "DELETE",
            "/api/v1/accounts/bob?purge=true",
            None,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
        let (st, _) = req_json(
            &app,
            "DELETE",
            "/api/v1/accounts/bob?purge=true&confirm=bob",
            None,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (st, _) = req_json(&app, "GET", "/api/v1/accounts/me", Some(&bob_tok), None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn scoped_state_is_fail_closed_and_scopes_are_never_shared() {
        let (_dir, state, _app) = build_multi_account_app().await;
        state
            .accounts
            .create_account("carol", None, BTreeMap::new(), false)
            .unwrap();

        let root = state.scope.clone();
        let carol = state.for_account_id("carol").await.unwrap();

        // Every account-private resource must be a distinct allocation.
        assert!(!Arc::ptr_eq(&root, &carol.scope));
        assert!(!Arc::ptr_eq(&root.store, &carol.store));
        assert!(!Arc::ptr_eq(&root.acp_sessions, &carol.acp_sessions));
        assert!(!Arc::ptr_eq(&root.identity_locks, &carol.identity_locks));
        assert!(!Arc::ptr_eq(&root.account_secrets, &carol.account_secrets));
        assert_ne!(root.capability_key, carol.capability_key);
        assert_ne!(root.account_id, carol.account_id);

        // Default keeps host env fallback; an isolated account must not.
        assert!(root.inherits_host_secrets());
        assert!(!carol.inherits_host_secrets());

        // An unknown or revoked account never yields a scope.
        assert!(state.for_account_id("nonexistent").await.is_err());
    }

    #[tokio::test]
    async fn revocation_during_first_open_blocks_publication_and_gateway_retry() {
        let (_dir, state, _app) = build_multi_account_app().await;
        let registry = &state.accounts;
        let (_, token) = registry
            .create_account("cold", None, BTreeMap::new(), false)
            .unwrap();
        let generation = registry.records.read().unwrap()["cold"].generation;
        // Stop at the real post-migration boundary, with no cached scope yet.
        let pending = registry
            .open_env("cold", BTreeMap::new(), false, generation)
            .await
            .unwrap();
        registry.revoke_account("cold", false).await.unwrap();
        assert!(matches!(
            registry.publish_env(pending.clone()).await,
            Err(ServerError::Unauthorized)
        ));
        assert!(!registry.envs.lock().await.contains_key("cold"));
        assert!(registry.authenticate_token(&token).is_none());
        // A gateway app key resolves the account directly, without its bearer token.
        assert!(matches!(
            state.for_account_id("cold").await,
            Err(ServerError::Unauthorized)
        ));
        // Also cover the window between marking revoked and evicting a warm entry.
        registry.envs.lock().await.insert("cold".into(), pending);
        assert!(matches!(
            state.for_account_id("cold").await,
            Err(ServerError::Unauthorized)
        ));
    }

    #[tokio::test]
    async fn stale_generation_cannot_replace_updated_account_scope() {
        let dir = tempdir().unwrap();
        let registry = AccountRegistry::new(Some(dir.path().to_owned()), Uuid::new_v4());
        registry
            .create_account("warm", None, BTreeMap::new(), true)
            .unwrap();
        let old = registry.get_or_open_env("warm").await.unwrap();
        registry
            .update_secrets("warm", BTreeMap::new(), Some(false))
            .await
            .unwrap();
        assert!(matches!(
            registry.publish_env(old.clone()).await,
            Err(ServerError::Unauthorized)
        ));
        let current = registry.get_or_open_env("warm").await.unwrap();
        assert!(Arc::ptr_eq(&old.scope, &current.scope));
        assert!(!current.scope.inherits_host_secrets());
        registry.envs.lock().await.insert("warm".into(), old);
        assert!(matches!(
            registry.get_or_open_env("warm").await,
            Err(ServerError::Unauthorized)
        ));
    }

    #[test]
    fn capability_keys_are_account_separated_and_deterministic() {
        let master = Uuid::new_v4();
        assert_eq!(
            derive_capability_key(master, "alice"),
            derive_capability_key(master, "alice")
        );
        assert_ne!(
            derive_capability_key(master, "alice"),
            derive_capability_key(master, "bob")
        );
        assert_ne!(
            derive_capability_key(master, "alice"),
            derive_capability_key(Uuid::new_v4(), "alice")
        );
    }

    #[test]
    fn provisioning_never_overwrites_unreadable_or_unregistered_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("accounts.json");
        fs::write(&path, b"invalid registry").unwrap();
        let registry = AccountRegistry::new(Some(dir.path().to_owned()), Uuid::new_v4());
        assert!(registry
            .create_account("new", None, BTreeMap::new(), false)
            .is_err());
        assert_eq!(fs::read(&path).unwrap(), b"invalid registry");
        assert!(!dir.path().join("new").exists());
        fs::write(&path, b"[]").unwrap();
        fs::create_dir(dir.path().join("old")).unwrap();
        assert!(registry
            .create_account("old", None, BTreeMap::new(), false)
            .is_err());
        assert!(registry.list_accounts().is_empty());
        assert_eq!(fs::read(&path).unwrap(), b"[]");
        let second = AccountRegistry::new(Some(dir.path().to_owned()), Uuid::new_v4());
        registry
            .create_account("first", None, BTreeMap::new(), false)
            .unwrap();
        let original = fs::read(&path).unwrap();
        assert!(second
            .create_account("other", None, BTreeMap::new(), false)
            .is_err());
        assert_eq!(fs::read(&path).unwrap(), original);
    }

    #[test]
    fn rotation_does_not_publish_before_a_durable_registry_commit() {
        let dir = tempfile::tempdir().unwrap();
        let registry = AccountRegistry::new(Some(dir.path().to_owned()), Uuid::new_v4());
        let (_, token) = registry
            .create_account("first", None, BTreeMap::new(), false)
            .unwrap();
        let path = dir.path().join("accounts.json");
        let original = fs::read(&path).unwrap();
        let lease = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.path().join(".accounts.lock"))
            .unwrap();
        lease.try_lock().unwrap();
        assert!(registry.rotate_token("first").is_err());
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(registry.authenticate_token(&token).is_some());
        drop(lease);
        fs::remove_file(&path).unwrap();
        assert!(registry.rotate_token("first").is_err());
        assert!(!path.exists());
        assert!(registry.authenticate_token(&token).is_some());
        fs::write(&path, original).unwrap();
        let rotated = registry.rotate_token("first").unwrap();
        assert!(registry.authenticate_token(&rotated).is_some());
        assert!(registry.authenticate_token(&token).is_none());
    }

    #[tokio::test]
    async fn stale_writers_cannot_replace_new_accounts_or_purge_their_data() {
        let dir = tempfile::tempdir().unwrap();
        let open = || AccountRegistry::new(Some(dir.path().to_owned()), Uuid::new_v4());
        let active = open();
        let (_, first) = active
            .create_account("first", None, BTreeMap::new(), false)
            .unwrap();
        let stale = open();
        let (_, second) = active
            .create_account("second", None, BTreeMap::new(), false)
            .unwrap();
        let path = dir.path().join("accounts.json");
        let current = fs::read(&path).unwrap();
        assert!(stale.rotate_token("first").is_err());
        assert!(stale
            .update_secrets("first", BTreeMap::new(), Some(true))
            .await
            .is_err());
        assert!(stale.revoke_account("first", true).await.is_err());
        assert_eq!(fs::read(path).unwrap(), current);
        assert!(dir.path().join("first/personal").is_dir());
        assert!(stale.authenticate_token(&first).is_some());
        let reopened = open();
        assert!(reopened.authenticate_token(&first).is_some());
        assert!(reopened.authenticate_token(&second).is_some());
    }

    #[test]
    fn secrets_round_trip_through_encrypted_storage() {
        let mut secrets = BTreeMap::new();
        secrets.insert("MODEL_API_KEY".to_string(), "sk-secret-value".to_string());
        let record =
            |secrets_enc: Option<String>, secrets: BTreeMap<String, String>| AccountRecord {
                id: "alice".into(),
                generation: Uuid::new_v4(),
                label: None,
                token_hash: "x".into(),
                external_revoked_through: None,
                created_at: now(),
                updated_at: now(),
                revoked: false,
                inherit_host_secrets: false,
                secrets_enc,
                secrets,
            };

        // Without a key, encryption is skipped and the plaintext bundle is kept.
        assert!(encrypt_secrets_with(None, &secrets).unwrap().is_none());
        assert_eq!(
            decrypt_secrets_with(None, &record(None, secrets.clone())),
            Some(secrets.clone())
        );

        // A ciphertext is never returned as plaintext without the key.
        let key = Some([7u8; 32]);
        let encoded = encrypt_secrets_with(key, &secrets)
            .unwrap()
            .expect("encrypted");
        assert!(!encoded.contains("sk-secret-value"));
        assert_eq!(
            decrypt_secrets_with(None, &record(Some(encoded.clone()), BTreeMap::new())),
            None
        );
        assert_eq!(
            decrypt_secrets_with(key, &record(Some(encoded.clone()), BTreeMap::new())),
            Some(secrets.clone())
        );

        // A different key must not decrypt it.
        assert_eq!(
            decrypt_secrets_with(
                Some([9u8; 32]),
                &record(Some(encoded.clone()), BTreeMap::new())
            ),
            None
        );

        // A tampered ciphertext must fail authentication.
        let mut raw = BASE64.decode(&encoded).unwrap();
        let last = raw.len() - 40;
        raw[last] ^= 0xff;
        assert_eq!(
            decrypt_secrets_with(key, &record(Some(BASE64.encode(raw)), BTreeMap::new())),
            None
        );

        // An empty bundle never produces ciphertext.
        assert!(encrypt_secrets_with(key, &BTreeMap::new())
            .unwrap()
            .is_none());
    }
}
