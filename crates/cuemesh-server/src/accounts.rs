//! Local multi-account isolation on a single CueMesh service.
//!
//! When one local CueMesh server serves two or more accounts (e.g. `personal`
//! and `work`, or multiple external integrations sharing one local daemon), each
//! non-default account is assigned:
//! - A cryptographically random bearer token (`cm_acct_<id>_<secret>`), stored
//!   only as a SHA-256 digest and verified in constant time.
//! - A physically separate SQLite database (`<accounts_dir>/<id>/cuemesh.db`),
//!   eliminating cross-account leaks across sessions, messages, runs, events,
//!   usage, settings, FTS5 search, and `query_memory_readonly`.
//! - A physically separate personal workspace (`<accounts_dir>/<id>/personal/`)
//!   and artifact store (`<accounts_dir>/<id>/artifacts/`).
//! - Isolated in-memory runtime sessions, hot memory, approval queues, identity
//!   locks, SSE broadcast channels, and per-account `model-api` secret overrides.
//!
//! The `"default"` account continues to map directly to the legacy root database
//! and directories so existing single-user local installations require zero
//! configuration or migration.

use super::*;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use cuemesh_core::platform::{AuthMethod, Principal, DEFAULT_WORKSPACE_ID};
use cuemesh_persist::RelationalStore;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};
use subtle::ConstantTimeEq;

pub const ACCOUNT_TOKEN_PREFIX: &str = "cm_acct_";
pub const DEFAULT_ACCOUNT_ID: &str = "default";

#[derive(Clone)]
pub(crate) struct ScopedAppState(pub(crate) AppState);

/// Axum extractor that resolves the request's account-scoped `AppState`.
///
/// The `authenticate` middleware resolves the caller's `Principal` and inserts
/// `ScopedAppState(state.for_principal(&principal))` into request extensions.
/// Handlers extracting `ScopedState(state)` transparently operate against the
/// caller's isolated database, personal workspace, artifact store, and memory.
pub struct ScopedState(pub AppState);

impl FromRequestParts<AppState> for ScopedState {
    type Rejection = ServerError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        if let Some(scoped) = parts.extensions.get::<ScopedAppState>() {
            Ok(ScopedState(scoped.0.clone()))
        } else {
            Ok(ScopedState(state.clone()))
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AccountRecord {
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    token_hash: String,
    created_at: String,
    updated_at: String,
    #[serde(default)]
    revoked: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    secrets: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountPublicView {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub revoked: bool,
    pub secret_keys: Vec<String>,
}

impl From<&AccountRecord> for AccountPublicView {
    fn from(rec: &AccountRecord) -> Self {
        Self {
            id: rec.id.clone(),
            label: rec.label.clone(),
            created_at: rec.created_at.clone(),
            updated_at: rec.updated_at.clone(),
            revoked: rec.revoked,
            secret_keys: rec.secrets.keys().cloned().collect(),
        }
    }
}

pub(crate) struct AccountEnv {
    pub(crate) account_id: String,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) personal_dir: PathBuf,
    pub(crate) artifact_dir: PathBuf,
    pub(crate) artifact_store: Arc<OnceLock<artifacts::store::ArtifactStore>>,
    pub(crate) artifact_events_tx: tokio::sync::broadcast::Sender<Value>,
    pub(crate) artifact_runtime_txs:
        Arc<std::sync::Mutex<HashMap<String, tokio::sync::broadcast::Sender<Value>>>>,
    pub(crate) acp_sessions: Arc<Mutex<HashMap<AcpSessionKey, Arc<Mutex<AcpProcess>>>>>,
    pub(crate) runtime_sessions: session_runtime::Sessions,
    pub(crate) hot_memory: Arc<leader_recall::HotCache>,
    pub(crate) pending_run_approvals: run_approvals::PendingRunApprovals,
    pub(crate) identity_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    pub(crate) secrets: Arc<RwLock<BTreeMap<String, String>>>,
}

pub struct AccountRegistry {
    base_dir: RwLock<Option<PathBuf>>,
    records: RwLock<HashMap<String, AccountRecord>>,
    envs: Mutex<HashMap<String, Arc<AccountEnv>>>,
}

impl AccountRegistry {
    pub fn new(base_dir: Option<PathBuf>) -> Self {
        let resolved_dir = base_dir.or_else(|| {
            std::env::var("CUEMESH_ACCOUNTS_DIR")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        });
        let records = resolved_dir
            .as_deref()
            .and_then(load_records_from_dir)
            .unwrap_or_default();
        Self {
            base_dir: RwLock::new(resolved_dir),
            records: RwLock::new(records),
            envs: Mutex::new(HashMap::new()),
        }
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
        let fallback = std::env::var("LOCALAPPDATA")
            .or_else(|_| std::env::var("USERPROFILE"))
            .or_else(|_| std::env::var("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(".cuemesh")
            .join("accounts");
        if let Ok(mut guard) = self.base_dir.write() {
            *guard = Some(fallback.clone());
        }
        Ok(fallback)
    }

    pub fn authenticate_token(&self, token: &str) -> Option<Principal> {
        if !token.starts_with(ACCOUNT_TOKEN_PREFIX) {
            return None;
        }
        let candidate_hash = sha256_hex(token);
        let guard = self.records.read().ok()?;
        for rec in guard.values() {
            if rec.revoked {
                continue;
            }
            if bool::from(
                rec.token_hash
                    .as_bytes()
                    .ct_eq(candidate_hash.as_bytes()),
            ) {
                return Some(Principal {
                    subject_id: format!("account:{}", rec.id),
                    tenant_id: rec.id.clone(),
                    workspace_id: DEFAULT_WORKSPACE_ID.to_string(),
                    roles: vec!["account-user".into()],
                    scopes: vec!["account:read".into(), "account:write".into()],
                    auth_method: AuthMethod::StaticToken,
                });
            }
        }
        None
    }

    pub fn list_accounts(&self) -> Vec<AccountPublicView> {
        let Ok(guard) = self.records.read() else {
            return Vec::new();
        };
        let mut items: Vec<AccountPublicView> = guard.values().map(AccountPublicView::from).collect();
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

    pub fn create_account(
        &self,
        id: &str,
        label: Option<String>,
        secrets: BTreeMap<String, String>,
    ) -> Result<(AccountPublicView, String), ServerError> {
        validate_account_id(id)?;
        validate_secrets(&secrets)?;
        let base_dir = self.effective_base_dir()?;
        let root_dir = base_dir.join(id);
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
        let record = AccountRecord {
            id: id.to_string(),
            label,
            token_hash: sha256_hex(&plaintext),
            created_at: ts.clone(),
            updated_at: ts,
            revoked: false,
            secrets,
        };
        let view = AccountPublicView::from(&record);
        {
            let mut guard = self
                .records
                .write()
                .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
            if guard.contains_key(id) {
                return Err(ServerError::InvalidRequest(format!(
                    "account '{id}' already exists"
                )));
            }
            guard.insert(id.to_string(), record);
            save_records_to_dir(&base_dir, &guard)?;
        }
        Ok((view, plaintext))
    }

    pub fn rotate_token(&self, id: &str) -> Result<String, ServerError> {
        let base_dir = self.effective_base_dir()?;
        let plaintext = format!(
            "{ACCOUNT_TOKEN_PREFIX}{id}_{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        );
        let mut guard = self
            .records
            .write()
            .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
        let rec = guard
            .get_mut(id)
            .ok_or_else(|| ServerError::NotFound(format!("account '{id}' not found")))?;
        if rec.revoked {
            return Err(ServerError::InvalidRequest(format!(
                "account '{id}' is revoked"
            )));
        }
        rec.token_hash = sha256_hex(&plaintext);
        rec.updated_at = now();
        save_records_to_dir(&base_dir, &guard)?;
        Ok(plaintext)
    }

    pub async fn update_secrets(
        &self,
        id: &str,
        secrets: BTreeMap<String, String>,
    ) -> Result<AccountPublicView, ServerError> {
        validate_secrets(&secrets)?;
        let base_dir = self.effective_base_dir()?;
        let view = {
            let mut guard = self
                .records
                .write()
                .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
            let rec = guard
                .get_mut(id)
                .ok_or_else(|| ServerError::NotFound(format!("account '{id}' not found")))?;
            rec.secrets = secrets.clone();
            rec.updated_at = now();
            let view = AccountPublicView::from(&*rec);
            save_records_to_dir(&base_dir, &guard)?;
            view
        };
        let envs = self.envs.lock().await;
        if let Some(env) = envs.get(id) {
            if let Ok(mut live_secrets) = env.secrets.write() {
                *live_secrets = secrets;
            }
        }
        Ok(view)
    }

    pub async fn revoke_account(&self, id: &str, purge: bool) -> Result<(), ServerError> {
        let base_dir = self.effective_base_dir()?;
        {
            let mut guard = self
                .records
                .write()
                .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
            let rec = guard
                .get_mut(id)
                .ok_or_else(|| ServerError::NotFound(format!("account '{id}' not found")))?;
            rec.revoked = true;
            rec.updated_at = now();
            save_records_to_dir(&base_dir, &guard)?;
        }
        let mut envs = self.envs.lock().await;
        envs.remove(id);
        if purge {
            let root_dir = base_dir.join(id);
            if root_dir.exists() {
                let _ = fs::remove_dir_all(&root_dir);
            }
        }
        Ok(())
    }

    pub(crate) async fn get_or_open_env(
        &self,
        account_id: &str,
    ) -> Result<Arc<AccountEnv>, ServerError> {
        {
            let envs = self.envs.lock().await;
            if let Some(env) = envs.get(account_id) {
                return Ok(env.clone());
            }
        }

        let secrets = {
            let guard = self
                .records
                .read()
                .map_err(|_| ServerError::Unavailable("account registry lock poisoned".into()))?;
            let rec = guard
                .get(account_id)
                .ok_or_else(|| ServerError::Unauthorized)?;
            if rec.revoked {
                return Err(ServerError::Unauthorized);
            }
            rec.secrets.clone()
        };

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

        let db_path = root_dir.join("cuemesh.db");
        let relational = RelationalStore::open(&db_path).map_err(ServerError::Persist)?;
        relational.migrate().await.map_err(ServerError::Persist)?;
        let store: Arc<dyn Store> = Arc::new(relational);
        let (artifact_events_tx, _) = tokio::sync::broadcast::channel(128);
        let env = Arc::new(AccountEnv {
            account_id: account_id.to_string(),
            store,
            personal_dir,
            artifact_dir,
            artifact_store: Arc::new(OnceLock::new()),
            artifact_events_tx,
            artifact_runtime_txs: Arc::new(std::sync::Mutex::new(HashMap::new())),
            acp_sessions: Arc::new(Mutex::new(HashMap::new())),
            runtime_sessions: session_runtime::Sessions::default(),
            hot_memory: Default::default(),
            pending_run_approvals: run_approvals::PendingRunApprovals::default(),
            identity_locks: Arc::new(Mutex::new(HashMap::new())),
            secrets: Arc::new(RwLock::new(secrets)),
        });

        let mut envs = self.envs.lock().await;
        Ok(envs
            .entry(account_id.to_string())
            .or_insert_with(|| env)
            .clone())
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

fn load_records_from_dir(dir: &FsPath) -> Option<HashMap<String, AccountRecord>> {
    let path = dir.join("accounts.json");
    let raw = fs::read_to_string(path).ok()?;
    let list: Vec<AccountRecord> = serde_json::from_str(&raw).ok()?;
    Some(list.into_iter().map(|r| (r.id.clone(), r)).collect())
}

fn save_records_to_dir(
    dir: &FsPath,
    records: &HashMap<String, AccountRecord>,
) -> Result<(), ServerError> {
    fs::create_dir_all(dir).map_err(|err| {
        ServerError::Unavailable(format!("failed to create accounts directory: {err}"))
    })?;
    let mut list: Vec<&AccountRecord> = records.values().collect();
    list.sort_by(|a, b| a.id.cmp(&b.id));
    let body = serde_json::to_string_pretty(&list)?;
    let tmp = dir.join(format!("accounts.{}.tmp", Uuid::new_v4().simple()));
    let target = dir.join("accounts.json");
    fs::write(&tmp, body).map_err(|err| {
        ServerError::Unavailable(format!("failed to write accounts metadata: {err}"))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
    }
    fs::rename(&tmp, &target).map_err(|err| {
        let _ = fs::remove_file(&tmp);
        ServerError::Unavailable(format!("failed to commit accounts metadata: {err}"))
    })?;
    Ok(())
}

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
}

#[derive(Deserialize)]
pub(crate) struct UpdateSecretsRequest {
    secrets: BTreeMap<String, String>,
}

#[derive(Deserialize, Default)]
pub(crate) struct DeleteAccountQuery {
    #[serde(default)]
    purge: bool,
}

pub(crate) async fn get_me(
    axum::Extension(principal): axum::Extension<Principal>,
) -> Json<Value> {
    Json(json!({
        "account_id": principal.tenant_id,
        "subject_id": principal.subject_id,
        "roles": principal.roles,
        "scopes": principal.scopes,
        "auth_method": principal.auth_method,
    }))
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
    let (account, token) = state
        .accounts
        .create_account(&req.id, req.label, req.secrets)?;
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
    Ok(Json(json!({ "id": id, "token": token })))
}

pub(crate) async fn update_account_secrets(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Json(req): Json<UpdateSecretsRequest>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    let account = state.accounts.update_secrets(&id, req.secrets).await?;
    Ok(Json(json!({ "account": account })))
}

pub(crate) async fn delete_account(
    State(state): State<AppState>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<DeleteAccountQuery>,
) -> Result<Json<Value>, ServerError> {
    require_owner(&principal)?;
    state.accounts.revoke_account(&id, query.purge).await?;
    Ok(Json(json!({ "id": id, "revoked": true, "purged": query.purge })))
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
        let (st, _) = req_json(&app, "DELETE", "/api/v1/accounts/bob", Some(&alice_tok), None).await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        // 4. Per-account model-api secret isolation (alice available=true, bob available=false)
        let (st, alice_agents) = req_json(&app, "GET", "/api/v1/agents", Some(&alice_tok), None).await;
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
        let (st, bob_sessions) = req_json(&app, "GET", "/api/v1/sessions", Some(&bob_tok), None).await;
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
            relay::mesh::extract_tenant_id(&spoof_headers, &alice_scoped),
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
        let (st, _) = req_json(&app, "GET", "/api/v1/accounts/me", Some(&new_alice_tok), None).await;
        assert_eq!(st, StatusCode::OK);

        let (st, _) = req_json(
            &app,
            "DELETE",
            "/api/v1/accounts/bob?purge=true",
            None,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (st, _) = req_json(&app, "GET", "/api/v1/accounts/me", Some(&bob_tok), None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }
}
