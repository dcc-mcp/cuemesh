//! In-process Rust SDK and C ABI shared library (`cuemesh_sdk.dll`) for CueMesh.
//!
//! Implements the two-tier **Warm-Daemon Fast Attach + Standalone Embedded Fallback** model:
//! 1. If a resident `cuemesh` daemon is already running for `home` (with a live
//!    `run/cuemesh.endpoint.json` that passes `/healthz` in `< 200 ms` and matches
//!    token policy), `CuemeshEmbedded::attach_or_start` attaches immediately
//!    (`mode = "attached_warm_daemon"`), reusing its pre-warmed `codex app-server`
//!    pool, model discovery cache, and single SQLite writer.
//! 2. Otherwise (zero external `cuemesh.exe` required!), `cuemesh-sdk` boots
//!    `cuemesh-server` directly in-process on `127.0.0.1:0` inside the host's
//!    Tokio runtime (`mode = "embedded_in_process"`), migrating SQLite and
//!    returning the live endpoint URL + bearer token in milliseconds.

pub mod abi;
pub mod realtime;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cuemesh_core::Directory;
use cuemesh_manifest::{ComposeError, ManifestSet, TeamManifest, TeamMetadata};
use cuemesh_persist::SqliteStore;
use cuemesh_server::{serve_until_ready, AppState};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

pub const ABI_MAJOR: u16 = 1;
pub const ABI_MINOR: u16 = 0;
pub const ABI_PATCH: u16 = 0;

/// Startup configuration for `CuemeshEmbedded::attach_or_start`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EmbeddedConfig {
    /// CueMesh home directory (`data/cuemesh.db`, `manifests/`, `workspace/`, `run/`).
    /// Defaults to `CUEMESH_HOME` or `~/.cuemesh`.
    pub home: Option<PathBuf>,
    /// Optional explicit manifests directory (e.g., narrow voice-planner manifest).
    pub manifests_dir: Option<PathBuf>,
    /// Optional explicit bearer token; generated randomly if omitted for embedded mode.
    pub token: Option<String>,
    /// Optional existing daemon token when attaching to a token-protected resident daemon.
    pub attach_token: Option<String>,
    /// When `true` (default), try attaching to a live resident `cuemesh` daemon first
    /// to reuse its warm ACP/model cache before starting an embedded server.
    pub prefer_warm_daemon: Option<bool>,
    /// Optional bind address for embedded mode (default `127.0.0.1:0`).
    pub bind: Option<String>,
    /// Optional owner PID metadata.
    pub owner_pid: Option<u32>,
    /// Optional loopback HTTP request timeout in seconds for the C ABI client (default `300`).
    pub http_timeout_secs: Option<u64>,
}

/// Active connection metadata returned by `CuemeshEmbedded`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddedEndpoint {
    pub url: String,
    pub bind: String,
    pub token: String,
    pub mode: String,
    pub instance_id: Option<String>,
    pub warm_daemon_pid: Option<u32>,
}

#[derive(Deserialize)]
struct EndpointRecord {
    product: String,
    pid: u32,
    bind: SocketAddr,
    token_required: bool,
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    process_start_time: Option<u64>,
}

impl EndpointRecord {
    fn is_live(&self) -> bool {
        self.product == "CueMesh"
            && cuemesh_lifecycle::is_same_process_alive(self.pid, self.process_start_time)
    }
}

/// Handle to either an attached warm resident daemon or an in-process embedded
/// `cuemesh-server` instance. Dropping this handle gracefully shuts down an
/// embedded server (and leaves an attached external daemon untouched).
pub struct CuemeshEmbedded {
    endpoint: EmbeddedEndpoint,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: Option<JoinHandle<()>>,
}

impl CuemeshEmbedded {
    /// Attach to a live resident `cuemesh` warm daemon if compatible and enabled,
    /// or start `cuemesh-server` directly in-process with zero external `cuemesh.exe`.
    pub async fn attach_or_start(config: EmbeddedConfig) -> Result<Self, String> {
        let home = resolve_home(config.home.as_deref());
        let try_warm = config.prefer_warm_daemon.unwrap_or(true) && config.manifests_dir.is_none();

        if try_warm {
            if let Some(attached) =
                try_attach_warm_daemon(&home, config.attach_token.as_deref()).await
            {
                return Ok(Self {
                    endpoint: attached,
                    shutdown_tx: None,
                    server_task: None,
                });
            }
        }

        start_embedded_in_process(&home, config).await
    }

    #[must_use]
    pub fn endpoint(&self) -> &EmbeddedEndpoint {
        &self.endpoint
    }

    #[must_use]
    pub fn url(&self) -> &str {
        &self.endpoint.url
    }

    #[must_use]
    pub fn token(&self) -> &str {
        &self.endpoint.token
    }

    #[must_use]
    pub fn is_embedded(&self) -> bool {
        self.server_task.is_some()
    }

    /// Gracefully shut down an embedded in-process server (no-op for attached warm daemon).
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.server_task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for CuemeshEmbedded {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

fn resolve_home(explicit: Option<&Path>) -> PathBuf {
    if let Some(dir) = explicit {
        return dir.to_path_buf();
    }
    if let Some(env_home) = std::env::var_os("CUEMESH_HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(env_home);
    }
    let base = if cfg!(windows) {
        std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))
    } else {
        std::env::var_os("HOME")
    };
    base.map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".cuemesh")
}

async fn try_attach_warm_daemon(
    home: &Path,
    attach_token: Option<&str>,
) -> Option<EmbeddedEndpoint> {
    let ep_path = home.join("run").join("cuemesh.endpoint.json");
    let raw = std::fs::read(&ep_path).ok()?;
    let rec: EndpointRecord = serde_json::from_slice(&raw).ok()?;
    if !rec.is_live() || !rec.bind.ip().is_loopback() {
        return None;
    }
    if rec.token_required && attach_token.map(str::trim).unwrap_or("").is_empty() {
        return None;
    }

    let url = format!("http://{}", rec.bind);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(250))
        .build()
        .ok()?;
    let mut req = client.get(format!("{url}/api/v1/daemon/status"));
    let tok = attach_token.unwrap_or("").trim().to_owned();
    if !tok.is_empty() {
        req = req.bearer_auth(&tok);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let status: serde_json::Value = resp.json().await.ok()?;
    let live_pid = status.get("pid").and_then(serde_json::Value::as_u64)?;
    if live_pid != u64::from(rec.pid) {
        return None;
    }
    if let Some(expected_instance) = rec.instance_id.as_deref() {
        let live_instance = status
            .get("instance_id")
            .and_then(serde_json::Value::as_str)?;
        if live_instance != expected_instance {
            return None;
        }
    }
    Some(EmbeddedEndpoint {
        url,
        bind: rec.bind.to_string(),
        token: tok,
        mode: "attached_warm_daemon".into(),
        instance_id: rec.instance_id,
        warm_daemon_pid: Some(rec.pid),
    })
}

fn load_manifest_set(manifests_dir: &Path, allow_empty: bool) -> Result<ManifestSet, String> {
    match ManifestSet::load(manifests_dir) {
        Ok(set) => Ok(set),
        Err(ComposeError::DirectoryMissing(_) | ComposeError::NoManifests(_)) if allow_empty => {
            std::fs::create_dir_all(manifests_dir)
                .map_err(|e| format!("create manifests dir: {e}"))?;
            Ok(ManifestSet {
                files: Vec::new(),
                team: TeamManifest {
                    api_version: cuemesh_manifest::API_VERSION.into(),
                    kind: cuemesh_manifest::TEAM_KIND.into(),
                    metadata: TeamMetadata {
                        name: Some("CueMesh Embedded".into()),
                        ..TeamMetadata::default()
                    },
                    ..TeamManifest::default()
                },
            })
        }
        Err(err) => Err(format!(
            "load manifests from {}: {err}",
            manifests_dir.display()
        )),
    }
}

async fn start_embedded_in_process(
    home: &Path,
    config: EmbeddedConfig,
) -> Result<CuemeshEmbedded, String> {
    let default_manifests = home.join("manifests");
    let manifests_dir = config
        .manifests_dir
        .clone()
        .unwrap_or_else(|| default_manifests.clone());
    let allow_empty = config.manifests_dir.is_none();
    let directory = load_manifest_set(&manifests_dir, allow_empty)?;
    let automatic = directory.files.is_empty();

    let lock_path = home.join("run").join("cuemesh.service.lock");
    if let Some(parent) = lock_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create run dir: {e}"))?;
    }
    let service_lock = cuemesh_lifecycle::InstanceLock::acquire(&lock_path).map_err(|err| {
        format!(
            "cannot acquire service lock {}: {err} (another CueMesh service may already own this home; supply attach_token to attach or use a separate home)",
            lock_path.display()
        )
    })?;

    let db_path = home.join("data").join("cuemesh.db");
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create db dir: {e}"))?;
    }
    cuemesh_persist::set_embedded_normal_synchronous(true);
    let store = Arc::new(
        SqliteStore::open(&db_path)
            .map_err(|e| format!("open sqlite {}: {e}", db_path.display()))?,
    );

    let bind_str = config
        .bind
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("127.0.0.1:0");
    let bind_addr: SocketAddr = bind_str
        .parse()
        .map_err(|e| format!("invalid bind address `{bind_str}`: {e}"))?;
    if !bind_addr.ip().is_loopback() {
        return Err("embedded cuemesh-sdk only binds loopback addresses".into());
    }

    let token = config
        .token
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()));

    let mut state = AppState::new(
        Directory::new(directory),
        store,
        "local",
        bind_addr.to_string(),
        Some(token.clone()),
    )
    .map_err(|e| format!("initialize AppState: {e}"))?
    .with_backup_directory(home.join("backups"))
    .with_accounts_directory(home.join("accounts"))
    .with_runtimes_directory(home.join("runtimes"))
    .with_owner_pid(config.owner_pid.or_else(|| Some(std::process::id())));
    if std::env::var_os("CUEMESH_ARTIFACTS_DIR").is_none_or(|v| v.is_empty()) {
        state = state.with_artifact_directory(home.join("artifacts"));
    }

    if let Ok(canon) = std::fs::canonicalize(&manifests_dir) {
        state = state.with_manifest_directory(canon);
    }
    if automatic {
        let workspace = home.join("workspace");
        std::fs::create_dir_all(&workspace).map_err(|e| format!("create workspace dir: {e}"))?;
        state = state.with_local_runtime_defaults(workspace);
    }

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let (ready_tx, ready_rx) = oneshot::channel::<Result<(SocketAddr, String), String>>();

    let task = tokio::spawn(async move {
        let _service_lock = service_lock;
        let mut ready_slot = Some(ready_tx);
        let res = serve_until_ready(
            async move { TcpListener::bind(bind_addr).await },
            state,
            async move {
                let _ = shutdown_rx.await;
            },
            |st, bound_addr| {
                if let Some(tx) = ready_slot.take() {
                    let _ = tx.send(Ok((bound_addr, st.instance_id.clone())));
                }
                Ok(())
            },
        )
        .await;
        if let Err(err) = res {
            if let Some(tx) = ready_slot.take() {
                let _ = tx.send(Err(format!("embedded cuemesh server failed: {err}")));
            }
        }
    });

    let (bound_addr, instance_id) = tokio::time::timeout(Duration::from_secs(15), ready_rx)
        .await
        .map_err(|_| "embedded cuemesh startup timed out after 15s".to_owned())?
        .map_err(|_| "embedded cuemesh task terminated before binding".to_owned())??;

    Ok(CuemeshEmbedded {
        endpoint: EmbeddedEndpoint {
            url: format!("http://{bound_addr}"),
            bind: bound_addr.to_string(),
            token,
            mode: "embedded_in_process".into(),
            instance_id: Some(instance_id),
            warm_daemon_pid: None,
        },
        shutdown_tx: Some(shutdown_tx),
        server_task: Some(task),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn embedded_server_starts_serves_healthz_and_shuts_down_without_exe() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let embedded = CuemeshEmbedded::attach_or_start(EmbeddedConfig {
            home: Some(tmp.path().to_path_buf()),
            prefer_warm_daemon: Some(false),
            ..Default::default()
        })
        .await
        .expect("start embedded cuemesh");

        assert_eq!(embedded.endpoint().mode, "embedded_in_process");
        assert!(embedded.is_embedded());
        assert!(!embedded.token().is_empty());

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let resp = client
            .get(format!("{}/api/v1/daemon/status", embedded.url()))
            .bearer_auth(embedded.token())
            .send()
            .await
            .expect("GET /api/v1/daemon/status");
        assert!(resp.status().is_success());

        embedded.shutdown().await;
    }

    #[tokio::test]
    async fn embedded_server_rejects_second_instance_on_same_home() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = CuemeshEmbedded::attach_or_start(EmbeddedConfig {
            home: Some(tmp.path().to_path_buf()),
            prefer_warm_daemon: Some(false),
            ..Default::default()
        })
        .await
        .expect("first embedded cuemesh");

        let err = CuemeshEmbedded::attach_or_start(EmbeddedConfig {
            home: Some(tmp.path().to_path_buf()),
            prefer_warm_daemon: Some(false),
            ..Default::default()
        })
        .await
        .err()
        .expect("second instance on same home must fail");
        assert!(
            err.contains("service lock"),
            "expected service lock contention error, got: {err}"
        );

        first.shutdown().await;

        let after_stop = CuemeshEmbedded::attach_or_start(EmbeddedConfig {
            home: Some(tmp.path().to_path_buf()),
            prefer_warm_daemon: Some(false),
            ..Default::default()
        })
        .await
        .expect("restarting after clean shutdown should release lock");
        after_stop.shutdown().await;
    }
}
