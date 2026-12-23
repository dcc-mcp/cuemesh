//! Cooperative handoff for local daemons. The service and supervisor locks
//! remain authoritative. A request alone never makes the supervisor exit.
use crate::database::Database;
use crate::endpoint::{self, Endpoint};
use crate::failure::Failure;
use crate::home::Home;
use crate::supervisor::{SuperviseArgs, SupervisorState};
use cuemesh_lifecycle::is_held;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sidecarkit::ServiceSpec;
use std::cmp::Ordering;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::{sleep, timeout};

pub const TAKEOVER_API_VERSION: &str = "v1";
const POLL: Duration = Duration::from_millis(100);
const DRAIN: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(22);

fn spec(version: &str) -> Result<ServiceSpec, Failure> {
    ServiceSpec::parse("cuemesh", version, 1)
        .map_err(|_| Failure::AlreadyRunning("invalid CueMesh peer version".into()))
}

fn compare(candidate: &str, peer: &str) -> Result<Ordering, Failure> {
    Ok(spec(candidate)?
        .version
        .cmp_precedence(&spec(peer)?.version))
}

/// Serialize discovery through readiness, so concurrent launchers inspect
/// the winning peer instead of sending competing drain requests.
pub fn serialize(home: &Home) -> Result<sidecarkit::SpawnLockGuard, Failure> {
    let layout = spec(env!("CARGO_PKG_VERSION"))?
        .with_runtime_dir(home.service_lock().parent().unwrap())
        .layout();
    let guard = sidecarkit::acquire_spawn_lock(&layout, Duration::from_secs(70))
        .map_err(Failure::runtime)?;
    if guard.path != layout.spawn_lock_path {
        return Err(Failure::runtime("cannot lock this CueMesh home"));
    }
    Ok(guard)
}

pub fn supervised_locally(mode: &str, bind: SocketAddr, owner: Option<u32>) -> bool {
    mode == "local"
        && bind.ip().is_loopback()
        && owner.is_some()
        && owner
            == std::env::var("CUEMESH_SUPERVISOR_PID")
                .ok()
                .and_then(|s| s.parse().ok())
}

/// Compare non-secret launch settings. The supervisor owner is checked
/// separately, and the loopback port may change on upgrade.
/// A database label cannot distinguish PostgreSQL connections.
pub fn scope(args: &SuperviseArgs) -> Option<String> {
    let service = &args.service;
    let (bind, Database::Sqlite(path)) = service.validate().ok()? else {
        return None;
    };
    if service.mode.name() != "local"
        || !bind.ip().is_loopback()
        || std::env::var("CUEMESH_AUTO_UPGRADE").as_deref() == Ok("apply")
    {
        return None;
    }
    let absolute = |p: &Path| std::path::absolute(p).ok();
    let paths = |entries: &[PathBuf]| {
        entries
            .iter()
            .map(|p| absolute(p))
            .collect::<Option<Vec<_>>>()
    };
    let web_dir = service
        .web_dir()
        .map(std::path::absolute)
        .transpose()
        .ok()?;
    let settings = json!([
        absolute(Home::current().root())?,
        absolute(&args.state_file)?,
        absolute(&path)?,
        absolute(&service.dir)?,
        bind.ip(),
        service.profile,
        paths(&service.patches)?,
        paths(&service.skills_dirs)?,
        service.web_enabled(),
        web_dir,
        args.restart_delay_ms,
        args.max_restart_delay_ms,
    ]);
    Some(hex::encode(Sha256::digest(settings.to_string())))
}

pub async fn healthy(ep: &Endpoint, token: Option<&str>) -> bool {
    if !ep.bind.ip().is_loopback()
        || ep.bind.port() == 0
        || ep.token_required != token.is_some()
        || ep.product != "CueMesh"
        || ep.api_version.as_deref() != Some("v1")
        || ep.instance_id.as_deref().is_none_or(str::is_empty)
        || !ep.is_live()
    {
        return false;
    }
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return false;
    };
    let mut req = client.get(format!("http://{}/api/v1/daemon/status", ep.bind));
    if let Some(token) = token {
        req = req.bearer_auth(token);
    }
    let Ok(mut response) = req.send().await else {
        return false;
    };
    if !response.status().is_success() {
        return false;
    }
    let mut data = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if data.len() + chunk.len() <= 8192 => data.extend_from_slice(&chunk),
            Ok(None) => break,
            _ => return false,
        }
    }
    let Ok(status) = serde_json::from_slice::<Value>(&data) else {
        return false;
    };
    status["product"] == "CueMesh"
        && status["status"] == "running"
        && status["owner_authenticated"] == true
        && status["pid"] == ep.pid
        && status["instance_id"] == json!(ep.instance_id)
        && status["version"] == json!(ep.version)
        && status["supervisor_pid"] == json!(ep.supervisor_pid)
        && status["owner_pid"] == json!(ep.owner_pid)
        && status["mode"] == ep.mode
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Request {
    target_supervisor_pid: u32,
    target_worker_pid: u32,
    target_instance_id: String,
    candidate_version: String,
    protocol: String,
    requester: u32,
    scope: String,
    rollback: bool,
}

fn read(path: &Path) -> Option<Request> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

pub enum Decision {
    Adopt(SocketAddr),
    Replace(Request),
}

pub async fn decide(home: &Home, args: &SuperviseArgs) -> Result<Decision, Failure> {
    let incompatible = || {
        Failure::AlreadyRunning(
        "CueMesh daemon is unavailable or incompatible. Check daemon status or stop it explicitly".into(),
    )
    };
    let state = SupervisorState::load(&args.state_file).map_err(|_| incompatible())?;
    let ep = endpoint::read(&home.endpoint()).ok_or_else(incompatible)?;
    let scope = scope(args).ok_or_else(incompatible)?;
    let version = ep.version.as_deref().ok_or_else(incompatible)?;
    if state.product != "CueMesh"
        || state.mode != "local"
        || ep.mode != "local"
        || state.owner_pid != args.service.owner_pid
        || state.takeover_scope.as_ref() != Some(&scope)
        || state.worker_pid != Some(ep.pid)
        || ep.supervisor_pid != Some(state.pid)
        || ep.owner_pid != Some(state.pid)
        || !cuemesh_lifecycle::is_alive(state.pid)
        || ep.takeover_api_version.as_deref() != Some(TAKEOVER_API_VERSION)
        || !is_held(&home.service_lock())?
        || !healthy(&ep, args.service.token()).await
    {
        return Err(incompatible());
    }
    let candidate = env!("CARGO_PKG_VERSION");
    match compare(candidate, version)? {
        Ordering::Less => Err(Failure::AlreadyRunning(format!(
            "CueMesh daemon {version} is newer than {candidate}"
        ))),
        Ordering::Equal => Ok(Decision::Adopt(ep.bind)),
        Ordering::Greater => Ok(Decision::Replace(Request {
            target_supervisor_pid: state.pid,
            target_worker_pid: ep.pid,
            target_instance_id: ep.instance_id.ok_or_else(incompatible)?,
            candidate_version: candidate.into(),
            protocol: TAKEOVER_API_VERSION.into(),
            requester: std::process::id(),
            scope,
            rollback: false,
        })),
    }
}

pub struct Handoff {
    path: PathBuf,
    request: Request,
}

impl Handoff {
    pub async fn begin(home: &Home, lock: &Path, request: Request) -> Result<Self, Failure> {
        let path = home.takeover_request();
        endpoint::write_private_json(&path, &request)?;
        let handoff = Self { path, request };
        timeout(RELEASE, async {
            loop {
                if !is_held(lock)? && !is_held(&home.service_lock())? {
                    return Ok(handoff);
                }
                if read(&handoff.path).as_ref() != Some(&handoff.request) {
                    return Err(Failure::runtime("CueMesh could not drain active tasks"));
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| Failure::runtime("CueMesh did not release both locks for takeover"))?
    }

    pub fn rollback(&mut self, home: &Home, lock: &Path) -> Result<u32, Failure> {
        if is_held(lock)? || is_held(&home.service_lock())? {
            return Err(Failure::runtime(
                "candidate still holds a lock, recovery skipped",
            ));
        }
        self.request.rollback = true;
        endpoint::write_private_json(&self.path, &self.request)?;
        Ok(self.request.target_supervisor_pid)
    }
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if read(&self.path).as_ref() == Some(&self.request) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Only the exact live worker may accept the request and signal EXIT_EVICTED.
pub async fn drain(
    path: PathBuf,
    worker: &cuemesh_server::AppState,
    owner: Option<u32>,
) -> tokio::sync::OwnedRwLockWriteGuard<()> {
    let Ok(scope) = std::env::var("CUEMESH_DAEMON_SCOPE") else {
        return std::future::pending().await;
    };
    loop {
        sleep(POLL).await;
        let Some(req) = read(&path) else { continue };
        if req.protocol != TAKEOVER_API_VERSION
            || req.rollback
            || req.scope != scope
            || Some(req.target_supervisor_pid) != owner
            || req.target_worker_pid != std::process::id()
            || req.target_instance_id != worker.instance_id
            || !cuemesh_lifecycle::is_alive(req.requester)
            || !matches!(
                compare(&req.candidate_version, env!("CARGO_PKG_VERSION")),
                Ok(Ordering::Greater)
            )
        {
            continue;
        }
        let permit = worker.drain_for_takeover(DRAIN).await;
        if read(&path).as_ref() != Some(&req) || !cuemesh_lifecycle::is_alive(req.requester) {
            drop(permit);
            continue;
        }
        if let Some(permit) = permit {
            return permit;
        }
        let _ = std::fs::remove_file(&path);
    }
}

/// The original supervisor retains its launch parameters in memory. It may
/// recover only on an explicit rollback for this worker, never on a timeout.
pub fn eviction(path: &Path, worker: u32) -> Option<Request> {
    let original = read(path)?;
    if original.target_worker_pid != worker
        || original.target_supervisor_pid != std::process::id()
        || original.protocol != TAKEOVER_API_VERSION
        || original.rollback
    {
        return None;
    }
    Some(original)
}

pub async fn rollback_requested(path: &Path, mut original: Request) -> bool {
    timeout(Duration::from_secs(40), async {
        loop {
            sleep(POLL).await;
            if !cuemesh_lifecycle::is_alive(original.requester) {
                return false;
            }
            let Some(current) = read(path) else {
                return false;
            };
            if current.rollback {
                original.rollback = true;
                return current == original;
            }
            if current != original {
                return false;
            }
        }
    })
    .await
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_precedence_includes_prereleases_and_ignores_build_metadata() {
        assert_eq!(compare("0.15.0+ci.2", "0.15.0").unwrap(), Ordering::Equal);
        assert_eq!(
            compare("0.15.0-rc.2", "0.15.0-rc.10").unwrap(),
            Ordering::Less
        );
        assert_eq!(compare("0.15.0", "0.15.0-rc.1").unwrap(), Ordering::Greater);
        assert!(compare("0.15", "0.15.0").is_err());
    }
}
