//! Scoped, version-aware startup arbitration for local CueMesh daemons.
//!
//! Built on Sidecar Kit's peer comparison and control-plane primitives, with
//! CueMesh's per-home service lock as the authoritative writer token. The
//! arbitration scope is the canonical `CUEMESH_HOME` plus the HTTP API protocol
//! generation: independent homes never contend, and incompatible protocol
//! generations never evict one another. Same-version peers adopt the healthy
//! writer, older candidates yield to newer ones, and strictly newer candidates
//! request a graceful drain before acquiring the older service's lock.

use crate::database::Database;
use crate::endpoint::{self, Endpoint};
use crate::failure::Failure;
use crate::home::Home;
use cuemesh_lifecycle::{is_alive, InstanceLock, LockError};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use sidecarkit::identity::{ShutdownReason, EXIT_EVICTED};
use sidecarkit::transport::{ControlTransport, IpcKitControlTransport};
use sidecarkit::{compare_peers, ElectionPolicy, PeerComparison, PeerIdentity, ServiceSpec};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Protocol generation carried in every negotiated peer identity and lease.
/// Breaking changes to the HTTP API or discovery documents bump this value.
pub const PROTOCOL_MAJOR: u32 = 1;
/// Highest SQLite schema version this binary can safely recover from.
pub const SUPPORTED_STATE_SCHEMA: u32 = 2;
const SERVICE_NAME: &str = "cuemesh";

/// How long a candidate waits for an evicted peer to drain and release its lock.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(6);
const LOCK_WAIT_TIMEOUT: Duration = Duration::from_secs(4);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(40);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Negotiation fields persisted beside the per-home service lock.
///
/// Legacy peers without a lease cannot negotiate takeover and require a
/// controlled stop/start rather than a forced kill.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    pub identity: PeerIdentity,
    pub home: String,
    pub protocol_major: u32,
    pub pid: u32,
    pub supervisor_pid: Option<u32>,
    pub version: String,
    pub api_version: String,
    pub state_schema: u32,
}

impl Lease {
    pub fn for_service(
        home: &Home,
        pid: u32,
        supervisor_pid: Option<u32>,
        version: &str,
    ) -> Result<Self, Failure> {
        let mut identity = spec_for(home, version).current_identity();
        identity.version = version.parse().map_err(Failure::configuration)?;
        identity.pid = pid;
        identity.protocol_major = PROTOCOL_MAJOR;
        identity.extra = BTreeMap::from([("cuemesh_role".into(), "service".into())]);
        Ok(Self {
            identity,
            home: canonical(home),
            protocol_major: PROTOCOL_MAJOR,
            pid,
            supervisor_pid,
            version: version.into(),
            api_version: "v1".into(),
            state_schema: SUPPORTED_STATE_SCHEMA,
        })
    }

    pub fn load(path: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn compatible_with(&self, home: &Home) -> bool {
        self.protocol_major == PROTOCOL_MAJOR
            && self.identity.protocol_major == PROTOCOL_MAJOR
            && self.api_version == "v1"
            && same_home(&self.home, &canonical(home))
    }
}

/// The decision for a candidate starting in `home`.
#[derive(Debug)]
pub enum Decision {
    /// No compatible live writer exists; the candidate owns the service lock.
    Start { lock: InstanceLock },
    /// The same version already serves this scope; adopt it and exit cleanly.
    #[allow(dead_code)]
    Adopt(PeerIdentity),
    /// A newer version already serves this scope; yield without touching it.
    #[allow(dead_code)]
    Yield(PeerIdentity),
    /// An older compatible version drained and released its lock; the
    /// candidate continues to hold the service lock.
    TookOver { evicted: u32, lock: InstanceLock },
}

/// The result of startup arbitration, holding the service lock when started.
#[derive(Debug)]
pub struct Arbitration {
    decision: Decision,
    /// The lease-backed identity of an evicted peer, when recovery is needed.
    evicted_lease: Option<Lease>,
}

impl Arbitration {
    pub fn evicted_lease(&self) -> Option<&Lease> {
        self.evicted_lease.as_ref()
    }
}

impl Arbitration {
    #[cfg(test)]
    pub fn decision(&self) -> &Decision {
        &self.decision
    }

    pub fn into_decision(self) -> Decision {
        self.decision
    }
}

/// Paths used for scoped negotiation inside `home/run`.
pub fn paths(home: &Home) -> (PathBuf, PathBuf) {
    let run = home.root().join("run");
    (
        run.join("cuemesh.service.lock"),
        run.join("cuemesh.service.lease.json"),
    )
}

/// Control endpoint bound to this exact home and protocol generation.
///
/// On Windows, `ipckit` maps endpoint names to global named pipes
/// (`\\.\pipe\...`), so the endpoint embeds a hash of the canonical home path:
/// independent homes never share a control channel. Unix uses a socket inside
/// the home's `run` directory, which is already isolated by the filesystem.
pub fn control_endpoint(home: &Home) -> String {
    let base = if cfg!(windows) {
        let digest = sha2::Sha256::digest(canonical(home).as_bytes());
        let short: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
        format!("cuemesh-v{PROTOCOL_MAJOR}-{short}")
    } else {
        home.root()
            .join("run")
            .join(format!("cuemesh-v{PROTOCOL_MAJOR}.ctl.sock"))
            .to_string_lossy()
            .into_owned()
    };
    if base.ends_with(".sock") {
        base
    } else {
        format!("{base}-ctl")
    }
}

/// Sidecar Kit spec bound to this home and protocol generation.
pub fn spec_for(home: &Home, version: &str) -> ServiceSpec {
    ServiceSpec::parse(SERVICE_NAME, version, PROTOCOL_MAJOR)
        .expect("the built-in service specification is valid")
        .with_runtime_dir(home.root().join("run"))
        .with_endpoint(control_endpoint(home))
}

/// Sidecar Kit election policy for CueMesh: explicit drain only, no force-kill.
pub fn policy() -> ElectionPolicy {
    ElectionPolicy {
        probe_timeout: PROBE_TIMEOUT,
        drain_timeout: DRAIN_TIMEOUT,
        lock_acquire_timeout: LOCK_WAIT_TIMEOUT,
        ..ElectionPolicy::default()
    }
}

fn canonical(home: &Home) -> String {
    std::fs::canonicalize(home.root())
        .unwrap_or_else(|_| home.root().to_owned())
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_owned()
}

fn same_home(left: &str, right: &str) -> bool {
    left == right
        || std::fs::canonicalize(left)
            .ok()
            .is_some_and(|path| path.to_string_lossy().trim_start_matches(r"\\?\") == right)
        || std::fs::canonicalize(right)
            .ok()
            .is_some_and(|path| path.to_string_lossy().trim_start_matches(r"\\?\") == left)
}

fn protocol_of(api_version: Option<&str>) -> Option<u32> {
    match api_version {
        Some("v1") => Some(PROTOCOL_MAJOR),
        _ => None,
    }
}

/// The live negotiated peer for this exact home and protocol generation.
#[derive(Debug)]
struct Peer {
    identity: PeerIdentity,
    lease: Lease,
}

/// Read the live peer for this exact home and protocol generation.
fn live_peer(home: &Home, transport: &dyn ControlTransport) -> Result<Option<Peer>, Failure> {
    let (_, lease_path) = paths(home);
    let lease = match Lease::load(&lease_path) {
        Some(lease) if lease.compatible_with(home) => lease,
        _ => return Ok(None),
    };
    let endpoint = endpoint::read(&home.endpoint());
    if endpoint
        .as_ref()
        .is_some_and(|entry| protocol_of(entry.api_version.as_deref()) != Some(PROTOCOL_MAJOR))
    {
        return Ok(None);
    }
    if !is_alive(lease.pid) {
        return Ok(None);
    }
    if let Some(ref entry) = endpoint {
        if entry.pid != lease.pid {
            return Ok(None);
        }
    }
    let control = control_endpoint(home);
    let Some(probed) = transport.probe(&control, PROBE_TIMEOUT) else {
        return Ok(None);
    };
    if probed.protocol_major != PROTOCOL_MAJOR
        || probed.pid != lease.pid
        || probed.version.to_string() != lease.version
    {
        return Ok(None);
    }
    Ok(Some(Peer {
        identity: probed,
        lease,
    }))
}

/// Decide whether a candidate starting in `home` may write, adopt, or yield.
pub fn arbitrate(
    home: &Home,
    version: &str,
    database: Option<&Database>,
) -> Result<Arbitration, Failure> {
    arbitrate_with(
        home,
        &IpcKitControlTransport::new(),
        std::process::id(),
        Some(version),
        database,
    )
}

/// The core arbitration state machine, with injectable control transport.
/// `candidate_version` and `candidate_pid` identify the starting process.
pub fn arbitrate_with(
    home: &Home,
    transport: &dyn ControlTransport,
    candidate_pid: u32,
    candidate_version: Option<&str>,
    database: Option<&Database>,
) -> Result<Arbitration, Failure> {
    let (lock_path, lease_path) = paths(home);
    let version = candidate_version.unwrap_or(env!("CARGO_PKG_VERSION"));
    let control = control_endpoint(home);
    let mut local = spec_for(home, version).current_identity();
    local.pid = candidate_pid;
    let policy = policy();

    if let Some(peer) = live_peer(home, transport)? {
        match compare_peers(&local, &peer.identity, &policy) {
            Err(sidecarkit::SidecarError::ProtocolMismatch { .. }) => {
                return Err(incompatible_conflict(&lock_path));
            }
            Ok(PeerComparison::YieldToNewer) => {
                return Ok(Arbitration {
                    decision: Decision::Yield(peer.identity),
                    evicted_lease: None,
                });
            }
            Ok(PeerComparison::Adopt) => {
                return Ok(Arbitration {
                    decision: Decision::Adopt(peer.identity),
                    evicted_lease: None,
                });
            }
            Ok(PeerComparison::DevTakeover) | Err(_) => {
                return Err(incompatible_conflict(&lock_path));
            }
            Ok(PeerComparison::EvictOlder) => {
                // Check state compatibility before asking a healthy older
                // writer to drain, so an incompatible schema never causes
                // an unnecessary eviction.
                if let Some(database) = database {
                    recovery_is_safe(database)?;
                }
                let reason = eviction_reason(&local.version.to_string(), candidate_pid);
                let accepted = transport
                    .request_shutdown(
                        &control,
                        reason,
                        DRAIN_TIMEOUT,
                        PROBE_TIMEOUT.max(Duration::from_millis(250)),
                    )
                    .unwrap_or(false);
                // An immediate rejection means the peer refused shutdown;
                // fail closed instead of waiting out the full drain timeout.
                if !accepted {
                    return Err(Failure::AlreadyRunning(format!(
                        "the older CueMesh service (pid {}) refused graceful takeover; stop it explicitly",
                        peer.identity.pid
                    )));
                }
                let mut exited = !is_alive(peer.identity.pid);
                let deadline = Instant::now() + DRAIN_TIMEOUT;
                while !exited && Instant::now() < deadline {
                    std::thread::sleep(LOCK_RETRY_INTERVAL);
                    exited = !is_alive(peer.identity.pid);
                }
                if !exited {
                    return Err(Failure::AlreadyRunning(format!(
                        "the older CueMesh service (pid {}) did not drain within {}ms; stop it explicitly",
                        peer.identity.pid,
                        DRAIN_TIMEOUT.as_millis()
                    )));
                }
                endpoint::withdraw(&home.endpoint(), peer.identity.pid);
                clear_lease(home, peer.identity.pid);
                // Take the OS-guarded lock only after the old writer has exited,
                // then hand it directly to the caller with no TOCTOU window.
                let lock = match acquire_with_wait(&lock_path, LOCK_WAIT_TIMEOUT) {
                    Ok(lock) => lock,
                    Err(_) => return Err(legacy_conflict(&lock_path)),
                };
                return Ok(Arbitration {
                    decision: Decision::TookOver {
                        evicted: peer.identity.pid,
                        lock,
                    },
                    evicted_lease: Some(peer.lease),
                });
            }
        }
    }

    let lock = match acquire_with_wait(&lock_path, LOCK_WAIT_TIMEOUT) {
        Ok(lock) => lock,
        Err(LockError::Held) => {
            return Err(if lease_incompatible(home) {
                incompatible_conflict(&lock_path)
            } else {
                legacy_conflict(&lock_path)
            })
        }
        Err(error) => return Err(Failure::lock(error, "A CueMesh service", &lock_path)),
    };

    if let Some(existing) = Lease::load(&lease_path) {
        if !existing.compatible_with(home) {
            return Err(incompatible_conflict(&lock_path));
        }
    }

    Ok(Arbitration {
        decision: Decision::Start { lock },
        evicted_lease: None,
    })
}

/// The current SQLite schema version of `home`'s database, when readable.
pub fn state_schema(database_path: &Path) -> Option<u32> {
    if !database_path.exists() {
        return Some(SUPPORTED_STATE_SCHEMA);
    }
    let connection = rusqlite::Connection::open_with_flags(
        database_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .ok()?;
    let version: i32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .ok()?;
    u32::try_from(version).ok()
}

/// Whether a candidate may safely start from `database`'s existing state.
pub fn recovery_is_safe(database: &Database) -> Result<(), Failure> {
    match database {
        Database::Sqlite(path) => match state_schema(path) {
            Some(schema) if schema <= SUPPORTED_STATE_SCHEMA => Ok(()),
            Some(schema) => Err(Failure::runtime(format!(
                "CueMesh state schema {schema} is newer than supported schema {SUPPORTED_STATE_SCHEMA}; refusing unsafe recovery"
            ))),
            None => Err(Failure::runtime(format!(
                "cannot verify the CueMesh state schema at {}; refusing unsafe recovery",
                path.display()
            ))),
        },
        // Schema compatibility is a SQLite recovery guard; Postgres migrations
        // are owned by the server layer.
        Database::Postgres(_) => Ok(()),
    }
}

/// Whether an on-disk lease or endpoint forbids takeover because its protocol
/// generation is incompatible with this binary. Used to distinguish an
/// incompatible holder from a legacy one when the OS lock is held.
fn lease_incompatible(home: &Home) -> bool {
    let (_, lease_path) = paths(home);
    if let Some(lease) = Lease::load(&lease_path) {
        if lease.protocol_major != PROTOCOL_MAJOR
            || lease.identity.protocol_major != PROTOCOL_MAJOR
            || lease.api_version != "v1"
            || !same_home(&lease.home, &canonical(home))
        {
            return true;
        }
    }
    endpoint::read(&home.endpoint())
        .is_some_and(|entry| protocol_of(entry.api_version.as_deref()).is_none())
}

/// Ownership of the per-home service lock after startup arbitration.
#[derive(Debug)]
pub struct StartupLease {
    pub lock: InstanceLock,
    /// Set only after taking over an older writer; used if readiness fails.
    pub evicted: Option<Lease>,
}

/// Handle a candidate's startup arbitration outcome.
///
/// Returns `Ok(Some(lease))` when the caller owns the service lock, or
/// `Ok(None)` after adopting/yielding to an existing valid writer.
pub fn resolve_startup(
    home: &Home,
    version: &str,
    database: &Database,
) -> Result<Option<StartupLease>, Failure> {
    let arbitration = arbitrate(home, version, Some(database))?;
    let evicted = arbitration.evicted_lease().cloned();
    match arbitration.into_decision() {
        Decision::Start { lock } => Ok(Some(StartupLease { lock, evicted: None })),
        Decision::TookOver { evicted: pid, lock } => {
            recovery_is_safe(database)?;
            println!("CueMesh took over this CUEMESH_HOME from pid {pid}");
            Ok(Some(StartupLease { lock, evicted }))
        }
        Decision::Adopt(peer) => {
            if !is_alive(peer.pid) || !endpoint_of(home).is_some_and(|e| e.pid == peer.pid) {
                return Err(legacy_conflict(&paths(home).0));
            }
            println!(
                "CueMesh version {} is already serving this CUEMESH_HOME (pid {}); adopting it",
                peer.version, peer.pid
            );
            Ok(None)
        }
        Decision::Yield(peer) => {
            println!(
                "CueMesh version {} is serving this CUEMESH_HOME (pid {}); yielding",
                peer.version, peer.pid
            );
            Ok(None)
        }
    }
}

/// Restore the previous compatible worker when a candidate fails to become
/// ready after a takeover. Returns the child handle to wait on, if any.
pub fn recover_previous_worker(
    home: &Home,
    previous: &Lease,
    database: &Database,
) -> Result<Option<std::process::Child>, Failure> {
    recovery_is_safe(database)?;
    if !is_alive(previous.pid) {
        return Ok(None);
    }
    let executable = std::env::current_exe().map_err(Failure::runtime)?;
    let child = std::process::Command::new(executable)
        .args([
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--database",
            &database.label(),
        ])
        .env("CUEMESH_HOME", home.root())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|error| {
            Failure::runtime(format!(
                "cannot restart the previous CueMesh service (pid {}): {error}",
                previous.pid
            ))
        })?;
    Ok(Some(child))
}

fn endpoint_of(home: &Home) -> Option<Endpoint> {
    endpoint::read(&home.endpoint()).filter(Endpoint::is_live)
}

/// The PID of a newer supervisor taking over `home` while `worker_pid` is
/// still starting. Used by an older supervisor to avoid respawning its worker
/// after a takeover by another process tree.
pub fn active_supervisor(home: &Home, worker_pid: u32) -> Option<u32> {
    let (_, lease_path) = paths(home);
    let lease = Lease::load(&lease_path)?;
    if !lease.compatible_with(home) || lease.pid == worker_pid || !is_alive(lease.pid) {
        return None;
    }
    let entry = endpoint_of(home)?;
    if entry.pid != lease.pid || entry.supervisor_pid.is_none() {
        return None;
    }
    lease
        .supervisor_pid
        .filter(|pid| *pid != std::process::id())
}

fn legacy_conflict(lock_path: &Path) -> Failure {
    Failure::AlreadyRunning(format!(
        "a CueMesh service is already running for this CUEMESH_HOME ({} is held); stop it explicitly or start a compatible newer version",
        lock_path.display()
    ))
}

fn incompatible_conflict(lock_path: &Path) -> Failure {
    Failure::AlreadyRunning(format!(
        "a CueMesh daemon with an incompatible protocol generation is already running for this CUEMESH_HOME ({} is held)",
        lock_path.display()
    ))
}

fn acquire_with_wait(path: &Path, timeout: Duration) -> Result<InstanceLock, LockError> {
    let deadline = Instant::now() + timeout;
    loop {
        match InstanceLock::acquire(path) {
            Ok(lock) => return Ok(lock),
            Err(LockError::Held) if Instant::now() < deadline => {
                std::thread::sleep(LOCK_RETRY_INTERVAL);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Persist the lease identifying this service as the writer for `home`.
pub fn write_lease(home: &Home, lease: &Lease) -> Result<(), Failure> {
    let (_, lease_path) = paths(home);
    endpoint::write_private_json(&lease_path, lease).map_err(|error| {
        Failure::runtime(format!("cannot write {}: {error}", lease_path.display()))
    })
}

/// Clear the lease once the service has fully released its lock.
pub fn clear_lease(home: &Home, pid: u32) {
    let (_, lease_path) = paths(home);
    if Lease::load(&lease_path).is_some_and(|lease| lease.pid == pid) {
        let _ = std::fs::remove_file(lease_path);
    }
}

/// Exit code a worker uses when evicted by a compatible newer version.
pub fn eviction_exit_code() -> i32 {
    EXIT_EVICTED
}

/// Whether an evicted worker should exit without starting a service.
pub fn is_eviction(reason: Option<ShutdownReason>) -> bool {
    matches!(
        reason,
        Some(ShutdownReason::EvictedByNewer { .. } | ShutdownReason::DevTakeover { .. })
    )
}

/// Shutdown reason sent to a peer during a graceful takeover.
pub fn eviction_reason(version: &str, pid: u32) -> ShutdownReason {
    ShutdownReason::EvictedByNewer {
        new_version: version.parse().unwrap_or_else(|_| {
            ServiceSpec::parse(SERVICE_NAME, version, PROTOCOL_MAJOR)
                .expect("candidate version must be valid")
                .version
        }),
        new_pid: pid,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use semver::Version;
    use sidecarkit::testkit::MockControlTransport;

    fn identity(version: &str, pid: u32, protocol_major: u32) -> PeerIdentity {
        PeerIdentity {
            service: SERVICE_NAME.into(),
            version: Version::parse(version).unwrap(),
            protocol_major,
            protocol_minor: 0,
            pid,
            exe_path: None,
            exe_hash: None,
            started_at_unix_ms: 0,
            capabilities: Vec::new(),
            extra: BTreeMap::new(),
        }
    }

    fn isolated_home(name: &str) -> Home {
        let dir = tempfile::tempdir().unwrap().keep();
        let path = dir.join(name);
        std::fs::create_dir_all(&path).unwrap();
        Home::from_root_for_test(path)
    }

    #[test]
    fn protocol_generation_is_scoped_to_api_version() {
        assert_eq!(protocol_of(Some("v1")), Some(1));
        assert_eq!(protocol_of(Some("v2")), None);
        assert_eq!(protocol_of(None), None);
        assert_eq!(PROTOCOL_MAJOR, 1);
    }

    #[test]
    fn control_endpoints_are_scoped_per_home() {
        let first = isolated_home("endpoint-a");
        let second = isolated_home("endpoint-b");
        let left = spec_for(&first, "0.14.1").layout().control_endpoint;
        let right = spec_for(&second, "0.15.0").layout().control_endpoint;
        assert_ne!(
            left, right,
            "independent homes must not share a control channel"
        );
    }

    #[test]
    fn leases_are_private_and_scoped_to_one_home() {
        let home = isolated_home("lease-home");
        let lease =
            Lease::for_service(&home, std::process::id(), None, env!("CARGO_PKG_VERSION")).unwrap();
        assert_eq!(lease.protocol_major, PROTOCOL_MAJOR);
        assert_eq!(lease.home, canonical(&home));
        assert_eq!(lease.api_version, "v1");
        write_lease(&home, &lease).unwrap();
        let (_, lease_path) = paths(&home);
        assert_eq!(Lease::load(&lease_path).unwrap().pid, std::process::id());
        clear_lease(&home, lease.pid + 1);
        assert!(lease_path.exists(), "another pid must not clear the lease");
        clear_lease(&home, lease.pid);
        assert!(!lease_path.exists());
    }

    #[test]
    fn same_home_version_comparison_uses_sidecarkit() {
        let policy = policy();
        let local = identity("0.14.2", 100, PROTOCOL_MAJOR);
        let newer = identity("0.15.0", 200, PROTOCOL_MAJOR);
        let older = identity("0.14.1", 300, PROTOCOL_MAJOR);
        let other_major = identity("1.0.0", 400, 2);
        assert_eq!(
            compare_peers(&local, &local, &policy).unwrap(),
            PeerComparison::Adopt
        );
        assert_eq!(
            compare_peers(&local, &newer, &policy).unwrap(),
            PeerComparison::YieldToNewer
        );
        assert_eq!(
            compare_peers(&local, &older, &policy).unwrap(),
            PeerComparison::EvictOlder
        );
        assert!(compare_peers(&local, &other_major, &policy).is_err());
    }

    #[test]
    fn eviction_reason_uses_semver_from_sidecarkit() {
        let reason = eviction_reason("0.15.0", 77);
        assert_eq!(
            reason,
            ShutdownReason::EvictedByNewer {
                new_version: Version::parse("0.15.0").unwrap(),
                new_pid: 77
            }
        );
    }

    #[test]
    fn no_peer_or_lease_admits_one_writer_per_home() {
        let home = isolated_home("start-home");
        let transport = MockControlTransport::default();
        let database = Database::parse(&home.database().to_string_lossy()).unwrap();
        let first =
            arbitrate_with(&home, &transport, std::process::id(), None, Some(&database)).unwrap();
        assert!(matches!(first.decision(), Decision::Start { .. }));
        let held = cuemesh_lifecycle::is_held(&paths(&home).0).unwrap();
        assert!(held);
    }

    #[test]
    fn state_schema_recognition_bounds_recovery() {
        let home = isolated_home("schema-home");
        assert_eq!(state_schema(&home.database()), Some(SUPPORTED_STATE_SCHEMA));
        std::fs::create_dir_all(home.database().parent().unwrap()).unwrap();
        let db = rusqlite::Connection::open(home.database()).unwrap();
        db.pragma_update(None, "user_version", SUPPORTED_STATE_SCHEMA + 1)
            .unwrap();
        drop(db);
        assert_eq!(
            state_schema(&home.database()),
            Some(SUPPORTED_STATE_SCHEMA + 1)
        );
        let database = Database::parse(&home.database().to_string_lossy()).unwrap();
        assert!(recovery_is_safe(&database).is_err());
        db_pragma(&home.database(), SUPPORTED_STATE_SCHEMA);
        assert!(recovery_is_safe(&database).is_ok());
    }

    fn db_pragma(path: &Path, version: u32) {
        let db = rusqlite::Connection::open(path).unwrap();
        db.pragma_update(None, "user_version", version as i32)
            .unwrap();
    }
}
