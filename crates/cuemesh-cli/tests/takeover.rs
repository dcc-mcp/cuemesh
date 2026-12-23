//! Windows isolated-state integration tests for scoped, version-aware takeover.
//!
//! Each test uses a disposable `CUEMESH_HOME` and spawns the `takeover-harness`
//! binary at explicit candidate versions, exercising the real per-home service
//! lock and Sidecar Kit control plane across separate OS processes.
#![allow(clippy::zombie_processes)]

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const POLL: Duration = Duration::from_millis(100);
const READY_TIMEOUT: Duration = Duration::from_secs(25);
const CANDIDATE_TIMEOUT: Duration = Duration::from_secs(15);

struct Fixture {
    root: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = tempfile::tempdir().unwrap().keep();
        let home = dir.join(name);
        fs::create_dir_all(&home).unwrap();
        Self { root: dir, home }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn require_windows() -> bool {
    #[cfg(windows)]
    {
        true
    }
    #[cfg(not(windows))]
    {
        false
    }
}

fn endpoint(home: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(home.join("run").join("cuemesh.endpoint.json")).ok()?).ok()
}

fn lease(home: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(home.join("run").join("cuemesh.service.lease.json")).ok()?)
        .ok()
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn harness_binary() -> PathBuf {
    let mut dir = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let name = format!("takeover-harness{}", std::env::consts::EXE_SUFFIX);
    loop {
        let candidate = dir.join(&name);
        if candidate.is_file() {
            return candidate;
        }
        if !dir.pop() {
            panic!("could not locate the takeover-harness binary");
        }
    }
}

fn service_command(home: &Path, version: &str, exit_after_ms: Option<u64>) -> Command {
    let mut command = Command::new(harness_binary());
    command
        .env("CUEMESH_TAKEOVER_HOME", home)
        .env("CUEMESH_TAKEOVER_VERSION", version)
        .env(
            "CUEMESH_TAKEOVER_BIND",
            format!("127.0.0.1:{}", free_port()),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(ms) = exit_after_ms {
        command.env("CUEMESH_TAKEOVER_MAX_MS", ms.to_string());
    }
    command
}

fn start_service(home: &Path, version: &str, name: &str) -> Child {
    let mut child = service_command(home, version, None).spawn().unwrap();
    let deadline = Instant::now() + READY_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("{name} exited with {status}");
        }
        if let Some(entry) = endpoint(home) {
            if entry["pid"].as_u64() == Some(u64::from(child.id())) {
                return child;
            }
        }
        std::thread::sleep(POLL);
    }
    let _ = child.kill();
    panic!("{name} did not become ready in time");
}

fn run_candidate(home: &Path, version: &str) -> (ExitStatus, String) {
    let mut child = service_command(home, version, Some(10_000))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + CANDIDATE_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            use std::io::Read;
            let mut out = String::new();
            if let Some(mut stdout) = child.stdout.take() {
                let _ = stdout.read_to_string(&mut out);
            }
            let mut err = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                let _ = stderr.read_to_string(&mut err);
            }
            return (status, format!("{out}{err}"));
        }
        std::thread::sleep(POLL);
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("candidate did not resolve within {CANDIDATE_TIMEOUT:?}");
}

fn kill(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[test]
fn same_version_concurrent_startup_adopts_one_writer() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("same-version");
    let mut first = start_service(&fixture.home, "0.14.1", "first");
    let (status, stderr) = run_candidate(&fixture.home, "0.14.1");
    assert!(
        status.success(),
        "same-version candidate should adopt cleanly: {stderr}"
    );
    assert!(stderr.contains("adopting"), "{stderr}");
    assert_eq!(
        endpoint(&fixture.home).unwrap()["pid"],
        u64::from(first.id())
    );
    assert_eq!(lease(&fixture.home).unwrap()["pid"], u64::from(first.id()));
    assert!(first.try_wait().unwrap().is_none());
    kill(&mut first);
}

#[test]
fn older_after_newer_yields_without_evicting() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("older-after-newer");
    let mut running = start_service(&fixture.home, "0.15.0", "newer");
    let (status, stderr) = run_candidate(&fixture.home, "0.14.1");
    assert!(
        status.success(),
        "older candidate should yield cleanly: {stderr}"
    );
    assert!(stderr.contains("yielding"), "{stderr}");
    assert_eq!(
        endpoint(&fixture.home).unwrap()["pid"],
        u64::from(running.id())
    );
    assert!(running.try_wait().unwrap().is_none());
    kill(&mut running);
}

#[test]
fn newer_after_older_drains_and_takes_ownership() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("newer-after-older");
    let mut old = start_service(&fixture.home, "0.14.1", "older");
    let mut new = start_service(&fixture.home, "0.15.0", "newer");
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut exit = None;
    while Instant::now() < deadline {
        if let Some(status) = old.try_wait().unwrap() {
            exit = Some(status);
            break;
        }
        std::thread::sleep(POLL);
    }
    let exit = exit.unwrap_or_else(|| {
        let _ = old.kill();
        panic!("old worker did not drain");
    });
    assert_eq!(
        exit.code(),
        Some(42),
        "old worker must exit with EXIT_EVICTED"
    );
    assert_eq!(endpoint(&fixture.home).unwrap()["pid"], u64::from(new.id()));
    assert_eq!(lease(&fixture.home).unwrap()["pid"], u64::from(new.id()));
    kill(&mut new);
}

#[test]
fn different_home_scopes_never_evict() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("scopes");
    let other_home = fixture.root.join("other-home");
    fs::create_dir_all(&other_home).unwrap();

    let mut first = start_service(&fixture.home, "0.14.1", "home-a");
    let mut second = start_service(&other_home, "0.15.0", "home-b");
    assert_eq!(
        endpoint(&fixture.home).unwrap()["pid"],
        u64::from(first.id())
    );
    assert_eq!(
        endpoint(&other_home).unwrap()["pid"],
        u64::from(second.id())
    );
    kill(&mut first);
    kill(&mut second);
}

#[test]
fn endpoint_reports_the_candidate_version() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("endpoint-version");
    let mut running = start_service(&fixture.home, "0.15.0", "newer");
    assert_eq!(endpoint(&fixture.home).unwrap()["version"], "0.15.0");
    kill(&mut running);
}

#[test]
fn incompatible_schema_is_reported_before_eviction() {
    if !require_windows() {
        return;
    }
    let fixture = Fixture::new("schema-guard");
    let mut old = start_service(&fixture.home, "0.14.1", "older");
    let data = fixture.home.join("data");
    fs::create_dir_all(&data).unwrap();
    {
        let db = rusqlite::Connection::open(data.join("cuemesh.db")).unwrap();
        db.pragma_update(None, "user_version", cuemesh_cli_lib::takeover::SUPPORTED_STATE_SCHEMA as i32 + 1).unwrap();
    }
    let (status, stderr) = run_candidate(&fixture.home, "0.15.0");
    assert!(!status.success());
    assert!(stderr.contains("refusing unsafe recovery"), "{stderr}");
    assert_eq!(endpoint(&fixture.home).unwrap()["pid"], u64::from(old.id()));
    assert!(old.try_wait().unwrap().is_none());
    kill(&mut old);
}
