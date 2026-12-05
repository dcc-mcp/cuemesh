//! Each test re-runs this binary as helper processes so that real process
//! trees, owners and locks are exercised on every platform.

use cuemesh_lifecycle::{is_alive, is_held, ContainedChild, InstanceLock, LockError, Owner};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

const ROLE: &str = "CUEMESH_LIFECYCLE_TEST_ROLE";
const REPORT: &str = "CUEMESH_LIFECYCLE_TEST_REPORT";
const OWNER: &str = "CUEMESH_LIFECYCLE_TEST_OWNER";

fn helper_command(role: &str) -> std::process::Command {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["helper", "--exact", "--nocapture", "--test-threads", "1"])
        .env(ROLE, role)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

fn report(value: impl ToString) {
    let path = PathBuf::from(std::env::var_os(REPORT).unwrap());
    let partial = path.with_extension("partial");
    std::fs::write(&partial, value.to_string()).unwrap();
    std::fs::rename(partial, path).unwrap();
}

/// Not a test on its own: the processes started by the tests below run it.
/// The `parent` and `owner` roles block until the test kills them.
#[test]
fn helper() {
    match std::env::var(ROLE).as_deref() {
        Ok("parent") => {
            let mut child = helper_command("sleeper").spawn().unwrap();
            report(child.id());
            let _ = child.wait();
        }
        Ok("sleeper") => std::thread::sleep(Duration::from_secs(120)),
        Ok("owner") => {
            let mut watcher = helper_command("watcher")
                .env(OWNER, std::process::id().to_string())
                .spawn()
                .unwrap();
            let _ = watcher.wait();
        }
        Ok("watcher") => {
            let owner: u32 = std::env::var(OWNER).unwrap().parse().unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                Owner::open(owner).unwrap().exited().unwrap().await;
            });
            report("owner-exited");
        }
        _ => {}
    }
}

async fn read_report(path: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(value) = std::fs::read_to_string(path) {
            return value;
        }
        assert!(Instant::now() < deadline, "helper did not report");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_until_gone(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while is_alive(pid) {
        assert!(Instant::now() < deadline, "process {pid} is still running");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn contained_parent() -> (tempfile::TempDir, ContainedChild, u32) {
    let folder = tempfile::tempdir().unwrap();
    let report = folder.path().join("grandchild.pid");
    let mut command = tokio::process::Command::from(helper_command("parent"));
    command.env(REPORT, &report).kill_on_drop(true);
    let child = ContainedChild::spawn(&mut command).unwrap();
    assert!(child.is_contained());
    let grandchild: u32 = read_report(&report).await.parse().unwrap();
    assert!(is_alive(grandchild));
    (folder, child, grandchild)
}

#[tokio::test]
async fn killing_a_tree_stops_its_descendants() {
    let (_folder, mut child, grandchild) = contained_parent().await;
    child.kill().await.unwrap();
    assert!(child.id().is_none());
    wait_until_gone(grandchild).await;
}

#[tokio::test]
async fn dropping_a_tree_stops_its_descendants() {
    let (_folder, child, grandchild) = contained_parent().await;
    drop(child);
    wait_until_gone(grandchild).await;
}

#[tokio::test]
async fn shutdown_stops_the_whole_tree() {
    let (_folder, mut child, grandchild) = contained_parent().await;
    child.shutdown(Duration::from_secs(5)).await.unwrap();
    wait_until_gone(grandchild).await;
}

#[tokio::test]
async fn descendants_of_an_exited_root_are_stopped_when_it_is_reaped() {
    let (_folder, mut child, grandchild) = contained_parent().await;
    cuemesh_lifecycle::force_exit(child.id().unwrap()).unwrap();
    child.wait().await.unwrap();
    wait_until_gone(grandchild).await;
}

#[tokio::test]
async fn an_owner_exit_is_observed() {
    let folder = tempfile::tempdir().unwrap();
    let report = folder.path().join("owner.state");
    let mut owner = helper_command("owner")
        .env(REPORT, &report)
        .spawn()
        .unwrap();
    // Let the watcher open its owner before the owner exits.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    owner.kill().unwrap();
    owner.wait().unwrap();
    assert_eq!(read_report(&report).await, "owner-exited");
}

#[test]
fn an_owner_must_be_running() {
    let mut finished = helper_command("none").spawn().unwrap();
    let pid = finished.id();
    finished.wait().unwrap();
    assert!(Owner::open(pid).is_err());
    assert!(Owner::open(0).is_err());
    assert!(Owner::open(std::process::id()).is_err());
}

#[test]
fn an_instance_lock_admits_one_holder() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("run").join("service.lock");
    assert!(!is_held(&path).unwrap());
    let first = InstanceLock::acquire(&path).unwrap();
    assert!(is_held(&path).unwrap());
    assert!(matches!(InstanceLock::acquire(&path), Err(LockError::Held)));
    drop(first);
    assert!(!is_held(&path).unwrap());
    let _second = InstanceLock::acquire(&path).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_termination_signal_requests_shutdown() {
    let requested = cuemesh_lifecycle::shutdown_requested().unwrap();
    // SAFETY: the handler registered above consumes SIGTERM.
    unsafe {
        libc::kill(libc::getpid(), libc::SIGTERM);
    }
    let reason = tokio::time::timeout(Duration::from_secs(5), requested)
        .await
        .unwrap();
    assert_eq!(reason, "SIGTERM");
}
