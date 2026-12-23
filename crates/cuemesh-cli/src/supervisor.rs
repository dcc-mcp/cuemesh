use crate::endpoint;
use crate::failure::Failure;
use crate::home::{default_daemon_state, Home};
use crate::service::ServiceArgs;
use crate::shutdown;
use crate::upgrade;
use clap::Args;
use cuemesh_lifecycle::{ContainedChild, InstanceLock};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::process::Command;

/// How long a stopping worker may take before it is killed.
const WORKER_GRACE: Duration = Duration::from_secs(10);
/// The longest a supervisor takes to exit once shutdown starts.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(20);
/// A worker that runs this long resets the restart backoff.
const STABLE_UPTIME: Duration = Duration::from_secs(60);
const READY_POLL: Duration = Duration::from_millis(250);

#[derive(Args, Clone)]
pub struct SuperviseArgs {
    #[command(flatten)]
    pub service: ServiceArgs,
    #[arg(long, default_value_t = 1500, help = "First restart delay")]
    pub restart_delay_ms: u64,
    #[arg(
        long,
        default_value_t = 30_000,
        help = "Upper bound of the doubling restart delay"
    )]
    pub max_restart_delay_ms: u64,
    #[arg(long, default_value_os_t = default_daemon_state())]
    pub state_file: PathBuf,
}

/// Exponential restart delay backed by [`sidecarkit::GuardianState`] that
/// resets after a stable run (`STABLE_UPTIME`).
pub struct Backoff {
    state: sidecarkit::GuardianState,
    max: Duration,
}

impl Backoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        let clamped_max = max.max(initial);
        let config = sidecarkit::GuardianConfig {
            initial_backoff: initial,
            max_backoff: clamped_max,
            stable_reset_duration: STABLE_UPTIME,
            // CueMesh supervises long-running local services; keep circuit open threshold high
            // while preserving exact doubling backoff & stable-uptime reset semantics.
            max_rapid_restarts: usize::MAX,
            rapid_window: STABLE_UPTIME,
        };
        Self {
            state: sidecarkit::GuardianState::new(config),
            max: clamped_max,
        }
    }

    /// The delay before restarting a worker that ran for `uptime`.
    pub fn next(&mut self, uptime: Duration) -> Duration {
        match self.state.on_child_exit(Some(1), uptime, Instant::now()) {
            sidecarkit::RestartDecision::Restart { delay, .. } => delay,
            _ => self.max,
        }
    }
}

/// The supervisor record at `--state-file`, read by `daemon status`.
#[derive(Debug, Serialize, Deserialize)]
pub struct SupervisorState {
    pub product: String,
    pub pid: u32,
    pub mode: String,
    pub bind: String,
    pub dir: PathBuf,
    pub database: String,
    pub binary: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_scope: Option<String>,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_pid: Option<u32>,
    #[serde(default)]
    pub restarts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit: Option<WorkerExit>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerExit {
    pub code: Option<i32>,
    pub at: String,
    pub restart_delay_ms: u64,
}

/// The lock held by the supervisor that owns `state_file`.
///
/// While it is held, the PID recorded in the state file is that live
/// supervisor and may be signalled.
pub fn lock_path(state_file: &Path) -> PathBuf {
    let mut path = state_file.as_os_str().to_owned();
    path.push(".lock");
    PathBuf::from(path)
}

impl SupervisorState {
    pub fn load(path: &Path) -> std::io::Result<Self> {
        Ok(serde_json::from_slice(&std::fs::read(path)?)?)
    }

    fn save(&self, path: &Path) -> Result<(), Failure> {
        endpoint::write_private_json(path, self)
            .map_err(|error| Failure::runtime(format!("cannot write {}: {error}", path.display())))
    }
}

pub async fn supervise(args: SuperviseArgs) -> Result<(), Failure> {
    let home = Home::current();
    let service = &args.service;
    let (address, database) = service.validate()?;
    let owner = shutdown::follow(service.owner_pid)?;
    let lock = lock_path(&args.state_file);
    let mut ownership = InstanceLock::acquire(&lock)
        .map_err(|error| Failure::lock(error, "A CueMesh supervisor", &lock))?;
    let executable = std::env::current_exe()?;
    // Serialize with `upgrade swap`: cleanup must never delete the `.old`
    // backup a concurrent swap still needs for rollback.
    upgrade::cleanup_old_if_idle(&executable);
    let supervisor = std::process::id();
    let mut state = SupervisorState {
        product: "CueMesh".into(),
        pid: supervisor,
        mode: service.mode.name().into(),
        bind: service.bind.clone(),
        dir: service.dir.clone(),
        database: database.label(),
        binary: executable.clone(),
        takeover_scope: crate::takeover::scope(&args),
        started_at: chrono::Utc::now().to_rfc3339(),
        owner_pid: owner.as_ref().map(cuemesh_lifecycle::Owner::pid),
        worker_pid: None,
        restarts: 0,
        last_exit: None,
    };
    state.save(&args.state_file)?;
    let mut stopping = shutdown::on_request(owner, SHUTDOWN_DEADLINE)?;
    let apply_staged = matches!(service.mode, crate::service::RunMode::Local)
        && address.ip().is_loopback()
        && std::env::var("CUEMESH_AUTO_UPGRADE").as_deref() == Ok("apply");
    let mut backoff = Backoff::new(
        Duration::from_millis(args.restart_delay_ms),
        Duration::from_millis(args.max_restart_delay_ms),
    );
    let mut rejected = None;
    let mut strict_start = std::env::var_os("CUEMESH_TAKEOVER_START").is_some();
    loop {
        let candidate = if apply_staged {
            match upgrade::staged_candidate(&home.upgrades()) {
                Ok(path) => path.filter(|path| Some(path) != rejected.as_ref()),
                Err(error) => {
                    eprintln!("Ignoring staged CueMesh upgrade: {error}");
                    None
                }
            }
        } else {
            None
        };
        let (mut worker, candidate) = match candidate {
            Some(path) => match start_worker(&path, service, None) {
                Ok(worker) => (worker, Some(path)),
                Err(error) => {
                    eprintln!("CueMesh upgrade failed to launch: {error}");
                    rejected = Some(path);
                    (
                        start_worker(&executable, service, state.takeover_scope.as_deref())?,
                        None,
                    )
                }
            },
            None => (
                start_worker(&executable, service, state.takeover_scope.as_deref())?,
                None,
            ),
        };
        let worker_pid = worker.id().unwrap_or_default();
        state.worker_pid = Some(worker_pid);
        state.save(&args.state_file)?;
        let started = Instant::now();
        let mut ready = false;
        let exit = loop {
            tokio::select! {
                status = worker.wait() => break Some(status?),
                () = shutdown::requested(&mut stopping) => break None,
                () = tokio::time::sleep(READY_POLL), if !ready => {
                    if let Some(ep) = endpoint::read(&home.endpoint()).filter(|entry|
                        entry.pid == worker_pid && entry.supervisor_pid == Some(supervisor)) {
                        ready = !strict_start || crate::takeover::healthy(&ep, service.token()).await;
                        if ready { strict_start = false; }
                    }
                    if strict_start && started.elapsed() > Duration::from_secs(14) {
                        stop_worker(&mut worker, worker_pid, &home).await;
                        return Err(Failure::runtime("replacement worker missed readiness deadline"));
                    }
                }
            }
        };
        let Some(status) = exit else {
            stop_worker(&mut worker, worker_pid, &home).await;
            break;
        };
        endpoint::withdraw(&home.endpoint(), worker_pid);
        if candidate.is_some() && !ready {
            eprintln!("CueMesh upgrade exited before publishing a ready endpoint");
            rejected = candidate;
        }
        if status.code() == Some(sidecarkit::EXIT_EVICTED) {
            // Only the worker that actually drained can evict this generation.
            // Never fall through into crash recovery, even if the marker is stale.
            let path = home.takeover_request();
            let Some(request) = crate::takeover::eviction(&path, worker_pid) else {
                break;
            };
            std::fs::remove_file(&args.state_file)?;
            drop(ownership);
            tokio::select! {
                () = shutdown::requested(&mut stopping) => return Ok(()),
                rollback = crate::takeover::rollback_requested(&path, request) => {
                    if !rollback { return Ok(()); }
                }
            }
            ownership = InstanceLock::acquire(&lock)
                .map_err(|error| Failure::lock(error, "A CueMesh supervisor", &lock))?;
            if cuemesh_lifecycle::is_held(&home.service_lock())? {
                return Err(Failure::runtime("service lock held, cannot recover"));
            }
            // The original worker checks the SQLite schema under its service
            // lock before any migration or publication. Never loop on refusal.
            strict_start = true;
            continue;
        }
        if strict_start {
            return Err(Failure::runtime("worker exited before takeover readiness"));
        }
        let fatal = Failure::from_exit_code(status.code(), "CueMesh serve stopped");
        let delay = if fatal.is_some() {
            Duration::ZERO
        } else {
            state.restarts += 1;
            backoff.next(started.elapsed())
        };
        state.worker_pid = None;
        state.last_exit = Some(WorkerExit {
            code: status.code(),
            at: chrono::Utc::now().to_rfc3339(),
            restart_delay_ms: u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
        });
        state.save(&args.state_file)?;
        if let Some(failure) = fatal {
            // Keep the state file so that `daemon status` can report the exit.
            return Err(failure);
        }
        eprintln!(
            "CueMesh serve exited with {status}, restarting after {}ms",
            delay.as_millis()
        );
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = shutdown::requested(&mut stopping) => break,
        }
    }
    let _ = std::fs::remove_file(&args.state_file);
    Ok(())
}

fn start_worker(
    executable: &Path,
    service: &ServiceArgs,
    scope: Option<&str>,
) -> Result<ContainedChild, Failure> {
    let supervisor = std::process::id().to_string();
    let mut command = Command::new(executable);
    command
        .args([
            "serve",
            "--mode",
            service.mode.name(),
            "--bind",
            &service.bind,
            "--dir",
        ])
        .arg(&service.dir)
        .args(["--profile", &service.profile])
        .args(["--owner-pid", &supervisor])
        .env("CUEMESH_SUPERVISOR_PID", &supervisor)
        .env("CUEMESH_DATABASE_URL", &service.database)
        .env_remove("CUEMESH_OWNER_PID")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    for patch in &service.patches {
        command.arg("--patch").arg(patch);
    }
    for skills_dir in &service.skills_dirs {
        command.arg("--skills-dir").arg(skills_dir);
    }
    command
        .env_remove("CUEMESH_WEB_ENABLED")
        .env_remove("CUEMESH_WEB_DIR");
    if let Some(web_enabled) = service.web_enabled() {
        command.args(["--web-enabled", if web_enabled { "true" } else { "false" }]);
    }
    if let Some(web_dir) = service.web_dir() {
        command.arg("--web-dir").arg(web_dir);
    }
    match service.token() {
        Some(token) => command.env("CUEMESH_TOKEN", token),
        None => command.env_remove("CUEMESH_TOKEN"),
    };
    command
        .env_remove("CUEMESH_TAKEOVER_START")
        .env_remove("CUEMESH_DAEMON_SCOPE");
    if let Some(scope) = scope {
        command.env("CUEMESH_DAEMON_SCOPE", scope);
    }
    ContainedChild::spawn(&mut command).map_err(|error| {
        Failure::runtime(format!("cannot start {}: {error}", executable.display()))
    })
}

async fn stop_worker(worker: &mut ContainedChild, pid: u32, home: &Home) {
    if let Err(error) = worker.shutdown(WORKER_GRACE).await {
        eprintln!("CueMesh could not stop serve process {pid}: {error}");
    }
    endpoint::withdraw(&home.endpoint(), pid);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_delays_double_up_to_the_limit_and_reset_after_a_stable_run() {
        let mut backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(3));
        let quick = Duration::from_secs(1);
        let delays: Vec<_> = (0..5).map(|_| backoff.next(quick).as_millis()).collect();
        assert_eq!(delays, [500, 1000, 2000, 3000, 3000]);
        assert_eq!(backoff.next(STABLE_UPTIME).as_millis(), 500);
        assert_eq!(backoff.next(quick).as_millis(), 1000);
    }

    #[test]
    fn the_limit_is_never_below_the_first_delay() {
        let mut backoff = Backoff::new(Duration::from_secs(2), Duration::from_millis(10));
        assert_eq!(backoff.next(Duration::ZERO), Duration::from_secs(2));
        assert_eq!(backoff.next(Duration::ZERO), Duration::from_secs(2));
    }
}
