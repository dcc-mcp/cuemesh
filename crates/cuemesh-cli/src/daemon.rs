use crate::endpoint;
use crate::failure::Failure;
use crate::home::{default_daemon_state, Home};
use crate::shutdown;
use crate::supervisor::{lock_path, SuperviseArgs, SupervisorState};
use clap::{Args, Subcommand};
use cuemesh_lifecycle::is_held;
use serde_json::json;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

const START_TIMEOUT: Duration = Duration::from_secs(20);
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(200);
const LOG_ROTATE_BYTES: u64 = 10 * 1024 * 1024;

#[derive(Subcommand)]
pub enum Command {
    /// Start a supervisor in the background.
    Start(Box<SuperviseArgs>),
    /// Report the supervisor and its published endpoint.
    Status(StateFile),
    /// Stop the supervisor and its service.
    Stop(StateFile),
}

#[derive(Args)]
pub struct StateFile {
    #[arg(long, default_value_os_t = default_daemon_state())]
    state_file: PathBuf,
}

pub async fn run(command: Command) -> Result<(), Failure> {
    match command {
        Command::Start(args) => start(*args).await,
        Command::Status(options) => status(&options.state_file),
        Command::Stop(options) => stop(&options.state_file).await,
    }
}

fn running_pid(state_file: &Path) -> String {
    SupervisorState::load(state_file)
        .map(|state| format!(" with pid {}", state.pid))
        .unwrap_or_default()
}

async fn start(args: SuperviseArgs) -> Result<(), Failure> {
    let home = Home::current();
    let service = &args.service;
    service.validate()?;
    shutdown::follow(service.owner_pid)?;
    if is_held(&lock_path(&args.state_file))? {
        return Err(Failure::AlreadyRunning(format!(
            "CueMesh daemon is already running{}",
            running_pid(&args.state_file)
        )));
    }
    let log_path = home.daemon_log();
    let log = open_log(&log_path)?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .args([
            "supervise",
            "--mode",
            service.mode.name(),
            "--bind",
            &service.bind,
            "--dir",
        ])
        .arg(&service.dir)
        .args(["--profile", &service.profile])
        .args(["--restart-delay-ms", &args.restart_delay_ms.to_string()])
        .args([
            "--max-restart-delay-ms",
            &args.max_restart_delay_ms.to_string(),
        ])
        .arg("--state-file")
        .arg(&args.state_file)
        .env("CUEMESH_DATABASE_URL", &service.database)
        .env_remove("CUEMESH_OWNER_PID")
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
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
    if let Some(owner) = service.owner_pid {
        command.args(["--owner-pid", &owner.to_string()]);
    }
    match service.token() {
        Some(token) => command.env("CUEMESH_TOKEN", token),
        None => command.env_remove("CUEMESH_TOKEN"),
    };
    detach(&mut command);
    let mut supervisor = command.spawn()?;
    let pid = supervisor.id();
    println!("CueMesh daemon started: pid {pid}");
    println!("State: {}", args.state_file.display());
    println!("Log: {}", log_path.display());
    let deadline = Instant::now() + START_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = supervisor.try_wait()? {
            let context = format!(
                "the CueMesh supervisor exited with {status}; see {}",
                log_path.display()
            );
            return Err(Failure::from_exit_code(status.code(), &context)
                .unwrap_or_else(|| Failure::runtime(context)));
        }
        if let Some(ready) = endpoint::read(&home.endpoint())
            .filter(|entry| entry.supervisor_pid == Some(pid) && entry.is_live())
        {
            println!("CueMesh listening on http://{}", ready.bind);
            return Ok(());
        }
        tokio::time::sleep(POLL).await;
    }
    eprintln!("CueMesh supervisor has started and is waiting for the listener");
    Ok(())
}

#[cfg(windows)]
fn detach(command: &mut std::process::Command) {
    use std::os::windows::io::AsRawHandle;
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::Foundation::{SetHandleInformation, HANDLE_FLAG_INHERIT};
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    command.creation_flags(CREATE_NO_WINDOW);
    // Windows children inherit every inheritable handle, not only their
    // standard streams. A supervisor that kept this command's output pipes
    // open would block any caller that reads the output to the end.
    for handle in [
        std::io::stdin().as_raw_handle(),
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        if !handle.is_null() {
            // SAFETY: the handle belongs to this process; clearing the inherit
            // flag does not close or otherwise change it.
            unsafe {
                SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
            }
        }
    }
}

#[cfg(unix)]
fn detach(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

/// Open the daemon log for appending, rotating it once it grows large.
fn open_log(path: &Path) -> Result<File, Failure> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if std::fs::metadata(path).is_ok_and(|metadata| metadata.len() > LOG_ROTATE_BYTES) {
        std::fs::rename(path, path.with_extension("log.1"))?;
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    endpoint::restrict(path)?;
    Ok(file)
}

fn status(state_file: &Path) -> Result<(), Failure> {
    let home = Home::current();
    let running = is_held(&lock_path(state_file))?;
    let state = SupervisorState::load(state_file).ok();
    let mut status = match &state {
        Some(state) => serde_json::to_value(state)?,
        None => json!({ "product": "CueMesh" }),
    };
    status["status"] = json!(if running { "running" } else { "stopped" });
    status["running"] = json!(running);
    let published = state.as_ref().filter(|_| running).and_then(|state| {
        endpoint::read(&home.endpoint())
            .filter(|entry| entry.supervisor_pid == Some(state.pid) && entry.is_live())
    });
    status["endpoint"] = serde_json::to_value(published)?;
    status["log"] = json!(home.daemon_log());
    println!("{}", serde_json::to_string_pretty(&status)?);
    Ok(())
}

async fn stop(state_file: &Path) -> Result<(), Failure> {
    let home = Home::current();
    let lock = lock_path(state_file);
    let state = SupervisorState::load(state_file).ok();
    if !is_held(&lock)? {
        // No supervisor holds the lock, so any recorded PID may belong to an
        // unrelated process by now. Only clean up the records.
        let _ = std::fs::remove_file(state_file);
        endpoint::withdraw_stale(&home.endpoint());
        match state {
            Some(state) => println!("CueMesh daemon state was stale: pid {}", state.pid),
            None => println!("CueMesh daemon is not running"),
        }
        return Ok(());
    }
    let state = state
        .filter(|state| cuemesh_lifecycle::is_alive(state.pid))
        .ok_or_else(|| {
            Failure::runtime(format!(
                "a CueMesh supervisor holds {} but {} does not name it yet; retry shortly",
                lock.display(),
                state_file.display()
            ))
        })?;
    cuemesh_lifecycle::request_exit(state.pid)?;
    if !released(&lock, STOP_TIMEOUT).await? {
        cuemesh_lifecycle::force_exit(state.pid)?;
        if !released(&lock, STOP_TIMEOUT).await? {
            return Err(Failure::runtime(format!(
                "CueMesh supervisor {} did not stop",
                state.pid
            )));
        }
    }
    let _ = std::fs::remove_file(state_file);
    if let Some(entry) =
        endpoint::read(&home.endpoint()).filter(|entry| entry.supervisor_pid == Some(state.pid))
    {
        wait_until_gone(entry.pid, STOP_TIMEOUT).await;
        endpoint::withdraw(&home.endpoint(), entry.pid);
    }
    println!("CueMesh daemon stopped: pid {}", state.pid);
    Ok(())
}

async fn released(lock: &Path, timeout: Duration) -> Result<bool, Failure> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !is_held(lock)? {
            return Ok(true);
        }
        tokio::time::sleep(POLL).await;
    }
    Ok(!is_held(lock)?)
}

async fn wait_until_gone(pid: u32, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while cuemesh_lifecycle::is_alive(pid) && Instant::now() < deadline {
        tokio::time::sleep(POLL).await;
    }
}
