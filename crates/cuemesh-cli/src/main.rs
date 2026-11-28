use clap::{Args, Parser, Subcommand, ValueEnum};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{serve, validate_bind, AppState};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(name = "cuemesh", version, about = "CueMesh unified API facade")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Paths,
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    Serve {
        #[arg(long, value_enum, default_value_t = RunMode::Local)]
        mode: RunMode,
        #[arg(long, default_value = "127.0.0.1:7474")]
        bind: String,
        #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifest_dir())]
        dir: PathBuf,
        #[arg(
            long,
            env = "CUEMESH_DATABASE_URL",
            default_value_t = default_database_arg()
        )]
        database: String,
        #[arg(long, env = "CUEMESH_TOKEN")]
        token: Option<String>,
    },
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    Supervise {
        #[arg(long, value_enum, default_value_t = RunMode::Local)]
        mode: RunMode,
        #[arg(long, default_value = "127.0.0.1:7474")]
        bind: String,
        #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifest_dir())]
        dir: PathBuf,
        #[arg(
            long,
            env = "CUEMESH_DATABASE_URL",
            default_value_t = default_database_arg()
        )]
        database: String,
        #[arg(long, env = "CUEMESH_TOKEN")]
        token: Option<String>,
        #[arg(long, default_value_t = 1500)]
        restart_delay_ms: u64,
    },
    Check {
        #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifest_dir())]
        dir: PathBuf,
    },
}

#[derive(Subcommand)]
enum BackupCommand {
    Restore {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        home: PathBuf,
    },
}

#[derive(Subcommand)]
enum DaemonCommand {
    Start(DaemonStart),
    Status(DaemonStateOptions),
    Stop(DaemonStateOptions),
}

#[derive(Args)]
struct DaemonStart {
    #[arg(long, value_enum, default_value_t = RunMode::Local)]
    mode: RunMode,
    #[arg(long, default_value = "127.0.0.1:7474")]
    bind: String,
    #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifest_dir())]
    dir: PathBuf,
    #[arg(
        long,
        env = "CUEMESH_DATABASE_URL",
        default_value_t = default_database_arg()
    )]
    database: String,
    #[arg(long, env = "CUEMESH_TOKEN")]
    token: Option<String>,
    #[arg(long, default_value_t = 1500)]
    restart_delay_ms: u64,
    #[arg(long, default_value_os_t = default_state_file())]
    state_file: PathBuf,
}

#[derive(Args)]
struct DaemonStateOptions {
    #[arg(long, default_value_os_t = default_state_file())]
    state_file: PathBuf,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct DaemonState {
    product: String,
    pid: u32,
    mode: String,
    bind: String,
    dir: PathBuf,
    database: String,
    binary: PathBuf,
    started_at: String,
}

#[derive(Clone, ValueEnum)]
enum RunMode {
    Local,
    Remote,
}

fn cuemesh_home() -> PathBuf {
    if let Some(value) = std::env::var_os("CUEMESH_HOME") {
        if !value.is_empty() {
            return PathBuf::from(value);
        }
    }
    let home = if cfg!(windows) {
        std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))
    } else {
        std::env::var_os("HOME")
    };
    home.map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".cuemesh")
}

fn default_manifest_dir() -> PathBuf {
    cuemesh_home().join("manifests")
}

fn default_database_arg() -> String {
    cuemesh_home()
        .join("data")
        .join("cuemesh.db")
        .to_string_lossy()
        .into_owned()
}

fn default_state_file() -> PathBuf {
    cuemesh_home().join("run").join("cuemesh.daemon.json")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Backup {
            command: BackupCommand::Restore { from, home },
        } => {
            cuemesh_server::restore_backup(&from, &home)?;
            println!("Restored CueMesh home at {}", home.display());
        }
        Command::Paths => {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "home": cuemesh_home(),
                    "manifests": default_manifest_dir(),
                    "database": default_database_arg(),
                    "daemon_state": default_state_file(),
                    "logs": cuemesh_home().join("logs"),
                    "upgrades": cuemesh_home().join("upgrades"),
                    "backups": cuemesh_home().join("backups")
                }))?
            );
        }
        Command::Check { dir } => {
            let set = ManifestSet::load(&dir)?;
            println!(
                "loaded {} CueMesh(s), {} agent(s), team {}",
                set.files.len(),
                set.team.agents.len(),
                set.team.metadata.name.as_deref().unwrap_or("<unnamed>")
            );
        }
        Command::Serve {
            mode,
            bind,
            dir,
            database,
            token,
        } => {
            let mode_name = match mode {
                RunMode::Local => "local",
                RunMode::Remote => "remote",
            };
            let address = validate_bind(mode_name, &bind, token.as_deref())?;
            let set = ManifestSet::load(&dir)?;
            let store_path = sqlite_path(&database)?;
            let store = Arc::new(SqliteStore::open(&store_path)?);
            store.migrate().await?;
            let directory = Directory::new(set);
            let state = AppState::new(directory, store, mode_name, bind, token)?
                .with_backup_directory(cuemesh_home().join("backups"));
            println!("CueMesh listening on http://{address}");
            serve(TcpListener::bind(address).await?, state).await?;
        }
        Command::Daemon { command } => match command {
            DaemonCommand::Start(options) => daemon_start(options).await?,
            DaemonCommand::Status(options) => daemon_status(options)?,
            DaemonCommand::Stop(options) => daemon_stop(options).await?,
        },
        Command::Supervise {
            mode,
            bind,
            dir,
            database,
            token,
            restart_delay_ms,
        } => {
            supervise_command(mode, bind, dir, database, token, restart_delay_ms).await?;
        }
    }
    Ok(())
}

async fn daemon_start(options: DaemonStart) -> Result<(), Box<dyn std::error::Error>> {
    if options.state_file.exists() {
        let existing = serde_json::from_slice::<DaemonState>(&std::fs::read(&options.state_file)?)?;
        if process_is_running(existing.pid) {
            return Err(format!("daemon is already running with pid {}", existing.pid).into());
        }
        std::fs::remove_file(&options.state_file)?;
    }
    if let Some(parent) = options.state_file.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let current_executable = std::env::current_exe()?;
    let mode_name = run_mode_name(options.mode);
    let mut command = std::process::Command::new(&current_executable);
    command.args([
        "supervise",
        "--mode",
        mode_name,
        "--bind",
        &options.bind,
        "--dir",
        options.dir.to_string_lossy().as_ref(),
        "--database",
        &options.database,
        "--restart-delay-ms",
        &options.restart_delay_ms.to_string(),
    ]);
    if let Some(token) = &options.token {
        command.env("CUEMESH_TOKEN", token);
    }
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x08000000);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn()?;
    let state = DaemonState {
        product: "CueMesh".to_string(),
        pid: child.id(),
        mode: mode_name.to_string(),
        bind: options.bind,
        dir: options.dir,
        database: options.database,
        binary: current_executable,
        started_at: chrono::Utc::now().to_rfc3339(),
    };
    if let Err(error) = write_state_file(&options.state_file, &state) {
        let _ = child.kill();
        return Err(error.into());
    }
    println!("CueMesh daemon started: pid {}", state.pid);
    println!("State: {}", options.state_file.display());
    Ok(())
}

fn daemon_status(options: DaemonStateOptions) -> Result<(), Box<dyn std::error::Error>> {
    let state: DaemonState = serde_json::from_slice(&std::fs::read(&options.state_file)?)?;
    let mut status = serde_json::to_value(&state)?;
    status["status"] = serde_json::json!(if process_is_running(state.pid) {
        "running"
    } else {
        "stopped"
    });
    status["running"] = serde_json::json!(process_is_running(state.pid));
    println!("{}", serde_json::to_string_pretty(&status)?);
    Ok(())
}

async fn daemon_stop(options: DaemonStateOptions) -> Result<(), Box<dyn std::error::Error>> {
    let state: DaemonState = serde_json::from_slice(&std::fs::read(&options.state_file)?)?;
    if !process_is_running(state.pid) {
        std::fs::remove_file(options.state_file)?;
        println!("CueMesh daemon state was stale: pid {}", state.pid);
        return Ok(());
    }
    #[cfg(windows)]
    {
        let status = std::process::Command::new("taskkill")
            .args(["/PID", &state.pid.to_string(), "/T", "/F"])
            .status()?;
        if !status.success() {
            return Err(format!("taskkill failed for daemon pid {}", state.pid).into());
        }
    }
    #[cfg(not(windows))]
    {
        let status = std::process::Command::new("kill")
            .args(["-TERM", "--", &format!("-{}", state.pid)])
            .status()?;
        if !status.success() {
            let fallback = std::process::Command::new("kill")
                .args(["-KILL", "--", &format!("-{}", state.pid)])
                .status()?;
            if !fallback.success() {
                return Err(format!("kill failed for daemon process group {}", state.pid).into());
            }
        }
    }
    std::fs::remove_file(options.state_file)?;
    println!("CueMesh daemon stopped: pid {}", state.pid);
    Ok(())
}

fn write_state_file(path: &std::path::Path, state: &DaemonState) -> Result<(), std::io::Error> {
    let temporary = path.with_extension("json.tmp");
    std::fs::write(
        &temporary,
        serde_json::to_vec_pretty(state).map_err(std::io::Error::other)?,
    )?;
    std::fs::rename(temporary, path)
}

fn process_is_running(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(windows)]
    {
        let filter = format!("PID eq {pid}");
        std::process::Command::new("tasklist")
            .args(["/FI", &filter, "/FO", "CSV", "/NH"])
            .output()
            .map(|output| {
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains(&format!("\"{pid}\""))
            })
            .unwrap_or(false)
    }
    #[cfg(unix)]
    {
        return std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
    }
    #[cfg(not(any(windows, unix)))]
    {
        false
    }
}

async fn supervise_command(
    mode: RunMode,
    bind: String,
    dir: PathBuf,
    database: String,
    token: Option<String>,
    restart_delay_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let current_executable = std::env::current_exe()?;
    let mode_name = run_mode_name(mode);
    loop {
        let executable = upgrade_candidate(&current_executable);
        let mut command = std::process::Command::new(executable);
        command.args([
            "serve",
            "--mode",
            mode_name,
            "--bind",
            &bind,
            "--dir",
            dir.to_string_lossy().as_ref(),
            "--database",
            &database,
        ]);
        if let Some(token) = &token {
            command.env("CUEMESH_TOKEN", token);
        }
        let status = command.spawn()?.wait()?;
        eprintln!("CueMesh serve exited with {status}, restarting after {restart_delay_ms}ms");
        tokio::time::sleep(Duration::from_millis(restart_delay_ms)).await;
    }
}

fn run_mode_name(mode: RunMode) -> &'static str {
    match mode {
        RunMode::Local => "local",
        RunMode::Remote => "remote",
    }
}

fn sqlite_path(database: &str) -> Result<PathBuf, String> {
    if let Some(path) = database.strip_prefix("sqlite://") {
        if path.trim().is_empty() {
            return Err("sqlite database URL must include a file path".to_string());
        }
        return Ok(PathBuf::from(path));
    }
    if database.contains("://") {
        return Err(format!(
            "unsupported database URL scheme in {database}; only sqlite:// is available in localfs mode"
        ));
    }
    if database.trim().is_empty() {
        return Err("database path must not be empty".to_string());
    }
    Ok(PathBuf::from(database))
}

fn upgrade_candidate(current: &std::path::Path) -> PathBuf {
    let policy = std::env::var("CUEMESH_AUTO_UPGRADE").unwrap_or_else(|_| "off".to_string());
    let Some(candidate) = std::env::var_os("CUEMESH_NEXT_BINARY") else {
        return current.to_path_buf();
    };
    let candidate = PathBuf::from(candidate);
    if policy == "apply" && candidate.is_file() {
        candidate
    } else {
        current.to_path_buf()
    }
}
