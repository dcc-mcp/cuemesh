mod control;
mod endpoint;
mod upgrade;

use clap::{Args, Parser, Subcommand, ValueEnum};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{PostgresStore, SqliteStore, Store};
use cuemesh_server::{serve, validate_bind, AppState};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(name = "cuemesh", version, about = "CueMesh unified API facade")]
struct Cli {
    #[arg(
        long,
        global = true,
        env = "CUEMESH_API_URL",
        help = "Service URL for management commands"
    )]
    url: Option<String>,
    #[arg(
        long,
        global = true,
        default_value = "json",
        help = "Output format for management commands"
    )]
    output: control::Output,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Agents {
        #[command(subcommand)]
        command: control::Agents,
    },
    Sessions {
        #[command(subcommand)]
        command: control::Sessions,
    },
    Tasks {
        #[command(subcommand)]
        command: control::Tasks,
    },
    Runs {
        #[command(subcommand)]
        command: control::Runs,
    },
    Paths,
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    Update {
        #[command(subcommand)]
        command: upgrade::Command,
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
            hide_env_values = true,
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
            hide_env_values = true,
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
        hide_env_values = true,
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

#[derive(Clone, Copy, ValueEnum)]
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

fn endpoint_file() -> PathBuf {
    cuemesh_home().join("run").join("cuemesh.endpoint.json")
}

fn supervised_endpoint(pid: u32) -> Option<endpoint::Endpoint> {
    let ready = published_endpoint()?;
    (ready.product == "CueMesh"
        && ready.supervisor_pid == Some(pid)
        && process_is_running(ready.pid))
    .then_some(ready)
}

fn published_endpoint() -> Option<endpoint::Endpoint> {
    serde_json::from_slice(&std::fs::read(endpoint_file()).ok()?).ok()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Agents { command } => {
            control::execute(command.operation()?, cli.url, cli.output).await?;
        }
        Command::Sessions { command } => {
            control::execute(command.operation()?, cli.url, cli.output).await?;
        }
        Command::Tasks { command } => {
            control::execute(command.operation(), cli.url, cli.output).await?;
        }
        Command::Runs { command } => {
            control::execute(command.operation(), cli.url, cli.output).await?;
        }
        Command::Update { command } => upgrade::run(command, &cuemesh_home().join("upgrades"))?,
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
                    "endpoint": endpoint_file(),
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
            let directory = load_server_manifests(mode_name, &dir)?;
            let store = open_store(&database).await?;
            store.migrate().await.map_err(|error| error.to_string())?;
            let listener = TcpListener::bind(address).await?;
            let address = listener.local_addr()?;
            let token = token.filter(|value| !value.trim().is_empty());
            let authenticated = token.is_some();
            let automatic = directory.files.is_empty();
            let mut state = AppState::new(
                Directory::new(directory),
                store,
                mode_name,
                address.to_string(),
                token,
            )?
            .with_backup_directory(cuemesh_home().join("backups"))
            .with_manifest_directory(std::fs::canonicalize(dir)?);
            if automatic {
                let workspace = cuemesh_home().join("workspace");
                std::fs::create_dir_all(&workspace)?;
                state = state.with_local_runtime_defaults(workspace);
            }
            endpoint::publish(&endpoint_file(), address, mode_name, authenticated)?;
            println!("CueMesh listening on http://{address}");
            serve(listener, state).await?;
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

fn load_server_manifests(
    mode: &str,
    dir: &std::path::Path,
) -> Result<ManifestSet, Box<dyn std::error::Error>> {
    use cuemesh_manifest::{ComposeError, TeamManifest, TeamMetadata, API_VERSION, TEAM_KIND};
    let set = match ManifestSet::load(dir) {
        Ok(set) => set,
        Err(ComposeError::DirectoryMissing(_) | ComposeError::NoManifests(_))
            if mode == "local" && dir == default_manifest_dir() =>
        {
            std::fs::create_dir_all(dir)?;
            ManifestSet {
                files: Vec::new(),
                team: TeamManifest {
                    api_version: API_VERSION.into(),
                    kind: TEAM_KIND.into(),
                    metadata: TeamMetadata {
                        name: Some("CueMesh".into()),
                        ..TeamMetadata::default()
                    },
                    ..TeamManifest::default()
                },
            }
        }
        Err(error) => return Err(error.into()),
    };
    Ok(set)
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
    validate_bind(mode_name, &options.bind, options.token.as_deref())?;
    let database_label = if is_postgres(&options.database) {
        "postgresql".to_owned()
    } else {
        sqlite_path(&options.database)?;
        options.database.clone()
    };
    let mut command = std::process::Command::new(&current_executable);
    command.args([
        "supervise",
        "--mode",
        mode_name,
        "--bind",
        &options.bind,
        "--dir",
        options.dir.to_string_lossy().as_ref(),
        "--restart-delay-ms",
        &options.restart_delay_ms.to_string(),
    ]);
    command.env("CUEMESH_DATABASE_URL", &options.database);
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
        database: database_label,
        binary: current_executable,
        started_at: chrono::Utc::now().to_rfc3339(),
    };
    if let Err(error) = endpoint::write_private_json(&options.state_file, &state) {
        let _ = child.kill();
        return Err(error.into());
    }
    println!("CueMesh daemon started: pid {}", state.pid);
    println!("State: {}", options.state_file.display());
    for _ in 0..20 {
        if let Some(ready) = supervised_endpoint(state.pid) {
            println!("CueMesh listening on http://{}", ready.bind);
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    eprintln!("CueMesh supervisor has started and is waiting for the listener");
    Ok(())
}

fn daemon_status(options: DaemonStateOptions) -> Result<(), Box<dyn std::error::Error>> {
    let state: DaemonState = serde_json::from_slice(&std::fs::read(&options.state_file)?)?;
    let mut status = serde_json::to_value(&state)?;
    let running = process_is_running(state.pid);
    status["status"] = serde_json::json!(if running { "running" } else { "stopped" });
    status["running"] = serde_json::json!(running);
    status["endpoint"] =
        serde_json::to_value(running.then(|| supervised_endpoint(state.pid)).flatten())?;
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
    let address = validate_bind(mode_name, &bind, token.as_deref())?;
    let supervisor = std::process::id();
    let apply_staged = matches!(mode, RunMode::Local)
        && address.ip().is_loopback()
        && std::env::var("CUEMESH_AUTO_UPGRADE").as_deref() == Ok("apply");
    let directory = cuemesh_home().join("upgrades");
    let mut rejected = None;
    let spawn = |executable: &std::path::Path| {
        let mut command = std::process::Command::new(executable);
        command.env("CUEMESH_SUPERVISOR_PID", supervisor.to_string());
        command.args([
            "serve",
            "--mode",
            mode_name,
            "--bind",
            &bind,
            "--dir",
            dir.to_string_lossy().as_ref(),
        ]);
        command.env("CUEMESH_DATABASE_URL", &database);
        if let Some(token) = &token {
            command.env("CUEMESH_TOKEN", token);
        }
        command.spawn()
    };
    loop {
        let mut candidate = if apply_staged {
            match upgrade::staged_candidate(&directory) {
                Ok(path) => path.filter(|path| Some(path) != rejected.as_ref()),
                Err(error) => {
                    eprintln!("Ignoring staged CueMesh upgrade: {error}");
                    None
                }
            }
        } else {
            None
        };
        let mut child = match candidate.as_deref().map(&spawn) {
            Some(Ok(child)) => child,
            Some(Err(error)) => {
                eprintln!("CueMesh upgrade failed to launch: {error}");
                rejected = candidate.take();
                spawn(&current_executable)?
            }
            None => spawn(&current_executable)?,
        };
        let status = child.wait()?;
        if candidate.is_some()
            && !published_endpoint().is_some_and(|ready| {
                ready.pid == child.id() && ready.supervisor_pid == Some(supervisor)
            })
        {
            eprintln!("CueMesh upgrade exited before publishing a ready endpoint");
            rejected = candidate;
        }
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

async fn open_store(database: &str) -> Result<Arc<dyn Store>, Box<dyn std::error::Error>> {
    if is_postgres(database) {
        let pool_size = match std::env::var("CUEMESH_POSTGRES_POOL_SIZE") {
            Ok(value) => value
                .parse()
                .map_err(|_| "CUEMESH_POSTGRES_POOL_SIZE must be a positive integer")?,
            Err(std::env::VarError::NotPresent) => PostgresStore::DEFAULT_POOL_SIZE,
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err("CUEMESH_POSTGRES_POOL_SIZE must be a positive integer".into());
            }
        };
        let store = PostgresStore::open_with_pool_size(database, pool_size)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Arc::new(store))
    } else {
        Ok(Arc::new(SqliteStore::open(&sqlite_path(database)?)?))
    }
}

fn is_postgres(database: &str) -> bool {
    database.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql")
    })
}

fn sqlite_path(database: &str) -> Result<PathBuf, String> {
    if let Some(path) = database.strip_prefix("sqlite://") {
        if path.trim().is_empty() {
            return Err("sqlite database URL must include a file path".to_string());
        }
        return Ok(PathBuf::from(path));
    }
    if database.contains("://") {
        return Err("unsupported database URL scheme; use sqlite:// or postgresql://".into());
    }
    if database.trim().is_empty() {
        return Err("database path must not be empty".to_string());
    }
    Ok(PathBuf::from(database))
}
