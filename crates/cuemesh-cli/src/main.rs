use clap::{Parser, Subcommand};
use cuemesh_cli_lib::control;
use cuemesh_cli_lib::daemon;
use cuemesh_cli_lib::failure::Failure;
use cuemesh_cli_lib::home::{default_manifests, Home};
use cuemesh_cli_lib::mcp_stdio;
use cuemesh_cli_lib::service;
use cuemesh_cli_lib::service_package;
use cuemesh_cli_lib::supervisor;
use cuemesh_cli_lib::upgrade;
use cuemesh_manifest::ManifestSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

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
    /// Verify, stage and enable remote gateway plugin descriptors.
    ServicePackage(service_package::Args),
    /// Review, test and activate scoped recall or skill recommendations.
    Evolution {
        #[command(subcommand)]
        command: control::Evolution,
    },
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
    /// Delegate a goal to the CueMesh Super Agent (auto/fast/fanout/hyra + Gear evolution).
    Delegate(control::DelegateArgs),
    /// Manage private local custom runtimes (`$CUEMESH_HOME/runtimes/*.yaml`).
    Runtimes {
        #[command(subcommand)]
        command: control::Runtimes,
    },
    /// Inspect or toggle live Harness plugins and seam topology.
    Plugins {
        #[command(subcommand)]
        command: control::Plugins,
    },
    /// Inspect resolved DSH layered profile configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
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
    /// Run the HTTP service in the foreground.
    Serve(service::ServiceArgs),
    /// Manage a background supervisor for this CUEMESH_HOME.
    Daemon {
        #[command(subcommand)]
        command: daemon::Command,
    },
    /// Run the service in the foreground and restart it when it exits.
    Supervise(supervisor::SuperviseArgs),
    /// Bridge stdio MCP requests to CueMesh's Magpie-compatible /mcp HTTP endpoint.
    Mcp(mcp_stdio::McpArgs),
    Check {
        #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifests())]
        dir: PathBuf,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Dump the resolved layered profile & plugin config tree (DSH --dump-config).
    Dump {
        #[arg(long, env = "CUEMESH_PROFILE", default_value = "default")]
        profile: String,
        #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifests())]
        dir: PathBuf,
        #[arg(long = "patch", value_name = "FILE")]
        patches: Vec<PathBuf>,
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

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("cuemesh: {failure}");
            ExitCode::from(failure.code())
        }
    }
}

async fn run(cli: Cli) -> Result<(), Failure> {
    match cli.command {
        Command::ServicePackage(args) => service_package::run(args).await?,
        Command::Evolution { command } => {
            control::execute(command.operation()?, cli.url, cli.output).await?;
        }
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
        Command::Delegate(args) => {
            control::execute(args.operation(), cli.url, cli.output).await?;
        }
        Command::Runtimes { command } => {
            control::execute(command.operation(), cli.url, cli.output).await?;
        }
        Command::Plugins { command } => {
            control::execute(command.operation(), cli.url, cli.output).await?;
        }
        Command::Config {
            command:
                ConfigCommand::Dump {
                    profile,
                    dir,
                    patches,
                },
        } => {
            let home = Home::current();
            let manifest_plugins = service::load_manifests_for_dump(&dir)
                .map(|m| m.team.plugins)
                .unwrap_or_default();
            let resolved =
                service::resolve_profile_for_args(&home, &manifest_plugins, &profile, &patches)?;
            let kernel = cuemesh_core::harness::HarnessKernel::from_resolved(resolved);
            println!("{}", serde_json::to_string_pretty(&kernel.dump_config())?);
        }
        Command::Update { command } => upgrade::run(command, &Home::current().upgrades())?,
        Command::Backup {
            command: BackupCommand::Restore { from, home },
        } => {
            cuemesh_server::restore_backup(&from, &home).map_err(Failure::runtime)?;
            println!("Restored CueMesh home at {}", home.display());
        }
        Command::Paths => print_paths()?,
        Command::Mcp(args) => mcp_stdio::run(args, cli.url).await?,
        Command::Check { dir } => check(&dir)?,
        Command::Serve(args) => {
            service::serve_with_version(args, env!("CARGO_PKG_VERSION")).await?
        }
        Command::Daemon { command } => daemon::run(command).await?,
        Command::Supervise(args) => supervisor::supervise(args).await?,
    }
    Ok(())
}

fn print_paths() -> Result<(), Failure> {
    let home = Home::current();
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "home": home.root(),
            "manifests": home.manifests(),
            "database": home.database(),
            "daemon_state": home.daemon_state(),
            "endpoint": home.endpoint(),
            "service_lock": home.service_lock(),
            "supervisor_lock": supervisor::lock_path(&home.daemon_state()),
            "logs": home.logs(),
            "daemon_log": home.daemon_log(),
            "upgrades": home.upgrades(),
            "backups": home.backups(),
            "runtimes": home.runtimes()
        }))?
    );
    Ok(())
}

fn check(dir: &Path) -> Result<(), Failure> {
    let set = ManifestSet::load(dir).map_err(Failure::configuration)?;
    println!(
        "loaded {} CueMesh(s), {} agent(s), team {}",
        set.files.len(),
        set.team.agents.len(),
        set.team.metadata.name.as_deref().unwrap_or("<unnamed>")
    );
    Ok(())
}
