use crate::database::Database;
use crate::endpoint;
use crate::failure::Failure;
use crate::home::{default_database, default_manifests, Home};
use crate::shutdown;
use clap::{Args, ValueEnum};
use cuemesh_core::Directory;
use cuemesh_lifecycle::InstanceLock;
use cuemesh_manifest::{ComposeError, ManifestSet, TeamManifest, TeamMetadata};
use cuemesh_server::{serve_until, validate_bind, AppState};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::net::TcpListener;

/// The longest a service takes to exit once shutdown starts.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, ValueEnum)]
pub enum RunMode {
    Local,
    Remote,
}

impl RunMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}

/// Options shared by `serve`, `supervise` and `daemon start`.
#[derive(Args, Clone)]
pub struct ServiceArgs {
    #[arg(long, value_enum, default_value_t = RunMode::Local)]
    pub mode: RunMode,
    #[arg(
        long,
        default_value = "127.0.0.1:7474",
        help = "Listener address; use port 0 for any free port"
    )]
    pub bind: String,
    #[arg(long, env = "CUEMESH_DIR", default_value_os_t = default_manifests())]
    pub dir: PathBuf,
    #[arg(
        long,
        env = "CUEMESH_DATABASE_URL",
        hide_env_values = true,
        default_value_t = default_database()
    )]
    pub database: String,
    #[arg(long, env = "CUEMESH_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    #[arg(
        long,
        env = "CUEMESH_OWNER_PID",
        help = "Exit when this process exits, for hosts that embed CueMesh"
    )]
    pub owner_pid: Option<u32>,
}

impl ServiceArgs {
    pub fn token(&self) -> Option<&str> {
        self.token
            .as_deref()
            .filter(|token| !token.trim().is_empty())
    }

    /// Check everything that can be checked before taking any resource.
    pub fn validate(&self) -> Result<(SocketAddr, Database), Failure> {
        let address = validate_bind(self.mode.name(), &self.bind, self.token())
            .map_err(Failure::Configuration)?;
        let database = Database::parse(&self.database).map_err(Failure::Configuration)?;
        Ok((address, database))
    }
}

pub async fn serve(args: ServiceArgs) -> Result<(), Failure> {
    let home = Home::current();
    let (address, database) = args.validate()?;
    let owner = shutdown::follow(args.owner_pid)?;
    let owner_pid = owner.as_ref().map(cuemesh_lifecycle::Owner::pid);
    let lock_path = home.service_lock();
    let _lock = InstanceLock::acquire(&lock_path).map_err(|error| {
        let holder = endpoint::read(&home.endpoint())
            .filter(endpoint::Endpoint::is_live)
            .map(|entry| format!("A CueMesh service (pid {} on {})", entry.pid, entry.bind))
            .unwrap_or_else(|| "A CueMesh service".into());
        Failure::lock(error, &holder, &lock_path)
    })?;
    let directory = load_manifests(args.mode, &args.dir)?;
    let store = database.open().await?;
    store.migrate().await.map_err(Failure::runtime)?;
    let listener = TcpListener::bind(address)
        .await
        .map_err(|error| Failure::runtime(format!("cannot listen on {address}: {error}")))?;
    let address = listener.local_addr()?;
    let automatic = directory.files.is_empty();
    let mut state = AppState::new(
        Directory::new(directory),
        store,
        args.mode.name(),
        address.to_string(),
        args.token().map(str::to_owned),
    )
    .map_err(Failure::configuration)?
    .with_backup_directory(home.backups())
    .with_manifest_directory(std::fs::canonicalize(&args.dir)?)
    .with_owner_pid(owner_pid);
    if automatic {
        let workspace = home.workspace();
        std::fs::create_dir_all(&workspace)?;
        state = state.with_local_runtime_defaults(workspace);
    }
    let mut stopping = shutdown::on_request(owner, SHUTDOWN_DEADLINE)?;
    let publication = endpoint::publish(
        &home.endpoint(),
        address,
        args.mode.name(),
        args.token().is_some(),
        owner_pid,
    )?;
    println!("CueMesh listening on http://{address}");
    serve_until(listener, state, async move {
        shutdown::requested(&mut stopping).await;
    })
    .await?;
    cuemesh_lifecycle::kill_all();
    drop(publication);
    Ok(())
}

fn load_manifests(mode: RunMode, dir: &Path) -> Result<ManifestSet, Failure> {
    match ManifestSet::load(dir) {
        Ok(set) => Ok(set),
        Err(ComposeError::DirectoryMissing(_) | ComposeError::NoManifests(_))
            if matches!(mode, RunMode::Local) && dir == default_manifests() =>
        {
            std::fs::create_dir_all(dir)?;
            Ok(ManifestSet {
                files: Vec::new(),
                team: TeamManifest {
                    api_version: cuemesh_manifest::API_VERSION.into(),
                    kind: cuemesh_manifest::TEAM_KIND.into(),
                    metadata: TeamMetadata {
                        name: Some("CueMesh".into()),
                        ..TeamMetadata::default()
                    },
                    ..TeamManifest::default()
                },
            })
        }
        Err(error) => Err(Failure::configuration(error)),
    }
}
