use crate::database::Database;
use crate::endpoint;
use crate::failure::Failure;
use crate::home::{default_database, default_manifests, Home};
use crate::shutdown;
use crate::takeover;
use clap::{Args, ValueEnum};
use cuemesh_core::Directory;
use cuemesh_manifest::{ComposeError, ManifestSet, TeamManifest, TeamMetadata};
use cuemesh_server::{serve_until_ready, validate_bind, AppState};
use sidecarkit::transport::{ControlServer, ShutdownSignal};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OptionalBoolArg(Option<bool>);

impl OptionalBoolArg {
    pub fn into_option(self) -> Option<bool> {
        self.0
    }
}

fn parse_bool_flag(raw: &str) -> Result<OptionalBoolArg, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => Ok(OptionalBoolArg(None)),
        "true" | "1" | "yes" | "on" => Ok(OptionalBoolArg(Some(true))),
        "false" | "0" | "no" | "off" => Ok(OptionalBoolArg(Some(false))),
        _ => Err(format!(
            "invalid boolean value '{raw}': expected true/false, 1/0, yes/no, or on/off"
        )),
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
    #[arg(
        long,
        env = "CUEMESH_PROFILE",
        default_value = "default",
        help = "Layered harness profile bundle (default, desktop, superagent, headless, or custom)"
    )]
    pub profile: String,
    #[arg(
        long = "patch",
        value_name = "FILE",
        help = "DSH-style YAML/JSON plugin patch file (may be repeated)"
    )]
    pub patches: Vec<PathBuf>,
    #[arg(
        long = "skills-dir",
        value_name = "DIR",
        help = "Additional directory scanned for SEP-2640 SKILL.md bundles (may be repeated)"
    )]
    pub skills_dirs: Vec<PathBuf>,
    #[arg(
        long,
        env = "CUEMESH_WEB_ENABLED",
        value_name = "BOOL",
        num_args = 0..=1,
        default_missing_value = "true",
        value_parser = parse_bool_flag,
        help = "Enable or disable the built-in Web UI (/, /console, static SPA); disabled by default"
    )]
    pub web_enabled: Option<OptionalBoolArg>,
    #[arg(
        long,
        env = "CUEMESH_WEB_DIR",
        value_name = "DIR",
        help = "Serve a custom web UI directory (containing index.html) at /"
    )]
    pub web_dir: Option<String>,
}

impl ServiceArgs {
    pub fn token(&self) -> Option<&str> {
        self.token
            .as_deref()
            .filter(|token| !token.trim().is_empty())
    }

    pub fn web_enabled(&self) -> Option<bool> {
        self.web_enabled.and_then(OptionalBoolArg::into_option)
    }

    pub fn web_dir(&self) -> Option<&Path> {
        self.web_dir
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(Path::new)
    }

    /// Check everything that can be checked before taking any resource.
    pub fn validate(&self) -> Result<(SocketAddr, Database), Failure> {
        let address = validate_bind(self.mode.name(), &self.bind, self.token())
            .map_err(Failure::Configuration)?;
        let database = Database::parse(&self.database).map_err(Failure::Configuration)?;
        Ok((address, database))
    }
}

/// Serve with a candidate version; tests pass an explicit version to simulate
/// separate releases without rebuilding the workspace for each binary.
pub async fn serve_with_version(args: ServiceArgs, version: &str) -> Result<(), Failure> {
    let home = Home::current();
    let (address, database) = args.validate()?;
    let owner = shutdown::follow(args.owner_pid)?;
    let owner_pid = owner.as_ref().map(cuemesh_lifecycle::Owner::pid);
    // Arbitrate before taking the service lock, so a candidate never blocks
    // the existing writer's protocol-major control channel.
    let startup = match takeover::resolve_startup(&home, version, &database)? {
        Some(lease) => lease,
        None => return Ok(()),
    };
    let _lock = startup.lock;
    let previous = startup.evicted;
    let lease = takeover::Lease::for_service(&home, std::process::id(), owner_pid, version)?;
    takeover::write_lease(&home, &lease)?;
    let shutdown_signal = ShutdownSignal::new();
    // The control server is bound before serving so a compatible newer binary
    // can always ask this writer to drain gracefully.
    let control = ControlServer::start(
        takeover::control_endpoint(&home),
        lease.identity.clone(),
        shutdown_signal.clone(),
    )
    .map_err(Failure::runtime)?;
    let directory = load_manifests(args.mode, &args.dir, &default_manifests())?;
    let resolved_profile =
        resolve_profile_for_args(&home, &directory.team.plugins, &args.profile, &args.patches)?;
    let mut stopping = shutdown::on_request(owner, SHUTDOWN_DEADLINE)?;
    let evicted = shutdown_signal.clone();
    let (trigger, mut stopping_for_control) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        loop {
            if evicted.is_triggered() {
                let _ = trigger.send(true);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let finish_evicted = || {
        let _ = &control;
        takeover::clear_lease(&home, std::process::id());
        cuemesh_lifecycle::kill_all();
        std::process::exit(takeover::eviction_exit_code());
    };
    let store = tokio::select! {
        result = database.open() => result?,
        () = shutdown::requested(&mut stopping_for_control) => {
            if takeover::is_eviction(shutdown_signal.reason()) {
                finish_evicted();
            }
            return Ok(());
        },
    };
    let automatic = directory.files.is_empty();
    let mut state = AppState::new(
        Directory::new(directory),
        store,
        args.mode.name(),
        address.to_string(),
        args.token().map(str::to_owned),
    )
    .map_err(Failure::configuration)?
    .with_resolved_profile(resolved_profile)
    .with_skills_dirs(args.skills_dirs.clone())
    .with_backup_directory(home.backups())
    .with_runtimes_directory(home.runtimes())
    .with_manifest_directory(std::fs::canonicalize(&args.dir)?)
    .with_owner_pid(owner_pid);
    if let Some(web_enabled) = args.web_enabled() {
        state = state.with_web_enabled(web_enabled);
    }
    if let Some(web_dir) = args.web_dir() {
        state = state.with_web_directory(web_dir.to_path_buf());
    }
    if automatic {
        let workspace = home.workspace();
        std::fs::create_dir_all(&workspace)?;
        state = state.with_local_runtime_defaults(workspace);
    }
    let served = serve_until_ready(
        async {
            TcpListener::bind(address).await.map_err(|error| {
                std::io::Error::new(error.kind(), format!("cannot listen on {address}: {error}"))
            })
        },
        state,
        async move {
            tokio::select! {
                () = shutdown::requested(&mut stopping) => {}
                () = shutdown::requested(&mut stopping_for_control) => {}
            }
        },
        |state, address| {
            let publication = endpoint::publish(
                &home.endpoint(),
                &state.instance_id,
                address,
                args.mode.name(),
                args.token().is_some(),
                owner_pid,
                version,
            )?;
            println!("CueMesh listening on http://{address}");
            Ok(publication)
        },
    )
    .await;
    if takeover::is_eviction(shutdown_signal.reason()) {
        finish_evicted();
    }
    if served.is_ok() {
        return Ok(());
    }
    let error = served.unwrap_err();
    // Release the lock before attempting to restore an earlier worker.
    drop(_lock);
    control.stop();
    takeover::clear_lease(&home, std::process::id());
    cuemesh_lifecycle::kill_all();
    if let Some(previous) = previous {
        if let Some(mut child) = takeover::recover_previous_worker(&home, &previous, &database)? {
            println!(
                "CueMesh candidate failed readiness; restored previous compatible service (pid {})",
                previous.pid
            );
            let status = tokio::task::spawn_blocking(move || child.wait())
                .await
                .map_err(Failure::runtime)??;
            return Err(Failure::runtime(format!(
                "candidate failed to become ready ({error}); previous service exited with {status}"
            )));
        }
    }
    Err(Failure::runtime(error))
}

pub fn resolve_profile_for_args(
    home: &Home,
    manifest_patches: &[cuemesh_manifest::profile::PatchDirective],
    profile_name: &str,
    explicit_patches: &[PathBuf],
) -> Result<cuemesh_manifest::profile::ResolvedProfile, Failure> {
    let mut files = cuemesh_manifest::profile::discover_profile_patches(home.root(), profile_name);
    for extra in explicit_patches {
        files.push(extra.clone());
    }
    let refs: Vec<&Path> = files.iter().map(PathBuf::as_path).collect();
    cuemesh_manifest::profile::resolve_profile(profile_name, manifest_patches, &refs, &[])
        .map_err(Failure::configuration)
}

pub fn load_manifests_for_dump(dir: &Path) -> Result<ManifestSet, Failure> {
    load_manifests(RunMode::Local, dir, &default_manifests())
}

fn load_manifests(mode: RunMode, dir: &Path, default_dir: &Path) -> Result<ManifestSet, Failure> {
    match ManifestSet::load(dir) {
        Ok(set) => Ok(set),
        Err(ComposeError::DirectoryMissing(_)) if is_default_local(mode, dir, default_dir) => {
            std::fs::create_dir_all(dir)?;
            Ok(empty_manifest_set())
        }
        // An explicitly chosen directory that exists but holds no documents is a
        // valid empty local workspace, just like the default one. Parse/read
        // errors below are deliberately not treated as an empty workspace: only
        // the specific "directory exists but contains no CueMesh documents" case
        // is recovered here.
        Err(ComposeError::NoManifests(_)) if matches!(mode, RunMode::Local) && dir.is_dir() => {
            Ok(empty_manifest_set())
        }
        Err(error) => Err(Failure::configuration(error)),
    }
}

fn is_default_local(mode: RunMode, dir: &Path, default_dir: &Path) -> bool {
    matches!(mode, RunMode::Local) && dir == default_dir
}

pub fn empty_manifest_set() -> ManifestSet {
    ManifestSet {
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn explicit_empty_local_directory_loads_as_empty_manifest_set() {
        let dir = tempdir().unwrap();
        let default_dir = tempdir().unwrap();
        let set = load_manifests(RunMode::Local, dir.path(), default_dir.path()).unwrap();
        assert!(set.files.is_empty());
        assert!(set.team.agents.is_empty());
        assert_eq!(set.team.metadata.name.as_deref(), Some("CueMesh"));
    }

    #[test]
    fn default_missing_local_directory_is_created_and_loads_as_empty() {
        let base = tempdir().unwrap();
        let default_dir = base.path().join("manifests");
        assert!(!default_dir.exists());
        let set = load_manifests(RunMode::Local, &default_dir, &default_dir).unwrap();
        assert!(default_dir.is_dir());
        assert!(set.files.is_empty());
    }

    #[test]
    fn explicit_missing_directory_still_fails() {
        let base = tempdir().unwrap();
        let explicit = base.path().join("missing");
        let default_dir = base.path().join("default");
        let error = load_manifests(RunMode::Local, &explicit, &default_dir).unwrap_err();
        assert!(matches!(error, Failure::Configuration(_)));
        assert!(!explicit.exists());
    }

    #[test]
    fn remote_explicit_empty_directory_still_fails() {
        let dir = tempdir().unwrap();
        let default_dir = tempdir().unwrap();
        let error = load_manifests(RunMode::Remote, dir.path(), default_dir.path()).unwrap_err();
        assert!(matches!(error, Failure::Configuration(_)));
    }

    #[test]
    fn malformed_manifest_in_explicit_directory_still_fails() {
        let dir = tempdir().unwrap();
        let default_dir = tempdir().unwrap();
        std::fs::write(dir.path().join("cuemesh.yaml"), "::: not valid yaml :::").unwrap();
        let error = load_manifests(RunMode::Local, dir.path(), default_dir.path()).unwrap_err();
        assert!(matches!(error, Failure::Configuration(_)));
    }

    #[test]
    fn service_args_parses_web_enabled_and_web_dir_flags() {
        use clap::Parser;

        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            service: ServiceArgs,
        }

        // Default: omitted flags remain None (so profile/custom-dir rules decide).
        // Explicitly clear env in case the host shell exports CUEMESH_WEB_*.
        let prev_enabled = std::env::var_os("CUEMESH_WEB_ENABLED");
        let prev_dir = std::env::var_os("CUEMESH_WEB_DIR");
        std::env::remove_var("CUEMESH_WEB_ENABLED");
        std::env::remove_var("CUEMESH_WEB_DIR");

        let parsed = Wrapper::try_parse_from(["cuemesh"]).unwrap();
        assert_eq!(parsed.service.web_enabled(), None);
        assert_eq!(parsed.service.web_dir(), None);

        for raw in ["true", "1", "yes", "on", "YES"] {
            let parsed = Wrapper::try_parse_from(["cuemesh", "--web-enabled", raw]).unwrap();
            assert_eq!(parsed.service.web_enabled(), Some(true), "raw={raw}");
        }
        for raw in ["false", "0", "no", "off", "OFF"] {
            let parsed = Wrapper::try_parse_from(["cuemesh", "--web-enabled", raw]).unwrap();
            assert_eq!(parsed.service.web_enabled(), Some(false), "raw={raw}");
        }

        // Bare `--web-enabled` followed by another flag defaults to true.
        let bare =
            Wrapper::try_parse_from(["cuemesh", "--web-enabled", "--bind", "127.0.0.1:0"]).unwrap();
        assert_eq!(bare.service.web_enabled(), Some(true));
        assert_eq!(bare.service.bind, "127.0.0.1:0");

        // Invalid boolean value is rejected cleanly by clap.
        assert!(Wrapper::try_parse_from(["cuemesh", "--web-enabled", "maybe"]).is_err());

        // Custom web directory flag.
        let with_dir =
            Wrapper::try_parse_from(["cuemesh", "--web-dir", "/tmp/custom-web"]).unwrap();
        assert_eq!(
            with_dir.service.web_dir(),
            Some(Path::new("/tmp/custom-web"))
        );

        // Empty `--web-dir ""` is treated as unset.
        let empty_dir = Wrapper::try_parse_from(["cuemesh", "--web-dir", ""]).unwrap();
        assert_eq!(empty_dir.service.web_dir(), None);

        // Environment variable parsing (including empty env var treated as unset).
        std::env::set_var("CUEMESH_WEB_ENABLED", "on");
        std::env::set_var("CUEMESH_WEB_DIR", "/srv/env-web");
        let from_env = Wrapper::try_parse_from(["cuemesh"]).unwrap();
        assert_eq!(from_env.service.web_enabled(), Some(true));
        assert_eq!(from_env.service.web_dir(), Some(Path::new("/srv/env-web")));

        // Explicit CLI flag overrides CUEMESH_WEB_ENABLED env var.
        let cli_override = Wrapper::try_parse_from(["cuemesh", "--web-enabled", "false"]).unwrap();
        assert_eq!(cli_override.service.web_enabled(), Some(false));

        std::env::set_var("CUEMESH_WEB_ENABLED", "");
        std::env::set_var("CUEMESH_WEB_DIR", "");
        let empty_env = Wrapper::try_parse_from(["cuemesh"]).unwrap();
        assert_eq!(empty_env.service.web_enabled(), None);
        assert_eq!(empty_env.service.web_dir(), None);

        if let Some(v) = prev_enabled {
            std::env::set_var("CUEMESH_WEB_ENABLED", v);
        }
        if let Some(v) = prev_dir {
            std::env::set_var("CUEMESH_WEB_DIR", v);
        }
    }
}
