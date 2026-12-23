//! Process-level harness used by isolated Windows takeover integration tests.
//!
//! A spawned `takeover-harness` process runs a real CueMesh service at a
//! candidate version (supplied via env) using the same startup arbitration
//! and control plane as the production binary.

use cuemesh_cli_lib::endpoint;
use cuemesh_cli_lib::home::Home;
use cuemesh_cli_lib::service::{self, RunMode, ServiceArgs};
use cuemesh_cli_lib::shutdown;
use cuemesh_cli_lib::takeover;
use sidecarkit::transport::{ControlServer, ShutdownSignal};
use std::path::PathBuf;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let home = PathBuf::from(std::env::var("CUEMESH_TAKEOVER_HOME").unwrap());
    let version = std::env::var("CUEMESH_TAKEOVER_VERSION").unwrap();
    let max_ms: u64 = std::env::var("CUEMESH_TAKEOVER_MAX_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(u64::MAX);
    let bind = std::env::var("CUEMESH_TAKEOVER_BIND").unwrap();
    let std_home = Home::from_root_for_test(home.clone());

    let args = ServiceArgs {
        mode: RunMode::Local,
        bind,
        dir: home.join("manifests"),
        database: home
            .join("data")
            .join("cuemesh.db")
            .to_string_lossy()
            .into_owned(),
        token: None,
        owner_pid: None,
        profile: "default".into(),
        patches: Vec::new(),
        skills_dirs: Vec::new(),
        web_enabled: None,
        web_dir: None,
    };
    let (address, database) = args.validate().unwrap();
    let mut stopping = shutdown::on_request(None, Duration::from_secs(10)).unwrap();

    let startup = match takeover::resolve_startup(&std_home, &version, &database).unwrap() {
        Some(lease) => lease,
        None => return,
    };
    let _lock = startup.lock;
    let lease =
        takeover::Lease::for_service(&std_home, std::process::id(), None, &version).unwrap();
    takeover::write_lease(&std_home, &lease).unwrap();
    let signal = ShutdownSignal::new();
    let control = ControlServer::start(
        takeover::control_endpoint(&std_home),
        lease.identity.clone(),
        signal.clone(),
    )
    .unwrap();

    let (trigger, mut evicted) = tokio::sync::watch::channel(false);
    let evicted_signal = signal.clone();
    tokio::spawn(async move {
        while !evicted_signal.is_triggered() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = trigger.send(true);
    });
    let finish_evicted = || {
        let _ = &control;
        takeover::clear_lease(&std_home, std::process::id());
        std::process::exit(takeover::eviction_exit_code());
    };
    let store = tokio::select! {
        result = database.open() => result.unwrap(),
        () = shutdown::requested(&mut stopping) => {
            if takeover::is_eviction(signal.reason()) {
                finish_evicted();
            }
            return;
        },
        () = shutdown::requested(&mut evicted) => finish_evicted(),
    };
    let state = cuemesh_server::AppState::new(
        cuemesh_core::Directory::new(service::empty_manifest_set()),
        store,
        "local",
        address.to_string(),
        None,
    )
    .unwrap();
    if takeover::is_eviction(signal.reason()) {
        finish_evicted();
    }
    let serve = cuemesh_server::serve_until_ready(
        async {
            tokio::net::TcpListener::bind(address)
                .await
                .map_err(|error| {
                    std::io::Error::new(
                        error.kind(),
                        format!("cannot listen on {address}: {error}"),
                    )
                })
        },
        state,
        async move {
            tokio::select! {
                () = shutdown::requested(&mut stopping) => {}
                () = shutdown::requested(&mut evicted) => {}
                () = tokio::time::sleep(Duration::from_millis(max_ms)) => {}
            }
        },
        |state, address| {
            endpoint::publish(
                &std_home.endpoint(),
                &state.instance_id,
                address,
                "local",
                false,
                None,
                &version,
            )
        },
    );
    let _ = serve.await;
    control.stop();
    takeover::clear_lease(&std_home, std::process::id());
    if takeover::is_eviction(signal.reason()) {
        std::process::exit(takeover::eviction_exit_code());
    }
}
