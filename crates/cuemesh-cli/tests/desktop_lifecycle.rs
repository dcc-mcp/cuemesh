//! Drives the real `cuemesh` executable the way DCC-MCP Desktop embeds it:
//! an isolated `CUEMESH_HOME`, a loopback listener on port 0, a token and an
//! owner process whose exit must end the service.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const MANIFEST: &str = r#"{"apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"desktop-contract"},"agents":[{"id":"probe","type":"generic"}]}"#;
const TIMEOUT: Duration = Duration::from_secs(30);
const SLEEPER: &str = "CUEMESH_DESKTOP_TEST_SLEEPER";

/// Not a test on its own: [`sleeper`] runs this binary as a stand-in owner.
#[test]
fn helper() {
    if std::env::var_os(SLEEPER).is_some() {
        std::thread::sleep(Duration::from_secs(120));
    }
}

fn sleeper() -> Child {
    let mut command = Command::new(std::env::current_exe().unwrap());
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut command, 0x0800_0000);
    command
        .args(["helper", "--exact", "--test-threads", "1"])
        .env(SLEEPER, "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

struct Home {
    root: tempfile::TempDir,
}

impl Home {
    fn new() -> Self {
        let home = Self {
            root: tempfile::tempdir().unwrap(),
        };
        std::fs::create_dir_all(home.manifests()).unwrap();
        std::fs::write(home.manifests().join("cuemesh.json"), MANIFEST).unwrap();
        home
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn manifests(&self) -> PathBuf {
        self.path().join("manifests")
    }

    fn endpoint_file(&self) -> PathBuf {
        self.path().join("run").join("cuemesh.endpoint.json")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_cuemesh"));
        #[cfg(windows)]
        std::os::windows::process::CommandExt::creation_flags(&mut command, 0x0800_0000);
        command
            .args(args)
            .env("CUEMESH_HOME", self.path())
            .env("CUEMESH_DIR", self.manifests())
            .env("CUEMESH_DATABASE_URL", self.path().join("cuemesh.db"))
            .env("CUEMESH_TOKEN", TOKEN)
            .env("CUEMESH_ACCOUNTS_DIR", self.path().join("accounts"))
            .env("CUEMESH_PERSONAL_DIR", self.path().join("personal"))
            .env_remove("CUEMESH_AUTO_UPGRADE")
            .env_remove("CUEMESH_OWNER_PID")
            .env_remove("CUEMESH_SUPERVISOR_PID")
            .env_remove("CUEMESH_CORS_ORIGINS")
            .env_remove("CUEMESH_ALLOWED_HOSTS")
            .env_remove("CUEMESH_API_URL")
            .env_remove("CUEMESH_RECALL_HOME")
            .env_remove("CUEMESH_WEB_ENABLED")
            .env_remove("CUEMESH_WEB_DIR")
            .stdin(Stdio::null());
        command
    }

    fn output(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn serve(&self, extra: &[&str]) -> Child {
        self.spawn_serve(extra, true)
    }

    fn serve_without_token(&self) -> Child {
        self.spawn_serve(&[], false)
    }

    fn spawn_serve(&self, extra: &[&str], token: bool) -> Child {
        let mut args = vec!["serve", "--bind", "127.0.0.1:0"];
        args.extend_from_slice(extra);
        let mut command = self.command(&args);
        if !token {
            command.env_remove("CUEMESH_TOKEN");
        }
        command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }

    fn endpoint(&self) -> Option<serde_json::Value> {
        serde_json::from_slice(&std::fs::read(self.endpoint_file()).ok()?).ok()
    }

    fn endpoint_of(&self, pid: u32) -> serde_json::Value {
        wait_for("the published endpoint", || {
            self.endpoint()
                .filter(|entry| entry["pid"].as_u64() == Some(u64::from(pid)))
        })
    }
}

fn wait_for<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn exited(child: &mut Child) -> std::process::ExitStatus {
    wait_for("the process to exit", || child.try_wait().unwrap())
}

fn bind_of(entry: &serde_json::Value) -> String {
    entry["bind"].as_str().unwrap().to_owned()
}

/// A raw HTTP/1.1 GET returning `(status, raw_headers_and_body)`.
fn get_raw(bind: &str, path: &str, headers: &[(&str, &str)]) -> (u16, String) {
    let mut stream = TcpStream::connect(bind).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut request = format!("GET {path} HTTP/1.1\r\nConnection: close\r\n");
    if !headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("host"))
    {
        request.push_str(&format!("Host: {bind}\r\n"));
    }
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap();
    (status, response)
}

/// A raw HTTP/1.1 GET, so that the test controls the Host and Origin headers.
fn get(bind: &str, path: &str, headers: &[(&str, &str)]) -> (u16, String) {
    let (status, response) = get_raw(bind, path, headers);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or_default();
    (status, body)
}

fn authorized(bind: &str, path: &str, extra: &[(&str, &str)]) -> (u16, String) {
    let bearer = format!("Bearer {TOKEN}");
    let mut headers = vec![("Authorization", bearer.as_str())];
    headers.extend_from_slice(extra);
    get(bind, path, &headers)
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn reviewed_recall_survives_restart_and_rolls_back_with_an_etag() {
    use serde_json::{json, Value};
    let home = Home::new();
    let cli = |args: &[&str]| -> Value {
        let out = home.output(args);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    let service = Running(home.serve(&[]));
    let bind = bind_of(&home.endpoint_of(service.0.id()));
    let mut examples = Vec::new();
    for (q, text) in [
        ("blackout", "A black frame in the plate"),
        (
            "investigate blackout",
            "There was a black frame near the end",
        ),
    ] {
        let session = cli(&["sessions", "create", "probe"]);
        let id = session["id"].as_str().unwrap();
        let message = cli(&["sessions", "send", id, "--content", text]);
        examples.push(json!({"q":q,"target":{"clientId":"probe","contextId":id,
            "recordId":message["id"],"kind":"message"}}));
    }
    let experiment = json!({"training":[examples[0]],"holdout":[examples[1]],
        "edits":[{"op":"add","id":"frames","trigger":"blackout","alternative":"black frame"}]});
    let path = home.path().join("experiment.json");
    std::fs::write(&path, experiment.to_string()).unwrap();
    let file = path.to_str().unwrap();
    let preview = cli(&["evolution", "evaluate", "probe", "--file", file]);
    assert_eq!(preview["report"]["decision"], "improved", "{preview}");
    assert_eq!(cli(&["evolution", "show", "probe"])["revision"], 0);
    let approval = [
        "evolution",
        "promote",
        "probe",
        "--file",
        file,
        "--revision",
        "0",
        "--digest",
        preview["digest"].as_str().unwrap(),
    ];
    assert_eq!(cli(&approval)["revision"], 1);
    let query = "/api/v1/contexts/search?q=blackout&clientId=probe&retrieval=auto";
    let search = |addr: &str| -> Value {
        let (status, body) = authorized(addr, query, &[]);
        assert_eq!(status, 200);
        serde_json::from_str(&body).unwrap()
    };
    assert_eq!(search(&bind)["count"], 2);
    drop(service);
    let service = Running(home.serve(&[]));
    let bind = bind_of(&home.endpoint_of(service.0.id()));
    assert_eq!(search(&bind)["retrieval"]["revision"], 1);
    let stale = home.output(&approval);
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("412"));
    let reset = cli(&[
        "evolution",
        "rollback",
        "probe",
        "--revision",
        "1",
        "--to",
        "0",
    ]);
    assert_eq!(reset["revision"], 2);
    assert_eq!(search(&bind)["count"], 0);
    assert_eq!(
        cli(&["evolution", "show", "probe", "--scope", "memory"])["revision"],
        0
    );
}

#[test]
fn the_handshake_reports_version_and_owner_bindings() {
    let home = Home::new();
    let service = Running(home.serve(&[]));
    let entry = home.endpoint_of(service.0.id());
    assert_eq!(entry["product"], "CueMesh");
    assert_eq!(entry["api_version"], "v1");
    assert_eq!(entry["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(entry["token_required"], true);
    assert!(entry["started_at"].is_string());
    assert!(entry["takeover_api_version"].is_null());
    let raw = std::fs::read_to_string(home.endpoint_file()).unwrap();
    assert!(
        !raw.contains(TOKEN),
        "the endpoint record must not contain the token"
    );

    let bind = bind_of(&entry);
    let (status, _) = get(&bind, "/api/v1/runtime", &[]);
    assert_eq!(status, 401);
    let (status, body) = authorized(&bind, "/api/v1/runtime", &[]);
    assert_eq!(status, 200);
    let runtime: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(runtime["api_version"], "v1");
    assert_eq!(runtime["version"], env!("CARGO_PKG_VERSION"));
    let (_, body) = authorized(&bind, "/api/v1/daemon/status", &[]);
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["pid"].as_u64(), Some(u64::from(service.0.id())));
    assert!(entry["instance_id"].is_string());
    assert_eq!(runtime["instance_id"], entry["instance_id"]);
    assert_eq!(status["instance_id"], entry["instance_id"]);
    assert!(status["owner_pid"].is_null());
}

#[test]
fn a_second_service_for_the_same_home_is_refused() {
    let home = Home::new();
    let first = Running(home.serve(&[]));
    let entry = home.endpoint_of(first.0.id());
    let second = home.output(&["serve", "--bind", "127.0.0.1:0"]);
    assert_eq!(second.status.code(), Some(75));
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already running"), "{stderr}");
    assert_eq!(
        home.endpoint().unwrap()["pid"],
        entry["pid"],
        "the record must stay with the first service"
    );
}

#[test]
fn invalid_configuration_fails_with_the_configuration_exit_code() {
    let home = Home::new();
    let remote = home
        .command(&["serve", "--mode", "remote", "--bind", "127.0.0.1:0"])
        .env_remove("CUEMESH_TOKEN")
        .output()
        .unwrap();
    assert_eq!(remote.status.code(), Some(78));
    let missing = home.output(&["serve", "--bind", "127.0.0.1:0", "--dir", "does-not-exist"]);
    assert_eq!(missing.status.code(), Some(78));
    assert!(!home.endpoint_file().exists());
}

#[test]
fn the_service_exits_with_its_owner_and_withdraws_its_endpoint() {
    let home = Home::new();
    let run = || {
        let owner = Running(sleeper());
        let owner_pid = owner.0.id().to_string();
        let mut service = Running(home.serve(&["--owner-pid", &owner_pid]));
        let entry = home.endpoint_of(service.0.id());
        assert_eq!(entry["owner_pid"].as_u64(), Some(u64::from(owner.0.id())));
        assert_authenticated_listener(&entry);
        drop(owner);
        let status = exited(&mut service.0);
        assert!(status.success(), "{status}");
        assert!(
            !home.endpoint_file().exists(),
            "the endpoint record must be withdrawn"
        );
        assert!(
            !cuemesh_lifecycle::is_held(&home.path().join("run/cuemesh.service.lock")).unwrap()
        );
        entry
    };
    let first = run();
    // Reopen the same home immediately. Ports and PIDs can be recycled.
    let reopened = run();
    assert_ne!(first["instance_id"], reopened["instance_id"]);
}

#[test]
fn an_owner_that_is_not_running_is_rejected() {
    let home = Home::new();
    let mut finished = sleeper();
    let pid = finished.id().to_string();
    finished.kill().unwrap();
    finished.wait().unwrap();
    let output = home.output(&["serve", "--bind", "127.0.0.1:0", "--owner-pid", &pid]);
    assert_eq!(output.status.code(), Some(78));
}

#[test]
fn an_unauthenticated_listener_rejects_rebound_hosts_and_other_sites() {
    let home = Home::new();
    let service = Running(home.serve_without_token());
    let bind = bind_of(&home.endpoint_of(service.0.id()));
    let port = bind.rsplit(':').next().unwrap();
    let rebound = format!("attacker.example:{port}");
    assert_eq!(get(&bind, "/api/v1/runtime", &[("Host", &rebound)]).0, 421);
    let localhost = format!("localhost:{port}");
    assert_eq!(
        get(&bind, "/api/v1/runtime", &[("Host", &localhost)]).0,
        200
    );
    assert_eq!(
        get(
            &bind,
            "/api/v1/runtime",
            &[("Origin", "https://attacker.example")]
        )
        .0,
        403
    );
    assert_eq!(get(&bind, "/api/v1/runtime", &[("Origin", "null")]).0, 403);
    for origin in [
        "tauri://localhost",
        "http://tauri.localhost",
        "http://127.0.0.1:1420",
    ] {
        let (status, raw_response) = get_raw(&bind, "/api/v1/runtime", &[("Origin", origin)]);
        assert_eq!(status, 200, "{origin}");
        let lower = raw_response.to_ascii_lowercase();
        assert!(
            lower.contains(&format!("access-control-allow-origin: {origin}")),
            "missing CORS allow-origin header for {origin}: {raw_response}"
        );
        assert!(
            lower.contains("access-control-allow-credentials: true"),
            "missing CORS allow-credentials header for {origin}: {raw_response}"
        );
    }
    let proxied = [
        ("Origin", "https://cuemesh.example"),
        ("Sec-Fetch-Site", "same-origin"),
    ];
    assert_eq!(get(&bind, "/api/v1/runtime", &proxied).0, 200);
}

#[test]
fn a_token_protected_listener_admits_proxied_hosts_but_not_other_sites() {
    let home = Home::new();
    let service = Running(home.serve(&[]));
    let bind = bind_of(&home.endpoint_of(service.0.id()));
    let proxied = [("Host", "cuemesh.example")];
    assert_eq!(get(&bind, "/api/v1/runtime", &proxied).0, 401);
    assert_eq!(authorized(&bind, "/api/v1/runtime", &proxied).0, 200);
    assert_eq!(
        authorized(
            &bind,
            "/api/v1/runtime",
            &[("Origin", "https://attacker.example")]
        )
        .0,
        403
    );
}

/// Keep detached supervisors in their own test homes, including on assertion failure.
struct DaemonCleanup<'a>(Option<&'a Home>);

impl DaemonCleanup<'_> {
    fn stop(mut self) {
        let home = self.0.expect("daemon cleanup already disarmed");
        let result = home.output(&["daemon", "stop"]);
        assert!(
            result.status.success(),
            "daemon stop failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        for file in ["cuemesh.daemon.json.lock", "cuemesh.service.lock"] {
            assert!(
                !cuemesh_lifecycle::is_held(&home.path().join("run").join(file)).unwrap(),
                "{file} is still held after stop"
            );
        }
        assert!(
            !home.endpoint_file().exists(),
            "stopped daemon left a published endpoint"
        );
        self.0 = None;
    }
}

impl Drop for DaemonCleanup<'_> {
    fn drop(&mut self) {
        if let Some(home) = self.0 {
            let _ = home.command(&["daemon", "stop"]).output();
        }
    }
}

fn assert_authenticated_listener(peer: &serde_json::Value) {
    let bind = bind_of(peer);
    let addr: std::net::SocketAddr = bind.parse().unwrap();
    assert!(addr.ip().is_loopback() && addr.port() != 0);
    assert_eq!(peer["product"], "CueMesh");
    assert_eq!(peer["api_version"], "v1");
    assert_eq!(peer["mode"], "local");
    assert_eq!(peer["token_required"], true);
    assert_eq!(peer["version"], env!("CARGO_PKG_VERSION"));
    assert!(peer["instance_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    assert!(peer["pid"].as_u64().is_some_and(|pid| pid > 0));
    let (code, body) = authorized(&bind, "/api/v1/daemon/status", &[]);
    assert_eq!(code, 200);
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["status"], "running");
    assert_eq!(status["owner_authenticated"], true);
    for field in [
        "product",
        "mode",
        "bind",
        "version",
        "pid",
        "instance_id",
        "supervisor_pid",
        "owner_pid",
    ] {
        assert_eq!(status[field], peer[field], "listener disagrees on {field}");
    }
}

fn daemon_endpoint(home: &Home) -> serde_json::Value {
    let peer = wait_for("the daemon endpoint", || home.endpoint());
    assert_eq!(peer["takeover_api_version"], "v1");
    assert!(peer["supervisor_pid"].as_u64().is_some_and(|pid| pid > 0));
    assert_eq!(peer["owner_pid"], peer["supervisor_pid"]);
    assert_authenticated_listener(&peer);
    peer
}

#[derive(Debug, PartialEq, Eq)]
enum StartReceipt {
    Starting,
    Listening,
    Adopted,
}

// An ordinary start can return before publication. Only its exact supervisor
// can report that state. An adopting caller must always name the actual bind.
fn start_receipt(stdout: &str, stderr: &str, supervisor: u64, bind: &str) -> Option<StartReceipt> {
    let pending = stderr
        .lines()
        .any(|line| line == "CueMesh supervisor has started and is waiting for the listener");
    let mut lines = stdout.lines().filter(|line| line.starts_with("CueMesh "));
    let first = lines.next()?;
    let second = lines.next();
    if lines.next().is_some() {
        return None;
    }
    if first == format!("CueMesh daemon already running on {bind}") && second.is_none() && !pending
    {
        return Some(StartReceipt::Adopted);
    }
    if first != format!("CueMesh daemon started: pid {supervisor}") {
        return None;
    }
    match (second, pending) {
        (None, true) => Some(StartReceipt::Starting),
        (Some(line), false) if line == format!("CueMesh listening on http://{bind}") => {
            Some(StartReceipt::Listening)
        }
        _ => None,
    }
}

#[test]
fn starting_requires_the_matching_supervisor_and_an_explicit_wait_notice() {
    let pending = "CueMesh supervisor has started and is waiting for the listener";
    let started = "CueMesh daemon started: pid 42";
    let bind = "127.0.0.1:4010";
    assert_eq!(
        start_receipt(started, pending, 42, bind),
        Some(StartReceipt::Starting)
    );
    assert_eq!(start_receipt(started, "", 42, bind), None);
    assert_eq!(start_receipt(started, pending, 43, bind), None);
    let wrong = format!("{started}\nCueMesh listening on http://127.0.0.1:4011");
    assert_eq!(start_receipt(&wrong, pending, 42, bind), None);
    assert_eq!(start_receipt(&wrong, "", 42, bind), None);
    assert_eq!(
        start_receipt(
            "CueMesh daemon already running on 127.0.0.1:4011",
            "",
            42,
            bind
        ),
        None
    );
}

#[test]
fn the_daemon_starts_once_reports_status_and_stops_its_tree() {
    let home = Home::new();
    let cleanup = DaemonCleanup(Some(&home));
    let start = home.output(&["daemon", "start", "--bind", "127.0.0.1:0"]);
    assert!(
        start.status.success(),
        "{}",
        String::from_utf8_lossy(&start.stderr)
    );
    let status = || -> serde_json::Value {
        serde_json::from_slice(&home.output(&["daemon", "status"]).stdout).unwrap()
    };
    let running = wait_for("a running daemon with an endpoint", || {
        Some(status()).filter(|status| status["running"] == true && status["endpoint"].is_object())
    });
    let worker = running["endpoint"]["pid"].as_u64().unwrap();
    assert_eq!(running["worker_pid"].as_u64(), Some(worker));
    assert_eq!(running["endpoint"]["supervisor_pid"], running["pid"]);
    assert!(
        !std::fs::read_to_string(home.path().join("run").join("cuemesh.daemon.json"))
            .unwrap()
            .contains(TOKEN)
    );

    let again = home.output(&["daemon", "start", "--bind", "127.0.0.1:0"]);
    let unchanged = home.endpoint();
    cleanup.stop();
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert_eq!(unchanged.unwrap()["pid"], running["endpoint"]["pid"]);
    let stopped = status();
    assert_eq!(stopped["running"], false);
    assert!(home.endpoint().is_none());
    let stale = home.output(&["daemon", "stop"]);
    assert!(stale.status.success());
    let bind = bind_of(&running["endpoint"]);
    assert!(
        TcpStream::connect(&bind).is_err(),
        "the worker must have stopped"
    );
}

#[test]
fn concurrent_daemon_starts_share_one_authenticated_listener() {
    let home = Home::new();
    let cleanup = DaemonCleanup(Some(&home));
    let args = ["daemon", "start", "--bind", "127.0.0.1:0"];
    let start = || {
        home.command(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let pair = [start(), start()];
    let results = pair.map(|child| child.wait_with_output().unwrap());
    let peer = daemon_endpoint(&home);
    let supervisor = peer["supervisor_pid"].as_u64().unwrap();
    let bind = bind_of(&peer);
    let mut adopted = 0;
    for (index, result) in results.iter().enumerate() {
        assert!(
            result.status.success(),
            "daemon start {index} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        let receipt = start_receipt(
            &String::from_utf8_lossy(&result.stdout),
            &String::from_utf8_lossy(&result.stderr),
            supervisor,
            &bind,
        )
        .expect("start did not identify the authenticated listener or its starting supervisor");
        if receipt == StartReceipt::Adopted {
            adopted += 1;
        }
    }
    assert_eq!(adopted, 1, "one launcher must reuse the other's listener");
    let wrong = home
        .command(&args)
        .env("CUEMESH_TOKEN", "unrelated")
        .output()
        .unwrap();
    let missing = home
        .command(&args)
        .env_remove("CUEMESH_TOKEN")
        .output()
        .unwrap();
    let mut legacy = peer.clone();
    legacy["takeover_api_version"] = serde_json::Value::Null;
    std::fs::write(home.endpoint_file(), legacy.to_string()).unwrap();
    let unsupported = home.output(&args);
    legacy["takeover_api_version"] = "v2".into();
    std::fs::write(home.endpoint_file(), legacy.to_string()).unwrap();
    let incompatible = home.output(&args);
    std::fs::write(home.endpoint_file(), peer.to_string()).unwrap();
    let other = Home::new();
    let other_cleanup = DaemonCleanup(Some(&other));
    let separate = other.output(&args);
    assert!(separate.status.success());
    let independent = daemon_endpoint(&other);
    let unchanged = home.endpoint();
    assert_eq!(wrong.status.code(), Some(75));
    assert_eq!(missing.status.code(), Some(75));
    assert_eq!(unsupported.status.code(), Some(75));
    assert_eq!(incompatible.status.code(), Some(75));
    assert_eq!(unchanged.unwrap(), peer);
    assert_ne!(independent["instance_id"], peer["instance_id"]);
    cleanup.stop();
    assert_eq!(
        daemon_endpoint(&other),
        independent,
        "stopping one home changed the other"
    );
    other_cleanup.stop();
}

#[test]
fn daemon_rejects_same_relative_options_from_a_different_directory() {
    let home = Home::new();
    let a = home.path().join("first");
    let b = home.path().join("second");
    for dir in [&a, &b] {
        std::fs::create_dir_all(dir.join("tools")).unwrap();
    }
    let args = [
        "daemon",
        "start",
        "--bind",
        "127.0.0.1:0",
        "--skills-dir",
        "tools",
    ];
    let first = home.command(&args).current_dir(&a).output().unwrap();
    let second = home.command(&args).current_dir(&b).output().unwrap();
    let stop = home.output(&["daemon", "stop"]);
    assert!(stop.status.success());
    assert!(first.status.success());
    assert_eq!(second.status.code(), Some(75));
}

#[test]
fn invalid_staged_executable_falls_back_at_spawn() {
    use sha2::{Digest, Sha256};

    let home = Home::new();
    let upgrades = home.path().join("upgrades");
    std::fs::create_dir_all(&upgrades).unwrap();
    let invalid = b"not a Windows executable";
    let mut digest = Sha256::new();
    digest.update(invalid);
    let sha = hex::encode(digest.finalize());
    std::fs::write(
        upgrades.join(format!("cuemesh-{sha}{}", std::env::consts::EXE_SUFFIX)),
        invalid,
    )
    .unwrap();
    std::fs::write(
        upgrades.join("staged.json"),
        serde_json::json!({"sha256":sha}).to_string(),
    )
    .unwrap();

    let state = home.path().join("supervisor.json");
    let state_arg = state.to_string_lossy().into_owned();
    let mut supervisor = Running(
        home.command(&[
            "supervise",
            "--bind",
            "127.0.0.1:0",
            "--state-file",
            &state_arg,
        ])
        .env("CUEMESH_AUTO_UPGRADE", "apply")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap(),
    );
    let entry = wait_for("recovered worker endpoint", || {
        home.endpoint().filter(|entry| {
            entry["supervisor_pid"] == supervisor.0.id()
                && entry["version"] == env!("CARGO_PKG_VERSION")
        })
    });
    assert_eq!(entry["product"], "CueMesh");
    assert!(supervisor.0.try_wait().unwrap().is_none());
}

fn reconciled_worker_state(
    endpoint: Option<serde_json::Value>,
    state: Option<serde_json::Value>,
    supervisor_pid: &serde_json::Value,
    previous_pid: &serde_json::Value,
) -> Option<(serde_json::Value, serde_json::Value)> {
    let endpoint = endpoint.filter(|entry| {
        &entry["supervisor_pid"] == supervisor_pid && &entry["pid"] != previous_pid
    })?;
    let state = state.filter(|recorded| recorded["worker_pid"] == endpoint["pid"])?;
    Some((endpoint, state))
}

#[test]
fn reconciled_worker_state_waits_for_matching_supervisor_worker_pid() {
    use serde_json::json;

    let supervisor_pid = json!(42);
    let first_pid = json!(100);
    let restarted = json!({ "supervisor_pid": 42, "pid": 200 });
    let stale_endpoint = json!({ "supervisor_pid": 42, "pid": 100 });
    let other_supervisor = json!({ "supervisor_pid": 99, "pid": 200 });

    // Transition window: endpoint published before supervisor persists new worker_pid.
    assert!(reconciled_worker_state(
        Some(restarted.clone()),
        Some(
            json!({ "restarts": 1, "worker_pid": null, "last_exit": { "restart_delay_ms": 100 } })
        ),
        &supervisor_pid,
        &first_pid,
    )
    .is_none());
    // Stale worker_pid from before restart must not satisfy the wait.
    assert!(reconciled_worker_state(
        Some(restarted.clone()),
        Some(json!({ "restarts": 0, "worker_pid": 100 })),
        &supervisor_pid,
        &first_pid,
    )
    .is_none());
    // Missing state, old endpoint, or wrong supervisor must not satisfy the wait.
    assert!(
        reconciled_worker_state(Some(restarted.clone()), None, &supervisor_pid, &first_pid)
            .is_none()
    );
    assert!(reconciled_worker_state(
        Some(stale_endpoint),
        Some(json!({ "worker_pid": 100 })),
        &supervisor_pid,
        &first_pid,
    )
    .is_none());
    assert!(reconciled_worker_state(
        Some(other_supervisor),
        Some(json!({ "worker_pid": 200 })),
        &supervisor_pid,
        &first_pid,
    )
    .is_none());

    // Coherent state: endpoint and supervisor state agree on the restarted worker.
    let coherent_state =
        json!({ "restarts": 1, "worker_pid": 200, "last_exit": { "restart_delay_ms": 100 } });
    let (second, recorded) = reconciled_worker_state(
        Some(restarted.clone()),
        Some(coherent_state.clone()),
        &supervisor_pid,
        &first_pid,
    )
    .expect("matching endpoint and supervisor state should reconcile");
    assert_eq!(second, restarted);
    assert_eq!(recorded, coherent_state);
}

#[test]
fn the_supervisor_restarts_a_crashed_worker_with_backoff() {
    let home = Home::new();
    let state = home.path().join("supervisor.json");
    let state_arg = state.to_string_lossy().into_owned();
    let supervisor = Running(
        home.command(&[
            "supervise",
            "--bind",
            "127.0.0.1:0",
            "--restart-delay-ms",
            "100",
            "--state-file",
            &state_arg,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap(),
    );
    let first = wait_for("the first worker", || {
        home.endpoint()
            .filter(|entry| entry["supervisor_pid"].as_u64() == Some(u64::from(supervisor.0.id())))
    });
    kill(first["pid"].as_u64().unwrap() as u32);
    // The spawned worker can publish its endpoint before the supervisor persists
    // the new worker_pid (process_start_time + private state write).
    let (second, recorded) = wait_for("a restarted worker and matching supervisor state", || {
        let endpoint = home.endpoint();
        let recorded = std::fs::read(&state)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        reconciled_worker_state(endpoint, recorded, &first["supervisor_pid"], &first["pid"])
    });
    assert_eq!(recorded["restarts"], 1);
    assert_eq!(recorded["worker_pid"], second["pid"]);
    assert_eq!(recorded["last_exit"]["restart_delay_ms"], 100);
}

fn kill(pid: u32) {
    cuemesh_lifecycle::force_exit(pid).unwrap();
}

#[test]
fn web_ui_is_disabled_by_default_and_configurable_via_cli_env_patch_and_daemon() {
    let custom_web = tempfile::tempdir().unwrap();
    std::fs::write(
        custom_web.path().join("index.html"),
        "<!doctype html><title>Desktop Hosted Bundle</title>",
    )
    .unwrap();
    let custom_web_str = custom_web.path().to_string_lossy().into_owned();

    // 1. Default `cuemesh serve`: Web UI is disabled (404 JSON), API endpoints keep returning 200.
    {
        let home = Home::new();
        let service = Running(home.serve(&[]));
        let bind = bind_of(&home.endpoint_of(service.0.id()));

        for path in ["/", "/console", "/workbench"] {
            let (status, body) = get(&bind, path, &[]);
            assert_eq!(status, 404, "GET {path} should be 404 by default");
            let err: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(err["error"]["code"], "web_ui_disabled");
        }

        let (status, body) = authorized(&bind, "/api/v1/web-auth/network", &[]);
        assert_eq!(status, 200);
        let net: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(net["web_enabled"], false);
        assert_eq!(net["web_bundle_hosted"], false);

        let (status, body) = authorized(&bind, "/api/v1/runtime", &[]);
        assert_eq!(status, 200);
        let rt: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(rt["api_version"], "v1");
        assert_eq!(rt["features"]["web_ui"], false);
    }

    // 2. `CUEMESH_WEB_ENABLED=yes` enables `/` and `/console`.
    {
        let home = Home::new();
        let service = Running(
            home.command(&["serve", "--bind", "127.0.0.1:0"])
                .env("CUEMESH_WEB_ENABLED", "yes")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let bind = bind_of(&home.endpoint_of(service.0.id()));
        assert_eq!(get(&bind, "/", &[]).0, 200);
        assert_eq!(get(&bind, "/console", &[]).0, 200);
    }

    // 3. `--web-dir <DIR>` serves the custom bundle automatically, and `--web-enabled false` overrides it.
    {
        let home = Home::new();
        let service = Running(home.serve(&["--web-dir", &custom_web_str]));
        let bind = bind_of(&home.endpoint_of(service.0.id()));
        let (status, body) = get(&bind, "/", &[]);
        assert_eq!(status, 200);
        assert!(body.contains("Desktop Hosted Bundle"));
        let (status, net_body) = authorized(&bind, "/api/v1/web-auth/network", &[]);
        assert_eq!(status, 200);
        let net: serde_json::Value = serde_json::from_str(&net_body).unwrap();
        assert_eq!(net["web_enabled"], true);
        assert_eq!(net["web_bundle_hosted"], true);
    }
    {
        let home = Home::new();
        let service =
            Running(home.serve(&["--web-dir", &custom_web_str, "--web-enabled", "false"]));
        let bind = bind_of(&home.endpoint_of(service.0.id()));
        let (status, body) = get(&bind, "/", &[]);
        assert_eq!(status, 404);
        let err: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(err["error"]["code"], "web_ui_disabled");
    }

    // 4. Profile patch (`--patch`) enabling `web-ui` serves `/` and `/console`.
    {
        let home = Home::new();
        let patch_path = home.path().join("enable-web.patch.yaml");
        std::fs::write(&patch_path, "- id: web-ui\n  disabled: false\n").unwrap();
        let patch_str = patch_path.to_string_lossy().into_owned();
        let service = Running(home.serve(&["--patch", &patch_str]));
        let bind = bind_of(&home.endpoint_of(service.0.id()));
        assert_eq!(get(&bind, "/", &[]).0, 200);
        assert_eq!(get(&bind, "/console", &[]).0, 200);
    }

    // 5. `daemon start` forwards `--web-enabled` and `--web-dir` cleanly through `supervise` -> `serve`.
    {
        let home = Home::new();
        let start = home.output(&[
            "daemon",
            "start",
            "--bind",
            "127.0.0.1:0",
            "--web-enabled",
            "true",
            "--web-dir",
            &custom_web_str,
        ]);
        assert!(
            start.status.success(),
            "{}",
            String::from_utf8_lossy(&start.stderr)
        );
        let running = wait_for("running daemon endpoint", || home.endpoint());
        let bind = bind_of(&running);
        let (status, body) = get(&bind, "/", &[]);
        assert_eq!(status, 200);
        assert!(body.contains("Desktop Hosted Bundle"));
        let stop = home.output(&["daemon", "stop"]);
        assert!(stop.status.success());
    }
}
