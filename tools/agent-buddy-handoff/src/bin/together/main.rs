//! Self-contained, explicitly started offline handoff demonstration.
mod sample;
use reqwest::blocking::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Write},
    os::windows::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};
use uuid::Uuid;
use windows_sys::Win32::System::{JobObjects::*, Threading::GetCurrentProcess};

const NO_WINDOW: u32 = 0x08000000;
type Result<T> = std::result::Result<T, &'static str>;

fn own_children() -> Result<()> {
    // Keep the sole non-inheritable job handle until this process exits.
    // Windows then also releases descendants on Ctrl+C or console close.
    unsafe {
        let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if job.is_null()
            || SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of_val(&limits) as u32,
            ) == 0
            || AssignProcessToJobObject(job, GetCurrentProcess()) == 0
        {
            return Err("Windows child isolation unavailable");
        }
    }
    Ok(())
}

struct Owned(Child);
impl Drop for Owned {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(cmd: &mut Command) -> Result<Owned> {
    cmd.spawn()
        .map(Owned)
        .map_err(|_| "cannot start a bundled component")
}
fn command(path: &Path, home: &Path) -> Command {
    let mut c = Command::new(path);
    c.env_clear()
        .current_dir(home)
        .creation_flags(NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for k in ["SystemRoot", "WINDIR"] {
        if let Some(v) = std::env::var_os(k) {
            c.env(k, v);
        }
    }
    for k in [
        "USERPROFILE",
        "HOME",
        "TEMP",
        "TMP",
        "APPDATA",
        "LOCALAPPDATA",
        "CUEMESH_HOME",
        "PATH",
    ] {
        c.env(k, home);
    }
    c
}

fn checked(dir: &Path, name: &str, expected: &str) -> Result<PathBuf> {
    let path = dir.join(name);
    let mut file = fs::File::open(&path).map_err(|_| "extract the entire kit first")?;
    let mut sha = Sha256::new();
    std::io::copy(&mut file, &mut sha).map_err(|_| "unreadable component")?;
    if format!("{:x}", sha.finalize()) != expected {
        return Err("unexpected component digest");
    }
    Ok(path)
}

struct Api {
    base: String,
    client: Client,
}
impl Api {
    fn call(&self, path: &str, body: Option<Value>) -> Result<Value> {
        let url = format!("{}{path}", self.base);
        let req = if let Some(body) = body {
            self.client.post(url).json(&body)
        } else {
            self.client.get(url)
        };
        let res = req.send().map_err(|_| "local CueMesh unavailable")?;
        if !res.status().is_success() {
            return Err("CueMesh refused a demo request");
        }
        serde_json::from_reader(res).map_err(|_| "invalid CueMesh response")
    }
    fn run(&self, id: &str) -> Result<Value> {
        self.call(&format!("/api/v1/runs/{id}"), None)
    }
    fn wait(&self, id: &str, status: &str) -> Result<()> {
        for _ in 0..100 {
            if self.run(id)?["status"] == status {
                return Ok(());
            }
            sleep(Duration::from_millis(100));
        }
        Err("run status deadline")
    }
    fn cancel(&self, id: &str) -> Result<()> {
        self.call(&format!("/api/v1/runs/{id}/cancel"), Some(json!({})))?;
        Ok(())
    }
    fn delegate(&self, sid: &str, parent: &str, mode: &str) -> Result<String> {
        let args = json!({"action":"spawn","idempotency_key":format!("sample-{mode}-{parent}"),
            "label":"Offline scene check","task":format!("sample-{mode}"),"agent_id":"worker",
            "parent_session_id":sid,"parent_run_id":parent});
        let reply = self.call(
            "/mcp",
            Some(json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"cuemesh_subagent","arguments":args}})),
        )?;
        let v: Value = serde_json::from_str(
            reply["result"]["content"][0]["text"]
                .as_str()
                .ok_or("MCP refused delegation")?,
        )
        .map_err(|_| "invalid delegation receipt")?;
        id(&v["subagent"]["run_id"])
    }
}
fn id(v: &Value) -> Result<String> {
    v.as_str()
        .filter(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        })
        .map(str::to_owned)
        .ok_or("invalid local identifier")
}

struct Receiver(BufReader<fs::File>);
impl Receiver {
    fn request(&mut self, cmd: &str) -> Result<Value> {
        let token = Uuid::new_v4().as_u128() as u64;
        writeln!(
            self.0.get_mut(),
            "{}",
            json!({"cmd":cmd,"protocol_version":2,"token":token})
        )
        .map_err(|_| "IPC write failed")?;
        let mut raw = String::new();
        self.0
            .read_line(&mut raw)
            .map_err(|_| "IPC response missing")?;
        let v: Value = serde_json::from_str(&raw).map_err(|_| "invalid daemon response")?;
        if v["token"] != token && v["pong"] != token {
            return Err("IPC nonce mismatch");
        }
        Ok(v)
    }
    fn connect(endpoint: &str, process: &mut Owned) -> Result<Self> {
        for _ in 0..80 {
            if process.0.try_wait().ok().flatten().is_some() {
                return Err("private daemon exited");
            }
            if let Ok(file) = OpenOptions::new().read(true).write(true).open(endpoint) {
                let mut receiver = Self(BufReader::new(file));
                let pong = receiver.request("ping")?;
                if pong["pid"] != process.0.id() || pong["protocol_version"] != 2 {
                    return Err("unexpected daemon identity");
                }
                return Ok(receiver);
            }
            sleep(Duration::from_millis(100));
        }
        Err("Agent Buddy startup timeout")
    }
    fn status(&mut self) -> Result<String> {
        let reply = self.request("query")?;
        let rows = reply["snapshot"]["sessions"]
            .as_array()
            .ok_or("no daemon snapshot")?;
        match rows.as_slice() {
            [] => Ok("empty".into()),
            [row]
                if row["session"]
                    .as_str()
                    .is_some_and(|k| k.starts_with("cm-"))
                    && row["label"] == "CueMesh" =>
            {
                id(&row["status"])
            }
            _ => Err("unexpected session on isolated pipe"),
        }
    }
}

fn scenario(
    api: &Api,
    sid: &str,
    mode: &str,
    receiver: &mut Receiver,
    watch: &mut Owned,
    work: &Path,
) -> Result<()> {
    if receiver.status()? != "empty" {
        return Err("unexpected prior activity");
    }
    let marker = work.join("worker-finished");
    if marker.exists() {
        fs::remove_file(&marker).map_err(|_| "cannot reset sample")?;
    }
    let parent = id(&api.call(
        &format!("/api/v1/sessions/{sid}/runs"),
        Some(json!({"content":"Coordinate offline sample validation."})),
    )?["id"])?;
    api.wait(&parent, "running")?;
    println!("CueMesh: active parent. Assigning a local sample via MCP.");
    let child = api.delegate(sid, &parent, mode)?;
    if child != api.delegate(sid, &parent, mode)? {
        return Err("duplicate assignment");
    }
    let mut seen = false;
    let mut terminal = false;
    let mut stopped = false;
    let start = Instant::now();
    let mut previous = String::new();
    let expected = match mode {
        "failure" => "failed",
        "cancel" | "stop" => "cancelled",
        _ => "completed",
    };
    loop {
        if start.elapsed() > Duration::from_secs(22) {
            return Err("handoff deadline");
        }
        if !stopped && watch.0.try_wait().ok().flatten().is_some() {
            return Err("observer exited unexpectedly");
        }
        let status = receiver.status()?;
        if status != previous {
            println!("Agent Buddy IPC: {status}");
            previous = status.clone();
        }
        if status == "busy" && !seen {
            seen = true;
            if mode == "cancel" || mode == "stop" {
                sleep(Duration::from_millis(750));
                if mode == "stop" {
                    watch.0.kill().map_err(|_| "cannot stop owned observer")?;
                    stopped = true;
                }
                api.cancel(&child)?;
            }
        }
        if status == "done" || status == "failed" {
            if !seen
                || (status == "done" && expected != "completed")
                || (status == "failed" && expected != "failed")
            {
                return Err("handoff outcome mismatch");
            }
            terminal = true;
        }
        if seen && status == "empty" {
            if !terminal && !matches!(mode, "cancel" | "stop") {
                return Err("missing terminal receipt");
            }
            break;
        }
        sleep(Duration::from_millis(100));
    }
    api.wait(&child, expected)?;
    fs::write(marker, "checked").map_err(|_| "local receipt unavailable")?;
    api.wait(&parent, "completed")?;
    println!("PASS {mode}: child={expected}, receiver idle, duplicate suppressed");
    Ok(())
}

fn follow(root: &Path, work: &Path, pipe: &str, pid: u32, daemon: &mut Owned) -> Result<()> {
    let path = root.join("follow.json");
    if !fs::metadata(&path).is_ok_and(|meta| meta.is_file() && meta.len() <= 4096) {
        return Err("create a private follow.json from follow.example.json");
    }
    let scope: Value = serde_json::from_slice(&fs::read(path).map_err(|_| "unavailable scope")?)
        .map_err(|_| "invalid follow.json")?;
    if scope.as_object().map(|o| o.len()) != Some(5) {
        return Err("unexpected scope fields");
    }
    let port = scope["port"]
        .as_u64()
        .filter(|p| (1..=65535).contains(p))
        .ok_or("invalid port")?;
    let account = id(&scope["account"])?;
    let session = id(&scope["session"])?;
    let worker = id(&scope["worker"])?;
    let tool = id(&scope["tool"])?;
    let token = std::env::var("CUEMESH_TOKEN")
        .map_err(|_| "inject CUEMESH_TOKEN before starting follow")?;
    let mut observer = spawn(
        command(&root.join("cuemesh-shay.exe"), work)
            .args(["follow", &port.to_string(), &session, &worker, &tool])
            .env("CUEMESH_TOKEN", token)
            .env("CUEMESH_SHAY_ACCOUNT", account)
            .env("CUEMESH_SHAY_TEST_PIPE", pipe)
            .env("CUEMESH_SHAY_RECEIVER_PID", pid.to_string())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit()),
    )?;
    loop {
        if let Some(exit) = observer
            .0
            .try_wait()
            .map_err(|_| "observer state unavailable")?
        {
            return if exit.success() {
                Ok(())
            } else {
                Err("observer stopped")
            };
        }
        if daemon
            .0
            .try_wait()
            .map_err(|_| "receiver state unavailable")?
            .is_some()
        {
            return Err("private receiver stopped");
        }
        sleep(Duration::from_millis(250));
    }
}

fn run(headless: bool, check_all: bool, watching: bool) -> Result<()> {
    own_children()?;
    let exe = std::env::current_exe().map_err(|_| "no executable")?;
    let root = exe.parent().unwrap();
    let dir = root.join("runtime");
    let daemon = checked(
        &dir,
        "agent-buddy.exe",
        "1b96ef16a1665da225cb4fb51b20195c0407af9ef0a7db910a9bde2d6b2e2bb2",
    )?;
    let server = checked(
        &dir,
        "cuemesh.exe",
        "afb1ab2f29dcf1049eac1683598fdeae96099ca1540e499131ae8a0eb64886dd",
    )?;
    let temp = tempfile::Builder::new()
        .prefix("CueMesh Shay ")
        .tempdir()
        .map_err(|_| "cannot create isolated home")?;
    let work = temp.path();
    let manifests = work.join("manifests");
    fs::create_dir(&manifests).map_err(|_| "cannot create manifests")?;
    let agents:Vec<_>=["lead","worker"].iter().map(|name|json!({"id":name,"type":"generic",
        "entrypoints":{"acp":{"command":[exe,"--local-model",name],"protocol":"codex-app-server","cwd":work}},
        "capabilities":{"acp":"supported","sessions":"supported"}})).collect();
    fs::write(
        manifests.join("cuemesh.json"),
        json!({"apiVersion":"cuemesh.dev/v1","kind":"Team",
        "metadata":{"name":"offline-handoff"},"agents":agents})
        .to_string(),
    )
    .map_err(|_| "cannot write isolated manifests")?;
    let credential = Uuid::new_v4().simple().to_string() + &Uuid::new_v4().simple().to_string();
    let pipe = format!("agent-buddy-local-cuemesh-{}", Uuid::new_v4().simple());
    let endpoint = format!(r"\\.\pipe\{pipe}");
    if watching {
        println!(
            "READ ONLY | Waiting for new assignments in the authorized session. Ctrl+C to stop."
        );
    } else {
        println!(
            "OFFLINE DEMO | Local model simulator, real CueMesh delegation and Agent Buddy IPC."
        );
    }
    let mut daemon_cmd = command(&daemon, work);
    daemon_cmd
        .args([
            "daemon",
            "--isolated",
            "--no-guardian",
            "--endpoint",
            &endpoint,
            "--skin",
            "shay-belle-long",
        ])
        .env("AGENT_BUDDY_NO_UPDATE_CHECK", "1");
    // Preserve opt-in accessibility restrictions. Never force motion for live IPC.
    if std::env::var("AGENT_BUDDY_REDUCED_MOTION")
        .is_ok_and(|s| matches!(s.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
    {
        daemon_cmd.env("AGENT_BUDDY_REDUCED_MOTION", "1");
    }
    if headless {
        daemon_cmd.arg("--headless");
    }
    let mut buddy = spawn(&mut daemon_cmd)?;
    let mut receiver = Receiver::connect(&endpoint, &mut buddy)?;
    println!("PASS official Shay Final receiver: verified private PID and protocol v2");
    if watching {
        drop(receiver);
        return follow(root, work, &pipe, buddy.0.id(), &mut buddy);
    }
    let mut cue = spawn(
        command(&server, work)
            .args([
                "serve",
                "--mode",
                "local",
                "--profile",
                "superagent",
                "--dir",
            ])
            .arg(&manifests)
            .args([
                "--bind",
                "127.0.0.1:0",
                "--web-enabled",
                "false",
                "--owner-pid",
                &std::process::id().to_string(),
            ])
            .env("CUEMESH_TOKEN", &credential)
            .env("CUEMESH_AUTO_UPGRADE", "off")
            .env("CUEMESH_CODEX_SESSION_KEEP", "0"),
    )?;
    let record = work.join("run/cuemesh.endpoint.json");
    for _ in 0..150 {
        if record.is_file() {
            break;
        }
        if cue.0.try_wait().ok().flatten().is_some() {
            return Err("CueMesh exited early");
        }
        sleep(Duration::from_millis(100))
    }
    let meta: Value =
        serde_json::from_slice(&fs::read(record).map_err(|_| "CueMesh startup timeout")?)
            .map_err(|_| "invalid endpoint")?;
    let address = meta["bind"]
        .as_str()
        .and_then(|s| s.parse::<std::net::SocketAddr>().ok())
        .ok_or("missing endpoint")?;
    if address.ip() != std::net::Ipv4Addr::LOCALHOST
        || meta["pid"] != cue.0.id()
        || meta["token_required"] != true
    {
        return Err("wrong service identity");
    }
    let mut headers = reqwest::header::HeaderMap::new();
    let mut value =
        reqwest::header::HeaderValue::from_str(&format!("Bearer {credential}")).unwrap();
    value.set_sensitive(true);
    headers.insert(reqwest::header::AUTHORIZATION, value);
    let api = Api {
        base: format!("http://{address}"),
        client: Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .default_headers(headers)
            .build()
            .map_err(|_| "client error")?,
    };
    let sid = id(&api.call("/api/v1/sessions", Some(json!({"agent_id":"lead"})))?["id"])?;
    let mut watch = spawn(
        command(&root.join("cuemesh-shay.exe"), work)
            .stderr(Stdio::inherit())
            .args([
                "follow",
                &address.port().to_string(),
                &sid,
                "worker",
                "inspect_scene",
            ])
            .env("CUEMESH_TOKEN", &credential)
            .env("CUEMESH_SHAY_TEST_PIPE", &pipe)
            .env("CUEMESH_SHAY_ACCOUNT", "default")
            .env("CUEMESH_SHAY_RECEIVER_PID", buddy.0.id().to_string())
            .stdout(Stdio::piped()),
    )?;
    let mut ready = String::new();
    BufReader::new(watch.0.stdout.take().unwrap())
        .read_line(&mut ready)
        .map_err(|_| "observer not ready")?;
    if !ready.starts_with("READY") {
        return Err("observer refused session");
    }
    println!("PASS scoped watcher ready before first assignment");
    let modes: &[&str] = if check_all {
        &["success", "failure", "cancel", "stop"]
    } else {
        &["success"]
    };
    for mode in modes {
        scenario(&api, &sid, mode, &mut receiver, &mut watch, work)?;
    }
    println!("PASS all owned sessions closed. No external service used.");
    Ok(())
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("--sample-tool") => sample::tool(),
        Some("--local-model") => sample::model(args.get(1).is_some_and(|s| s == "lead")),
        Some("--verify") => run(true, true, false),
        Some("--headless") => run(true, false, false),
        Some("--follow") => run(
            std::env::var("AGENT_BUDDY_HEADLESS").as_deref() == Ok("1"),
            false,
            true,
        ),
        None => run(false, false, false),
        _ => Err("usage: together [--verify | --headless | --follow]"),
    };
    if let Err(msg) = result {
        eprintln!("CueMesh Shay: {msg}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}
