use clap::{Args, Subcommand, ValueEnum};
use reqwest::{redirect::Policy, Client, Method, Response, Url};
use serde_json::{json, Value};
use std::{fs, path::PathBuf, time::Duration};
mod evolution;
pub use evolution::Evolution;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, ValueEnum)]
pub enum Output {
    Json,
    Table,
}

#[derive(Subcommand)]
pub enum Agents {
    List,
    Get {
        id: String,
    },
    Create {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        manifest: Option<String>,
    },
    Update {
        id: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        manifest: Option<String>,
        #[arg(long, help = "Explicitly select Cuefile writeback, the default")]
        write_manifest: bool,
    },
    Delete {
        id: String,
        #[arg(long)]
        manifest: Option<String>,
        #[arg(long, help = "Explicitly select Cuefile writeback, the default")]
        write_manifest: bool,
    },
    Disable {
        id: String,
        #[arg(long, help = "Explicitly select Cuefile writeback, the default")]
        write_manifest: bool,
    },
}

#[derive(Subcommand)]
pub enum Sessions {
    List,
    Get {
        id: String,
    },
    Create {
        agent_id: String,
    },
    Messages {
        id: String,
    },
    Send {
        id: String,
        #[command(flatten)]
        message: Message,
    },
    Run {
        id: String,
        #[command(flatten)]
        message: Message,
        #[arg(long)]
        idempotency_key: Option<String>,
    },
}

#[derive(Args)]
pub struct Message {
    #[arg(long, required_unless_present = "content_file")]
    content: Option<String>,
    #[arg(long, conflicts_with = "content")]
    content_file: Option<PathBuf>,
    #[arg(long, conflicts_with = "context_file")]
    context: Option<String>,
    #[arg(long)]
    context_file: Option<PathBuf>,
}

#[derive(Subcommand)]
pub enum Tasks {
    List,
    Get { id: String },
    Cancel { id: String },
}

#[derive(Subcommand)]
pub enum Runs {
    List,
    Get {
        id: String,
    },
    Cancel {
        id: String,
    },
    Events {
        id: String,
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        after: i64,
        #[arg(long, default_value_t = 240)]
        timeout_secs: u64,
    },
}

#[derive(Args)]
pub struct DelegateArgs {
    /// Goal or task instruction to delegate to the CueMesh Super Agent.
    pub goal: String,
    #[arg(long, default_value = "auto", value_parser = ["auto", "fast", "fanout", "hyra"])]
    pub mode: String,
    #[arg(long)]
    pub agent: Option<String>,
    #[arg(long = "capability")]
    pub capabilities: Vec<String>,
    #[arg(long = "skill")]
    pub skill_ids: Vec<String>,
    #[arg(long)]
    pub dcc_app: Option<String>,
    #[arg(long)]
    pub dcc_instance: Option<String>,
    #[arg(long)]
    pub max_iterations: Option<u8>,
    #[arg(long)]
    pub timeout_secs: Option<u64>,
    #[arg(long)]
    pub intent_tag: Option<String>,
    #[arg(long)]
    pub caller: Option<String>,
    #[arg(long)]
    pub idempotency_key: Option<String>,
    #[arg(long, default_value_t = true)]
    pub wait: bool,
}

impl DelegateArgs {
    pub fn operation(self) -> Operation {
        let mut body = json!({
            "goal": self.goal,
            "mode": self.mode,
            "capabilities": self.capabilities,
            "skill_ids": self.skill_ids,
            "wait": self.wait,
            "source": "cli",
            "budget": {
                "max_iterations": self.max_iterations,
                "timeout_secs": self.timeout_secs,
            }
        });
        if let Some(agent) = self.agent {
            body["agent_id"] = json!(agent);
        }
        if self.dcc_app.is_some() || self.dcc_instance.is_some() {
            body["dcc_target"] = json!({
                "app": self.dcc_app,
                "instance_id": self.dcc_instance,
            });
        }
        if let Some(tag) = self.intent_tag {
            body["intent_tag"] = json!(tag);
        }
        let mut op = Operation::post(&["super", "runs"], body);
        op.key = self.idempotency_key;
        if let Some(caller) = self.caller {
            op.extra_headers.push(("X-CueMesh-Caller".into(), caller));
        }
        if let Ok(depth) = std::env::var("CUEMESH_CALL_DEPTH") {
            if !depth.trim().is_empty() {
                op.extra_headers
                    .push(("X-CueMesh-Call-Depth".into(), depth.trim().into()));
            }
        }
        if let Ok(chain) = std::env::var("CUEMESH_CALL_CHAIN") {
            if !chain.trim().is_empty() {
                op.extra_headers
                    .push(("X-CueMesh-Call-Chain".into(), chain.trim().into()));
            }
        }
        op
    }
}

#[derive(Subcommand)]
pub enum Runtimes {
    /// List registered private custom runtimes and cached health status.
    List,
    /// Show a single custom runtime spec and health snapshot.
    Get { id: String },
    /// Run a live protocol probe (binary, dynamic config.toml proxy, tracker gateway).
    Probe { id: String },
    /// Export a redacted shareable YAML template (scrubs OS user home paths).
    Export { id: String },
    /// Preview (or apply with backup) bidirectional MCP/Codex/A2A handshake config.
    Handshake {
        id: String,
        #[arg(long)]
        format: Option<String>,
        #[arg(
            long,
            help = "MCP surface mode: 'super-agent' (/mcp/super-agent) or 'legacy' (/mcp)"
        )]
        mode: Option<String>,
        #[arg(long)]
        apply: bool,
        #[arg(long)]
        target_path: Option<String>,
    },
    /// Remove a custom runtime spec.
    Delete { id: String },
}

impl Runtimes {
    pub fn operation(self) -> Operation {
        match self {
            Self::List => Operation::get(&["custom-runtimes"]),
            Self::Get { id } => Operation::get(&["custom-runtimes", &id]),
            Self::Probe { id } => Operation::post(&["custom-runtimes", &id, "probe"], json!({})),
            Self::Export { id } => Operation::get(&["custom-runtimes", &id, "export"]),
            Self::Handshake {
                id,
                format,
                mode,
                apply,
                target_path,
            } => {
                let mut body = json!({ "apply": apply });
                if let Some(f) = format {
                    body["format"] = json!(f);
                }
                if let Some(m) = mode {
                    body["mode"] = json!(m);
                }
                if let Some(t) = target_path {
                    body["target_path"] = json!(t);
                }
                Operation::post(&["custom-runtimes", &id, "handshake"], body)
            }
            Self::Delete { id } => Operation::new(Method::DELETE, &["custom-runtimes", &id]),
        }
    }
}

#[derive(Subcommand)]
pub enum Plugins {
    /// List mounted harness plugins and their current status.
    List,
    /// Inspect the live Three-Role Seam & BGPD Harness topology.
    Topology,
    /// Toggle a harness plugin on or off at runtime (reversible).
    Toggle {
        id: String,
        #[arg(long)]
        enabled: bool,
    },
}

pub struct Operation {
    method: Method,
    path: Vec<String>,
    body: Option<Value>,
    key: Option<String>,
    events: Option<(i64, u64)>,
    scope: Option<String>,
    revision: Option<u64>,
    pub(crate) query_pairs: Vec<(String, String)>,
    pub(crate) extra_headers: Vec<(String, String)>,
}

impl Operation {
    fn new(method: Method, path: &[&str]) -> Self {
        Self {
            method,
            path: path.iter().map(|segment| (*segment).to_owned()).collect(),
            body: None,
            key: None,
            events: None,
            scope: None,
            revision: None,
            query_pairs: Vec::new(),
            extra_headers: Vec::new(),
        }
    }

    pub(crate) fn get(path: &[&str]) -> Self {
        Self::new(Method::GET, path)
    }

    pub(crate) fn post(path: &[&str], body: Value) -> Self {
        let mut operation = Self::new(Method::POST, path);
        operation.body = Some(body);
        operation
    }

    pub(crate) fn patch(path: &[&str], body: Value) -> Self {
        let mut operation = Self::new(Method::PATCH, path);
        operation.body = Some(body);
        operation
    }
}

impl Plugins {
    pub fn operation(self) -> Operation {
        match self {
            Self::List => Operation::get(&["harness", "plugins"]),
            Self::Topology => Operation::get(&["harness", "topology"]),
            Self::Toggle { id, enabled } => {
                Operation::patch(&["harness", "plugins", &id], json!({ "enabled": enabled }))
            }
        }
    }
}

impl Agents {
    pub fn operation(self) -> Result<Operation> {
        let change = match self {
            Self::List => return Ok(Operation::get(&["agents"])),
            Self::Get { id } => return Ok(Operation::get(&["agents", &id])),
            Self::Create { file, manifest } => {
                json!({"action": "create", "manifest": manifest, "definition": definition(file)?})
            }
            Self::Update {
                id, file, manifest, ..
            } => {
                json!({"action": "update", "id": id, "manifest": manifest, "definition": definition(file)?})
            }
            Self::Delete { id, manifest, .. } => {
                json!({"action": "delete", "id": id, "manifest": manifest})
            }
            Self::Disable { id, .. } => json!({"action": "disable", "id": id}),
        };
        Ok(Operation::post(&["manifests", "agents", "changes"], change))
    }
}

fn definition(file: PathBuf) -> Result<Value> {
    Ok(serde_yaml::from_slice(&fs::read(file)?)?)
}

impl Message {
    fn body(self) -> Result<Value> {
        let content = match (self.content, self.content_file) {
            (Some(content), _) => content,
            (_, Some(file)) => fs::read_to_string(file)?,
            _ => return Err("message content is required".into()),
        };
        let context = match (self.context, self.context_file) {
            (Some(context), _) => Some(serde_json::from_str::<Value>(&context)?),
            (_, Some(file)) => Some(serde_json::from_slice(&fs::read(file)?)?),
            _ => None,
        };
        Ok(json!({"content": content, "context": context}))
    }
}

impl Sessions {
    pub fn operation(self) -> Result<Operation> {
        Ok(match self {
            Self::List => Operation::get(&["sessions"]),
            Self::Get { id } => Operation::get(&["sessions", &id]),
            Self::Create { agent_id } => {
                Operation::post(&["sessions"], json!({"agent_id": agent_id}))
            }
            Self::Messages { id } => Operation::get(&["sessions", &id, "messages"]),
            Self::Send { id, message } => {
                Operation::post(&["sessions", &id, "messages"], message.body()?)
            }
            Self::Run {
                id,
                message,
                idempotency_key,
            } => {
                let mut operation = Operation::post(&["sessions", &id, "runs"], message.body()?);
                operation.key = idempotency_key;
                operation
            }
        })
    }
}

impl Tasks {
    pub fn operation(self) -> Operation {
        match self {
            Self::List => Operation::get(&["tasks"]),
            Self::Get { id } => Operation::get(&["tasks", &id]),
            Self::Cancel { id } => Operation::new(Method::POST, &["tasks", &id, "cancel"]),
        }
    }
}

impl Runs {
    pub fn operation(self) -> Operation {
        match self {
            Self::List => Operation::get(&["runs"]),
            Self::Get { id } => Operation::get(&["runs", &id]),
            Self::Cancel { id } => Operation::new(Method::POST, &["runs", &id, "cancel"]),
            Self::Events {
                id,
                after,
                timeout_secs,
            } => {
                let mut operation = Operation::get(&["runs", &id, "events"]);
                operation.events = Some((after, timeout_secs));
                operation
            }
        }
    }
}

struct Service {
    client: Client,
    base: Url,
    token: Option<String>,
}

impl Service {
    async fn connect(explicit: Option<String>) -> Result<Self> {
        let path = crate::home::Home::current().endpoint();
        let endpoint = if explicit.is_some() {
            None
        } else if path.try_exists()? {
            Some(
                crate::endpoint::read(&path)
                    .filter(|entry| {
                        entry.product == "CueMesh"
                            && entry.pid != 0
                            && entry.bind.ip().is_loopback()
                            && entry.bind.port() != 0
                    })
                    .ok_or("invalid local CueMesh endpoint, check the service or use --url")?,
            )
        } else if std::env::var_os("CUEMESH_HOME").is_some_and(|v| !v.is_empty()) {
            return Err("no service in CUEMESH_HOME, start it or use --url".into());
        } else {
            None
        };
        let address = explicit
            .or_else(|| {
                endpoint
                    .as_ref()
                    .map(|entry| format!("http://{}", entry.bind))
            })
            .unwrap_or_else(|| "http://127.0.0.1:7474".to_owned());
        let base = Url::parse(&address).map_err(|_| "invalid CueMesh service URL")?;
        if !matches!(base.scheme(), "http" | "https")
            || base.host().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(
                "use an HTTP(S) CueMesh URL without credentials, query, or fragment".into(),
            );
        }
        let host = base.host_str().unwrap_or_default();
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        let token = std::env::var("CUEMESH_TOKEN")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if token.is_some() && base.scheme() == "http" && !loopback {
            return Err("an authenticated remote CueMesh URL must use HTTPS".into());
        }
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30));
        let service = Self {
            client: if loopback {
                client.no_proxy().build()?
            } else {
                client.build()?
            },
            base,
            token,
        };
        let runtime = service.request(Operation::get(&["runtime"])).await?;
        if runtime["product"] != "CueMesh" || runtime["api_version"] != "v1" {
            return Err("the endpoint does not identify itself as CueMesh API v1".into());
        }
        if let Some(endpoint) = endpoint {
            let status = service
                .request(Operation::get(&["daemon", "status"]))
                .await?;
            if status["pid"].as_u64() != Some(u64::from(endpoint.pid)) {
                return Err(
                    "CueMesh endpoint PID changed; check daemon status or use --url".into(),
                );
            }
            if let Some(id) = endpoint.instance_id {
                if id.is_empty()
                    || status["instance_id"] != id
                    || runtime.get("instance_id").is_some_and(|value| value != &id)
                {
                    return Err("CueMesh instance changed, rediscover the service".into());
                }
            }
        }
        Ok(service)
    }

    async fn request(&self, operation: Operation) -> Result<Value> {
        if operation
            .path
            .iter()
            .any(|segment| matches!(segment.as_str(), "" | "." | ".."))
        {
            return Err("a CueMesh resource ID is required".into());
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| "invalid CueMesh service URL")?
            .pop_if_empty()
            .extend(["api", "v1"])
            .extend(operation.path);
        if let Some(scope) = operation.scope {
            url.query_pairs_mut().append_pair("scope", &scope);
        }
        for (k, v) in operation.query_pairs {
            url.query_pairs_mut().append_pair(&k, &v);
        }
        if let Some((after, _)) = operation.events {
            url.query_pairs_mut()
                .append_pair("after", &after.to_string());
        }
        let mut request = self.client.request(operation.method, url).header(
            "Accept",
            if operation.events.is_some() {
                "text/event-stream"
            } else {
                "application/json"
            },
        );
        for (k, v) in operation.extra_headers {
            request = request.header(&k, &v);
        }
        if let Some((_, seconds)) = operation.events {
            request = request.timeout(Duration::from_secs(seconds));
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(key) = operation.key {
            request = request.header("Idempotency-Key", key);
        }
        if let Some(revision) = operation.revision {
            request = request.header("If-Match", format!("\"{revision}\""));
        }
        if let Some(body) = operation.body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(format_transport_error)?;
        let status = response.status();
        let bytes = read_body(response).await?;
        if !status.is_success() {
            let payload = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
            let detail = payload["error"].as_str().unwrap_or("request rejected");
            return Err(format!("CueMesh HTTP {status}: {detail}").into());
        }
        if let Some((after, _)) = operation.events {
            return parse_events(&bytes, after);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

fn format_transport_error(err: reqwest::Error) -> Box<dyn std::error::Error> {
    let err = err.without_url();
    if err.is_connect() {
        return format!(
            "management_service_unavailable: cannot reach the configured CueMesh management service ({err}); check `cuemesh daemon status` or pass --url"
        )
        .into();
    }
    if err.is_timeout() {
        return format!(
            "management_service_unavailable: the configured CueMesh management service did not respond in time ({err}); the request may have been processed, so check its state (for example `cuemesh daemon status`) before retrying"
        )
        .into();
    }
    Box::new(err)
}

fn format_body_read_error(err: reqwest::Error) -> Box<dyn std::error::Error> {
    let err = err.without_url();
    if err.is_timeout() {
        return format!(
            "management_service_unavailable: the configured CueMesh management service did not finish responding in time ({err}); a write may already have been processed, so check its state (for example `cuemesh daemon status`) before retrying"
        )
        .into();
    }
    Box::new(err)
}

async fn read_body(mut response: Response) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(format_body_read_error)? {
        if body.len() + chunk.len() > 64 * 1024 * 1024 {
            return Err("CueMesh response exceeds 64 MiB".into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn parse_events(bytes: &[u8], mut after: i64) -> Result<Value> {
    let lines = std::str::from_utf8(bytes)?.replace("\r\n", "\n");
    let mut events = Vec::new();
    for block in lines.split("\n\n") {
        let mut id = None;
        let mut kind = None;
        let mut data = Vec::new();
        for line in block.lines() {
            if let Some(value) = line.strip_prefix("id:") {
                id = Some(value.trim().parse::<i64>()?);
            } else if let Some(value) = line.strip_prefix("event:") {
                kind = Some(value.trim());
            } else if let Some(value) = line.strip_prefix("data:") {
                data.push(value.strip_prefix(' ').unwrap_or(value));
            }
        }
        if let (Some(id), Some(kind)) = (id, kind) {
            let data = serde_json::from_str::<Value>(&data.join("\n"))?;
            after = after.max(id);
            events.push(json!({"seq": id, "event_type": kind, "data": data}));
        }
    }
    Ok(json!({"events": events, "next_after": after}))
}

pub async fn execute(operation: Operation, url: Option<String>, output: Output) -> Result<()> {
    let result = Service::connect(url).await?.request(operation).await?;
    match output {
        Output::Json => println!("{}", serde_json::to_string_pretty(&result)?),
        Output::Table => print_table(&result),
    }
    Ok(())
}

fn print_table(value: &Value) {
    let collection = ["agents", "sessions", "messages", "tasks", "runs", "events"]
        .into_iter()
        .find_map(|key| value[key].as_array());
    if let Some(rows) = collection {
        let columns = [
            "id",
            "seq",
            "name",
            "agent_id",
            "type",
            "role",
            "status",
            "event_type",
            "title",
            "content",
        ];
        let headers: Vec<_> = columns
            .into_iter()
            .filter(|key| rows.iter().any(|row| row.get(key).is_some()))
            .collect();
        if !headers.is_empty() {
            println!("{}", headers.join("\t"));
            for row in rows {
                println!(
                    "{}",
                    headers
                        .iter()
                        .map(|key| cell(&row[*key]))
                        .collect::<Vec<_>>()
                        .join("\t")
                );
            }
        }
    } else if let Some(fields) = value.as_object() {
        for (key, value) in fields {
            println!("{key}\t{}", cell(value));
        }
    }
}

fn cell(value: &Value) -> String {
    match value {
        Value::String(text) => text.split_whitespace().collect::<Vec<_>>().join(" "),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connect_failure_reports_management_service_unavailable() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(2))
            .no_proxy()
            .build()
            .expect("build client");
        let err = client
            .get(format!("http://127.0.0.1:{port}/api/v1/sessions"))
            .send()
            .await
            .expect_err("closed port must fail");
        let msg = format_transport_error(err).to_string();
        assert!(msg.contains("management_service_unavailable"), "{msg}");
        assert!(msg.contains("daemon status"), "{msg}");
        assert!(
            !msg.contains(&port.to_string()),
            "must not leak URL/port: {msg}"
        );
    }

    #[tokio::test]
    async fn body_read_timeout_reports_service_did_not_finish_responding() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        let server = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n")
                    .await;
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });

        let client = Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_millis(200))
            .no_proxy()
            .build()
            .expect("build client");
        let response = client
            .get(format!("http://127.0.0.1:{port}/api/v1/sessions"))
            .send()
            .await
            .expect("headers arrive before body stall");
        let err = read_body(response)
            .await
            .expect_err("stalled body must time out");
        server.abort();

        let msg = err.to_string();
        assert!(msg.contains("management_service_unavailable"), "{msg}");
        assert!(msg.contains("did not finish responding in time"), "{msg}");
        assert!(msg.contains("may already have been processed"), "{msg}");
        assert!(
            !msg.contains(&port.to_string()),
            "must not leak URL/port: {msg}"
        );
    }
}
