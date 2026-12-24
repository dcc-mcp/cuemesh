use super::{acp_send_request, openmausbot, spawn_agent_process, turn_timeouts};
use cuemesh_manifest::{AgentManifest, AgentType, Capabilities, Capability, Entrypoint};
use serde::Serialize;
use serde_json::{json, Value};
use std::env;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use tokio::process::Command;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{timeout, Duration, Instant};

const PROBE_TTL: Duration = Duration::from_secs(300);
const MAX_CONCURRENT_PROBES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Availability {
    Available,
    Checking,
    NeedsLogin,
    NeedsConfiguration,
    NeedsVerification,
    Unavailable,
    Missing,
}

#[derive(Clone, Copy)]
struct RuntimeDefinition {
    id: &'static str,
    name: &'static str,
    program: &'static str,
    aliases: &'static [&'static str],
    provider: &'static str,
    agent_type: AgentType,
    args: &'static [&'static str],
    protocol: Option<&'static str>,
}

const LOCAL_RUNTIMES: [RuntimeDefinition; 21] = [
    RuntimeDefinition {
        id: "claude-code",
        name: "Claude Code",
        program: "claude",
        aliases: &[],
        provider: "anthropic",
        agent_type: AgentType::Claude,
        args: &[],
        protocol: Some("claude-cli"),
    },
    RuntimeDefinition {
        id: "codex",
        name: "Codex",
        program: "codex",
        aliases: &[],
        provider: "openai",
        agent_type: AgentType::Generic,
        args: &["app-server"],
        protocol: Some("codex-app-server"),
    },
    RuntimeDefinition {
        id: "workbuddy",
        name: "WorkBuddy Code",
        program: "codebuddy",
        aliases: &["workbuddy-code", "codebuddy-code"],
        provider: "codebuddy",
        agent_type: AgentType::WorkBuddy,
        args: &[
            "--acp",
            "--no-session-persistence",
            "--tools",
            "",
            "--strict-mcp-config",
            "--mcp-config",
            r#"{"mcpServers":{}}"#,
            "--permission-mode",
            "default",
        ],
        protocol: None,
    },
    RuntimeDefinition {
        id: "grok-bot",
        name: "Grok Bot",
        program: "grok-bot",
        aliases: &[],
        provider: "xai",
        agent_type: AgentType::CloudBot,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "cursor",
        name: "Cursor",
        program: "cursor-agent",
        aliases: &["agent"],
        provider: "cursor",
        agent_type: AgentType::Cursor,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "opencode",
        name: "OpenCode",
        program: "opencode",
        aliases: &[],
        provider: "opencode",
        agent_type: AgentType::OpenCode,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "gemini-cli",
        name: "Gemini CLI",
        program: "gemini",
        aliases: &[],
        provider: "google",
        agent_type: AgentType::Generic,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "github-copilot",
        name: "GitHub Copilot",
        program: "copilot",
        aliases: &[],
        provider: "github",
        agent_type: AgentType::Generic,
        args: &["--acp", "--stdio"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "qwen-code",
        name: "Qwen Code",
        program: "qwen",
        aliases: &[],
        provider: "qwen",
        agent_type: AgentType::Generic,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "kimi-cli",
        name: "Kimi CLI",
        program: "kimi",
        aliases: &[],
        provider: "moonshot",
        agent_type: AgentType::Generic,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "goose",
        name: "Goose",
        program: "goose",
        aliases: &[],
        provider: "block",
        agent_type: AgentType::Generic,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "kiro-cli",
        name: "Kiro CLI",
        program: "kiro-cli",
        aliases: &[],
        provider: "aws",
        agent_type: AgentType::Generic,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "hermes-agent",
        name: "Hermes Agent",
        program: "hermes",
        aliases: &[],
        provider: "hermes",
        agent_type: AgentType::Generic,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "openclaw",
        name: "OpenClaw",
        program: "openclaw",
        aliases: &[],
        provider: "openclaw",
        agent_type: AgentType::Generic,
        args: &["acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "cline",
        name: "Cline",
        program: "cline",
        aliases: &[],
        provider: "cline",
        agent_type: AgentType::Generic,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "qoder",
        name: "Qoder",
        program: "qoder",
        aliases: &["qodercli"],
        provider: "qoder",
        agent_type: AgentType::Generic,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "auggie",
        name: "Auggie",
        program: "auggie",
        aliases: &[],
        provider: "augment",
        agent_type: AgentType::Generic,
        args: &["--acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "mistral-vibe",
        name: "Mistral Vibe",
        program: "vibe-acp",
        aliases: &[],
        provider: "mistral",
        agent_type: AgentType::Generic,
        args: &[],
        protocol: None,
    },
    RuntimeDefinition {
        id: "pi-acp",
        name: "Pi",
        program: "pi-acp",
        aliases: &[],
        provider: "pi",
        agent_type: AgentType::Generic,
        args: &[],
        protocol: None,
    },
    RuntimeDefinition {
        id: "dsh",
        name: "DeepSeek Harness (DSH)",
        program: "dsh",
        aliases: &[],
        provider: "deepseek",
        agent_type: AgentType::Generic,
        args: &["--profile", "acp"],
        protocol: None,
    },
    RuntimeDefinition {
        id: "openmausbot",
        name: "OpenMausBot",
        program: "openmausbot",
        aliases: &[],
        provider: "openmausbot",
        agent_type: AgentType::CloudBot,
        args: &[],
        protocol: Some(openmausbot::PROTOCOL),
    },
];

#[derive(Clone, Serialize)]
struct DetectedRuntime {
    id: &'static str,
    name: &'static str,
    command: &'static str,
    installed: bool,
    availability: Availability,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_availability: Option<Availability>,
    probe_start_ms: Option<u64>,
    probe_finish_ms: Option<u64>,
    probe_duration_ms: Option<u64>,
}

impl DetectedRuntime {
    fn new(definition: RuntimeDefinition, availability: Availability) -> Self {
        Self {
            id: definition.id,
            name: definition.name,
            command: definition.program,
            installed: availability != Availability::Missing,
            availability,
            last_availability: None,
            probe_start_ms: None,
            probe_finish_ms: None,
            probe_duration_ms: None,
        }
    }
}

/// Resolved availability for one agent runtime, shared by the agents and
/// runtimes endpoints so both report the same answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RuntimeAvailability {
    pub(super) available: bool,
    pub(super) pending: bool,
}

#[derive(Clone, Serialize)]
pub(super) struct LocalDiscovery {
    runtimes: [DetectedRuntime; LOCAL_RUNTIMES.len()],
    #[serde(skip)]
    workspace: PathBuf,
    #[serde(skip)]
    started: Option<Instant>,
    #[serde(skip)]
    generation: u64,
    #[serde(skip)]
    probe_limit: Arc<Semaphore>,
}

impl LocalDiscovery {
    pub(super) fn new(workspace: PathBuf) -> Arc<Mutex<Self>> {
        let discovery = Arc::new(Mutex::new(Self {
            workspace,
            runtimes: LOCAL_RUNTIMES
                .map(|definition| DetectedRuntime::new(definition, Availability::Checking)),
            started: None,
            generation: 0,
            probe_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES)),
        }));
        let background = discovery.clone();
        tokio::spawn(async move {
            Self::snapshot(&background, false).await;
        });
        discovery
    }

    pub(super) async fn snapshot(shared: &Arc<Mutex<Self>>, force_refresh: bool) -> Self {
        let mut state = shared.lock().await;
        let full_refresh = force_refresh
            || state
                .started
                .is_none_or(|started| !state.has_pending() && started.elapsed() >= PROBE_TTL);
        if full_refresh {
            state.generation = state.generation.wrapping_add(1);
            let generation = state.generation;
            let started = Instant::now();
            state.started = Some(started);
            for (index, definition) in LOCAL_RUNTIMES.into_iter().enumerate() {
                let previous = &state.runtimes[index];
                let availability = if installation(definition) {
                    Availability::Checking
                } else {
                    Availability::Missing
                };
                let mut runtime = DetectedRuntime::new(definition, availability);
                if previous.availability != Availability::Checking
                    && availability == Availability::Checking
                {
                    runtime.last_availability = Some(previous.availability);
                }
                state.runtimes[index] = runtime;
                if availability == Availability::Checking {
                    spawn_probe(
                        shared,
                        state.workspace.clone(),
                        state.probe_limit.clone(),
                        generation,
                        index,
                        definition,
                        started,
                    );
                }
            }
        } else {
            let generation = state.generation;
            let started = state.started.unwrap_or_else(Instant::now);
            for (index, definition) in LOCAL_RUNTIMES.into_iter().enumerate() {
                let installed_now = installation(definition);
                let current = state.runtimes[index].availability;
                if !installed_now
                    && !matches!(current, Availability::Missing | Availability::Checking)
                {
                    state.runtimes[index] = DetectedRuntime::new(definition, Availability::Missing);
                } else if installed_now && current == Availability::Missing {
                    let mut runtime = DetectedRuntime::new(definition, Availability::Checking);
                    runtime.last_availability = Some(Availability::Missing);
                    state.runtimes[index] = runtime;
                    spawn_probe(
                        shared,
                        state.workspace.clone(),
                        state.probe_limit.clone(),
                        generation,
                        index,
                        definition,
                        started,
                    );
                }
            }
        }
        state.clone()
    }

    pub(super) fn has_pending(&self) -> bool {
        self.runtimes
            .iter()
            .any(|runtime| runtime.availability == Availability::Checking)
    }

    // A host-level credential probe must never grant an isolated account
    // access to the default owner's bot, or block its separately supplied key.
    pub(super) async fn apply_account(&mut self, scope: &super::accounts::AccountScope) {
        if scope.account_id == super::accounts::DEFAULT_ACCOUNT_ID {
            return;
        }
        if let Some(bot) = self
            .runtimes
            .iter_mut()
            .find(|item| item.id == "openmausbot" && item.installed)
        {
            bot.last_availability = None;
            bot.probe_start_ms = None;
            bot.probe_finish_ms = None;
            bot.probe_duration_ms = None;
            bot.availability = bot_availability(
                openmausbot::probe_account(scope, self.generation, &self.probe_limit).await,
            );
        }
    }

    pub(super) fn recommendation(&self) -> Recommendation {
        primary(&self.runtimes)
    }

    pub(super) fn available(&self, id: &str) -> Option<bool> {
        self.availability(id).map(|value| value.available)
    }

    /// Availability plus a pending marker for one discovered runtime.
    /// `pending` is true while a (re)probe is in flight; `available` keeps the
    /// last known good answer during that window so callers can still act.
    pub(super) fn availability(&self, id: &str) -> Option<RuntimeAvailability> {
        self.runtimes
            .iter()
            .find(|runtime| runtime.id == id)
            .map(|runtime| RuntimeAvailability {
                available: runtime.availability == Availability::Available
                    || (runtime.availability == Availability::Checking
                        && runtime.last_availability == Some(Availability::Available)),
                pending: runtime.availability == Availability::Checking,
            })
    }

    pub(super) fn agents(workspace: &Path) -> Vec<AgentManifest> {
        LOCAL_RUNTIMES
            .iter()
            .map(|definition| AgentManifest {
                id: definition.id.into(),
                name: Some(definition.name.into()),
                provider: Some(definition.provider.into()),
                agent_type: definition.agent_type,
                entrypoints: [("acp".into(), definition.entrypoint(workspace))].into(),
                capabilities: Capabilities {
                    sessions: Capability::Supported,
                    acp: Capability::Supported,
                    ..Capabilities::default()
                },
                ..AgentManifest::default()
            })
            .collect()
    }
}

impl RuntimeDefinition {
    fn entrypoint(&self, workspace: &Path) -> Entrypoint {
        let mut entry = Entrypoint::default();
        if self.protocol == Some(openmausbot::PROTOCOL) {
            entry.endpoint = Some(openmausbot::ENDPOINT.into());
        } else {
            let mut command = vec![self.program.to_owned()];
            command.extend(self.args.iter().map(|arg| (*arg).to_owned()));
            entry.command = Some(command);
            entry.extra.insert("cwd".into(), json!(workspace));
        }
        if let Some(protocol) = self.protocol {
            entry.extra.insert("protocol".into(), json!(protocol));
        }
        if self.id == "claude-code" {
            entry.extra.insert("tools".into(), json!(""));
        }
        if matches!(
            self.id,
            "claude-code" | "codex" | "workbuddy" | "opencode" | "qwen-code" | "gemini-cli"
        ) {
            entry.extra.insert("discover_models".into(), json!(true));
            entry.extra.insert("runtime_id".into(), json!(self.id));
        }
        entry
            .extra
            .insert("local_runtime_default".into(), json!(true));
        entry
    }
}

pub(super) fn is_automatic(entry: &Entrypoint) -> bool {
    entry
        .extra
        .get("local_runtime_default")
        .and_then(Value::as_bool)
        == Some(true)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Recommendation {
    Ready(&'static str),
    Pending,
    None,
}

fn primary(runtimes: &[DetectedRuntime]) -> Recommendation {
    for runtime in runtimes {
        match runtime.availability {
            Availability::Available => return Recommendation::Ready(runtime.id),
            Availability::Checking => return Recommendation::Pending,
            _ => {}
        }
    }
    Recommendation::None
}

fn spawn_probe(
    shared: &Arc<Mutex<LocalDiscovery>>,
    workspace: PathBuf,
    probe_limit: Arc<Semaphore>,
    generation: u64,
    index: usize,
    definition: RuntimeDefinition,
    started: Instant,
) {
    let shared = shared.clone();
    tokio::spawn(async move {
        let Ok(_permit) = probe_limit.acquire_owned().await else {
            return;
        };
        let begin = elapsed_ms(started);
        let availability = probe(definition, &workspace).await;
        let end = elapsed_ms(started);
        let mut discovery = shared.lock().await;
        if discovery.generation != generation {
            return;
        }
        let result = &mut discovery.runtimes[index];
        result.availability = availability;
        result.probe_start_ms = Some(begin);
        result.probe_finish_ms = Some(end);
        result.probe_duration_ms = Some(end.saturating_sub(begin));
    });
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

async fn command_output(program: &str, arguments: &[&str]) -> Option<std::process::Output> {
    let mut command = runtime_command(program);
    super::agent_env::withhold_service_environment(&mut command);
    timeout(
        Duration::from_secs(8),
        command
            .args(arguments)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()
}

fn installation(definition: RuntimeDefinition) -> bool {
    if definition.protocol == Some(openmausbot::PROTOCOL) {
        return openmausbot::installed();
    }
    resolve_command(definition.program).is_some()
}

pub(super) fn resolve_command(program: &str) -> Option<PathBuf> {
    if program.eq_ignore_ascii_case("claude") {
        return find_claude_command(program);
    }
    if program.eq_ignore_ascii_case("grok-bot") {
        return find_grok_command();
    }
    if program.eq_ignore_ascii_case("codebuddy") {
        if let Some(explicit) = env::var("WORKBUDDY_CODE_BIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
        {
            return find_command(explicit.trim());
        }
    }
    if let Some(found) = find_command(program) {
        return Some(found);
    }
    LOCAL_RUNTIMES
        .iter()
        .find(|definition| definition.program.eq_ignore_ascii_case(program))
        .and_then(|definition| {
            definition
                .aliases
                .iter()
                .find_map(|alias| find_command(alias))
        })
}

pub(super) fn find_grok_command() -> Option<PathBuf> {
    if let Ok(explicit) = env::var("GROK_BOT_BIN") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            if let Some(found) = find_command(trimmed) {
                return Some(found);
            }
        }
    }
    ["grok-bot", "grokbot", "grok"]
        .into_iter()
        .find_map(find_command)
}

fn bot_availability(result: Result<(), openmausbot::Error>) -> Availability {
    match result {
        Ok(()) => Availability::Available,
        Err(openmausbot::Error::Configuration) => Availability::NeedsConfiguration,
        Err(openmausbot::Error::Unauthorized) => Availability::NeedsLogin,
        Err(openmausbot::Error::Transport) => Availability::Unavailable,
        Err(_) => Availability::NeedsVerification,
    }
}

async fn probe(definition: RuntimeDefinition, workspace: &Path) -> Availability {
    match definition.id {
        "claude-code" => probe_claude(definition.program).await,
        "codex" => probe_codex(definition.program).await,
        "openmausbot" => bot_availability(openmausbot::probe().await),
        // DSH mounts a complete plugin profile before it reads initialize.
        "dsh" => probe_acp(definition.entrypoint(workspace), workspace, 30_000).await,
        _ => probe_acp(definition.entrypoint(workspace), workspace, 12_000).await,
    }
}

async fn probe_claude(program: &str) -> Availability {
    let Some(output) = command_output(program, &["auth", "status", "--json"]).await else {
        return Availability::Unavailable;
    };
    match serde_json::from_slice::<Value>(&output.stdout)
        .ok()
        .and_then(|value| value["loggedIn"].as_bool())
    {
        Some(true) if output.status.success() => Availability::Available,
        Some(false) => Availability::NeedsLogin,
        _ => Availability::NeedsVerification,
    }
}

async fn probe_codex(program: &str) -> Availability {
    let Some(output) = command_output(program, &["login", "status"]).await else {
        return Availability::Unavailable;
    };
    let has_line = |prefix: &str| {
        [&output.stdout, &output.stderr].iter().any(|data| {
            String::from_utf8_lossy(data)
                .lines()
                .any(|line| line.starts_with(prefix))
        })
    };
    if has_line("Not logged in") {
        return Availability::NeedsLogin;
    }
    if !output.status.success() || !has_line("Logged in using") {
        return Availability::NeedsVerification;
    }
    match command_output(program, &["app-server", "--help"]).await {
        Some(supported) if supported.status.success() => Availability::Available,
        _ => Availability::Unavailable,
    }
}

fn is_acp_auth_error(response: &Value) -> bool {
    response.get("error").is_some_and(|error| {
        error["code"].as_i64() == Some(-32000) || error["data"]["category"].as_str() == Some("auth")
    })
}

async fn probe_acp(entry: Entrypoint, workspace: &Path, initialize_ms: u64) -> Availability {
    let Ok(mut process) = spawn_agent_process(&entry, None, None, None, None).await else {
        return Availability::Unavailable;
    };
    let Ok(initialized) = acp_send_request(
        &mut process,
        json!({
            "jsonrpc":"2.0", "id":1, "method":"initialize", "params":{
                "protocolVersion":1, "clientCapabilities":{},
                "clientInfo":{"name":"cuemesh", "version":env!("CARGO_PKG_VERSION")}
            }
        }),
        turn_timeouts::TurnLimits::fixed(Duration::from_millis(initialize_ms)),
        None,
        None,
    )
    .await
    else {
        process.terminate().await;
        return Availability::NeedsVerification;
    };
    if is_acp_auth_error(&initialized) {
        process.terminate().await;
        return Availability::NeedsLogin;
    }
    if initialized["result"]["protocolVersion"] != 1 {
        process.terminate().await;
        return Availability::NeedsConfiguration;
    }
    let Ok(opened) = acp_send_request(
        &mut process,
        json!({
            "jsonrpc":"2.0", "id":2, "method":"session/new", "params":{"cwd":workspace, "mcpServers":[]}
        }),
        turn_timeouts::TurnLimits::fixed(Duration::from_millis(15_000)),
        None,
        None,
    )
    .await
    else {
        process.terminate().await;
        return Availability::NeedsVerification;
    };
    process.terminate().await;
    if opened["result"]["sessionId"].is_string() {
        Availability::Available
    } else if is_acp_auth_error(&opened) {
        Availability::NeedsLogin
    } else {
        Availability::NeedsVerification
    }
}

pub(super) fn runtime_command(program: &str) -> Command {
    resolved_command(program, resolve_command(program))
}

/// Resolve the program and its dialect together at launch. PATH can change
/// after the directory was built, including when the service is already up.
pub(super) fn agent_command(program: &str, args: &[String]) -> Command {
    let executable = resolve_command(program);
    let native_grok = program.eq_ignore_ascii_case("grok-bot")
        && args == ["--acp"]
        && executable
            .as_deref()
            .and_then(Path::file_stem)
            .is_some_and(|stem| stem.eq_ignore_ascii_case("grok"));
    let mut command = resolved_command(program, executable);
    if native_grok {
        command.args(["agent", "stdio"]);
    } else {
        command.args(args);
    }
    command
}

fn resolved_command(program: &str, executable: Option<PathBuf>) -> Command {
    #[cfg(windows)]
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    #[cfg(windows)]
    if let Some(executable) = &executable {
        if matches!(
            executable.extension().and_then(|ext| ext.to_str()),
            Some("cmd" | "bat")
        ) {
            if let Some(mut command) = npm_runtime_command(program, executable) {
                command.creation_flags(CREATE_NO_WINDOW);
                return command;
            }
        }
    }
    let mut command = Command::new(executable.unwrap_or_else(|| program.into()));
    #[cfg(windows)]
    command.creation_flags(CREATE_NO_WINDOW);
    command
}

#[cfg(windows)]
fn npm_runtime_command(program: &str, shim: &Path) -> Option<Command> {
    let root = shim.parent()?;
    let modules = root.join("node_modules");
    if program.eq_ignore_ascii_case("codex") {
        let (abi, platform) = match std::env::consts::ARCH {
            "x86_64" => ("x86_64-pc-windows-msvc", "x64"),
            "aarch64" => ("aarch64-pc-windows-msvc", "arm64"),
            _ => return None,
        };
        let native = modules
            .join("@openai/codex/node_modules/@openai")
            .join(format!("codex-win32-{platform}/vendor/{abi}/bin/codex.exe"));
        if executable(&native) {
            return Some(Command::new(native));
        }
    }
    if program.eq_ignore_ascii_case("opencode") {
        let v2_native = modules.join("@opencode/cli/bin/opencode.exe");
        if executable(&v2_native) {
            return Some(Command::new(v2_native));
        }
        let platform = match std::env::consts::ARCH {
            "x86_64" => Some("x64"),
            "aarch64" => Some("arm64"),
            _ => None,
        };
        if let Some(platform) = platform {
            let v1_native = modules.join(format!(
                "opencode-ai/node_modules/opencode-windows-{platform}/bin/opencode.exe"
            ));
            if executable(&v1_native) {
                return Some(Command::new(v1_native));
            }
        }
    }
    let entry = match program.to_ascii_lowercase().as_str() {
        "claude" => "@anthropic-ai/claude-code/cli.js",
        "codex" => "@openai/codex/bin/codex.js",
        "codebuddy" | "codebuddy-code" | "workbuddy-code" => {
            "@tencent-ai/codebuddy-code/bin/codebuddy"
        }
        "dsh" => "@deepseek-ai/dsh/lib/bin.js",
        "gemini" => "@google/gemini-cli/bundle/gemini.js",
        "copilot" => "@github/copilot/npm-loader.js",
        "qwen" => [
            "@qwen-code/qwen-code/cli-entry.js",
            "@qwen-code/qwen-code/dist/cli.js",
        ]
        .into_iter()
        .find(|candidate| modules.join(candidate).is_file())?,
        _ => return None,
    };
    let entry = modules.join(entry);
    if !entry.is_file() {
        return None;
    }
    let node = root.join("node.exe");
    let node = if executable(&node) {
        node
    } else {
        find_command("node.exe")?
    };
    let mut command = Command::new(node);
    command.arg(entry);
    Some(command)
}

#[derive(Serialize)]
pub(super) struct InstalledCommand {
    id: &'static str,
    name: &'static str,
    command: &'static str,
}

pub(super) fn installed_commands() -> Vec<InstalledCommand> {
    [
        ("claude-code", "Claude Code", "claude"),
        ("codex", "Codex", "codex"),
        ("workbuddy", "WorkBuddy Code", "codebuddy"),
        ("grok-bot", "Grok Bot", "grok-bot"),
        ("grokbot", "Grok Bot", "grokbot"),
        ("grok", "Grok CLI", "grok"),
        ("gemini-cli", "Gemini CLI", "gemini"),
        ("opencode", "OpenCode", "opencode"),
        ("dsh", "DeepSeek Harness (DSH)", "dsh"),
        ("openmausbot", "OpenMausBot", "openmausbot"),
        ("monica", "Monica", "monica"),
        ("multica", "Multica", "multica"),
        ("cursor", "Cursor", "cursor-agent"),
        ("kimi-cli", "Kimi CLI", "kimi"),
        ("qwen-code", "Qwen Code", "qwen"),
        ("goose", "Goose", "goose"),
        ("github-copilot", "GitHub Copilot", "copilot"),
        ("hermes-agent", "Hermes Agent", "hermes"),
        ("kiro-cli", "Kiro CLI", "kiro-cli"),
        ("openclaw", "OpenClaw", "openclaw"),
        ("cline", "Cline", "cline"),
        ("qoder", "Qoder", "qoder"),
        ("auggie", "Auggie", "auggie"),
        ("mistral-vibe", "Mistral Vibe", "vibe-acp"),
        ("pi-acp", "Pi ACP", "pi-acp"),
        ("pi", "Pi", "pi"),
        ("magpie", "Magpie Gateway", "magpie"),
    ]
    .into_iter()
    .filter_map(|(id, name, command)| {
        resolve_command(command).map(|_| InstalledCommand { id, name, command })
    })
    .collect()
}

pub(super) fn find_command(program: &str) -> Option<PathBuf> {
    let path = Path::new(program);
    if path.is_absolute() || path.components().count() != 1 {
        return executable(path).then(|| path.to_owned());
    }
    let search_path = env::var_os("PATH")?;
    env::split_paths(&search_path)
        .filter(|directory| !directory.as_os_str().is_empty())
        .find_map(|directory| {
            let candidate = directory.join(path);
            #[cfg(windows)]
            if path.extension().is_none() {
                return ["exe", "cmd", "bat", "com"]
                    .into_iter()
                    .map(|extension| candidate.with_extension(extension))
                    .find(|candidate| executable(candidate));
            }
            executable(&candidate).then_some(candidate)
        })
}

pub(super) fn find_claude_command(program: &str) -> Option<PathBuf> {
    #[cfg(windows)]
    if program.eq_ignore_ascii_case("claude") {
        if let Some(native) = find_command("claude.exe") {
            return Some(native);
        }
        let shim = find_command(program)?;
        // npm puts its Windows launcher beside the installed native payload.
        let native = shim
            .parent()?
            .join("node_modules")
            .join("@anthropic-ai")
            .join("claude-code")
            .join("bin")
            .join("claude.exe");
        if executable(&native) {
            return Some(native);
        }
        return Some(shim);
    }
    find_command(program)
}

#[derive(serde::Deserialize, Default)]
struct ClaudeSettings {
    #[serde(default, rename = "modelPicker")]
    model_picker: Option<ClaudeModelPicker>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    env: std::collections::HashMap<String, Value>,
}

#[derive(serde::Deserialize, Default)]
struct ClaudeModelPicker {
    #[serde(default)]
    options: Vec<ClaudeModel>,
}

#[derive(serde::Deserialize, Default)]
struct ClaudeAdditionalOption {
    #[serde(default)]
    value: String,
    #[serde(default)]
    model: String,
    #[serde(default)]
    label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
pub(super) struct ClaudeModel {
    pub model: String,
    pub label: Option<String>,
}

/// Stable CLI aliases that Claude Code always accepts, plus the current
/// flagship IDs. These keep previously saved selections usable when the local
/// picker omits them.
const CANONICAL_CLAUDE_MODELS: [(&str, &str); 6] = [
    ("claude-sonnet-4-6", "Claude Sonnet 4.6"),
    ("claude-opus-4-6", "Claude Opus 4.6"),
    ("claude-haiku-4-5-20251001", "Claude Haiku 4.5"),
    ("sonnet", "Sonnet (Default Alias)"),
    ("opus", "Opus (Default Alias)"),
    ("haiku", "Haiku (Fast Alias)"),
];

const CLAUDE_DEFAULT_MODEL_ENV_KEYS: [&str; 4] = [
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
];

fn valid_discovered_model_id(id: &str) -> bool {
    !id.is_empty()
        && id != "default"
        && !id.starts_with('-')
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
}

fn push_unique_model(
    out: &mut Vec<ClaudeModel>,
    seen: &mut std::collections::HashSet<String>,
    model: impl Into<String>,
    label: Option<String>,
) {
    let id = model.into().trim().to_owned();
    if !valid_discovered_model_id(&id) || !seen.insert(id.clone()) {
        return;
    }
    let clean_label = label
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty() && s.len() <= 160 && !s.chars().any(char::is_control));
    out.push(ClaudeModel {
        model: id,
        label: clean_label,
    });
}

fn read_bounded_bytes(path: &Path, max_bytes: usize) -> Option<Vec<u8>> {
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    if file
        .take((max_bytes + 1) as u64)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > max_bytes
    {
        return None;
    }
    Some(bytes)
}

fn user_home_dir() -> Option<PathBuf> {
    let key = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    env::var_os(key)
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
}

/// Read the model list from Claude Code's local model picker.
///
/// The model allowlist must reflect the actual picker catalog (or models
/// explicitly declared in the agent manifest), never capability overrides.
/// `CLAUDE_CODE_MODEL_CAPABILITIES` is an upstream variable that *overrides
/// capabilities* for a model pattern (`pattern=cap1,-cap2`, wildcards allowed);
/// its keys are not model IDs and may name retired models, so they must not be
/// treated as selectable models.
#[cfg(test)]
fn models_from_settings_bytes(bytes: &[u8]) -> Vec<ClaudeModel> {
    models_from_claude_sources(bytes, &[])
}

fn models_from_claude_sources(settings_bytes: &[u8], claude_json_bytes: &[u8]) -> Vec<ClaudeModel> {
    let mut out: Vec<ClaudeModel> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    if let Ok(settings) = serde_json::from_slice::<ClaudeSettings>(settings_bytes) {
        if let Some(picker) = settings.model_picker {
            for opt in picker.options {
                push_unique_model(&mut out, &mut seen, opt.model, opt.label);
            }
        }
        if let Some(model) = settings.model {
            push_unique_model(&mut out, &mut seen, model, None);
        }
        for key in CLAUDE_DEFAULT_MODEL_ENV_KEYS {
            if let Some(val) = settings.env.get(key).and_then(Value::as_str) {
                push_unique_model(&mut out, &mut seen, val, None);
            }
        }
    }
    if !claude_json_bytes.is_empty() {
        if let Ok(root) = serde_json::from_slice::<Value>(claude_json_bytes) {
            if let Some(items) = root
                .get("additionalModelOptionsCache")
                .and_then(Value::as_array)
            {
                for raw in items {
                    if let Ok(opt) = serde_json::from_value::<ClaudeAdditionalOption>(raw.clone()) {
                        let id = if !opt.value.is_empty() {
                            opt.value
                        } else {
                            opt.model
                        };
                        push_unique_model(&mut out, &mut seen, id, opt.label);
                    }
                }
            }
        }
    }
    for (id, label) in CANONICAL_CLAUDE_MODELS {
        push_unique_model(&mut out, &mut seen, id, Some(label.to_string()));
    }
    out
}

pub(super) fn claude_models() -> Vec<ClaudeModel> {
    const MAX_BYTES: usize = 2 * 1024 * 1024;
    let config = env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| user_home_dir().map(|path| path.join(".claude")));
    let settings_bytes = config
        .as_ref()
        .and_then(|path| read_bounded_bytes(&path.join("settings.json"), MAX_BYTES))
        .unwrap_or_default();
    let claude_json_bytes = user_home_dir()
        .and_then(|home| read_bounded_bytes(&home.join(".claude.json"), 4 * 1024 * 1024))
        .unwrap_or_default();
    models_from_claude_sources(&settings_bytes, &claude_json_bytes)
}

fn parse_codebuddy_models(settings_bytes: &[u8], models_bytes: &[u8]) -> Vec<ClaudeModel> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    if let Ok(root) = serde_json::from_slice::<Value>(settings_bytes) {
        if let Some(model) = root.get("model").and_then(Value::as_str) {
            push_unique_model(&mut out, &mut seen, model, None);
        }
    }
    if let Ok(root) = serde_json::from_slice::<Value>(models_bytes) {
        let items = root
            .get("models")
            .and_then(Value::as_array)
            .or_else(|| root.as_array());
        for item in items.into_iter().flatten() {
            if let Some(s) = item.as_str() {
                push_unique_model(&mut out, &mut seen, s, None);
            } else if let Some(obj) = item.as_object() {
                let id = obj
                    .get("id")
                    .or_else(|| obj.get("model"))
                    .or_else(|| obj.get("slug"))
                    .or_else(|| obj.get("name"))
                    .and_then(Value::as_str);
                let label = obj
                    .get("displayName")
                    .or_else(|| obj.get("display_name"))
                    .or_else(|| obj.get("label"))
                    .or_else(|| obj.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(id) = id {
                    push_unique_model(&mut out, &mut seen, id, label);
                }
            }
        }
    }
    out
}

fn parse_opencode_models(bytes: &[u8]) -> Vec<ClaudeModel> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let Ok(root) = serde_json::from_slice::<Value>(bytes) else {
        return out;
    };
    for key in ["model", "small_model"] {
        if let Some(model) = root.get(key).and_then(Value::as_str) {
            push_unique_model(&mut out, &mut seen, model, None);
        }
    }
    if let Some(providers) = root.get("provider").and_then(Value::as_object) {
        for (provider_id, provider_cfg) in providers {
            if let Some(models) = provider_cfg.get("models").and_then(Value::as_object) {
                for (model_id, entry) in models {
                    let full_id = if model_id.contains('/') {
                        model_id.clone()
                    } else {
                        format!("{provider_id}/{model_id}")
                    };
                    let label = entry
                        .get("name")
                        .or_else(|| entry.get("label"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    push_unique_model(&mut out, &mut seen, full_id, label);
                }
            }
        }
    }
    out
}

fn parse_qwen_models(settings_bytes: &[u8], registry_bytes: &[u8]) -> Vec<ClaudeModel> {
    const MAX_MODELS: usize = 128;
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    if let Ok(root) = serde_json::from_slice::<Value>(settings_bytes) {
        if let Some(name) = root
            .pointer("/model/name")
            .or_else(|| root.get("model"))
            .and_then(Value::as_str)
        {
            push_unique_model(&mut out, &mut seen, name, None);
        }
        if let Some(providers) = root.get("modelProviders").and_then(Value::as_object) {
            for items in providers.values().filter_map(Value::as_array) {
                for item in items {
                    if let Some(id) = item.get("id").and_then(Value::as_str) {
                        let label = item
                            .get("name")
                            .or_else(|| item.get("label"))
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        push_unique_model(&mut out, &mut seen, id, label);
                    }
                }
            }
        }
    }
    if out.len() < MAX_MODELS {
        if let Ok(root) = serde_json::from_slice::<Value>(registry_bytes) {
            if let Some(models) = root.get("models").and_then(Value::as_object) {
                for (id, entry) in models {
                    if out.len() >= MAX_MODELS {
                        break;
                    }
                    let label = entry
                        .get("name")
                        .or_else(|| entry.get("displayName"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    push_unique_model(&mut out, &mut seen, id.clone(), label);
                }
            }
        }
    }
    out
}

fn parse_gemini_models(magpie_bytes: &[u8], settings_bytes: &[u8]) -> Vec<ClaudeModel> {
    const MAX_MODELS: usize = 128;
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for bytes in [magpie_bytes, settings_bytes] {
        let Ok(root) = serde_json::from_slice::<Value>(bytes) else {
            continue;
        };
        if let Some(model) = root
            .get("model")
            .and_then(Value::as_str)
            .or_else(|| root.pointer("/model/name").and_then(Value::as_str))
        {
            push_unique_model(&mut out, &mut seen, model, None);
        }
        if let Some(custom) = root
            .pointer("/customModelsConfig/customModels")
            .and_then(Value::as_object)
        {
            for (id, entry) in custom {
                if out.len() >= MAX_MODELS {
                    break;
                }
                let label = entry
                    .get("displayName")
                    .or_else(|| entry.get("label"))
                    .or_else(|| entry.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                push_unique_model(&mut out, &mut seen, id.clone(), label);
            }
        }
    }
    out
}

/// Discover public, non-secret local model catalogs configured for built-in ACP
/// agents (including gateway/proxy catalogs such as Magpie).
pub(super) fn local_acp_models(runtime_id: &str) -> Vec<ClaudeModel> {
    const MAX_BYTES: usize = 2 * 1024 * 1024;
    let Some(home) = user_home_dir() else {
        return Vec::new();
    };
    match runtime_id {
        "workbuddy" | "codebuddy" | "workbuddy-code" | "codebuddy-code" => {
            let dir = home.join(".codebuddy");
            let settings = read_bounded_bytes(&dir.join("settings.json"), MAX_BYTES)
                .unwrap_or_default();
            let models =
                read_bounded_bytes(&dir.join("models.json"), MAX_BYTES).unwrap_or_default();
            parse_codebuddy_models(&settings, &models)
        }
        "opencode" => {
            let bytes = read_bounded_bytes(
                &home.join(".config").join("opencode").join("opencode.json"),
                MAX_BYTES,
            )
            .unwrap_or_default();
            parse_opencode_models(&bytes)
        }
        "qwen-code" => {
            let dir = home.join(".qwen");
            let settings = read_bounded_bytes(&dir.join("settings.json"), MAX_BYTES)
                .unwrap_or_default();
            let registry = read_bounded_bytes(&dir.join("model-registry.json"), MAX_BYTES)
                .unwrap_or_default();
            parse_qwen_models(&settings, &registry)
        }
        "gemini-cli" => {
            let dir = home.join(".gemini");
            let magpie = read_bounded_bytes(
                &dir.join("antigravity-cli").join("magpie-settings.json"),
                MAX_BYTES,
            )
            .unwrap_or_default();
            let settings = read_bounded_bytes(&dir.join("settings.json"), MAX_BYTES)
                .unwrap_or_default();
            parse_gemini_models(&magpie, &settings)
        }
        _ => Vec::new(),
    }
}

fn executable(path: &Path) -> bool {
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `availability` keeps the last known good answer while a reprobe is in
    /// flight and marks the result pending; a missing runtime is never pending.
    #[test]
    fn availability_distinguishes_pending_from_missing() {
        use Availability::*;
        let discovery = LocalDiscovery {
            runtimes: std::array::from_fn::<_, { LOCAL_RUNTIMES.len() }, _>(|index| {
                let (availability, last) = match index {
                    0 => (Checking, Some(Available)),
                    1 => (Checking, None),
                    2 => (Missing, None),
                    _ => (Available, None),
                };
                let mut runtime = DetectedRuntime::new(LOCAL_RUNTIMES[index], availability);
                runtime.last_availability = last;
                runtime
            }),
            workspace: PathBuf::new(),
            started: None,
            generation: 0,
            probe_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES)),
        };
        assert_eq!(
            discovery.availability("claude-code"),
            Some(RuntimeAvailability {
                available: true,
                pending: true
            })
        );
        assert_eq!(
            discovery.availability("codex"),
            Some(RuntimeAvailability {
                available: false,
                pending: true
            })
        );
        assert_eq!(
            discovery.availability("workbuddy"),
            Some(RuntimeAvailability {
                available: false,
                pending: false
            })
        );
        assert_eq!(
            discovery.available("claude-code"),
            Some(true),
            "the bool helper must keep its previous behaviour"
        );
    }

    #[test]
    fn capability_overrides_do_not_widen_the_model_catalog() {
        // CLAUDE_CODE_MODEL_CAPABILITIES overrides capabilities by pattern;
        // its keys are NOT model IDs. A retired model mentioned only there
        // must not appear in the catalog or pass run-option validation.
        let bytes = br#"{
            "modelPicker": { "options": [
                {"model": "claude-sonnet-4-6", "label": "Sonnet"},
                {"model": "custom-live-model", "label": "Custom"}
            ]},
            "env": {
                "CLAUDE_CODE_MODEL_CAPABILITIES": "retired-model-=;claude-opus-5-5=vertex_fast_mode"
            }
        }"#;
        let models = models_from_settings_bytes(bytes);
        let ids: Vec<_> = models.iter().map(|item| item.model.as_str()).collect();
        assert!(ids.contains(&"custom-live-model"));
        assert!(ids.contains(&"claude-sonnet-4-6"));
        assert!(
            !ids.iter()
                .any(|id| id.contains("retired") || id.contains("claude-opus-5-5")),
            "capability patterns must not become selectable models: {ids:?}"
        );
    }

    #[test]
    fn model_catalog_uses_picker_options_and_canonical_aliases() {
        let bytes = br#"{
            "modelPicker": { "options": [{"model": "picker-only", "label": "Picker"}] }
        }"#;
        let models = models_from_settings_bytes(bytes);
        let ids: Vec<_> = models.iter().map(|item| item.model.as_str()).collect();
        assert_eq!(ids[0], "picker-only");
        for (id, _) in CANONICAL_CLAUDE_MODELS {
            assert!(ids.contains(&id), "missing canonical alias {id}");
        }
        // No duplicate entries.
        let unique: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len());
    }

    #[test]
    fn picks_only_ready_runtimes_in_product_order() {
        use Availability::*;
        use Recommendation::{Pending, Ready};
        let fill = |prefix: &[Availability]| -> [Availability; LOCAL_RUNTIMES.len()] {
            std::array::from_fn(|index| prefix.get(index).copied().unwrap_or(Missing))
        };
        for (statuses, expected) in [
            (
                fill(&[Available, Available, Available, Available]),
                Ready("claude-code"),
            ),
            (
                fill(&[NeedsLogin, Available, Available, Available]),
                Ready("codex"),
            ),
            (
                fill(&[Unavailable, NeedsVerification, Available, Available]),
                Ready("workbuddy"),
            ),
            (
                fill(&[Unavailable, NeedsLogin, Missing, Available]),
                Ready("grok-bot"),
            ),
            (
                fill(&[Unavailable, NeedsLogin, Missing, NeedsLogin, Available]),
                Ready("cursor"),
            ),
            (
                fill(&[
                    Unavailable,
                    NeedsLogin,
                    Missing,
                    Missing,
                    NeedsLogin,
                    Available,
                ]),
                Ready("opencode"),
            ),
            (
                fill(&[
                    Missing, Missing, Missing, Missing, Missing, Missing, Missing, Missing,
                    Missing, Missing, Missing, Missing, Missing, Missing, Missing, Missing,
                    Missing, Missing, Available,
                ]),
                Ready("pi-acp"),
            ),
            (
                fill(&[Missing, NeedsLogin, Unavailable, Missing, NeedsVerification]),
                Recommendation::None,
            ),
            (fill(&[Checking, Available, Available, Available]), Pending),
            (
                fill(&[Available, Checking, Checking, Checking]),
                Ready("claude-code"),
            ),
            (
                fill(&[Missing, Available, Checking, Checking]),
                Ready("codex"),
            ),
        ] {
            let runtimes = std::array::from_fn::<_, { LOCAL_RUNTIMES.len() }, _>(|index| {
                DetectedRuntime::new(LOCAL_RUNTIMES[index], statuses[index])
            });
            assert_eq!(primary(&runtimes), expected, "{statuses:?}");
        }
    }

    #[test]
    fn classifies_acp_auth_errors() {
        assert!(is_acp_auth_error(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "error": { "code": -32000, "message": "Authentication required" }
        })));
        assert!(is_acp_auth_error(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "error": { "code": -32001, "data": { "category": "auth" } }
        })));
        assert!(!is_acp_auth_error(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "error": { "code": -32603, "message": "Internal error" }
        })));
        assert!(!is_acp_auth_error(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "sessionId": "ses_1" }
        })));
    }

    #[test]
    fn local_agents_include_builtin_acp_runtimes() {
        let workspace = Path::new("/tmp/cuemesh-workspace");
        let agents = LocalDiscovery::agents(workspace);
        let ids: Vec<_> = agents.iter().map(|agent| agent.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "claude-code",
                "codex",
                "workbuddy",
                "grok-bot",
                "cursor",
                "opencode",
                "gemini-cli",
                "github-copilot",
                "qwen-code",
                "kimi-cli",
                "goose",
                "kiro-cli",
                "hermes-agent",
                "openclaw",
                "cline",
                "qoder",
                "auggie",
                "mistral-vibe",
                "pi-acp",
                "dsh",
                "openmausbot",
            ]
        );
        for agent in &agents {
            let entry = agent.entrypoints.get("acp").expect("acp entrypoint");
            assert!(is_automatic(entry));
        }
        assert_eq!(
            agents.iter().find(|a| a.id == "cursor").unwrap().agent_type,
            AgentType::Cursor
        );
        assert_eq!(
            agents
                .iter()
                .find(|a| a.id == "opencode")
                .unwrap()
                .agent_type,
            AgentType::OpenCode
        );
    }

    #[test]
    fn grok_bot_is_included_in_local_runtime_defaults() {
        let agents = LocalDiscovery::agents(Path::new("."));
        let grok = agents
            .iter()
            .find(|agent| agent.id == "grok-bot")
            .expect("grok-bot default runtime must be registered");
        assert_eq!(grok.agent_type, AgentType::CloudBot);
        assert_eq!(grok.provider.as_deref(), Some("xai"));
        assert!(grok.entrypoints.contains_key("acp"));
    }

    #[test]
    fn builtin_local_runtimes_enable_model_discovery_and_parse_proxy_catalogs() {
        let agents = LocalDiscovery::agents(Path::new("."));
        for id in [
            "claude-code",
            "codex",
            "workbuddy",
            "opencode",
            "qwen-code",
            "gemini-cli",
        ] {
            let entry = agents
                .iter()
                .find(|a| a.id == id)
                .and_then(|a| a.entrypoints.get("acp"))
                .expect("builtin runtime entrypoint");
            assert_eq!(
                entry.extra.get("discover_models").and_then(Value::as_bool),
                Some(true),
                "{id} must enable discover_models"
            );
        }

        // Claude merges modelPicker, explicit default env models, and additionalModelOptionsCache
        let claude = models_from_claude_sources(
            r#"{
                "modelPicker": { "options": [
                    {"model": "auto/gpt-6-astra", "label": "GPT-6-Astra · routing group"},
                    {"model": "workbuddy/claude-sonnet-5-5[1m]", "label": "Claude Sonnet 5.5 · WorkBuddy"}
                ]},
                "env": {
                    "ANTHROPIC_SMALL_FAST_MODEL": "hy-eval/hy4-flash",
                    "CLAUDE_CODE_MODEL_CAPABILITIES": "retired-only=effort"
                }
            }"#
            .as_bytes(),
            br#"{"additionalModelOptionsCache":[{"value":"claude-fable-5[1m]","label":"Fable"}]}"#,
        );
        let ids: Vec<_> = claude.iter().map(|m| m.model.as_str()).collect();
        assert!(ids.contains(&"auto/gpt-6-astra"));
        assert!(ids.contains(&"workbuddy/claude-sonnet-5-5[1m]"));
        assert!(ids.contains(&"hy-eval/hy4-flash"));
        assert!(ids.contains(&"claude-fable-5[1m]"));
        assert!(!ids.contains(&"retired-only"));

        let cb = parse_codebuddy_models(
            br#"{"model":"deepseek-v4.1-flash"}"#,
            br#"{"models":[{"id":"deepseek-v4-pro","displayName":"DeepSeek V4 Pro"}]}"#,
        );
        assert_eq!(cb.len(), 2);
        assert_eq!(cb[0].model, "deepseek-v4.1-flash");
        assert_eq!(cb[1].model, "deepseek-v4-pro");

        let oc = parse_opencode_models(
            br#"{"provider":{"hy":{"models":{"hy4-dev":{"name":"HY4 Dev"}}}}}"#,
        );
        assert_eq!(oc.len(), 1);
        assert_eq!(oc[0].model, "hy/hy4-dev");

        let gm = parse_gemini_models(
            br#"{"model":"magpie/hy-eval/hy4-flash","customModelsConfig":{"customModels":{"magpie/auto/gpt-6-astra":{"displayName":"GPT-6 Astra"}}}}"#,
            b"{}",
        );
        assert_eq!(gm.len(), 2);
        assert_eq!(gm[0].model, "magpie/hy-eval/hy4-flash");
        assert_eq!(gm[1].model, "magpie/auto/gpt-6-astra");
    }
}
