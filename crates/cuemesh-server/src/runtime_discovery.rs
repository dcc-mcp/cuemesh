use super::{acp_send_request, spawn_agent_process};
use cuemesh_manifest::{AgentManifest, AgentType, Capabilities, Capability, Entrypoint};
use serde::Serialize;
use serde_json::{json, Value};
use std::env;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::{timeout, Duration, Instant};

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
    provider: &'static str,
    agent_type: AgentType,
    args: &'static [&'static str],
    protocol: Option<&'static str>,
}

const LOCAL_RUNTIMES: [RuntimeDefinition; 4] = [
    RuntimeDefinition {
        id: "claude-code",
        name: "Claude Code",
        program: "claude",
        provider: "anthropic",
        agent_type: AgentType::Claude,
        args: &[],
        protocol: Some("claude-cli"),
    },
    RuntimeDefinition {
        id: "codex",
        name: "Codex",
        program: "codex",
        provider: "openai",
        agent_type: AgentType::Generic,
        args: &["app-server"],
        protocol: Some("codex-app-server"),
    },
    RuntimeDefinition {
        id: "workbuddy",
        name: "WorkBuddy / CodeBuddy",
        program: "codebuddy",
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
        provider: "xai",
        agent_type: AgentType::CloudBot,
        args: &["--acp"],
        protocol: None,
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
    runtimes: [DetectedRuntime; 4],
    #[serde(skip)]
    workspace: PathBuf,
    #[serde(skip)]
    started: Option<Instant>,
}

impl LocalDiscovery {
    pub(super) fn new(workspace: PathBuf) -> Arc<Mutex<Self>> {
        let discovery = Arc::new(Mutex::new(Self {
            workspace,
            runtimes: LOCAL_RUNTIMES
                .map(|definition| DetectedRuntime::new(definition, Availability::Checking)),
            started: None,
        }));
        let background = discovery.clone();
        tokio::spawn(async move {
            Self::snapshot(&background).await;
        });
        discovery
    }

    pub(super) async fn snapshot(shared: &Arc<Mutex<Self>>) -> Self {
        let mut state = shared.lock().await;
        if state.started.is_none_or(|started| {
            !state.has_pending() && started.elapsed() >= Duration::from_secs(30)
        }) {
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
                    let shared = shared.clone();
                    let workspace = state.workspace.clone();
                    tokio::spawn(async move {
                        let begin = elapsed_ms(started);
                        let availability = probe(definition, &workspace).await;
                        let end = elapsed_ms(started);
                        let mut discovery = shared.lock().await;
                        let result = &mut discovery.runtimes[index];
                        result.availability = availability;
                        result.probe_start_ms = Some(begin);
                        result.probe_finish_ms = Some(end);
                        result.probe_duration_ms = Some(end.saturating_sub(begin));
                    });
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
        let program = if self.id == "grok-bot" {
            find_grok_command()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_else(|| self.program.to_owned())
        } else {
            self.program.to_owned()
        };
        let mut command = vec![program];
        command.extend(self.args.iter().map(|arg| (*arg).to_owned()));
        let mut entry = Entrypoint {
            command: Some(command),
            ..Entrypoint::default()
        };
        if let Some(protocol) = self.protocol {
            entry.extra.insert("protocol".into(), json!(protocol));
        }
        if self.id == "claude-code" {
            entry.extra.insert("tools".into(), json!(""));
        }
        entry.extra.insert("cwd".into(), json!(workspace));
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
    if definition.id == "claude-code" {
        find_claude_command(definition.program).is_some()
    } else if definition.id == "grok-bot" {
        find_grok_command().is_some()
    } else {
        find_command(definition.program).is_some()
    }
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

async fn probe(definition: RuntimeDefinition, workspace: &Path) -> Availability {
    match definition.id {
        "claude-code" => probe_claude(definition.program).await,
        "codex" => probe_codex(definition.program).await,
        _ => probe_workbuddy(definition.entrypoint(workspace), workspace).await,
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

async fn probe_workbuddy(entry: Entrypoint, workspace: &Path) -> Availability {
    let Ok(mut process) = spawn_agent_process(&entry, None, None, None).await else {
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
        12_000,
        None,
    )
    .await
    else {
        return Availability::NeedsVerification;
    };
    if initialized["result"]["protocolVersion"] != 1 {
        return Availability::NeedsConfiguration;
    }
    let Ok(opened) = acp_send_request(&mut process, json!({
        "jsonrpc":"2.0", "id":2, "method":"session/new", "params":{"cwd":workspace, "mcpServers":[]}
    }), 8_000, None).await else { return Availability::NeedsVerification };
    if opened["result"]["sessionId"].is_string() {
        Availability::Available
    } else if opened["error"]["data"]["category"] == "auth" {
        Availability::NeedsLogin
    } else {
        Availability::NeedsVerification
    }
}

pub(super) fn runtime_command(program: &str) -> Command {
    let executable = if program.eq_ignore_ascii_case("claude") {
        find_claude_command(program)
    } else {
        find_command(program)
    };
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
    let entry = match program {
        "claude" => "@anthropic-ai/claude-code/cli.js",
        "codex" => "@openai/codex/bin/codex.js",
        "codebuddy" => "@tencent-ai/codebuddy-code/bin/codebuddy",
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
        ("workbuddy", "WorkBuddy / CodeBuddy", "codebuddy"),
        ("grok-bot", "Grok Bot", "grok-bot"),
        ("grokbot", "Grok Bot", "grokbot"),
        ("grok", "Grok CLI", "grok"),
        ("gemini-cli", "Gemini CLI", "gemini"),
        ("opencode", "OpenCode", "opencode"),
        ("dsh", "DSH", "dsh"),
        ("monica", "Monica", "monica"),
        ("multica", "Multica", "multica"),
        ("cursor", "Cursor", "cursor"),
        ("kimi-cli", "Kimi CLI", "kimi"),
        ("qwen-code", "Qwen Code", "qwen"),
        ("goose", "Goose", "goose"),
        ("github-copilot", "GitHub Copilot", "copilot"),
        ("hermes-agent", "Hermes Agent", "hermes"),
        ("kiro-cli", "Kiro CLI", "kiro-cli"),
        ("openclaw", "OpenClaw", "openclaw"),
        ("pi", "Pi", "pi"),
        ("magpie", "Magpie Gateway", "magpie"),
    ]
    .into_iter()
    .filter_map(|(id, name, command)| {
        find_command(command).map(|_| InstalledCommand { id, name, command })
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
}

#[derive(serde::Deserialize, Default)]
struct ClaudeModelPicker {
    #[serde(default)]
    options: Vec<ClaudeModel>,
}

#[derive(Clone, serde::Deserialize)]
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

/// Read the model list from Claude Code's local model picker.
///
/// The model allowlist must reflect the actual picker catalog (or models
/// explicitly declared in the agent manifest), never capability overrides.
/// `CLAUDE_CODE_MODEL_CAPABILITIES` is an upstream variable that *overrides
/// capabilities* for a model pattern (`pattern=cap1,-cap2`, wildcards allowed);
/// its keys are not model IDs and may name retired models, so they must not be
/// treated as selectable models.
fn models_from_settings_bytes(bytes: &[u8]) -> Vec<ClaudeModel> {
    let mut out: Vec<ClaudeModel> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    if let Ok(settings) = serde_json::from_slice::<ClaudeSettings>(bytes) {
        if let Some(picker) = settings.model_picker {
            for opt in picker.options {
                if seen.insert(opt.model.clone()) {
                    out.push(opt);
                }
            }
        }
    }
    for (id, label) in CANONICAL_CLAUDE_MODELS {
        if seen.insert(id.to_string()) {
            out.push(ClaudeModel {
                model: id.to_string(),
                label: Some(label.to_string()),
            });
        }
    }
    out
}

pub(super) fn claude_models() -> Vec<ClaudeModel> {
    let config = env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            env::var_os(home).map(|path| PathBuf::from(path).join(".claude"))
        });
    let Some(file) = config.and_then(|path| std::fs::File::open(path.join("settings.json")).ok())
    else {
        return models_from_settings_bytes(&[]);
    };
    const MAX_BYTES: usize = 1024 * 1024;
    let mut bytes = Vec::new();
    if file
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > MAX_BYTES
    {
        return models_from_settings_bytes(&[]);
    }
    models_from_settings_bytes(&bytes)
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
            runtimes: std::array::from_fn::<_, 4, _>(|index| {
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
        for (statuses, expected) in [
            ([Available, Available, Available, Available], Ready("claude-code")),
            ([NeedsLogin, Available, Available, Available], Ready("codex")),
            (
                [Unavailable, NeedsVerification, Available, Available],
                Ready("workbuddy"),
            ),
            (
                [Unavailable, NeedsLogin, Missing, Available],
                Ready("grok-bot"),
            ),
            ([Missing, NeedsLogin, Unavailable, Missing], Recommendation::None),
            ([Checking, Available, Available, Available], Pending),
            ([Available, Checking, Checking, Checking], Ready("claude-code")),
            ([Missing, Available, Checking, Checking], Ready("codex")),
        ] {
            let runtimes = std::array::from_fn::<_, 4, _>(|index| {
                DetectedRuntime::new(LOCAL_RUNTIMES[index], statuses[index])
            });
            assert_eq!(primary(&runtimes), expected, "{statuses:?}");
        }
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
}
