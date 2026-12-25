//! Native adapter for the pi coding agent's long-lived JSONL RPC protocol
//! (`pi --mode rpc`). Pi owns its transcript; CueMesh owns the session
//! directory and resumes the stored pi session on follow-up turns.
use super::*;
use cuemesh_manifest::Entrypoint;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::AsyncReadExt;

const PROTOCOL: &str = "pi-rpc";
const PROBE_IDLE_MS: u64 = 8_000;
const COMMAND_TIMEOUT_MS: u64 = 15_000;
const PROMPT_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_TURN_IDLE_MS: u64 = 120_000;
const DEFAULT_TURN_LIMIT_MS: u64 = 1_800_000;
const DEFAULT_TOOL_IDLE_MS: u64 = 900_000;

pub(super) fn matches(entry: &cuemesh_manifest::Entrypoint) -> bool {
    entry.extra.get("protocol").and_then(Value::as_str) == Some(PROTOCOL)
}

pub(super) fn session_dir_key(session: &str) -> String {
    format!("session:{session}:pi")
}

fn next_id() -> String {
    format!("cuemesh-{}", Uuid::new_v4().simple())
}

/// Strict LF framing: only `\n` separates records, strip an optional trailing
/// `\r`, and never split on Unicode line or paragraph separators inside JSON.
fn take_records(buffer: &mut Vec<u8>) -> Result<Vec<Value>, ServerError> {
    let mut start = 0;
    let mut records = Vec::new();
    for index in 0..buffer.len() {
        if buffer[index] != b'\n' {
            continue;
        }
        let mut slice = &buffer[start..index];
        if slice.last() == Some(&b'\r') {
            slice = &slice[..slice.len() - 1];
        }
        if !slice.iter().all(u8::is_ascii_whitespace) {
            let value = serde_json::from_slice::<Value>(slice).map_err(|error| {
                ServerError::InvalidRequest(format!("pi RPC frame is not valid JSON: {error}"))
            })?;
            records.push(value);
        }
        start = index + 1;
    }
    buffer.drain(..start);
    Ok(records)
}

/// Read one complete LF-delimited JSON record, preserving partial bytes across
/// cancellation. Returns `None` when no full record is available yet.
async fn read_record(
    stdout: &mut BufReader<tokio::process::ChildStdout>,
    buffer: &mut Vec<u8>,
) -> Result<Option<Value>, ServerError> {
    loop {
        let records = take_records(buffer)?;
        if let Some(first) = records.into_iter().next() {
            return Ok(Some(first));
        }
        let mut chunk = [0u8; 4096];
        let read = stdout.read(&mut chunk).await.map_err(|error| {
            ServerError::InvalidRequest(format!("pi RPC stream read failed: {error}"))
        })?;
        if read == 0 {
            return Err(ServerError::InvalidRequest(
                "pi RPC process closed stdout before result".into(),
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

struct PiProcess {
    child: cuemesh_lifecycle::ContainedChild,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: BufReader<tokio::process::ChildStdout>,
    /// Drained asynchronously for diagnostics only; never parsed as protocol data.
    _stderr: tokio::task::JoinHandle<()>,
    buffer: Vec<u8>,
}

impl PiProcess {
    async fn terminate(&mut self) {
        let _ = self.child.kill().await;
    }

    async fn send(&mut self, command: Value) -> Result<(), ServerError> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| ServerError::InvalidRequest("pi RPC stdin is closed".into()))?;
        let mut line = serde_json::to_vec(&command)?;
        line.push(b'\n');
        stdin.write_all(&line).await.map_err(|error| {
            ServerError::InvalidRequest(format!("pi RPC command write failed: {error}"))
        })?;
        stdin.flush().await.map_err(|error| {
            ServerError::InvalidRequest(format!("pi RPC command flush failed: {error}"))
        })
    }

    /// Send a command and wait for the response with matching string `id`.
    /// Interleaved events and responses for other ids are returned in order so
    /// the caller can handle them without losing out-of-order replies.
    async fn exchange(
        &mut self,
        command: Value,
        timeout_ms: u64,
        events: &mut Vec<Value>,
    ) -> Result<Value, ServerError> {
        let id = command
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| ServerError::InvalidRequest("pi RPC command needs an id".into()))?
            .to_owned();
        let PiProcess {
            stdin,
            stdout,
            buffer,
            ..
        } = self;
        let stdin = stdin
            .as_mut()
            .ok_or_else(|| ServerError::InvalidRequest("pi RPC stdin is closed".into()))?;
        let mut line = serde_json::to_vec(&command)?;
        line.push(b'\n');
        let send = async {
            stdin.write_all(&line).await.map_err(|error| {
                ServerError::InvalidRequest(format!("pi RPC command write failed: {error}"))
            })?;
            stdin.flush().await.map_err(|error| {
                ServerError::InvalidRequest(format!("pi RPC command flush failed: {error}"))
            })
        };
        let receive = async {
            loop {
                let Some(value) = read_record(stdout, buffer).await? else {
                    continue;
                };
                if value.get("id").and_then(Value::as_str) == Some(id.as_str())
                    && value.get("type").is_none()
                {
                    return Ok(value);
                }
                events.push(value);
            }
        };
        // Send and read concurrently so a real-time RPC peer can respond
        // before it observes EOF on stdin.
        timeout(Duration::from_millis(timeout_ms), async {
            tokio::try_join!(send, receive).map(|(_, response)| response)
        })
        .await
        .map_err(|_| ServerError::InvalidRequest("pi RPC command timed out".into()))?
    }
}

/// Deterministic CueMesh-owned session directory inside the workspace.
fn owned_session_dir(state: &AppState, session: &str, entry: &Entrypoint) -> PathBuf {
    let mut digest =
        Hmac::<Sha256>::new_from_slice(b"cuemesh:pi:session-dir:v1").expect("valid HMAC key");
    digest.update(state.scope.account_id.as_bytes());
    digest.update(b"\0");
    digest.update(session.as_bytes());
    let name = format!("pi-{}", hex::encode(&digest.finalize().into_bytes()[..12]));
    let root = entrypoint_cwd(entry)
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("cuemesh-pi"));
    root.join("sessions").join(name)
}

async fn saved_session(state: &AppState, session: &str) -> (String, PathBuf) {
    let key = session_dir_key(session);
    let stored = state
        .store
        .settings(&key)
        .await
        .map(|(_, value)| value)
        .unwrap_or(Value::Null);
    let dir = stored
        .get("sessionDir")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_default();
    let pi_session = stored
        .get("piSession")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_default();
    (pi_session, dir)
}

fn spawn_command(
    program: &str,
    args: &[String],
    state: &AppState,
    session: &str,
    entry: &Entrypoint,
    resume: Option<&str>,
) -> Result<PiProcess, ServerError> {
    let dir = owned_session_dir(state, session, entry);
    std::fs::create_dir_all(&dir).map_err(|error| {
        ServerError::InvalidRequest(format!("pi session directory unavailable: {error}"))
    })?;
    let mut process = runtime_discovery::agent_command(program, args);
    agent_env::withhold_service_environment(&mut process);
    agent_env::augment_dccmcp_path(&mut process);
    if let Some(env_map) = entry.extra.get("env").and_then(Value::as_object) {
        for (key, value) in env_map {
            let key = key.trim();
            if key.is_empty() || agent_env::withheld(key) {
                continue;
            }
            if let Some(value) = value.as_str() {
                process.env(key, value);
            }
        }
    }
    process.arg("--session-dir").arg(&dir);
    if let Some(resume) = resume.filter(|id| !id.is_empty()) {
        process.arg("--session").arg(resume);
    }
    process
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(cwd) = entrypoint_cwd(entry) {
        process.current_dir(cwd);
    }
    let mut child = cuemesh_lifecycle::ContainedChild::spawn(&mut process).map_err(|error| {
        ServerError::InvalidRequest(format!("pi RPC command failed to start: {error}"))
    })?;
    let stderr = child.take_stderr();
    let stdin = child
        .take_stdin()
        .ok_or_else(|| ServerError::InvalidRequest("pi RPC command stdin is unavailable".into()))?;
    let stdout = BufReader::new(child.take_stdout().ok_or_else(|| {
        ServerError::InvalidRequest("pi RPC command stdout is unavailable".into())
    })?);
    let _stderr = tokio::spawn(async move {
        if let Some(mut stderr) = stderr {
            let mut sink = Vec::new();
            let _ = stderr.read_to_end(&mut sink).await;
        }
    });
    Ok(PiProcess {
        child,
        stdin: Some(stdin),
        stdout,
        _stderr,
        buffer: Vec::new(),
    })
}

fn spawn_session(
    state: &AppState,
    session: &str,
    entry: &Entrypoint,
    resume: Option<&str>,
) -> Result<PiProcess, ServerError> {
    let command = entry
        .command
        .as_ref()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| ServerError::InvalidRequest("pi RPC entrypoint needs a command".into()))?;
    spawn_command(&command[0], &command[1..], state, session, entry, resume)
}

fn is_provider_auth_error(response: &Value) -> bool {
    let mut combined = String::new();
    for field in ["error", "message"] {
        if let Some(text) = response.get(field).and_then(Value::as_str) {
            combined.push(' ');
            combined.push_str(&text.to_ascii_lowercase());
        }
    }
    [
        "no api key",
        "api key",
        "not authenticated",
        "unauthorized",
        "login",
    ]
    .into_iter()
    .any(|needle| combined.contains(needle))
}

/// Probe pi with `--no-session` so readiness checks never create or mutate a
/// persistent session.
pub(super) async fn probe(entry: &Entrypoint) -> runtime_discovery::Availability {
    let command = entry
        .command
        .as_ref()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| ServerError::InvalidRequest("pi command missing".into()));
    let Ok(mut process) = command.map(|command| {
        let mut process = runtime_discovery::agent_command(&command[0], &command[1..]);
        agent_env::withhold_service_environment(&mut process);
        process.arg("--no-session");
        process
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        process
    }) else {
        return runtime_discovery::Availability::Unavailable;
    };
    let mut child = match cuemesh_lifecycle::ContainedChild::spawn(&mut process) {
        Ok(child) => child,
        Err(_) => return runtime_discovery::Availability::Unavailable,
    };
    let mut stdin = child.take_stdin().unwrap();
    let mut stdout = BufReader::new(child.take_stdout().unwrap());
    let result = timeout(Duration::from_millis(PROBE_IDLE_MS), async {
        let id = next_id();
        let mut line = serde_json::to_vec(&json!({
            "type": "command", "id": id, "command": "get_state"
        }))
        .ok()?;
        line.push(b'\n');
        stdin.write_all(&line).await.ok()?;
        stdin.flush().await.ok()?;
        let mut buffer = Vec::new();
        loop {
            let Ok(Some(value)) = read_record(&mut stdout, &mut buffer).await else {
                return None;
            };
            if value.get("id").and_then(Value::as_str) == Some(id.as_str())
                && value.get("type").is_none()
            {
                return Some(value);
            }
        }
    })
    .await;
    let _ = child.kill().await;
    let Ok(Some(response)) = result else {
        return runtime_discovery::Availability::Unavailable;
    };
    if response.get("success").and_then(Value::as_bool) == Some(true) {
        runtime_discovery::Availability::Available
    } else if is_provider_auth_error(&response) {
        runtime_discovery::Availability::NeedsConfiguration
    } else {
        runtime_discovery::Availability::NeedsVerification
    }
}

struct TurnState {
    output: String,
    tools: HashMap<String, String>,
    usage: Option<Value>,
    model: Option<String>,
    thinking_level: Option<String>,
    pi_session: Option<String>,
    settled: bool,
    approvals: usize,
}

impl TurnState {
    fn new(sink: &DeltaSink<'_>) -> Self {
        let options = sink
            .task
            .options_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<run_options::RunOptions>(raw).ok());
        Self {
            output: String::new(),
            tools: HashMap::new(),
            usage: None,
            model: options.as_ref().and_then(|opts| opts.model.clone()),
            thinking_level: options.as_ref().and_then(|opts| opts.effort.clone()),
            pi_session: None,
            settled: false,
            approvals: 0,
        }
    }
}

/// Map pi's `message_update` deltas, tool execution events and usage into
/// CueMesh run events.
async fn handle_event(
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
) -> Result<(), ServerError> {
    match value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "message_update" => {
            if value["message"]["role"].as_str() != Some("assistant") {
                return Ok(());
            }
            let delta = value["assistantMessageEvent"]
                .get("delta")
                .or_else(|| value.get("delta"))
                .and_then(Value::as_str)
                .filter(|delta| !delta.is_empty());
            if let Some(delta) = delta {
                turn.output.push_str(delta);
                emit_prompt_delta(Some(sink), delta).await?;
            } else if let Some(text) = value["message"]
                .get("content")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter(|item| item["type"] == "text")
                        .filter_map(|item| item["text"].as_str())
                        .fold(String::new(), |mut out, text| {
                            out.push_str(text);
                            out
                        })
                })
                .filter(|text| !text.is_empty())
            {
                turn.output.push_str(&text);
                emit_prompt_delta(Some(sink), &text).await?;
            }
        }
        "tool_execution_start" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = value["toolName"].as_str().unwrap_or("tool").to_owned();
            let args = value.get("args");
            let kind = pi_tool_kind(&name, args);
            turn.tools.insert(id.clone(), name.clone());
            emit_tool_event(
                Some(sink),
                "prompt.tool.started",
                &id,
                &name,
                &format_tool_label(&name, summarize_tool_input(args).as_deref()),
                "running",
                kind,
            )
            .await?;
        }
        "tool_execution_update" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = value["toolName"].as_str().unwrap_or("tool").to_owned();
            let args = value.get("args");
            emit_tool_event(
                Some(sink),
                "prompt.tool.updated",
                &id,
                &name,
                &format_tool_label(&name, summarize_tool_input(args).as_deref()),
                "running",
                pi_tool_kind(&name, args),
            )
            .await?;
        }
        "tool_execution_end" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = turn.tools.remove(&id).unwrap_or_default();
            let failed = value["isError"].as_bool().unwrap_or(false);
            emit_tool_event(
                Some(sink),
                if failed {
                    "prompt.tool.failed"
                } else {
                    "prompt.tool.completed"
                },
                &id,
                &name,
                "",
                if failed { "failed" } else { "done" },
                None,
            )
            .await?;
        }
        "agent_settled" => {
            // Retries, compaction, steering and follow-up work can continue
            // after agent_end; only agent_settled completes the turn.
            turn.settled = true;
        }
        _ => {}
    }
    if let Some(usage) = value.get("usage").filter(|usage| usage.is_object()) {
        turn.usage = Some(usage.clone());
        if let Some(session) = sink.task.session_id.as_deref() {
            let raw = json!({
                "run_id": sink.task.id,
                "inputTokens": usage["input"].as_u64(),
                "outputTokens": usage["output"].as_u64(),
                "cachedInputTokens": usage["cacheRead"].as_u64(),
                "cacheWriteTokens": usage["cacheWrite"].as_u64(),
                "cost": usage["cost"].as_f64(),
            });
            let ev = event(session, "session.usage.raw", raw);
            let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
        }
    }
    Ok(())
}

fn pi_tool_kind(name: &str, args: Option<&Value>) -> Option<ToolKind> {
    ToolKind::claude(name, args).or_else(|| match name {
        "bash" | "exec" | "shell" => Some(ToolKind::CommandExecution),
        "edit" | "write" => Some(ToolKind::FileChange),
        "web_search" => Some(ToolKind::WebSearch),
        _ => name
            .strip_prefix("mcp__")
            .and_then(|rest| rest.split_once(':').or_else(|| rest.split_once("__")))
            .map(|_| ToolKind::Mcp),
    })
}

/// Accepted run options are confirmed from `get_state` before the turn starts
/// and recorded as a durable receipt for replay.
async fn confirm_options(
    process: &mut PiProcess,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
    other_responses: &mut Vec<Value>,
) -> Result<(), ServerError> {
    let run_opts = sink
        .task
        .options_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<run_options::RunOptions>(raw).ok());
    let requested_model = run_opts
        .as_ref()
        .and_then(|opts| opts.model.clone())
        .filter(|model| !model.is_empty() && !model.eq_ignore_ascii_case("default"));
    let requested_effort = run_opts
        .as_ref()
        .and_then(|opts| opts.effort.clone())
        .filter(|effort| !effort.is_empty() && !effort.eq_ignore_ascii_case("default"));
    if requested_model.is_none() && requested_effort.is_none() {
        return Ok(());
    }
    if let Some(model) = &requested_model {
        let response = process
            .exchange(
                json!({"type":"command","id":next_id(),"command":"set_model","args":{"modelId":model}}),
                COMMAND_TIMEOUT_MS,
                other_responses,
            )
            .await?;
        if response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi rejected the model selection");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
    }
    if let Some(effort) = &requested_effort {
        let response = process
            .exchange(
                json!({"type":"command","id":next_id(),"command":"set_thinking_level","args":{"level":effort}}),
                COMMAND_TIMEOUT_MS,
                other_responses,
            )
            .await?;
        if response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi rejected the thinking level");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
    }
    let response = process
        .exchange(
            json!({"type":"command","id":next_id(),"command":"get_state"}),
            COMMAND_TIMEOUT_MS,
            other_responses,
        )
        .await?;
    let pi_state = response.get("data").unwrap_or(&response);
    let effective_model = pi_state
        .get("model")
        .and_then(|m| m.get("id").or_else(|| m.get("modelId")).or(Some(m)))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let effective_effort = pi_state
        .get("thinkingLevel")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(model) = &requested_model {
        if effective_model.as_deref() != Some(model.as_str()) {
            return Err(sink
                .provider_failure(PROTOCOL, "pi did not confirm the requested model")
                .await);
        }
        turn.model = effective_model.clone();
    }
    if let Some(effort) = &requested_effort {
        if effective_effort.as_deref() != Some(effort.as_str()) {
            return Err(sink
                .provider_failure(PROTOCOL, "pi did not confirm the requested thinking level")
                .await);
        }
        turn.thinking_level = effective_effort.clone();
    }
    if let Some(session) = sink.task.session_id.as_deref() {
        let receipt = event(
            session,
            "prompt.options.accepted",
            json!({
                "run_id": sink.task.id,
                "attempt": sink.task.attempts,
                "provider": PROTOCOL,
                "model": effective_model,
                "effort": effective_effort,
            }),
        );
        if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
            return Err(ServerError::InvalidRequest("run stopped".into()));
        }
    }
    Ok(())
}

fn prompt_text(blocks: &Value) -> String {
    let mut parts = Vec::new();
    match blocks {
        Value::Array(items) => {
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        parts.push(text.to_owned());
                    }
                }
            }
        }
        Value::String(text) => parts.push(text.clone()),
        _ => {}
    }
    parts.join("\n\n")
}

fn timeout_values() -> (Duration, Duration, Duration) {
    let lookup = |name: &str| std::env::var(name).ok();
    let parse = |name: &str, default_ms: u64| {
        lookup(name)
            .and_then(|raw| raw.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default_ms)
    };
    (
        Duration::from_millis(parse("CUEMESH_PI_IDLE_TIMEOUT_MS", DEFAULT_TURN_IDLE_MS)),
        Duration::from_millis(parse("CUEMESH_PI_TURN_TIMEOUT_MS", DEFAULT_TURN_LIMIT_MS)),
        Duration::from_millis(parse("CUEMESH_PI_TOOL_TIMEOUT_MS", DEFAULT_TOOL_IDLE_MS)),
    )
}

fn silence_limit(
    idle: Duration,
    absolute: Duration,
    tool_idle: Duration,
    open_tools: usize,
) -> Duration {
    if open_tools > 0 {
        tool_idle.min(absolute)
    } else {
        idle.min(absolute)
    }
}

async fn save_session(
    state: &AppState,
    session: &str,
    pi_session: &str,
    dir: &Path,
    model: Option<&str>,
    thinking_level: Option<&str>,
) -> Result<(), ServerError> {
    let key = session_dir_key(session);
    let (revision, mut stored) = state.store.settings(&key).await?;
    let mut patch = json!({ "sessionDir": dir.to_string_lossy() });
    if !pi_session.is_empty() {
        patch["piSession"] = Value::String(pi_session.to_owned());
    }
    if let Some(model) = model {
        patch["model"] = Value::String(model.to_owned());
    }
    if let Some(level) = thinking_level {
        patch["thinkingLevel"] = Value::String(level.to_owned());
    }
    if let Some(object) = stored.as_object_mut() {
        if let Some(patch) = patch.as_object() {
            for (k, v) in patch {
                object.insert(k.clone(), v.clone());
            }
        }
    } else {
        stored = patch;
    }
    state.store.merge_settings(&key, revision, stored).await?;
    Ok(())
}

fn session_id_from_response(value: &Value) -> Option<String> {
    value
        .get("data")
        .unwrap_or(value)
        .get("sessionId")
        .or_else(|| value.get("session_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

/// Execute one CueMesh turn against a pi RPC process and return its final text
/// and usage. `agent_settled` is the only completion signal; `agent_end` alone
/// never ends a turn.
pub(super) async fn prompt(
    state: &AppState,
    session: &str,
    entry: &Entrypoint,
    blocks: &Value,
    sink: DeltaSink<'_>,
) -> Result<(Option<String>, Option<Value>), ServerError> {
    let (resume, saved_dir) = saved_session(state, session).await;
    let dir = if saved_dir.as_os_str().is_empty() {
        owned_session_dir(state, session, entry)
    } else {
        saved_dir
    };
    let mut process = spawn_session(state, session, entry, Some(&resume))?;
    let mut turn = TurnState::new(&sink);
    let mut pending_events = Vec::new();
    macro_rules! drain_events {
        () => {
            for value in std::mem::take(&mut pending_events) {
                handle_inbound(&value, sink, &mut turn, &mut process).await?;
            }
        };
    }
    let outcome: Result<(Option<String>, Option<Value>), ServerError> = async {
        let state_response = process
            .exchange(
                json!({"type":"command","id":next_id(),"command":"get_state"}),
                COMMAND_TIMEOUT_MS,
                &mut pending_events,
            )
            .await?;
        drain_events!();
        if state_response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = state_response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi RPC get_state failed");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        let pi_state = state_response.get("data").unwrap_or(&state_response);
        turn.model = pi_state
            .get("model")
            .and_then(|m| m.get("id").or_else(|| m.get("modelId")).or(Some(m)))
            .and_then(Value::as_str)
            .map(str::to_owned);
        turn.thinking_level = pi_state
            .get("thinkingLevel")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let models_response = process
            .exchange(
                json!({"type":"command","id":next_id(),"command":"get_available_models"}),
                COMMAND_TIMEOUT_MS,
                &mut pending_events,
            )
            .await?;
        drain_events!();
        if models_response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = models_response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi RPC get_available_models failed");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        confirm_options(&mut process, sink, &mut turn, &mut pending_events).await?;
        drain_events!();
        let mut args = json!({ "message": prompt_text(blocks) });
        if state.store.session_resume(session).await?["needs_reconciliation"] != true {
            // Steering and follow-ups are managed by CueMesh's durable input queue.
            args["streamingBehavior"] = Value::String("steer".into());
        }
        let prompt_response = process
            .exchange(
                json!({"type":"command","id":next_id(),"command":"prompt","args":args}),
                PROMPT_TIMEOUT_MS,
                &mut pending_events,
            )
            .await?;
        drain_events!();
        if prompt_response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = prompt_response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi RPC rejected the prompt");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        if let Some(pi_session) = session_id_from_response(&prompt_response) {
            turn.pi_session = Some(pi_session);
        }
        if prompt_response["data"]["disposition"].as_str() == Some("handled") {
            // No run started; finish without waiting for agent_settled.
            return Ok((None, None));
        }
        sink.arm_dispatch().await?;
        let (idle, absolute, tool_idle) = timeout_values();
        let started = Instant::now();
        let mut progress = interval(Duration::from_millis(200));
        progress.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut ready_tick = interval(Duration::from_millis(120));
        ready_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending_steer: Option<(String, String)> = None;
        loop {
                let open_tools = turn.tools.len();
            let ready = pending_steer.is_none() && open_tools == 0;
            let limit = silence_limit(idle, absolute, tool_idle, open_tools)
                .saturating_sub(started.elapsed());
            tokio::select! {
                biased;
                record = timeout(limit, read_record(&mut process.stdout, &mut process.buffer)) => {
                    let Ok(Ok(Some(value))) = record else {
                        return Err(sink.provider_failure(PROTOCOL, "pi RPC turn timed out").await);
                    };
                    handle_inbound(&value, sink, &mut turn, &mut process).await?;
                    if turn.settled {
                        break;
                    }
                }
                _ = ready_tick.tick(), if ready => {
                    if let Some(input) = sink.store.reserve_input(sink.task).await? {
                        let steer_id = next_id();
                        process.send(json!({
                            "type": "command", "id": steer_id,
                            "command": "steer", "args": {"message": input.content}
                        })).await?;
                        pending_steer = Some((steer_id, input.id));
                    }
                }
                _ = progress.tick() => {
                    if started.elapsed() >= absolute
                        || started.elapsed() >= silence_limit(idle, absolute, tool_idle, turn.tools.len())
                    {
                        return Err(sink.provider_failure(PROTOCOL, "pi RPC turn timed out").await);
                    }
                }
            }
        }
        let output = (!turn.output.is_empty()).then(|| turn.output.clone());
        Ok((output, turn.usage.clone()))
    }
    .await;

    // Close stdin and allow pi to finish pending work before terminating the tree.
    let graceful = timeout(Duration::from_secs(5), async {
        drop(process.stdin.take());
        let mut chunk = [0u8; 512];
        while process.stdout.read(&mut chunk).await.unwrap_or(0) > 0 {}
    })
    .await;
    if graceful.is_err() {
        process.terminate().await;
    }
    if outcome.is_ok() {
        save_session(
            state,
            session,
            turn.pi_session.as_deref().unwrap_or(&resume),
            &dir,
            turn.model.as_deref(),
            turn.thinking_level.as_deref(),
        )
        .await?;
    }
    outcome
}

/// Route a single inbound pi RPC frame: events, extension UI requests and
/// out-of-order command responses.
async fn handle_inbound(
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
    process: &mut PiProcess,
) -> Result<(), ServerError> {
    if value.get("type").is_none() {
        if let Some(pi_session) = session_id_from_response(value) {
            turn.pi_session = Some(pi_session);
        }
        return Ok(());
    }
    if value.get("type").and_then(Value::as_str) == Some("extension_request")
        && value.get("command").is_some()
    {
        handle_extension_request(process, value, sink, turn).await?;
        return Ok(());
    }
    handle_event(value, sink, turn).await
}

/// Pi extension UI requests are surfaced through the pending approval /
/// input request path and never answered implicitly.
async fn handle_extension_request(
    process: &mut PiProcess,
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
) -> Result<(), ServerError> {
    turn.approvals += 1;
    let id = value.get("id").cloned().unwrap_or(Value::Null);
    let selected =
        run_approvals::request_pi_ui_request(sink, value.get("args").unwrap_or(&Value::Null))
            .await?;
    let reply = match selected {
        Some(value) => json!({ "type": "response", "id": id, "success": true, "data": value }),
        None => json!({ "type": "response", "id": id, "success": false, "error": "cancelled" }),
    };
    drop(turn);
    process.send(reply).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_split_only_on_lf_and_strip_cr() {
        let mut buffer = serde_json::to_vec(&json!({
            "type": "a", "text": "line\u{2028}sep\u{2029}par"
        }))
        .unwrap();
        buffer.extend_from_slice(b"\r\n{\"type\":\"b\"}\r\n{\"type\":\"partial\"");
        let records = take_records(&mut buffer).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["text"], "line\u{2028}sep\u{2029}par");
        assert_eq!(records[1]["type"], "b");
        assert_eq!(buffer, b"{\"type\":\"partial\"");
    }

    #[test]
    fn recognizes_pi_rpc_entrypoint_only() {
        let entry = Entrypoint {
            extra: [("protocol".into(), json!("pi-rpc"))].into(),
            ..Entrypoint::default()
        };
        assert!(matches(&entry));
        assert!(!session_runtime::managed_stdio(&entry));
        let acp = Entrypoint::default();
        assert!(!matches(&acp));
    }

    #[test]
    fn classifies_provider_configuration_errors() {
        assert!(is_provider_auth_error(
            &json!({"success": false, "error": "No API key set"})
        ));
        assert!(is_provider_auth_error(
            &json!({"success": false, "error": "Not authenticated"})
        ));
        assert!(!is_provider_auth_error(
            &json!({"success": false, "error": "model unavailable"})
        ));
    }

    #[tokio::test]
    async fn derives_stable_owned_session_directories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: []\n",
        )
        .unwrap();
        let store =
            Arc::new(cuemesh_persist::SqliteStore::open(&dir.path().join("test.db")).unwrap());
        let state = AppState::new(
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();
        let entry = Entrypoint {
            extra: [("cwd".into(), json!("."))].into(),
            ..Entrypoint::default()
        };
        let first = owned_session_dir(&state, "ses_1", &entry);
        assert_eq!(first, owned_session_dir(&state, "ses_1", &entry));
        assert_ne!(first, owned_session_dir(&state, "ses_2", &entry));
    }

    #[test]
    fn extracts_session_id_from_response() {
        assert_eq!(
            session_id_from_response(&json!({"data":{"sessionId":"pi_42"}})),
            Some("pi_42".into())
        );
        assert_eq!(
            session_id_from_response(&json!({"session_id":"pi_7"})),
            Some("pi_7".into())
        );
        assert_eq!(session_id_from_response(&json!({"success":true})), None);
    }

    #[test]
    fn silence_limit_extends_for_open_tools() {
        let idle = Duration::from_secs(10);
        let tool = Duration::from_secs(30);
        let absolute = Duration::from_secs(100);
        assert_eq!(silence_limit(idle, absolute, tool, 0), idle);
        assert_eq!(silence_limit(idle, absolute, tool, 1), tool);
        assert_eq!(
            silence_limit(idle, Duration::from_secs(20), tool, 1),
            Duration::from_secs(20)
        );
    }

    #[test]
    fn joins_prompt_blocks_as_text() {
        assert_eq!(
            prompt_text(&json!([{"type":"text","text":"first"},{"type":"text","text":"second"}])),
            "first\n\nsecond"
        );
    }

    struct FakePi {
        state: AppState,
        session: SessionRecord,
        entry: Entrypoint,
        calls: std::path::PathBuf,
        turns: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl FakePi {
        async fn new(script: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("team.cuemesh.yaml"),
                r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: local }
agents:
  - id: pi
    type: generic
    name: Pi
    provider: pi
    entrypoints:
      acp:
        command: [pi]
        cwd: env:CUEMESH_WORKSPACE
        protocol: pi-rpc
"#,
            )
            .unwrap();
            let script_path = dir.path().join("fake-pi.cjs");
            std::fs::write(&script_path, script).unwrap();
            let launcher = if cfg!(windows) {
                dir.path().join("fake-pi.cmd")
            } else {
                dir.path().join("fake-pi.sh")
            };
            let node = std::env::var("FAKE_PI_NODE").unwrap_or_else(|_| "node".into());
            if cfg!(windows) {
                std::fs::write(
                    &launcher,
                    format!(
                        "@echo off\r\n\"{}\" \"{}\" %*\r\n",
                        node,
                        script_path.display()
                    ),
                )
                .unwrap();
            } else {
                std::fs::write(
                    &launcher,
                    format!(
                        "#!/bin/sh\nexec \"{}\" \"{}\" \"$@\"\n",
                        node,
                        script_path.display()
                    ),
                )
                .unwrap();
            }
            let calls = dir.path().join("calls.jsonl");
            std::env::set_var("CUEMESH_WORKSPACE", dir.path());
            let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
            store.migrate().await.unwrap();
            let directory = cuemesh_core::Directory::new(
                cuemesh_manifest::ManifestSet::load(dir.path()).unwrap(),
            );
            let state = AppState::new(
                directory.clone(),
                store.clone(),
                "local",
                "127.0.0.1:0",
                None,
            )
            .unwrap()
            .with_local_runtime_defaults(dir.path().to_owned());
            let session = new_session("pi");
            store.upsert_session(&session).await.unwrap();
            let agent = directory.agent("pi").unwrap();
            let entry = agent.entrypoints.get("acp").unwrap().clone();
            let entry = Entrypoint {
                command: Some(vec![launcher.to_string_lossy().into_owned()]),
                ..entry
            };
            std::env::set_var("FAKE_PI_CALLS", &calls);
            Self {
                state,
                session,
                entry,
                calls,
                turns: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        async fn run_turn(
            &self,
            opts: Option<Value>,
        ) -> (TaskRecord, Vec<cuemesh_core::EventRecord>) {
            let turns = self.turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let now = now();
            let task = TaskRecord {
                id: format!("run_{turns}"),
                session_id: Some(self.session.id.clone()),
                agent_id: "pi".into(),
                kind: "prompt".into(),
                source: "web".into(),
                thread_id: None,
                worker_id: None,
                execution_dir: None,
                prompt: format!("turn {turns}"),
                options_json: opts.map(|value| value.to_string()),
                context: None,
                status: "running".into(),
                attempts: 1,
                max_attempts: 1,
                run_after: now.clone(),
                lease_until: Some(timestamp_after_seconds(120)),
                lease_owner: Some("test".into()),
                lease_generation: 1,
                last_error: None,
                created_at: now.clone(),
                updated_at: now,
                completed_at: None,
            };
            self.state.store.upsert_task(&task).await.unwrap();
            let privacy = stream_privacy::Stream::new(&self.state);
            let sink = DeltaSink {
                store: self.state.store.as_ref(),
                task: &task,
                approvals: &self.state.pending_run_approvals,
                media: None,
                privacy: &privacy,
            };
            let blocks = json!([{"type":"text","text":task.prompt}]);
            let (output, usage) = prompt(&self.state, &self.session.id, &self.entry, &blocks, sink)
                .await
                .unwrap();
            assert!(output.is_some(), "pi turn should produce streamed output");
            assert!(usage.is_some(), "pi turn should produce usage");
            let events = self
                .state
                .store
                .list_events(&self.session.id, 0)
                .await
                .unwrap();
            (task, events)
        }

        fn calls(&self) -> Vec<Value> {
            std::fs::read_to_string(&self.calls)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| serde_json::from_str(line).ok())
                .collect()
        }
    }

    const FAKE_PI_SCRIPT: &str = r#"
const fs = require('fs');
const args = process.argv.slice(2);
const calls = process.env.FAKE_PI_CALLS;
const log = (entry) => { if (calls) fs.appendFileSync(calls, JSON.stringify(entry) + '\n'); };
log({ args, stderr: false });
process.stderr.write('diagnostic noise on stderr\n');
const send = (obj) => process.stdout.write(JSON.stringify(obj) + '\r\n');
let state = { model: 'gpt-5', thinkingLevel: 'medium' };
let turn = 0;
process.stdin.setEncoding('utf8');
let buffer = '';
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let index;
  while ((index = buffer.indexOf('\n')) >= 0) {
    const line = buffer.slice(0, index).trim();
    buffer = buffer.slice(index + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    log({ command: cmd.command, args: cmd.args });
    const reply = (data) => send({ type: 'response', id: cmd.id, success: true, data });
    if (cmd.command === 'get_state') return reply({ ...state, sessionId: 'pi-session-1' });
    if (cmd.command === 'get_available_models') return reply({ models: [{ id: 'gpt-5' }, { id: 'claude-sonnet' }] });
    if (cmd.command === 'set_model') {
      state.model = cmd.args.modelId;
      return reply({});
    }
    if (cmd.command === 'set_thinking_level') {
      state.thinkingLevel = cmd.args.level;
      return reply({});
    }
    if (cmd.command === 'prompt') {
      turn += 1;
      send({ type: 'message_update', message: { role: 'assistant', content: [] }, assistantMessageEvent: { type: 'text_delta', delta: 'Hello ' } });
      send({ type: 'tool_execution_start', toolCallId: 't1', toolName: 'bash', args: { command: 'echo hi' } });
      send({ type: 'tool_execution_end', toolCallId: 't1', isError: false });
      send({ type: 'message_update', message: { role: 'assistant', content: [] }, assistantMessageEvent: { type: 'text_delta', delta: 'world\u2028line' } });
      send({ type: 'agent_end' });
      send({ type: 'agent_settled', usage: { input: 10, output: 5, totalTokens: 15, cost: 0.01 } });
      return reply({ disposition: 'continued', sessionId: 'pi-session-1' });
    }
  }
});
"#;

    #[tokio::test]
    async fn fake_pi_streams_settles_and_resumes_with_options() {
        #[cfg(windows)]
        if std::env::var("CUEMESH_PI_E2E_TEST").is_err() {
            // Windows CREATE_SUSPENDED containment cannot launch a nested
            // batch shim, so the fake-process E2E is opt-in there.
            return;
        }
        let fake = FakePi::new(FAKE_PI_SCRIPT).await;
        let (_task, events) = fake
            .run_turn(Some(json!({"model": "claude-sonnet", "effort": "high"})))
            .await;
        let types: Vec<_> = events.iter().map(|e| e.event_type.as_str()).collect();
        assert!(types.contains(&"prompt.delta"));
        assert!(types.contains(&"prompt.tool.started"));
        assert!(types.contains(&"prompt.tool.completed"));
        assert!(types.contains(&"prompt.options.accepted"));
        assert!(types.contains(&"session.usage.raw"));
        let delta = events
            .iter()
            .filter(|e| e.event_type == "prompt.delta")
            .filter_map(|e| e.data["delta"].as_str())
            .collect::<String>();
        assert_eq!(delta, "Hello world\u{2028}line");
        let calls = fake.calls();
        assert!(calls
            .iter()
            .any(|c| c["command"] == "set_model" && c["args"]["modelId"] == "claude-sonnet"));
        assert!(calls
            .iter()
            .any(|c| c["command"] == "set_thinking_level" && c["args"]["level"] == "high"));
        assert!(calls.iter().any(|c| c["args"]
            .as_array()
            .is_some_and(|a| a.contains(&json!("--mode")) && a.contains(&json!("rpc")))));
        assert!(calls.iter().any(|c| c["args"]
            .as_array()
            .is_some_and(|a| a.contains(&json!("--session-dir")))));
        assert!(!calls[0]["args"]
            .as_array()
            .unwrap()
            .contains(&json!("--session")));
        let saved = fake
            .state
            .store
            .settings(&session_dir_key(&fake.session.id))
            .await
            .unwrap()
            .1;
        assert_eq!(saved["piSession"], "pi-session-1");

        let (_task, _) = fake.run_turn(None).await;
        let calls = fake.calls();
        let second_launch = calls
            .iter()
            .find(|c| {
                c["args"]
                    .as_array()
                    .is_some_and(|a| a.contains(&json!("--session")))
            })
            .unwrap();
        let args = second_launch["args"].as_array().unwrap();
        let position = args.iter().position(|a| a == "--session").unwrap();
        assert_eq!(args[position + 1], "pi-session-1");
    }
}
