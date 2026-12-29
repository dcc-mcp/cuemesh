//! Native adapter for the pi coding agent's long-lived JSONL RPC protocol
//! (`pi --mode rpc`). Pi owns its transcript; CueMesh owns the session
//! directory and resumes the stored pi session on follow-up turns.
use super::*;
use cuemesh_manifest::Entrypoint;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::AsyncReadExt;

const PROTOCOL: &str = "pi-rpc";
const PROBE_IDLE_MS: u64 = 10_000;
const COMMAND_TIMEOUT_MS: u64 = 15_000;
const PROMPT_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_TURN_IDLE_MS: u64 = 120_000;
const DEFAULT_TURN_LIMIT_MS: u64 = 1_800_000;
const DEFAULT_TOOL_IDLE_MS: u64 = 900_000;
const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_STDERR_BYTES: usize = 16 * 1024;

pub(super) fn matches(entry: &cuemesh_manifest::Entrypoint) -> bool {
    entry.extra.get("protocol").and_then(Value::as_str) == Some(PROTOCOL)
}

pub(super) fn session_dir_key(session: &str) -> String {
    format!("session:{session}:pi")
}

fn next_id() -> String {
    format!("cuemesh-{}", Uuid::new_v4().simple())
}

/// Strict LF framing: consume at most one `\n`-terminated JSON record per call,
/// strip an optional preceding `\r`, preserve remaining buffered records, and
/// never treat Unicode line or paragraph separators (`U+2028` / `U+2029`) inside
/// JSON strings as record boundaries.
fn take_next_record(buffer: &mut Vec<u8>) -> Result<Option<Value>, ServerError> {
    loop {
        let Some(newline) = buffer.iter().position(|&b| b == b'\n') else {
            if buffer.len() > MAX_FRAME_BYTES {
                buffer.clear();
                return Err(ServerError::InvalidRequest(
                    "pi RPC frame exceeds maximum size".into(),
                ));
            }
            return Ok(None);
        };
        let mut end = newline;
        if end > 0 && buffer[end - 1] == b'\r' {
            end -= 1;
        }
        if buffer[..end].iter().all(u8::is_ascii_whitespace) {
            buffer.drain(..=newline);
            continue;
        }
        let parsed = serde_json::from_slice::<Value>(&buffer[..end]);
        buffer.drain(..=newline);
        return parsed.map(Some).map_err(|error| {
            ServerError::InvalidRequest(format!("pi RPC frame is not valid JSON: {error}"))
        });
    }
}

#[cfg(test)]
fn take_records(buffer: &mut Vec<u8>) -> Result<Vec<Value>, ServerError> {
    let mut records = Vec::new();
    while let Some(record) = take_next_record(buffer)? {
        records.push(record);
    }
    Ok(records)
}

/// Read one complete LF-delimited JSON record, preserving partial bytes and any
/// queued subsequent records in `buffer` across calls and `select!` cancellation.
async fn read_record(
    stdout: &mut BufReader<tokio::process::ChildStdout>,
    buffer: &mut Vec<u8>,
) -> Result<Option<Value>, ServerError> {
    loop {
        if let Some(record) = take_next_record(buffer)? {
            return Ok(Some(record));
        }
        let mut chunk = [0u8; 4096];
        let read = stdout.read(&mut chunk).await.map_err(|error| {
            ServerError::InvalidRequest(format!("pi RPC stream read failed: {error}"))
        })?;
        if read == 0 {
            let trimmed = match buffer.last() {
                Some(&b'\r') => &buffer[..buffer.len() - 1],
                _ => buffer.as_slice(),
            };
            if !trimmed.iter().all(u8::is_ascii_whitespace) {
                buffer.clear();
                return Err(ServerError::InvalidRequest(
                    "pi RPC stream ended with incomplete frame (missing LF)".into(),
                ));
            }
            return Err(ServerError::InvalidRequest(
                "pi RPC process closed stdout before result".into(),
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn spawn_stderr_drain(
    stderr: Option<tokio::process::ChildStderr>,
) -> (Arc<std::sync::Mutex<Vec<u8>>>, tokio::task::JoinHandle<()>) {
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let target = captured.clone();
    let handle = tokio::spawn(async move {
        let Some(mut stderr) = stderr else {
            return;
        };
        let mut chunk = [0u8; 2048];
        while let Ok(read) = stderr.read(&mut chunk).await {
            if read == 0 {
                break;
            }
            if let Ok(mut guard) = target.lock() {
                if read >= MAX_STDERR_BYTES {
                    guard.clear();
                    guard.extend_from_slice(&chunk[read - MAX_STDERR_BYTES..read]);
                } else {
                    let overflow = guard
                        .len()
                        .saturating_add(read)
                        .saturating_sub(MAX_STDERR_BYTES);
                    if overflow > 0 {
                        guard.drain(..overflow);
                    }
                    guard.extend_from_slice(&chunk[..read]);
                }
            }
        }
    });
    (captured, handle)
}

fn stderr_snapshot(captured: &Arc<std::sync::Mutex<Vec<u8>>>) -> String {
    let raw = captured
        .lock()
        .map(|guard| String::from_utf8_lossy(&guard).into_owned())
        .unwrap_or_default();
    let redacted = redact_secrets(raw.trim());
    let mut lines: Vec<&str> = redacted
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if lines.len() > 4 {
        lines = lines.split_off(lines.len() - 4);
    }
    lines.join(" | ")
}

fn is_command_response(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("response")
}

fn matches_response(value: &Value, expected_id: &str) -> bool {
    is_command_response(value) && value.get("id").and_then(Value::as_str) == Some(expected_id)
}

struct PiProcess {
    child: cuemesh_lifecycle::ContainedChild,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: BufReader<tokio::process::ChildStdout>,
    /// Bounded diagnostic buffer; never parsed as protocol data.
    stderr_buf: Arc<std::sync::Mutex<Vec<u8>>>,
    _stderr: tokio::task::JoinHandle<()>,
    buffer: Vec<u8>,
}

impl PiProcess {
    async fn terminate(&mut self) {
        let _ = self.child.kill().await;
    }

    /// Close stdin so pi can dispose its runtime and finish pending writes, then
    /// wait for the child process to exit before force-killing the contained tree.
    async fn shutdown(&mut self, grace: Duration) {
        drop(self.stdin.take());
        let graceful = timeout(grace, async {
            let mut chunk = [0u8; 1024];
            while self.stdout.read(&mut chunk).await.unwrap_or(0) > 0 {}
            let _ = self.child.wait().await;
        })
        .await;
        if graceful.is_err() {
            self.terminate().await;
        }
    }

    fn annotate_error(&self, error: ServerError) -> ServerError {
        let diag = stderr_snapshot(&self.stderr_buf);
        if diag.is_empty() {
            return error;
        }
        match error {
            ServerError::InvalidRequest(msg) => {
                ServerError::InvalidRequest(format!("{msg} ({diag})"))
            }
            other => other,
        }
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

    /// Send an RPC command and wait for its `type == "response"` with matching
    /// string `id`. Interleaved events, out-of-order responses, and
    /// `extension_ui_request` dialogs are handled live so preflight or slash
    /// commands awaiting user confirmation never deadlock.
    async fn exchange_in_turn(
        &mut self,
        command: Value,
        timeout_ms: u64,
        sink: DeltaSink<'_>,
        turn: &mut TurnState,
    ) -> Result<Value, ServerError> {
        let id = command
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| ServerError::InvalidRequest("pi RPC command needs an id".into()))?
            .to_owned();
        self.send(command)
            .await
            .map_err(|err| self.annotate_error(err))?;
        let mut deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(self.annotate_error(ServerError::InvalidRequest(
                    "pi RPC command timed out".into(),
                )));
            }
            let next = timeout(remaining, read_record(&mut self.stdout, &mut self.buffer)).await;
            let value = match next {
                Err(_) => {
                    return Err(self.annotate_error(ServerError::InvalidRequest(
                        "pi RPC command timed out".into(),
                    )));
                }
                Ok(Err(error)) => return Err(self.annotate_error(error)),
                Ok(Ok(None)) => continue,
                Ok(Ok(Some(value))) => value,
            };
            if matches_response(&value, &id) {
                return Ok(value);
            }
            let before_approvals = turn.approvals;
            let wait_started = Instant::now();
            handle_inbound(&value, sink, turn, self).await?;
            if turn.approvals > before_approvals {
                // Interactive extension UI waits enforce their own bounded TTL;
                // exclude human wait time from the non-interactive command budget.
                deadline += wait_started.elapsed();
            }
        }
    }
}

fn absolutize_dir(dir: &Path) -> Result<PathBuf, ServerError> {
    if dir.is_absolute() {
        return Ok(dir.to_path_buf());
    }
    std::env::current_dir()
        .map(|base| base.join(dir))
        .map_err(|error| {
            ServerError::InvalidRequest(format!("pi session directory unavailable: {error}"))
        })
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
    let path = root.join("sessions").join(name);
    if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .map(|base| base.join(&path))
            .unwrap_or(path)
    }
}

#[derive(Default)]
struct SavedPiSession {
    pi_session: String,
    session_dir: PathBuf,
    session_file: Option<String>,
    model: Option<String>,
    thinking_level: Option<String>,
}

impl SavedPiSession {
    fn resumable_id(&self) -> Option<&str> {
        if self.pi_session.is_empty() {
            return None;
        }
        if let Some(file) = self.session_file.as_deref().filter(|s| !s.is_empty()) {
            if !Path::new(file).is_file() {
                return None;
            }
        }
        Some(self.pi_session.as_str())
    }
}

async fn saved_session(state: &AppState, session: &str) -> SavedPiSession {
    let key = session_dir_key(session);
    let stored = state
        .store
        .settings(&key)
        .await
        .map(|(_, value)| value)
        .unwrap_or(Value::Null);
    let session_dir = stored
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
    let session_file = stored
        .get("sessionFile")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let model = stored
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("unknown"))
        .map(str::to_owned);
    let thinking_level = stored
        .get("thinkingLevel")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    SavedPiSession {
        pi_session,
        session_dir,
        session_file,
        model,
        thinking_level,
    }
}

pub(super) async fn has_saved_session(state: &AppState, session: &str) -> bool {
    saved_session(state, session).await.resumable_id().is_some()
}

fn spawn_command(
    launch: &agent_env::Launch,
    program: &str,
    args: &[String],
    dir: &Path,
    entry: &Entrypoint,
    instructions: Option<&str>,
    resume: Option<&str>,
) -> Result<PiProcess, ServerError> {
    let dir = absolutize_dir(dir)?;
    std::fs::create_dir_all(&dir).map_err(|error| {
        ServerError::InvalidRequest(format!("pi session directory unavailable: {error}"))
    })?;
    let mut process = runtime_discovery::agent_command(program, args);
    launch.configure(&mut process, entry)?;
    process.arg("--session-dir").arg(&dir);
    if let Some(resume) = resume.filter(|id| !id.is_empty()) {
        process.arg("--session").arg(resume);
    }
    if let Some(system_text) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
        let prompt_file = dir.join("cuemesh-system-prompt.md");
        std::fs::write(&prompt_file, system_text).map_err(|error| {
            ServerError::InvalidRequest(format!("pi system prompt file unavailable: {error}"))
        })?;
        process.arg("--append-system-prompt").arg(&prompt_file);
    }
    process
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    launch.set_cwd(&mut process, launch.cwd.as_deref(), entry)?;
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
    let (stderr_buf, _stderr) = spawn_stderr_drain(stderr);
    Ok(PiProcess {
        child,
        stdin: Some(stdin),
        stdout,
        stderr_buf,
        _stderr,
        buffer: Vec::new(),
    })
}

fn spawn_session(
    launch: &agent_env::Launch,
    dir: &Path,
    entry: &Entrypoint,
    instructions: Option<&str>,
    resume: Option<&str>,
) -> Result<PiProcess, ServerError> {
    let command = entry
        .command
        .as_ref()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| ServerError::InvalidRequest("pi RPC entrypoint needs a command".into()))?;
    spawn_command(
        launch,
        &command[0],
        &command[1..],
        dir,
        entry,
        instructions,
        resume,
    )
}

fn is_provider_auth_error_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "no api key",
        "api key",
        "no models available",
        "no model selected",
        "use /login",
        "not authenticated",
        "authentication failed",
        "unauthorized",
        "login",
    ]
    .into_iter()
    .any(|needle| lower.contains(needle))
}

fn is_provider_auth_error(response: &Value) -> bool {
    let mut combined = String::new();
    for field in ["error", "message"] {
        if let Some(text) = response.get(field).and_then(Value::as_str) {
            combined.push(' ');
            combined.push_str(text);
        }
    }
    is_provider_auth_error_text(&combined)
}

fn model_id_from_value(model: &Value) -> Option<&str> {
    model
        .get("id")
        .or_else(|| model.get("modelId"))
        .or(Some(model))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty() && !id.eq_ignore_ascii_case("unknown"))
}

fn model_provider_from_value(model: &Value) -> Option<&str> {
    model
        .get("provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|provider| !provider.is_empty() && !provider.eq_ignore_ascii_case("unknown"))
}

fn has_configured_models(state_response: &Value, models_response: &Value) -> bool {
    let models_data = models_response.get("data").unwrap_or(models_response);
    if let Some(models) = models_data.get("models").and_then(Value::as_array) {
        return models
            .iter()
            .any(|model| model_id_from_value(model).is_some());
    }
    let state_data = state_response.get("data").unwrap_or(state_response);
    state_data
        .get("model")
        .is_some_and(|model| model_id_from_value(model).is_some())
}

/// Probe pi with `--no-session` so readiness checks never create or mutate a
/// persistent session. Stock Pi answers `get_state` with an `"unknown"` model
/// placeholder and an empty `get_available_models` list when no provider is
/// configured; both are checked before advertising Pi as ready.
#[cfg(test)]
async fn probe(entry: &Entrypoint) -> runtime_discovery::Availability {
    probe_scoped(entry, &agent_env::Launch::default()).await
}

pub(super) async fn probe_scoped(
    entry: &Entrypoint,
    launch: &agent_env::Launch,
) -> runtime_discovery::Availability {
    let Some(command) = entry.command.as_ref().filter(|items| !items.is_empty()) else {
        return runtime_discovery::Availability::Unavailable;
    };
    let mut process = runtime_discovery::agent_command(&command[0], &command[1..]);
    if launch.configure(&mut process, entry).is_err() {
        return runtime_discovery::Availability::Unavailable;
    }
    process.env("PI_OFFLINE", "1");
    process.arg("--no-session");
    if launch.set_cwd(&mut process, None, entry).is_err() {
        return runtime_discovery::Availability::Unavailable;
    }
    process
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = match cuemesh_lifecycle::ContainedChild::spawn(&mut process) {
        Ok(child) => child,
        Err(_) => return runtime_discovery::Availability::Unavailable,
    };
    let (Some(mut stdin), Some(raw_stdout)) = (child.take_stdin(), child.take_stdout()) else {
        let _ = child.kill().await;
        return runtime_discovery::Availability::Unavailable;
    };
    let mut stdout = BufReader::new(raw_stdout);
    let (stderr_buf, _stderr_task) = spawn_stderr_drain(child.take_stderr());

    let state_id = next_id();
    let models_id = next_id();
    let probed = timeout(Duration::from_millis(PROBE_IDLE_MS), async {
        for cmd in [
            json!({ "id": state_id, "type": "get_state" }),
            json!({ "id": models_id, "type": "get_available_models" }),
        ] {
            let mut line = serde_json::to_vec(&cmd).ok()?;
            line.push(b'\n');
            stdin.write_all(&line).await.ok()?;
        }
        stdin.flush().await.ok()?;

        let mut buffer = Vec::new();
        let mut state_resp = None;
        let mut models_resp = None;
        while state_resp.is_none() || models_resp.is_none() {
            let Ok(Some(value)) = read_record(&mut stdout, &mut buffer).await else {
                return None;
            };
            if matches_response(&value, &state_id) {
                state_resp = Some(value);
            } else if matches_response(&value, &models_id) {
                models_resp = Some(value);
            } else if value.get("type").and_then(Value::as_str) == Some("extension_ui_request") {
                let method = value
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if matches!(method, "select" | "confirm" | "input" | "editor") {
                    if let Some(req_id) = value.get("id").and_then(Value::as_str) {
                        let mut cancel = serde_json::to_vec(&json!({
                            "type": "extension_ui_response",
                            "id": req_id,
                            "cancelled": true,
                        }))
                        .ok()?;
                        cancel.push(b'\n');
                        let _ = stdin.write_all(&cancel).await;
                        let _ = stdin.flush().await;
                    }
                }
            }
        }
        Some((state_resp?, models_resp?))
    })
    .await;

    drop(stdin);
    if timeout(Duration::from_millis(500), child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
    }

    let Ok(Some((state_response, models_response))) = probed else {
        let diag = stderr_snapshot(&stderr_buf);
        if is_provider_auth_error_text(&diag) {
            return runtime_discovery::Availability::NeedsConfiguration;
        }
        return runtime_discovery::Availability::Unavailable;
    };

    classify_probe_responses(&state_response, &models_response)
}

fn classify_probe_responses(
    state_response: &Value,
    models_response: &Value,
) -> runtime_discovery::Availability {
    if state_response.get("success").and_then(Value::as_bool) != Some(true) {
        return if is_provider_auth_error(state_response) {
            runtime_discovery::Availability::NeedsConfiguration
        } else {
            runtime_discovery::Availability::NeedsVerification
        };
    }
    if models_response.get("success").and_then(Value::as_bool) != Some(true) {
        return if is_provider_auth_error(models_response) {
            runtime_discovery::Availability::NeedsConfiguration
        } else {
            runtime_discovery::Availability::NeedsVerification
        };
    }
    if has_configured_models(state_response, models_response) {
        runtime_discovery::Availability::Available
    } else {
        runtime_discovery::Availability::NeedsConfiguration
    }
}

#[derive(Default, Clone)]
struct UsageAccumulator {
    finalized_input: u64,
    finalized_output: u64,
    finalized_cache_read: u64,
    finalized_cache_write: u64,
    finalized_reasoning: u64,
    finalized_cost: Option<f64>,
    has_finalized: bool,
    latest_partial: Option<Value>,
}

fn extract_cost_total(usage: &Value) -> Option<f64> {
    usage
        .get("cost")
        .and_then(|c| {
            c.as_f64()
                .or_else(|| c.get("total").and_then(Value::as_f64))
        })
        .filter(|cost| cost.is_finite() && *cost >= 0.0)
}

impl UsageAccumulator {
    fn observe_partial(&mut self, usage: &Value) {
        self.latest_partial = Some(usage.clone());
    }

    fn record_message_end(&mut self, usage: &Value) {
        self.has_finalized = true;
        self.finalized_input = self
            .finalized_input
            .saturating_add(usage["input"].as_u64().unwrap_or(0));
        self.finalized_output = self
            .finalized_output
            .saturating_add(usage["output"].as_u64().unwrap_or(0));
        self.finalized_cache_read = self
            .finalized_cache_read
            .saturating_add(usage["cacheRead"].as_u64().unwrap_or(0));
        self.finalized_cache_write = self
            .finalized_cache_write
            .saturating_add(usage["cacheWrite"].as_u64().unwrap_or(0));
        self.finalized_reasoning = self
            .finalized_reasoning
            .saturating_add(usage["reasoning"].as_u64().unwrap_or(0));
        if let Some(cost) = extract_cost_total(usage) {
            *self.finalized_cost.get_or_insert(0.0) += cost;
        }
    }

    fn normalized(&self, model: Option<&str>) -> Option<Value> {
        let (input, output, cache_read, cache_write, reasoning, cost) = if self.has_finalized {
            (
                self.finalized_input,
                self.finalized_output,
                self.finalized_cache_read,
                self.finalized_cache_write,
                self.finalized_reasoning,
                self.finalized_cost,
            )
        } else {
            let partial = self.latest_partial.as_ref()?;
            (
                partial["input"].as_u64().unwrap_or(0),
                partial["output"].as_u64().unwrap_or(0),
                partial["cacheRead"].as_u64().unwrap_or(0),
                partial["cacheWrite"].as_u64().unwrap_or(0),
                partial["reasoning"].as_u64().unwrap_or(0),
                extract_cost_total(partial),
            )
        };
        let total_input = input.saturating_add(cache_read).saturating_add(cache_write);
        let cost_micros = cost.map(|usd| (usd * 1_000_000.0).round() as i64);
        let mut out = json!({
            "input_tokens": i64::try_from(total_input).unwrap_or(i64::MAX),
            "output_tokens": i64::try_from(output).unwrap_or(i64::MAX),
            "cached_input_tokens": cache_read,
            "cache_write_tokens": cache_write,
        });
        if reasoning > 0 {
            out["reasoning_tokens"] = json!(reasoning);
        }
        if let Some(micros) = cost_micros {
            out["cost_micros"] = json!(micros);
        }
        if let Some(model) = model.filter(|m| !m.is_empty()) {
            out["model"] = Value::String(model.to_owned());
        }
        Some(out)
    }
}

struct TurnState {
    output: String,
    current_message_streamed: bool,
    tools: HashMap<String, String>,
    commands: command_receipts::CommandTracker,
    usage: UsageAccumulator,
    last_raw_usage_event: Option<Value>,
    model: Option<String>,
    model_provider: Option<String>,
    thinking_level: Option<String>,
    pi_session: Option<String>,
    pi_session_file: Option<String>,
    last_error: Option<String>,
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
            current_message_streamed: false,
            tools: HashMap::new(),
            commands: command_receipts::CommandTracker::default(),
            usage: UsageAccumulator::default(),
            last_raw_usage_event: None,
            model: options.as_ref().and_then(|opts| opts.model.clone()),
            model_provider: None,
            thinking_level: options.as_ref().and_then(|opts| opts.effort.clone()),
            pi_session: None,
            pi_session_file: None,
            last_error: None,
            settled: false,
            approvals: 0,
        }
    }
}

async fn emit_raw_usage_if_changed(sink: DeltaSink<'_>, turn: &mut TurnState, usage: &Value) {
    let Some(session) = sink.task.session_id.as_deref() else {
        return;
    };
    let raw = json!({
        "run_id": sink.task.id,
        "inputTokens": usage["input"].as_u64(),
        "outputTokens": usage["output"].as_u64(),
        "cachedInputTokens": usage["cacheRead"].as_u64(),
        "cacheWriteTokens": usage["cacheWrite"].as_u64(),
        "reasoningTokens": usage["reasoning"].as_u64(),
        "cost": extract_cost_total(usage),
    });
    if turn.last_raw_usage_event.as_ref() == Some(&raw) {
        return;
    }
    turn.last_raw_usage_event = Some(raw.clone());
    let ev = event(session, "session.usage.raw", raw);
    let _ = sink.store.append_prompt_delta(sink.task, &ev).await;
}

/// Map pi's `message_update` deltas, `message_end` completion, tool execution
/// events, retry failures and usage into CueMesh run events.
async fn handle_event(
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
) -> Result<(), ServerError> {
    let event_type = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match event_type {
        "message_start" => {
            if value["message"]["role"].as_str() == Some("assistant") {
                turn.current_message_streamed = false;
            }
        }
        "message_update" => {
            if let Some(role) = value
                .get("message")
                .and_then(|m| m.get("role"))
                .and_then(Value::as_str)
            {
                if role != "assistant" {
                    return Ok(());
                }
            }
            let nested = &value["assistantMessageEvent"];
            let nested_type = nested.get("type").and_then(Value::as_str);
            match nested_type {
                Some("text_delta") => {
                    if let Some(delta) = nested
                        .get("delta")
                        .and_then(Value::as_str)
                        .filter(|d| !d.is_empty())
                    {
                        turn.current_message_streamed = true;
                        turn.output.push_str(delta);
                        emit_prompt_delta(Some(sink), delta).await?;
                    }
                }
                Some("thinking_delta") => {
                    if let Some(delta) = nested
                        .get("delta")
                        .and_then(Value::as_str)
                        .filter(|d| !d.is_empty())
                    {
                        emit_thought_delta(Some(sink), delta, "thinking").await?;
                    }
                }
                Some(_) => {
                    // Other block lifecycle frames (`text_start`, `text_end`,
                    // `thinking_end`, `toolcall_*`) carry cumulative or
                    // structural snapshots and must not be re-emitted as deltas.
                }
                None => {
                    if let Some(delta) = value
                        .get("delta")
                        .and_then(Value::as_str)
                        .filter(|d| !d.is_empty())
                    {
                        turn.current_message_streamed = true;
                        turn.output.push_str(delta);
                        emit_prompt_delta(Some(sink), delta).await?;
                    }
                }
            }
            if let Some(usage) = value.get("usage").filter(|u| u.is_object()) {
                turn.usage.observe_partial(usage);
                emit_raw_usage_if_changed(sink, turn, usage).await;
            }
        }
        "message_end" => {
            let msg = &value["message"];
            if msg["role"].as_str() == Some("assistant") {
                if !turn.current_message_streamed {
                    if let Some(text) = msg
                        .get("content")
                        .and_then(Value::as_array)
                        .map(|items| {
                            items
                                .iter()
                                .filter(|item| item["type"] == "text")
                                .filter_map(|item| item["text"].as_str())
                                .collect::<String>()
                        })
                        .filter(|text| !text.is_empty())
                    {
                        turn.current_message_streamed = true;
                        turn.output.push_str(&text);
                        emit_prompt_delta(Some(sink), &text).await?;
                    }
                }
                if let Some(reported_model) = msg
                    .get("responseModel")
                    .or_else(|| msg.get("model"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("unknown"))
                {
                    turn.model = Some(reported_model.to_owned());
                }
                if let Some(provider) = msg
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case("unknown"))
                {
                    turn.model_provider = Some(provider.to_owned());
                }
                if msg["stopReason"].as_str() == Some("error") {
                    let message = msg
                        .get("errorMessage")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("pi assistant message ended with an error");
                    turn.last_error = Some(message.to_owned());
                } else {
                    turn.last_error = None;
                }
                if let Some(usage) = msg.get("usage").filter(|u| u.is_object()) {
                    turn.usage.record_message_end(usage);
                    emit_raw_usage_if_changed(sink, turn, usage).await;
                }
            }
        }
        "auto_retry_end" => {
            if value.get("success").and_then(Value::as_bool) == Some(false) {
                if let Some(final_error) = value
                    .get("finalError")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    turn.last_error = Some(final_error.to_owned());
                }
            }
        }
        "tool_execution_start" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = value["toolName"].as_str().unwrap_or("tool").to_owned();
            let args = value.get("args");
            let kind = pi_tool_kind(&name, args);
            let title = format_tool_label(&name, summarize_tool_input(args).as_deref());
            turn.tools.insert(id.clone(), name.clone());
            if kind == Some(ToolKind::CommandExecution) {
                turn.commands.start(&id, &name);
                let receipt = command_receipts::running_receipt(
                    sink,
                    &id,
                    PROTOCOL,
                    command_receipts::CommandState::Running,
                    Some(0),
                );
                command_receipts::emit_command_event(
                    Some(sink),
                    "prompt.tool.started",
                    &id,
                    &name,
                    &title,
                    &receipt,
                )
                .await?;
            } else {
                emit_tool_event(
                    Some(sink),
                    "prompt.tool.started",
                    &id,
                    &name,
                    &title,
                    "running",
                    kind,
                )
                .await?;
            }
        }
        "tool_execution_update" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = value["toolName"].as_str().unwrap_or("tool").to_owned();
            let args = value.get("args");
            let kind = pi_tool_kind(&name, args);
            let title = format_tool_label(&name, summarize_tool_input(args).as_deref());
            if kind == Some(ToolKind::CommandExecution) || turn.commands.is_tracked(&id) {
                turn.commands.start(&id, &name);
                let mut receipt = command_receipts::running_receipt(
                    sink,
                    &id,
                    PROTOCOL,
                    command_receipts::CommandState::Running,
                    turn.commands.elapsed_ms(&id),
                );
                let partial = value
                    .get("partialResult")
                    .or_else(|| value.get("result"))
                    .unwrap_or(value);
                let extracted = command_receipts::extract_payload(partial, Some(value));
                command_receipts::attach_output(&mut receipt, sink, &extracted.combined);
                command_receipts::emit_command_event(
                    Some(sink),
                    "prompt.tool.updated",
                    &id,
                    &name,
                    &title,
                    &receipt,
                )
                .await?;
            } else {
                emit_tool_event(
                    Some(sink),
                    "prompt.tool.updated",
                    &id,
                    &name,
                    &title,
                    "running",
                    kind,
                )
                .await?;
            }
        }
        "tool_execution_end" => {
            let id = value["toolCallId"].as_str().unwrap_or("tool").to_owned();
            let name = turn
                .tools
                .remove(&id)
                .or_else(|| value["toolName"].as_str().map(str::to_owned))
                .unwrap_or_default();
            let failed = value["isError"].as_bool().unwrap_or(false);
            if let Some((elapsed_ms, tracked_name)) = turn.commands.finish(&id) {
                let effective_name = if name.is_empty() { tracked_name } else { name };
                let result_val = value.get("result").unwrap_or(value);
                let extracted = command_receipts::extract_payload(result_val, Some(value));
                let mut receipt = command_receipts::running_receipt(
                    sink,
                    &id,
                    PROTOCOL,
                    command_receipts::CommandState::Exited,
                    Some(extracted.duration_ms.unwrap_or(elapsed_ms)),
                );
                command_receipts::apply_outcome(
                    &mut receipt,
                    &extracted,
                    extracted.status_hint.as_deref(),
                    failed,
                );
                command_receipts::attach_output(&mut receipt, sink, &extracted.combined);
                let event_type = if receipt.is_failed_event() {
                    "prompt.tool.failed"
                } else {
                    "prompt.tool.completed"
                };
                command_receipts::emit_command_event(
                    Some(sink),
                    event_type,
                    &id,
                    &effective_name,
                    "",
                    &receipt,
                )
                .await?;
            } else {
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
        }
        "thinking_level_changed" => {
            if let Some(level) = value.get("level").and_then(Value::as_str) {
                turn.thinking_level = Some(level.to_owned());
            }
        }
        "agent_settled" => {
            // Retries, compaction, steering and follow-up work can continue
            // after agent_end; only agent_settled completes the turn.
            turn.settled = true;
            if let Some(usage) = value.get("usage").filter(|u| u.is_object()) {
                turn.usage.observe_partial(usage);
                emit_raw_usage_if_changed(sink, turn, usage).await;
            }
        }
        _ => {}
    }
    Ok(())
}

fn pi_tool_kind(name: &str, args: Option<&Value>) -> Option<ToolKind> {
    ToolKind::claude(name, args).or_else(|| match name {
        "bash" | "powershell" | "exec" | "shell" => Some(ToolKind::CommandExecution),
        "edit" | "write" => Some(ToolKind::FileChange),
        "web_search" => Some(ToolKind::WebSearch),
        _ => name
            .strip_prefix("mcp__")
            .and_then(|rest| rest.split_once(':').or_else(|| rest.split_once("__")))
            .map(|_| ToolKind::Mcp),
    })
}

/// Resolve a requested model specification (`"provider/modelId"` or `"modelId"`)
/// against Pi's `get_available_models` snapshot.
fn resolve_model_target(
    requested: &str,
    available_models: &[Value],
    current_provider: Option<&str>,
) -> Result<(String, String), String> {
    let requested = requested.trim();
    for entry in available_models {
        let Some(id) = model_id_from_value(entry) else {
            continue;
        };
        if let Some(provider) = model_provider_from_value(entry) {
            if format!("{provider}/{id}") == requested {
                return Ok((provider.to_owned(), id.to_owned()));
            }
        }
    }

    let id_matches: Vec<(Option<&str>, &str)> = available_models
        .iter()
        .filter_map(|entry| {
            let id = model_id_from_value(entry)?;
            (id == requested).then(|| (model_provider_from_value(entry), id))
        })
        .collect();
    if id_matches.len() == 1 {
        let (provider, id) = id_matches[0];
        return Ok((
            provider.or(current_provider).unwrap_or_default().to_owned(),
            id.to_owned(),
        ));
    }
    if id_matches.len() > 1 {
        if let Some(curr) = current_provider {
            if let Some((Some(provider), id)) = id_matches.iter().find(|(p, _)| *p == Some(curr)) {
                return Ok(((*provider).to_owned(), (*id).to_owned()));
            }
        }
        return Err(format!(
            "model '{requested}' is offered by multiple providers; specify '<provider>/{requested}'"
        ));
    }

    if let Some((provider, model_id)) = requested.split_once('/') {
        let provider = provider.trim();
        let model_id = model_id.trim();
        if !provider.is_empty() && !model_id.is_empty() {
            return Ok((provider.to_owned(), model_id.to_owned()));
        }
    }
    Ok((
        current_provider.unwrap_or_default().to_owned(),
        requested.to_owned(),
    ))
}

/// Accepted run options (and persisted session selections replayed on follow-up
/// turns) are applied with flat Pi RPC commands (`set_model`,
/// `set_thinking_level`) and confirmed from `get_state` before the turn starts.
async fn confirm_options(
    process: &mut PiProcess,
    available_models: &[Value],
    saved: &SavedPiSession,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
) -> Result<Option<Value>, ServerError> {
    let run_opts = sink
        .task
        .options_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<run_options::RunOptions>(raw).ok());
    let raw_model_opt = run_opts
        .as_ref()
        .and_then(|opts| opts.model.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let raw_effort_opt = run_opts
        .as_ref()
        .and_then(|opts| opts.effort.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let explicit_model = raw_model_opt
        .filter(|m| !m.eq_ignore_ascii_case("default"))
        .map(str::to_owned);
    let explicit_effort = raw_effort_opt
        .filter(|e| !e.eq_ignore_ascii_case("default"))
        .map(str::to_owned);

    let target_model = if raw_model_opt.is_some() {
        explicit_model.clone()
    } else {
        saved.model.clone().filter(|saved_m| {
            let current_full = match (&turn.model_provider, &turn.model) {
                (Some(p), Some(m)) => Some(format!("{p}/{m}")),
                _ => None,
            };
            turn.model.as_deref() != Some(saved_m.as_str())
                && current_full.as_deref() != Some(saved_m.as_str())
        })
    };
    let target_effort = if raw_effort_opt.is_some() {
        explicit_effort.clone()
    } else {
        saved
            .thinking_level
            .clone()
            .filter(|saved_l| turn.thinking_level.as_deref() != Some(saved_l.as_str()))
    };

    if target_model.is_none() && target_effort.is_none() {
        return Ok(None);
    }
    let mut expected_model: Option<(String, String)> = None;
    if let Some(model) = &target_model {
        let (provider, model_id) =
            match resolve_model_target(model, available_models, turn.model_provider.as_deref()) {
                Ok(target) => target,
                Err(message) => return Err(sink.provider_failure(PROTOCOL, &message).await),
            };
        let response = process
            .exchange_in_turn(
                json!({
                    "id": next_id(),
                    "type": "set_model",
                    "provider": provider,
                    "modelId": model_id,
                }),
                COMMAND_TIMEOUT_MS,
                sink,
                turn,
            )
            .await?;
        if response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi rejected the model selection");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        expected_model = Some((provider, model_id));
    }
    if let Some(effort) = &target_effort {
        let response = process
            .exchange_in_turn(
                json!({
                    "id": next_id(),
                    "type": "set_thinking_level",
                    "level": effort,
                }),
                COMMAND_TIMEOUT_MS,
                sink,
                turn,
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
        .exchange_in_turn(
            json!({ "id": next_id(), "type": "get_state" }),
            COMMAND_TIMEOUT_MS,
            sink,
            turn,
        )
        .await?;
    if response.get("success").and_then(Value::as_bool) != Some(true) {
        let message = response
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("pi failed to confirm state");
        return Err(sink.provider_failure(PROTOCOL, message).await);
    }
    update_turn_from_state(&response, turn);
    let pi_state = response.get("data").unwrap_or(&response);
    let effective_model_id = pi_state
        .get("model")
        .and_then(model_id_from_value)
        .map(str::to_owned);
    let effective_provider = pi_state
        .get("model")
        .and_then(model_provider_from_value)
        .map(str::to_owned);
    let effective_effort = pi_state
        .get("thinkingLevel")
        .and_then(Value::as_str)
        .map(str::to_owned);

    if let Some((expected_provider, expected_id)) = &expected_model {
        let provider_matches = expected_provider.is_empty()
            || effective_provider
                .as_deref()
                .is_none_or(|actual| actual == expected_provider);
        if effective_model_id.as_deref() != Some(expected_id.as_str()) || !provider_matches {
            return Err(sink
                .provider_failure(PROTOCOL, "pi did not confirm the requested model")
                .await);
        }
        turn.model = effective_model_id.clone();
        turn.model_provider = effective_provider.clone();
    }
    if let Some(effort) = &target_effort {
        if effective_effort.as_deref() != Some(effort.as_str()) {
            return Err(sink
                .provider_failure(PROTOCOL, "pi did not confirm the requested thinking level")
                .await);
        }
        turn.thinking_level = effective_effort.clone();
    }
    if explicit_model.is_none() && explicit_effort.is_none() {
        return Ok(None);
    }
    let receipt_model = match (&explicit_model, &effective_provider, &effective_model_id) {
        (Some(req), Some(prov), Some(id)) if req.contains('/') => Some(format!("{prov}/{id}")),
        _ => effective_model_id.clone(),
    };
    Ok(Some(json!({
        "run_id": sink.task.id,
        "attempt": sink.task.attempts,
        "provider": PROTOCOL,
        "model": receipt_model,
        "effort": effective_effort,
    })))
}

fn build_prompt_payload(blocks: &Value) -> Result<(String, Vec<Value>), ServerError> {
    let mut parts = Vec::new();
    let mut images = Vec::new();
    match blocks {
        Value::Array(items) => {
            for item in items {
                match item.get("type").and_then(Value::as_str) {
                    Some("text") | None => {
                        if let Some(text) = item.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                parts.push(text.to_owned());
                            }
                        } else if item.get("type").is_none() {
                            return Err(ServerError::InvalidRequest(
                                "pi RPC prompt block is missing a type".into(),
                            ));
                        }
                    }
                    Some("image") => {
                        let mime_type = item
                            .get("mimeType")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                ServerError::InvalidRequest(
                                    "pi RPC prompt image block is missing mimeType".into(),
                                )
                            })?;
                        let data = item
                            .get("data")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                ServerError::InvalidRequest(
                                    "pi RPC prompt image block is missing data".into(),
                                )
                            })?;
                        images.push(json!({
                            "type": "image",
                            "mimeType": mime_type,
                            "data": data,
                        }));
                    }
                    Some(other) => {
                        return Err(ServerError::InvalidRequest(format!(
                            "pi RPC prompt does not support '{other}' attachment blocks"
                        )));
                    }
                }
            }
        }
        Value::String(text) => parts.push(text.clone()),
        _ => {
            return Err(ServerError::InvalidRequest(
                "pi RPC prompt must be a string or content block array".into(),
            ));
        }
    }
    Ok((parts.join("\n\n"), images))
}

#[cfg(test)]
tokio::task_local! {
    static TEST_TIMEOUTS: (Duration, Duration, Duration);
}

fn timeout_values() -> (Duration, Duration, Duration) {
    #[cfg(test)]
    if let Ok(limits) = TEST_TIMEOUTS.try_with(|limits| *limits) {
        return limits;
    }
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
    pi_session: Option<&str>,
    session_file: Option<&str>,
    dir: &Path,
    model: Option<&str>,
    thinking_level: Option<&str>,
) -> Result<(), ServerError> {
    let key = session_dir_key(session);
    let (revision, mut stored) = state.store.settings(&key).await?;
    let mut patch = json!({ "sessionDir": dir.to_string_lossy() });
    let materialized = session_file
        .filter(|s| !s.is_empty())
        .is_none_or(|path| Path::new(path).is_file());
    if materialized {
        if let Some(id) = pi_session.filter(|id| !id.is_empty()) {
            patch["piSession"] = Value::String(id.to_owned());
        }
        if let Some(file) = session_file.filter(|f| !f.is_empty()) {
            patch["sessionFile"] = Value::String(file.to_owned());
        }
    }
    if let Some(model) = model.filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("unknown")) {
        patch["model"] = Value::String(model.to_owned());
    }
    if let Some(level) = thinking_level.filter(|l| !l.is_empty()) {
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

fn session_file_from_response(value: &Value) -> Option<String> {
    value
        .get("data")
        .unwrap_or(value)
        .get("sessionFile")
        .and_then(Value::as_str)
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
}

fn update_turn_from_state(response: &Value, turn: &mut TurnState) {
    let pi_state = response.get("data").unwrap_or(response);
    if let Some(pi_session) = session_id_from_response(response) {
        turn.pi_session = Some(pi_session);
    }
    if let Some(session_file) = session_file_from_response(response) {
        turn.pi_session_file = Some(session_file);
    }
    if let Some(model_val) = pi_state.get("model") {
        if let Some(id) = model_id_from_value(model_val) {
            turn.model = Some(id.to_owned());
        }
        if let Some(provider) = model_provider_from_value(model_val) {
            turn.model_provider = Some(provider.to_owned());
        }
    }
    if let Some(level) = pi_state.get("thinkingLevel").and_then(Value::as_str) {
        turn.thinking_level = Some(level.to_owned());
    }
}

/// Execute one CueMesh turn against a pi RPC process and return its final text
/// and usage. `agent_settled` is the only completion signal; `agent_end` alone
/// never ends a turn.
pub(super) async fn prompt(
    state: &AppState,
    session: &str,
    entry: &Entrypoint,
    instructions: Option<&str>,
    blocks: &Value,
    sink: DeltaSink<'_>,
    user: Option<&MessageRecord>,
) -> Result<(Option<String>, Option<Value>), ServerError> {
    let (message, images) = build_prompt_payload(blocks)?;
    let saved = saved_session(state, session).await;
    let mut launch = state.runtime_launch()?;
    launch.cwd = state.task_cwd(Some(sink.task), None, entry).await?;
    let dir = if let Some(home) = &launch.home {
        let owned = owned_session_dir(state, session, entry);
        let name = owned
            .file_name()
            .and_then(|v| v.to_str())
            .ok_or_else(|| ServerError::InvalidRequest("invalid Pi session name".into()))?;
        let dir = home.pi_session(name)?;
        if (!saved.session_dir.as_os_str().is_empty() && saved.session_dir != dir)
            || saved.pi_session.contains(['/', '\\'])
            || saved.session_file.as_deref().is_some_and(|p| {
                Path::new(p)
                    .canonicalize()
                    .is_ok_and(|p| !p.starts_with(&dir))
            })
        {
            return Err(ServerError::InvalidRequest(
                "Pi session is outside the account runtime home".into(),
            ));
        }
        dir
    } else if saved.session_dir.as_os_str().is_empty() {
        owned_session_dir(state, session, entry)
    } else {
        absolutize_dir(&saved.session_dir)?
    };
    let resume = saved.resumable_id();
    let mut process = spawn_session(&launch, &dir, entry, instructions, resume)?;
    let mut turn = TurnState::new(&sink);
    let mut timed_out = false;

    let outcome: Result<(Option<String>, Option<Value>), ServerError> = async {
        let state_response = process
            .exchange_in_turn(
                json!({ "id": next_id(), "type": "get_state" }),
                COMMAND_TIMEOUT_MS,
                sink,
                &mut turn,
            )
            .await?;
        if state_response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = state_response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi RPC get_state failed");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        update_turn_from_state(&state_response, &mut turn);

        let models_response = process
            .exchange_in_turn(
                json!({ "id": next_id(), "type": "get_available_models" }),
                COMMAND_TIMEOUT_MS,
                sink,
                &mut turn,
            )
            .await?;
        if models_response.get("success").and_then(Value::as_bool) != Some(true) {
            let message = models_response
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("pi RPC get_available_models failed");
            return Err(sink.provider_failure(PROTOCOL, message).await);
        }
        let available_models = models_response
            .get("data")
            .unwrap_or(&models_response)
            .get("models")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let options_receipt =
            confirm_options(&mut process, available_models, &saved, sink, &mut turn).await?;

        let mut prompt_cmd = json!({
            "id": next_id(),
            "type": "prompt",
            "message": message,
        });
        if !images.is_empty() {
            prompt_cmd["images"] = Value::Array(images);
        }
        let resume_session = sink.task.session_id.as_deref().unwrap_or(session);
        if state.store.session_resume(resume_session).await?["needs_reconciliation"] != true {
            // Steering and follow-ups are managed by CueMesh's durable input queue.
            prompt_cmd["streamingBehavior"] = Value::String("steer".into());
        }

        // Fence the durable user message immediately before sending the prompt.
        match user {
            Some(user) => sink.mark_dispatch(user).await?,
            None => sink.arm_dispatch().await?,
        }
        if let (Some(payload), Some(sid)) = (options_receipt, sink.task.session_id.as_deref()) {
            let receipt = event(sid, "prompt.options.accepted", payload);
            if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
                return Err(ServerError::InvalidRequest("run stopped".into()));
            }
        }

        let prompt_response = process
            .exchange_in_turn(prompt_cmd, PROMPT_TIMEOUT_MS, sink, &mut turn)
            .await?;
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
            // Extension command or input handler consumed the prompt without starting a run.
            let output = (!turn.output.is_empty()).then(|| turn.output.clone());
            let usage = turn.usage.normalized(turn.model.as_deref());
            return Ok((output, usage));
        }

        let (idle, absolute, tool_idle) = timeout_values();
        let started = Instant::now();
        let mut last_activity = Instant::now();
        let mut ready_tick = interval(Duration::from_millis(120));
        ready_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending_steer: Option<(String, String)> = None;
        let timed_out_flag = &mut timed_out;

        while !turn.settled {
            let open_tools = turn.tools.len();
            let ready = pending_steer.is_none() && open_tools == 0;
            let abs_remaining = absolute.saturating_sub(started.elapsed());
            let idle_limit = silence_limit(idle, absolute, tool_idle, open_tools);
            let idle_remaining = idle_limit.saturating_sub(last_activity.elapsed());
            let wait_limit = abs_remaining.min(idle_remaining);
            if wait_limit.is_zero() {
                *timed_out_flag = true;
                // Return a transport error (not provider_failure) so persistence keeps
                // the reconciliation fence when post-dispatch outcome is unknown.
                return Err(process.annotate_error(ServerError::InvalidRequest(
                    "pi RPC turn timed out".into(),
                )));
            }

            tokio::select! {
                biased;
                record = timeout(wait_limit, read_record(&mut process.stdout, &mut process.buffer)) => {
                    let value = match record {
                        Err(_) => {
                            *timed_out_flag = true;
                            return Err(process.annotate_error(ServerError::InvalidRequest(
                                "pi RPC turn timed out".into(),
                            )));
                        }
                        Ok(Err(error)) => {
                            return Err(process.annotate_error(error));
                        }
                        Ok(Ok(None)) => continue,
                        Ok(Ok(Some(value))) => value,
                    };
                    last_activity = Instant::now();
                    if let Some((steer_id, input_id)) = &pending_steer {
                        if matches_response(&value, steer_id) {
                            let accepted =
                                value.get("success").and_then(Value::as_bool) == Some(true);
                            sink.store.resolve_input(sink.task, input_id, accepted).await?;
                            pending_steer = None;
                            continue;
                        }
                    }
                    handle_inbound(&value, sink, &mut turn, &mut process).await?;
                    // Reset silence timer after any pending approval wait inside handle_inbound.
                    last_activity = Instant::now();
                }
                _ = ready_tick.tick(), if ready => {
                    if let Some(input) = sink.store.reserve_input(sink.task).await? {
                        run_control::wait_for_runtime(sink.store,sink.task).await?;
                        let session=sink.task.session_id.as_deref().unwrap_or_default();
                        if runtime_policy::ensure_session_not_revoked(sink.store,session,&state.scope.account_id).await.is_err() {
                            sink.store.resolve_input(sink.task,&input.id,false).await?;
                            continue;
                        }
                        let steer_id = next_id();
                        if let Err(error) = process
                            .send(json!({
                                "id": steer_id,
                                "type": "steer",
                                "message": input.content,
                            }))
                            .await
                        {
                            return Err(process.annotate_error(error));
                        }
                        pending_steer = Some((steer_id, input.id));
                    }
                }
            }
        }

        // Leave any unacknowledged in-flight steer in `sending` so `settle` marks
        // it `unconfirmed` instead of replaying a command Pi may already have applied.
        drop(pending_steer.take());
        if let Some(error) = turn.last_error.as_deref() {
            return Err(sink.provider_failure(PROTOCOL, error).await);
        }
        let output = (!turn.output.is_empty()).then(|| turn.output.clone());
        let usage = turn.usage.normalized(turn.model.as_deref());
        Ok((output, usage))
    }
    .await;

    // Close stdin and allow pi to flush and dispose before checking session files.
    process.shutdown(Duration::from_secs(5)).await;

    if outcome.is_err() {
        if timed_out {
            turn.commands.flush_timed_out(Some(sink), PROTOCOL).await;
        } else {
            turn.commands.flush_disconnected(Some(sink), PROTOCOL).await;
        }
    }

    if outcome.is_ok() {
        let effective_session = turn.pi_session.as_deref().or(resume);
        let stored_model = match (&turn.model_provider, &turn.model) {
            (Some(p), Some(m)) if !p.is_empty() && !m.is_empty() => Some(format!("{p}/{m}")),
            (_, Some(m)) => Some(m.clone()),
            _ => None,
        };
        save_session(
            state,
            session,
            effective_session,
            turn.pi_session_file.as_deref(),
            &dir,
            stored_model.as_deref(),
            turn.thinking_level.as_deref(),
        )
        .await?;
    }
    outcome
}

/// Route a single inbound pi RPC frame: out-of-order command responses,
/// extension UI requests, and session events.
async fn handle_inbound(
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
    process: &mut PiProcess,
) -> Result<(), ServerError> {
    if is_command_response(value) {
        if let Some(pi_session) = session_id_from_response(value) {
            turn.pi_session = Some(pi_session);
        }
        if let Some(session_file) = session_file_from_response(value) {
            turn.pi_session_file = Some(session_file);
        }
        return Ok(());
    }
    if value.get("type").and_then(Value::as_str) == Some("extension_ui_request") {
        handle_extension_request(process, value, sink, turn).await?;
        return Ok(());
    }
    handle_event(value, sink, turn).await
}

/// Pi `extension_ui_request` dialogs (`select`, `confirm`, `input`, `editor`)
/// are surfaced through CueMesh's pending approvals and answered with
/// `extension_ui_response`. Fire-and-forget notifications (`notify`, `setStatus`,
/// `setWidget`, `setTitle`, `set_editor_text`) expect no response.
async fn handle_extension_request(
    process: &mut PiProcess,
    value: &Value,
    sink: DeltaSink<'_>,
    turn: &mut TurnState,
) -> Result<(), ServerError> {
    if let Some(reply) = run_approvals::request_pi_ui_request(sink, value).await? {
        turn.approvals += 1;
        process.send(reply).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_split_only_on_lf_strip_cr_and_preserve_queued_records() {
        let mut buffer = serde_json::to_vec(&json!({
            "type": "a", "text": "line\u{2028}sep\u{2029}par"
        }))
        .unwrap();
        buffer
            .extend_from_slice(b"\r\n{\"type\":\"b\"}\n{\"type\":\"c\"}\r\n{\"type\":\"partial\"");

        let first = take_next_record(&mut buffer).unwrap().unwrap();
        assert_eq!(first["text"], "line\u{2028}sep\u{2029}par");
        let second = take_next_record(&mut buffer).unwrap().unwrap();
        assert_eq!(second["type"], "b");
        let third = take_next_record(&mut buffer).unwrap().unwrap();
        assert_eq!(third["type"], "c");
        assert!(take_next_record(&mut buffer).unwrap().is_none());
        assert_eq!(buffer, b"{\"type\":\"partial\"");

        buffer.extend_from_slice(b"}\n");
        let rest = take_records(&mut buffer).unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0]["type"], "partial");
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
    fn classifies_provider_configuration_and_probe_states() {
        assert!(is_provider_auth_error(
            &json!({"type": "response", "success": false, "error": "No API key set"})
        ));
        assert!(is_provider_auth_error(
            &json!({"type": "response", "success": false, "error": "Not authenticated"})
        ));
        assert!(!is_provider_auth_error(
            &json!({"type": "response", "success": false, "error": "network timeout"})
        ));

        // Stock Pi with no configured providers returns `model.id = "unknown"` and `models = []`.
        let unconfigured_state = json!({
            "type": "response",
            "command": "get_state",
            "success": true,
            "data": { "model": { "id": "unknown", "provider": "unknown" }, "thinkingLevel": "off" }
        });
        let empty_models = json!({
            "type": "response",
            "command": "get_available_models",
            "success": true,
            "data": { "models": [] }
        });
        assert_eq!(
            classify_probe_responses(&unconfigured_state, &empty_models),
            runtime_discovery::Availability::NeedsConfiguration
        );

        let configured_models = json!({
            "type": "response",
            "command": "get_available_models",
            "success": true,
            "data": { "models": [{ "provider": "anthropic", "id": "claude-sonnet-4-20250514" }] }
        });
        assert_eq!(
            classify_probe_responses(&unconfigured_state, &configured_models),
            runtime_discovery::Availability::Available
        );
    }

    #[test]
    fn resolves_model_targets_with_provider_and_ambiguity_guard() {
        let catalog = vec![
            json!({"provider": "openai", "id": "gpt-5"}),
            json!({"provider": "anthropic", "id": "claude-sonnet"}),
            json!({"provider": "openrouter", "id": "anthropic/claude-sonnet"}),
            json!({"provider": "p1", "id": "shared"}),
            json!({"provider": "p2", "id": "shared"}),
        ];
        assert_eq!(
            resolve_model_target("claude-sonnet", &catalog, None).unwrap(),
            ("anthropic".into(), "claude-sonnet".into())
        );
        assert_eq!(
            resolve_model_target("openrouter/anthropic/claude-sonnet", &catalog, None).unwrap(),
            ("openrouter".into(), "anthropic/claude-sonnet".into())
        );
        assert_eq!(
            resolve_model_target("shared", &catalog, Some("p2")).unwrap(),
            ("p2".into(), "shared".into())
        );
        assert!(resolve_model_target("shared", &catalog, None).is_err());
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
            session_id_from_response(&json!({"type":"response","data":{"sessionId":"pi_42"}})),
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
        let (text, images) = build_prompt_payload(
            &json!([{"type":"text","text":"first"},{"type":"text","text":"second"}]),
        )
        .unwrap();
        assert_eq!(text, "first\n\nsecond");
        assert!(images.is_empty());
    }

    fn resolve_node_binary() -> String {
        if let Ok(explicit) = std::env::var("FAKE_PI_NODE") {
            if !explicit.trim().is_empty() {
                return explicit;
            }
        }
        runtime_discovery::resolve_command("node")
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| "node".into())
    }

    struct FakePi {
        _dir: tempfile::TempDir,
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
        command: [pi, "--mode", "rpc"]
        protocol: pi-rpc
"#,
            )
            .unwrap();
            let script_path = dir.path().join("fake-pi.cjs");
            std::fs::write(&script_path, script).unwrap();
            let calls = dir.path().join("calls.jsonl");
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
            let mut entry = agent.entrypoints.get("acp").unwrap().clone();
            entry.command = Some(vec![
                resolve_node_binary(),
                script_path.to_string_lossy().into_owned(),
                "--mode".into(),
                "rpc".into(),
            ]);
            entry
                .extra
                .insert("cwd".into(), json!(dir.path().to_string_lossy()));
            entry.extra.insert(
                "env".into(),
                json!({
                    "FAKE_PI_CALLS": calls.to_string_lossy(),
                }),
            );
            Self {
                _dir: dir,
                state,
                session,
                entry,
                calls,
                turns: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        fn prepare_task(&self, prompt_msg: &str, opts: Option<Value>) -> TaskRecord {
            let turns = self.turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let now = now();
            TaskRecord {
                id: format!("run_{turns}"),
                session_id: Some(self.session.id.clone()),
                agent_id: "pi".into(),
                kind: "prompt".into(),
                source: "web".into(),
                thread_id: None,
                worker_id: None,
                execution_dir: None,
                deployment_admission: None,
                prompt: prompt_msg.to_owned(),
                options_json: opts.map(|value| value.to_string()),
                context: None,
                status: "running".into(),
                attempts: 1,
                max_attempts: 1,
                run_after: now.clone(),
                lease_until: Some(timestamp_after_seconds(120)),
                lease_owner: Some("test".into()),
                lease_generation: 0,
                waiting_reason: None,
                last_error: None,
                created_at: now.clone(),
                updated_at: now,
                completed_at: None,
            }
        }

        async fn execute_task(
            &self,
            task: &TaskRecord,
            instructions: Option<&str>,
        ) -> Result<(Option<String>, Option<Value>), ServerError> {
            let mut user = conversations::message_record(&self.session.id, "user", &task.prompt);
            user.id = format!("msg_{}_user", task.id);
            self.state.store.upsert_task(task).await.unwrap();
            self.state
                .store
                .prepare_prompt_attempt(task, &user)
                .await
                .unwrap();
            let privacy = stream_privacy::Stream::new(&self.state);
            let sink = DeltaSink {
                store: self.state.store.as_ref(),
                task,
                approvals: &self.state.pending_run_approvals,
                media: None,
                privacy: &privacy,
                receipts: None,
            };
            let blocks = json!([{"type":"text","text":task.prompt}]);
            prompt(
                &self.state,
                &self.session.id,
                &self.entry,
                instructions,
                &blocks,
                sink,
                Some(&user),
            )
            .await
        }

        async fn run_turn_with_prompt(
            &self,
            prompt_msg: &str,
            opts: Option<Value>,
        ) -> (
            TaskRecord,
            Option<String>,
            Option<Value>,
            Vec<cuemesh_core::EventRecord>,
        ) {
            let task = self.prepare_task(prompt_msg, opts);
            let (output, usage) = self
                .execute_task(&task, Some("Follow project rules."))
                .await
                .unwrap();
            let events = self
                .state
                .store
                .list_events(&self.session.id, 0)
                .await
                .unwrap();
            (task, output, usage, events)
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
const fs = require('node:fs');
const path = require('node:path');
const args = process.argv.slice(2);
const calls = process.env.FAKE_PI_CALLS;
const log = (entry) => { if (calls) fs.appendFileSync(calls, JSON.stringify(entry) + '\n'); };
log({ launchArgs: args });
process.stderr.write('diagnostic noise on stderr that is not JSON\n');

const sessionDirIdx = args.indexOf('--session-dir');
const sessionDir = sessionDirIdx >= 0 ? args[sessionDirIdx + 1] : null;
const resumeIdx = args.indexOf('--session');
const resumedId = resumeIdx >= 0 ? args[resumeIdx + 1] : null;
const sessionId = resumedId || 'pi-session-1';
const sessionFile = sessionDir ? path.join(sessionDir, `2026-12-25_${sessionId}.jsonl`) : undefined;

const catalog = [
  { provider: 'openai', id: 'gpt-5', name: 'GPT-5' },
  { provider: 'anthropic', id: 'claude-sonnet', name: 'Claude Sonnet' },
];
let state = {
  model: catalog[0],
  thinkingLevel: 'medium',
  isStreaming: false,
  isCompacting: false,
  steeringMode: 'one-at-a-time',
  followUpMode: 'one-at-a-time',
  sessionId,
  sessionFile,
  autoCompactionEnabled: true,
  messageCount: resumedId ? 2 : 0,
  pendingMessageCount: 0,
};

let pendingConfirm = null;
let waitingSteer = false;

const send = (obj) => process.stdout.write(JSON.stringify(obj) + '\r\n');
const sendBatch = (objs) => {
  process.stdout.write(objs.map((o) => JSON.stringify(o)).join('\r\n') + '\n');
};

process.stdin.setEncoding('utf8');
let buffer = '';
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let index;
  while ((index = buffer.indexOf('\n')) >= 0) {
    const line = buffer.slice(0, index).trim();
    buffer = buffer.slice(index + 1);
    if (!line) continue;
    const msg = JSON.parse(line);
    log({ inbound: msg });

    if (msg.type === 'extension_ui_response') {
      if (pendingConfirm && pendingConfirm.id === msg.id) {
        const resolve = pendingConfirm.resolve;
        pendingConfirm = null;
        resolve(msg);
      }
      continue;
    }

    const reply = (command, data) => {
      const payload = { id: msg.id, type: 'response', command, success: true };
      if (data !== undefined) payload.data = data;
      send(payload);
    };
    const fail = (command, error) => send({ id: msg.id, type: 'response', command, success: false, error });

    if (msg.type === 'get_state') {
      // Emit a fire-and-forget status update before the response to exercise out-of-order / interleaved frames.
      send({ type: 'extension_ui_request', id: 'status-1', method: 'setStatus', statusKey: 'demo', statusText: 'ready' });
      reply('get_state', state);
      continue;
    }
    if (msg.type === 'get_available_models') {
      reply('get_available_models', { models: catalog });
      continue;
    }
    if (msg.type === 'set_model') {
      const found = catalog.find((m) => m.provider === msg.provider && m.id === msg.modelId);
      if (!found) {
        fail('set_model', `Model not found: ${msg.provider}/${msg.modelId}`);
      } else {
        state.model = found;
        reply('set_model', found);
      }
      continue;
    }
    if (msg.type === 'set_thinking_level') {
      state.thinkingLevel = msg.level;
      reply('set_thinking_level');
      continue;
    }
    if (msg.type === 'steer') {
      reply('steer', { disposition: 'queued' });
      if (waitingSteer) {
        waitingSteer = false;
        sendBatch([
          { type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 0, delta: `steered:${msg.message}` } },
          {
            type: 'message_end',
            message: {
              role: 'assistant',
              provider: state.model.provider,
              model: state.model.id,
              stopReason: 'stop',
              content: [{ type: 'text', text: `steered:${msg.message}` }],
              usage: { input: 6, output: 4, cacheRead: 2, cacheWrite: 0, totalTokens: 12, cost: { total: 0.002 } },
            },
          },
          { type: 'agent_settled', aborted: false },
        ]);
      }
      continue;
    }
    if (msg.type === 'prompt') {
      if (msg.message === '/handled-cmd') {
        send({ type: 'extension_ui_request', id: 'notify-1', method: 'notify', message: 'Slash command handled', notifyType: 'info' });
        reply('prompt', { disposition: 'handled' });
        continue;
      }
      if (sessionFile) {
        fs.mkdirSync(path.dirname(sessionFile), { recursive: true });
        fs.writeFileSync(sessionFile, JSON.stringify({ type: 'session', version: 3, id: sessionId }) + '\n');
      }
      if (msg.message === 'ask-approval') {
        reply('prompt', { disposition: 'started' });
        pendingConfirm = {
          id: 'ui-confirm-1',
          resolve: (resp) => {
            const label = resp.cancelled ? 'cancelled' : (resp.confirmed ? 'confirmed' : 'denied');
            send({ type: 'extension_ui_request', id: 'notify-2', method: 'notify', message: `outcome:${label}`, notifyType: 'info' });
            sendBatch([
              { type: 'message_start', message: { role: 'assistant', content: [] } },
              { type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 0, delta: `approval:${label}` } },
              {
                type: 'message_end',
                message: {
                  role: 'assistant',
                  provider: state.model.provider,
                  model: state.model.id,
                  stopReason: 'stop',
                  content: [{ type: 'text', text: `approval:${label}` }],
                  usage: { input: 4, output: 2, cacheRead: 0, cacheWrite: 0, totalTokens: 6, cost: { total: 0.001 } },
                },
              },
              { type: 'agent_settled', aborted: false },
            ]);
          },
        };
        send({
          type: 'extension_ui_request',
          id: 'ui-confirm-1',
          method: 'confirm',
          title: 'Allow action?',
          message: 'Confirm sensitive step',
        });
        continue;
      }
      if (msg.message === 'wait-for-steer') {
        waitingSteer = true;
        reply('prompt', { disposition: 'started' });
        send({ type: 'agent_start' });
        send({ type: 'message_start', message: { role: 'assistant', content: [] } });
        send({ type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 0, delta: 'before-steer ' } });
        continue;
      }

      // Default turn: write multiple JSONL frames in a SINGLE write() chunk, including
      // `text_end` (must not duplicate text_delta), `agent_end` followed by post-agent_end
      // retry/follow-up delta, and finally `agent_settled`.
      reply('prompt', { disposition: 'started' });
      sendBatch([
        { type: 'agent_start' },
        { type: 'message_start', message: { role: 'assistant', content: [] } },
        { type: 'message_update', assistantMessageEvent: { type: 'thinking_delta', contentIndex: 0, delta: 'plan...' } },
        { type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 1, delta: 'Hello ' } },
        { type: 'tool_execution_start', toolCallId: 't1', toolName: 'bash', args: { command: 'echo hi' } },
        { type: 'tool_execution_end', toolCallId: 't1', toolName: 'bash', isError: false },
        { type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 1, delta: 'world\u2028line' } },
        { type: 'message_update', assistantMessageEvent: { type: 'text_end', contentIndex: 1, content: 'Hello world\u2028line' } },
        { type: 'agent_end', messages: [], willRetry: true },
        { type: 'message_update', assistantMessageEvent: { type: 'text_delta', contentIndex: 1, delta: '!' } },
        {
          type: 'message_end',
          message: {
            role: 'assistant',
            provider: state.model.provider,
            model: state.model.id,
            stopReason: 'stop',
            content: [{ type: 'text', text: 'Hello world\u2028line!' }],
            usage: { input: 10, output: 5, cacheRead: 3, cacheWrite: 2, totalTokens: 20, cost: { total: 0.015 } },
          },
        },
        { type: 'agent_settled', aborted: false },
      ]);
    }
  }
});
process.stdin.on('end', () => process.exit(0));
"#;

    #[tokio::test]
    async fn fake_pi_streams_batched_frames_settles_after_agent_end_and_resumes_with_options() {
        let fake = FakePi::new(FAKE_PI_SCRIPT).await;
        let (_task, output, usage, events) = fake
            .run_turn_with_prompt(
                "turn 1",
                Some(json!({"model": "claude-sonnet", "effort": "high"})),
            )
            .await;
        assert_eq!(output.as_deref(), Some("Hello world\u{2028}line!"));
        let usage = usage.expect("normalized usage");
        assert_eq!(usage["input_tokens"], 15);
        assert_eq!(usage["output_tokens"], 5);
        assert_eq!(usage["cost_micros"], 15_000);
        assert_eq!(usage["model"], "claude-sonnet");

        let types: Vec<_> = events.iter().map(|e| e.event_type.as_str()).collect();
        assert!(types.contains(&"prompt.delta"));
        assert!(types.contains(&"prompt.thought.delta"));
        assert!(types.contains(&"prompt.tool.started"));
        assert!(types.contains(&"prompt.tool.completed"));
        assert!(types.contains(&"prompt.options.accepted"));
        assert!(types.contains(&"session.usage.raw"));
        let delta = events
            .iter()
            .filter(|e| e.event_type == "prompt.delta")
            .filter_map(|e| e.data["delta"].as_str())
            .collect::<String>();
        assert_eq!(delta, "Hello world\u{2028}line!");

        let calls = fake.calls();
        assert!(calls.iter().any(|c| {
            c["inbound"]["type"] == "set_model"
                && c["inbound"]["provider"] == "anthropic"
                && c["inbound"]["modelId"] == "claude-sonnet"
        }));
        assert!(calls.iter().any(|c| {
            c["inbound"]["type"] == "set_thinking_level" && c["inbound"]["level"] == "high"
        }));
        // Fire-and-forget `setStatus` must never receive an `extension_ui_response`.
        assert!(!calls
            .iter()
            .any(|c| c["inbound"]["type"] == "extension_ui_response"));
        assert!(calls[0]["launchArgs"]
            .as_array()
            .is_some_and(|a| a.contains(&json!("--mode"))
                && a.contains(&json!("rpc"))
                && a.contains(&json!("--session-dir"))
                && a.contains(&json!("--append-system-prompt"))
                && !a.contains(&json!("--session"))));

        let saved = fake
            .state
            .store
            .settings(&session_dir_key(&fake.session.id))
            .await
            .unwrap()
            .1;
        assert_eq!(saved["piSession"], "pi-session-1");
        assert_eq!(saved["model"], "anthropic/claude-sonnet");
        assert_eq!(saved["thinkingLevel"], "high");
        assert!(has_saved_session(&fake.state, &fake.session.id).await);

        let (_task, second_out, _, _) = fake.run_turn_with_prompt("turn 2", None).await;
        assert_eq!(second_out.as_deref(), Some("Hello world\u{2028}line!"));
        let calls = fake.calls();
        let second_launch = calls
            .iter()
            .filter_map(|c| c["launchArgs"].as_array())
            .nth(1)
            .expect("second process launch");
        let position = second_launch.iter().position(|a| a == "--session").unwrap();
        assert_eq!(second_launch[position + 1], "pi-session-1");
        assert_eq!(
            calls
                .iter()
                .filter(|c| c["inbound"]["type"] == "set_model"
                    && c["inbound"]["provider"] == "anthropic"
                    && c["inbound"]["modelId"] == "claude-sonnet")
                .count(),
            2,
            "saved model option must replay when follow-up process starts on a different default"
        );
        assert_eq!(
            calls
                .iter()
                .filter(|c| c["inbound"]["type"] == "set_thinking_level"
                    && c["inbound"]["level"] == "high")
                .count(),
            2,
            "saved thinkingLevel must replay when follow-up process starts on a different default"
        );
    }

    #[tokio::test]
    async fn fake_pi_handles_slash_disposition_extension_confirm_deny_cancel_and_steer() {
        let fake = FakePi::new(FAKE_PI_SCRIPT).await;

        // 1. `disposition: "handled"` finishes immediately without waiting for `agent_settled`,
        // does not reply to fire-and-forget `notify`, and does not save an unmaterialized session file.
        let (_task, handled_out, _, _) = fake.run_turn_with_prompt("/handled-cmd", None).await;
        assert!(handled_out.is_none());
        assert!(!has_saved_session(&fake.state, &fake.session.id).await);
        assert!(!fake
            .calls()
            .iter()
            .any(|c| c["inbound"]["type"] == "extension_ui_response"));

        // 2. `extension_ui_request` (`confirm`) creates a pending approval (never auto-approved)
        // and maps `confirm`, `deny`, and `cancel` to exact `extension_ui_response` payloads.
        for (choice, expected_text, expected_wire) in [
            ("confirm", "approval:confirmed", json!({"confirmed": true})),
            ("deny", "approval:denied", json!({"confirmed": false})),
            ("cancel", "approval:cancelled", json!({"cancelled": true})),
        ] {
            let task = fake.prepare_task("ask-approval", None);
            let resolver = async {
                let card = crate::steer_tests::wait_for_runtime_event(
                    &fake.state,
                    &task,
                    "prompt.approval.requested",
                )
                .await;
                fake.state
                    .pending_run_approvals
                    .resolve_pending_with_decision(
                        &fake.state,
                        &task.id,
                        card["approval_id"].as_str().unwrap(),
                        Some(choice),
                        None,
                        "http",
                        "owner",
                    )
                    .await
                    .unwrap()
                    .unwrap();
            };
            let (result, ()) = tokio::join!(fake.execute_task(&task, None), resolver);
            let (out, _) = result.unwrap();
            assert_eq!(out.as_deref(), Some(expected_text));
            let ui_replies: Vec<_> = fake
                .calls()
                .into_iter()
                .filter(|c| c["inbound"]["type"] == "extension_ui_response")
                .collect();
            let last = &ui_replies.last().expect("extension_ui_response")["inbound"];
            assert_eq!(last["id"], "ui-confirm-1");
            for (k, v) in expected_wire.as_object().unwrap() {
                assert_eq!(&last[k], v);
            }
            // Fire-and-forget `notify-2` emitted after the dialog must not get a reply.
            assert!(!ui_replies.iter().any(|c| c["inbound"]["id"] == "notify-2"));
        }

        // 3. Mid-turn `steer` reserves the durable input, sends `{"type":"steer"}` and resolves
        // it to `steered` (`msg_steer_*`) once Pi acknowledges the `steer` response.
        let steer_task = fake.prepare_task("wait-for-steer", None);
        let submit = || {
            steer::submit(
                &fake.state,
                &steer_task,
                "focus on tests",
                "idem-pi-steer-1",
            )
        };
        let steerer = async {
            crate::steer_tests::wait_for_runtime_event(&fake.state, &steer_task, "prompt.delta")
                .await;
            submit().await.unwrap()
        };
        let (result, initial) = tokio::join!(fake.execute_task(&steer_task, None), steerer);
        let (steered_out, _) = result.unwrap();
        let receipt = submit().await.unwrap();
        assert_eq!(receipt["input_id"], initial["input_id"]);
        assert_eq!(receipt["outcome"], "steered");
        assert_eq!(receipt["reason"], "runtime_accepted");
        assert_eq!(
            steered_out.as_deref(),
            Some("before-steer steered:focus on tests")
        );
        let msgs = fake
            .state
            .store
            .list_messages(&fake.session.id)
            .await
            .unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.id.starts_with("msg_steer_") && m.content == "focus on tests"));
        assert_eq!(
            fake.calls()
                .iter()
                .filter(|c| {
                    c["inbound"]["type"] == "steer" && c["inbound"]["message"] == "focus on tests"
                })
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn probe_classifies_ready_unconfigured_and_broken_processes() {
        let dir = tempfile::tempdir().unwrap();
        let probe_script = dir.path().join("probe-pi.cjs");
        std::fs::write(
            &probe_script,
            r#"
const mode = process.env.PROBE_MODE;
if (mode === 'crash') { process.stderr.write('fatal crash\n'); process.exit(2); }
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { id: 'unknown', provider: 'unknown' }, thinkingLevel: 'off', sessionId: 's1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      const models = mode === 'ready' ? [{ provider: 'openai', id: 'gpt-5' }] : [];
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models }
      }) + '\n');
    }
  }
});
"#,
        )
        .unwrap();

        let make_entry = |mode: &str| Entrypoint {
            command: Some(vec![
                resolve_node_binary(),
                probe_script.to_string_lossy().into_owned(),
                "--mode".into(),
                "rpc".into(),
            ]),
            extra: [("env".into(), json!({ "PROBE_MODE": mode }))].into(),
            ..Entrypoint::default()
        };

        assert_eq!(
            probe(&make_entry("ready")).await,
            runtime_discovery::Availability::Available
        );
        assert_eq!(
            probe(&make_entry("empty")).await,
            runtime_discovery::Availability::NeedsConfiguration
        );
        assert_eq!(
            probe(&make_entry("crash")).await,
            runtime_discovery::Availability::Unavailable
        );
    }

    #[tokio::test]
    async fn unexpected_eof_reports_process_failure_and_redacted_stderr_instead_of_timeout() {
        let script = r#"
process.stderr.write('transport broke api_key=sk-secret-value\n');
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(index_after = idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 's-crash' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      setTimeout(() => process.exit(1), 40);
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let task = fake.prepare_task("trigger crash", None);
        let err = fake
            .execute_task(&task, None)
            .await
            .expect_err("premature child exit must fail the turn");
        let text = err.to_string();
        assert!(
            text.contains("closed stdout before result"),
            "expected real EOF message, got: {text}"
        );
        assert!(
            !text.contains("timed out"),
            "EOF must not be misreported as timeout: {text}"
        );
        assert!(
            text.contains("transport broke") && !text.contains("sk-secret-value"),
            "stderr diagnostic should be included and redacted: {text}"
        );
    }

    #[tokio::test]
    async fn stock_pi_rpc_probe_and_extension_ui_qualification() {
        let Some(stock_cli) = std::env::var_os("CUEMESH_STOCK_PI_CLI") else {
            return;
        };
        let stock_cli = PathBuf::from(stock_cli);
        assert!(
            stock_cli.is_file(),
            "CUEMESH_STOCK_PI_CLI must point to stock Pi cli.js"
        );

        let isolated = tempfile::tempdir().unwrap();
        let agent_dir = isolated.path().join("empty-agent");
        let home_dir = isolated.path().join("empty-home");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&home_dir).unwrap();

        let dialog_ext = isolated.path().join("public-dialog-fixture.mjs");
        let receipt_path = isolated.path().join("dialog-receipts.jsonl");
        std::fs::write(
            &dialog_ext,
            r#"
import * as fs from "node:fs";
export default function (pi) {
  pi.registerCommand("check-dialog", {
    description: "Public RPC dialog fixture",
    handler: async (_args, ctx) => {
      ctx.ui.notify("dialog-check:start", "info");
      const confirmed = await ctx.ui.confirm(
        "Confirm public protocol dialog?",
        "Verify confirm, deny, and cancel on stock Pi"
      );
      const selected = await ctx.ui.select("Select action", ["Proceed", "Hold"]);
      ctx.ui.notify(`dialog-check:done confirmed=${String(confirmed)} selected=${String(selected)}`, "info");
      if (process.env.PI_DIALOG_RECEIPT) {
        fs.appendFileSync(
          process.env.PI_DIALOG_RECEIPT,
          JSON.stringify({ hasUI: ctx.hasUI, confirmed, selected: selected ?? null }) + "\n"
        );
      }
    },
  });
}
"#,
        )
        .unwrap();

        let mut clean_env_map = serde_json::Map::new();
        for (key, _) in std::env::vars() {
            let upper = key.to_ascii_uppercase();
            if [
                "KEY",
                "TOKEN",
                "SECRET",
                "AUTH",
                "PASSWORD",
                "AWS_",
                "AZURE_",
                "GOOGLE_",
                "VERTEX_",
                "CLOUDFLARE_",
                "GITHUB_",
                "COPILOT_",
            ]
            .into_iter()
            .any(|needle| upper.contains(needle))
            {
                clean_env_map.insert(key, Value::String(String::new()));
            }
        }
        clean_env_map.insert(
            "HOME".into(),
            Value::String(home_dir.to_string_lossy().into_owned()),
        );
        clean_env_map.insert(
            "USERPROFILE".into(),
            Value::String(home_dir.to_string_lossy().into_owned()),
        );
        clean_env_map.insert(
            "PI_CODING_AGENT_DIR".into(),
            Value::String(agent_dir.to_string_lossy().into_owned()),
        );
        clean_env_map.insert("PI_OFFLINE".into(), Value::String("1".into()));
        clean_env_map.insert(
            "PI_DIALOG_RECEIPT".into(),
            Value::String(receipt_path.to_string_lossy().into_owned()),
        );
        let clean_env = Value::Object(clean_env_map);

        // 1. Verify stock Pi `--mode rpc --no-session` readiness classification via `pi_rpc::probe`
        // in an isolated environment with zero providers and zero user sessions.
        let probe_entry = Entrypoint {
            command: Some(vec![
                resolve_node_binary(),
                stock_cli.to_string_lossy().into_owned(),
                "--mode".into(),
                "rpc".into(),
                "--offline".into(),
                "--agent-dir".into(),
                agent_dir.to_string_lossy().into_owned(),
                "-ne".into(),
            ]),
            extra: [
                ("protocol".into(), json!("pi-rpc")),
                ("cwd".into(), json!(isolated.path().to_string_lossy())),
                ("env".into(), clean_env.clone()),
            ]
            .into(),
            ..Entrypoint::default()
        };
        assert_eq!(
            probe(&probe_entry).await,
            runtime_discovery::Availability::NeedsConfiguration,
            "stock Pi without configured providers must classify as NeedsConfiguration"
        );

        let mut configured_env = clean_env.clone();
        configured_env["OPENAI_API_KEY"] = Value::String("sk-offline-probe-qualification".into());
        let mut configured_probe = probe_entry.clone();
        configured_probe.extra.insert("env".into(), configured_env);
        assert_eq!(
            probe(&configured_probe).await,
            runtime_discovery::Availability::Available,
            "stock Pi with an offline provider credential must classify as Available"
        );

        // 2. Drive real stock Pi (`--mode rpc --no-session`) loaded with the independent
        // public-protocol dialog fixture through CueMesh's `pi_rpc::prompt` and
        // `PendingRunApprovals` across confirm, deny, cancel, select, and fire-and-forget notify.
        std::fs::write(
            isolated.path().join("team.cuemesh.yaml"),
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
        command: [pi, "--mode", "rpc"]
        protocol: pi-rpc
"#,
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let directory = cuemesh_core::Directory::new(
            cuemesh_manifest::ManifestSet::load(isolated.path()).unwrap(),
        );
        let state = AppState::new(
            directory.clone(),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();
        let session = new_session("pi");
        store.upsert_session(&session).await.unwrap();

        let dialog_entry = Entrypoint {
            command: Some(vec![
                resolve_node_binary(),
                stock_cli.to_string_lossy().into_owned(),
                "--mode".into(),
                "rpc".into(),
                "--no-session".into(),
                "--offline".into(),
                "--agent-dir".into(),
                agent_dir.to_string_lossy().into_owned(),
                "-ne".into(),
                "-e".into(),
                dialog_ext.to_string_lossy().into_owned(),
            ]),
            extra: [
                ("protocol".into(), json!("pi-rpc")),
                ("cwd".into(), json!(isolated.path().to_string_lossy())),
                ("env".into(), clean_env),
            ]
            .into(),
            ..Entrypoint::default()
        };

        for (index, (confirm_choice, select_choice)) in [
            ("confirm", "Proceed"),
            ("deny", "Hold"),
            ("cancel", "cancel"),
        ]
        .into_iter()
        .enumerate()
        {
            let run_id = format!("stock_run_{}", index + 1);
            let ts = now();
            let task = TaskRecord {
                id: run_id.clone(),
                session_id: Some(session.id.clone()),
                agent_id: "pi".into(),
                kind: "prompt".into(),
                source: "web".into(),
                thread_id: None,
                worker_id: None,
                execution_dir: None,
                deployment_admission: None,
                prompt: "/check-dialog".into(),
                options_json: None,
                context: None,
                status: "running".into(),
                attempts: 1,
                max_attempts: 1,
                run_after: ts.clone(),
                lease_until: Some(timestamp_after_seconds(120)),
                lease_owner: Some("test".into()),
                lease_generation: 0,
                waiting_reason: None,
                last_error: None,
                created_at: ts.clone(),
                updated_at: ts,
                completed_at: None,
            };
            let mut user = conversations::message_record(&session.id, "user", &task.prompt);
            user.id = format!("msg_{}_user", task.id);
            store.upsert_task(&task).await.unwrap();
            store.prepare_prompt_attempt(&task, &user).await.unwrap();

            let state_clone = state.clone();
            let session_id = session.id.clone();
            let resolver = tokio::spawn(async move {
                for expected_choice in [confirm_choice, select_choice] {
                    let mut resolved = false;
                    for _ in 0..200 {
                        let pending = state_clone
                            .pending_run_approvals
                            .for_session(&session_id)
                            .await;
                        if let Some(card) = pending.iter().find(|c| c.run_id == run_id) {
                            let target_id = card
                                .options
                                .iter()
                                .find(|o| o.id == expected_choice || o.label == expected_choice)
                                .map(|o| o.id.as_str())
                                .unwrap_or(expected_choice);
                            state_clone
                                .pending_run_approvals
                                .resolve_pending_with_decision(
                                    &state_clone,
                                    &run_id,
                                    &card.approval_id,
                                    Some(target_id),
                                    None,
                                    "http",
                                    "owner",
                                )
                                .await
                                .unwrap()
                                .unwrap();
                            resolved = true;
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    assert!(
                        resolved,
                        "stock Pi dialog approval card never appeared for {expected_choice}"
                    );
                }
            });

            let privacy = stream_privacy::Stream::new(&state);
            let sink = DeltaSink {
                store: state.store.as_ref(),
                task: &task,
                approvals: &state.pending_run_approvals,
                media: None,
                privacy: &privacy,
                receipts: None,
            };
            let blocks = json!([{"type": "text", "text": "/check-dialog"}]);
            let (out, _) = prompt(
                &state,
                &session.id,
                &dialog_entry,
                None,
                &blocks,
                sink,
                Some(&user),
            )
            .await
            .unwrap();
            assert!(
                out.is_none(),
                "handled extension slash command emits no assistant text"
            );
            resolver.await.unwrap();
        }

        let receipts: Vec<Value> = std::fs::read_to_string(&receipt_path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            receipts,
            vec![
                json!({"hasUI": true, "confirmed": true, "selected": "Proceed"}),
                json!({"hasUI": true, "confirmed": false, "selected": "Hold"}),
                json!({"hasUI": true, "confirmed": false, "selected": null}),
            ]
        );
    }

    #[test]
    fn run_options_admits_pi_model_and_effort_and_rejects_invalid_values() {
        let entry = Entrypoint {
            command: Some(vec!["pi".into(), "--mode".into(), "rpc".into()]),
            extra: [("protocol".into(), json!("pi-rpc"))].into(),
            ..Entrypoint::default()
        };
        let opts = run_options::RunOptions {
            model: Some("anthropic/claude-sonnet".into()),
            effort: Some("high".into()),
            tier: Some("standard".into()),
            ..Default::default()
        };
        let encoded = opts.encode_with_skills(&entry, &[]).unwrap().unwrap();
        let parsed: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(parsed["model"], "anthropic/claude-sonnet");
        assert_eq!(parsed["effort"], "high");

        let bad_model = run_options::RunOptions {
            model: Some("--bad".into()),
            ..Default::default()
        };
        assert!(bad_model.encode_with_skills(&entry, &[]).is_err());

        let bad_effort = run_options::RunOptions {
            effort: Some("turbo".into()),
            ..Default::default()
        };
        assert!(bad_effort.encode_with_skills(&entry, &[]).is_err());

        let bad_tier = run_options::RunOptions {
            tier: Some("fast".into()),
            ..Default::default()
        };
        assert!(bad_tier.encode_with_skills(&entry, &[]).is_err());
    }

    #[tokio::test]
    async fn prompt_forwards_image_blocks_and_rejects_unsupported_blocks_before_dispatch() {
        let script = r#"
const fs = require('node:fs');
const calls = process.env.FAKE_PI_CALLS;
const log = (entry) => { if (calls) fs.appendFileSync(calls, JSON.stringify(entry) + '\n'); };
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    log({ inbound: cmd });
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 'pi-img-1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'ok' }
      }) + '\n');
      process.stdout.write(JSON.stringify({ type: 'agent_settled' }) + '\n');
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let task = fake.prepare_task("describe image", None);
        let mut user = conversations::message_record(&fake.session.id, "user", &task.prompt);
        user.id = format!("msg_{}_user", task.id);
        fake.state.store.upsert_task(&task).await.unwrap();
        fake.state
            .store
            .prepare_prompt_attempt(&task, &user)
            .await
            .unwrap();
        let privacy = stream_privacy::Stream::new(&fake.state);
        let sink = DeltaSink {
            store: fake.state.store.as_ref(),
            task: &task,
            approvals: &fake.state.pending_run_approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        let bad_blocks = json!([{"type": "audio", "data": "abc"}]);
        let err = prompt(
            &fake.state,
            &fake.session.id,
            &fake.entry,
            None,
            &bad_blocks,
            sink,
            Some(&user),
        )
        .await
        .expect_err("unsupported attachment block must be rejected");
        assert!(err.to_string().contains("audio"));
        let events_before = fake
            .state
            .store
            .list_events(&fake.session.id, 0)
            .await
            .unwrap();
        assert!(!events_before
            .iter()
            .any(|e| e.event_type == "prompt.started"));

        let good_blocks = json!([
            {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="},
            {"type": "image", "mimeType": "image/jpeg", "data": "/9j/4AAC/9k="},
            {"type": "text", "text": "describe image"}
        ]);
        let (out, _) = prompt(
            &fake.state,
            &fake.session.id,
            &fake.entry,
            None,
            &good_blocks,
            sink,
            Some(&user),
        )
        .await
        .unwrap();
        assert_eq!(out.as_deref(), Some("ok"));
        let prompt_cmd = fake
            .calls()
            .into_iter()
            .find(|c| c["inbound"]["type"] == "prompt")
            .expect("prompt command")["inbound"]
            .clone();
        assert_eq!(prompt_cmd["message"], "describe image");
        assert_eq!(
            prompt_cmd["images"],
            json!([
                {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="},
                {"type": "image", "mimeType": "image/jpeg", "data": "/9j/4AAC/9k="}
            ])
        );
    }

    #[tokio::test]
    async fn partial_stream_followed_by_error_fails_turn() {
        let script = r#"
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 'pi-err-1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'partial output' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'message_end', message: { role: 'assistant', stopReason: 'error', errorMessage: 'rate limit exceeded' }
      }) + '\n');
      process.stdout.write(JSON.stringify({ type: 'agent_settled' }) + '\n');
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let task = fake.prepare_task("fail after partial", None);
        let err = fake
            .execute_task(&task, None)
            .await
            .expect_err("error after partial text must fail the turn");
        assert!(err.to_string().contains("rate limit exceeded"), "{err}");
    }

    #[tokio::test]
    async fn post_dispatch_eof_preserves_reconciliation_fence() {
        let script = r#"
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 'pi-fence-1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      setTimeout(() => process.exit(1), 20);
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let mut task = fake.prepare_task("crash post dispatch", None);
        assert!(fake.execute_task(&task, None).await.is_err());
        let events = fake
            .state
            .store
            .list_events(&fake.session.id, 0)
            .await
            .unwrap();
        assert!(
            !events
                .iter()
                .any(|e| e.event_type == "prompt.provider_failed"),
            "EOF after dispatch must not record prompt.provider_failed"
        );
        task.status = "failed".into();
        task.last_error = Some("eof".into());
        task.completed_at = Some(now());
        task.updated_at = now();
        assert!(fake
            .state
            .store
            .finish_claimed_task(&task, None, None)
            .await
            .unwrap());
        let persisted = fake.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert!(
            persisted.needs_reconciliation(),
            "EOF after dispatch must keep reconciliation fence"
        );
    }

    #[tokio::test]
    async fn secondary_lane_key_resolves_session_resume_against_session_id() {
        let script = r#"
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 'pi-lane-1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'lane ok' }
      }) + '\n');
      process.stdout.write(JSON.stringify({ type: 'agent_settled' }) + '\n');
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let mut task = fake.prepare_task("secondary lane prompt", None);
        task.thread_id = Some("thread_wf_2".into());
        let runtime_key = session_runtime::key(&fake.session.id, &task);
        assert_ne!(runtime_key, fake.session.id);

        let mut user = conversations::message_record(&fake.session.id, "user", &task.prompt);
        user.id = format!("msg_{}_user", task.id);
        fake.state.store.upsert_task(&task).await.unwrap();
        fake.state
            .store
            .prepare_prompt_attempt(&task, &user)
            .await
            .unwrap();
        let privacy = stream_privacy::Stream::new(&fake.state);
        let sink = DeltaSink {
            store: fake.state.store.as_ref(),
            task: &task,
            approvals: &fake.state.pending_run_approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        let blocks = json!([{"type": "text", "text": task.prompt}]);
        let (out, _) = prompt(
            &fake.state,
            &runtime_key,
            &fake.entry,
            None,
            &blocks,
            sink,
            Some(&user),
        )
        .await
        .unwrap();
        assert_eq!(out.as_deref(), Some("lane ok"));
    }

    #[tokio::test]
    async fn unconfirmed_steer_settles_unconfirmed_instead_of_requeueing() {
        let script = r#"
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 'pi-steer-1' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'done' }
      }) + '\n');
    } else if (cmd.type === 'steer') {
      // Settle before sending any response for the steer command.
      process.stdout.write(JSON.stringify({ type: 'agent_settled' }) + '\n');
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let mut task = fake.prepare_task("steer race", None);
        let state_for_steer = fake.state.clone();
        let task_for_steer = task.clone();
        let steerer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            let _ = steer::submit(
                &state_for_steer,
                &task_for_steer,
                "maybe applied",
                "idem-pi-unconfirmed",
            )
            .await;
        });
        let (out, _) = fake.execute_task(&task, None).await.unwrap();
        assert_eq!(out.as_deref(), Some("done"));
        task.status = "completed".into();
        task.completed_at = Some(now());
        task.updated_at = now();
        assert!(fake
            .state
            .store
            .finish_claimed_task(&task, None, None)
            .await
            .unwrap());
        let _ = steerer.await;
        let input_key = digest(&json!("idem-pi-unconfirmed"));
        let input = fake
            .state
            .store
            .steer_input(&task.id, &input_key)
            .await
            .unwrap()
            .expect("steer input persisted");
        assert_eq!(input.state, "unconfirmed");
    }

    #[tokio::test]
    async fn exchange_in_turn_times_out_despite_unrelated_status_stream() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("spam-pi.cjs");
        std::fs::write(
            &script,
            r#"
const timer = setInterval(() => {
  process.stdout.write(JSON.stringify({
    type: 'extension_ui_request', id: 's', method: 'setStatus', statusKey: 'k', statusText: 'busy'
  }) + '\n');
}, 15);
process.stdin.on('end', () => { clearInterval(timer); process.exit(0); });
"#,
        )
        .unwrap();
        let entry = Entrypoint {
            command: Some(vec![
                resolve_node_binary(),
                script.to_string_lossy().into_owned(),
            ]),
            extra: [("protocol".into(), json!("pi-rpc"))].into(),
            ..Entrypoint::default()
        };
        let mut proc = spawn_session(
            &agent_env::Launch::default(),
            &dir.path().join("sess"),
            &entry,
            None,
            None,
        )
        .unwrap();
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let session = new_session("pi");
        store.upsert_session(&session).await.unwrap();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": "run_spam", "session_id": session.id, "agent_id": "pi",
            "kind": "prompt", "source": "web", "prompt": "hi", "status": "running",
            "attempts": 1, "max_attempts": 1, "lease_owner": "w",
            "lease_until": timestamp_after_seconds(60), "run_after": now(),
            "created_at": now(), "updated_at": now()
        }))
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet {
            team: Default::default(),
            files: vec![],
        });
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap();
        let privacy = stream_privacy::Stream::new(&state);
        let sink = DeltaSink {
            store: state.store.as_ref(),
            task: &task,
            approvals: &state.pending_run_approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        let mut turn = TurnState::new(&sink);
        let started = Instant::now();
        let err = proc
            .exchange_in_turn(
                json!({ "id": "req-1", "type": "get_state" }),
                180,
                sink,
                &mut turn,
            )
            .await
            .expect_err("unrelated status frames must not extend command deadline");
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(2));
        proc.shutdown(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn read_record_rejects_unterminated_frame_at_eof() {
        let script = "process.stdout.write('{\"type\":\"agent_settled\"}');";
        let mut child = tokio::process::Command::new(resolve_node_binary())
            .args(["-e", script])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut buffer = Vec::new();
        let err = read_record(&mut stdout, &mut buffer)
            .await
            .expect_err("EOF without LF must fail framing");
        assert!(err.to_string().contains("missing LF"), "{err}");
        let _ = child.wait().await;
    }

    #[tokio::test]
    async fn relative_cwd_resolves_session_dir_and_prompt_file_to_absolute_paths() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("args-pi.cjs");
        let args_out = dir.path().join("args.json");
        std::fs::write(
            &script,
            r#"
const fs = require('node:fs');
const args = process.argv.slice(2);
const spIdx = args.indexOf('--append-system-prompt');
const promptExists = spIdx >= 0 && fs.existsSync(args[spIdx + 1]);
fs.writeFileSync(process.env.ARGS_OUT, JSON.stringify({ args, promptExists }));
process.exit(0);
"#,
        )
        .unwrap();
        let rel_cwd = PathBuf::from("target").join("tmp-pi-rel-cwd");
        let rel_dir = rel_cwd.join("sessions").join("pi-rel");
        let _ = std::fs::remove_dir_all(&rel_cwd);
        std::fs::create_dir_all(&rel_cwd).unwrap();
        let entry = Entrypoint {
            command: Some(vec![
                resolve_node_binary(),
                script.to_string_lossy().into_owned(),
            ]),
            extra: [
                ("protocol".into(), json!("pi-rpc")),
                ("cwd".into(), json!(rel_cwd.to_string_lossy())),
                (
                    "env".into(),
                    json!({ "ARGS_OUT": args_out.to_string_lossy() }),
                ),
            ]
            .into(),
            ..Entrypoint::default()
        };
        let mut proc = spawn_session(
            &agent_env::Launch::default(),
            &rel_dir,
            &entry,
            Some("be concise"),
            None,
        )
        .unwrap();
        proc.shutdown(Duration::from_secs(2)).await;
        let recorded: Value =
            serde_json::from_str(&std::fs::read_to_string(&args_out).unwrap()).unwrap();
        let args: Vec<String> = serde_json::from_value(recorded["args"].clone()).unwrap();
        let sd_idx = args.iter().position(|a| a == "--session-dir").unwrap();
        let sp_idx = args
            .iter()
            .position(|a| a == "--append-system-prompt")
            .unwrap();
        assert!(Path::new(&args[sd_idx + 1]).is_absolute());
        assert!(Path::new(&args[sp_idx + 1]).is_absolute());
        assert_eq!(recorded["promptExists"], true);
        let expected_abs = std::env::current_dir().unwrap().join(&rel_dir);
        assert_eq!(PathBuf::from(&args[sd_idx + 1]), expected_abs);
        let _ = std::fs::remove_dir_all(&rel_cwd);
    }

    #[tokio::test]
    async fn turn_timeout_flushes_open_command_as_timed_out_not_disconnected() {
        let script = r#"
process.stdin.setEncoding('utf8');
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let idx;
  while ((idx = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    const cmd = JSON.parse(line);
    if (cmd.type === 'get_state') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_state', success: true,
        data: { model: { provider: 'openai', id: 'gpt-5' }, thinkingLevel: 'medium', sessionId: 's-timeout' }
      }) + '\n');
    } else if (cmd.type === 'get_available_models') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'get_available_models', success: true,
        data: { models: [{ provider: 'openai', id: 'gpt-5' }] }
      }) + '\n');
    } else if (cmd.type === 'prompt') {
      process.stdout.write(JSON.stringify({
        id: cmd.id, type: 'response', command: 'prompt', success: true,
        data: { disposition: 'started' }
      }) + '\n');
      process.stdout.write(JSON.stringify({
        type: 'tool_execution_start',
        toolCallId: 'pi_cmd_timeout',
        toolName: 'bash',
        args: { command: 'sleep 99' }
      }) + '\n');
      // Stay silent until timeout fires.
    }
  }
});
"#;
        let fake = FakePi::new(script).await;
        let task = fake.prepare_task("trigger timeout", None);
        let session_id = task.session_id.clone().unwrap();
        let limits = (
            Duration::from_millis(250),
            Duration::from_millis(400),
            Duration::from_millis(250),
        );
        let err = TEST_TIMEOUTS
            .scope(limits, fake.execute_task(&task, None))
            .await
            .expect_err("silent pi RPC turn with open command must time out");
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );
        let events = fake.state.store.list_events(&session_id, 0).await.unwrap();
        let receipt = events
            .iter()
            .filter(|ev| ev.data["run_id"] == task.id)
            .filter_map(|ev| ev.data.get("command_receipt"))
            .filter(|r| r["command_id"] == "pi_cmd_timeout")
            .last()
            .expect("pi RPC timeout must flush command_receipt");
        assert_eq!(receipt["state"], json!("timed_out"));
        assert_eq!(receipt["termination_reason"], json!("timeout"));
    }
}
