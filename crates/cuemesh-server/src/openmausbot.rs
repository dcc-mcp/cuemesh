//! ACP facade over the local OpenMausBot Bot API. CueMesh session handles
//! are opaque and account-scoped. Only the Bot API can select a thread.
use super::*;
pub(super) use cuemesh_adapters::openmausbot::Error;
use cuemesh_adapters::openmausbot::{Answer, BotApi};
use cuemesh_manifest::Entrypoint;
use sha2::Digest;
use std::env;
use std::path::PathBuf;

pub(super) use cuemesh_manifest::{
    OPENMAUSBOT_ENDPOINT as ENDPOINT, OPENMAUSBOT_PROTOCOL as PROTOCOL,
};
const KEY: &str = "CUEMESH_OPENMAUSBOT_KEY";
pub(super) const SETUP: &str = "Configure CUEMESH_OPENMAUSBOT_URL with the local Bot API messages URL and CUEMESH_OPENMAUSBOT_KEY with its per-bot key";

pub(super) fn matches(entry: &Entrypoint) -> bool {
    entry.extra.get("protocol").and_then(Value::as_str) == Some(PROTOCOL)
}

pub(super) fn installed() -> bool {
    env::var_os("CUEMESH_OPENMAUSBOT_URL").is_some()
        || runtime_discovery::find_command("openmausbot").is_some()
        || desktop_installed()
}

fn desktop_installed() -> bool {
    #[cfg(windows)]
    return env::var_os("LOCALAPPDATA").is_some_and(|base| {
        PathBuf::from(base)
            .join("Programs/openmausbot/OpenMausBot.exe")
            .is_file()
    });
    #[cfg(target_os = "macos")]
    return PathBuf::from("/Applications/OpenMausBot.app").is_dir();
    #[cfg(not(any(windows, target_os = "macos")))]
    PathBuf::from("/opt/OpenMausBot/openmausbot").is_file()
}

fn url() -> String {
    env::var("CUEMESH_OPENMAUSBOT_URL").unwrap_or_default()
}

pub(super) fn configured(scope: &accounts::AccountScope) -> bool {
    model_api::resolve_env_secret(scope, KEY).is_some_and(|key| BotApi::configured(&url(), &key))
}

pub(super) async fn probe() -> Result<(), Error> {
    BotApi::new(&url(), env::var(KEY).unwrap_or_default())?
        .check()
        .await
}

type Thread = Arc<Mutex<Option<String>>>;

struct Probe {
    generation: u64,
    fingerprint: [u8; 32],
    result: Result<(), Error>,
}

#[derive(Default)]
pub(crate) struct Sessions {
    threads: Mutex<HashMap<AcpSessionKey, Thread>>,
    probe: Mutex<Option<Probe>>,
}

impl Sessions {
    pub(super) async fn close(&self, key: &AcpSessionKey) {
        self.threads.lock().await.remove(key);
    }
}

/// An isolated account may supply its own key or revoke it while the global
/// probe is cached. Never reuse a result across keys or discovery refreshes.
pub(super) async fn probe_account(
    scope: &accounts::AccountScope,
    generation: u64,
    limit: &tokio::sync::Semaphore,
) -> Result<(), Error> {
    let key = model_api::resolve_env_secret(scope, KEY).ok_or(Error::Configuration)?;
    let fingerprint: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let mut cache = scope.bot_sessions.probe.lock().await;
    if let Some(probe) = &*cache {
        if probe.generation == generation && probe.fingerprint == fingerprint {
            return probe.result;
        }
    }
    let client = BotApi::new(&url(), key)?;
    let _permit = limit.acquire().await.map_err(|_| Error::Transport)?;
    let result = client.check().await;
    *cache = Some(Probe {
        generation,
        fingerprint,
        result,
    });
    result
}

fn message(params: &Value) -> Result<String, ServerError> {
    let invalid = || {
        ServerError::InvalidRequest(
            "OpenMausBot requires a text prompt of at most 20,000 characters".into(),
        )
    };
    let text = match &params["prompt"] {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                if item["type"] != "text" {
                    return Err(invalid());
                }
                item["text"].as_str().ok_or_else(invalid)
            })
            .collect::<Result<Vec<_>, _>>()?
            .join("\n\n"),
        _ => return Err(invalid()),
    };
    if text.trim().is_empty() || text.encode_utf16().count() > 20_000 {
        return Err(invalid());
    }
    Ok(text)
}

pub(super) async fn request(
    state: &AppState,
    agent: &str,
    scope: Option<&str>,
    rpc: &Value,
    timeout_ms: Option<u64>,
    sink: Option<DeltaSink<'_>>,
) -> Result<Json<Value>, ServerError> {
    let params = &rpc["params"];
    let response = |result| Json(json!({"jsonrpc":"2.0", "id":rpc["id"], "result":result}));
    let method = rpc["method"].as_str().unwrap_or_default();
    let session = params["sessionId"].as_str().unwrap_or_default();
    let key = acp_session_key(agent, session, scope);
    if method == "session/close" {
        state.bot_sessions.close(&key).await;
        return Ok(response(Value::Null));
    }
    let secret = model_api::resolve_env_secret(&state.scope, KEY).unwrap_or_default();
    let client = BotApi::new(&url(), secret).map_err(|_| ServerError::Unavailable(SETUP.into()))?;
    match method {
        "initialize" => Ok(response(
            json!({"protocolVersion":1, "agentCapabilities":{}, "authMethods":[]}),
        )),
        "session/new" => {
            let id = Uuid::new_v4().simple().to_string();
            state
                .bot_sessions
                .threads
                .lock()
                .await
                .insert(acp_session_key(agent, &id, scope), Thread::default());
            Ok(response(json!({"sessionId":id})))
        }
        "session/prompt" => {
            let text = message(params)?;
            let thread = state
                .bot_sessions
                .threads
                .lock()
                .await
                .get(&key)
                .cloned()
                .ok_or_else(|| {
                    ServerError::InvalidRequest("OpenMausBot session is not connected".into())
                })?;
            let mut thread = thread.lock().await;
            if let Some(sink) = sink {
                sink.arm_dispatch().await?;
            }
            let limit = Duration::from_millis(timeout_ms.unwrap_or(300_000).min(300_000));
            let reply = timeout(limit, turn(&client, &text, &mut thread, sink))
                .await
                .map_err(|_| unconfirmed(sink))??;
            emit_prompt_delta(sink, &reply).await?;
            let mut payload = response(json!({"stopReason":"end_turn"}));
            payload["cuemeshText"] = json!(reply);
            Ok(payload)
        }
        _ => Err(ServerError::InvalidRequest(
            "Unsupported OpenMausBot ACP method".into(),
        )),
    }
}

fn unconfirmed(sink: Option<DeltaSink<'_>>) -> ServerError {
    match sink {
        Some(sink) => ServerError::ReconciliationRequired(sink.task.id.clone()),
        None => ServerError::BadGateway(
            "OpenMausBot reply could not be confirmed. Check the bot thread before resending."
                .into(),
        ),
    }
}

async fn turn(
    client: &BotApi,
    text: &str,
    thread: &mut Option<String>,
    sink: Option<DeltaSink<'_>>,
) -> Result<String, ServerError> {
    // Never repeat a POST after an ambiguous outcome. Only read the thread
    // returned for this turn, even while waiting on an in-app approval.
    let mut answer = client.send(text, thread.as_deref()).await;
    let mut notified = false;
    let mut accepted = false;
    loop {
        match answer {
            Ok(Answer::Complete { thread: id, reply }) => {
                *thread = Some(id);
                return Ok(reply);
            }
            Ok(Answer::Pending {
                thread: id,
                approval,
                delay,
            }) => {
                accepted = true;
                if approval && !notified {
                    if let Some(sink) = sink {
                        let ev = event(
                            sink.task.session_id.as_deref().unwrap_or_default(),
                            "openmausbot.needs_approval",
                            json!({"run_id":sink.task.id}),
                        );
                        if !sink.store.append_prompt_delta(sink.task, &ev).await? {
                            return Err(ServerError::InvalidRequest("run stopped".into()));
                        }
                    }
                    notified = true;
                }
                *thread = Some(id.clone());
                tokio::time::sleep(delay).await;
                answer = client.poll(&id).await;
            }
            Err(error) => {
                let message = match error {
                    Error::Unauthorized if !accepted => {
                        "OpenMausBot refused the Bot API key".to_owned()
                    }
                    Error::Rejected(status @ 400..=499) if !accepted => {
                        format!("OpenMausBot returned HTTP {status}")
                    }
                    _ => return Err(unconfirmed(sink)),
                };
                return Err(match sink {
                    Some(sink) => sink.provider_failure(PROTOCOL, &message).await,
                    None => ServerError::BadGateway(message),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bot_prompts_are_bounded_text_without_silent_attachment_loss() {
        let blocks =
            json!({"prompt":[{"type":"text","text":"first"},{"type":"text","text":"second"}]});
        assert_eq!(message(&blocks).unwrap(), "first\n\nsecond");
        for invalid in [
            json!({"prompt":"  "}),
            json!({"prompt":[{"type":"text","text":"caption"},{"type":"image","data":"data"}]}),
            json!({"prompt":"🤖".repeat(10_001)}),
        ] {
            assert!(message(&invalid).is_err());
        }
        assert!(message(&json!({"prompt":"🤖".repeat(10_000)})).is_ok());
    }
}
