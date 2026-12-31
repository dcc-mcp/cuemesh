//! Exercise real Live Call HTTP handlers, admission, execution and runtime
//! receipts. The external speech and HTTP model providers are local fixtures.
use super::dcc_target::{request, Transcripts};
use super::*;
use tokio::sync::oneshot;
use tokio::time::timeout;

const CALLS: &str = "/api/v1/live/sessions";
const LIMIT: Duration = Duration::from_secs(10);

async fn open(state: &AppState) -> (String, Arc<ActiveCall>) {
    let (status, initial) = request(
        state,
        "POST",
        CALLS,
        json!({"sdp":"v=0\r\n","voice":"coral","voiceModel":"speech-model"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    assert_eq!(initial["modelRevision"], 0);
    assert_eq!(initial["voiceModelVerified"], false);
    let id = initial["callId"].as_str().unwrap();
    let call = state.live_calls.calls.lock().await[id].clone();
    (format!("{CALLS}/{id}"), call)
}

async fn next_event(events: &mut broadcast::Receiver<LiveEvent>, name: &str) -> Value {
    timeout(LIMIT, async {
        loop {
            let event = events.recv().await.unwrap();
            if event.event == name {
                return event.data;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {name}"))
}

async fn say(state: &AppState, path: &str, id: &str, text: &str) -> Value {
    let (status, data) = request(
        state,
        "POST",
        &format!("{path}/utterances"),
        json!({"text":text,"utteranceId":id}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{data}");
    data
}

async fn claim(state: &AppState, run: &Value) -> TaskRecord {
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, run["runId"]);
    assert_eq!(
        task.context.as_ref().unwrap()["attrs"]["model_revision"],
        run["modelRevision"]
    );
    task
}

async fn fixture_state(
    dir: &std::path::Path,
    backend: Arc<dyn LiveCallBackend>,
    manifest: &str,
) -> AppState {
    std::fs::write(dir.join("team.cuemesh.yaml"), manifest).unwrap();
    let directory = Directory::new(ManifestSet::load(dir).unwrap());
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap();
    Arc::get_mut(&mut state.scope).unwrap().live_calls = LiveCallRegistry::with_backend(backend);
    state
}

struct Provider {
    requests: mpsc::UnboundedReceiver<(Value, oneshot::Sender<Value>)>,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Provider {
    async fn start(backend: Arc<dyn LiveCallBackend>) -> (Self, AppState) {
        let (tx, requests) = mpsc::unbounded_channel();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |Json(body): Json<Value>| {
                let tx = tx.clone();
                async move {
                    let (reply, rx) = oneshot::channel();
                    tx.send((body, reply)).unwrap();
                    Json(rx.await.unwrap())
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let worker = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = Self { requests, worker };
        let dir = tempfile::tempdir().unwrap();
        let state = fixture_state(
            dir.path(),
            backend,
            &format!(
                r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{ name: local }}
agents:
  - id: local-model
    type: model-api
    name: Local
    model: alpha
    entrypoints:
      model:
        protocol: chat
        base_url: http://{addr}/v1
        allow_private_base_url: true
        models: [alpha, beta, gamma-2]
        stream: false
    capabilities:
      sessions: supported
"#
            ),
        )
        .await;
        (provider, state)
    }

    async fn receive(&mut self) -> (Value, oneshot::Sender<Value>) {
        timeout(LIMIT, self.requests.recv())
            .await
            .expect("no provider request")
            .unwrap()
    }

    fn reply(tx: oneshot::Sender<Value>, model: Option<&str>, text: &str) {
        tx.send(json!({
            "model": model, "choices":[{"message":{"role":"assistant","content":text}}],
            "usage":{"prompt_tokens":12,"completion_tokens":4}
        }))
        .unwrap();
    }
}

#[tokio::test]
async fn native_codex_checks_catalog_and_thread_without_changing_saved_selection() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.cjs");
    let capture = dir.path().join("requests.jsonl");
    std::fs::write(&script, r#"
const fs = require("node:fs");
const send = message => console.log(JSON.stringify(message));
require("node:readline").createInterface({input:process.stdin}).on("line", line => {
    const {method, id, params} = JSON.parse(line);
    const result = body => send({id, result:body});
    const effort = params?.effort ?? params?.config?.model_reasoning_effort;
    fs.appendFileSync(process.argv[2], JSON.stringify({method, model:params?.model, effort}) + "\n");
    if (method === "initialize") result({userAgent:"local-fixture"});
    if (method === "model/list") {
        result({data:["alpha","beta","wrong","hidden"].map(model => ({
            model, displayName:model, isDefault:model === "alpha", hidden:model === "hidden",
            defaultReasoningEffort:"medium",
            supportedReasoningEfforts:model === "wrong" ? [] :
                (model === "alpha" ? ["medium","high"] : ["low","medium"]).map(reasoningEffort => ({reasoningEffort}))
        })), nextCursor:null});
    }
    if (method === "thread/start") {
        result({thread:{id:"t"}, model:params.model === "wrong" ? "alpha" : params.model,
            reasoningEffort:params.config?.model_reasoning_effort,
            sandbox:params.sandbox, approvalPolicy:params.approvalPolicy});
    }
    if (method === "turn/start") {
        result({turn:{id:"r"}});
        send({method:"item/agentMessage/delta", params:{threadId:"t",turnId:"r",delta:"done"}});
        send({method:"turn/completed", params:{threadId:"t",turn:{id:"r",status:"completed"}}});
    }
});
"#).unwrap();
    let state = fixture_state(
        dir.path(),
        StubBackend::ok("v=0\r\n").0,
        &format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: local}}
agents:
  - id: fixture-codex
    type: generic
    model: alpha
    entrypoints:
      acp:
        command: ["node", {script:?}, {capture:?}]
        automation_tools: false
        protocol: codex-app-server
"#,
        ),
    )
    .await;
    let (path, call) = open(&state).await;
    let mut events = call.events_tx.subscribe();
    let saved_key = format!("session:{}:codex", call.session_id);
    let saved = json!({"selection":{"model":"alpha","effort":"medium"}});
    state
        .store
        .merge_settings(&saved_key, 0, saved.clone())
        .await
        .unwrap();

    for (model, effort, expected) in [
        ("hidden", "medium", "unsupported_model"),
        ("beta", "ultra", "unsupported_effort"),
    ] {
        let (status, error) = request(
            &state,
            "PATCH",
            &path,
            json!({"model":model, "effort":effort}),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{error}");
        assert_eq!(error["code"], expected);
        assert_eq!(error["model"], "alpha");
        assert_eq!(error["modelRevision"], 0);
    }
    let (status, selected) = request(
        &state,
        "PATCH",
        &path,
        json!({"model":"alpha","effort":"high"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["modelRevision"], 0);
    assert_eq!(selected["effort"], "high");
    for model in ["beta", "wrong"] {
        let (status, patch) = request(&state, "PATCH", &path, json!({"model":model})).await;
        assert_eq!(status, StatusCode::OK, "{patch}");
        if model == "beta" {
            assert_eq!(patch["effort"], "low");
        } else {
            assert!(patch["effort"].is_null());
        }
        let turn = say(&state, &path, model, &format!("do work on {model}")).await;
        let task = claim(&state, &turn).await;
        // A native turn includes CLI startup and disposal of the previous
        // process, in addition to the HTTP fixture's in-process work.
        if timeout(
            Duration::from_secs(45),
            conversations::execute_task(&state, task),
        )
        .await
        .is_err()
        {
            let methods = std::fs::read_to_string(&capture).unwrap_or_default();
            let phases = state
                .store
                .list_events(&call.session_id, 0)
                .await
                .unwrap()
                .into_iter()
                .map(|ev| ev.event_type)
                .collect::<Vec<_>>();
            panic!("native {model} turn stalled at {phases:?} after {methods}");
        }
        let task = state
            .store
            .get_task(turn["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        if model == "beta" {
            assert_eq!(task.status, "completed", "{:?}", task.last_error);
            let receipt = next_event(&mut events, "live.run.model").await;
            assert_eq!(receipt["reportedModel"], "beta");
            assert_eq!(receipt["status"], "verified");
        } else {
            assert_eq!(task.status, "failed", "{:?}", task.last_error);
            assert!(task
                .last_error
                .as_deref()
                .unwrap()
                .contains("did not confirm"));
            let receipt = next_event(&mut events, "live.run.model").await;
            assert_eq!(receipt["status"], "rejected");
            assert_eq!(receipt["reportedModel"], "alpha");
            assert_eq!(receipt["model"], "wrong");
        }
    }
    state.live_calls.stop_all().await;
    state.codex_warm.close_all().await;
    let calls: Vec<Value> = std::fs::read_to_string(capture)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        calls.iter().filter(|m| m["method"] == "model/list").count(),
        1
    );
    let starts = calls
        .iter()
        .filter(|m| m["method"] == "thread/start")
        .collect::<Vec<_>>();
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[0]["effort"], "low");
    assert!(
        starts[1].get("effort").is_none(),
        "stale session effort leaked into the turn"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|m| m["method"] == "turn/start")
            .collect::<Vec<_>>(),
        vec![&json!({"method":"turn/start", "model":"beta", "effort":"low"})]
    );
    assert_eq!(state.store.settings(&saved_key).await.unwrap().1, saved);
}

#[tokio::test]
async fn a_switch_during_execution_pins_both_turns_and_preserves_history_and_audio() {
    let (inner, spoken, stopped) = StubBackend::ok("v=0\r\n");
    let (tx, rx) = mpsc::unbounded_channel();
    let (mut provider, state) = Provider::start(Arc::new(Transcripts {
        inner,
        input: Mutex::new(Some(rx)),
    }))
    .await;
    let (path, call) = open(&state).await;
    let (other_path, other) = open(&state).await;
    let mut events = call.events_tx.subscribe();
    let first = say(&state, &path, "one", "Remember the amber cube").await;
    assert_eq!(first["model"], "alpha");
    assert_eq!(first["modelRevision"], 0);

    let task = claim(&state, &first).await;
    let first_run = conversations::execute_task(&state, task);
    tokio::pin!(first_run);
    // Wait until the shipping model adapter actually sends the first HTTP
    // request. Hold its response until both the switch and queueing finish.
    let (wire, reply) = tokio::select! {
        _ = &mut first_run => panic!("run finished before reaching the model"),
        request = provider.receive() => request,
    };
    assert_eq!(wire["model"], "alpha");
    let (status, patch) = request(
        &state,
        "PATCH",
        &path,
        json!({"model":"beta","expectedModelRevision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patch}");
    assert_eq!(patch["model"], "beta");
    assert_eq!(patch["modelRevision"], 1);
    assert_eq!(
        next_event(&mut events, "live.options.updated").await["source"],
        "client"
    );

    let second = say(&state, &path, "two", "What color was it?").await;
    assert_eq!(second["model"], "beta");
    assert_eq!(second["modelRevision"], 1);
    // A later provider transcript must not rewrite either accepted task.
    tx.send("请把执行模型切换到 Gamma 2。".into()).unwrap();
    let selected = next_event(&mut events, "live.options.updated").await;
    assert_eq!(selected["source"], "voice");
    assert_eq!(selected["model"], "gamma-2");
    assert_eq!(selected["modelRevision"], 2);
    let feedback = next_event(&mut events, "live.control.feedback").await;
    assert_eq!(feedback["transport"], "client_managed");
    assert!(feedback["text"].as_str().unwrap().contains("gamma-2"));
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    Provider::reply(reply, Some("alpha"), "I remember the amber cube.");
    timeout(LIMIT, first_run).await.unwrap();
    let receipt = next_event(&mut events, "live.run.model").await;
    assert_eq!(receipt["runId"], first["runId"]);
    assert_eq!(receipt["modelRevision"], 0);
    assert_eq!(receipt["reportedModel"], "alpha");
    assert_eq!(receipt["status"], "verified");
    let (_, selected) = request(&state, "GET", &path, Value::Null).await;
    assert_eq!(selected["model"], "gamma-2");
    assert!(selected["lastModelReceipt"].is_null());

    let third = say(&state, &path, "three", "Describe the cube again").await;
    for (turn, model, revision) in [(&second, "beta", 1), (&third, "gamma-2", 2)] {
        let task = claim(&state, turn).await;
        assert_eq!(task.session_id.as_deref(), Some(call.session_id.as_str()));
        let run = conversations::execute_task(&state, task);
        let verify = async {
            let (wire, reply) = provider.receive().await;
            assert_eq!(wire["model"], model);
            let messages = wire["messages"].as_array().unwrap();
            assert!(messages
                .iter()
                .any(|m| m["role"] == "user" && m["content"] == "Remember the amber cube"));
            assert!(messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == "I remember the amber cube."));
            assert!(!wire.to_string().contains("切换到"));
            Provider::reply(reply, Some(model), "Amber.");
        };
        timeout(LIMIT, async {
            tokio::join!(run, verify);
        })
        .await
        .unwrap();
        let receipt = next_event(&mut events, "live.run.model").await;
        assert_eq!(receipt["runId"], turn["runId"]);
        assert_eq!(receipt["modelRevision"], revision);
        assert_eq!(receipt["reportedModel"], model);
        assert_eq!(receipt["status"], "verified");
        assert_eq!(
            state
                .store
                .get_task(turn["runId"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
    }
    // Roll the model change out of both replay windows.
    for _ in 0..260 {
        call.emit("live.transcript.delta", json!({"delta":"x"}))
            .await;
    }
    let (_, recovered) = request(&state, "GET", &path, json!({})).await;
    assert_eq!(recovered["model"], "gamma-2");
    assert_eq!(recovered["modelRevision"], 2);
    assert_eq!(recovered["lastModelReceipt"]["runId"], third["runId"]);
    assert_eq!(recovered["lastModelReceipt"]["status"], "verified");
    assert_eq!(recovered["voice"], "coral");
    assert_eq!(recovered["voiceModel"], "speech-model");
    assert_eq!(recovered["sessionId"], call.session_id);
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert!(spoken.lock().await.iter().all(|s| !s.contains("gamma-2")));
    assert_eq!(
        say(&state, &path, "two", "What color was it?").await,
        second
    );
    let (_, untouched) = request(&state, "GET", &other_path, json!({})).await;
    assert_eq!(untouched["model"], "alpha");
    assert_eq!(untouched["modelRevision"], 0);
    assert_ne!(other.session_id, call.session_id);
    assert_eq!(
        load_live_config(&state).await.unwrap(),
        LiveConfig::default()
    );
    assert_eq!(
        resolve_agent_default_model(&state, &call.agent_id)
            .await
            .as_deref(),
        Some("alpha")
    );
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn invalid_requests_do_not_fall_back_or_mutate_any_options() {
    let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
    let (_provider, state) = Provider::start(backend).await;
    let (path, call) = open(&state).await;
    let mut events = call.events_tx.subscribe();
    let (status, data) = request(
        &state,
        "PATCH",
        &path,
        json!({"model":"beta","effort":"medium","permissionMode":"read-only"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{data}");
    for (invalid, expected) in [
        (json!(""), "invalid_model"),
        (Value::Null, "invalid_model"),
        (json!(42), "invalid_model"),
        (json!("x".repeat(129)), "invalid_model"),
        (json!("alpha\n"), "invalid_model"),
        (json!("not-advertised"), "unsupported_model"),
        (json!("Beta"), "unsupported_model"),
    ] {
        let (status, err) = request(
            &state,
            "PATCH",
            &path,
            json!({
                "model":invalid,"effort":"high","permissionMode":"auto"
            }),
        )
        .await;
        assert!(status.is_client_error(), "{err}");
        assert_eq!(err["code"], expected);
        assert!(err["error"].as_str().unwrap().len() > 12);
        assert_eq!(err["model"], "beta");
        assert_eq!(err["modelRevision"], 1);
    }
    let utterances = format!("{path}/utterances");
    for input in [
        json!({"text":"switch model to unknown","utteranceId":"bad-command"}),
        json!({"text":"inspect it","model":"not-allowed","utteranceId":"bad-inline"}),
        json!({"text":"switch model to alpha","model":"beta","utteranceId":"conflict"}),
    ] {
        let (status, err) = request(&state, "POST", &utterances, input).await;
        assert!(status.is_client_error(), "{err}");
        assert_eq!(err["model"], "beta");
        assert_eq!(err["modelRevision"], 1);
    }
    let (_, current) = request(&state, "GET", &path, json!({})).await;
    assert_eq!(current["effort"], "medium");
    assert_eq!(current["permissionMode"], "read-only");
    assert_eq!(current["model"], "beta");
    assert_eq!(current["modelRevision"], 1);
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(spoken.lock().await.is_empty());
    assert!(call
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| e.event == "live.control.feedback"
            && e.data["text"]
                .as_str()
                .is_some_and(|s| s.contains("failed") && s.contains("beta"))));
    let mut updated = 0;
    while let Ok(event) = events.try_recv() {
        if event.event == "live.options.updated" {
            updated += 1;
        }
    }
    assert_eq!(updated, 1);
    // Failed requests release their reservation, so the user can correct the selection.
    let (status, admitted) = request(
        &state,
        "POST",
        &utterances,
        json!({
            "text":"inspect it","model":"alpha","utteranceId":"bad-inline","expectedModelRevision":1
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(admitted["model"], "alpha");
    assert_eq!(admitted["modelRevision"], 2);
    assert_eq!(
        next_event(&mut events, "live.options.updated").await["source"],
        "utterance"
    );
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn voice_controls_are_final_only_idempotent_and_independent_of_approval() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (path, call) = open(&state).await;
    let _pending = state
        .pending_run_approvals
        .register_test_approval_for_call("pending", "approval", Some(&call.session_id), None)
        .await;
    let text = "Please switch the execution model to GPT 5.4!";
    let (_, partial) = request(
        &state,
        "POST",
        &format!("{path}/utterances"),
        json!({
            "utteranceId":"model-one","text":text,"final":false
        }),
    )
    .await;
    assert_eq!(partial["buffered"], true);
    assert_eq!(call.execution.lock().await.revision, 0);
    let receipt = say(&state, &path, "model-one", text).await;
    assert_eq!(receipt["control"], "model");
    assert!(receipt.get("runId").is_none());
    assert_eq!(receipt["model"], "gpt-5.4");
    assert_eq!(receipt["modelRevision"], 1);
    let (_, repeated) = request(&state, "PATCH", &path, json!({"model":"gpt-5.4"})).await;
    assert_eq!(repeated["modelRevision"], 1);
    let (_, reset) = request(&state, "PATCH", &path, json!({"model":"default"})).await;
    assert_eq!(reset["model"], "gpt-5");
    assert_eq!(reset["modelRevision"], 2);
    assert_eq!(say(&state, &path, "model-one", text).await, receipt);
    let (status, err) = request(
        &state,
        "PATCH",
        &path,
        json!({
            "model":"gpt-5.4","expectedModelRevision":1
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(err["code"], "model_revision_conflict");
    assert_eq!(err["model"], "gpt-5");
    assert_eq!(err["modelRevision"], 2);
    let fresh = say(&state, &path, "model-again", text).await;
    assert_eq!(fresh["model"], "gpt-5.4");
    assert_eq!(fresh["modelRevision"], 3);
    assert_eq!(say(&state, &path, "echo", text).await, fresh);
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert_eq!(
        state
            .pending_run_approvals
            .peek_for_call(&call.session_id, None)
            .await
            .unwrap()
            .approval_id,
        "approval"
    );
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn only_owners_may_change_the_model_on_any_route() {
    let (inner, _, _) = StubBackend::ok("v=0\r\n");
    let (_tx, rx) = mpsc::unbounded_channel();
    let state = test_state(Arc::new(Transcripts {
        inner,
        input: Mutex::new(Some(rx)),
    }))
    .await;
    let mut viewer = cuemesh_core::platform::Principal::local_owner();
    viewer.roles.clear();
    let scope = || accounts::ScopedState(state.clone());
    let principal = || axum::Extension(viewer.clone());
    let input = serde_json::from_value(json!({"sdp":"v=0\r\n"})).unwrap();
    let Json(body) = create_session(scope(), principal(), Json(input))
        .await
        .unwrap();
    let id = body["callId"].as_str().unwrap();
    let call = state.live_calls.calls.lock().await[id].clone();
    let mut events = call.events_tx.subscribe();
    let patch = Json(serde_json::from_value(json!({"model":"gpt-5.4"})).unwrap());
    let error = patch_session(scope(), principal(), Path(id.to_owned()), patch)
        .await
        .unwrap_err();
    assert_eq!(error.status(), StatusCode::FORBIDDEN);
    assert!(error.payload()["model"].is_null() || error.payload()["model"] == "gpt-5");
    assert!(error.payload()["modelRevision"].is_null() || error.payload()["modelRevision"] == 0);
    let audio = serde_json::from_value(json!({"voiceModel":"another"})).unwrap();
    let denied = patch_session(scope(), principal(), Path(id.to_owned()), Json(audio))
        .await
        .unwrap_err();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    for value in [
        json!({"text":"switch model to gpt-5.4","utteranceId":"voice"}),
        json!({"text":"read the mesh","model":"gpt-5.4","utteranceId":"inline"}),
    ] {
        let error = post_utterance(
            scope(),
            principal(),
            Path(id.to_owned()),
            Json(serde_json::from_value(value).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), "forbidden");
        assert!(error.payload()["model"].is_null() || error.payload()["model"] == "gpt-5");
        assert!(
            error.payload()["modelRevision"].is_null() || error.payload()["modelRevision"] == 0
        );
    }
    while events.try_recv().is_ok() {}
    assert_eq!(call.execution.lock().await.revision, 0);
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn a_missing_or_different_runtime_receipt_never_confirms_the_requested_model() {
    let (mut provider, state) = Provider::start(StubBackend::ok("v=0\r\n").0).await;
    let (path, call) = open(&state).await;
    let mut events = call.events_tx.subscribe();
    let update = say(&state, &path, "select", "switch model to beta").await;
    assert_eq!(update["modelRevision"], 1);
    for (actual, status) in [(Some("alpha"), "mismatch"), (None, "unverified")] {
        let turn = say(&state, &path, status, &format!("Test {status}")).await;
        let task = claim(&state, &turn).await;
        let run = conversations::execute_task(&state, task);
        let verify = async {
            let (wire, reply) = provider.receive().await;
            assert_eq!(wire["model"], "beta");
            Provider::reply(reply, actual, "Provider reply.");
        };
        timeout(LIMIT, async {
            tokio::join!(run, verify);
        })
        .await
        .unwrap();
        let receipt = next_event(&mut events, "live.run.model").await;
        assert_eq!(receipt["status"], status);
        assert_eq!(receipt["model"], "beta");
        assert_eq!(receipt["reportedModel"], json!(actual));
        assert_eq!(receipt["modelRevision"], 1);
        assert_eq!(receipt["runId"], turn["runId"]);
    }
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn concurrent_client_requests_are_fenced_and_replay_the_winning_revision() {
    let state = test_state(StubBackend::ok("v=0\r\n").0).await;
    let (path, call) = open(&state).await;
    let patch = |model: &'static str| {
        request(
            &state,
            "PATCH",
            &path,
            json!({
                "model":model,"expectedModelRevision":0
            }),
        )
    };
    let (a, b) = tokio::join!(patch("gpt-5.4"), patch("provider-a/reasoning-1"));
    let (winner, stale) = if a.0 == StatusCode::OK {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(winner.0, StatusCode::OK);
    assert_eq!(stale.0, StatusCode::CONFLICT);
    assert_eq!(winner.1["model"], stale.1["model"]);
    assert_eq!(stale.1["modelRevision"], 1);
    let (_, list) = request(&state, "GET", CALLS, json!({})).await;
    assert_eq!(list["sessions"][0]["model"], winner.1["model"]);
    assert_eq!(list["sessions"][0]["modelRevision"], 1);

    let response = router(state.clone())
        .oneshot(
            Request::builder()
                .uri(format!("{path}/events?after=1"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        request(&state, "DELETE", &path, json!({})).await.0,
        StatusCode::OK
    );
    let data = timeout(LIMIT, axum::body::to_bytes(response.into_body(), 65536))
        .await
        .unwrap()
        .unwrap();
    let sse = std::str::from_utf8(&data).unwrap();
    let updates = sse
        .lines()
        .filter(|l| l.starts_with("event: live.options.updated"))
        .count();
    assert_eq!(updates, 1, "{sse}");
    let event: Value =
        serde_json::from_str(sse.lines().find_map(|l| l.strip_prefix("data: ")).unwrap()).unwrap();
    assert_eq!(event["callId"], call.call_id);
    assert_eq!(event["model"], winner.1["model"]);
    assert_eq!(event["modelRevision"], 1);

    // Starting a new call on the same conversation resets only the live selection.
    let (_, reopened) = request(
        &state,
        "POST",
        CALLS,
        json!({
            "sessionId":call.session_id,"sdp":"v=0\r\n"
        }),
    )
    .await;
    assert_ne!(reopened["callId"], call.call_id);
    assert_eq!(reopened["sessionId"], call.session_id);
    assert_eq!(reopened["model"], "gpt-5");
    assert_eq!(reopened["modelRevision"], 0);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn session_only_agents_reject_overrides_and_keep_the_live_session_usable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = fixture_state(
        dir.path(),
        backend,
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: local}
agents:
  - id: managed
    type: generic
    entrypoints:
      acp:
        command: [echo]
"#,
    )
    .await;
    let defaults = json!({"execution_model":"unrelated","execution_effort":"high"});
    let (status, _) = request(&state, "PATCH", "/api/v1/live/config", defaults.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let (path, call) = open(&state).await;
    let (_, snapshot) = request(&state, "GET", &path, Value::Null).await;
    assert!(snapshot["model"].is_null());
    assert!(snapshot["effort"].is_null());
    let (_, saved) = request(&state, "GET", "/api/v1/live/config", Value::Null).await;
    assert_eq!(saved["execution_model"], defaults["execution_model"]);
    assert_eq!(saved["execution_effort"], defaults["execution_effort"]);
    for (method, route, input) in [
        ("PATCH", path.clone(), json!({"model":"other"})),
        (
            "POST",
            format!("{path}/utterances"),
            json!({"utteranceId":"switch","text":"switch model to other"}),
        ),
        (
            "POST",
            CALLS.into(),
            json!({"sdp":"v=0\r\n","sessionId":call.session_id,"replaceExisting":true,"model":"other"}),
        ),
    ] {
        let (status, err) = request(&state, method, &route, input).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{err}");
        assert_eq!(err["code"], "unsupported_model");
        assert!(err["model"].is_null());
        assert_eq!(err["modelRevision"], 0);
    }
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    let reply = say(&state, &path, "regular", "inspect the scene").await;
    assert!(reply["runId"].is_string());
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn a_saved_model_from_another_runtime_cannot_override_or_block_the_call() {
    let state = test_state(StubBackend::ok("v=0\r\n").0).await;
    let (status, _) = request(
        &state,
        "PATCH",
        "/api/v1/live/config",
        json!({"execution_model":"other-engine","execution_effort":"ultra"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (path, call) = open(&state).await;
    let (_, current) = request(&state, "GET", &path, Value::Null).await;
    assert_eq!(current["model"], "gpt-5");
    assert!(current["effort"].is_null());
    let (status, direct) = request(
        &state,
        "POST",
        CALLS,
        json!({"sdp":"v=0\r\n","model":"gpt-5.4"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{direct}");
    assert_eq!(direct["model"], "gpt-5.4");
    assert!(direct["effort"].is_null());
    for (model, effort, code) in [
        ("other-engine", "low", "unsupported_model"),
        ("gpt-5\n", "low", "invalid_model"),
        ("gpt-5", "bad-level", "invalid_effort"),
    ] {
        let (status, rejected) = request(
            &state,
            "POST",
            CALLS,
            json!({
                "sdp":"v=0\r\n","sessionId":call.session_id,"replaceExisting":true,
                "model":model,"effort":effort
            }),
        )
        .await;
        assert!(status.is_client_error(), "{rejected}");
        assert_eq!(rejected["code"], code);
    }
    assert!(!call.closed.load(std::sync::atomic::Ordering::SeqCst));
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn audio_patch_requires_reconnect_without_mutating_or_replaying_the_call() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend.clone()).await;
    let (path, call) = open(&state).await;
    let (_, before) = request(&state, "GET", &path, Value::Null).await;
    assert_eq!(before["voiceModel"], "speech-model");
    assert_eq!(before["voiceModelVerified"], false);
    let mut events = call.events_tx.subscribe();
    for change in [
        json!({"voiceModel":"different"}),
        json!({"voice_model":null}),
        json!({"voice":"coral"}),
        json!({"voiceModel":"speech-model","model":"gpt-5.4","effort":"high"}),
        json!({"voiceModel":false,"liveVideo":{"action":"stop"}}),
    ] {
        let (status, error) = request(&state, "PATCH", &path, change).await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        assert_eq!(error["code"], "voice_model_requires_reconnect");
        assert_eq!(error["model"], before["model"]);
        assert_eq!(error["modelRevision"], before["modelRevision"]);
    }
    let (_, after) = request(&state, "GET", &path, Value::Null).await;
    for key in [
        "voice",
        "voiceModel",
        "model",
        "effort",
        "modelRevision",
        "lastSeq",
    ] {
        assert_eq!(before[key], after[key], "{key}");
    }
    assert!(events.try_recv().is_err());
    assert_eq!(backend.prompts.lock().await.len(), 1);
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    let (status, changed) = request(
        &state,
        "PATCH",
        &path,
        json!({"model":"gpt-5.4","expectedModelRevision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(changed["modelRevision"], 1);
    assert!(changed.get("lastModelReceipt").is_none());
    let (_, selected) = request(&state, "GET", &path, Value::Null).await;
    assert!(selected["lastModelReceipt"].is_null());
    assert_eq!(selected["voiceModel"], "speech-model");
    let (status, _) = request(&state, "DELETE", &path, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = request(&state, "PATCH", &path, json!({"voiceModel":"other"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_runtime_disabled_after_dial_cannot_change_models() {
    let dir = tempfile::tempdir().unwrap();
    let policy = dir.path().join("policy.yaml");
    std::fs::write(&policy, "{}").unwrap();
    let state = test_state(StubBackend::ok("v=0\r\n").0)
        .await
        .with_resource_policy(policy.clone())
        .unwrap();
    let (path, call) = open(&state).await;
    std::fs::write(&policy, "runtimes:\n  voxy: disabled\n").unwrap();
    for (method, url, body) in [
        ("PATCH", path.clone(), json!({"model":"gpt-5.4"})),
        (
            "POST",
            format!("{path}/utterances"),
            json!({"text":"switch model to gpt-5.4","utteranceId":"after-disable"}),
        ),
    ] {
        let (status, error) = request(&state, method, &url, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    }
    assert_eq!(call.execution.lock().await.revision, 0);
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn interrupted_work_is_not_resubmitted_or_relabelled_by_a_switch() {
    let state = test_state(StubBackend::ok("v=0\r\n").0).await;
    let (path, _) = open(&state).await;
    let first = say(&state, &path, "one", "inspect the scene").await;
    let (status, stop) = request(&state, "POST", &format!("{path}/interrupt"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{stop}");
    assert_eq!(stop["interrupted"], true);
    assert_eq!(stop["runId"], first["runId"]);
    let (status, updated) = request(&state, "PATCH", &path, json!({"model":"gpt-5.4"})).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["modelRevision"], 1);
    let repeated = say(&state, &path, "one", "inspect the scene").await;
    assert_eq!(repeated["runId"], first["runId"]);
    assert_eq!(repeated["modelRevision"], 0);
    assert_eq!(repeated["model"], "gpt-5");
    let tasks = state.store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].status, "cancelled");
    let (_, current) = request(&state, "GET", &path, Value::Null).await;
    assert_eq!(current["model"], "gpt-5.4");
    assert!(current["lastModelReceipt"].is_null());
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn failed_admission_and_revocation_leave_the_call_at_its_previous_revision() {
    let state = test_state(StubBackend::ok("v=0\r\n").0).await;
    let (path, call) = open(&state).await;

    // This model is valid, but the prompt fails the ordinary admission gate.
    let (status, _) = request(
        &state,
        "POST",
        &format!("{path}/utterances"),
        json!({
            "text":"x".repeat(256 * 1024 + 1), "utteranceId":"oversize", "model":"gpt-5.4",
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, grant) = request(
        &state,
        "POST",
        &format!("/api/v1/sessions/{}/policy/revoke", call.session_id),
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{grant}");

    for (method, url, payload) in [
        ("PATCH", path.clone(), json!({"model":"gpt-5.4"})),
        (
            "POST",
            format!("{path}/utterances"),
            json!({"utteranceId":"switch", "text":"change model to gpt-5.4"}),
        ),
    ] {
        let (status, err) = request(&state, method, &url, payload).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{err}");
        assert_eq!(err["code"], "forbidden");
        assert_eq!(err["model"], "gpt-5");
        assert_eq!(err["modelRevision"], 0);
    }
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(!call
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|ev| ev.event == "live.options.updated"));
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn an_existing_codex_selection_is_visible_without_an_agent_default() {
    let state = test_state(StubBackend::ok("v=0\r\n").0).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap();
    state
        .store
        .merge_settings("agent:voxy", 0, json!({"model":""}))
        .await
        .unwrap();
    let key = format!("session:{}:codex", session.id);
    let saved = json!({"selection":{"model":"gpt-5.4","effort":"medium"}});
    state
        .store
        .merge_settings(&key, 0, saved.clone())
        .await
        .unwrap();
    let (status, created) = request(
        &state,
        "POST",
        CALLS,
        json!({
            "sdp":"v=0\r\n", "sessionId":session.id
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["model"], "gpt-5.4");
    assert_eq!(created["modelRevision"], 0);
    let path = format!("{CALLS}/{}", created["callId"].as_str().unwrap());
    let (status, changed) = request(&state, "PATCH", &path, json!({"model":"gpt-5"})).await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(changed["modelRevision"], 1);
    state.live_calls.stop_all().await;
    assert_eq!(state.store.settings(&key).await.unwrap().1, saved);
}

#[test]
fn voice_commands_do_not_match_negation_or_ordinary_scene_tasks() {
    for text in [
        "Do not switch model to beta",
        "How can I switch model to beta?",
        "Switch the camera to 24mm",
        "Tell me about this 3D model",
        "不要切换模型到 beta",
        "解释一下切换模型到 beta 的意思",
        "把模型移动到原点",
        "切换到 Blender",
        "切到相机",
        "切到下一个模型",
        "切到线框模型",
    ] {
        assert_eq!(execution::voice_model(text), None, "{text}");
    }
    assert_eq!(
        execution::voice_model("把模型切换到星云 4 Flash"),
        Some("星云 4 Flash")
    );
    assert_eq!(
        execution::voice_model("把模型切到 Alpha 4 Flash"),
        Some("Alpha 4 Flash")
    );
}

#[test]
fn custom_codex_catalog_matching_and_live_effort_selection() {
    let dir = tempfile::tempdir().unwrap();
    let codex_dir = dir.path().join(".codex");
    std::fs::create_dir_all(&codex_dir).unwrap();
    // TOML unicode escape + unrelated [profiles.other] table must be parsed accurately.
    std::fs::write(
        codex_dir.join("config.toml"),
        "model_catalog_json = \"custom\\u002Dmodels.json\"\n\n[profiles.other]\nmodel_catalog_json = \"wrong.json\"\n",
    )
    .unwrap();
    std::fs::write(
        codex_dir.join("custom-models.json"),
        serde_json::to_string(&json!({
            "models": [
                {
                    "slug": "hidden-first",
                    "display_name": "Hidden",
                    "visibility": "hide"
                },
                {
                    "slug": "gpt-5",
                    "display_name": "GPT-5",
                    "default_reasoning_level": "medium",
                    "supported_reasoning_levels": [{"effort": "low"}, {"effort": "medium"}, {"effort": "high"}],
                    "visibility": "list"
                },
                {
                    "slug": "acme/alpha-4-flash",
                    "display_name": "Alpha 4 Flash · Custom",
                    "default_reasoning_level": "ultra",
                    "supported_reasoning_levels": [{"effort": "none"}, {"effort": "high"}, {"effort": "ultra"}, {"effort": "persistent"}],
                    "visibility": "list"
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let path = codex_app_server::configured_codex_model_catalog_path(&codex_dir).unwrap();
    assert_eq!(path, codex_dir.join("custom-models.json"));
    let models = codex_app_server::parse_codex_models_file(&path);
    assert_eq!(models.len(), 2);
    // First retained visible model is marked default even when a hidden model precedes it.
    assert!(models[0].is_default);
    assert!(!models[1].is_default);
    // Exact slug, exact display name, spoken mixed-script suffix, and post-slash slug all resolve cleanly.
    assert_eq!(
        execution::match_codex_model("acme/alpha-4-flash", false, &models).as_deref(),
        Some("acme/alpha-4-flash")
    );
    assert_eq!(
        execution::match_codex_model("Alpha 4 Flash · Custom", false, &models).as_deref(),
        Some("acme/alpha-4-flash")
    );
    assert_eq!(
        execution::match_codex_model("星云 4 Flash", true, &models).as_deref(),
        Some("acme/alpha-4-flash")
    );
    assert_eq!(
        execution::match_codex_model("Alpha 4 Flash", true, &models).as_deref(),
        Some("acme/alpha-4-flash")
    );
    // Numeric token boundary: "4 Flash" must never match "alpha-14-flash".
    let version14_path = codex_dir.join("v14-models.json");
    std::fs::write(
        &version14_path,
        serde_json::to_string(&json!({
            "models": [
                {"slug": "acme/alpha-14-flash", "display_name": "Alpha 14 Flash · Custom", "visibility": "list"}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let v14_models = codex_app_server::parse_codex_models_file(&version14_path);
    assert_eq!(
        execution::match_codex_model("星云 4 Flash", true, &v14_models),
        None
    );
    // Ambiguous suffix across multiple models must never guess.
    let ambiguous_path = codex_dir.join("ambiguous-models.json");
    std::fs::write(
        &ambiguous_path,
        serde_json::to_string(&json!({
            "models": [
                {"slug": "acme/alpha-4-flash", "display_name": "Alpha 4 Flash · Custom", "visibility": "list"},
                {"slug": "acme/beta-4-flash", "display_name": "Beta 4 Flash · Custom", "visibility": "list"}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let ambiguous_models = codex_app_server::parse_codex_models_file(&ambiguous_path);
    assert_eq!(
        execution::match_codex_model("星云 4 Flash", true, &ambiguous_models),
        None
    );
    // Model advertising none/high/ultra/persistent selects fast `none` for live calls instead of `ultra`.
    let flash = models
        .iter()
        .find(|m| m.model == "acme/alpha-4-flash")
        .unwrap();
    assert_eq!(flash.preferred_live_effort().as_deref(), Some("none"));
    assert!(flash.supports("persistent"));
    assert_eq!(
        super::normalize_optional_effort(Some("persistent")).as_deref(),
        Some("persistent")
    );
    // Language-agnostic server ASR noise filter drops breath fillers, annotations,
    // and stock hallucinations while preserving valid speech in ANY writing system.
    assert_eq!(
        super::is_ignorable_asr_noise("[BLANK_AUDIO]"),
        Some("audio_annotation")
    );
    assert_eq!(
        super::is_ignorable_asr_noise("Thank you for watching."),
        Some("silence_hallucination")
    );
    assert_eq!(super::is_ignorable_asr_noise("嗯"), Some("breath_filler"));
    assert_eq!(super::is_ignorable_asr_noise("查一下深圳天气"), None);
    assert_eq!(super::is_ignorable_asr_noise("Покажи сцену"), None);
    assert_eq!(super::is_ignorable_asr_noise("اعرض المشهد"), None);
    assert_eq!(super::is_ignorable_asr_noise("แสดงฉาก"), None);
}
