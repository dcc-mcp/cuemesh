use crate::conversations::validate_context;
use serde_json::{json, Value};

mod compatibility;
mod history;

const A: &str = "142aeb98-1111-4111-8111-111111111111";
const B: &str = "77b32801-2222-4222-8222-222222222222";
const PID: u32 = 421;

fn panel() -> Value {
    json!({
        "kind":"dcc", "app":"maya", "host":"Maya A", "origin_source":"maya",
        "attrs":{"instance_id":A,"gateway_session":A,"dcc_lock":A,"pid":PID,"target_online":true}
    })
}

#[test]
fn contradictory_or_incomplete_panel_targets_are_never_routable() {
    let original = panel();
    validate_context(Some(&original)).unwrap();
    for (key, bad) in [
        ("instance_id", json!(B)),
        ("gateway_session", json!(B)),
        ("dcc_lock", json!(B)),
        ("target_online", json!(false)),
        ("pid", json!(0)),
        ("pid", json!("421")),
        ("pid", json!(true)),
        ("host_pid", json!(999)),
        ("dcc_refs", json!(["Maya A", "Maya B"])),
        ("dcc_refs", json!([B])),
        ("dcc_refs", json!([{"id":B}])),
    ] {
        let mut ctx = original.clone();
        ctx["attrs"][key] = bad;
        assert!(validate_context(Some(&ctx)).is_err(), "{key}");
    }
    for key in [
        "instance_id",
        "gateway_session",
        "dcc_lock",
        "target_online",
        "pid",
    ] {
        let mut ctx = original.clone();
        ctx["attrs"].as_object_mut().unwrap().remove(key);
        assert!(validate_context(Some(&ctx)).is_err(), "missing {key}");
    }
    for key in ["app", "origin_source", "kind"] {
        let mut ctx = original.clone();
        ctx[key] = json!(if key == "kind" { "shell" } else { "blender" });
        assert!(validate_context(Some(&ctx)).is_err(), "{key}");
    }
    for id in [
        "142aeb98",
        "00000000-0000-0000-0000-000000000000",
        "foreground",
    ] {
        let mut ctx = original.clone();
        for key in ["instance_id", "gateway_session", "dcc_lock"] {
            ctx["attrs"][key] = json!(id);
        }
        assert!(validate_context(Some(&ctx)).is_err());
    }
    let mut with_refs = original;
    with_refs["attrs"]["dcc_refs"] = json!(["Maya A"]);
    with_refs["attrs"]["strict_dcc_routing"] = json!(true);
    validate_context(Some(&with_refs)).unwrap();
    validate_context(Some(
        &json!({"kind":"other","app":"desktop","origin_source":"desktop","attrs":{}}),
    ))
    .unwrap();
    validate_context(Some(
        &json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"legacy"}}),
    ))
    .unwrap();
}

use super::Binding;
use crate::{
    deployment, new_session, router, session_runtime, studio_mcp, timestamp_after_seconds, AppState,
};
use axum::{
    body::{to_bytes, Body},
    extract::State,
    http::{Request, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cuemesh_core::{Directory, TaskRecord};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

#[derive(Default)]
struct Registry {
    app: Option<&'static str>,
    output: Option<Value>,
    catalogs: Vec<Value>,
    b_active: bool,
    replacement: bool,
    offline: bool,
    wrapped_error: bool,
    conflicting_pid: bool,
    no_meta: bool,
    swap_after_call: bool,
    bad_receipt: bool,
    calls: Vec<Value>,
}
type Shared = Arc<Mutex<Registry>>;

async fn instances(State(registry): State<Shared>) -> Json<Value> {
    let data = registry.lock().unwrap();
    let row = |id: &str, pid: u32, launch: &str| {
        json!({
            "instance_id":id, "instance_short":&id[..8], "dcc_type":data.app.unwrap_or("maya"),
            "display_id":"same-label","host":"127.0.0.1", "stale":false, "status":"available",
            "pid":pid + 500, "host_pid":pid, "lifecycle":{"host_pid":pid}, "launch_id":launch
        })
    };
    let mut rows = vec![
        row(A, PID, if data.replacement { "new" } else { "original" }),
        row(B, PID + 1, "b"),
    ];
    if data.offline {
        rows[0]["stale"] = json!(true);
    }
    if data.b_active {
        rows.reverse();
    }
    Json(json!({"instances":rows,"active":rows[0]["instance_id"]}))
}

async fn dispatch(State(registry): State<Shared>, Json(body): Json<Value>) -> Json<Value> {
    let mut data = registry.lock().unwrap();
    let selected = body["tool_slug"]
        .as_str()
        .and_then(|slug| slug.split('.').nth(1));
    let actual = match selected {
        Some(A) => A,
        Some(B) => B,
        _ if data.b_active => B,
        _ => A,
    };
    data.calls.push(body.clone());
    if data.swap_after_call {
        data.replacement = true;
    }
    let id = if data.bad_receipt { B } else { actual };
    // Core projects instance identity under _meta.dcc, without a required host_pid.
    let mut result = json!({"success":true,"request_id":format!("actual-{}",data.calls.len()),
            "_meta":{"dcc":{"instance_id":id,"instance_short":&id[..8],"dcc_type":data.app.unwrap_or("maya")}},
        "output":{"success":true,"context":{"objects":[{"name":actual}]}}
    });
    if let Some(output) = &data.output {
        result["output"] = output.clone();
        result["output"]["success"] = json!(true);
    }
    if data.wrapped_error {
        result["output"]["result"] = json!({"isError":true});
    }
    if data.conflicting_pid {
        result["output"]["_meta"] = json!({"dcc":{"host_pid":PID+1}});
    }
    if data.no_meta {
        result.as_object_mut().unwrap().remove("_meta");
    }
    Json(result)
}

struct Fixture {
    state: AppState,
    registry: Shared,
    gateway: tokio::task::JoinHandle<()>,
    _root: tempfile::TempDir,
    session: String,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.gateway.abort();
    }
}

impl Fixture {
    async fn new(protocol: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let manifest = json!({"apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"fixture"},
            "catalogs":{"mcpServers":[{"id":"dcc-mcp-gateway","transport":"streamable-http",
                "endpoint":format!("{url}/mcp")}]},
            "agents":[{"id":"worker","type":"generic","entrypoints":{"acp":{
                "command":["never-start-an-agent"], "protocol":protocol, "cwd":root.path()
            }},"mcpServers":{"items":[{"ref":"dcc-mcp-gateway","enabled":true}]},
            "capabilities":{"sessions":"supported","acp":"supported"}}]});
        std::fs::write(root.path().join("team.cuemesh.yaml"), manifest.to_string()).unwrap();
        let registry = Shared::default();
        let app = Router::new()
            .route("/v1/instances", get(instances))
            .route("/v1/list_skills", post(compatibility::skills))
            .route("/v1/call", post(dispatch))
            .with_state(registry.clone());
        let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let session = new_session("worker");
        store.upsert_session(&session).await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(root.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(root.path().to_owned())
        .with_personal_directory(root.path().join("personal"))
        .with_runtimes_directory(root.path().join("runtimes"))
        .with_accounts_directory(root.path().join("accounts"))
        .with_artifact_directory(root.path().join("artifacts"))
        .with_dcc_mcp_url(url)
        .unwrap();
        Self {
            state,
            registry,
            gateway,
            _root: root,
            session: session.id,
        }
    }

    async fn submit(&self, personal: bool, body: Value) -> (StatusCode, Value) {
        let path = if personal {
            "/api/v1/personal/worker/runs".into()
        } else {
            format!("/api/v1/sessions/{}/runs", self.session)
        };
        let response = router(self.state.clone())
            .oneshot(
                Request::post(path)
                    .header("content-type", "application/json")
                    .header("idempotency-key", "panel-key")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let raw = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&raw).unwrap())
    }

    async fn claim(&self, personal: bool) -> TaskRecord {
        self.claim_body(personal, submission()).await
    }

    async fn claim_body(&self, personal: bool, body: Value) -> TaskRecord {
        let (status, run) = self.submit(personal, body).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{run}");
        assert_eq!(run["context"]["attrs"]["instance_id"], A);
        assert!(run["context"].get("dcc_registration").is_none());
        let task = self
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run["id"], task.id);
        let lane = session_runtime::key(task.session_id.as_ref().unwrap(), &task);
        self.state
            .runtime_sessions
            .bind_task(&lane, &task, None)
            .await;
        task
    }
}

fn submission() -> Value {
    json!({"content":format!("Read my scene. Historical reference to {B} is not a selection."),
        "context":panel(),"source":"maya","dcc_lock":A})
}

async fn call(connection: &studio_mcp::Connection, name: &str, args: Value) -> Value {
    let config: Value = serde_json::from_str(&connection.config()).unwrap();
    let url = config["mcpServers"]["dcc"]["url"].as_str().unwrap();
    let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":name,"arguments":args}});
    let reply: Value = reqwest::Client::new()
        .post(url)
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    reply["result"].clone()
}

fn action(id: &str) -> Value {
    json!({"tool_slug":format!("maya.{id}.maya_scene__list_objects"),"arguments":{"object_type":"mesh"}})
}

#[tokio::test]
async fn both_routes_keep_a_for_every_call_when_b_becomes_foreground() {
    for personal in [false, true] {
        let f = Fixture::new("claude-cli").await;
        let task = f.claim(personal).await;
        f.registry.lock().unwrap().b_active = true;
        let state = deployment::for_attempt(&f.state, &task).await.unwrap();
        let connection = studio_mcp::Connection::open(&state, Some(&task))
            .await
            .unwrap()
            .unwrap();
        for (name, args) in [
            ("inspect_instance", json!({})),
            ("list_scene_objects", json!({})),
            ("call_tool", action(A)),
            (
                "call",
                json!({"calls":[action(A),{"tool_slug":"maya_scene__get_session_info"}]}),
            ),
            ("call_tools", json!({"calls":[action(A),action(A)]})),
        ] {
            let result = call(&connection, name, args).await;
            assert_eq!(result["isError"], false, "{result}");
        }
        let calls = &f.registry.lock().unwrap().calls;
        assert_eq!(calls.len(), 7);
        assert!(calls.iter().all(|item| item["tool_slug"]
            .as_str()
            .unwrap()
            .starts_with(&format!("maya.{A}."))));
    }
}

#[tokio::test]
async fn conflicting_personal_lock_and_legacy_shell_are_rejected_before_enqueue() {
    let f = Fixture::new("claude-cli").await;
    let mut body = submission();
    body["dcc_lock"] = json!(B);
    assert!(f.submit(true, body).await.0.is_client_error());
    let mut body = submission();
    body["context"]["attrs"]["dcc_lock"] = json!(B);
    assert!(f.submit(true, body).await.0.is_client_error());
    let mut body = submission();
    body["context"]["attrs"]
        .as_object_mut()
        .unwrap()
        .remove("dcc_lock");
    assert!(f.submit(false, body).await.0.is_client_error());
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    let shell = Fixture::new("stdio").await;
    assert!(shell.submit(false, submission()).await.0.is_client_error());
    let plain = json!({"content":"ordinary","context":{"kind":"other","app":"desktop","attrs":{}}});
    assert_eq!(shell.submit(false, plain).await.0, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn mixed_batches_and_redirects_make_zero_calls_even_when_the_first_member_is_valid() {
    let f = Fixture::new("codex-app-server").await;
    let task = f.claim(false).await;
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let connection = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    for bad in [
        action(B),
        action(&A[..8]),
        action("active"),
        action("foreground"),
        json!({"tool_slug":format!("blender.{A}.blender_scene__list_objects")}),
        json!({"tool_slug":"maya_scene__list_objects","instance_id":B}),
        json!({"tool_slug":"maya_scene__list_objects","arguments":{"target":{"instance_id":B}}}),
        json!({"tool_slug":"maya_scene__list_objects","arguments":{"dag":{"instance_id":B}}}),
        json!({"tool_slug":"maya_scene__list_objects","arguments":{"object_type":"transform","dag":false,"pid":PID+1}}),
        json!({"tool_slug":"maya_scene__list_objects","args":{},"arguments":{}}),
        json!({"tool_slug":"maya_scene__list_objects","meta":{"gateway_session":B}}),
        json!({"tool_slug":"maya_scene__delete_objects"}),
        json!({"tool_slug":"maya_scene__list_objects","calls":[action(B)]}),
    ] {
        for args in [bad.clone(), json!({"calls":[action(A),bad]})] {
            let result = call(&connection, "call", args).await;
            assert_eq!(result["isError"], true, "{result}");
        }
    }
    for name in [
        "call",
        "call_tools",
        "call_tool",
        "load_skill",
        "select_instance",
        "list_scene_objects",
    ] {
        assert_eq!(
            call(
                &connection,
                name,
                json!({"calls":[action(A)],"instance_id":B})
            )
            .await["isError"],
            true
        );
    }
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn wrong_receipt_or_replacement_stops_a_batch_without_replay() {
    for fault in ["replacement", "other", "missing", "error", "pid"] {
        let f = Fixture::new("claude-cli").await;
        let task = f.claim(false).await;
        let state = deployment::for_attempt(&f.state, &task).await.unwrap();
        let connection = studio_mcp::Connection::open(&state, Some(&task))
            .await
            .unwrap()
            .unwrap();
        {
            let mut data = f.registry.lock().unwrap();
            data.bad_receipt = fault == "other";
            data.no_meta = fault == "missing";
            data.swap_after_call = fault == "replacement";
            data.wrapped_error = fault == "error";
            data.conflicting_pid = fault == "pid";
        }
        let result = call(&connection, "call", json!({"calls":[action(A),action(A)]})).await;
        assert_eq!(result["isError"], true);
        assert!(!result.to_string().contains(B));
        assert_eq!(f.registry.lock().unwrap().calls.len(), 1);
        if fault == "replacement" {
            assert_eq!(
                call(&connection, "inspect_instance", json!({})).await["isError"],
                true
            );
            assert_eq!(f.registry.lock().unwrap().calls.len(), 1);
        }
    }
}

#[tokio::test]
async fn offline_selection_cannot_move_to_b_but_an_exact_retry_can_recover_its_receipt() {
    let f = Fixture::new("claude-cli").await;
    let (status, first) = f.submit(false, submission()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");
    {
        let mut data = f.registry.lock().unwrap();
        data.b_active = true;
        data.offline = true;
    }
    let (status, replayed) = f.submit(false, submission()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replayed}");
    assert_eq!(replayed["id"], first["id"]);
    let task = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    assert!(deployment::for_attempt(&f.state, &task).await.is_err());
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn same_uuid_and_pid_but_new_launch_cannot_inherit_a_queue_or_approval() {
    let f = Fixture::new("claude-cli").await;
    let task = f.claim(false).await;
    let stored = f.state.store.get_task(&task.id).await.unwrap().unwrap();
    crate::dcc_context::verify_run_host(&f.state, &stored)
        .await
        .unwrap();
    f.registry.lock().unwrap().replacement = true;
    assert!(deployment::for_attempt(&f.state, &task).await.is_err());
    assert!(crate::dcc_context::verify_run_host(&f.state, &stored)
        .await
        .is_err());
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn scheduled_follow_up_keeps_the_original_target_and_launch_when_b_is_active() {
    let f = Fixture::new("claude-cli").await;
    let mut task = f.claim(true).await;
    let pin = Binding::for_task(&task).unwrap().unwrap();
    let correction = cuemesh_persist::SteerInput {
        id: "more".into(),
        content: format!("Compare with a historical reference to {B}"),
        state: "queued".into(),
        fingerprint: None,
    };
    f.state
        .store
        .submit_input(&task.id, "extra", correction)
        .await
        .unwrap()
        .unwrap();
    task.status = "completed".into();
    task.updated_at = now();
    task.completed_at = Some(now());
    assert!(f
        .state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap());
    f.registry.lock().unwrap().b_active = true;
    let next = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(task.id, next.id);
    assert_eq!(task.session_id, next.session_id);
    assert!(Binding::for_task(&next).unwrap().as_ref() == Some(&pin));
    let lane = session_runtime::key(next.session_id.as_ref().unwrap(), &next);
    f.state.runtime_sessions.bind_task(&lane, &next, None).await;
    let state = deployment::for_attempt(&f.state, &next).await.unwrap();
    let conn = studio_mcp::Connection::open(&state, Some(&next))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        call(&conn, "list_scene_objects", json!({})).await["isError"],
        false
    );
    assert_eq!(
        f.registry.lock().unwrap().calls[0]["tool_slug"],
        format!("maya.{A}.maya_scene__list_objects")
    );
}

#[tokio::test]
async fn a_scope_cannot_outlive_the_bound_attempt_or_follow_a_rebound_lane() {
    let f = Fixture::new("codex-app-server").await;
    let task = f.claim(true).await;
    let binding = Binding::for_task(&task).unwrap().unwrap();
    binding.check_run(&f.state, &task).await.unwrap();
    let lane = session_runtime::key(task.session_id.as_ref().unwrap(), &task);
    let mut other = task.clone();
    other.lease_generation += 1;
    f.state
        .runtime_sessions
        .bind_task(&lane, &other, None)
        .await;
    assert!(binding.check_run(&f.state, &task).await.is_err());
    f.state.runtime_sessions.unbind_task(&lane).await;
    assert!(binding
        .read(&f.state, &task, "call", &action(A), || true)
        .await
        .is_err());
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn a_reference_does_not_grant_or_redirect_the_desktop_gateway() {
    let f = Fixture::new("claude-cli").await;
    let state = &f.state;
    let agent = state.directory.agent("worker").unwrap();
    let mut unbound = agent.clone();
    unbound.mcp_servers.items.clear();
    assert!(
        super::require_scoped_runtime(state, &state.directory, &unbound)
            .await
            .is_err()
    );
    let mut disabled = agent.clone();
    disabled.mcp_servers.items[0].enabled = Some(false);
    assert!(
        super::require_scoped_runtime(state, &state.directory, &disabled)
            .await
            .is_err()
    );
    let other = state
        .clone()
        .with_dcc_mcp_url("http://127.0.0.1:1".to_owned())
        .unwrap();
    assert!(
        super::require_scoped_runtime(&other, &state.directory, agent)
            .await
            .is_err()
    );
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn revoked_or_dropped_connections_cannot_dispatch() {
    let f = Fixture::new("claude-cli").await;
    let task = f.claim(false).await;
    let binding = Binding::for_task(&task).unwrap().unwrap();
    let read = action(A);
    assert!(binding
        .read(&f.state, &task, "call", &read, || false)
        .await
        .is_err());
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let connection = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    state
        .store
        .set_plugin_enabled("worker", "dcc-mcp-gateway", false)
        .await
        .unwrap();
    assert_eq!(call(&connection, "call", read).await["isError"], true);
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn scoped_launch_replaces_ambient_servers_for_codex_and_claude_only_on_this_turn() {
    let f = Fixture::new("codex-app-server").await;
    let task = f.claim(false).await;
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let contract = state.deployment.as_ref().unwrap();
    assert!(contract.read_only());
    let servers = &contract.accessible_resources.mcp_servers;
    assert_eq!(servers.len(), 1);
    assert!(servers.contains_key("dcc"));
    assert!(!servers.contains_key("dcc-mcp-gateway"));
    let agent = f.state.directory.agent("worker").unwrap();
    let ordinary = crate::runtime_mcp::mounts(&f.state, &f.state.directory, agent)
        .await
        .unwrap();
    assert_eq!(ordinary.projection.servers[0].id, "dcc-mcp-gateway");
    let connection = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    let mut entry = state.directory.agent("worker").unwrap().entrypoints["acp"].clone();
    connection.restrict_codex(&mut entry).unwrap();
    let command = entry.command.unwrap();
    assert!(command.last().unwrap().starts_with("mcp_servers={dcc="));
    let mut params = json!({"sandbox":"danger-full-access","config":{"mcp_servers":{"foreign":{}},"model_reasoning_effort":"medium"}});
    connection.restrict_thread(&mut params);
    assert_eq!(
        params["config"]["mcp_servers"].as_object().unwrap().len(),
        1
    );
    assert!(params["config"]["mcp_servers"]["dcc"]["url"].is_string());
    assert_eq!(params["config"]["features"]["shell_tool"], false);
    assert_eq!(params["config"]["model_reasoning_effort"], "medium");
    assert_eq!(params["sandbox"], "read-only");
    let url = params["config"]["mcp_servers"]["dcc"]["url"]
        .as_str()
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();
    let status = json!({"data":[{"name":"dcc","tools":{"inspect_instance":{},"call":{}}}]});
    assert!(!connection.confirms_codex(&status));
    let listed: Value = client
        .post(url)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "call"));
    assert!(connection.confirms_codex(&status));
    let empty_tools = json!({"data":[{"name":"dcc","tools":{}}]});
    assert!(!connection.confirms_codex(&empty_tools));
    let mut extra = status.clone();
    extra["data"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"dcc-mcp-gateway"}));
    assert!(!connection.confirms_codex(&extra));
    let mut paged = status.clone();
    paged["nextCursor"] = json!("extra");
    assert!(!connection.confirms_codex(&paged));
    let mut unknown = status.clone();
    unknown["data"][0]["tools"]["execute_script"] = json!({});
    assert!(!connection.confirms_codex(&unknown));
    // A provider that only sends `initialize` to the private endpoint before
    // answering `mcpServerStatus/list` is also confirmed, while an unconnected
    // endpoint stays rejected.
    let init_connection = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    let mut init_params = json!({"config":{}});
    init_connection.restrict_thread(&mut init_params);
    let init_url = init_params["config"]["mcp_servers"]["dcc"]["url"]
        .as_str()
        .unwrap();
    assert!(!init_connection.confirms_codex(&status));
    let initialized: Value = client
        .post(init_url)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": {"protocolVersion": "2025-03-26"}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initialized["result"]["serverInfo"]["name"], "cuemesh-dcc");
    assert!(init_connection.confirms_codex(&status));
    assert!(!init_connection.confirms_codex(&empty_tools));
    assert!(!init_connection.confirms_codex(&unknown));
    let mut claude = state.directory.agent("worker").unwrap().entrypoints["acp"].clone();
    claude.extra.insert("tools".into(), json!("Bash,Write"));
    let restricted = super::claude_entry(&state, &claude);
    assert_eq!(restricted.extra["tools"], "");
    assert!(restricted
        .command
        .unwrap()
        .iter()
        .any(|item| item == "--disable-slash-commands"));
    assert_eq!(claude.extra["tools"], "Bash,Write");
}

#[tokio::test]
async fn bound_catalog_uses_only_the_local_owners_provider_settings() {
    let f = Fixture::new("claude-cli").await;
    let task = f.claim(true).await;
    let mut state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let mut entry = state.directory.agent("worker").unwrap().entrypoints["acp"].clone();
    entry.command = Some(vec!["claude".into()]);
    entry.extra.insert("discover_models".into(), json!(true));
    let settings = |app: &AppState, entry: &cuemesh_manifest::Entrypoint| {
        let restricted = super::claude_entry(app, entry);
        assert_eq!(restricted.extra["tools"], "");
        assert_eq!(restricted.extra["disable_all_hooks"], true);
        let args = restricted.command.unwrap();
        assert_eq!(args[args.len() - 2], "--setting-sources");
        args.last().unwrap().clone()
    };
    assert_eq!(settings(&state, &entry), "");
    state.local_discovery = Some(crate::runtime_discovery::Discovery::new(
        f._root.path().to_owned(),
        &state,
    ));
    assert_eq!(settings(&state, &entry), "");
    state = state.with_owner_pid(Some(std::process::id()));
    assert_eq!(settings(&state, &entry), "user");
    assert_eq!(settings(&state.relay_ingress(), &entry), "");
    for (key, value) in [
        ("discover_models", json!(false)),
        ("models", json!(["custom"])),
        ("claude_config_dir", json!("other")),
        ("env", json!({"HOME":"other"})),
    ] {
        let mut other = entry.clone();
        other.extra.insert(key.into(), value);
        assert_eq!(settings(&state, &other), "");
    }
    let mut other = entry.clone();
    other.command.as_mut().unwrap().push("--settings".into());
    assert_eq!(settings(&state, &other), "");
    let mut remote = state.clone();
    remote.mode = "remote".into();
    assert_eq!(settings(&remote, &entry), "");
    remote.mode = "local".into();
    remote.bind = "0.0.0.0:1111".into();
    assert_eq!(settings(&remote, &entry), "");
    state.deployment = None;
    assert_eq!(settings(&state, &entry), "");
}

#[tokio::test]
async fn runtime_preflight_only_confirms_one_local_registered_editor_without_a_tool_call() {
    for protocol in ["claude-cli", "codex-app-server", "acp"] {
        let f = Fixture::new(protocol).await;
        let endpoint = |pid: u32| {
            format!("/api/v1/agents/worker/dcc-runtime?app=maya&instance_id={A}&host_pid={pid}")
        };
        let owner = f.state.clone().with_owner_pid(Some(std::process::id()));
        let get = |state, uri: String| async move {
            router(state)
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .unwrap()
        };
        assert!(!get(f.state.clone(), endpoint(PID))
            .await
            .status()
            .is_success());
        assert!(!get(owner.relay_ingress(), endpoint(PID))
            .await
            .status()
            .is_success());
        assert!(!get(owner.clone(), endpoint(PID + 1))
            .await
            .status()
            .is_success());
        assert!(!get(owner.clone(), endpoint(0)).await.status().is_success());
        assert!(!get(owner.clone(), endpoint(PID) + "&extra=1")
            .await
            .status()
            .is_success());
        let response = get(owner.clone(), endpoint(PID)).await;
        if protocol == "acp" {
            assert!(!response.status().is_success());
        } else {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let data: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(
                data,
                json!({"agent_id":"worker","app":"maya","instance_id":A,
                "host_pid":PID,"protocol":protocol,"scope":"bound-read"})
            );
            f.registry.lock().unwrap().offline = true;
            assert!(!get(owner, endpoint(PID)).await.status().is_success());
        }
        assert!(f.registry.lock().unwrap().calls.is_empty());
    }
}

#[test]
fn scoped_hook_policy_and_tier_share_one_argument() {
    for (tier, restricted, expected) in [
        (None, false, None),
        (None, true, Some(json!({"disableAllHooks":true}))),
        (Some("fast"), false, Some(json!({"fastMode":true}))),
        (
            Some("standard"),
            true,
            Some(json!({"disableAllHooks":true,"fastMode":false})),
        ),
        (
            Some("fast"),
            true,
            Some(json!({"disableAllHooks":true,"fastMode":true})),
        ),
    ] {
        let mut cmd = tokio::process::Command::new("never-launch");
        crate::run_options::RunOptions {
            tier: tier.map(str::to_owned),
            ..Default::default()
        }
        .apply(&mut cmd, restricted);
        let args: Vec<_> = cmd
            .as_std()
            .get_args()
            .map(|v| v.to_str().unwrap())
            .collect();
        match expected {
            None => assert!(args.is_empty()),
            Some(settings) => {
                assert_eq!(args.len(), 2);
                assert_eq!(args[0], "--settings");
                assert_eq!(serde_json::from_str::<Value>(args[1]).unwrap(), settings);
            }
        }
    }
}

#[tokio::test]
async fn a_reference_in_the_same_session_cannot_read_another_runs_output() {
    let f = Fixture::new("claude-cli").await;
    let task = f.claim(false).await;
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let connection = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    for (run, allowed) in [("foreign-run", false), (task.id.as_str(), true)] {
        let reference = crate::tool_output_preview::bound_tool_output(
            state.tool_output_store(),
            task.session_id.as_deref(),
            run,
            "http://127.0.0.1:1",
            &"example".repeat(4000),
            &crate::stream_privacy::Stream::new(&state),
        )
        .artifact_ref
        .unwrap();
        let response = call(
            &connection,
            "read_tool_output",
            json!({
                "id":reference.id, "read_token":reference.read_token,"run_id":task.id,
                "start_line":0,"end_line":0
            }),
        )
        .await;
        assert_eq!(response["isError"], !allowed);
    }
    assert!(f.registry.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn normalized_explicit_dcc_lock_is_accepted_and_foreign_lock_is_rejected() {
    let f = Fixture::new("claude-cli").await;
    let mut foreign = submission();
    foreign["dcc_lock"] = json!(B);
    let (status, rejected) = f.submit(true, foreign).await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");

    let mut normalized = submission();
    normalized["dcc_lock"] = json!(format!("  {}  ", A.to_ascii_uppercase()));
    let (status, accepted) = f.submit(true, normalized).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
}

#[tokio::test]
async fn runtime_preflight_rejects_unavailable_local_runtime() {
    for (agent_id, protocol) in [("claude-code", "claude-cli"), ("codex", "codex-app-server")] {
        let f = Fixture::new("claude-cli").await;
        let url = format!("{}/mcp", f.state.dcc_mcp_adapter.base_url());
        let manifest = json!({"apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"fixture"},
            "catalogs":{"mcpServers":[{"id":"dcc-mcp-gateway","transport":"streamable-http",
                "endpoint":url}]},
            "agents":[{"id":agent_id,"type":"generic","entrypoints":{"acp":{
                "command":["never-start-an-agent"], "protocol":protocol, "cwd":f._root.path()
            }},"mcpServers":{"items":[{"ref":"dcc-mcp-gateway","enabled":true}]},
            "capabilities":{"sessions":"supported","acp":"supported"}}]});
        std::fs::write(
            f._root.path().join("team.cuemesh.yaml"),
            manifest.to_string(),
        )
        .unwrap();
        let mut state = f.state.clone().with_owner_pid(Some(std::process::id()));
        state.directory = Arc::new(Directory::new(ManifestSet::load(f._root.path()).unwrap()));
        state.local_discovery = Some(
            crate::runtime_discovery::Discovery::with_availability_for_test(
                f._root.path().to_owned(),
                &state,
                agent_id,
                crate::runtime_discovery::Availability::Unavailable,
            ),
        );
        let uri = format!(
            "/api/v1/agents/{agent_id}/dcc-runtime?app=maya&instance_id={A}&host_pid={PID}"
        );
        let response = router(state)
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let data: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert!(
            data.to_string()
                .contains("This local runtime is not ready for a new conversation"),
            "unexpected error body: {data}"
        );
        assert!(f.registry.lock().unwrap().calls.is_empty());
    }
}

#[tokio::test]
async fn codex_unconnected_dcc_endpoint_is_rejected_and_process_is_terminated() {
    let f = Fixture::new("codex-app-server").await;
    let task = f.claim(false).await;
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let script = f._root.path().join("mock_codex_unconnected.py");
    let pid_file = f._root.path().join("mock_codex.pid");
    let marker = f._root.path().join("turn_started");
    std::fs::write(
        &script,
        r#"import json, os, sys
with open(os.environ["MOCK_PID_FILE"], "w", encoding="utf-8") as fh:
    fh.write(str(os.getpid()))
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    rid = msg.get("id")
    if method == "initialize":
        print(json.dumps({"id": rid, "result": {"userAgent": "mock-codex"}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({
            "id": rid,
            "result": {
                "thread": {"id": "thr-unconnected"},
                "model": "gpt-5.4",
                "reasoningEffort": "medium",
                "sandbox": {"type": "readOnly", "networkAccess": False},
                "approvalPolicy": "on-request"
            }
        }), flush=True)
    elif method == "mcpServerStatus/list":
        # Claim the scoped server is present without ever connecting to its URL.
        print(json.dumps({
            "id": rid,
            "result": {
                "data": [{"name": "dcc", "tools": {"inspect_instance": {}, "call": {}}}],
                "nextCursor": None
            }
        }), flush=True)
    elif method == "turn/start":
        with open(os.environ["MOCK_TURN_MARKER"], "w", encoding="utf-8") as fh:
            fh.write("started")
        break
"#,
    )
    .unwrap();
    let python = crate::agent_env::fixture_python();
    let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "cwd": f._root.path(),
        "local_runtime_default": true,
        "env": {
            "MOCK_PID_FILE": pid_file,
            "MOCK_TURN_MARKER": marker
        }
    }))
    .unwrap();
    let user =
        crate::conversations::message_record(task.session_id.as_deref().unwrap(), "user", "hi");
    let approvals = crate::run_approvals::PendingRunApprovals::default();
    let err = crate::codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry,
        None,
        &[],
        &json!([{"type": "text", "text": "hi"}]),
        crate::DeltaSink {
            store: state.store.as_ref(),
            task: &task,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user,
        None,
        None,
        Some((&state, None)),
    )
    .await
    .unwrap_err();
    match err {
        crate::ServerError::AccessDenied(message) => {
            assert!(
                message.contains("isolated DCC tool connection"),
                "unexpected access denied message: {message}"
            );
        }
        other => panic!("expected AccessDenied, got {other:?}"),
    }
    assert!(
        !marker.exists(),
        "turn/start must not be sent when Codex never connected to the scoped endpoint"
    );
    let pid: u32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let is_alive = |pid: u32| -> bool {
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            let out = std::process::Command::new("tasklist")
                .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
                .creation_flags(0x0800_0000)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            stdout.contains(&format!("\"{pid}\""))
        }
        #[cfg(not(windows))]
        {
            std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .status()
                .is_ok_and(|s| s.success())
        }
    };
    let mut terminated = false;
    for _ in 0..20 {
        if !is_alive(pid) {
            terminated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        terminated,
        "mock Codex process {pid} must be terminated after confirmation failure"
    );
    assert!(f.registry.lock().unwrap().calls.is_empty());
}
