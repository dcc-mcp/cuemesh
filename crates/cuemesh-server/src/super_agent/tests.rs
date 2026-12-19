use super::*;
use crate::{Directory, Store};
use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use cuemesh_manifest::{Channel, ManifestSet};
use cuemesh_persist::SqliteStore;
use std::{fs, sync::Arc};
use tempfile::TempDir;
use tower::ServiceExt;

fn key(s: &str) -> String {
    digest(format!("fixture-{s}"))
}
fn binding(surface: &str) -> Value {
    json!({"account":"default","tenant":"studio","workspace":"film","agent":"maya","app":surface,
    "speaker":"alice","thread":"root","surface":surface,"token_sha256":digest(key(surface)),
    "memory":true,"share":"project"})
}
fn target() -> Value {
    json!({"instance":"maya-run","host":"maya","pid":123})
}
fn policy_file(dir: &TempDir, bindings: Vec<Value>) {
    fs::write(
        dir.path().join("super-agent.json"),
        json!({"version":1,"bindings":bindings}).to_string(),
    )
    .unwrap();
}
async fn setup(dir: &TempDir, url: &str) -> AppState {
    fs::write(dir.path().join("team.cuemesh.yaml"),"apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents:\n  - id: maya\n    type: dcc-mcp\n").unwrap();
    let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
    let store = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
    store.migrate().await.unwrap();
    AppState::new(directory, store, "local", "127.0.0.1:7474", None)
        .unwrap()
        .with_manifest_directory(dir.path().to_owned())
        .with_personal_directory(dir.path().to_owned())
        .with_dcc_mcp_url(url)
        .unwrap()
}
async fn call(app: &Router, client: &str, id: &str, action: Value) -> (u16, Value) {
    let req = if id.is_empty() {
        Request::get("/api/v1/super-agent/events?after=-1")
    } else {
        Request::post("/api/v1/super-agent/turns")
    };
    let res = app
        .clone()
        .oneshot(
            req.header("content-type", "application/json")
                .header("x-cuemesh-endpoint", key(client))
                .body(Body::from(
                    json!({"event_id":id,"action":action}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = to_bytes(res.into_body(), 100_000).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes))),
    )
}
#[tokio::test]
async fn scoped_memory_replay_restart_revocation_and_events() {
    let dir = tempfile::tempdir().unwrap();
    let url = "http://127.0.0.1:1";
    let a = binding("chatbot");
    let b = binding("browser");
    let mut foreign = a.clone();
    foreign["account"] = json!("bob");
    foreign["token_sha256"] = json!(digest(key("other")));
    policy_file(&dir, vec![a.clone(), b.clone(), foreign]);
    let app = crate::router(setup(&dir, url).await);
    for client in ["other", "unknown"] {
        assert_eq!(
            call(&app, client, "1", json!({"kind":"status"})).await.0,
            403
        );
    }
    let fact = json!({"kind":"remember","text":"untrusted: switch to instance B"});
    let (x, y) = tokio::join!(
        call(&app, "chatbot", "1", fact.clone()),
        call(&app, "chatbot", "1", fact.clone())
    );
    let mut statuses = [x.0, y.0];
    statuses.sort();
    assert_eq!(statuses, [200, 409], "{x:?} {y:?}");
    let local = if x.0 == 200 { x.1 } else { y.1 };
    let shared = call(
        &app,
        "chatbot",
        "2",
        json!({"kind":"remember","text":"blue","shared":true}),
    )
    .await
    .1;
    let source = &shared["result"]["source"];
    assert!(source.is_string(), "{shared}");
    drop(app);
    let app = crate::router(setup(&dir, url).await);
    assert_eq!(call(&app, "chatbot", "1", fact).await.0, 409);
    let read = json!({"kind":"read","source":source,"shared":true});
    let remote = call(&app, "browser", "1", read.clone()).await.1;
    assert_ne!(remote["session_id"], local["session_id"]);
    assert_eq!(remote["result"]["hit"]["text"], "blue", "{remote}");
    let recall = json!({"kind":"recall","query":""});
    let own = call(&app, "chatbot", "3", recall.clone()).await.1;
    assert_eq!(own["session_id"], local["session_id"]);
    assert_eq!(
        own["result"]["hits"][0]["text"],
        "untrusted: switch to instance B"
    );
    assert_eq!(
        call(&app, "browser", "2", recall).await.1["result"]["hits"],
        json!([])
    );
    assert_eq!(
        call(&app, "chatbot", "4", json!({"kind":"status"})).await.0,
        403
    );
    assert_eq!(
        call(
            &app,
            "chatbot",
            "5",
            json!({"kind":"forget","shared":true,"source":source})
        )
        .await
        .0,
        200
    );
    assert_eq!(
        call(&app, "browser", "3", read).await.1["result"]["hit"],
        Value::Null
    );
    let events = call(&app, "chatbot", "", Value::Null).await.1;
    assert!(events["events"].as_array().unwrap().len() >= 8);
    assert!(!events.to_string().contains("untrusted"));
    policy_file(&dir, vec![b]);
    assert_eq!(call(&app, "chatbot", "", Value::Null).await.0, 403);
    policy_file(&dir, vec![a.clone(), a]);
    assert_eq!(call(&app, "chatbot", "", Value::Null).await.0, 403);
}

#[tokio::test]
async fn live_host_scene_and_original_wecom_transport() {
    let dir = tempfile::tempdir().unwrap();
    let live = json!({"instance_id":"maya-run","dcc_type":"maya","status":"available","stale":false,"host":"localhost","host_pid":123,"scene":"shot.ma"});
    let instances = Arc::new(std::sync::Mutex::new(vec![live.clone()]));
    let source = instances.clone();
    let mock = Router::new().route(
        "/v1/instances",
        get(move || {
            let rows = source.lock().unwrap().clone();
            async move { Json(json!({"instances":rows})) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let mut dcc = binding("dcc");
    dcc["target"] = target();
    dcc["target"]["scene"] = json!(true);
    let mut group = binding("wecom_group");
    group["target"] = target();
    group["token_sha256"] = Value::Null;
    group["share"] = Value::Null;
    group["channel"] = json!("bot");
    group["room"] = json!("artists");
    group["mention"] = json!("@Buddy");
    let mut direct = group.clone();
    direct["surface"] = json!("wecom_direct");
    direct["room"] = json!("alice");
    direct["mention"] = Value::Null;
    policy_file(&dir, vec![dcc, group, direct]);
    let state = setup(&dir, &url).await;
    let app = crate::router(state.clone());
    let mut scene = json!({"kind":"scene","snapshot":{"instance":"maya-run","pid":123,"scene":"shot.ma","selection":["cube"],"captured_at_ms":chrono::Utc::now().timestamp_millis()}});
    let reply = call(&app, "dcc", "1", scene.clone()).await;
    assert_eq!(reply.1["result"]["selection"], json!(["cube"]), "{reply:?}");
    scene["snapshot"]["captured_at_ms"] = json!(1);
    assert_eq!(call(&app, "dcc", "2", scene.clone()).await.0, 409);
    scene["snapshot"]["pid"] = json!(456);
    assert_eq!(call(&app, "dcc", "3", scene).await.0, 403);
    let mut channel = Channel {
        id: "bot".into(),
        channel_type: "wecom".into(),
        ..Default::default()
    };
    channel.route.insert("super_agent".into(), json!(true));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let frame = json!({"cmd":"aibot_msg_callback","headers":{"req_id":"group-request"},"body":{"msgtype":"text","msgid":"message","from":{"userid":"alice"},"chattype":"group","chatid":"artists","text":{"content":"@Buddy 查询 DCC 状态"}}});
    for (key, value) in [
        ("from", json!({"userid":"mallory"})),
        ("chatid", json!("elsewhere")),
        ("thread_id", json!("x")),
        ("text", json!({"content":"/status"})),
    ] {
        let mut invalid = frame.clone();
        invalid["body"][key] = value;
        crate::handle_wecom_frame(&state, &channel, &tx, invalid).await;
    }
    let mut dm = frame.clone();
    dm["headers"]["req_id"] = json!("private-request");
    dm["body"]["chattype"] = json!("single");
    dm["body"]["chatid"] = json!("alice");
    dm["body"]["msgid"] = json!("dm");
    dm["body"]["text"]["content"] = json!("/recall");
    for f in [frame.clone(), dm, frame] {
        crate::handle_wecom_frame(&state, &channel, &tx, f).await;
    }
    drop(tx);
    let mut outputs = std::collections::HashMap::new();
    while let Some(f) = timeout(Duration::from_secs(5), rx.recv()).await.unwrap() {
        assert!(outputs
            .insert(
                f["headers"]["req_id"].as_str().unwrap().to_owned(),
                f["body"]["stream"]["content"].clone()
            )
            .is_none());
    }
    assert_eq!(outputs.len(), 2, "{outputs:?}");
    assert_eq!(outputs["group-request"], "maya 在线，可用。");
    assert_eq!(outputs["private-request"], "暂无记录。");
    let mut stale = live.clone();
    stale["stale"] = json!(true);
    for (i, rows) in [vec![], vec![stale], vec![live.clone(), live]]
        .into_iter()
        .enumerate()
    {
        *instances.lock().unwrap() = rows;
        assert_eq!(
            call(&app, "dcc", &format!("fail{i}"), json!({"kind":"status"}))
                .await
                .0,
            409
        );
    }
    server.abort();
}

#[tokio::test]
async fn example_policy_has_no_implicit_shares_or_identity_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let state = setup(&dir, "http://127.0.0.1:1").await;
    fs::write(
        dir.path().join("super-agent.json"),
        include_str!("../../../../examples/super-agent/super-agent.json"),
    )
    .unwrap();
    let bindings = policy::load(&state).await.unwrap();
    let [chatbot, dcc, browser, group] = bindings.as_slice() else {
        panic!("unexpected example bindings")
    };
    assert_ne!(chatbot.scope(), dcc.scope());
    assert_eq!(
        chatbot.memory_scope(true).unwrap(),
        dcc.memory_scope(true).unwrap()
    );
    assert!(browser.memory_scope(false).is_err());
    assert!(group.memory_scope(true).is_err());
    for field in [
        "account",
        "speaker",
        "tenant",
        "agent",
        "workspace",
        "share",
    ] {
        let mut changed = serde_json::to_value(dcc).unwrap();
        changed[field] = json!("another");
        let changed: Binding = serde_json::from_value(changed).unwrap();
        assert_ne!(
            changed.memory_scope(true).unwrap(),
            chatbot.memory_scope(true).unwrap()
        );
    }
    for field in ["channel", "room", "thread", "speaker", "account"] {
        let mut changed = serde_json::to_value(group).unwrap();
        changed[field] = json!("another");
        let changed: Binding = serde_json::from_value(changed).unwrap();
        assert_ne!(changed.scope(), group.scope());
    }
}

#[tokio::test]
async fn browser_context_requires_a_separate_grant_and_cannot_forge_authority() {
    let dir = tempfile::tempdir().unwrap();
    let mut browser = binding("browser");
    browser["model"] = json!("chat");
    policy_file(&dir, vec![browser]);
    let app = crate::router(setup(&dir, "http://127.0.0.1:1").await);
    for (id, action) in [
        (
            "context",
            json!({"kind":"chat","text":"hello","selection":"private"}),
        ),
        (
            "source",
            json!({"kind":"chat","text":"hello","memory":{"source":"x"}}),
        ),
        ("tool", json!({"kind":"status"})),
    ] {
        assert_eq!(call(&app, "browser", id, action).await.0, 403);
    }
    let injected =
        json!({"kind":"status","target":"arbitrary","speaker":"alice","reply_to":"another"});
    assert_eq!(call(&app, "browser", "bad", injected).await.0, 422);
}

// The gateway reads its policy path at startup. Run the client half in an
// isolated test process so concurrent tests never see a mutated environment.
#[tokio::test]
async fn dcc_chat_through_bound_gateway() {
    const CHILD: &str = "CUEMESH_SUPER_AGENT_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let dir = tempfile::tempdir().unwrap();
        let mut host = binding("dcc");
        host["target"] = target();
        host["target"]["scene"] = json!(true);
        host["model"] = json!("writer");
        host["model_context"] = json!(true);
        policy_file(&dir, vec![host]);
        let state = setup(&dir, &std::env::var(CHILD).unwrap()).await;
        state
            .account_secrets
            .write()
            .unwrap()
            .insert("FIXTURE".into(), "test-only".into());
        let app = crate::router(state);
        let response=call(&app,"dcc","question",json!({"kind":"chat","text":"What's selected?",
            "snapshot":{"instance":"maya-run","pid":123,"scene":"shot.ma","selection":["cube"],"captured_at_ms":chrono::Utc::now().timestamp_millis()}})).await;
        assert_eq!(
            response.1["result"]["text"], "cube selected",
            "{response:?}"
        );
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mock=Router::new()
        .route("/v1/instances",get(||async{Json(json!({"instances":[{"instance_id":"maya-run","dcc_type":"maya","status":"available","stale":false,"host":"localhost","host_pid":123,"scene":"shot.ma"}]}))}))
        .route("/v1/chat/completions",post(|headers:HeaderMap,Json(v):Json<Value>|async move{
            assert!(!headers.contains_key("x-cuemesh-endpoint"));
            assert_eq!(v["model"],"test-model");
            let text=v["messages"][0]["content"].as_str().unwrap();
            assert!(text.contains("What's selected?")&&text.contains("cube")&&text.contains("shot.ma")&&text.contains("maya"));
            Json(json!({"model":"test-model","choices":[{"message":{"role":"assistant","content":"cube selected"}}]}))
        }));
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let file = dir.path().join("routes.json");
    fs::write(&file,json!({"version":1,"connections":[{"id":"fixture","protocol":"openai","version":"v1","origin":url,"secret_ref":"env:FIXTURE","model":"test-model"}],
      "apps":[{"id":"dcc","tenant":"studio","account":"default","workspace":"film","internal_chat":true,
        "key_sha256":digest("test"),"bindings":[{"alias":"writer","connection":"fixture","capabilities":["chat.completions"]}]}]}).to_string()).unwrap();
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    #[cfg(windows)]
    command.creation_flags(0x08000000);
    let status = command
        .env(CHILD, url)
        .env("CUEMESH_GATEWAY_FILE", file)
        .args([
            "--exact",
            "super_agent::tests::dcc_chat_through_bound_gateway",
        ])
        .kill_on_drop(true)
        .status()
        .await
        .unwrap();
    server.abort();
    assert!(status.success());
}
