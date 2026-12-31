//! Opt-in client/server gate. A real session, stored activity and leased tool
//! call cross the normal HTTP and SSE stack. No provider or window is started.
use super::*;
use axum::{
    extract::Request,
    middleware::{from_fn, Next},
    response::Response,
};
use cuemesh_core::{EventRecord, MessageRecord};
use cuemesh_persist::Store;
use std::{env, fs, time::Instant};

async fn restrict(request: Request, next: Next) -> Response {
    let Some(path) = request.uri().path().strip_prefix("/api/v1/") else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let allowed = match request.method().as_str() {
        "GET" => matches!(
            path,
            "daemon/status"
                | "accounts/me"
                | "sessions"
                | "sessions/session"
                | "sessions/session/messages"
                | "sessions/session/events.json"
                | "sessions/session/approvals"
                | "sessions/session/policy"
                | "client/state"
                | "client/actions/stream"
        ),
        "POST" => matches!(path, "client/state" | "client/actions/result"),
        _ => false,
    };
    if !allowed || request.headers().get("authorization").is_none() {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(request).await
}

async fn history(state: &AppState) {
    for (role, text) in [("user", "Check status"), ("assistant", "Recorded reply")] {
        state
            .store
            .append_message(&MessageRecord {
                id: format!("msg_run_history_{role}"),
                session_id: "session".into(),
                role: role.into(),
                content: text.into(),
                seq: 0,
                created_at: crate::now(),
                context: None,
            })
            .await
            .unwrap();
    }
    for (seq, kind, mut data) in [
        (1, "prompt.delta", json!({"delta":"Checking files"})),
        (2, "prompt.reply.promote_to_thought", json!({})),
        (
            3,
            "prompt.tool.completed",
            json!({"tool_id":"a","title":"git status","kind":"commandExecution"}),
        ),
        (4, "prompt.delta", json!({"delta":"Running checks"})),
        (5, "prompt.reply.promote_to_thought", json!({})),
        (
            6,
            "prompt.tool.completed",
            json!({"tool_id":"b","title":"cargo test","kind":"commandExecution"}),
        ),
        (7, "prompt.completed", json!({})),
    ] {
        data["run_id"] = json!("run_history");
        data["attempt"] = json!(1);
        state
            .store
            .append_event(&EventRecord {
                id: format!("item_{seq}"),
                session_id: "session".into(),
                seq,
                event_type: kind.into(),
                data,
                created_at: crate::now(),
            })
            .await
            .unwrap();
    }
}

async fn exercise(scope: &Scope) {
    std::fs::write("stage", "binding").unwrap();
    let start = Instant::now();
    while !Desktop::current(scope, true)
        .await
        .actions()
        .iter()
        .any(|name| name == conversation::INSPECT)
    {
        assert!(start.elapsed() < Duration::from_secs(75), "No bound client");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    fs::write("stage", "inspect").unwrap();
    let read = call(scope, CONTROL, json!({"action":conversation::INSPECT})).await;
    assert_eq!(read["isError"], false);
    let first = payload(&read);
    assert_eq!(first["result"]["display"], "hidden");
    assert_eq!(first["result"]["fullAccess"]["agentCanGrant"], false);
    let mut previous = "hidden";
    for (display, groups, open, summary) in [
        ("expanded", 2, 2, 2),
        ("steps_only", 1, 0, 0),
        ("minimal", 1, 0, 1),
        ("hidden", 0, 0, 0),
        ("expanded", 2, 2, 2),
    ] {
        fs::write("stage", display).unwrap();
        let result = call(
            scope,
            CONTROL,
            json!({"action":conversation::SET,"display":display,"expected_display":previous}),
        )
        .await;
        assert_eq!(result["isError"], false, "{display}");
        let data = payload(&result);
        assert_eq!(data["verified"], true);
        let view = &data["result"];
        assert_eq!(view["display"], display);
        assert_eq!(view["render"]["turns"], 1);
        assert_eq!(view["render"]["groups"], groups);
        assert_eq!(view["render"]["expanded"], open);
        assert_eq!(view["render"]["summaries"], summary);
        assert_eq!(view["persisted"], true);
        previous = display;
    }
    fs::write("stage", "stale_check").unwrap();
    let conflict = call(
        scope,
        CONTROL,
        json!({"action":conversation::SET,"display":"minimal","expected_display":"hidden"}),
    )
    .await;
    assert_eq!(payload(&conflict)["error"], "display_conflict");
    let read = call(scope, CONTROL, json!({"action":conversation::INSPECT})).await;
    assert_eq!(payload(&read)["result"]["display"], "expanded");
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "run through the desktop conversation contract launcher"]
async fn desktop_display_contract() {
    let home = env::current_dir().unwrap();
    assert!(home
        .file_name()
        .unwrap()
        .to_string_lossy()
        .starts_with("dcc-buddy-contract-"));
    let token = env::var("DCC_BUDDY_CONTRACT_TOKEN").expect("Private test connection");
    assert!(token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()));
    let store = Arc::new(cuemesh_persist::SqliteStore::open(&home.join("history.db")).unwrap());
    store.migrate().await.unwrap();
    let directory = Directory::new(cuemesh_manifest::ManifestSet {
        team: Default::default(),
        files: Vec::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = AppState::new(directory, store, "local", addr.to_string(), Some(token))
        .unwrap()
        .with_personal_directory(home.join("personal"))
        .with_manifest_directory(home.join("manifests"))
        .with_accounts_directory(home.join("accounts"))
        .with_backup_directory(home.join("backups"))
        .with_artifact_directory(home.join("artifacts"));
    fs::write("stage", "history").unwrap();
    crate::context_recall::tests::session(&state, "session", "buddy").await;
    history(&state).await;
    let scope = project_scope::claimed(state.clone(), "session").await;
    let server = crate::router(state).layer(from_fn(restrict));
    let service = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
    fs::write(
        "ready.tmp",
        json!({"pid":std::process::id(),"origin":format!("http://{addr}")}).to_string(),
    )
    .unwrap();
    fs::rename("ready.tmp", "ready.json").unwrap();
    let stop = async {
        while !home.join("stop").exists() {
            tokio::time::sleep(Duration::from_millis(100)).await
        }
    };
    tokio::pin!(stop);
    tokio::select! {
        _ = &mut stop => panic!("Client disconnected before the last receipt"),
        _ = exercise(&scope) => {}
    }
    fs::write("verified", b"ok").unwrap();
    timeout(Duration::from_secs(20), stop).await.unwrap();
    service.abort();
    let _ = service.await;
}
