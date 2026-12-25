//! Replay of an accepted DCC-skill turn must resolve its idempotency receipt before
//! checking live skill state, using the same two-instance Blender fixture shape.
use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::{get, post as axum_post};
use axum::{Json, Router};
use cuemesh_core::{Directory, SessionRecord};
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

const A: &str = "ae9fe70c-c920-4f85-948c-ad18d8364036";
const B: &str = "769aa561-99e4-47ed-b185-ea0cfaf252c7";

#[derive(Clone, Default)]
struct Gateway {
    /// A starts with the requested skill loaded; B only discovers it.
    a_loaded: Arc<AtomicBool>,
    activations: Arc<AtomicBool>,
    a_installed: Arc<AtomicBool>,
}

async fn instances() -> Json<Value> {
    let row = |id: &str, short: &str, pid: usize| {
        json!({
            "instance_id": id, "instance_short": short, "dcc_type": "blender",
            "status": "available", "stale": false, "pid": pid, "host": "127.0.0.1",
            "host_pid": pid, "launch_id": format!("launch-{short}"),
            "started_at": "2026-12-23T00:00:00Z", "mcp_url": "http://127.0.0.1:1/mcp",
            "lifecycle": {"host_pid": pid}
        })
    };
    Json(json!({"instances": [
        row(A, "a1111111", 111),
        row(B, "b2222222", 222)
    ]}))
}

async fn list_skills(State(g): State<Gateway>, Json(request): Json<Value>) -> Json<Value> {
    let id = request["instance_id"].as_str().unwrap();
    assert!(matches!(id, A | B));
    let loaded = if id == A {
        g.a_installed.load(Ordering::SeqCst)
            && (g.a_loaded.load(Ordering::SeqCst) || g.activations.load(Ordering::SeqCst))
    } else {
        g.activations.load(Ordering::SeqCst)
    };
    Json(json!({
        "instances": [{"instance_id": id, "dcc_type": "blender", "total": 1}],
        "skills": [{
            "name": "blender-camera",
            "loaded": loaded,
            "status": if loaded { "loaded" } else { "discovered" },
            "missing_dependencies": [],
            "tool_count": 3
        }],
        "offset": 0, "total": 1, "truncated": false, "next_offset": null
    }))
}

async fn load_skill(State(g): State<Gateway>, Json(request): Json<Value>) -> Json<Value> {
    assert_eq!(request["instance_id"], B);
    assert_eq!(request["skill_name"], "blender-camera");
    assert_eq!(request["dcc_type"], "blender");
    g.activations.store(true, Ordering::SeqCst);
    Json(json!({
        "instance_id": B, "dcc_type": "blender", "skill_name": "blender-camera",
        "loaded": true, "partial": false
    }))
}

async fn get_json(app: &Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn post(app: &Router, uri: &str, key: Option<&str>, body: Value) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(key) = key {
        builder = builder.header("Idempotency-Key", key);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn retry_after_skill_unload_returns_original_run_and_fresh_turn_still_checks_loaded() {
    let gateway_state = Gateway {
        a_loaded: Arc::new(AtomicBool::new(true)),
        a_installed: Arc::new(AtomicBool::new(true)),
        ..Gateway::default()
    };
    let gateway = Router::new()
        .route("/v1/instances", get(instances))
        .route("/v1/list_skills", axum_post(list_skills))
        .route("/v1/load_skill", axum_post(load_skill))
        .with_state(gateway_state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let gateway_task = tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let team: TeamManifest = serde_yaml::from_str(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: dcc-skill-replay
agents:
  - id: blender
    type: claude
    role: blender-3d-artist
    capabilities: { sessions: supported, acp: supported, skills: supported }
    entrypoints:
      acp:
        protocol: claude-cli
        command: ["echo", "blender"]
"#,
    )
    .unwrap();
    let directory = Directory::new(ManifestSet {
        team,
        files: vec![],
    });
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let session = SessionRecord {
        id: "ses_dcc_replay".into(),
        agent_id: "blender".into(),
        status: "open".into(),
        created_at: "2026-12-23T00:00:00Z".into(),
        updated_at: "2026-12-23T00:00:00Z".into(),
        closed_at: None,
    };
    store.upsert_session(&session).await.unwrap();
    let state = AppState::new(directory, store.clone(), "local", "127.0.0.1:0", None)
        .unwrap()
        .with_dcc_mcp_url(url)
        .unwrap();
    let app = router(state);

    let context = |instance: &str, pid: usize| {
        json!({
            "kind": "dcc", "app": "blender",
            "attrs": {
                "gateway_session": instance, "dcc_lock": instance, "pid": pid,
                "requested_dcc_skill": "blender-camera"
            }
        })
    };
    let body = json!({"content": "inspect the scene", "context": context(A, 111)});
    let (status, first) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("reconnect"),
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");
    let first_run = store
        .get_task(first["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    // Keep the write-once session provenance stable across the reconnect replay.
    // Bind the session's write-once provenance to match the first admission.
    let (revision, settings) = store
        .settings("session_provenance:ses_dcc_replay")
        .await
        .unwrap();
    assert!(settings.get("binding").is_some());
    let binding = settings["binding"].clone();
    store
        .merge_settings(
            "session_provenance:ses_dcc_replay",
            revision,
            json!({"binding": {
                "schema_version": 1,
                "session_id": "ses_dcc_replay",
                "agent_id": "blender",
                "harness_id": "acp",
                "model": null,
                "effort": null,
                "permission_mode": null,
                "project_dir": binding["project_dir"],
                "bound_at": first_run.created_at
            }}),
        )
        .await
        .unwrap();

    // The accepted run's skill is unloaded before the client reconnects and retries.
    gateway_state.a_installed.store(false, Ordering::SeqCst);
    let (status, replay) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("reconnect"),
        body,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["id"], first["id"]);
    assert_eq!(
        serde_json::to_value(
            store
                .get_task(first["id"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        serde_json::to_value(first_run).unwrap()
    );

    // Even while the live skill is unloaded, a replay that changes options,
    // context or schedule must still be rejected with 409 rather than returning
    // the stored run. thread_id is not part of CreateRunRequest (ADR 0007).
    for (label, altered) in [
        (
            "options",
            json!({"content": "inspect the scene", "context": context(A, 111), "options": {"model": "haiku"}}),
        ),
        (
            "schedule",
            json!({"content": "inspect the scene", "context": context(A, 111), "run_after": "2027-01-01T00:00:00Z"}),
        ),
    ] {
        let (status, conflict) = post(
            &app,
            "/api/v1/sessions/ses_dcc_replay/runs",
            Some("reconnect"),
            altered,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{label}: {conflict}");
    }
    let mut different_context = context(A, 111);
    different_context["attrs"]["extra"] = json!("changed");
    let (status, conflict) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("reconnect"),
        json!({"content": "inspect the scene", "context": different_context}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // A differing parent on the same key is rejected even when the live check fails.
    gateway_state.a_installed.store(true, Ordering::SeqCst);
    let (status, parent) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("parent-root"),
        json!({"content": "root", "run_after": "2027-01-01T00:00:00Z"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{parent}");
    let parent_id = parent["id"].as_str().unwrap().to_owned();
    let (status, accepted) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("parent-link"),
        json!({"content": "child A", "context": context(A, 111), "parent_run_id": parent_id}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    let (status, other_parent) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("other-parent"),
        json!({"content": "other", "run_after": "2027-01-01T00:00:00Z"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{other_parent}");
    gateway_state.a_installed.store(false, Ordering::SeqCst);
    let (status, conflict) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("parent-link"),
        json!({"content": "child A", "context": context(A, 111), "parent_run_id": other_parent["id"]}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // A conflicting payload on the same key is still rejected with 409 once it
    // passes live checks; the server checks the receipt fingerprint, not the
    // current skill state, so the key cannot be reused for another run.
    gateway_state.a_installed.store(true, Ordering::SeqCst);
    let (status, conflict) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("reconnect"),
        json!({"content": "different prompt", "context": context(A, 111)}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    gateway_state.a_installed.store(false, Ordering::SeqCst);

    // A root run with an explicit goal must replay on an identical retry even
    // while the skill is unloaded, and reject changed or dropped goals with 409.
    gateway_state.a_installed.store(true, Ordering::SeqCst);
    let goal_body = json!({
        "content": "inspect the scene",
        "context": context(A, 111),
        "goal": {"objective": "ship the turntable", "max_runs": 2}
    });
    let (status, root) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("goal-reconnect"),
        goal_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{root}");
    gateway_state.a_installed.store(false, Ordering::SeqCst);
    let (status, replayed) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("goal-reconnect"),
        goal_body,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replayed}");
    assert_eq!(replayed["id"], root["id"]);
    assert_eq!(replayed["goal"]["max_runs"], 2);
    for (label, goal) in [
        (
            "changed",
            json!({"objective": "ship the turntable", "max_runs": 3}),
        ),
        ("dropped", Value::Null),
    ] {
        let mut altered = json!({
            "content": "inspect the scene",
            "context": context(A, 111)
        });
        if !goal.is_null() {
            altered["goal"] = goal;
        }
        let (status, conflict) = post(
            &app,
            "/api/v1/sessions/ses_dcc_replay/runs",
            Some("goal-reconnect"),
            altered,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{label}: {conflict}");
    }

    // A brand-new turn still checks the live loaded state of its selected instance.
    let (status, _) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("fresh-b"),
        json!({"content": "inspect the scene", "context": context(B, 222)}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Explicit activation on B satisfies the live check for a new turn.
    let (status, activated) = post(
        &app,
        &format!("/api/v1/dcc/instances/{B}/skills"),
        None,
        json!({"name": "blender-camera"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{activated}");
    assert!(gateway_state.activations.load(Ordering::SeqCst));
    let (status, fresh) = post(
        &app,
        "/api/v1/sessions/ses_dcc_replay/runs",
        Some("fresh-b"),
        json!({"content": "inspect the scene", "context": context(B, 222)}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{fresh}");

    gateway_task.abort();
}

#[tokio::test]
async fn stale_dcc_target_returns_409_dcc_target_changed_and_replays_accepted_receipt() {
    let gateway_state = Gateway {
        a_loaded: Arc::new(AtomicBool::new(true)),
        a_installed: Arc::new(AtomicBool::new(true)),
        ..Gateway::default()
    };
    let present = Arc::new(AtomicBool::new(true));
    let present_for_route = present.clone();
    let gateway = Router::new()
        .route(
            "/v1/instances",
            get(move || {
                let present = present_for_route.clone();
                async move {
                    if !present.load(Ordering::SeqCst) {
                        return Json(json!({"instances": []}));
                    }
                    instances().await
                }
            }),
        )
        .route("/v1/list_skills", axum_post(list_skills))
        .route("/v1/load_skill", axum_post(load_skill))
        .with_state(gateway_state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let gateway_task = tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let team: TeamManifest = serde_yaml::from_str(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: dcc-stale-target
agents:
  - id: blender
    type: claude
    role: blender-3d-artist
    capabilities: { sessions: supported, acp: supported, skills: supported }
    entrypoints:
      acp:
        protocol: claude-cli
        command: ["echo", "blender"]
"#,
    )
    .unwrap();
    let directory = Directory::new(ManifestSet {
        team,
        files: vec![],
    });
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "ses_stale".into(),
            agent_id: "blender".into(),
            status: "open".into(),
            created_at: "2026-12-24T00:00:00Z".into(),
            updated_at: "2026-12-24T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_dcc_mcp_url(url)
        .unwrap();
    let app = router(state);

    let ctx = |app_name: &str, instance: &str, pid: usize| {
        json!({
            "kind": "dcc", "app": app_name,
            "attrs": {
                "gateway_session": instance, "dcc_lock": instance, "pid": pid,
                "requested_dcc_skill": "blender-camera"
            }
        })
    };

    // Changed app, changed PID, and disappeared instance UUID all return 409 dcc_target_changed.
    let missing_uuid = "00000000-0000-4000-8000-000000000009";
    for (label, stale_ctx) in [
        ("wrong-app", ctx("maya", A, 111)),
        ("wrong-pid", ctx("blender", A, 999)),
        ("missing-instance", ctx("blender", missing_uuid, 111)),
    ] {
        let (status, payload) = post(
            &app,
            "/api/v1/sessions/ses_stale/runs",
            None,
            json!({"content": "inspect", "context": stale_ctx}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{label}: {payload}");
        assert_eq!(payload["code"], "dcc_target_changed", "{label}: {payload}");
    }

    // Admit a valid turn, then disappear the instance: a new turn returns 409
    // dcc_target_changed, whereas the accepted key's retry still replays 202.
    let accepted_body = json!({"content": "inspect", "context": ctx("blender", A, 111)});
    let (status, first) = post(
        &app,
        "/api/v1/sessions/ses_stale/runs",
        Some("before-exit"),
        accepted_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");

    present.store(false, Ordering::SeqCst);
    let (status, fresh_stale) = post(
        &app,
        "/api/v1/sessions/ses_stale/runs",
        Some("after-exit"),
        accepted_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{fresh_stale}");
    assert_eq!(fresh_stale["code"], "dcc_target_changed");

    let (status, replayed) = post(
        &app,
        "/api/v1/sessions/ses_stale/runs",
        Some("before-exit"),
        accepted_body,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replayed}");
    assert_eq!(replayed["id"], first["id"]);

    gateway_task.abort();
}

#[tokio::test]
async fn start_fresh_keeps_session_unbound_on_pre_reset_replay_and_model_api_preserves_default_model(
) {
    let gateway_state = Gateway {
        a_loaded: Arc::new(AtomicBool::new(true)),
        a_installed: Arc::new(AtomicBool::new(true)),
        ..Gateway::default()
    };
    let gateway = Router::new()
        .route("/v1/instances", get(instances))
        .route("/v1/list_skills", axum_post(list_skills))
        .route("/v1/load_skill", axum_post(load_skill))
        .with_state(gateway_state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let gateway_task = tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let team: TeamManifest = serde_yaml::from_str(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: dcc-model-api-replay
agents:
  - id: studio-api
    type: model-api
    provider: fixture
    model: default-studio-model
    entrypoints:
      model:
        base_url: http://127.0.0.1:9/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
        models: [default-studio-model, override-studio-model]
    capabilities: { sessions: supported, skills: supported }
"#,
    )
    .unwrap();
    let directory = Directory::new(ManifestSet {
        team,
        files: vec![],
    });
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "ses_model_fresh".into(),
            agent_id: "studio-api".into(),
            status: "open".into(),
            created_at: "2026-12-24T00:00:00Z".into(),
            updated_at: "2026-12-24T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let state = AppState::new(directory, store.clone(), "local", "127.0.0.1:0", None)
        .unwrap()
        .with_dcc_mcp_url(url)
        .unwrap();
    let app = router(state);

    let body = json!({
        "content": "render camera preview",
        "run_after": "2027-01-01T00:00:00Z",
        "context": {
            "kind": "dcc", "app": "blender",
            "attrs": {
                "gateway_session": A, "dcc_lock": A, "pid": 111,
                "requested_dcc_skill": "blender-camera"
            }
        }
    });
    let (status, first) = post(
        &app,
        "/api/v1/sessions/ses_model_fresh/runs",
        Some("pre-reset-key"),
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");

    // Simulate a first request that committed the task but failed before writing
    // `session_provenance:ses_model_fresh` (no `session.fresh_start` event yet).
    let (rev, _) = store
        .settings("session_provenance:ses_model_fresh")
        .await
        .unwrap();
    store
        .merge_settings(
            "session_provenance:ses_model_fresh",
            rev,
            json!({ "binding": Value::Null }),
        )
        .await
        .unwrap();

    gateway_state.a_installed.store(false, Ordering::SeqCst);
    let (status, repaired_replay) = post(
        &app,
        "/api/v1/sessions/ses_model_fresh/runs",
        Some("pre-reset-key"),
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{repaired_replay}");
    assert_eq!(repaired_replay["id"], first["id"]);

    let (status, prov) = get_json(&app, "/api/v1/sessions/ses_model_fresh/provenance").await;
    assert_eq!(status, StatusCode::OK, "{prov}");
    assert_eq!(prov["bound"], true, "{prov}");
    assert_eq!(prov["provenance"]["harness_id"], "model-api");
    assert_eq!(prov["provenance"]["model"], "default-studio-model");

    // Trigger Start Fresh (`POST /api/v1/sessions/{id}/reset`).
    let (status, reset) = post(
        &app,
        "/api/v1/sessions/ses_model_fresh/reset",
        None,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reset}");
    let (_, prov_after_reset) = get_json(&app, "/api/v1/sessions/ses_model_fresh/provenance").await;
    assert_eq!(prov_after_reset["bound"], false, "{prov_after_reset}");

    // Delayed retries of the pre-reset key (both while skill is unloaded and
    // while skill is loaded) replay the receipt without re-binding old provenance.
    for skill_installed in [false, true] {
        gateway_state
            .a_installed
            .store(skill_installed, Ordering::SeqCst);
        let (status, delayed) = post(
            &app,
            "/api/v1/sessions/ses_model_fresh/runs",
            Some("pre-reset-key"),
            body.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{delayed}");
        assert_eq!(delayed["id"], first["id"]);
        let (_, still_unbound) =
            get_json(&app, "/api/v1/sessions/ses_model_fresh/provenance").await;
        assert_eq!(
            still_unbound["bound"], false,
            "installed={skill_installed}: {still_unbound}"
        );
    }

    // A genuinely new post-reset turn binds its own post-reset model cleanly.
    let (status, fresh_turn) = post(
        &app,
        "/api/v1/sessions/ses_model_fresh/runs",
        Some("post-reset-key"),
        json!({
            "content": "fresh turn",
            "run_after": "2027-01-01T00:00:00Z",
            "options": { "model": "override-studio-model" }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{fresh_turn}");
    let (_, fresh_prov) = get_json(&app, "/api/v1/sessions/ses_model_fresh/provenance").await;
    assert_eq!(fresh_prov["bound"], true, "{fresh_prov}");
    assert_eq!(fresh_prov["provenance"]["model"], "override-studio-model");

    gateway_task.abort();
}

#[tokio::test]
async fn non_dcc_preflight_failure_does_not_replay_or_attach_parent_lineage() {
    let team: TeamManifest = serde_yaml::from_str(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: non-dcc-preflight
agents:
  - id: blender
    type: claude
    role: blender-3d-artist
    capabilities: { sessions: supported, acp: supported, skills: supported }
    entrypoints:
      acp:
        protocol: claude-cli
        command: ["echo", "blender"]
"#,
    )
    .unwrap();
    let directory = Directory::new(ManifestSet {
        team,
        files: vec![],
    });
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("preflight.db");
    let store = Arc::new(SqliteStore::open(&db_path).unwrap());
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "ses_preflight".into(),
            agent_id: "blender".into(),
            status: "open".into(),
            created_at: "2026-12-24T00:00:00Z".into(),
            updated_at: "2026-12-24T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let state = AppState::new(directory, store.clone(), "local", "127.0.0.1:0", None).unwrap();
    let app = router(state);

    // Upload a valid JPEG signature image so initial admission passes `images::validate_reference`.
    let (status, uploaded) = post(
        &app,
        "/api/v1/sessions/ses_preflight/images",
        None,
        json!({
            "name": "ref.jpg",
            "mime_type": "image/jpeg",
            "data": "/9j/2Q=="
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{uploaded}");
    let image_id = uploaded["id"].as_str().unwrap().to_owned();

    let (status, root) = post(
        &app,
        "/api/v1/sessions/ses_preflight/runs",
        Some("img-root"),
        json!({
            "content": "inspect image",
            "run_after": "2027-01-01T00:00:00Z",
            "context": {
                "kind": "other",
                "app": "viewer",
                "attrs": { "reference_image_id": image_id }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{root}");
    let root_id = root["id"].as_str().unwrap().to_owned();

    let (status, candidate_parent) = post(
        &app,
        "/api/v1/sessions/ses_preflight/runs",
        Some("other-root"),
        json!({
            "content": "parent",
            "run_after": "2027-01-01T00:00:00Z"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{candidate_parent}");

    // Delete the stored reference image so `images::validate_reference` fails on retry.
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute(
            "DELETE FROM workspace_settings WHERE key LIKE 'session-image:%'",
            [],
        )
        .unwrap();

    // Retrying the same key with a new `parent_run_id` must fail at reference validation
    // (404) without entering `replay_task` or attaching `candidate_parent` to `root_id`.
    let (status, refused) = post(
        &app,
        "/api/v1/sessions/ses_preflight/runs",
        Some("img-root"),
        json!({
            "content": "inspect image",
            "run_after": "2027-01-01T00:00:00Z",
            "parent_run_id": candidate_parent["id"],
            "context": {
                "kind": "other",
                "app": "viewer",
                "attrs": { "reference_image_id": image_id }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{refused}");
    assert!(store.run_parent(&root_id).await.unwrap().is_none());
}
