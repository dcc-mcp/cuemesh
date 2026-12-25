//! Integration tests for CueMesh's unified WorkTracker seam:
//! - `dcc-mcp-fpt` (DCC-MCP Gateway `shotgrid-crud` / `shotgrid-note`), CGWire Kitsu,
//!   Ynput AYON (with custom `status_map`), and self-hosted Multica drivers
//! - AYON canonical hierarchy (`WorkFolder`, `WorkProduct`, `WorkVersion`, `WorkStatusState`)
//! - Safe `dry_run: true` write previews + PolicyGuard `requires_approval` + durable approval retry
//! - One-click WorkItem -> SuperRun `dispatch` with live Linear-inspired `TrackerAgentSession`
//! - Orca-inspired `Needs You` unified inbox (`/api/v1/inbox/needs-you` & `cuemesh_tracker`)

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::{get, patch, post};
use axum::Json;
use cuemesh_core::Directory;
use cuemesh_manifest::profile::resolve_profile;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tower::ServiceExt;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: work-trackers-test
agents:
  - id: unreal-specialist
    type: claude
    role: lighting
    tags: [unreal, lighting]
    entrypoints:
      acp:
        command: ["claude"]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app() -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("profile");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
        .expect("state")
        .with_resolved_profile(resolved)
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(runtimes_dir);

    (router(state), dir)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn call_mcp_tool(app: &axum::Router, name: &str, arguments: Value) -> Value {
    let (status, resp) = send_json(
        app,
        Method::POST,
        "/mcp",
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "mcp failed: {resp}");
    assert_eq!(
        resp["result"]["isError"].as_bool().unwrap_or(false),
        false,
        "mcp tool error: {resp}"
    );
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .expect("mcp text content");
    serde_json::from_str(text).expect("mcp json payload")
}

#[tokio::test]
async fn unified_work_trackers_normalize_fpt_kitsu_ayon_multica_gate_writes_and_populate_needs_you()
{
    let (app, _dir) = build_app().await;

    // Spin up a single mock upstream HTTP server simulating:
    // - DCC-MCP Gateway (`dcc-mcp-fpt` shotgrid instance)
    // - CGWire Kitsu (Zou API)
    // - Ynput AYON REST API
    // - Self-hosted Multica API
    let mock_router = axum::Router::new()
        .route(
            "/v1/instances",
            get(|| async {
                Json(json!({
                    "instances": [
                        { "instance_id": "sg-main", "instance_short": "sg1", "dcc_type": "shotgrid", "status": "online" }
                    ]
                }))
            }),
        )
        .route(
            "/v1/call",
            post(|Json(body): Json<Value>| async move {
                let slug = body["tool_slug"].as_str().unwrap_or("");
                if slug.ends_with("shotgrid-crud__find_entities") {
                    Json(json!({
                        "entities": [
                            {
                                "id": 4821,
                                "content": "sh010 Unreal Lighting Retake",
                                "sg_status_list": "rtk",
                                "description": "Balance hero rim light and bloom.",
                                "project": { "id": 1, "name": "hero_film" },
                                "entity": { "type": "Shot", "id": 109, "name": "sh010" },
                                "step": { "name": "Unreal Lighting" },
                                "task_assignees": [{ "name": "artist-1" }],
                                "updated_at": "2026-12-16T06:00:00Z"
                            }
                        ]
                    }))
                } else if slug.ends_with("shotgrid-crud__update_entity") {
                    Json(json!({ "updated": true, "arguments": body["arguments"] }))
                } else if slug.ends_with("shotgrid-note__create_note") {
                    Json(json!({ "note_id": 9901, "arguments": body["arguments"] }))
                } else {
                    Json(json!({ "error": format!("unexpected slug {slug}") }))
                }
            }),
        )
        .route(
            "/api/data/user/tasks",
            get(|| async {
                Json(json!([
                    {
                        "id": "kitsu-t1",
                        "entity_name": "sh020",
                        "entity_type_name": "Shot",
                        "sequence_name": "sq010",
                        "project_name": "hero_film",
                        "task_type_name": "FX Houdini",
                        "task_status_short_name": "wfa",
                        "last_preview_file_id": "prev-42",
                        "last_preview_file_revision": 4,
                        "updated_at": "2026-12-16T06:10:00Z"
                    }
                ]))
            }),
        )
        .route(
            "/api/projects/hero_film/tasks",
            get(|| async {
                Json(json!([
                    {
                        "id": "ayon-t1",
                        "name": "rig_hero",
                        "label": "Hero Character Rig",
                        "taskType": "Rigging",
                        "status": "dir_check",
                        "folderId": "fld-9",
                        "folderPath": "/assets/chars/hero",
                        "folderType": "Asset",
                        "assignees": ["td-maya"],
                        "updatedAt": "2026-12-16T06:20:00Z"
                    }
                ]))
            }),
        )
        .route(
            "/api/v1/workspaces/ws-1/issues",
            get(|| async {
                Json(json!({
                    "items": [
                        {
                            "identifier": "ENG-42",
                            "title": "Fix USD exporter tangent mirror",
                            "status": "in_progress",
                            "priority": "high",
                            "updated_at": "2026-12-16T06:30:00Z"
                        }
                    ]
                }))
            }),
        )
        .route(
            "/v1/issues/ENG-42",
            patch(|Json(body): Json<Value>| async move { Json(json!({ "updated": body })) }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_base = format!("http://{mock_addr}");
    let mock_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_router).await;
    });

    // 1. Register all 4 private trackers cleanly via `/api/v1/custom-runtimes`.
    for spec in [
        json!({
            "id": "studio-fpt",
            "name": "Studio DCC-MCP FPT",
            "kind": "work-tracker",
            "config": { "driver": "dcc-mcp-fpt", "gateway_url": mock_base }
        }),
        json!({
            "id": "studio-kitsu",
            "name": "Studio Kitsu",
            "kind": "work-tracker",
            "config": { "driver": "kitsu", "base_url": mock_base }
        }),
        json!({
            "id": "studio-ayon",
            "name": "Studio AYON",
            "kind": "work-tracker",
            "config": {
                "driver": "ayon",
                "base_url": mock_base,
                "default_project": "hero_film",
                "status_map": { "dir_check": "review" }
            }
        }),
        json!({
            "id": "team-multica",
            "name": "Self-Hosted Multica",
            "kind": "work-tracker",
            "config": { "driver": "multica", "base_url": mock_base, "workspace_id": "ws-1" }
        }),
    ] {
        let (st, _) = send_json(&app, Method::POST, "/api/v1/custom-runtimes", Some(spec)).await;
        assert_eq!(st, StatusCode::CREATED);
    }

    // 2. Verify `cuemesh_tracker(action="list_trackers")` discovers all 4 trackers.
    let trackers = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({ "action": "list_trackers" }),
    )
    .await;
    assert_eq!(trackers["count"], json!(4));

    // 3. Query `dcc-mcp-fpt` -> AYON hierarchy + `status_state: "blocked"` + `dcc_app: "unreal"`.
    let fpt_items = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({ "action": "list_items", "tracker_id": "studio-fpt" }),
    )
    .await;
    assert_eq!(fpt_items["count"], json!(1));
    let fpt_item = &fpt_items["items"][0];
    assert_eq!(fpt_item["external_id"], json!("Task:4821"));
    assert_eq!(fpt_item["status_state"], json!("blocked"));
    assert_eq!(fpt_item["dcc_app"], json!("unreal"));
    assert_eq!(fpt_item["folder"]["path"], json!("/shot/sh010"));

    // 4. Query `kitsu` -> `status_state: "review"` + Kitsu preview representation attached!
    let (st, kitsu_items) = send_json(
        &app,
        Method::GET,
        "/api/v1/trackers/studio-kitsu/items",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(kitsu_items["items"][0]["status_state"], json!("review"));
    assert_eq!(kitsu_items["items"][0]["dcc_app"], json!("houdini"));
    assert_eq!(
        kitsu_items["items"][0]["products"][0]["latest_version"]["version"],
        json!(4)
    );

    // 5. Query `ayon` -> custom `status_map` maps `"dir_check"` -> `"review"` & preserves folder path.
    let (st, ayon_items) = send_json(
        &app,
        Method::GET,
        "/api/v1/trackers/studio-ayon/items",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ayon_items["items"][0]["status_state"], json!("review"));
    assert_eq!(
        ayon_items["items"][0]["folder"]["path"],
        json!("/assets/chars/hero")
    );

    // 6. Query `multica` -> normalizes `ENG-42` cleanly.
    let (st, multica_items) = send_json(
        &app,
        Method::GET,
        "/api/v1/trackers/team-multica/items",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(multica_items["items"][0]["external_id"], json!("ENG-42"));
    assert_eq!(
        multica_items["items"][0]["status_state"],
        json!("in_progress")
    );

    // 7. Safe write discipline: `transition` defaults to `dry_run: true` (zero mutation).
    let dry = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({
            "action": "transition",
            "tracker_id": "studio-fpt",
            "external_id": "Task:4821",
            "status": "rev"
        }),
    )
    .await;
    assert_eq!(dry["executed"], json!(false));
    assert_eq!(dry["plan"]["dry_run"], json!(true));
    assert_eq!(
        dry["plan"]["changes"]["normalized_status_state"],
        json!("review")
    );

    // 8. `dry_run: false` triggers PolicyGuard `requires_approval` and surfaces in Orca `Needs You` inbox!
    let gated = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({
            "action": "transition",
            "tracker_id": "studio-fpt",
            "external_id": "Task:4821",
            "status": "rev",
            "dry_run": false
        }),
    )
    .await;
    assert_eq!(gated["status"], json!("requires_approval"));
    let approval_id = gated["approval_id"]
        .as_str()
        .expect("approval_id")
        .to_owned();

    let needs_you = call_mcp_tool(&app, "cuemesh_tracker", json!({ "action": "needs_you" })).await;
    assert!(needs_you["counts"]["approvals"].as_u64().unwrap() >= 1);
    assert!(needs_you["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["kind"] == "approval" && item["id"] == approval_id));

    // 9. Approve via `/api/v1/approvals/{id}` and retry `dry_run: false` with `approval_id` -> executes!
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/approvals/{approval_id}"),
        Some(json!({ "decision": "allow" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let executed = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({
            "action": "transition",
            "tracker_id": "studio-fpt",
            "external_id": "Task:4821",
            "status": "rev",
            "dry_run": false,
            "approval_id": approval_id
        }),
    )
    .await;
    assert_eq!(executed["executed"], json!(true));
    assert_eq!(executed["result"]["updated"], json!(true));

    // 10. One-click `dispatch` binds a Linear-inspired `TrackerAgentSession` onto `Task:4821`!
    let dispatched = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({
            "action": "dispatch",
            "tracker_id": "studio-fpt",
            "external_id": "Task:4821",
            "instruction": "Inspect rim light intensity and prepare preview."
        }),
    )
    .await;
    assert_eq!(dispatched["agent_session"]["state"], json!("working"));
    assert_eq!(
        dispatched["agent_session"]["agent_id"],
        json!("unreal-specialist")
    );

    // Subsequent `list_items` hydrates `agent_session` live on the returned `WorkItem`!
    let refreshed = call_mcp_tool(
        &app,
        "cuemesh_tracker",
        json!({ "action": "list_items", "tracker_id": "studio-fpt" }),
    )
    .await;
    assert_eq!(
        refreshed["items"][0]["agent_session"]["agent_id"],
        json!("unreal-specialist")
    );

    mock_handle.abort();
}
