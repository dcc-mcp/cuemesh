//! Integration tests for CueMesh's lean **`super-agent`** MCP surface (`/mcp/super-agent`):
//! - Verifies `serverInfo.name == "super-agent"`, SEP-2640 skills extension, and routing instructions.
//! - Measures and asserts tool count (`<= 7`) and serialized tool-schema byte budget vs legacy `/mcp`.
//! - Exercises a complete zero-frontend headless lifecycle strictly over `/mcp/super-agent`:
//!   custom runtime discovery/probe/handshake preview -> native & external Jira issues ->
//!   structured `is:pr is:open` & `list_prs` queries -> `dry_run` & PolicyGuard `Needs You`
//!   approval -> named subagent spawn with `auto_create_issue` -> Deliverable Library video
//!   registration & interactive HTML Space publication -> read-only Feed & Gear evolution context.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::get;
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

const TEST_TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: super-agent-mcp-test
agents:
  - id: generalist
    type: generic
    role: general-coder
    tags: [coding]
    entrypoints:
      acp:
        command: ["codex", "app-server"]
        protocol: codex-app-server
        models: ["gpt-6.1-terra", "gpt-5.4"]
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app_with_profile(profile: &str) -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEST_TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile(profile, &set.team.plugins, &[], &[]).expect("profile");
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

async fn build_app() -> (axum::Router, tempfile::TempDir) {
    build_app_with_profile("superagent").await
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
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn rpc_call(app: &axum::Router, endpoint: &str, method: &str, params: Value) -> Value {
    let (status, body) = send_json(
        app,
        Method::POST,
        endpoint,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "RPC {endpoint} {method} failed: {body}"
    );
    assert!(
        body.get("error").is_none(),
        "RPC {endpoint} {method} returned error: {body}"
    );
    body["result"].clone()
}

async fn sa_tool(app: &axum::Router, name: &str, arguments: Value) -> Value {
    let res = rpc_call(
        app,
        "/mcp/super-agent",
        "tools/call",
        json!({ "name": name, "arguments": arguments }),
    )
    .await;
    assert_eq!(
        res["isError"],
        json!(false),
        "super-agent tool {name} failed: {res}"
    );
    res["structuredContent"].clone()
}

#[tokio::test]
async fn super_agent_mcp_cuts_schema_bloat_and_drives_full_headless_workflow() {
    let (app, _dir) = build_app().await;

    // 1. Agent Card advertises both legacy `/mcp` and lean `/mcp/super-agent`.
    let (status, card) = send_json(&app, Method::GET, "/.well-known/agent-card.json", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(card["mcpEndpoint"], json!("http://127.0.0.1:4318/mcp"));
    assert_eq!(
        card["superAgentMcpEndpoint"],
        json!("http://127.0.0.1:4318/mcp/super-agent")
    );

    // 2. GET /mcp/super-agent metadata + initialize identity & instructions.
    let (status, meta) = send_json(&app, Method::GET, "/mcp/super-agent", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(meta["name"], json!("super-agent"));
    assert_eq!(meta["mode"], json!("super-agent"));
    assert!(meta["toolCount"].as_u64().unwrap() <= 7);

    let init = rpc_call(
        &app,
        "/mcp/super-agent",
        "initialize",
        json!({ "protocolVersion": "2025-03-26" }),
    )
    .await;
    assert_eq!(init["serverInfo"]["name"], json!("super-agent"));
    let instructions = init["instructions"].as_str().unwrap_or("");
    assert!(instructions.contains("sa_discover"));
    assert!(instructions.contains("sa_issue"));
    assert!(instructions.contains("sa_library"));
    assert!(instructions.contains("dry_run"));
    assert!(init["capabilities"]["extensions"]["io.modelcontextprotocol/skills"].is_object());

    // 3. Measure tool count & schema byte budget vs legacy `/mcp`.
    let sa_tools = rpc_call(&app, "/mcp/super-agent", "tools/list", json!({})).await;
    let legacy_tools = rpc_call(&app, "/mcp", "tools/list", json!({})).await;
    let sa_arr = sa_tools["tools"].as_array().expect("sa tools array");
    let legacy_arr = legacy_tools["tools"]
        .as_array()
        .expect("legacy tools array");
    let sa_bytes = serde_json::to_vec(&sa_tools["tools"]).unwrap().len();
    let legacy_bytes = serde_json::to_vec(&legacy_tools["tools"]).unwrap().len();
    eprintln!(
        "[super-agent MCP budget] super-agent: {} tools ({} bytes) vs legacy /mcp: {} tools ({} bytes) -> {:.1}% reduction",
        sa_arr.len(),
        sa_bytes,
        legacy_arr.len(),
        legacy_bytes,
        (1.0 - (sa_bytes as f64 / legacy_bytes as f64)) * 100.0
    );
    assert!(
        sa_arr.len() <= 7,
        "expected <= 7 super-agent tools, got {}",
        sa_arr.len()
    );
    assert!(
        legacy_arr.len() >= 17,
        "expected legacy /mcp to remain populated, got {}",
        legacy_arr.len()
    );
    assert!(
        sa_bytes * 100 < legacy_bytes * 65,
        "expected super-agent tool schema ({sa_bytes}B) to be <65% of legacy /mcp ({legacy_bytes}B)"
    );

    // 4. SEP-2640 progressive skills work on `/mcp/super-agent`.
    let skills = rpc_call(&app, "/mcp/super-agent", "skills/list", json!({})).await;
    assert!(skills["skills"].is_array());

    // 5. Spin up standard Atlassian Jira REST API v3 mock server (nested `fields` + `issuetype` + `parent` + `/transitions`).
    let jira_router = axum::Router::new()
        .route("/", get(|| async { Json(json!({ "ok": true })) }))
        .route(
            "/rest/api/3/search",
            get(|| async {
                Json(json!({
                    "issues": [
                        {
                            "id": "10042",
                            "key": "ENG-42",
                            "fields": {
                                "summary": "Fix USD shader tangent export",
                                "description": {
                                    "type": "doc",
                                    "version": 1,
                                    "content": [{
                                        "type": "paragraph",
                                        "content": [{ "type": "text", "text": "Mirror UV tangents flip in Maya USD export" }]
                                    }]
                                },
                                "issuetype": { "name": "Task", "subtask": false, "hierarchyLevel": 0 },
                                "status": { "name": "In Progress" },
                                "priority": { "name": "High" },
                                "assignee": { "displayName": "Alice" },
                                "project": { "key": "ENG", "name": "Engine" },
                                "labels": ["usd", "maya"]
                            }
                        },
                        {
                            "id": "10043",
                            "key": "ENG-43",
                            "fields": {
                                "summary": "Add Maya USD tangent regression test",
                                "description": "Verify mirrored mesh tangent signs",
                                "issuetype": { "name": "Sub-task", "subtask": true, "hierarchyLevel": -1 },
                                "parent": { "id": "10042", "key": "ENG-42" },
                                "status": { "name": "To Do" },
                                "priority": { "name": "Medium" },
                                "assignee": { "displayName": "Bob" },
                                "project": { "key": "ENG", "name": "Engine" },
                                "labels": ["qa"]
                            }
                        }
                    ]
                }))
            }),
        )
        .route(
            "/rest/api/3/issue/{key}/transitions",
            get(|| async {
                Json(json!({
                    "transitions": [
                        { "id": "31", "name": "Done", "to": { "name": "Done" } }
                    ]
                }))
            })
            .post(|| async { StatusCode::NO_CONTENT }),
        );
    let jira_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let jira_addr = jira_listener.local_addr().unwrap();
    let jira_task = tokio::spawn(async move {
        let _ = axum::serve(jira_listener, jira_router).await;
    });

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "jira-live",
            "name": "Studio Jira",
            "kind": "work-tracker",
            "config": {
                "driver": "jira",
                "base_url": format!("http://{jira_addr}"),
                "project": "ENG"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // 6. Headless discovery: list, probe, and super-agent handshake preview via `sa_discover`.
    let runtimes = sa_tool(&app, "sa_discover", json!({ "action": "runtimes" })).await;
    assert_eq!(runtimes["count"], json!(1));

    let probed = sa_tool(
        &app,
        "sa_discover",
        json!({ "action": "probe_runtime", "runtime_id": "jira-live" }),
    )
    .await;
    assert_eq!(probed["health"]["status"], json!("online"));

    let handshake = sa_tool(
        &app,
        "sa_discover",
        json!({
            "action": "handshake_runtime",
            "runtime_id": "jira-live",
            "format": "codex_toml"
        }),
    )
    .await;
    assert_eq!(handshake["mode"], json!("super-agent"));
    assert_eq!(handshake["server_name"], json!("super-agent"));
    assert_eq!(handshake["applied"], json!(false));
    assert!(handshake["snippet"]
        .as_str()
        .unwrap()
        .contains("[mcp_servers.super-agent]"));
    assert!(handshake["snippet"]
        .as_str()
        .unwrap()
        .contains("/mcp/super-agent"));

    // 7. Issue Spine: create local issue, import Jira issue, link PR, test Orca/Linear queries.
    let local_iss = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "create",
            "title": "Audit Blender turntable render queue",
            "priority": "medium",
            "labels": ["blender"],
            "metadata": { "project": "TurntableLab", "sprint": "W50" }
        }),
    )
    .await;
    assert_eq!(local_iss["issue"]["key"], json!("CM-101"));
    assert_eq!(
        local_iss["issue"]["metadata"]["source_surface"],
        json!("mcp-super-agent")
    );

    let imported = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "import_external",
            "tracker_id": "jira-live",
            "external_id": "ENG-42"
        }),
    )
    .await;
    assert_eq!(imported["issue"]["key"], json!("CM-102"));
    assert_eq!(imported["issue"]["kind"], json!("task"));
    assert_eq!(imported["issue"]["raw_type"], json!("Task"));
    assert_eq!(imported["issue"]["folder"]["project"], json!("ENG"));

    // Import Jira Sub-task `ENG-43` (parent: `ENG-42`) -> auto-links to CueMesh `CM-102`!
    let imported_sub = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "import_external",
            "tracker_id": "jira-live",
            "external_id": "ENG-43"
        }),
    )
    .await;
    assert_eq!(imported_sub["issue"]["key"], json!("CM-103"));
    assert_eq!(imported_sub["issue"]["kind"], json!("subtask"));
    assert_eq!(imported_sub["issue"]["raw_type"], json!("Sub-task"));
    assert_eq!(imported_sub["issue"]["parent_key"], json!("CM-102"));

    // Verify `sa_issue(get)` exposes child `subtasks` array and JQL `type:subtask parent:CM-102` works!
    let parent_detail = sa_tool(&app, "sa_issue", json!({ "action": "get", "id": "CM-102" })).await;
    assert_eq!(parent_detail["subtasks"].as_array().unwrap().len(), 1);
    assert_eq!(parent_detail["subtasks"][0]["key"], json!("CM-103"));

    let subtask_query = sa_tool(
        &app,
        "sa_issue",
        json!({ "action": "list", "q": "is:subtask type:subtask parent:CM-102" }),
    )
    .await;
    assert_eq!(subtask_query["count"], json!(1));
    assert_eq!(subtask_query["items"][0]["key"], json!("CM-103"));

    let linked = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "link_pr",
            "id": "CM-102",
            "repo": "dcc-mcp/cuemesh",
            "number": 315,
            "title": "Fix Maya USD tangent mirror sign",
            "url": "https://github.com/dcc-mcp/cuemesh/pull/315",
            "branch": "fix/usd-tangent",
            "pr_status": "open",
            "ci_status": "passing"
        }),
    )
    .await;
    assert_eq!(linked["issue"]["linked_prs"][0]["number"], json!(315));

    // Orca/Linear structured query `is:pr is:open source:jira` matches ONLY CM-102.
    let filtered = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "list",
            "q": "is:pr is:open source:jira",
            "compact": true
        }),
    )
    .await;
    assert_eq!(filtered["count"], json!(1));
    assert_eq!(filtered["items"][0]["key"], json!("CM-102"));
    assert_eq!(filtered["items"][0]["pr_count"], json!(1));
    assert!(filtered["projects"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["name"] == "TurntableLab"));

    // First-class PR index (`sa_issue(action="list_prs")`).
    let prs = sa_tool(
        &app,
        "sa_issue",
        json!({ "action": "list_prs", "q": "is:pr is:open" }),
    )
    .await;
    assert_eq!(prs["count"], json!(1));
    assert_eq!(prs["items"][0]["issue_key"], json!("CM-102"));
    assert_eq!(prs["items"][0]["ci_status"], json!("passing"));

    // 8. Safe bidirectional sync: dry_run preview -> PolicyGuard -> Needs You -> approve -> execute.
    let dry = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "sync",
            "id": "CM-102",
            "direction": "push",
            "status": "Done",
            "dry_run": true
        }),
    )
    .await;
    assert_eq!(dry["push"]["plan"]["dry_run"], json!(true));
    assert_eq!(dry["push"]["executed"], json!(false));

    let gated = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "sync",
            "id": "CM-102",
            "direction": "push",
            "status": "Done",
            "dry_run": false
        }),
    )
    .await;
    assert_eq!(gated["push"]["status"], json!("requires_approval"));
    let approval_id = gated["push"]["approval_id"]
        .as_str()
        .expect("approval_id")
        .to_owned();

    let needs_you = sa_tool(&app, "sa_run", json!({ "action": "needs_you" })).await;
    assert!(needs_you["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["kind"] == "approval" && item["id"] == approval_id));

    let approved = sa_tool(
        &app,
        "sa_run",
        json!({
            "action": "approve",
            "approval_id": approval_id
        }),
    )
    .await;
    assert_eq!(approved["approval"]["status"], json!("approved"));

    let synced = sa_tool(
        &app,
        "sa_issue",
        json!({
            "action": "sync",
            "id": "CM-102",
            "direction": "push",
            "status": "Done",
            "dry_run": false,
            "approval_id": approval_id
        }),
    )
    .await;
    assert_eq!(synced["push"]["executed"], json!(true));
    assert_eq!(synced["push"]["result"]["api"], json!("jira-v3"));
    assert_eq!(synced["issue"]["status_state"], json!("done"));

    // 9. Named Subagent orchestration with `auto_create_issue` + `strict_model`.
    let spawned = sa_tool(
        &app,
        "sa_dispatch",
        json!({
            "action": "subagent_spawn",
            "label": "Laplace",
            "role": "qa-verifier",
            "task": "Verify USD tangent fix across Maya and Blender",
            "model": "gpt-6.1-terra",
            "effort": "high",
            "strict_model": true,
            "auto_create_issue": true
        }),
    )
    .await;
    let child_sid = spawned["subagent"]["session_id"]
        .as_str()
        .expect("subagent.session_id")
        .to_owned();
    assert_eq!(spawned["issue"]["key"], json!("CM-104"));

    let inspected = sa_tool(
        &app,
        "sa_dispatch",
        json!({
            "action": "subagent_inspect",
            "child_session_id": child_sid
        }),
    )
    .await;
    assert_eq!(inspected["subagent"]["label"], json!("Laplace"));
    assert_eq!(
        inspected["subagent"]["requested_model"],
        json!("gpt-6.1-terra")
    );
    assert_eq!(inspected["subagent"]["strict_model"], json!(true));

    // 10. Deliverable Library (video registration + search) & Interactive HTML Space.
    let reg = sa_tool(
        &app,
        "sa_library",
        json!({
            "action": "register_output",
            "session_id": child_sid,
            "title": "USD Tangent Turntable.mp4",
            "path": "/renders/usd_tangent_turntable.mp4",
            "issue_id": "CM-102",
            "turn_index": 3,
            "snippet": "Verified tangent normals after fix"
        }),
    )
    .await;
    assert_eq!(reg["output"]["kind"], json!("video"));
    assert_eq!(reg["output"]["issue_key"], json!("CM-102"));

    let found_videos = sa_tool(
        &app,
        "sa_library",
        json!({
            "action": "search_outputs",
            "kind": "video",
            "issue_id": "CM-102"
        }),
    )
    .await;
    assert_eq!(found_videos["count"], json!(1));
    assert_eq!(
        found_videos["items"][0]["title"],
        json!("USD Tangent Turntable.mp4")
    );

    let space = sa_tool(
        &app,
        "sa_library",
        json!({
            "action": "publish_space",
            "title": "QA Tangent Report",
            "html": "<!doctype html><html><body><h1>Pass</h1></body></html>"
        }),
    )
    .await;
    assert!(space["id"].as_str().is_some());
    let spaces = sa_tool(&app, "sa_library", json!({ "action": "list_spaces" })).await;
    assert!(!spaces["artifacts"].as_array().unwrap().is_empty());

    // 11. Read-only Context (Feed + Gear Evolution) + final `sa_discover(overview)`.
    let evo = sa_tool(&app, "sa_context", json!({ "action": "evolution_summary" })).await;
    assert!(evo.is_object());

    let feed = sa_tool(&app, "sa_context", json!({ "action": "feed_overview" })).await;
    assert!(feed.is_object());

    let overview = sa_tool(&app, "sa_discover", json!({ "action": "overview" })).await;
    assert_eq!(overview["issues"]["total"], json!(4));
    assert_eq!(
        overview["super_agent_mcp"],
        json!("http://127.0.0.1:4318/mcp/super-agent")
    );

    // 12. Legacy `/mcp` remains 100% backward compatible (superagent profile disables
    //     artifacts group on `/mcp`, so serverInfo.name is "cuemesh"; cuemesh_discover works).
    let legacy_init = rpc_call(
        &app,
        "/mcp",
        "initialize",
        json!({ "protocolVersion": "2025-03-26" }),
    )
    .await;
    assert!(matches!(
        legacy_init["serverInfo"]["name"].as_str(),
        Some("cuemesh" | "cuemesh-artifacts")
    ));
    let legacy_disc = rpc_call(
        &app,
        "/mcp",
        "tools/call",
        json!({ "name": "cuemesh_discover", "arguments": {} }),
    )
    .await;
    assert_eq!(legacy_disc["isError"], json!(false));

    jira_task.abort();
}

#[tokio::test]
async fn super_agent_mcp_profile_tool_gating_and_default_profile_budget() {
    // Default profile: 27 legacy tools vs 7 super-agent tools (>50% schema byte reduction).
    let (default_app, _dir1) = build_app_with_profile("default").await;
    let sa_default = rpc_call(&default_app, "/mcp/super-agent", "tools/list", json!({})).await;
    let leg_default = rpc_call(&default_app, "/mcp", "tools/list", json!({})).await;
    let sa_len = sa_default["tools"].as_array().unwrap().len();
    let leg_len = leg_default["tools"].as_array().unwrap().len();
    let sa_bytes = serde_json::to_vec(&sa_default["tools"]).unwrap().len();
    let leg_bytes = serde_json::to_vec(&leg_default["tools"]).unwrap().len();
    eprintln!(
        "[default profile MCP budget] super-agent: {sa_len} tools ({sa_bytes}B) vs legacy /mcp: {leg_len} tools ({leg_bytes}B) -> {:.1}% reduction",
        (1.0 - (sa_bytes as f64 / leg_bytes as f64)) * 100.0
    );
    assert_eq!(sa_len, 7);
    // The legacy surface now also advertises the scoped `read_tool_output`
    // reader alongside the 26 pre-existing default-profile tools.
    assert_eq!(leg_len, 27);
    let retained = leg_default["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "memory_records")
        .expect("the legacy profile includes the scoped retained-memory tool");
    assert_eq!(retained["annotations"]["readOnlyHint"], false);
    assert_eq!(retained["annotations"]["destructiveHint"], true);
    assert_eq!(
        retained["inputSchema"]["required"],
        json!(["agent_id", "op"])
    );
    assert!(!sa_default["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "memory_records"));
    assert!(
        sa_bytes * 2 < leg_bytes,
        "expected >50% schema byte savings vs default /mcp"
    );

    // Headless profile: omits `sa_dcc` -> strictly 6 tools.
    let (headless_app, _dir2) = build_app_with_profile("headless").await;
    let sa_headless = rpc_call(&headless_app, "/mcp/super-agent", "tools/list", json!({})).await;
    let headless_legacy = rpc_call(&headless_app, "/mcp", "tools/list", json!({})).await;
    assert_eq!(headless_legacy["tools"].as_array().unwrap().len(), 13);
    let headless_tools = sa_headless["tools"].as_array().unwrap();
    let headless_bytes = serde_json::to_vec(headless_tools).unwrap().len();
    eprintln!(
        "[headless profile MCP budget] super-agent: {} tools ({headless_bytes}B)",
        headless_tools.len()
    );
    assert_eq!(headless_tools.len(), 6);
    assert!(!headless_tools.iter().any(|t| t["name"] == "sa_dcc"));
}
