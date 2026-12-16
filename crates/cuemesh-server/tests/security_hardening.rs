//! Security and data-integrity regression tests covering:
//! - Host-admin authorization on host-global `/api/v1/custom-runtimes/*` & MCP runtime discovery (CWE-862)
//! - Account-scoped isolation of Space `file_path` host file reads (CWE-73)
//! - Revision-checked snapshot replacement (`PATCH /api/v1/issues/{id}` clearing optional fields)
//! - Dry-run issue sync immutability + binding sync-direction enforcement
//! - Write-bound, single-use PolicyGuard approvals + immutable durable approval decisions
//! - Non-canonical `.yml` runtime file cleanup on DELETE
//! - Jira direct `GET /rest/api/3/issue/{key}` lookup + strict 404/405 fallback on transitions
//! - Subagent pre-spawn `issue_id` validation + implicit parent `idempotency_key` reuse

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::{get, patch};
use axum::Json;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tower::ServiceExt;

const HARDENING_TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: hardening-test
agents:
  - id: generalist
    type: generic
    role: general-coder
    tags: [coding]
    entrypoints:
      acp:
        command: ["echo"]
        protocol: codex-app-server
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn send_json_with_auth(
    app: &axum::Router,
    method: Method,
    uri: &str,
    auth: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = auth {
        builder = builder.header("Authorization", tok);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

async fn call_sa_mcp(
    app: &axum::Router,
    auth: Option<&str>,
    name: &str,
    arguments: Value,
) -> Value {
    let (status, body) = send_json_with_auth(
        app,
        Method::POST,
        "/mcp/super-agent",
        auth,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "mcp http error: {body}");
    body
}

#[tokio::test]
async fn isolated_account_cannot_access_host_runtimes_or_read_host_files_via_spaces() {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    let accounts_dir = dir.path().join("accounts");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::create_dir_all(&runtimes_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), HARDENING_TEAM_YAML).unwrap();

    // Non-canonical `.yml` runtime file declaring a different `id`.
    fs::write(
        runtimes_dir.join("studio.yml"),
        r#"
id: review-box
name: Studio Review Box
kind: model-api
enabled: true
direction: outbound
auth_mode: none
config:
  base_url: http://127.0.0.1:19999/v1
  model: review-v1
"#,
    )
    .unwrap();

    // A sensitive host file that an isolated account must NOT be able to ingest.
    let secret_host_file = dir.path().join("host-secret.html");
    fs::write(&secret_host_file, "<html><body>TOP_SECRET_HOST_DATA</body></html>").unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let owner_token = "owner-hardening-token-12345";
    let state = AppState::new(
        Directory::new(set),
        store,
        "local",
        "127.0.0.1:4318",
        Some(owner_token.to_owned()),
    )
    .expect("state")
    .with_manifest_directory(manifest_dir)
    .with_runtimes_directory(runtimes_dir.clone())
    .with_accounts_directory(accounts_dir);

    let app = router(state);
    let owner_auth = format!("Bearer {owner_token}");

    // Create an isolated account.
    let (st, created) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/accounts",
        Some(&owner_auth),
        Some(json!({ "id": "tenant-alice" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");
    let alice_auth = format!("Bearer {}", created["token"].as_str().unwrap());

    // 1. Owner CAN list, read, and delete the non-canonical `studio.yml` runtime.
    let (st, owner_list) = send_json_with_auth(
        &app,
        Method::GET,
        "/api/v1/custom-runtimes",
        Some(&owner_auth),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{owner_list}");
    assert_eq!(owner_list["count"], json!(1));

    // 2. Isolated account receives 403 Forbidden on ALL host runtime registry routes.
    for (method, uri, body) in [
        (Method::GET, "/api/v1/custom-runtimes", None),
        (Method::GET, "/api/v1/custom-runtimes/review-box", None),
        (Method::POST, "/api/v1/custom-runtimes/review-box/probe", None),
        (
            Method::POST,
            "/api/v1/custom-runtimes/review-box/handshake",
            Some(json!({ "apply": false })),
        ),
        (Method::DELETE, "/api/v1/custom-runtimes/review-box", None),
    ] {
        let (st, _) =
            send_json_with_auth(&app, method.clone(), uri, Some(&alice_auth), body).await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "isolated account must be forbidden on {method} {uri}"
        );
    }

    // 3. Isolated account is also denied `sa_discover(runtimes)` on `/mcp/super-agent`.
    let mcp_runtimes = call_sa_mcp(
        &app,
        Some(&alice_auth),
        "sa_discover",
        json!({ "action": "runtimes" }),
    )
    .await;
    assert_eq!(mcp_runtimes["result"]["isError"], json!(true), "{mcp_runtimes}");

    // 4. Isolated account cannot read host files via `publish_space` (MCP) or `POST /api/v1/artifacts` (REST).
    let mcp_file_pub = call_sa_mcp(
        &app,
        Some(&alice_auth),
        "sa_library",
        json!({
            "action": "publish_space",
            "title": "Exfil",
            "file_path": secret_host_file.to_string_lossy()
        }),
    )
    .await;
    assert_eq!(mcp_file_pub["result"]["isError"], json!(true), "{mcp_file_pub}");

    let (st_rest, _) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/artifacts",
        Some(&alice_auth),
        Some(json!({
            "title": "Exfil REST",
            "file_path": secret_host_file.to_string_lossy()
        })),
    )
    .await;
    assert_eq!(st_rest, StatusCode::FORBIDDEN);

    // Inline HTML publication still works cleanly inside the isolated account's own store.
    let mcp_inline_pub = call_sa_mcp(
        &app,
        Some(&alice_auth),
        "sa_library",
        json!({
            "action": "publish_space",
            "title": "Safe Inline",
            "html": "<!doctype html><html><body>Hello Alice</body></html>"
        }),
    )
    .await;
    assert_ne!(
        mcp_inline_pub["result"]["isError"],
        json!(true),
        "inline space publish must succeed for isolated account: {mcp_inline_pub}"
    );

    // 5. Owner deleting `review-box` actually removes `studio.yml` so subsequent GET is 404.
    let (st_del, del_body) = send_json_with_auth(
        &app,
        Method::DELETE,
        "/api/v1/custom-runtimes/review-box",
        Some(&owner_auth),
        None,
    )
    .await;
    assert_eq!(st_del, StatusCode::OK, "{del_body}");
    assert!(!runtimes_dir.join("studio.yml").exists());
    let (st_after, _) = send_json_with_auth(
        &app,
        Method::GET,
        "/api/v1/custom-runtimes/review-box",
        Some(&owner_auth),
        None,
    )
    .await;
    assert_eq!(st_after, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn issue_snapshot_clearing_dry_run_sync_write_bound_approvals_and_jira_strict_fallback() {
    // Mock Jira v3 server tracking exact calls to verify:
    // - Direct GET /rest/api/3/issue/{key} works for items outside /search page
    // - Non-matching Jira transition does NOT fall back to flat PATCH /items/{key}
    // - Write-bound single-use approval blocks payload tampering & replay
    let flat_patch_hits = Arc::new(AtomicUsize::new(0));
    let v3_transition_hits = Arc::new(AtomicUsize::new(0));
    let flat_counter = flat_patch_hits.clone();
    let v3_counter = v3_transition_hits.clone();

    let jira_mock = axum::Router::new()
        .route(
            "/rest/api/3/search",
            get(|| async { Json(json!({ "issues": [] })) }),
        )
        .route(
            "/rest/api/3/issue/PIPE-999",
            get(|| async {
                Json(json!({
                    "id": "99999",
                    "key": "PIPE-999",
                    "fields": {
                        "summary": "Beyond first search page",
                        "issuetype": { "name": "Task", "subtask": false },
                        "status": { "name": "To Do" },
                        "project": { "key": "PIPE" }
                    }
                }))
            }),
        )
        .route(
            "/rest/api/3/issue/PIPE-999/transitions",
            get(|| async {
                Json(json!({
                    "transitions": [
                        { "id": "31", "name": "In Review", "to": { "name": "In Review" } }
                    ]
                }))
            })
            .post(move || {
                let c = v3_counter.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    StatusCode::NO_CONTENT
                }
            }),
        )
        .route(
            "/items/PIPE-999",
            patch(move || {
                let c = flat_counter.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Json(json!({ "ok": true }))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, jira_mock).await.unwrap();
    });
    let jira_base = format!("http://127.0.0.1:{}", addr.port());

    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), HARDENING_TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
        .expect("state")
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(runtimes_dir);
    let app = router(state);

    // Register mock Jira tracker.
    let (st, _) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        None,
        Some(json!({
            "id": "studio-jira",
            "name": "Studio Jira",
            "kind": "work-tracker",
            "enabled": true,
            "direction": "bidirectional",
            "auth_mode": "none",
            "config": {
                "driver": "jira",
                "base_url": jira_base
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // 1. Direct GET /rest/api/3/issue/PIPE-999 succeeds even though /search returns [].
    let (st, imported) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        None,
        Some(json!({
            "tracker_id": "studio-jira",
            "external_id": "PIPE-999",
            "sync_direction": "pull"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{imported}");
    let issue_key = imported["issue"]["key"].as_str().unwrap().to_owned();

    // 2. PATCH clears assignee (`{"assignee": ""}`) and subsequent GET reflects absence (replace_settings).
    let (st, _) = send_json_with_auth(
        &app,
        Method::PATCH,
        &format!("/api/v1/issues/{issue_key}"),
        None,
        Some(json!({ "assignee": "alice" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, patched) = send_json_with_auth(
        &app,
        Method::PATCH,
        &format!("/api/v1/issues/{issue_key}"),
        None,
        Some(json!({ "assignee": "", "status": "in_progress" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{patched}");
    assert!(patched["issue"].get("assignee").is_none());

    let (st, fetched_before) = send_json_with_auth(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{issue_key}"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        fetched_before["issue"].get("assignee").is_none(),
        "cleared assignee must remain absent after replace_settings: {fetched_before}"
    );

    // 3. Pull-only binding rejects explicit push direction.
    let (st_push_denied, _) = send_json_with_auth(
        &app,
        Method::POST,
        &format!("/api/v1/issues/{issue_key}/sync"),
        None,
        Some(json!({ "direction": "push", "dry_run": true })),
    )
    .await;
    assert_eq!(st_push_denied, StatusCode::BAD_REQUEST);

    // 4. Pull dry_run preview leaves stored issue status & updated_at completely unchanged.
    let (st_preview, preview_body) = send_json_with_auth(
        &app,
        Method::POST,
        &format!("/api/v1/issues/{issue_key}/sync"),
        None,
        Some(json!({ "dry_run": true })),
    )
    .await;
    assert_eq!(st_preview, StatusCode::OK, "{preview_body}");
    assert_eq!(preview_body["direction"], json!("pull"));
    let (_, fetched_after) = send_json_with_auth(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{issue_key}"),
        None,
        None,
    )
    .await;
    assert_eq!(
        fetched_after["issue"]["raw_status"],
        fetched_before["issue"]["raw_status"],
        "dry_run pull must not mutate stored status"
    );
    assert_eq!(
        fetched_after["issue"]["updated_at"],
        fetched_before["issue"]["updated_at"],
        "dry_run pull must not mutate updated_at"
    );

    // 5. Write-bound, single-use PolicyGuard approval:
    //    Request transition to "In Review" -> receives approval_id.
    let (st, gate) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({ "status": "In Review", "dry_run": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gate}");
    assert_eq!(gate["status"], json!("requires_approval"));
    let approval_id = gate["approval_id"].as_str().unwrap().to_owned();

    // Approve via MCP `sa_run(approve)`.
    let approved = call_sa_mcp(
        &app,
        None,
        "sa_run",
        json!({ "action": "approve", "approval_id": approval_id }),
    )
    .await;
    assert_ne!(approved["result"]["isError"], json!(true), "{approved}");

    // Second decision on the same durable approval MUST fail.
    let second_decision = call_sa_mcp(
        &app,
        None,
        "sa_run",
        json!({ "action": "deny", "approval_id": approval_id }),
    )
    .await;
    assert_eq!(
        second_decision["result"]["isError"],
        json!(true),
        "cannot overwrite already-decided durable approval: {second_decision}"
    );

    // Tampered payload ("Done" instead of approved "In Review") MUST fail.
    let (st_tampered, _) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({
            "status": "Done",
            "dry_run": false,
            "approval_id": approval_id
        })),
    )
    .await;
    assert_eq!(st_tampered, StatusCode::BAD_REQUEST);
    assert_eq!(v3_transition_hits.load(Ordering::SeqCst), 0);

    // Exact approved write succeeds once.
    let (st_exec, exec_body) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({
            "status": "In Review",
            "dry_run": false,
            "approval_id": approval_id
        })),
    )
    .await;
    assert_eq!(st_exec, StatusCode::OK, "{exec_body}");
    assert_eq!(exec_body["executed"], json!(true));
    assert_eq!(v3_transition_hits.load(Ordering::SeqCst), 1);

    // Replaying the same consumed approval_id a second time MUST fail!
    let (st_replay, _) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({
            "status": "In Review",
            "dry_run": false,
            "approval_id": approval_id
        })),
    )
    .await;
    assert_eq!(st_replay, StatusCode::BAD_REQUEST);
    assert_eq!(v3_transition_hits.load(Ordering::SeqCst), 1);

    // 6. Jira transition with no matching status returns 400 and NEVER falls back to flat PATCH /items/{key}.
    let (st_g2, gate2) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({ "status": "NonexistentStatus", "dry_run": false })),
    )
    .await;
    assert_eq!(st_g2, StatusCode::OK);
    let apr2 = gate2["approval_id"].as_str().unwrap().to_owned();
    let _ = call_sa_mcp(
        &app,
        None,
        "sa_run",
        json!({ "action": "approve", "approval_id": apr2 }),
    )
    .await;
    let (st_nomatch, _) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/trackers/studio-jira/items/PIPE-999/transition",
        None,
        Some(json!({
            "status": "NonexistentStatus",
            "dry_run": false,
            "approval_id": apr2
        })),
    )
    .await;
    assert_eq!(st_nomatch, StatusCode::BAD_REQUEST);
    assert_eq!(
        flat_patch_hits.load(Ordering::SeqCst),
        0,
        "must not fall back to flat PATCH when Jira v3 returned 200 with no matching transition"
    );

    // 7. Subagent spawn validates nonexistent explicit issue_id BEFORE spawning,
    //    and reuses implicit parent when `key` is repeated without `parent_session_id`.
    let bad_spawn = call_sa_mcp(
        &app,
        None,
        "sa_dispatch",
        json!({
            "action": "subagent_spawn",
            "agent_id": "generalist",
            "label": "Ghost",
            "task": "Should fail pre-spawn check",
            "issue_id": "CM-999999",
            "auto_create_issue": false
        }),
    )
    .await;
    assert_eq!(
        bad_spawn["result"]["isError"],
        json!(true),
        "nonexistent explicit issue_id must fail pre-spawn: {bad_spawn}"
    );

    let first_spawn = call_sa_mcp(
        &app,
        None,
        "sa_dispatch",
        json!({
            "action": "subagent_spawn",
            "agent_id": "generalist",
            "label": "IdemWorker",
            "task": "First keyed spawn without parent_session_id",
            "key": "implicit-idem-01"
        }),
    )
    .await;
    assert_ne!(first_spawn["result"]["isError"], json!(true), "{first_spawn}");
    let first_payload: Value =
        serde_json::from_str(first_spawn["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap();
    assert_eq!(first_payload["reused"], json!(false));

    let retry_spawn = call_sa_mcp(
        &app,
        None,
        "sa_dispatch",
        json!({
            "action": "subagent_spawn",
            "agent_id": "generalist",
            "label": "IdemWorker",
            "task": "First keyed spawn without parent_session_id",
            "key": "implicit-idem-01"
        }),
    )
    .await;
    assert_ne!(retry_spawn["result"]["isError"], json!(true), "{retry_spawn}");
    let retry_payload: Value =
        serde_json::from_str(retry_spawn["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap();
    assert_eq!(
        retry_payload["reused"],
        json!(true),
        "retry with same key and omitted parent_session_id must reuse implicit parent: {retry_payload}"
    );
    assert_eq!(
        retry_payload["parent_session_id"],
        first_payload["parent_session_id"]
    );
    assert_eq!(
        retry_payload["subagent"]["session_id"],
        first_payload["subagent"]["session_id"]
    );
}
