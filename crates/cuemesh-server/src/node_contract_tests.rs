//! Regression coverage for scoped execution-node selection and owner-only approvals.
//!
//! Shell and sandbox node adapters are supplied by the node lifecycle; these
//! tests pin the CueMesh-side contract that a remote workspace never falls back
//! to local execution and that only an authenticated owner can decide approvals.
//! All requests go through the real `authenticate` middleware with an explicit
//! API token so no implicit loopback owner can mask a missing role check.

use crate::{router, AppState};
use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use cuemesh_core::{ApprovalRecord, Directory};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const OWNER_TOKEN: &str = "context-owner-token";

async fn insert_running_task(state: &AppState, run_id: &str) {
    let ts = crate::now();
    let lease_until = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    let session = crate::SessionRecord {
        id: "session_gate".into(),
        agent_id: "default".into(),
        status: "open".into(),
        created_at: ts.clone(),
        updated_at: ts.clone(),
        closed_at: None,
    };
    state.store.upsert_session(&session).await.unwrap();
    state
        .store
        .upsert_task(&crate::TaskRecord {
            id: run_id.into(),
            session_id: Some("session_gate".into()),
            agent_id: "default".into(),
            kind: "prompt".into(),
            source: "test".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            options_json: None,
            context: None,
            prompt: "verify run approval".into(),
            status: "running".into(),
            attempts: 1,
            max_attempts: 3,
            run_after: ts.clone(),
            lease_until: Some(lease_until),
            lease_owner: Some("test-worker".into()),
            lease_generation: 0,
            last_error: None,
            waiting_reason: None,
            notification: None,
            created_at: ts.clone(),
            updated_at: ts.clone(),
            completed_at: None,
        })
        .await
        .unwrap();
}

async fn fixture() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: []\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet::load(dir.path()).unwrap()),
        store,
        "local",
        "127.0.0.1:0",
        Some(OWNER_TOKEN.to_owned()),
    )
    .unwrap()
    .with_manifest_directory(dir.path().to_owned())
    .with_accounts_directory(dir.path().join("accounts"));
    (dir, state)
}

async fn pending_approval(state: &AppState, id: &str) {
    state
        .store
        .upsert_approval(&ApprovalRecord {
            id: id.into(),
            session_id: None,
            run_id: None,
            status: "pending".into(),
            summary: "export scene".into(),
            created_at: crate::now(),
            decided_at: None,
            decided_by: None,
        })
        .await
        .unwrap();
}

async fn mcp_call(
    app: &axum::Router,
    endpoint: &str,
    token: &str,
    tool: &str,
    args: Value,
) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": "1",
        "method": "tools/call",
        "params": { "name": tool, "arguments": args }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(endpoint)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "token={token}");
    let bytes = to_bytes(resp.into_body(), 1_048_576).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn agent_cannot_self_approve_via_mcp_or_http() {
    let (_dir, state) = fixture().await;
    pending_approval(&state, "apr_human_gate").await;

    let app = router(state.clone());
    // Isolated account credentials are agent-facing and must not decide approvals.
    let (_account, agent_token) = state
        .accounts
        .create_account(
            "assistant-agent",
            None,
            std::collections::BTreeMap::new(),
            false,
        )
        .unwrap();
    let args = json!({
        "action": "decide",
        "approval_id": "apr_human_gate",
        "decision": "allow",
        "decided_by": "self-approved-agent"
    });
    let res = mcp_call(&app, "/mcp", &agent_token, "cuemesh_approve", args).await;
    assert_eq!(res["result"]["isError"], true, "unexpected response: {res}");
    assert!(
        res.to_string().contains("forbidden"),
        "unexpected response: {res}"
    );

    let still_pending = state
        .store
        .get_approval("apr_human_gate")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_pending.status, "pending");
    assert_eq!(still_pending.decided_by, None);

    let http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/approvals/apr_human_gate")
                .header(header::AUTHORIZATION, format!("Bearer {agent_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"decision": "allow"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        state
            .store
            .get_approval("apr_human_gate")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );

    // Owner decision succeeds and records the authenticated principal, not a
    // caller-supplied actor.
    let res = mcp_call(
        &app,
        "/mcp",
        OWNER_TOKEN,
        "cuemesh_approve",
        json!({
            "action": "decide",
            "approval_id": "apr_human_gate",
            "decision": "allow",
            "decided_by": "spoofed-actor"
        }),
    )
    .await;
    assert_eq!(
        res["result"]["isError"], false,
        "unexpected response: {res}"
    );
    let decided = &res["result"]["structuredContent"]["approval"];
    assert_eq!(decided["status"], "approved");
    assert_eq!(decided["decided_by"], "local-owner");
}

#[tokio::test]
async fn agent_cannot_resolve_run_approval_via_http_or_super_agent() {
    let (_dir, state) = fixture().await;
    let (_account, agent_token) = state
        .accounts
        .create_account(
            "assistant-agent",
            None,
            std::collections::BTreeMap::new(),
            false,
        )
        .unwrap();
    let app = router(state.clone());

    // Register a pending run approval so the runtime route exercises the owner gate.
    let mut rx = state
        .pending_run_approvals
        .register_test_approval("run_gate", "appr_gate")
        .await;

    let http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/runs/run_gate/approvals/appr_gate")
                .header(header::AUTHORIZATION, format!("Bearer {agent_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"option_id": "allow_once"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http.status(), StatusCode::FORBIDDEN);
    assert!(rx.try_recv().is_err(), "approval must remain pending");

    // Super-agent `sa_run` forwards to `cuemesh_approve`; it must enforce the same gate.
    let res = mcp_call(
        &app,
        "/mcp/super-agent",
        &agent_token,
        "sa_run",
        json!({ "action": "approve", "run_id": "run_gate", "approval_id": "appr_gate" }),
    )
    .await;
    assert_eq!(res["result"]["isError"], true, "unexpected response: {res}");
    assert!(
        res.to_string().contains("forbidden"),
        "unexpected response: {res}"
    );
    assert!(rx.try_recv().is_err(), "approval must remain pending");

    let inspect = state
        .pending_run_approvals
        .peek_for_call("session_gate", None)
        .await;
    assert_eq!(inspect.unwrap().approval_id, "appr_gate");
}

#[tokio::test]
async fn owner_can_resolve_isolated_account_run_approval_via_http_and_mcp() {
    let (_dir, state) = fixture().await;
    let app = router(state.clone());
    let (account, agent_token) = state
        .accounts
        .create_account("run-agent", None, std::collections::BTreeMap::new(), false)
        .unwrap();
    let app_scope = state.for_account_id(&account.id).await.unwrap();
    let mut http_rx = app_scope
        .pending_run_approvals
        .register_test_approval("run_isolated_http", "appr_isolated_http")
        .await;
    insert_running_task(&app_scope, "run_isolated_http").await;
    let mcp_rx = app_scope
        .pending_run_approvals
        .register_test_approval("run_isolated_mcp", "appr_isolated_mcp")
        .await;
    insert_running_task(&app_scope, "run_isolated_mcp").await;

    // Isolated account credentials cannot self-resolve their own run approval.
    let http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/runs/run_isolated_http/approvals/appr_isolated_http")
                .header(header::AUTHORIZATION, format!("Bearer {agent_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"option_id": "allow_once", "account_id": account.id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http.status(), StatusCode::FORBIDDEN);
    assert!(http_rx.try_recv().is_err(), "approval must remain pending");

    // Owner can resolve the isolated runtime approval via explicit `account_id`.
    let http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/runs/run_isolated_http/approvals/appr_isolated_http")
                .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"option_id": "allow_once", "account_id": account.id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = http.status();
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(http.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(status, StatusCode::OK, "status={status} body={body}");
    assert_eq!(body["status"], "resolved", "{body}");
    assert_eq!(http_rx.await.unwrap().option_id, "allow_once");

    let res = mcp_call(
        &app,
        "/mcp",
        OWNER_TOKEN,
        "cuemesh_approve",
        json!({
            "action": "decide",
            "run_id": "run_isolated_mcp",
            "approval_id": "appr_isolated_mcp",
            "option_id": "allow_once",
            "account_id": account.id
        }),
    )
    .await;
    assert_eq!(
        res["result"]["isError"], false,
        "unexpected response: {res}"
    );
    assert_eq!(mcp_rx.await.unwrap().option_id, "allow_once");
}

#[tokio::test]
async fn owner_can_decide_isolated_account_approval_via_http_and_mcp() {
    let (_dir, state) = fixture().await;
    let app = router(state.clone());
    let (account, agent_token) = state
        .accounts
        .create_account(
            "approved-agent",
            None,
            std::collections::BTreeMap::new(),
            false,
        )
        .unwrap();
    let scoped = state.for_account_id(&account.id).await.unwrap();
    pending_approval(&scoped, "apr_isolated_http").await;
    pending_approval(&scoped, "apr_isolated_mcp").await;

    // Agent credentials still cannot decide their own isolated approval.
    let res = mcp_call(
        &app,
        "/mcp",
        &agent_token,
        "cuemesh_approve",
        json!({
            "action": "decide",
            "approval_id": "apr_isolated_http",
            "decision": "allow"
        }),
    )
    .await;
    assert_eq!(res["result"]["isError"], true, "unexpected response: {res}");
    assert_eq!(
        scoped
            .store
            .get_approval("apr_isolated_http")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );

    // Without an explicit account scope, the owner cannot see the isolated record.
    let missing = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/approvals/apr_isolated_http")
                .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"decision": "allow"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // Owner resolves via explicit `account_id` over HTTP.
    let http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/approvals/apr_isolated_http")
                .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"decision": "allow", "account_id": account.id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http.status(), StatusCode::OK);
    let decided = scoped
        .store
        .get_approval("apr_isolated_http")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decided.status, "approved");
    assert_eq!(decided.decided_by.as_deref(), Some("local-owner"));

    // Owner resolves the same scope over MCP `cuemesh_approve`.
    let res = mcp_call(
        &app,
        "/mcp",
        OWNER_TOKEN,
        "cuemesh_approve",
        json!({
            "action": "decide",
            "approval_id": "apr_isolated_mcp",
            "decision": "allow",
            "account_id": account.id
        }),
    )
    .await;
    assert_eq!(
        res["result"]["isError"], false,
        "unexpected response: {res}"
    );
    assert_eq!(
        res["result"]["structuredContent"]["approval"]["decided_by"],
        "local-owner"
    );
    assert_eq!(
        scoped
            .store
            .get_approval("apr_isolated_mcp")
            .await
            .unwrap()
            .unwrap()
            .status,
        "approved"
    );

    // Owner `list` respects the same `account_id` scope and owner gate.
    let denied = mcp_call(
        &app,
        "/mcp",
        &agent_token,
        "cuemesh_approve",
        json!({"action": "list", "account_id": account.id}),
    )
    .await;
    assert_eq!(
        denied["result"]["isError"], true,
        "unexpected response: {denied}"
    );
    let listed = mcp_call(
        &app,
        "/mcp",
        OWNER_TOKEN,
        "cuemesh_approve",
        json!({"action": "list", "account_id": account.id}),
    )
    .await;
    assert_eq!(
        listed["result"]["isError"], false,
        "unexpected response: {listed}"
    );
    let approvals = listed["result"]["structuredContent"]["approvals"]
        .as_array()
        .unwrap();
    assert!(approvals
        .iter()
        .any(|item| item["id"] == "apr_isolated_http" && item["status"] == "approved"));
    assert!(approvals
        .iter()
        .any(|item| item["id"] == "apr_isolated_mcp" && item["status"] == "approved"));
}

#[tokio::test]
async fn local_worker_enforces_node_contract_on_all_direct_entries() {
    use crate::relay::mesh::{dispatch_mesh_task, execute_local_mesh_request};

    let (_dir, state) = fixture().await;
    let req: cuemesh_core::mesh::MeshDispatchRequest = serde_json::from_value(json!({
        "target_node": "local",
        "goal": "inspect scene",
        "execution_node": "sandbox:win-sandbox-1",
        "workspace": "/task-owned/workspace",
    }))
    .unwrap();

    let direct = execute_local_mesh_request(&state, &req, "local".into(), None).await;
    assert_eq!(direct.status, "execution_node_unavailable");
    assert_eq!(direct.execution_node.as_deref(), Some("local"));
    assert_eq!(direct.local_fallback, Some(false));
    assert!(!direct.ok);

    let routed = dispatch_mesh_task(&state, "default", req).await;
    assert_eq!(routed.status, "execution_node_unavailable");
    assert_eq!(routed.local_fallback, Some(false));
    assert!(!routed.ok);

    // Unsupported remote-scope fields are rejected explicitly rather than ignored.
    let unsupported: cuemesh_core::mesh::MeshDispatchRequest = serde_json::from_value(json!({
        "target_node": "local",
        "goal": "inspect scene",
        "runtime_version": "0.15.0",
    }))
    .unwrap();
    let direct = execute_local_mesh_request(&state, &unsupported, "local".into(), None).await;
    assert_eq!(direct.status, "unsupported_node_contract");
    assert_eq!(direct.execution_node.as_deref(), Some("local"));
    assert_eq!(direct.local_fallback, Some(false));

    // A normal local request still gets an explicit receipt on every branch.
    let local: cuemesh_core::mesh::MeshDispatchRequest = serde_json::from_value(json!({
        "target_node": "local",
        "goal": "inspect scene",
        "mode": "mcp_tool",
        "tool": "unknown",
    }))
    .unwrap();
    let direct = execute_local_mesh_request(&state, &local, "local".into(), None).await;
    assert_eq!(direct.execution_node.as_deref(), Some("local"));
    assert_eq!(direct.local_fallback, Some(false));
}
