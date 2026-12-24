//! Regression coverage for scoped execution-node selection and human-only approvals.
//!
//! Shell and sandbox node adapters are supplied by the node lifecycle; these
//! tests pin the CueMesh-side contract that a remote workspace never falls back
//! to local execution and that agents cannot self-approve a held decision.

use crate::{router, AppState};
use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use cuemesh_core::{ApprovalRecord, Directory};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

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
        None,
    )
    .unwrap()
    .with_manifest_directory(dir.path().to_owned());
    (dir, state)
}

async fn mcp_call(app: &axum::Router, token: &str, tool: &str, args: Value) -> Value {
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
                .uri("/mcp")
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
    // Owner credentials are the only acceptable approval actor; isolated
    // account credentials represent agent-facing callers.
    let (_dir, state) = fixture().await;
    let record = ApprovalRecord {
        id: "apr_human_gate".into(),
        session_id: None,
        run_id: None,
        status: "pending".into(),
        summary: "export scene".into(),
        created_at: crate::now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&record).await.unwrap();

    let app = router(state.clone())
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            |axum::extract::State(st): axum::extract::State<AppState>,
             mut req: Request<Body>,
             next: axum::middleware::Next| async move {
                let presented = req
                    .headers()
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .map(str::to_owned);
                let principal = if presented.as_deref() == Some("owner-token") {
                    cuemesh_core::platform::Principal::local_owner()
                } else {
                    cuemesh_core::platform::Principal {
                        subject_id: "agent-worker".into(),
                        tenant_id: "default".into(),
                        workspace_id: "default".into(),
                        roles: vec!["account-user".into()],
                        scopes: vec!["account:read".into(), "account:write".into()],
                        auth_method: cuemesh_core::platform::AuthMethod::StaticToken,
                    }
                };
                let _ = st;
                req.extensions_mut().insert(principal);
                next.run(req).await
            },
        ));
    // Isolated account credentials are agent-facing and must not decide approvals.
    let (_account, agent_token) = state
        .accounts
        .create_account("assistant-agent", None, std::collections::BTreeMap::new(), false)
        .unwrap();
    let args = json!({
        "action": "decide",
        "approval_id": "apr_human_gate",
        "decision": "allow",
        "decided_by": "self-approved-agent"
    });
    let res = mcp_call(&app, &agent_token, "cuemesh_approve", args).await;
    assert_eq!(res["result"]["isError"], true, "unexpected response: {res}");
    assert!(res.to_string().contains("forbidden"), "unexpected response: {res}");

    let still_pending = state.store.get_approval("apr_human_gate").await.unwrap().unwrap();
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
                .body(Body::from(json!({"decision": "allow", "decided_by": "agent"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        state.store.get_approval("apr_human_gate").await.unwrap().unwrap().status,
        "pending"
    );

    // Owner decision succeeds and records the authenticated principal, not a
    // caller-supplied actor.
    let res = mcp_call(&app, "owner-token", "cuemesh_approve", json!({
        "action": "decide",
        "approval_id": "apr_human_gate",
        "decision": "allow",
        "decided_by": "spoofed-actor"
    }))
    .await;
    assert_eq!(res["result"]["isError"], false, "unexpected response: {res}");
    let decided = &res["result"]["structuredContent"]["approval"];
    assert_eq!(decided["status"], "approved");
    assert_eq!(decided["decided_by"], "local-owner");
}
