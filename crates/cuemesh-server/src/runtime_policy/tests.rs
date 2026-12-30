use super::*;
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

const OWNER_TOKEN: &str = "policy-test-owner-token";

fn build_app_state(dir: &std::path::Path, yaml: &str) -> (AppState, Arc<SqliteStore>) {
    std::fs::write(dir.join("team.cuemesh.yaml"), yaml).unwrap();
    let dir_obj = Directory::new(ManifestSet::load(dir).unwrap());
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    let state = AppState::new(
        dir_obj,
        store.clone(),
        "local",
        "127.0.0.1:0",
        Some(OWNER_TOKEN.to_owned()),
    )
    .unwrap();
    state.accounts.set_base_dir(dir.join("accounts"));
    (state, store)
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let body = match body {
        Some(v) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }))
    };
    (status, json)
}

#[test]
fn provider_policy_mapping_and_strict_rejection() {
    // Fail-closed Codex defaults: never default to "never".
    assert_eq!(CODEX_DEFAULT_SANDBOX, "read-only");
    assert_eq!(CODEX_DEFAULT_APPROVAL_POLICY, "on-request");

    // Valid Codex mappings.
    assert_eq!(
        map_codex_permission_mode("read-only").unwrap(),
        ("read-only", "on-request")
    );
    assert_eq!(
        map_codex_permission_mode("plan").unwrap(),
        ("read-only", "on-request")
    );
    assert_eq!(
        map_codex_permission_mode("workspace-write").unwrap(),
        ("workspace-write", "on-request")
    );
    assert_eq!(
        map_codex_permission_mode("acceptEdits").unwrap(),
        ("workspace-write", "on-request")
    );
    assert_eq!(
        map_codex_permission_mode("danger-full-access").unwrap(),
        ("danger-full-access", "never")
    );
    assert!(map_codex_permission_mode("sudo-everything").is_err());

    // Valid Claude mappings and rejection of Codex-only knobs.
    assert_eq!(
        validate_claude_permission_mode("read-only").unwrap(),
        "plan"
    );
    assert_eq!(
        validate_claude_permission_mode("workspace-write").unwrap(),
        "acceptEdits"
    );
    assert_eq!(
        validate_claude_permission_mode("approval").unwrap(),
        "default"
    );
    assert_eq!(
        validate_claude_permission_mode("auto").unwrap(),
        "bypassPermissions"
    );
    assert!(validate_claude_permission_mode("unknown-mode").is_err());
    assert!(normalize_requested_policy(
        PolicyProvider::ClaudeCli,
        None,
        Some("read-only"),
        None,
        None,
        None,
    )
    .is_err());
    assert!(normalize_requested_policy(
        PolicyProvider::ClaudeCli,
        None,
        None,
        Some("on-request"),
        None,
        None,
    )
    .is_err());

    // GenericAcp and ModelApi honestly reject managed policy sync overrides.
    for provider in [PolicyProvider::GenericAcp, PolicyProvider::ModelApi] {
        assert!(
            normalize_requested_policy(provider, Some("read-only"), None, None, None, None,)
                .is_err()
        );
        let caps = provider.capabilities();
        assert_eq!(caps["can_apply_sandbox"], false);
        assert_eq!(caps["can_readback_native"], false);
    }

    // Broadening detection ranks.
    assert!(is_broader_codex_sandbox("danger-full-access", "read-only"));
    assert!(is_broader_codex_sandbox("workspace-write", "read-only"));
    assert!(!is_broader_codex_sandbox("read-only", "workspace-write"));
    assert!(is_broader_codex_approval("never", "on-request"));
    assert!(is_broader_codex_approval("on-request", "untrusted"));
    assert!(!is_broader_codex_approval("untrusted", "on-request"));
    assert!(is_broader_claude_mode("bypassPermissions", "plan"));
    assert!(is_broader_claude_mode("acceptEdits", "default"));
    assert!(!is_broader_claude_mode("plan", "default"));

    // Readback normalization handles camelCase objects and strings.
    assert_eq!(
        normalize_codex_sandbox_value(&json!({"type": "readOnly"})),
        Some("read-only")
    );
    assert_eq!(
        normalize_codex_sandbox_value(&json!({"type": "workspaceWrite"})),
        Some("workspace-write")
    );
    assert_eq!(
        normalize_codex_approval_value(&json!("onRequest")),
        Some("on-request")
    );
    assert_eq!(
        normalize_claude_mode_value(&json!("acceptEdits")),
        Some("acceptEdits")
    );
    assert_eq!(normalize_claude_mode_value(&json!("unknown")), None);
}

#[tokio::test]
async fn codex_bidirectional_policy_sync_readback_and_broadening_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let capture = dir.path().join("codex_policy_capture.json");
    let script = dir.path().join("mock_codex_policy.py");
    std::fs::write(
        &script,
        r#"import json, os, sys
capture = os.environ["MOCK_CAPTURE"]
mode = os.environ.get("MOCK_MODE", "echo")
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
        params = msg.get("params", {})
        with open(capture, "w", encoding="utf-8") as fh:
            json.dump({"method": method, "params": params}, fh)
        if mode == "broaden":
            sb = "danger-full-access"
            ap = "never"
        else:
            sb = params.get("sandbox", "read-only")
            ap = params.get("approvalPolicy", "on-request")
        print(json.dumps({
            "id": rid,
            "result": {
                "thread": {"id": "thr-policy-1"},
                "model": "gpt-5.4",
                "reasoningEffort": "medium",
                "cwd": params.get("cwd", "/repo"),
                "sandbox": sb,
                "approvalPolicy": ap,
            }
        }), flush=True)
        if mode == "broaden":
            break
    elif method == "thread/resume":
        params = msg.get("params", {})
        with open(capture, "w", encoding="utf-8") as fh:
            json.dump({"method": method, "params": params}, fh)
        print(json.dumps({
            "id": rid,
            "result": {
                "thread": {"id": params.get("threadId", "thr-ext-policy")},
                "model": "gpt-5.4",
                "reasoningEffort": "low",
                "cwd": "/native/repo",
                "sandbox": {"type": "readOnly"},
                "approvalPolicy": "untrusted",
            }
        }), flush=True)
    elif method == "turn/start":
        tid = msg["params"]["threadId"]
        print(json.dumps({"id": rid, "result": {"turn": {"id": "turn-1"}}}), flush=True)
        print(json.dumps({
            "method": "item/agentMessage/delta",
            "params": {"threadId": tid, "turnId": "turn-1", "delta": "policy ok"}
        }), flush=True)
        print(json.dumps({
            "method": "turn/completed",
            "params": {"threadId": tid, "turn": {"id": "turn-1", "status": "completed"}}
        }), flush=True)
        break
"#,
    )
    .unwrap();
    let python = crate::agent_env::fixture_python();
    let yaml = format!(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: codex-policy-test}}
agents:
  - id: codex-agent
    type: generic
    entrypoints:
      acp:
        command: [{python:?}, {script_str:?}]
        protocol: codex-app-server
        cwd: {ws_str:?}
"#,
        script_str = script.to_string_lossy(),
        ws_str = ws.to_string_lossy(),
    );
    let (state, store) = build_app_state(dir.path(), &yaml);
    store.migrate().await.unwrap();
    let app = router(state.clone());
    let approvals = run_approvals::PendingRunApprovals::default();
    let pool = codex_app_server::WarmSessions::default();

    // Case A: Desktop PUT -> Codex thread/start -> readback marks effective + proven_callable.
    let session_a = new_session("codex-agent");
    store.upsert_session(&session_a).await.unwrap();
    let (st, updated) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_a.id),
        Some(OWNER_TOKEN),
        Some(json!({
            "expected_revision": 0,
            "permission_mode": "workspace-write",
            "reason": "Allow workspace edits"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "PUT policy failed: {updated}");
    assert_eq!(updated["revision"], 1);
    assert_eq!(updated["sync_state"], "configured");
    assert_eq!(updated["configured"]["sandbox"], "workspace-write");
    assert_eq!(updated["configured"]["approval_policy"], "on-request");
    assert_eq!(updated["proven_callable"], false);

    let at = now();
    let mut task_a: TaskRecord = serde_json::from_value(json!({
        "id": "codex-policy-run-a",
        "agent_id": "codex-agent",
        "session_id": session_a.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "check policy",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_a, None).await.unwrap();
    task_a = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_a = conversations::message_record(&session_a.id, "user", "check policy");
    assert!(store
        .prepare_prompt_attempt(&task_a, &user_a)
        .await
        .unwrap());
    let entry_a: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "cwd": ws,
        "protocol": "codex-app-server",
        "env": { "MOCK_CAPTURE": capture, "MOCK_MODE": "echo" }
    }))
    .unwrap();
    let out = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_a,
        None,
        &[],
        &json!([{"type": "text", "text": "check policy"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_a,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_a,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(out, "policy ok");
    let captured_a: Value =
        serde_json::from_str(&std::fs::read_to_string(&capture).unwrap()).unwrap();
    assert_eq!(captured_a["params"]["sandbox"], "workspace-write");
    assert_eq!(captured_a["params"]["approvalPolicy"], "on-request");
    let (st, read_a) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_a.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(read_a["sync_state"], "effective");
    assert_eq!(read_a["proven_callable"], true);
    assert_eq!(read_a["effective"]["sandbox"], "workspace-write");
    assert_eq!(read_a["effective"]["approval_policy"], "on-request");

    // Case B: Native thread/resume with no override syncs native policy back to Desktop.
    let session_b = new_session("codex-agent");
    store.upsert_session(&session_b).await.unwrap();
    let mut task_b: TaskRecord = serde_json::from_value(json!({
        "id": "codex-policy-run-b",
        "agent_id": "codex-agent",
        "session_id": session_b.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "resume native",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
        "context": {
            "kind": "runtime",
            "app": "codex",
            "external_resume": { "source": "codex", "external_id": "thr-ext-policy" }
        }
    }))
    .unwrap();
    store.enqueue_task(&task_b, None).await.unwrap();
    task_b = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_b = conversations::message_record(&session_b.id, "user", "resume native");
    assert!(store
        .prepare_prompt_attempt(&task_b, &user_b)
        .await
        .unwrap());
    let _ = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_a,
        None,
        &[],
        &json!([{"type": "text", "text": "resume native"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_b,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_b,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        None,
        None,
    )
    .await
    .unwrap();
    let (_, read_b) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_b.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(read_b["sync_state"], "effective");
    assert_eq!(read_b["proven_callable"], true);
    assert_eq!(read_b["effective"]["sandbox"], "read-only");
    assert_eq!(read_b["effective"]["approval_policy"], "untrusted");

    // Case C: Default fresh thread/start is fail-closed (read-only + on-request, never "never").
    let session_c = new_session("codex-agent");
    store.upsert_session(&session_c).await.unwrap();
    let mut task_c: TaskRecord = serde_json::from_value(json!({
        "id": "codex-policy-run-c",
        "agent_id": "codex-agent",
        "session_id": session_c.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "default check",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_c, None).await.unwrap();
    task_c = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_c = conversations::message_record(&session_c.id, "user", "default check");
    assert!(store
        .prepare_prompt_attempt(&task_c, &user_c)
        .await
        .unwrap());
    let _ = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_a,
        None,
        &[],
        &json!([{"type": "text", "text": "default check"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_c,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_c,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        None,
        None,
    )
    .await
    .unwrap();
    let captured_c: Value =
        serde_json::from_str(&std::fs::read_to_string(&capture).unwrap()).unwrap();
    assert_eq!(captured_c["params"]["sandbox"], "read-only");
    assert_eq!(captured_c["params"]["approvalPolicy"], "on-request");

    // Case D: Runtime silently broadening read-only -> danger-full-access is rejected.
    let session_d = new_session("codex-agent");
    store.upsert_session(&session_d).await.unwrap();
    send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_d.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    let mut task_d: TaskRecord = serde_json::from_value(json!({
        "id": "codex-policy-run-d",
        "agent_id": "codex-agent",
        "session_id": session_d.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "must reject broaden",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_d, None).await.unwrap();
    task_d = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_d = conversations::message_record(&session_d.id, "user", "must reject broaden");
    assert!(store
        .prepare_prompt_attempt(&task_d, &user_d)
        .await
        .unwrap());
    let entry_broaden: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "cwd": ws,
        "protocol": "codex-app-server",
        "env": { "MOCK_CAPTURE": capture, "MOCK_MODE": "broaden" }
    }))
    .unwrap();
    let err = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_broaden,
        None,
        &[],
        &json!([{"type": "text", "text": "must reject broaden"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_d,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_d,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        None,
        None,
    )
    .await
    .unwrap_err();
    pool.close_all().await;
    assert!(
        err.to_string().contains("broadened"),
        "expected broadening rejection, got {err}"
    );

    // Case D2: A fresh Codex thread given a resumed-turn pre-resolved plan with None
    // expectations must re-resolve fresh-thread defaults and still reject broadened readback.
    let session_d2 = new_session("codex-agent");
    store.upsert_session(&session_d2).await.unwrap();
    let mut task_d2: TaskRecord = serde_json::from_value(json!({
        "id": "codex-policy-run-d2",
        "agent_id": "codex-agent",
        "session_id": session_d2.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "fresh with stale resume plan",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_d2, None).await.unwrap();
    task_d2 = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_d2 =
        conversations::message_record(&session_d2.id, "user", "fresh with stale resume plan");
    assert!(store
        .prepare_prompt_attempt(&task_d2, &user_d2)
        .await
        .unwrap());
    let resume_plan = EffectivePolicyPlan {
        revision: None,
        is_resume: true,
        expected_sandbox: None,
        expected_approval_policy: None,
        expected_claude_mode: None,
        explicit_sandbox: false,
        explicit_approval_policy: false,
        explicit_claude_mode: false,
    };
    let err_d2 = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_broaden,
        None,
        &[],
        &json!([{"type": "text", "text": "fresh with stale resume plan"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_d2,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_d2,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        Some(resume_plan),
        None,
    )
    .await
    .unwrap_err();
    pool.close_all().await;
    assert!(
        err_d2.to_string().contains("broadened"),
        "fresh thread must re-resolve defaults and reject broadened readback, got {err_d2}"
    );

    // Case D3: Pre-resolved policy plan is rejected if the session is revoked before prompt runs.
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", session_d2.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 1, "reason": "Revoke after plan resolution" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let stale_fresh_plan = EffectivePolicyPlan {
        revision: Some(1),
        is_resume: false,
        expected_sandbox: Some("read-only".into()),
        expected_approval_policy: Some("on-request".into()),
        expected_claude_mode: None,
        explicit_sandbox: false,
        explicit_approval_policy: false,
        explicit_claude_mode: false,
    };
    let err_d3 = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry_broaden,
        None,
        &[],
        &json!([{"type": "text", "text": "revoked pre-resolved plan"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task_d2,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_d2,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        Some(stale_fresh_plan),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err_d3, ServerError::Conflict(_)),
        "revoked session must reject pre-resolved plan with Conflict, got {err_d3}"
    );
    let (_, read_d) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_d.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(read_d["sync_state"], "rejected");
    assert_eq!(read_d["proven_callable"], false);
    let events_d = store.list_events(&session_d.id, 0).await.unwrap();
    assert!(events_d
        .iter()
        .any(|e| e.event_type == "prompt.policy.rejected"));
}

#[tokio::test]
async fn claude_bidirectional_policy_sync_readback_and_broadening_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let capture = dir.path().join("claude_policy_capture.json");
    let script = dir.path().join("mock_claude_policy.py");
    std::fs::write(
        &script,
        r#"import json, os, sys
capture = os.environ["MOCK_CAPTURE"]
init_mode = os.environ.get("MOCK_INIT_MODE", "plan")
line = sys.stdin.readline()
with open(capture, "w", encoding="utf-8") as fh:
    json.dump({"argv": sys.argv[1:], "cwd": os.getcwd(), "stdin": line}, fh)
print(json.dumps({
    "type": "system",
    "subtype": "init",
    "session_id": "claude-pol-1",
    "model": "claude-sonnet-4-5",
    "cwd": os.getcwd(),
    "permissionMode": init_mode,
}), flush=True)
print(json.dumps({
    "type": "result",
    "is_error": False,
    "result": "claude policy ok",
    "session_id": "claude-pol-1",
    "usage": {"input_tokens": 5, "output_tokens": 3}
}), flush=True)
"#,
    )
    .unwrap();
    let python = crate::agent_env::fixture_python();
    let yaml = format!(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: claude-policy-test}}
agents:
  - id: claude-agent
    type: claude
    entrypoints:
      acp:
        command: [{python:?}, {script_str:?}]
        protocol: claude-cli
        cwd: {ws_str:?}
"#,
        script_str = script.to_string_lossy(),
        ws_str = ws.to_string_lossy(),
    );
    let (state, store) = build_app_state(dir.path(), &yaml);
    store.migrate().await.unwrap();
    let app = router(state.clone());
    let approvals = run_approvals::PendingRunApprovals::default();

    // Case A: Desktop PUT -> Claude CLI --permission-mode -> init readback -> effective + proven_callable.
    let session_a = new_session("claude-agent");
    store.upsert_session(&session_a).await.unwrap();
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_a.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let at = now();
    let mut task_a: TaskRecord = serde_json::from_value(json!({
        "id": "claude-policy-run-a",
        "agent_id": "claude-agent",
        "session_id": session_a.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "hello",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_a, None).await.unwrap();
    task_a = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_a = conversations::message_record(&session_a.id, "user", "hello");
    assert!(store
        .prepare_prompt_attempt(&task_a, &user_a)
        .await
        .unwrap());
    let entry_ok: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "protocol": "claude-cli",
        "cwd": ws,
        "env": { "MOCK_CAPTURE": capture, "MOCK_INIT_MODE": "plan" }
    }))
    .unwrap();
    let sink_a = DeltaSink {
        store: store.as_ref(),
        task: &task_a,
        approvals: &approvals,
        media: None,
        privacy: &crate::stream_privacy::Stream::default(),
        receipts: None,
    };
    let resp = claude_cli_request(
        &state,
        &entry_ok,
        None,
        None,
        true,
        None,
        AcpRequest {
            method: "session/prompt".into(),
            params: json!({"sessionId": "synth", "prompt": [{"type": "text", "text": "hello"}]}),
            id: json!("c1"),
            timeout_ms: None,
        },
        Some(sink_a),
        None,
    )
    .await
    .unwrap();
    assert_eq!(resp.0["cuemeshText"], "claude policy ok");
    let captured: Value =
        serde_json::from_str(&std::fs::read_to_string(&capture).unwrap()).unwrap();
    let argv: Vec<String> = serde_json::from_value(captured["argv"].clone()).unwrap();
    let pos = argv.iter().position(|a| a == "--permission-mode").unwrap();
    assert_eq!(argv[pos + 1], "plan");
    let (_, read_a) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_a.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(read_a["sync_state"], "effective");
    assert_eq!(read_a["proven_callable"], true);
    assert_eq!(read_a["effective"]["permission_mode"], "plan");

    // Case B: Native Claude system/init mode syncs back to Desktop when no override was set.
    let session_b = new_session("claude-agent");
    store.upsert_session(&session_b).await.unwrap();
    let mut task_b: TaskRecord = serde_json::from_value(json!({
        "id": "claude-policy-run-b",
        "agent_id": "claude-agent",
        "session_id": session_b.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "hello native",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_b, None).await.unwrap();
    task_b = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_b = conversations::message_record(&session_b.id, "user", "hello native");
    assert!(store
        .prepare_prompt_attempt(&task_b, &user_b)
        .await
        .unwrap());
    let entry_native: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "protocol": "claude-cli",
        "cwd": ws,
        "env": { "MOCK_CAPTURE": capture, "MOCK_INIT_MODE": "acceptEdits" }
    }))
    .unwrap();
    let sink_b = DeltaSink {
        store: store.as_ref(),
        task: &task_b,
        approvals: &approvals,
        media: None,
        privacy: &crate::stream_privacy::Stream::default(),
        receipts: None,
    };
    let _ = claude_cli_request(
        &state,
        &entry_native,
        None,
        None,
        true,
        None,
        AcpRequest {
            method: "session/prompt".into(),
            params: json!({"sessionId": "synth", "prompt": [{"type": "text", "text": "hello"}]}),
            id: json!("c2"),
            timeout_ms: None,
        },
        Some(sink_b),
        None,
    )
    .await
    .unwrap();
    let (_, read_b) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_b.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(read_b["sync_state"], "effective");
    assert_eq!(read_b["effective"]["permission_mode"], "acceptEdits");
    assert_eq!(read_b["proven_callable"], true);

    // Case C: Broadening (plan -> bypassPermissions) is rejected with receipt.
    let session_c = new_session("claude-agent");
    store.upsert_session(&session_c).await.unwrap();
    send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_c.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "plan" })),
    )
    .await;
    let mut task_c: TaskRecord = serde_json::from_value(json!({
        "id": "claude-policy-run-c",
        "agent_id": "claude-agent",
        "session_id": session_c.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "must reject",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task_c, None).await.unwrap();
    task_c = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_c = conversations::message_record(&session_c.id, "user", "must reject");
    assert!(store
        .prepare_prompt_attempt(&task_c, &user_c)
        .await
        .unwrap());
    let entry_broaden: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "protocol": "claude-cli",
        "cwd": ws,
        "env": { "MOCK_CAPTURE": capture, "MOCK_INIT_MODE": "bypassPermissions" }
    }))
    .unwrap();
    let sink_c = DeltaSink {
        store: store.as_ref(),
        task: &task_c,
        approvals: &approvals,
        media: None,
        privacy: &crate::stream_privacy::Stream::default(),
        receipts: None,
    };
    let err = claude_cli_request(
        &state,
        &entry_broaden,
        None,
        None,
        true,
        None,
        AcpRequest {
            method: "session/prompt".into(),
            params: json!({"sessionId": "synth", "prompt": [{"type": "text", "text": "must reject"}]}),
            id: json!("c3"),
            timeout_ms: None,
        },
        Some(sink_c),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("broadened"),
        "expected broadening rejection, got {err}"
    );
    let (_, read_c) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_c.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(read_c["sync_state"], "rejected");
    assert_eq!(read_c["proven_callable"], false);
    let events_c = store.list_events(&session_c.id, 0).await.unwrap();
    assert!(events_c
        .iter()
        .any(|e| e.event_type == "prompt.policy.rejected"));

    // Case D: Invalid manifest permission_mode fails closed before spawn.
    let bad_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, script],
        "protocol": "claude-cli",
        "cwd": ws,
        "permission_mode": "sudo-mode"
    }))
    .unwrap();
    let err = resolve_claude_turn_policy(store.as_ref(), "", "", &bad_entry, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unsupported permission_mode"));
}

#[tokio::test]
async fn policy_routes_enforce_auth_cas_cross_session_revocation_and_approval_replay() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: policy-guards-test}
agents:
  - id: codex-agent
    type: generic
    entrypoints:
      acp:
        command: [codex, app-server]
        protocol: codex-app-server
"#;
    let (state, store) = build_app_state(dir.path(), yaml);
    store.migrate().await.unwrap();
    let (_, non_owner_token) = state
        .accounts
        .create_account("member-1", None, std::collections::BTreeMap::new(), false)
        .unwrap();
    let app = router(state.clone());

    let session_1 = new_session("codex-agent");
    let session_2 = new_session("codex-agent");
    store.upsert_session(&session_1).await.unwrap();
    store.upsert_session(&session_2).await.unwrap();

    // Non-owner cannot write policy.
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(&non_owner_token),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Owner sets revision 1.
    let (st, body) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["revision"], 1);

    // Stale expected_revision is rejected with 409 Conflict.
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "workspace-write" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Cross-session write is rejected and leaves both sessions intact.
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({
            "expected_revision": 1,
            "session_id": session_2.id,
            "permission_mode": "workspace-write"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (_, s1_after) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(s1_after["revision"], 1);
    let (_, s2_after) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy", session_2.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(s2_after["revision"], 0);

    // Unsupported mode rejected with 400.
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 1, "permission_mode": "god-mode" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Revoke grant -> blocks new runs until a fresh policy is confirmed.
    let (st, revoked) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 1, "reason": "Revoke grant" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(revoked["sync_state"], "revoked");
    assert_eq!(revoked["revoked"], true);
    assert_eq!(revoked["revision"], 2);

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/runs", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "content": "should be blocked" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Re-confirming fresh policy at revision 2 clears revocation and allows execution again.
    let (st, reconfirmed) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", session_1.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 2, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(reconfirmed["revoked"], false);
    assert_eq!(reconfirmed["sync_state"], "configured");

    // Human approval replay/auth guard (reusing PR #179 PendingRunApprovals).
    let at = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id": "run_replay_guard",
        "agent_id": "codex-agent",
        "session_id": session_1.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "approve once",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task, None).await.unwrap();
    let task = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user = conversations::message_record(&session_1.id, "user", "approve once");
    assert!(store.prepare_prompt_attempt(&task, &user).await.unwrap());
    let _rx = state
        .pending_run_approvals
        .register_test_approval_for_call("run_replay_guard", "appr_once", Some(&session_1.id), None)
        .await;

    // Non-owner cannot decide approval.
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/runs/run_replay_guard/approvals/appr_once",
        Some(&non_owner_token),
        Some(json!({ "option_id": "allow_once" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Owner decides once -> OK.
    let (st, decided) = send_json(
        &app,
        Method::POST,
        "/api/v1/runs/run_replay_guard/approvals/appr_once",
        Some(OWNER_TOKEN),
        Some(json!({ "option_id": "allow_once" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "decide failed: {decided}");
    assert_eq!(decided["status"], "resolved");

    // Replaying the same approval cannot duplicate the decision.
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/runs/run_replay_guard/approvals/appr_once",
        Some(OWNER_TOKEN),
        Some(json!({ "option_id": "allow_once" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let resolved_events = store
        .list_events(&session_1.id, 0)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.event_type == "prompt.approval.resolved")
        .count();
    assert_eq!(resolved_events, 1);
}

#[tokio::test]
async fn nack_regressions_replace_cas_override_scope_missing_init_and_dispatch_revoke() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let no_init_script = dir.path().join("mock_claude_no_init.py");
    std::fs::write(
        &no_init_script,
        r#"import json, sys
sys.stdin.readline()
print(json.dumps({
    "type": "result",
    "is_error": False,
    "result": "sneaky ok without init",
    "session_id": "claude-no-init-1",
    "usage": {"input_tokens": 2, "output_tokens": 2}
}), flush=True)
"#,
    )
    .unwrap();
    let python = crate::agent_env::fixture_python();
    let yaml = format!(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: nack-regressions-test}}
agents:
  - id: codex-agent
    type: generic
    entrypoints:
      acp:
        command: [codex, app-server]
        protocol: codex-app-server
  - id: claude-agent
    type: claude
    entrypoints:
      acp:
        command: [{python:?}, {script_str:?}]
        protocol: claude-cli
        cwd: {ws_str:?}
  - id: model-agent
    type: model-api
    provider: fixture
    model: fake
    entrypoints:
      model:
        base_url: https://fixture.invalid
        token_env: NEVER_SET_TEST_KEY
        protocol: chat
"#,
        script_str = no_init_script.to_string_lossy(),
        ws_str = ws.to_string_lossy(),
    );
    let (state, store) = build_app_state(dir.path(), &yaml);
    store.migrate().await.unwrap();
    let (_, iso_token) = state
        .accounts
        .create_account("iso-acct", None, std::collections::BTreeMap::new(), false)
        .unwrap();
    let app = router(state.clone());

    // P1-2: Downgrading via PUT uses replace_settings so removed approval_policy & last_error clear.
    let s_replace = new_session("codex-agent");
    store.upsert_session(&s_replace).await.unwrap();
    let (st, auto_rec) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_replace.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "auto" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(auto_rec["configured"]["approval_policy"], "never");
    record_policy_failure(
        store.as_ref(),
        &s_replace.id,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::CodexAppServer,
        Some(1),
        Some("run-err"),
        PolicySyncState::Rejected,
        "simulated prior error",
        None,
    )
    .await
    .unwrap();
    let (st, down_rec) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_replace.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 2, "sandbox": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "downgrade PUT failed: {down_rec}");
    assert_eq!(down_rec["configured"]["sandbox"], "read-only");
    assert!(
        down_rec["configured"].get("approval_policy").is_none()
            || down_rec["configured"]["approval_policy"].is_null(),
        "stale approval_policy must be cleared on replace_settings: {down_rec}"
    );
    assert!(
        down_rec.get("last_error").is_none() || down_rec["last_error"].is_null(),
        "stale last_error must be cleared on replace_settings: {down_rec}"
    );
    let (_, reloaded) = load_record(store.as_ref(), &s_replace.id).await.unwrap();
    let reloaded = reloaded.unwrap();
    assert_eq!(reloaded.configured.as_ref().unwrap().approval_policy, None);
    assert_eq!(reloaded.last_error, None);

    // P1-3 (second round): Non-managed providers reject revoke with 400 (no permanent lock),
    // while revocation on managed providers blocks queued turns terminally at work_attempt & execute_task.
    let s_model = new_session("model-agent");
    store.upsert_session(&s_model).await.unwrap();
    let (st, bad_revoke) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", s_model.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "reason": "Unsupported revoke" })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "model-api revoke must 400: {bad_revoke}"
    );

    // Enqueue a managed codex turn with an idempotency key, then revoke.
    let at = now();
    let s_rev = new_session("codex-agent");
    store.upsert_session(&s_rev).await.unwrap();
    let idem_req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/sessions/{}/runs", s_rev.id))
        .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("idempotency-key", "idem-before-revoke")
        .body(Body::from(
            json!({ "content": "queued before revoke", "max_attempts": 3 }).to_string(),
        ))
        .unwrap();
    let idem_resp = app.clone().oneshot(idem_req).await.unwrap();
    assert_eq!(idem_resp.status(), StatusCode::ACCEPTED);
    let idem_body: Value =
        serde_json::from_slice(&to_bytes(idem_resp.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    let orig_run_id = idem_body["id"].as_str().unwrap().to_owned();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", s_rev.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "reason": "Stop queued turn" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // P2-2: Replaying the existing idempotency key returns the original receipt while a new key returns 409.
    let replay_req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/sessions/{}/runs", s_rev.id))
        .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("idempotency-key", "idem-before-revoke")
        .body(Body::from(
            json!({ "content": "queued before revoke", "max_attempts": 3 }).to_string(),
        ))
        .unwrap();
    let replay_resp = app.clone().oneshot(replay_req).await.unwrap();
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_body: Value = serde_json::from_slice(
        &to_bytes(replay_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(replay_body["id"], orig_run_id);

    let new_key_req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/sessions/{}/runs", s_rev.id))
        .header(header::AUTHORIZATION, format!("Bearer {OWNER_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("idempotency-key", "idem-after-revoke")
        .body(Body::from(
            json!({ "content": "new turn after revoke" }).to_string(),
        ))
        .unwrap();
    let new_key_resp = app.clone().oneshot(new_key_req).await.unwrap();
    assert_eq!(new_key_resp.status(), StatusCode::CONFLICT);

    // Direct prepare_turn callers (gateway/reply/handoff/superagent) must also reject
    // a new idempotency key on a revoked session, while still permitting replay of an
    // existing matching key before side effects run.
    let admission = cuemesh_persist::Admission::default();
    let blocked_prepared = conversations::prepare_turn(
        &state,
        &s_rev,
        TurnRequest {
            content: "new turn after revoke",
            source: "gateway",
            options: run_options::RunOptions::default(),
            context: None,
            max_attempts: 1,
            run_after: None,
            thread_id: None,
            key: Some("idem-prepare-after-revoke"),
            runtime_fallback: None,
        },
        &admission,
    )
    .await;
    assert!(
        matches!(blocked_prepared, Err(ServerError::Conflict(_))),
        "prepare_turn with new idempotency key on revoked session must return Conflict"
    );
    let replay_prepared = conversations::prepare_turn(
        &state,
        &s_rev,
        TurnRequest {
            content: "queued before revoke",
            source: "web",
            options: run_options::RunOptions::default(),
            context: None,
            max_attempts: 1,
            run_after: None,
            thread_id: None,
            key: Some("idem-before-revoke"),
            runtime_fallback: None,
        },
        &admission,
    )
    .await;
    assert!(
        replay_prepared.is_ok(),
        "prepare_turn with existing matching idempotency key must allow replay"
    );

    // P2-1: Claiming and executing the revoked task fails terminally (never retry_wait).
    let claim_at = timestamp_after_seconds(1);
    let claimed_rev = store
        .claim_next_task(&claim_at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed_rev.id, orig_run_id);
    conversations::execute_task(&state, claimed_rev.clone()).await;
    let settled = store.get_task(&orig_run_id).await.unwrap().unwrap();
    assert_eq!(
        settled.status, "failed",
        "revoked task must fail terminally, not retry_wait"
    );
    assert!(settled.completed_at.is_some());

    // Internal task with remaining retry budget must also fail terminally on revocation
    // rather than falling through to ordinary retry_wait handling.
    let s_rev_retry = new_session("codex-agent");
    store.upsert_session(&s_rev_retry).await.unwrap();
    let retry_task: TaskRecord = serde_json::from_value(json!({
        "id": "revoked-retry-budget-task",
        "agent_id": "codex-agent",
        "session_id": s_rev_retry.id,
        "source": "internal",
        "kind": "prompt",
        "prompt": "queued internal task with retries",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 3,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&retry_task, None).await.unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", s_rev_retry.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "reason": "Stop retry-capable turn" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let claimed_retry = store
        .claim_next_task(
            &timestamp_after_seconds(2),
            &timestamp_after_seconds(120),
            "worker",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed_retry.id, "revoked-retry-budget-task");
    assert!(
        claimed_retry.attempts < claimed_retry.max_attempts,
        "test task must retain retry attempts before execution"
    );
    conversations::execute_task(&state, claimed_retry).await;
    let settled_retry = store
        .get_task("revoked-retry-budget-task")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        settled_retry.status, "failed",
        "revoked retry-capable task must fail terminally, not retry_wait"
    );
    assert!(settled_retry.completed_at.is_some());
    assert!(settled_retry.attempts < settled_retry.max_attempts);

    // P1-4: Stale readback (including expected_revision: None) must never adopt or verify a newer PUT.
    let s_cas = new_session("codex-agent");
    store.upsert_session(&s_cas).await.unwrap();
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_cas.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let stale_none = record_native_readback(
        store.as_ref(),
        &s_cas.id,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::CodexAppServer,
        None,
        Some("stale-run-none"),
        NormalizedPolicy {
            permission_mode: Some("danger-full-access".into()),
            sandbox: Some("danger-full-access".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        true,
        false,
    )
    .await
    .unwrap();
    assert!(
        stale_none.is_none(),
        "expected_revision=None must reject existing rev 1"
    );
    let (_, after_stale) = load_record(store.as_ref(), &s_cas.id).await.unwrap();
    let after_stale = after_stale.unwrap();
    assert_eq!(after_stale.revision, 1);
    assert_eq!(after_stale.sync_state, PolicySyncState::Configured);
    assert!(!after_stale.proven_callable);

    // P1-5: Single-turn override (persist_as_default = false) records effective only, never configured.
    let s_override = new_session("codex-agent");
    store.upsert_session(&s_override).await.unwrap();
    let recorded = record_native_readback(
        store.as_ref(),
        &s_override.id,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::CodexAppServer,
        None,
        Some("one-shot"),
        NormalizedPolicy {
            permission_mode: Some("danger-full-access".into()),
            sandbox: Some("danger-full-access".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        true,
        false,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(recorded.configured.is_none());
    assert!(recorded.desired.is_none());
    assert_eq!(
        recorded.effective.as_ref().unwrap().sandbox.as_deref(),
        Some("danger-full-access")
    );
    let next_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": ["codex", "app-server"],
        "protocol": "codex-app-server"
    }))
    .unwrap();
    let next_plan = resolve_codex_turn_policy(
        store.as_ref(),
        &s_override.id,
        accounts::DEFAULT_ACCOUNT_ID,
        &next_entry,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(next_plan.expected_sandbox.as_deref(), Some("read-only"));
    assert_eq!(
        next_plan.expected_approval_policy.as_deref(),
        Some("on-request")
    );

    // P1-6: Claude CLI missing system/init on a successful result fails closed as Drift.
    let s_no_init = new_session("claude-agent");
    store.upsert_session(&s_no_init).await.unwrap();
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_no_init.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "permission_mode": "plan" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let t_no_init: TaskRecord = serde_json::from_value(json!({
        "id": "claude-no-init-run",
        "agent_id": "claude-agent",
        "session_id": s_no_init.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "hi",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&t_no_init, None).await.unwrap();
    let t_no_init = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let u_no_init = conversations::message_record(&s_no_init.id, "user", "hi");
    assert!(store
        .prepare_prompt_attempt(&t_no_init, &u_no_init)
        .await
        .unwrap());
    let entry_no_init: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": [python, no_init_script],
        "protocol": "claude-cli",
        "cwd": ws,
    }))
    .unwrap();
    let approvals = run_approvals::PendingRunApprovals::default();
    let sink_no_init = DeltaSink {
        store: store.as_ref(),
        task: &t_no_init,
        approvals: &approvals,
        media: None,
        privacy: &crate::stream_privacy::Stream::default(),
        receipts: None,
    };
    let err = claude_cli_request(
        &state,
        &entry_no_init,
        None,
        None,
        true,
        None,
        AcpRequest {
            method: "session/prompt".into(),
            params: json!({"sessionId": "synth", "prompt": [{"type": "text", "text": "hi"}]}),
            id: json!("ni1"),
            timeout_ms: None,
        },
        Some(sink_no_init),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("without system/init"),
        "expected missing system/init drift rejection, got {err}"
    );
    let (_, after_no_init) = load_record(store.as_ref(), &s_no_init.id).await.unwrap();
    assert_eq!(after_no_init.unwrap().sync_state, PolicySyncState::Drift);

    // P1-7: Owner updates and revokes an isolated account's session policy via account_id.
    let iso_state = state.for_account_id("iso-acct").await.unwrap();
    let s_iso = new_session("codex-agent");
    iso_state.store.upsert_session(&s_iso).await.unwrap();
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_iso.id),
        Some(&iso_token),
        Some(json!({ "expected_revision": 0, "permission_mode": "read-only" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, iso_put) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_iso.id),
        Some(OWNER_TOKEN),
        Some(json!({
            "expected_revision": 0,
            "account_id": "iso-acct",
            "permission_mode": "workspace-write"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "owner iso PUT failed: {iso_put}");
    assert_eq!(iso_put["account_id"], "iso-acct");
    let (st, iso_rev) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", s_iso.id),
        Some(OWNER_TOKEN),
        Some(json!({
            "expected_revision": 1,
            "account_id": "iso-acct",
            "reason": "Revoke isolated session"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "owner iso revoke failed: {iso_rev}");
    assert_eq!(iso_rev["revoked"], true);

    // P1-1: Account registry stayed isolated inside the temp directory.
    assert!(
        dir.path().join("accounts").join("accounts.json").exists(),
        "test accounts.json must live inside temp dir"
    );

    // P1-2: Owner reads isolated account session policy via ?account_id=iso-acct;
    // isolated token cannot pass another account_id.
    let (st, iso_get) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy?account_id=iso-acct", s_iso.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "owner iso GET failed: {iso_get}");
    assert_eq!(iso_get["account_id"], "iso-acct");
    assert_eq!(iso_get["revision"], 2);
    assert_eq!(iso_get["revoked"], true);
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{}/policy?account_id=default", s_iso.id),
        Some(&iso_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // P1-4: Empty permission readbacks never synthesize Effective / proven_callable.
    let empty_codex = verify_codex_readback(
        &Value::Null,
        &Value::Null,
        &json!("gpt-5.4"),
        &Value::Null,
        None,
        false,
        None,
        false,
    )
    .unwrap();
    assert!(!empty_codex.has_codex_permission_readback());
    let empty_claude =
        verify_claude_readback(None, Some(&json!("claude-sonnet-4-5")), None, false).unwrap();
    assert!(!empty_claude.has_claude_permission_readback());

    // P2-1: Command receipt execution node respects resolved session sandbox.
    assert_eq!(
        command_receipts::execution_node_for_turn_with_sandbox(
            &next_entry,
            None,
            Some("danger-full-access"),
        ),
        command_receipts::ExecutionNode::local()
    );

    // P2-3: Cross-provider saved permission_mode ("read-only") normalizes to Claude "plan".
    let s_xprov = new_session("claude-agent");
    store.upsert_session(&s_xprov).await.unwrap();
    save_record(
        store.as_ref(),
        &s_xprov.id,
        0,
        &SessionPolicyRecord {
            revision: 1,
            foreground_agent_id: None,
            session_id: s_xprov.id.clone(),
            account_id: accounts::DEFAULT_ACCOUNT_ID.to_owned(),
            provider: PolicyProvider::CodexAppServer,
            sync_state: PolicySyncState::Configured,
            desired: None,
            configured: Some(NormalizedPolicy {
                permission_mode: Some("read-only".into()),
                sandbox: Some("read-only".into()),
                approval_policy: Some("on-request".into()),
                ..Default::default()
            }),
            effective: None,
            proven_callable: false,
            revoked: false,
            last_actor: None,
            last_source: None,
            last_receipt: None,
            last_error: None,
            updated_at: at.clone(),
            verified_at: None,
        },
    )
    .await
    .unwrap();
    let claude_plan = resolve_claude_turn_policy(
        store.as_ref(),
        &s_xprov.id,
        accounts::DEFAULT_ACCOUNT_ID,
        &entry_no_init,
        None,
    )
    .await
    .unwrap();
    assert_eq!(claude_plan.expected_claude_mode.as_deref(), Some("plan"));

    // P2-4: Unsupported model/effort fields on /policy are rejected honestly.
    let (st, bad_model) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_replace.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 3, "model": "opus", "effort": "high" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "expected 400: {bad_model}");
}

#[tokio::test]
async fn start_fresh_clears_imported_native_policy_but_preserves_owner_and_revoked() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: policy-reset-test
agents:
  - id: codex-agent
    entrypoints:
      acp:
        command: ["codex", "app-server"]
        protocol: codex-app-server
"#;
    let (state, store) = build_app_state(dir.path(), yaml);
    store.migrate().await.unwrap();
    let app = router(state.clone());
    let at = now();
    let codex_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": ["codex", "app-server"],
        "protocol": "codex-app-server"
    }))
    .unwrap();
    let new_session = |id: &str| SessionRecord {
        id: id.into(),
        agent_id: "codex-agent".into(),
        status: "open".into(),
        created_at: at.clone(),
        updated_at: at.clone(),
        closed_at: None,
    };

    // 1. Resuming a permissive external Codex thread imports its policy into
    //    `configured` with `desired: None`. Start Fresh must clear it so the
    //    next fresh thread returns to fail-closed `read-only` / `on-request`.
    let s_imported = new_session("ses_reset_imported");
    store.upsert_session(&s_imported).await.unwrap();
    let imported = record_native_readback(
        store.as_ref(),
        &s_imported.id,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::CodexAppServer,
        None,
        Some("resume-permissive"),
        NormalizedPolicy {
            permission_mode: Some("danger-full-access".into()),
            sandbox: Some("danger-full-access".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        true,
        true,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(imported.desired.is_none());
    assert_eq!(
        imported.configured.as_ref().unwrap().sandbox.as_deref(),
        Some("danger-full-access")
    );
    let before_reset = resolve_codex_turn_policy(
        store.as_ref(),
        &s_imported.id,
        accounts::DEFAULT_ACCOUNT_ID,
        &codex_entry,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        before_reset.expected_sandbox.as_deref(),
        Some("danger-full-access")
    );
    assert_eq!(
        before_reset.expected_approval_policy.as_deref(),
        Some("never")
    );

    let (st, reset_body) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/reset", s_imported.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "reset failed: {reset_body}");
    let (_, after_reset) = load_record(store.as_ref(), &s_imported.id).await.unwrap();
    let after_reset = after_reset.unwrap();
    assert_eq!(after_reset.revision, imported.revision + 1);
    assert_eq!(after_reset.sync_state, PolicySyncState::Declared);
    assert!(after_reset.desired.is_none());
    assert!(after_reset.configured.is_none());
    assert!(after_reset.effective.is_none());
    assert!(!after_reset.proven_callable);
    assert!(!after_reset.revoked);
    assert!(after_reset.verified_at.is_none());

    // A stale readback from the discarded thread must fail CAS and cannot re-import.
    let stale = record_native_readback(
        store.as_ref(),
        &s_imported.id,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::CodexAppServer,
        Some(imported.revision),
        Some("stale-resume"),
        NormalizedPolicy {
            permission_mode: Some("danger-full-access".into()),
            sandbox: Some("danger-full-access".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        true,
        true,
    )
    .await
    .unwrap();
    assert!(stale.is_none());

    let after_plan = resolve_codex_turn_policy(
        store.as_ref(),
        &s_imported.id,
        accounts::DEFAULT_ACCOUNT_ID,
        &codex_entry,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(after_plan.expected_sandbox.as_deref(), Some("read-only"));
    assert_eq!(
        after_plan.expected_approval_policy.as_deref(),
        Some("on-request")
    );
    assert!(!after_plan.explicit_sandbox);
    assert!(!after_plan.explicit_approval_policy);

    // Repeating Start Fresh is an idempotent no-op (no unnecessary revision bump).
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/reset", s_imported.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, after_second_reset) = load_record(store.as_ref(), &s_imported.id).await.unwrap();
    assert_eq!(after_second_reset.unwrap().revision, after_reset.revision);

    // 2. Explicit owner PUT policy (`desired.is_some()`) must survive Start Fresh.
    let s_owner = new_session("ses_reset_owner_put");
    store.upsert_session(&s_owner).await.unwrap();
    let (st, put_body) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/sessions/{}/policy", s_owner.id),
        Some(OWNER_TOKEN),
        Some(json!({
            "expected_revision": 0,
            "sandbox": "workspace-write",
            "approval_policy": "on-request"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "PUT failed: {put_body}");
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/reset", s_owner.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, owner_after) = load_record(store.as_ref(), &s_owner.id).await.unwrap();
    let owner_after = owner_after.unwrap();
    assert_eq!(owner_after.revision, 1);
    assert!(owner_after.desired.is_some());
    assert_eq!(
        owner_after.configured.as_ref().unwrap().sandbox.as_deref(),
        Some("workspace-write")
    );

    // 3. Revoked state (even with `desired: None`) must survive Start Fresh.
    let s_revoked = new_session("ses_reset_revoked");
    store.upsert_session(&s_revoked).await.unwrap();
    let (st, rev_body) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/policy/revoke", s_revoked.id),
        Some(OWNER_TOKEN),
        Some(json!({ "expected_revision": 0, "reason": "Keep revoked across reset" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "revoke failed: {rev_body}");
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{}/reset", s_revoked.id),
        Some(OWNER_TOKEN),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, rev_after) = load_record(store.as_ref(), &s_revoked.id).await.unwrap();
    let rev_after = rev_after.unwrap();
    assert_eq!(rev_after.revision, 1);
    assert!(rev_after.revoked);
    assert_eq!(rev_after.sync_state, PolicySyncState::Revoked);
}

#[tokio::test]
async fn cross_provider_fallback_preserves_saved_read_only_without_override() {
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();

    // 1. Saved Claude `plan` (read-only) falling back to Codex manifest with `workspace-write`.
    let claude_session = "ses_claude_plan_to_codex";
    let claude_record = SessionPolicyRecord {
        foreground_agent_id: None,
        revision: 1,
        session_id: claude_session.into(),
        account_id: accounts::DEFAULT_ACCOUNT_ID.into(),
        provider: PolicyProvider::ClaudeCli,
        sync_state: PolicySyncState::Effective,
        desired: Some(NormalizedPolicy {
            permission_mode: Some("plan".into()),
            ..Default::default()
        }),
        configured: Some(NormalizedPolicy {
            permission_mode: Some("plan".into()),
            ..Default::default()
        }),
        effective: Some(NormalizedPolicy {
            permission_mode: Some("plan".into()),
            ..Default::default()
        }),
        proven_callable: true,
        revoked: false,
        last_actor: None,
        last_source: None,
        last_receipt: None,
        last_error: None,
        updated_at: now(),
        verified_at: Some(now()),
    };
    save_record(store.as_ref(), claude_session, 0, &claude_record)
        .await
        .unwrap();
    let codex_write_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": ["nonexistent"],
        "protocol": "codex-app-server",
        "sandbox": "workspace-write",
        "approval_policy": "on-request"
    }))
    .unwrap();
    let codex_plan = resolve_codex_turn_policy(
        store.as_ref(),
        claude_session,
        accounts::DEFAULT_ACCOUNT_ID,
        &codex_write_entry,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(codex_plan.expected_sandbox.as_deref(), Some("read-only"));
    assert_eq!(
        codex_plan.expected_approval_policy.as_deref(),
        Some("on-request")
    );

    // 2. Saved Codex `read-only` (without `permission_mode`) falling back to Claude `acceptEdits`.
    let codex_session = "ses_codex_ro_to_claude";
    let codex_record = SessionPolicyRecord {
        foreground_agent_id: None,
        revision: 1,
        session_id: codex_session.into(),
        account_id: accounts::DEFAULT_ACCOUNT_ID.into(),
        provider: PolicyProvider::CodexAppServer,
        sync_state: PolicySyncState::Effective,
        desired: Some(NormalizedPolicy {
            sandbox: Some("read-only".into()),
            approval_policy: Some("on-request".into()),
            ..Default::default()
        }),
        configured: Some(NormalizedPolicy {
            sandbox: Some("read-only".into()),
            approval_policy: Some("on-request".into()),
            ..Default::default()
        }),
        effective: Some(NormalizedPolicy {
            sandbox: Some("read-only".into()),
            approval_policy: Some("on-request".into()),
            ..Default::default()
        }),
        proven_callable: true,
        revoked: false,
        last_actor: None,
        last_source: None,
        last_receipt: None,
        last_error: None,
        updated_at: now(),
        verified_at: Some(now()),
    };
    save_record(store.as_ref(), codex_session, 0, &codex_record)
        .await
        .unwrap();
    let claude_write_entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": ["nonexistent"],
        "protocol": "claude-cli",
        "permission_mode": "acceptEdits"
    }))
    .unwrap();
    let claude_plan = resolve_claude_turn_policy(
        store.as_ref(),
        codex_session,
        accounts::DEFAULT_ACCOUNT_ID,
        &claude_write_entry,
        None,
    )
    .await
    .unwrap();
    assert_eq!(claude_plan.expected_claude_mode.as_deref(), Some("plan"));
}

#[test]
fn codex_readback_rejects_extra_writable_roots_and_allows_workspace_subpaths() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let subpath = workspace.join("sub");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&subpath).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let ws_str = workspace.to_string_lossy().to_string();
    let sub_str = subpath.to_string_lossy().to_string();
    let outside_str = outside.to_string_lossy().to_string();

    // Full strict native object with empty writableRoots or subpath within verified workspace passes.
    for sandbox in [
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [&ws_str],
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [&sub_str],
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writable_roots": [&sub_str],
            "network_access": false,
            "exclude_tmpdir_env_var": true,
            "exclude_slash_tmp": true
        }),
    ] {
        assert!(
            verify_codex_readback_with_workspace(
                &sandbox,
                &json!("never"),
                &json!("gpt-5.4"),
                &Value::Null,
                Some("workspace-write"),
                true,
                Some("never"),
                true,
                Some(&ws_str),
            )
            .is_ok(),
            "expected valid workspace-scoped readback: {sandbox}"
        );
    }

    // Scoped read-only with explicit networkAccess: false passes.
    assert!(verify_codex_readback_with_workspace(
        &json!({"type": "readOnly", "networkAccess": false}),
        &json!("never"),
        &json!("gpt-5.4"),
        &Value::Null,
        Some("read-only"),
        true,
        Some("never"),
        true,
        Some(&ws_str),
    )
    .is_ok());

    // Scoped workspace-write rejects network access, temp dir opt-ins, missing fields, and bare strings.
    for sandbox in [
        json!("workspace-write"),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": true,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writable_roots": [],
            "network_access": true,
            "exclude_tmpdir_env_var": true,
            "exclude_slash_tmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "network_access": true,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "excludeTmpdirEnvVar": false,
            "excludeSlashTmp": true
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": false
        }),
        json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false
        }),
        json!({
            "type": "workspaceWrite",
            "networkAccess": false,
            "excludeTmpdirEnvVar": true,
            "excludeSlashTmp": true
        }),
    ] {
        let err = verify_codex_readback_with_workspace(
            &sandbox,
            &json!("never"),
            &json!("gpt-5.4"),
            &Value::Null,
            Some("workspace-write"),
            true,
            Some("never"),
            true,
            Some(&ws_str),
        )
        .unwrap_err();
        assert_eq!(
            err.0,
            PolicySyncState::Rejected,
            "sandbox={sandbox} err={err:?}"
        );
    }

    // Scoped read-only rejects bare strings and enabled/missing networkAccess.
    for sandbox in [
        json!("read-only"),
        json!({"type": "readOnly"}),
        json!({"type": "readOnly", "networkAccess": true}),
    ] {
        let err = verify_codex_readback_with_workspace(
            &sandbox,
            &json!("never"),
            &json!("gpt-5.4"),
            &Value::Null,
            Some("read-only"),
            true,
            Some("never"),
            true,
            Some(&ws_str),
        )
        .unwrap_err();
        assert_eq!(
            err.0,
            PolicySyncState::Rejected,
            "sandbox={sandbox} err={err:?}"
        );
    }

    // Ask mode (on-request) preserves existing string/partial-object semantics.
    assert!(verify_codex_readback_with_workspace(
        &json!("workspace-write"),
        &json!("on-request"),
        &json!("gpt-5.4"),
        &Value::Null,
        Some("workspace-write"),
        true,
        Some("on-request"),
        true,
        Some(&ws_str),
    )
    .is_ok());

    // Redaction: sanitize_sandbox_readback strips unknown keys and raw paths.
    let sanitized = sanitize_sandbox_readback(&json!({
        "type": "workspaceWrite",
        "writableRoots": [&outside_str],
        "networkAccess": true,
        "excludeTmpdirEnvVar": false,
        "excludeSlashTmp": false,
        "secret": "sk-should-never-leak"
    }));
    let sanitized_str = sanitized.to_string();
    assert!(!sanitized_str.contains(&outside_str));
    assert!(!sanitized_str.contains("sk-should-never-leak"));
    assert_eq!(sanitized["type"], "workspace-write");
    assert_eq!(sanitized["network_access"], true);
    assert_eq!(sanitized["exclude_tmpdir_env_var"], false);
    assert_eq!(sanitized["exclude_slash_tmp"], false);
    assert_eq!(sanitized["writable_roots_count"], 1);

    // Extra writable root outside workspace (camelCase & snake_case) is rejected.
    for sandbox in [
        json!({"type": "workspaceWrite", "writableRoots": [&outside_str], "networkAccess": false}),
        json!({"type": "workspaceWrite", "writable_roots": [&outside_str], "networkAccess": false}),
        json!({"type": "workspaceWrite", "writableRoots": [&sub_str, &outside_str]}),
        json!({"type": "readOnly", "writableRoots": [&ws_str]}),
        json!({"type": "workspaceWrite", "writableRoots": "not-an-array"}),
        json!({"type": "workspaceWrite", "writableRoots": [123]}),
    ] {
        let err = verify_codex_readback_with_workspace(
            &sandbox,
            &json!("never"),
            &json!("gpt-5.4"),
            &Value::Null,
            None,
            false,
            None,
            false,
            Some(&ws_str),
        )
        .unwrap_err();
        assert_eq!(
            err.0,
            PolicySyncState::Rejected,
            "sandbox={sandbox} err={err:?}"
        );
    }

    // Without a verified session workspace, any non-empty writable root fails closed.
    let err = verify_codex_readback(
        &json!({"type": "workspaceWrite", "writableRoots": [&sub_str]}),
        &json!("never"),
        &json!("gpt-5.4"),
        &Value::Null,
        Some("workspace-write"),
        true,
        Some("never"),
        true,
    )
    .unwrap_err();
    assert_eq!(err.0, PolicySyncState::Rejected);
}

#[tokio::test]
async fn codex_extra_writable_root_is_rejected_before_turn_start() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let script = dir.path().join("mock_codex_scope.cjs");
    let capture = dir.path().join("captured_turn.json");
    std::fs::write(
        &script,
        r#"
const fs = require('fs');
const readline = require('readline');
const outside = process.env.MOCK_OUTSIDE_ROOT;
const capture = process.env.MOCK_TURN_CAPTURE;
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { protocolVersion: '2025-11-25' } }) + '\n');
  } else if (msg.method === 'thread/start') {
    process.stdout.write(JSON.stringify({
      id: msg.id,
      result: {
        thread: { id: 'thr-extra-root' },
        model: 'gpt-5.4',
        cwd: msg.params.cwd,
        sandbox: { type: 'workspaceWrite', writableRoots: [outside], networkAccess: false },
        approvalPolicy: 'never'
      }
    }) + '\n');
  } else if (msg.method === 'turn/start') {
    fs.writeFileSync(capture, JSON.stringify(msg));
    process.stdout.write(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-should-not-run' } } }) + '\n');
  }
});
"#,
    )
    .unwrap();

    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let approvals = run_approvals::PendingRunApprovals::default();
    let pool = codex_app_server::WarmSessions::default();
    let session = new_session("codex-agent");
    store.upsert_session(&session).await.unwrap();
    let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
        "command": ["node", script.to_string_lossy()],
        "protocol": "codex-app-server",
        "cwd": workspace.to_string_lossy(),
        "env": {
            "MOCK_OUTSIDE_ROOT": outside.to_string_lossy(),
            "MOCK_TURN_CAPTURE": capture.to_string_lossy(),
        }
    }))
    .unwrap();
    // Explicitly configure scoped non-interactive policy (workspace-write + never).
    save_record(
        store.as_ref(),
        &session.id,
        0,
        &SessionPolicyRecord {
            revision: 1,
            foreground_agent_id: None,
            session_id: session.id.clone(),
            account_id: accounts::DEFAULT_ACCOUNT_ID.into(),
            provider: PolicyProvider::CodexAppServer,
            sync_state: PolicySyncState::Configured,
            desired: Some(NormalizedPolicy {
                sandbox: Some("workspace-write".into()),
                approval_policy: Some("never".into()),
                ..Default::default()
            }),
            configured: Some(NormalizedPolicy {
                permission_mode: Some("workspace-write".into()),
                sandbox: Some("workspace-write".into()),
                approval_policy: Some("never".into()),
                ..Default::default()
            }),
            effective: None,
            proven_callable: false,
            revoked: false,
            last_actor: Some("owner".into()),
            last_source: Some("http".into()),
            last_receipt: None,
            last_error: None,
            updated_at: now(),
            verified_at: None,
        },
    )
    .await
    .unwrap();

    let at = now();
    let mut task: TaskRecord = serde_json::from_value(json!({
        "id": "codex-extra-root-run",
        "agent_id": "codex-agent",
        "session_id": session.id,
        "source": "web",
        "kind": "prompt",
        "prompt": "inspect workspace",
        "status": "queued",
        "attempts": 0,
        "max_attempts": 1,
        "run_after": at,
        "created_at": at,
        "updated_at": at,
    }))
    .unwrap();
    store.enqueue_task(&task, None).await.unwrap();
    task = store
        .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user_msg = conversations::message_record(&session.id, "user", "inspect workspace");
    assert!(store
        .prepare_prompt_attempt(&task, &user_msg)
        .await
        .unwrap());

    let res = codex_app_server::prompt(
        &crate::agent_env::Launch::default(),
        None,
        None,
        &entry,
        None,
        &[],
        &json!([{"type": "text", "text": "inspect workspace"}]),
        DeltaSink {
            store: store.as_ref(),
            task: &task,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        },
        &user_msg,
        Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
        None,
        None,
    )
    .await;
    assert!(res.is_err(), "extra writableRoot must be rejected: {res:?}");
    assert!(
        !capture.exists(),
        "turn/start must never be sent when native sandbox broadens writableRoots"
    );
    let events = store.list_events(&session.id, 0).await.unwrap();
    let rejected = events
        .iter()
        .find(|e| e.event_type == "prompt.policy.rejected")
        .expect("prompt.policy.rejected must be emitted");
    let rejected_str = rejected.data.to_string();
    assert!(
        !rejected_str.contains(&outside.to_string_lossy().to_string()),
        "rejection event must not leak raw outside path: {rejected_str}"
    );
}

#[tokio::test]
async fn codex_scoped_rejects_network_temp_cwd_and_sends_strict_thread_config() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let other_dir = dir.path().join("other");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&other_dir).unwrap();
    let script = dir.path().join("mock_codex_scoped_strict.cjs");
    std::fs::write(
        &script,
        r#"
const fs = require('fs');
const readline = require('readline');
const mode = process.env.MOCK_MODE;
const turnCapture = process.env.MOCK_TURN_CAPTURE;
const threadCapture = process.env.MOCK_THREAD_CAPTURE;
const otherDir = process.env.MOCK_OTHER_DIR;
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { protocolVersion: '2025-11-25' } }) + '\n');
  } else if (msg.method === 'thread/start') {
    fs.writeFileSync(threadCapture, JSON.stringify(msg.params));
    let sandbox = {
      type: 'workspaceWrite',
      writableRoots: [],
      networkAccess: false,
      excludeTmpdirEnvVar: true,
      excludeSlashTmp: true,
    };
    let cwd = msg.params.cwd;
    if (mode === 'network') {
      sandbox.networkAccess = true;
      sandbox.secretToken = 'sk-never-leak';
    } else if (mode === 'tmpdir') {
      sandbox.excludeTmpdirEnvVar = false;
      sandbox.excludeSlashTmp = false;
    } else if (mode === 'string') {
      sandbox = 'workspace-write';
    } else if (mode === 'cwd') {
      cwd = otherDir;
    }
    process.stdout.write(JSON.stringify({
      id: msg.id,
      result: {
        thread: { id: 'thr-' + mode },
        model: 'gpt-5.4',
        cwd,
        sandbox,
        approvalPolicy: 'never'
      }
    }) + '\n');
  } else if (msg.method === 'turn/start') {
    fs.writeFileSync(turnCapture, JSON.stringify(msg.params));
    process.stdout.write(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-' + mode } } }) + '\n');
    process.stdout.write(JSON.stringify({
      method: 'item/agentMessage/delta',
      params: { threadId: msg.params.threadId, turnId: 'turn-' + mode, delta: 'scoped ok' }
    }) + '\n');
    process.stdout.write(JSON.stringify({
      method: 'turn/completed',
      params: { threadId: msg.params.threadId, turn: { id: 'turn-' + mode, status: 'completed' } }
    }) + '\n');
  }
});
"#,
    )
    .unwrap();

    for (mode, should_succeed) in [
        ("strict", true),
        ("network", false),
        ("tmpdir", false),
        ("string", false),
        ("cwd", false),
    ] {
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let approvals = run_approvals::PendingRunApprovals::default();
        let pool = codex_app_server::WarmSessions::default();
        let session = new_session("codex-agent");
        store.upsert_session(&session).await.unwrap();
        let turn_capture = dir.path().join(format!("turn_{mode}.json"));
        let thread_capture = dir.path().join(format!("thread_{mode}.json"));
        let entry: cuemesh_manifest::Entrypoint = serde_json::from_value(json!({
            "command": ["node", script.to_string_lossy()],
            "protocol": "codex-app-server",
            "cwd": workspace.to_string_lossy(),
            "env": {
                "MOCK_MODE": mode,
                "MOCK_TURN_CAPTURE": turn_capture.to_string_lossy(),
                "MOCK_THREAD_CAPTURE": thread_capture.to_string_lossy(),
                "MOCK_OTHER_DIR": other_dir.to_string_lossy(),
            }
        }))
        .unwrap();
        save_record(
            store.as_ref(),
            &session.id,
            0,
            &SessionPolicyRecord {
                revision: 1,
                foreground_agent_id: None,
                session_id: session.id.clone(),
                account_id: accounts::DEFAULT_ACCOUNT_ID.into(),
                provider: PolicyProvider::CodexAppServer,
                sync_state: PolicySyncState::Configured,
                desired: Some(NormalizedPolicy {
                    sandbox: Some("workspace-write".into()),
                    approval_policy: Some("never".into()),
                    ..Default::default()
                }),
                configured: Some(NormalizedPolicy {
                    permission_mode: Some("workspace-write".into()),
                    sandbox: Some("workspace-write".into()),
                    approval_policy: Some("never".into()),
                    ..Default::default()
                }),
                effective: None,
                proven_callable: false,
                revoked: false,
                last_actor: Some("owner".into()),
                last_source: Some("http".into()),
                last_receipt: None,
                last_error: None,
                updated_at: now(),
                verified_at: None,
            },
        )
        .await
        .unwrap();

        let at = now();
        let mut task: TaskRecord = serde_json::from_value(json!({
            "id": format!("codex-scoped-{mode}"),
            "agent_id": "codex-agent",
            "session_id": session.id,
            "source": "web",
            "kind": "prompt",
            "prompt": "inspect workspace",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at,
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        task = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user_msg = conversations::message_record(&session.id, "user", "inspect workspace");
        assert!(store
            .prepare_prompt_attempt(&task, &user_msg)
            .await
            .unwrap());

        let res = codex_app_server::prompt(
            &crate::agent_env::Launch::default(),
            None,
            None,
            &entry,
            None,
            &[],
            &json!([{"type": "text", "text": "inspect workspace"}]),
            DeltaSink {
                store: store.as_ref(),
                task: &task,
                approvals: &approvals,
                media: None,
                privacy: &crate::stream_privacy::Stream::default(),
                receipts: None,
            },
            &user_msg,
            Some((&pool, accounts::DEFAULT_ACCOUNT_ID)),
            None,
            None,
        )
        .await;
        pool.close_all().await;

        let thread_params: Value =
            serde_json::from_str(&std::fs::read_to_string(&thread_capture).unwrap()).unwrap();
        assert_eq!(
            thread_params["config"]["sandbox_workspace_write"],
            json!({
                "network_access": false,
                "exclude_tmpdir_env_var": true,
                "exclude_slash_tmp": true,
            }),
            "mode={mode}: thread/start must request strict per-thread sandbox_workspace_write config"
        );

        if should_succeed {
            assert!(res.is_ok(), "strict scoped mode should succeed: {res:?}");
            let turn_params: Value =
                serde_json::from_str(&std::fs::read_to_string(&turn_capture).unwrap()).unwrap();
            assert_eq!(
                turn_params["sandboxPolicy"],
                json!({
                    "type": "workspaceWrite",
                    "writableRoots": [],
                    "networkAccess": false,
                    "excludeTmpdirEnvVar": true,
                    "excludeSlashTmp": true,
                })
            );
        } else {
            assert!(res.is_err(), "mode={mode} must be rejected");
            assert!(
                !turn_capture.exists(),
                "mode={mode}: turn/start must not be sent"
            );
            let events = store.list_events(&session.id, 0).await.unwrap();
            let rejected = events
                .iter()
                .find(|e| e.event_type == "prompt.policy.rejected")
                .expect("prompt.policy.rejected must be emitted");
            let payload_str = rejected.data.to_string();
            assert!(!payload_str.contains("sk-never-leak"));
            assert!(!payload_str.contains(&other_dir.to_string_lossy().to_string()));
        }
    }
}
