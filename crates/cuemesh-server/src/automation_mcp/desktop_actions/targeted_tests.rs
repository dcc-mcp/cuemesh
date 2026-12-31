//! In-process Axum and MCP calls. The SSE peer is the only simulated edge.
use super::*;
use crate::{
    automation_mcp::{project_scope, rpc},
    AppState, Directory,
};
use axum::{
    body::{to_bytes, Body, BodyDataStream},
    extract::State,
    http::{HeaderMap, HeaderValue, Request as HttpRequest, StatusCode},
    response::IntoResponse,
    Json, Router,
};
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;
use tower::ServiceExt;

mod conversation_contract;

const HEADER: &str = "x-cuemesh-surface";
const ENVIRONMENT: &str = "get_workspace_environment";

async fn fixture() -> (tempfile::TempDir, Scope) {
    let root = tempfile::tempdir().unwrap();
    let directory = Directory::new(cuemesh_manifest::ManifestSet {
        team: Default::default(),
        files: Vec::new(),
    });
    let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
    use cuemesh_persist::Store;
    store.migrate().await.unwrap();
    let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_personal_directory(root.path().join("personal"))
        .with_manifest_directory(root.path().join("manifests"));
    (root, project_scope::claimed(state, "session").await)
}

async fn call(scope: &Scope, name: &str, args: Value) -> Value {
    let request = json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
        "params":{"name":name,"arguments":args}});
    let response = rpc(State(scope.clone()), HeaderMap::new(), Json(request))
        .await
        .into_response();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 256 * 1024).await.unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].take()
}

fn payload(reply: &Value) -> Value {
    serde_json::from_str(reply["content"][0]["text"].as_str().unwrap()).unwrap()
}

struct Window {
    app: Router,
    stream: BodyDataStream,
    headers: HeaderMap,
}

impl Window {
    async fn open(scope: &Scope, id: &str, session: &str, actions: &[&str]) -> Self {
        Self::connect(&scope.state, id, session, actions, HeaderMap::new()).await
    }

    async fn connect(
        state: &AppState,
        id: &str,
        session: &str,
        actions: &[&str],
        mut headers: HeaderMap,
    ) -> Self {
        let app = crate::router(state.clone());
        let mut request = HttpRequest::get(format!(
            "/api/v1/client/actions/stream?after=0&clientId={id}"
        ))
        .body(Body::empty())
        .unwrap();
        request.headers_mut().extend(headers.clone());
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        headers.insert(HEADER, response.headers()[HEADER].clone());
        let stream = response.into_body().into_data_stream();
        let window = Self {
            app,
            stream,
            headers,
        };
        window.post("/api/v1/client/state", json!({
            "clientId":id,"appName":"DCC Buddy","activeAgentId":"buddy","activeSessionId":session,
            "actionCatalogVersion":"1.1.0","supportedActions":actions,
            "actionCatalog":actions.iter().map(|action| json!({
                "id":action, "callable":true, "currentlyAvailable":true
            })).collect::<Vec<_>>()
        })).await;
        window
    }

    async fn post(&self, url: &str, body: Value) {
        let mut request = HttpRequest::post(url)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        request.headers_mut().extend(self.headers.clone());
        let response = self.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    async fn event(&mut self) -> Value {
        let bytes = timeout(Duration::from_secs(2), self.stream.next())
            .await
            .expect("missing targeted action")
            .unwrap()
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        let data = text
            .lines()
            .find_map(|line| line.strip_prefix("data:"))
            .unwrap();
        let event: Value = serde_json::from_str(data).unwrap();
        assert_eq!(event["targetClientId"], "current");
        assert_eq!(event["agentId"], "buddy");
        assert_eq!(event["sessionId"], "session");
        assert_eq!(event["runId"], "run_session");
        event
    }

    async fn respond(&self, event: &Value, result: Value, error: Option<&str>) {
        self.post(
            "/api/v1/client/actions/result",
            json!({
                "actionId":event["id"], "action":event["action"],"seq":event["seq"],
                "ok":error.is_none(), "result":result, "error":error,
            }),
        )
        .await;
    }

    async fn exchange(
        &mut self,
        scope: &Scope,
        name: &str,
        input: Value,
        result: Value,
        error: Option<&str>,
    ) -> (Value, Value) {
        let invocation = call(scope, name, input);
        tokio::pin!(invocation);
        let event = tokio::select! {
            biased;
            _ = &mut invocation => panic!("MCP returned without waiting for the Desktop receipt"),
            event = self.event() => event,
        };
        self.respond(&event, result, error).await;
        (event, invocation.await)
    }
}

#[tokio::test]
async fn scoped_and_core_actions_wait_for_private_verified_results() {
    let (_root, scope) = fixture().await;
    let mut actions = SCOPED.to_vec();
    actions.extend([
        "get_appearance",
        "set_appearance",
        "collapse_side_panels",
        "open_report",
        "navigate_view",
    ]);
    let mut window = Window::open(&scope, "current", "session", &actions).await;
    for (input, expected) in [
        (json!({"action":"get_collaboration_state"}), json!({})),
        (
            json!({"action":"list_collaboration_items","kind":"review","limit":3}),
            json!({"kind":"review","limit":3}),
        ),
        (
            json!({"action":"open_collaboration_item","id":"item"}),
            json!({"id":"item"}),
        ),
        (
            json!({"action":"query_library","threadId":"local"}),
            json!({"threadId":"local"}),
        ),
        (
            json!({"action":"open_library_item","id":"output"}),
            json!({"id":"output"}),
        ),
        (
            json!({"action":"manage_sidebar","operation":"list"}),
            json!({"operation":"list"}),
        ),
        (
            json!({"action":"inspect_diagram","surface":"report"}),
            json!({"surface":"report"}),
        ),
        (json!({"action":"get_appearance"}), json!({})),
        (
            json!({"action":"set_appearance","theme":" light "}),
            json!({"theme":"light"}),
        ),
        (
            json!({"action":"collapse_side_panels","right":false}),
            json!({"left":true,"right":false}),
        ),
        (
            json!({"action":"open_report","markdown":" private-markdown "}),
            json!({"title":"Agent Report","markdown":"private-markdown"}),
        ),
        (
            json!({"action":"navigate_view","view":"inbox"}),
            json!({"view":"inbox"}),
        ),
    ] {
        let result = json!({"status":"ok","marker":"private-result"});
        let (event, reply) = window
            .exchange(&scope, CONTROL, input.clone(), result.clone(), None)
            .await;
        assert_eq!(event["action"], input["action"]);
        assert_eq!(event["params"], expected);
        assert_eq!(reply["isError"], false);
        let data = payload(&reply);
        assert_eq!(data["actionId"], event["id"]);
        assert_eq!(data["seq"], event["seq"]);
        assert_eq!(data["verified"], true);
        assert_eq!(data["result"], result);
        assert!(data.get("params").is_none());
        assert!(!reply.to_string().contains("private-markdown"));
        assert!(scope
            .state
            .surface_bridge
            .action_result(event["id"].as_str().unwrap())
            .await
            .is_none());
    }
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
    assert!(!workspace_root(&scope.state, &scope.agent).exists());
}

#[tokio::test]
async fn conversation_display_checks_rendering_and_never_echoes_unexpected_fields() {
    let (_root, scope) = fixture().await;
    let actions = contract::ACTIONS.iter().map(|v| v.id).collect::<Vec<_>>();
    assert!(actions.len() > 24);
    let mut window = Window::open(&scope, "current", "session", &actions).await;
    assert_eq!(Desktop::current(&scope, true).await.actions(), actions);
    let mut receipt = json!({
        "display":"hidden","explicit":true,"persisted":true,
        "render":{"state":"applied","turns":2,"traces":0,"groups":0,"expanded":0,"summaries":0},
        "fullAccess":{"state":"unavailable","reason":"background","agentCanGrant":false}
    });
    let (_, read) = window
        .exchange(
            &scope,
            CONTROL,
            json!({"action":conversation::INSPECT}),
            receipt.clone(),
            None,
        )
        .await;
    assert_eq!(payload(&read)["result"], receipt);
    let update =
        json!({"action":conversation::SET, "display":"hidden","expected_display":"expanded"});
    for path in [
        "/display",
        "/persisted",
        "/fullAccess/agentCanGrant",
        "/render/state",
        "/render/traces",
        "/fullAccess/reason",
        "extra",
    ] {
        let mut invalid = receipt.clone();
        if path == "extra" {
            invalid["body"] = json!("must-not-appear");
        } else {
            *invalid.pointer_mut(path).unwrap() = match path {
                "/display" => json!("minimal"),
                "/persisted" => json!(false),
                "/fullAccess/agentCanGrant" => json!(true),
                "/render/state" => json!("not_mounted"),
                "/render/traces" => json!(1),
                _ => json!("must-not-appear"),
            };
        }
        let (_, rejected) = window
            .exchange(&scope, CONTROL, update.clone(), invalid, None)
            .await;
        assert_eq!(rejected["isError"], true, "{path}");
        assert!(!rejected.to_string().contains("must-not-appear"));
    }
    for display in conversation::DISPLAYS {
        receipt["display"] = json!(display);
        let (event, reply) = window.exchange(&scope, CONTROL,
            json!({"action":conversation::SET, "display":display, "expected_display":"minimal"}),
            receipt.clone(), None).await;
        assert_eq!(
            event["params"],
            json!({"display":display,"expected_display":"minimal"})
        );
        assert_eq!(payload(&reply)["verified"], true);
    }
    let (_, conflict) = window
        .exchange(
            &scope,
            CONTROL,
            update,
            json!({"message":"do-not-echo"}),
            Some("display_conflict"),
        )
        .await;
    assert_eq!(payload(&conflict)["error"], "display_conflict");
    assert!(!conflict.to_string().contains("do-not-echo"));
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn approval_required_is_an_error_and_does_not_return_a_proposal() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &["manage_sidebar"]).await;
    let (_,reply) = window.exchange(&scope,CONTROL,
        json!({"action":"manage_sidebar","operation":"remove","scope":"project","id":"personal.review"}),
        json!({"ok":false,"code":"approval_required","proposal":"private-proposal"}),Some("approval_required")).await;
    assert_eq!(reply["isError"], true);
    assert_eq!(payload(&reply)["verified"], false);
    assert_eq!(payload(&reply)["result"]["code"], "approval_required");
    assert!(!reply.to_string().contains("private-proposal"));
}

#[tokio::test]
async fn environment_and_capabilities_use_the_same_live_client() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &[STATE, "manage_sidebar"]).await;
    let _other = Window::open(&scope, "other", "different", &["query_library"]).await;
    let summary = json!({"status":"ok","counts":{"tasks":2},"selectedProject":"synthetic"});
    let (event, reply) = window
        .exchange(&scope, ENVIRONMENT, json!({}), summary.clone(), None)
        .await;
    assert_eq!(event["action"], STATE);
    assert_eq!(event["params"], json!({}));
    let data = payload(&reply);
    assert_eq!(data["desktopState"]["clientId"], "current");
    assert_eq!(data["desktopState"]["actionCatalogVersion"], "1.1.0");
    assert_eq!(data["availableUiActions"], json!([STATE, "manage_sidebar"]));
    assert_eq!(data["collaborationState"], summary);
    let caps = payload(&call(&scope, "get_effective_capabilities", json!({})).await);
    assert_eq!(
        caps["domains"]["workspace"]["supported_actions"],
        data["availableUiActions"]
    );
    assert!(!caps.to_string().contains("synthetic"));
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn mismatched_ambiguous_unsupported_and_stale_targets_cannot_broadcast() {
    let (_root, scope) = fixture().await;
    let _other = Window::open(&scope, "other", "different", &[STATE, "get_appearance"]).await;
    let appearance = json!({"action":"get_appearance"});
    let summary = json!({"action":STATE});
    assert_eq!(
        call(&scope, CONTROL, appearance.clone()).await["isError"],
        true
    );
    let data = payload(&call(&scope, ENVIRONMENT, json!({})).await);
    assert_eq!(data["clientConnected"], false);
    assert_eq!(data["availableUiActions"], json!([]));
    assert!(data["desktopState"].is_null());
    assert!(data.get("collaborationState").is_none());
    let _current = Window::open(&scope, "current", "session", &[STATE]).await;
    assert_eq!(
        call(&scope, CONTROL, appearance.clone()).await["isError"],
        true
    );
    let mut stale = scope.clone();
    stale.lease_generation += 1;
    assert_eq!(
        call(&stale, CONTROL, summary.clone()).await["isError"],
        true
    );
    let data = payload(&call(&stale, ENVIRONMENT, json!({})).await);
    assert!(data.get("collaborationState").is_none());
    assert_eq!(data["availableUiActions"], json!([]));
    let _second = Window::open(&scope, "second", "session", &[STATE, "get_appearance"]).await;
    assert_eq!(call(&scope, CONTROL, summary).await["isError"], true);
    assert_eq!(call(&scope, CONTROL, appearance).await["isError"], true);
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn revoked_policy_ended_turn_or_expired_lease_withholds_an_inflight_result() {
    for change in ["policy", "turn", "lease"] {
        let (root, mut scope) = fixture().await;
        let path = root.path().join("test-access.yaml");
        std::fs::write(&path, "{}").unwrap();
        scope.state = scope.state.with_resource_policy(path.clone()).unwrap();
        let mut window =
            Window::open(&scope, "current", "session", &["query_library", STATE]).await;
        let invocation = call(&scope, CONTROL, json!({"action":"query_library"}));
        tokio::pin!(invocation);
        let event = tokio::select! {
            _ = &mut invocation => panic!("expected an in-flight request"),
            event = window.event() => event,
        };
        match change {
            "policy" => {
                std::fs::write(path, "mcp_servers: {cuemesh_automation: read_only}").unwrap()
            }
            "turn" => scope.active.store(false, Ordering::SeqCst),
            _ => {
                let mut expired = scope
                    .state
                    .store
                    .get_task(&scope.run)
                    .await
                    .unwrap()
                    .unwrap();
                expired.lease_until = Some("2001-01-01T00:00:00Z".into());
                scope.state.store.upsert_task(&expired).await.unwrap();
            }
        }
        window
            .respond(&event, json!({"items":["withheld-content"]}), None)
            .await;
        let denied = invocation.await;
        assert_eq!(denied["isError"], true);
        assert!(!denied.to_string().contains("withheld-content"));
        if change != "turn" {
            let env = payload(&call(&scope, ENVIRONMENT, json!({})).await);
            assert_eq!(env["availableUiActions"], json!([]));
            assert!(env.get("collaborationState").is_none());
        }
    }
}

#[tokio::test]
async fn legacy_snapshot_cannot_advertise_or_receive_private_actions() {
    let (_root, scope) = fixture().await;
    let bridge = &scope.state.surface_bridge;
    bridge
        .update_snapshot(SurfaceSnapshot {
            client_id: "legacy".into(),
            supported_actions: vec![
                "open_report".into(),
                STATE.into(),
                "compose_home_art".into(),
            ],
            action_catalog: vec![json!({"id":STATE,"currentlyAvailable":true})],
            ..Default::default()
        })
        .await;
    let data = payload(&call(&scope, ENVIRONMENT, json!({})).await);
    assert_eq!(
        data["desktopState"]["supportedActions"],
        json!(["open_report"])
    );
    assert_eq!(
        data["desktopState"]["actionCatalog"][0]["currentlyAvailable"],
        false
    );
    assert!(data.get("collaborationState").is_none());
    assert_eq!(
        call(&scope, CONTROL, json!({"action":STATE})).await["isError"],
        true
    );
    let inspect = json!({"action":"compose_home_art","operation":"inspect"});
    assert_eq!(call(&scope, CONTROL, inspect).await["isError"], true);
    assert!(bridge.history_snapshot().await.is_empty());
    let report = call(
        &scope,
        CONTROL,
        json!({"action":"open_report","markdown":"legacy-contents"}),
    )
    .await;
    assert_eq!(report["isError"], false);
    assert_eq!(payload(&report)["dispatched"], true);
    assert_eq!(payload(&report)["verified"], false);
    assert!(!report.to_string().contains("legacy-contents"));
    assert_eq!(bridge.history_snapshot().await.len(), 1);
}

#[tokio::test]
async fn panel_and_diagram_failures_return_typed_evidence_without_diagnostics() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(
        &scope,
        "current",
        "session",
        &[
            "collapse_side_panels",
            "inspect_diagram",
            "open_report",
            "set_appearance",
        ],
    )
    .await;
    let (_, reply) = window
        .exchange(
            &scope,
            CONTROL,
            json!({"action":"collapse_side_panels"}),
            json!({"partialFailure":true,"leftOk":true,"rightOk":false,"tabsPreserved":true,
               "liveCallPreserved":false, "tabs":["private-tab"],"debug":"private-error"}),
            Some("panel_verification_failed"),
        )
        .await;
    assert_eq!(reply["isError"], true);
    assert_eq!(
        payload(&reply)["result"],
        json!({
            "ok":false,"code":"panel_verification_failed","partialFailure":true,
            "leftOk":true,"rightOk":false,"tabsPreserved":true,"liveCallPreserved":false
        })
    );
    assert!(!reply.to_string().contains("private-"));
    for (error, status) in [
        ("parse_error", "parse_error"),
        ("unsupported", "unsupported"),
        ("not_rendered", "pending"),
    ] {
        let (_, reply) = window
            .exchange(
                &scope,
                CONTROL,
                json!({"action":"inspect_diagram","surface":"report"}),
                json!({"status":status,"surface":"report","theme":"dark","rendered":false,
                   "source":"private-source","message":"private-message"}),
                Some(error),
            )
            .await;
        let data = payload(&reply);
        assert_eq!(reply["isError"], true);
        assert_eq!(data["verified"], false);
        assert_eq!(data["error"], error);
        assert_eq!(
            data["result"],
            json!({"ok":false,"code":error,"status":status,"surface":"report","theme":"dark","rendered":false})
        );
        assert!(!reply.to_string().contains("private-"));
    }
    for error in [
        "parse_error",
        "unsupported",
        "pending",
        "not_rendered",
        "diagram_unavailable",
    ] {
        let (_, result) = window.exchange(
            &scope, CONTROL,
            json!({"action":"open_report","markdown":"private-markdown"}),
            json!({"status":error,"surface":"report","theme":"dark","diagramRenderingVerified":false,
                   "title":"private-title","details":"private-details"}),
            Some(error),
        ).await;
        let data = payload(&result);
        assert_eq!(result["isError"], true);
        assert_eq!(data["verified"], false);
        assert_eq!(data["error"], error);
        assert_eq!(data["result"]["status"], error);
        assert_eq!(data["result"]["diagramRenderingVerified"], false);
        assert!(!result.to_string().contains("private-"));
    }
    let (_, theme) = window
        .exchange(
            &scope,
            CONTROL,
            json!({"action":"set_appearance","theme":"light"}),
            json!({"saved":false,"reason":"private-profile"}),
            Some("theme_persistence_failed"),
        )
        .await;
    assert_eq!(payload(&theme)["error"], "theme_persistence_failed");
    assert_eq!(payload(&theme)["result"]["saved"], false);
    assert!(!theme.to_string().contains("private-"));
    let (_,bad) = window.exchange(&scope,CONTROL,json!({"action":"collapse_side_panels"}),
        json!({"code":"panel_verification_failed","leftOk":"private-value","rightOk":{"error":"private-error"}}), Some("private-message")).await;
    assert_eq!(bad["isError"], true);
    assert!(payload(&bad)["result"]["leftOk"].is_null());
    assert!(!bad.to_string().contains("private-"));
}

#[tokio::test]
async fn authorized_account_uses_only_its_own_connection_even_with_identical_turn_ids() {
    let (root, mut owner) = fixture().await;
    owner.state = owner
        .state
        .with_accounts_directory(root.path().join("accounts"));
    let (_, credential) = owner
        .state
        .accounts
        .create_account("fixture", None, Default::default(), false)
        .unwrap();
    let scoped = owner.state.for_account_id("fixture").await.unwrap();
    let account = project_scope::claimed(scoped, "session").await;
    let mut headers = HeaderMap::new();
    let mut authorization = HeaderValue::from_str(&format!("Bearer {credential}")).unwrap();
    authorization.set_sensitive(true);
    headers.insert("authorization", authorization);
    let mut window = Window::connect(
        &owner.state,
        "current",
        "session",
        &["query_library"],
        headers,
    )
    .await;
    let input = json!({"action":"query_library"});
    assert_eq!(call(&owner, CONTROL, input.clone()).await["isError"], true);
    let (_, reply) = window
        .exchange(
            &account,
            CONTROL,
            input,
            json!({"status":"empty","items":[]}),
            None,
        )
        .await;
    assert_eq!(reply["isError"], false);
    assert_eq!(payload(&reply)["result"]["status"], "empty");
    assert!(owner
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn legacy_control_waits_for_runtime_hand_back() {
    use cuemesh_persist::run_control::{Control, Effect};
    let (_root, scope) = fixture().await;
    let signal = |kind: &'static str| Control {
        run_id: scope.run.clone(),
        id: kind.into(),
        actor: "fixture".into(),
        source: "test".into(),
        kind,
        key_hash: kind.into(),
        fingerprint: kind.into(),
        payload: json!({}),
        received_at: cuemesh_persist::now(),
    };
    let store = &scope.state.store;
    store
        .apply_control(signal("takeover"), Effect::Takeover)
        .await
        .unwrap();
    assert!(store.taken_over(&scope.run).await.unwrap());
    // Call the handler directly so rpc's outer admission cannot mask a regression.
    let pending = control(&scope, json!({"action":"get_appearance"}), false);
    tokio::pin!(pending);
    assert!(timeout(Duration::from_millis(20), &mut pending)
        .await
        .is_err());
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
    store
        .apply_control(signal("hand_back"), Effect::HandBack)
        .await
        .unwrap();
    let result = timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["verified"], false);
    assert_eq!(scope.state.surface_bridge.history_snapshot().await.len(), 1);
}

#[tokio::test]
async fn registered_surface_catalog_drives_real_mcp_and_sse_without_legacy_fallback() {
    let (root, mut scope) = fixture().await;
    let policy_path = root.path().join("surface-policy.yaml");
    std::fs::write(&policy_path, "{}").unwrap();
    scope.state = scope
        .state
        .with_resource_policy(policy_path.clone())
        .unwrap();
    let mut window = Window::open(&scope, "current", "session", &[]).await;
    let catalog = |revision: u64| {
        json!({
            "clientId":"current","appName":"Fixture Surface","activeAgentId":"buddy","activeSessionId":"session",
            "extensionCatalog":{
                "contract":"cuemesh.surface-actions.v1","provider":"studio.tools","revision":revision,
                "actions":[{
                    "id":"studio.tools/set_marker","requestedAccess":"change","requiresLocalApproval":true,
                    "available":true,"inputSchema":{"type":"object"},"outputSchema":{"type":"object"}
                }]
            }
        })
    };
    window.post("/api/v1/client/state", catalog(1)).await;
    assert!(scope
        .state
        .surface_bridge
        .snapshot()
        .await
        .unwrap()
        .extension_catalog
        .is_none());
    let discover = json!({"operation":"discover"});
    assert_eq!(
        call(&scope, "surface_actions", discover.clone()).await["isError"],
        true
    );
    scope
        .state
        .harness
        .kernel
        .mount_plugin(cuemesh_manifest::profile::PluginEntry {
            id: "studio.tools".into(),
            name: "Fixture Surface".into(),
            disabled: false,
            order: 80,
            config: json!({}),
        })
        .unwrap();
    assert_eq!(
        call(&scope, "surface_actions", discover.clone()).await["isError"],
        true
    );
    scope
        .state
        .harness
        .kernel
        .replace_plugin_config(
            "studio.tools",
            json!({"contract":"cuemesh.surface-actions.v1"}),
        )
        .unwrap();
    std::fs::write(&policy_path, "tool_providers: {studio.tools: read_only}").unwrap();
    assert_eq!(
        call(&scope, "surface_actions", discover.clone()).await["isError"],
        true
    );
    std::fs::write(&policy_path, "{}").unwrap();
    let discovered = call(&scope, "surface_actions", discover.clone()).await;
    assert_eq!(discovered["isError"], false);
    let registered = payload(&discovered);
    assert_eq!(
        registered["catalog"]["actions"][0]["id"],
        "studio.tools/set_marker"
    );
    let catalog_id = registered["catalogId"].clone();
    let input = json!({"operation":"invoke","catalogId":catalog_id,"action":"studio.tools/set_marker","params":{"enabled":true}});
    let pending = call(&scope, "surface_actions", input.clone());
    tokio::pin!(pending);
    let event = tokio::select! {
        _ = &mut pending => panic!("MCP returned before receiving the extension result"),
        event = window.event() => event,
    };
    assert_eq!(event["action"], "studio.tools/set_marker");
    assert_eq!(event["catalogRevision"], 1);
    assert_eq!(event["params"]["enabled"], true);
    let receipt = |event: &Value| {
        json!({
            "actionId":event["id"],"action":event["action"],"seq":event["seq"],
            "catalogRevision":event["catalogRevision"],"ok":true,"result":{"confirmed":true}
        })
    };
    window
        .post("/api/v1/client/actions/result", receipt(&event))
        .await;
    let completed = pending.await;
    assert_eq!(completed["isError"], false);
    assert_eq!(payload(&completed)["receiptVerified"], true);
    // The server correlates a receipt; only the host can attest approval/effect.
    assert_eq!(payload(&completed)["verified"], false);
    assert_eq!(payload(&completed)["result"]["confirmed"], true);

    let mut foreign = input.clone();
    foreign["action"] = json!("foreign.tools/set_marker");
    assert_eq!(
        call(&scope, "surface_actions", foreign).await["isError"],
        true
    );

    let pending = call(&scope, "surface_actions", input.clone());
    tokio::pin!(pending);
    let _event = tokio::select! {
        _ = &mut pending => panic!("MCP returned before receiving the extension result"),
        event = window.event() => event,
    };
    window.post("/api/v1/client/state", catalog(2)).await;
    assert_eq!(
        timeout(Duration::from_secs(2), pending).await.unwrap()["isError"],
        true
    );
    // Old discovery cannot act after a new catalog revision.
    assert_eq!(
        call(&scope, "surface_actions", input).await["isError"],
        true
    );

    let refreshed = payload(&call(&scope, "surface_actions", discover.clone()).await);
    assert_ne!(refreshed["catalogId"], registered["catalogId"]);
    assert_eq!(refreshed["catalog"]["revision"], 2);
    let fresh = json!({"operation":"invoke","catalogId":refreshed["catalogId"],"action":"studio.tools/set_marker","params":{"enabled":true}});
    scope
        .state
        .harness
        .kernel
        .toggle_plugin("studio.tools", false)
        .unwrap();
    assert_eq!(
        call(&scope, "surface_actions", fresh).await["isError"],
        true
    );
    assert_eq!(
        call(&scope, "surface_actions", discover).await["isError"],
        true
    );
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn surface_plugin_disable_hides_actions_and_invalidates_inflight_receipt() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &["get_appearance"]).await;
    let input = json!({"action":"get_appearance"});
    let kernel = &scope.state.harness.kernel;
    kernel.toggle_plugin("surface-bridge", false).unwrap();
    assert!(Desktop::current(&scope, true).await.actions().is_empty());
    assert!(scope.require_tool(CONTROL).is_err());
    assert_eq!(call(&scope, CONTROL, input.clone()).await["isError"], true);
    assert!(timeout(Duration::from_millis(50), window.stream.next())
        .await
        .is_err());

    kernel.toggle_plugin("surface-bridge", true).unwrap();
    let pending = call(&scope, CONTROL, input.clone());
    tokio::pin!(pending);
    let event = tokio::select! {
        _ = &mut pending => panic!("MCP returned before receipt"),
        event = window.event() => event,
    };
    kernel.toggle_plugin("surface-bridge", false).unwrap();
    kernel.toggle_plugin("surface-bridge", true).unwrap();
    window.respond(&event, json!({"theme":"dark"}), None).await;
    let stale = timeout(Duration::from_secs(2), pending).await.unwrap();
    assert_eq!(stale["isError"], true);
    assert!(stale["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("seam binding is no longer current"));

    let (_, fresh) = window
        .exchange(&scope, CONTROL, input, json!({"theme":"dark"}), None)
        .await;
    assert_eq!(fresh["isError"], false);
    assert_eq!(payload(&fresh)["verified"], true);
}

#[tokio::test]
async fn an_empty_receipt_or_disconnect_never_turns_into_legacy_success() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &["get_appearance"]).await;
    let input = json!({"action":"get_appearance"});
    let (_, reply) = window
        .exchange(&scope, CONTROL, input.clone(), Value::Null, None)
        .await;
    assert_eq!(reply["isError"], true);

    let pending = call(&scope, CONTROL, input);
    tokio::pin!(pending);
    tokio::select! {
        _ = &mut pending => panic!("the call completed without a receipt"),
        _ = window.event() => {}
    }
    drop(window);
    let disconnected = timeout(Duration::from_secs(2), pending).await.unwrap();
    assert_eq!(disconnected["isError"], true);
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}

#[tokio::test]
async fn successful_receipts_strip_sensitive_keys_and_redact_embedded_secrets() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &[STATE, "query_library"]).await;
    let (_, reply) = window
        .exchange(
            &scope,
            CONTROL,
            json!({"action":"query_library"}),
            json!({
                "status":"ok",
                "items":[{"id":"item-1","note":"token=secret-value-1 password=\"first second\"","accessToken":"tok-abc","nested":{"api_key":"k-123","x-cuemesh-surface":"hdr-1"}}],
                "authorization":"Bearer bearer-xyz",
                "client_secret":"s-456",
            }),
            None,
        )
        .await;
    assert_eq!(reply["isError"], false);
    let text = reply.to_string();
    for leaked in [
        "secret-value-1",
        "first",
        "second",
        "tok-abc",
        "k-123",
        "hdr-1",
        "bearer-xyz",
        "s-456",
    ] {
        assert!(!text.contains(leaked), "leaked {leaked} in {text}");
    }
    let result = &payload(&reply)["result"];
    assert_eq!(result["status"], "ok");
    assert_eq!(result["items"][0]["id"], "item-1");
    assert!(result.get("authorization").is_none());
    assert!(result.get("client_secret").is_none());
    assert!(result["items"][0].get("accessToken").is_none());
    assert!(result["items"][0]["nested"].get("api_key").is_none());
    assert!(result["items"][0]["nested"]
        .get("x-cuemesh-surface")
        .is_none());

    let (_, env_reply) = window
        .exchange(
            &scope,
            ENVIRONMENT,
            json!({}),
            json!({
                "status":"ok",
                "counts":{"tasks":1},
                "refreshToken":"ref-999",
                "summary":"password=pw-789"
            }),
            None,
        )
        .await;
    let env_text = env_reply.to_string();
    assert!(!env_text.contains("ref-999"));
    assert!(!env_text.contains("pw-789"));
    assert_eq!(
        payload(&env_reply)["collaborationState"]["counts"]["tasks"],
        1
    );
    assert!(payload(&env_reply)["collaborationState"]
        .get("refreshToken")
        .is_none());
}

#[tokio::test]
async fn native_feed_read_mark_uses_server_path_when_targeted_client_is_connected() {
    let (_root, scope) = fixture().await;
    let _other = Window::open(&scope, "other", "different", &["set_hotspot_read"]).await;
    let entry = scope
        .state
        .store
        .append_feed(cuemesh_persist::NewFeedEntry {
            agent_id: None,
            source: "feed.test".into(),
            event_key: "evt-1".into(),
            kind: "note".into(),
            title: "Native feed item".into(),
            body: String::new(),
            style: None,
        })
        .await
        .unwrap();
    let reply = call(
        &scope,
        CONTROL,
        json!({"action":"set_hotspot_read","id":format!("feed_{}", entry.seq),"read":true}),
    )
    .await;
    assert_eq!(reply["isError"], false, "reply: {reply}");
    let data = payload(&reply);
    assert_eq!(data["dispatched"], true);
    assert_eq!(data["verified"], false);
    assert_eq!(scope.state.surface_bridge.history_snapshot().await.len(), 1);
}

#[tokio::test]
async fn home_art_uses_the_selected_private_window_and_exact_readback() {
    let (_root, scope) = fixture().await;
    let action = "compose_home_art";
    let inspect = json!({"action":action,"operation":"inspect"});
    let _other = Window::open(&scope, "other", "different", &[action]).await;
    assert_eq!(
        call(&scope, CONTROL, inspect.clone()).await["isError"],
        true
    );
    let mut window = Window::open(&scope, "current", "session", &[action]).await;
    let env = payload(&call(&scope, ENVIRONMENT, json!({})).await);
    assert_eq!(env["availableUiActions"], json!([action]));
    let caps = payload(&call(&scope, "get_effective_capabilities", json!({})).await);
    assert_eq!(
        caps["domains"]["workspace"]["supported_actions"],
        json!([action])
    );
    let current = json!({"status":"ok","date":"2000-02-29","scene":"lunar",
        "palette":"vermilion","layout":"pair","accents":["lantern"],"authored":false});
    let (event, reply) = window
        .exchange(&scope, CONTROL, inspect.clone(), current.clone(), None)
        .await;
    assert_eq!(event["params"], json!({"operation":"inspect"}));
    assert_eq!(payload(&reply)["result"], current);

    let design = json!({"action":action,"operation":"compose","date":"2000-02-29",
        "scene":"lunar","palette":"ochre","layout":"cascade","accents":["blossom","ribbon"]});
    let applied = json!({"status":"ok","date":"2000-02-29","scene":"lunar",
        "palette":"ochre","layout":"cascade","accents":["blossom","ribbon"],"authored":true});
    let (event, reply) = window
        .exchange(&scope, CONTROL, design.clone(), applied.clone(), None)
        .await;
    let mut expected = design.clone();
    expected.as_object_mut().unwrap().remove("action");
    assert_eq!(event["action"], action);
    assert_eq!(event["params"], expected);
    let data = payload(&reply);
    assert_eq!(data["actionId"], event["id"]);
    assert_eq!(data["verified"], true);
    assert_eq!(data["result"], applied);
    assert!(data.get("params").is_none());
    for (field, value) in [
        ("authored", json!(false)),
        ("date", json!("2000-03-01")),
        ("scene", json!("sky")),
        ("palette", json!("jade")),
        ("layout", json!("arc")),
        ("accents", json!(["ribbon", "blossom"])),
    ] {
        let mut mismatched = applied.clone();
        mismatched[field] = value;
        let (_, reply) = window
            .exchange(&scope, CONTROL, design.clone(), mismatched, None)
            .await;
        assert_eq!(reply["isError"], true, "{field}");
    }
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
    assert!(!workspace_root(&scope.state, &scope.agent).exists());
}

#[tokio::test]
async fn home_art_rejects_malformed_success_and_preserves_safe_failures() {
    let (_root, scope) = fixture().await;
    let mut window = Window::open(&scope, "current", "session", &["compose_home_art"]).await;
    let inspect = json!({"action":"compose_home_art","operation":"inspect"});
    let result = json!({"status":"ok","date":"2026-12-28","scene":"studio",
        "palette":"ice","layout":"arc","accents":["frame"],"authored":true});
    for (field, value) in [
        ("status", json!("pending")),
        ("authored", json!("true")),
        ("date", json!("2026-02-29")),
        ("scene", json!("private-value")),
        ("palette", Value::Null),
        ("layout", json!("free")),
        ("accents", json!(["leaf", "leaf"])),
        ("facts", json!("private-value")),
        ("token", json!("private-value")),
    ] {
        let mut invalid = result.clone();
        invalid[field] = value;
        let (_, reply) = window
            .exchange(&scope, CONTROL, inspect.clone(), invalid, None)
            .await;
        assert_eq!(reply["isError"], true, "{field}");
        assert!(!reply.to_string().contains("private-value"));
    }
    for code in [
        "disabled",
        "stale",
        "invalid_params",
        "denied",
        "unavailable",
    ] {
        let (_, reply) = window
            .exchange(
                &scope,
                CONTROL,
                inspect.clone(),
                json!({"raw":"private-value"}),
                Some(code),
            )
            .await;
        assert_eq!(reply["isError"], true);
        let data = payload(&reply);
        assert_eq!(data["error"], code);
        assert_eq!(data["verified"], false);
        assert!(!reply.to_string().contains("private-value"));
    }
}

#[tokio::test]
async fn home_art_cannot_follow_a_window_replacement() {
    let (_root, scope) = fixture().await;
    let action = "compose_home_art";
    let input = json!({"action":action,"operation":"inspect"});
    let mut window = Window::open(&scope, "current", "session", &[action]).await;
    let competing = Window::open(&scope, "second", "session", &[action]).await;
    assert_eq!(call(&scope, CONTROL, input.clone()).await["isError"], true);
    // Acknowledged state changes remove ambiguity before dispatch. Stream
    // teardown is asynchronous and must not be used as a scheduling barrier.
    competing
        .post(
            "/api/v1/client/state",
            json!({
                "clientId":"second","appName":"DCC Buddy","activeAgentId":"other",
                "activeSessionId":"session","supportedActions":[action]
            }),
        )
        .await;

    let pending = call(&scope, CONTROL, input.clone());
    tokio::pin!(pending);
    let first = tokio::select! {
        _ = &mut pending => panic!("expected a private request"),
        event = window.event() => event,
    };
    drop(window);
    let failed = timeout(Duration::from_secs(2), pending).await.unwrap();
    assert_eq!(failed["isError"], true);
    let mut replacement = Window::open(&scope, "current", "session", &[action]).await;

    let today = json!({"status":"ok","date":"2027-01-01","scene":"sky",
        "palette":"ice","layout":"pair","accents":["cloud"],"authored":false});
    let (next, reply) = replacement
        .exchange(&scope, CONTROL, input, today.clone(), None)
        .await;
    assert_ne!(first["id"], next["id"]);
    assert_eq!(payload(&reply)["result"], today);
    assert!(scope
        .state
        .surface_bridge
        .history_snapshot()
        .await
        .is_empty());
}
