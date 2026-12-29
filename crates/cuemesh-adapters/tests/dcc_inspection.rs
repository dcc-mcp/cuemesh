//! Exercise real PID-bound inspection and every dispatch against a loopback gateway.
use axum::{
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use cuemesh_adapters::{AdapterError, DccMcpAdapter};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const ID: &str = "142aeb98-1111-4111-8111-111111111111";
const OTHER: &str = "142aeb98-2222-4222-8222-222222222222";
const DIAGNOSTICS: &str = "maya.142aeb98.dcc_diagnostics__get_instance_info";
const SCENE: &str = "maya.142aeb98.maya_scene__get_session_info";

#[tokio::test]
#[ignore = "requires an isolated local editor registration and approved read-only fixture"]
async fn verify_local_bound_read() {
    let port: u16 = std::env::var("DCC_TEST_GATEWAY_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let app = std::env::var("DCC_TEST_APP").unwrap();
    let id = std::env::var("DCC_TEST_INSTANCE").unwrap();
    let pid: u32 = std::env::var("DCC_TEST_HOST_PID").unwrap().parse().unwrap();
    let adapter = DccMcpAdapter::new(format!("http://127.0.0.1:{port}")).unwrap();
    let mut admitted = None;
    adapter
        .verify_local_instance_guarded(&app, &id, pid, |identity| {
            admitted = Some(identity.clone());
            true
        })
        .await
        .unwrap();
    let check = |identity: &Value| Some(identity) == admitted.as_ref();
    let inventory = cuemesh_adapters::instance_reads(&app);
    assert!(inventory.len() >= 2);
    for action in [
        "dcc_diagnostics__get_instance_info",
        inventory[1],
        inventory[0],
    ] {
        let args = if action == "maya_scene__list_objects" {
            json!({"object_type":"transform","dag":false})
        } else {
            json!({})
        };
        let result = adapter
            .read_bound_instance(&app, &id, pid, action, &args, check)
            .await
            .unwrap();
        if action == "dcc_diagnostics__get_instance_info" {
            assert_eq!(result["gateway_session"], id);
        } else {
            assert_eq!(result["_meta"]["dcc"]["instance_id"], id);
        }
        assert!(result["request_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty()));
        eprintln!(
            "{app} pid={pid} instance={id} action={action} request={} tool={}",
            result["request_id"], result["tool"]
        );
    }
}

fn registration() -> Value {
    json!({
        "instance_id": ID, "instance_short": "142aeb98", "dcc_type": "maya",
        "host": "127.0.0.1", "host_pid": 123, "pid": 900, "launch_id": "original",
        "status": "available", "stale": false
    })
}

fn receipt() -> Value {
    json!({
        "_meta": {"dcc": {"instance_id": ID, "dcc_type": "maya", "host_pid": 123}},
        "output": {"success": true}, "request_id": "qa"
    })
}

struct Gateway {
    rows: Vec<Value>,
    after_diagnostics: Option<Vec<Value>>,
    after_scene: Option<Vec<Value>>,
    diagnostics: (StatusCode, Value),
    scene: (StatusCode, Value),
}

impl Default for Gateway {
    fn default() -> Self {
        Self {
            rows: vec![registration()],
            after_diagnostics: None,
            after_scene: None,
            diagnostics: (StatusCode::OK, receipt()),
            scene: (StatusCode::OK, receipt()),
        }
    }
}

impl Gateway {
    fn fallback() -> Self {
        let mut gateway = Self::default();
        gateway.diagnostics.1["success"] = json!(false);
        gateway.diagnostics.1["error"] = json!("unknown-action");
        gateway
    }

    fn mcp_fallback() -> Self {
        let mut gateway = Self::default();
        gateway.diagnostics.1 = json!({
            "_meta":{"dcc":{"instance_id":ID,"instance_short":"142aeb98","dcc_type":"maya"}},
            "content":[{"type":"text","text":"opaque"}],
            "isError":true,
            "structuredContent":{
                "success":false, "error":"no-source-file", "request_id":"diagnostics-id",
                "context":{"action":"dcc_diagnostics__get_instance_info","dcc_name":"maya","request_id":"diagnostics-id"}
            }
        });
        gateway.scene.1 = json!({
            "_meta":{"dcc":{"instance_id":ID,"instance_short":"142aeb98","dcc_type":"maya"}},
            "isError":false,
            "structuredContent":{
                "success":true,"error":null,"request_id":"session-id",
                "context":{"maya_version":"2024","scene_file":"Synthetic.ma"}
            }
        });
        gateway
    }

    async fn inspect(self, expected: &[&str]) -> Result<Value, AdapterError> {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let registry = calls.clone();
        let dispatch = calls.clone();
        let unexpected = calls.clone();
        let router = Router::new()
            .route(
                "/v1/instances",
                get(move || {
                    let rows = match registry.lock().unwrap().len() {
                        0 => &self.rows,
                        1 => self.after_diagnostics.as_ref().unwrap_or(&self.rows),
                        _ => self.after_scene.as_ref().unwrap_or(&self.rows),
                    };
                    let reply = json!({"instances": rows});
                    async move { Json(reply) }
                }),
            )
            .route(
                "/v1/call",
                post(move |Json(body): Json<Value>| {
                    let (status, reply) = if body["tool_slug"] == SCENE {
                        self.scene.clone()
                    } else {
                        self.diagnostics.clone()
                    };
                    dispatch.lock().unwrap().push(body);
                    async move { (status, Json(reply)) }
                }),
            )
            .fallback(move |uri: axum::http::Uri| async move {
                unexpected.lock().unwrap().push(json!(uri.path()));
                StatusCode::NOT_FOUND
            });
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter =
            DccMcpAdapter::new(format!("http://{}", socket.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            let admission = adapter.verify_local_instance("maya", ID, 123).await;
            let inspection = adapter
                .inspect_instance_for_pid("maya", ID, Some(123))
                .await;
            (admission, inspection)
        })
        .await;
        server.abort();
        let _ = server.await;
        let (admission, inspection) = result.unwrap();
        let requests: Vec<_> = expected
            .iter()
            .map(|slug| json!({"tool_slug": slug, "arguments": {}, "response_format": "json"}))
            .collect();
        assert_eq!(*calls.lock().unwrap(), requests);
        assert_eq!(admission.is_ok(), !expected.is_empty());
        inspection
    }
}

#[tokio::test]
async fn uses_only_correlated_missing_diagnostics_in_a_structured_gateway_reply() {
    let result = Gateway::mcp_fallback()
        .inspect(&[DIAGNOSTICS, SCENE])
        .await
        .unwrap();
    assert_eq!(result["request_id"], "session-id");
    assert_eq!(result["version"], "2024");
    assert_eq!(result["tool"], SCENE);
    for (pointer, value) in [
        ("/_meta/dcc/instance_id", json!(OTHER)),
        ("/structuredContent/error", json!("policy-denied")),
        ("/structuredContent/context/request_id", json!("other-call")),
        ("/structuredContent/context/dcc_name", json!("other")),
        (
            "/structuredContent/context/action",
            json!("different-operation"),
        ),
        ("/structuredContent/success", json!(true)),
    ] {
        let mut gateway = Gateway::mcp_fallback();
        *gateway.diagnostics.1.pointer_mut(pointer).unwrap() = value;
        assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err(), "{pointer}");
    }
    for field in ["code", "error", "output", "result"] {
        let mut gateway = Gateway::mcp_fallback();
        gateway.diagnostics.1[field] = json!("policy-denied");
        assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err(), "{field}");
    }
    let mut conflict = Gateway::mcp_fallback();
    conflict.scene.1["structuredContent"]["context"]["host_pid"] = json!(9999);
    assert!(conflict.inspect(&[DIAGNOSTICS, SCENE]).await.is_err());
}

#[tokio::test]
async fn confirms_the_host_without_mistaking_the_sidecar_for_it() {
    for source in ["host_pid", "lifecycle", "legacy"] {
        let mut gateway = Gateway::default();
        if source != "host_pid" {
            gateway.rows[0]["host_pid"] = Value::Null;
            if source == "legacy" {
                gateway.rows[0]["pid"] = json!(123);
            } else {
                gateway.rows[0]["lifecycle"] = json!({"host_pid":123,"dcc_pid":123});
            }
        }
        gateway.diagnostics.1["_meta"]["dcc"] = json!({"instance_id":ID});
        gateway.diagnostics.1["output"] = json!({
            "success":true, "dcc_name":"maya", "dcc_pid":123, "adapter_pid":900, "instance_uuid":null
        });
        let result = gateway.inspect(&[DIAGNOSTICS]).await.unwrap();
        assert_eq!(result["app"], "maya");
        assert_eq!(result["gateway_session"], ID);
        assert_eq!(result["tool"], DIAGNOSTICS);
    }
}

#[tokio::test]
async fn refuses_contradictory_gateway_attribution_before_projection() {
    for (key, value) in [
        ("host_pid", json!(456)),
        ("host_pid", json!("123")),
        ("host_pid", Value::Null),
        ("dcc_type", json!("blender")),
        ("instance_id", json!(OTHER)),
        ("instance_short", json!("deadbeef")),
        ("launch_id", json!("replacement")),
        ("revoked", json!(true)),
        ("stale", json!(true)),
        ("status", json!("revoked")),
    ] {
        let mut gateway = Gateway::default();
        gateway.diagnostics.1["_meta"]["dcc"][key] = value;
        assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err(), "{key}");
    }
}

#[tokio::test]
async fn rejects_conflicts_in_plain_and_wrapped_diagnostics() {
    for (key, value) in [
        ("dcc_pid", json!(900)),
        ("dcc_name", json!("blender")),
        ("instance_uuid", json!(OTHER)),
        ("instance_id", json!(OTHER)),
        ("dcc_type", json!("blender")),
        ("host_pid", json!(456)),
        ("launch_id", json!("replacement")),
        ("revoked", json!(true)),
    ] {
        for path in ["", "/output"] {
            let mut gateway = Gateway::default();
            gateway.diagnostics.1.pointer_mut(path).unwrap()[key] = value.clone();
            assert!(
                gateway.inspect(&[DIAGNOSTICS]).await.is_err(),
                "{path}/{key}"
            );
        }
    }
    let mut gateway = Gateway::default();
    gateway.diagnostics.1["output"]["_meta"] = json!({"dcc":{"instance_id":OTHER}});
    assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err());
}

#[tokio::test]
async fn invalid_or_ambiguous_registrations_never_dispatch() {
    for (key, value) in [
        ("revoked", json!(true)),
        ("stale", json!(true)),
        ("host_pid", json!(900)),
        ("instance_status", json!({"status":"stale"})),
        ("lifecycle", json!({"revoked":true})),
        ("lifecycle", json!({"host_pid":123,"dcc_pid":456})),
        ("instance_short", json!("142aeb98.extra")),
        ("instance_short", json!("deadbeef")),
    ] {
        let mut gateway = Gateway::default();
        gateway.rows[0][key] = value;
        assert!(gateway.inspect(&[]).await.is_err(), "{key}");
    }
    for (key, value) in [
        ("instance_id", ID),
        ("instance_id", OTHER),
        ("dcc_type", "blender"),
    ] {
        let mut gateway = Gateway::default();
        let mut other = registration();
        other[key] = json!(value);
        gateway.rows.push(other);
        assert!(gateway.inspect(&[]).await.is_err());
    }
}

#[tokio::test]
async fn rechecks_the_launch_after_diagnostics_and_on_both_sides_of_fallback() {
    for (key, value) in [
        ("launch_id", json!("replacement")),
        ("started_at", json!(42)),
        ("port", json!(9876)),
        ("pid", json!(901)),
        ("host_pid", json!(456)),
        ("revoked", json!(true)),
        ("stale", json!(true)),
        ("discovery_mcp_url", json!("http://127.0.0.1:1/mcp")),
        ("instance_short", json!("deadbeef")),
        ("instance_id", json!(OTHER)),
        ("dcc_type", json!("blender")),
    ] {
        let mut changed = registration();
        changed[key] = value;
        let rows = Some(vec![changed]);
        let direct = Gateway {
            after_diagnostics: rows.clone(),
            ..Gateway::default()
        };
        assert!(direct.inspect(&[DIAGNOSTICS]).await.is_err(), "{key}");
        let before = Gateway {
            after_diagnostics: rows.clone(),
            ..Gateway::fallback()
        };
        assert!(before.inspect(&[DIAGNOSTICS]).await.is_err(), "{key}");
        let after = Gateway {
            after_scene: rows,
            ..Gateway::fallback()
        };
        assert!(after.inspect(&[DIAGNOSTICS, SCENE]).await.is_err(), "{key}");
    }
}

#[tokio::test]
async fn only_confirmed_diagnostics_may_use_the_exact_read_only_fallback() {
    let result = Gateway::fallback()
        .inspect(&[DIAGNOSTICS, SCENE])
        .await
        .unwrap();
    assert_eq!(result["tool"], SCENE);
    let mut gateway = Gateway::fallback();
    gateway.diagnostics.1["_meta"]["dcc"]["host_pid"] = json!(456);
    assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err());
    for (key, value) in [
        ("host_pid", json!(456)),
        ("dcc_type", json!("blender")),
        ("instance_id", json!(OTHER)),
    ] {
        let mut gateway = Gateway::fallback();
        gateway.scene.1["_meta"]["dcc"][key] = value;
        assert!(
            gateway.inspect(&[DIAGNOSTICS, SCENE]).await.is_err(),
            "{key}"
        );
    }
}

#[tokio::test]
async fn refusal_never_causes_discovery_loading_or_retry() {
    for (status, error) in [
        (StatusCode::FORBIDDEN, "unknown-action"),
        (StatusCode::NOT_FOUND, "unknown-slug"),
        (StatusCode::OK, "policy-denied"),
        (StatusCode::OK, "skill-not-loaded"),
    ] {
        let mut reply = receipt();
        reply["error"] = json!(error);
        let gateway = Gateway {
            diagnostics: (status, reply),
            ..Gateway::default()
        };
        assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err(), "{error}");
    }
    let mut denied = Gateway::fallback();
    denied.diagnostics.1["output"]["error"] = json!("policy-denied");
    assert!(denied.inspect(&[DIAGNOSTICS]).await.is_err());
    let mut missing = Gateway::fallback();
    missing.diagnostics.1["_meta"] = Value::Null;
    assert!(missing.inspect(&[DIAGNOSTICS]).await.is_err());
    let mut unloaded = Gateway::fallback();
    unloaded.scene = (StatusCode::FORBIDDEN, json!({"error":"skill-not-loaded"}));
    assert!(unloaded.inspect(&[DIAGNOSTICS, SCENE]).await.is_err());
}

#[tokio::test]
async fn a_denial_code_cannot_be_hidden_by_a_success_or_fallback_envelope() {
    for path in ["", "/output"] {
        for mut gateway in [Gateway::default(), Gateway::fallback()] {
            gateway.diagnostics.1.pointer_mut(path).unwrap()["code"] = json!("policy-denied");
            assert!(gateway.inspect(&[DIAGNOSTICS]).await.is_err(), "{path}");
        }
    }
}

#[tokio::test]
async fn accepts_a_verified_legacy_fallback_but_rejects_its_wrapped_pid_conflict() {
    let mut gateway = Gateway::fallback();
    gateway.diagnostics.1["error"] = json!("no-source-file");
    gateway.scene.1["output"]["dcc_pid"] = json!(123);
    let receipt = gateway.inspect(&[DIAGNOSTICS, SCENE]).await.unwrap();
    assert_eq!(receipt["tool"], SCENE);

    let mut gateway = Gateway::fallback();
    gateway.scene.1["output"]["dcc_pid"] = json!(456);
    assert!(gateway.inspect(&[DIAGNOSTICS, SCENE]).await.is_err());
}

#[tokio::test]
async fn read_bound_instance_maps_missing_or_mismatched_host_to_target_changed() {
    for rows in [
        vec![],
        vec![{
            let mut row = registration();
            row["host_pid"] = json!(456);
            row
        }],
    ] {
        let router = Router::new().route(
            "/v1/instances",
            get({
                let rows = rows.clone();
                move || {
                    let rows = rows.clone();
                    async move { Json(json!({ "instances": rows })) }
                }
            }),
        );
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter =
            DccMcpAdapter::new(format!("http://{}", socket.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let err = adapter
            .read_bound_instance(
                "maya",
                ID,
                123,
                "maya_scene__get_session_info",
                &json!({}),
                |_| true,
            )
            .await
            .unwrap_err();
        server.abort();
        let _ = server.await;
        assert!(
            matches!(err, AdapterError::TargetChanged(_)),
            "expected TargetChanged, got {err:?}"
        );
    }

    let router = Router::new().route(
        "/v1/instances",
        get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
    );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = DccMcpAdapter::new(format!("http://{}", socket.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    let err = adapter
        .read_bound_instance(
            "maya",
            ID,
            123,
            "maya_scene__get_session_info",
            &json!({}),
            |_| true,
        )
        .await
        .unwrap_err();
    server.abort();
    let _ = server.await;
    assert!(
        matches!(err, AdapterError::Failed(_)),
        "expected Failed for gateway error, got {err:?}"
    );
}

#[tokio::test]
async fn read_bound_instance_maps_post_read_identity_failure_to_target_changed() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    for after_call in [
        vec![],
        vec![{
            let mut row = registration();
            row["host_pid"] = json!(456);
            row
        }],
    ] {
        let count = Arc::new(AtomicUsize::new(0));
        let router = Router::new()
            .route(
                "/v1/instances",
                get({
                    let count = count.clone();
                    let after_call = after_call.clone();
                    move || {
                        let count = count.clone();
                        let after_call = after_call.clone();
                        async move {
                            let rows = if count.fetch_add(1, Ordering::SeqCst) == 0 {
                                vec![registration()]
                            } else {
                                after_call
                            };
                            Json(json!({ "instances": rows }))
                        }
                    }
                }),
            )
            .route(
                "/v1/call",
                post(|| async {
                    Json(json!({
                        "success": true,
                        "request_id": "req-1",
                        "_meta": {
                            "dcc": {
                                "instance_id": ID,
                                "instance_short": &ID[..8],
                                "dcc_type": "maya"
                            }
                        },
                        "output": { "success": true, "context": {} }
                    }))
                }),
            );
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter =
            DccMcpAdapter::new(format!("http://{}", socket.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let err = adapter
            .read_bound_instance(
                "maya",
                ID,
                123,
                "maya_scene__get_session_info",
                &json!({}),
                |_| true,
            )
            .await
            .unwrap_err();
        server.abort();
        let _ = server.await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(
            matches!(err, AdapterError::TargetChanged(_)),
            "expected TargetChanged on post-read identity failure, got {err:?}"
        );
    }

    let count = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/v1/instances",
            get({
                let count = count.clone();
                move || {
                    let count = count.clone();
                    async move {
                        if count.fetch_add(1, Ordering::SeqCst) == 0 {
                            (
                                StatusCode::OK,
                                Json(json!({ "instances": [registration()] })),
                            )
                                .into_response()
                        } else {
                            (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response()
                        }
                    }
                }
            }),
        )
        .route(
            "/v1/call",
            post(|| async {
                Json(json!({
                    "success": true,
                    "request_id": "req-2",
                    "_meta": {
                        "dcc": {
                            "instance_id": ID,
                            "instance_short": &ID[..8],
                            "dcc_type": "maya"
                        }
                    },
                    "output": { "success": true, "context": {} }
                }))
            }),
        );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = DccMcpAdapter::new(format!("http://{}", socket.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    let err = adapter
        .read_bound_instance(
            "maya",
            ID,
            123,
            "maya_scene__get_session_info",
            &json!({}),
            |_| true,
        )
        .await
        .unwrap_err();
    server.abort();
    let _ = server.await;
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert!(
        matches!(err, AdapterError::Failed(_)),
        "expected Failed for post-read gateway error, got {err:?}"
    );
}
