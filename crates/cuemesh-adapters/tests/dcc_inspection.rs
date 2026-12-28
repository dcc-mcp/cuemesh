//! Exercise real PID-bound inspection and every dispatch against a loopback gateway.
use axum::{
    http::StatusCode,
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
