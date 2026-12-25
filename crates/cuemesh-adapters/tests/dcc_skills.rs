//! Exercise the public adapter against a bounded, two-instance gateway fixture.
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use cuemesh_adapters::{AdapterError, DccMcpAdapter};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::{net::TcpListener, task::JoinHandle};

const A: &str = "ae9fe70c-c920-4f85-948c-ad18d8364036";
const B: &str = "769aa561-99e4-47ed-b185-ea0cfaf252c7";

#[derive(Clone, Default)]
struct Gateway {
    fault: &'static str,
    loads: Arc<AtomicUsize>,
    pages: Arc<AtomicUsize>,
    checks: Arc<AtomicUsize>,
}

async fn instances(State(g): State<Gateway>) -> Json<Value> {
    let changed = g.checks.fetch_add(1, Ordering::SeqCst) > 0 && g.fault == "restarted";
    let row = |id: &str, pid: usize| {
        json!({
            "instance_id":id, "instance_short":&id[..8], "dcc_type":"blender",
            "status":"available", "stale":false, "pid":pid, "host":"127.0.0.1"
        })
    };
    Json(json!({"instances":[row(A, if changed { 123 } else { 111 }), row(B, 222)]}))
}

async fn catalog(State(g): State<Gateway>, Json(request): Json<Value>) -> Json<Value> {
    g.pages.fetch_add(1, Ordering::SeqCst);
    let id = request["instance_id"].as_str().unwrap();
    assert!(matches!(id, A | B));
    assert_eq!(request["dcc_type"], "blender");
    assert_eq!(request["status"], "all");
    assert_eq!(request["response_format"], "json");
    let first = request["offset"] == 0;
    let loaded = first || id == A && g.loads.load(Ordering::SeqCst) > 0 && g.fault != "not-loaded";
    let mut row = json!({
        "name": if first || g.fault == "duplicate" {"blender-scene"} else {"blender-camera"},
        "loaded":loaded, "status":if loaded {"loaded"}else{"discovered"},
        "missing_dependencies":if !first && g.fault=="dependency" {vec!["not-public"]}else{vec![]},
        "tool_count": 3, "other":"not-public"
    });
    if g.fault == "wrong-row" {
        row["_instance_id"] = json!(B);
    }
    let mut page = json!({
        "instances":[{"instance_id":id,"dcc_type":"blender","total":2}],
        "skills":[row],"offset":request["offset"],"total":2,
        "truncated":first,"next_offset":first.then_some(1)
    });
    match g.fault {
        "wrong-owner" => page["instances"][0]["instance_id"] = json!(B),
        "mixed" => page["instances"]
            .as_array_mut()
            .unwrap()
            .push(json!({"instance_id": B})),
        "cycle" => page["next_offset"] = json!(0),
        _ => {}
    }
    Json(page)
}

async fn activate(State(g): State<Gateway>, Json(request): Json<Value>) -> Json<Value> {
    assert_eq!(request["instance_id"], A);
    assert_eq!(request["skill_name"], "blender-camera");
    assert_eq!(request["dcc_type"], "blender");
    g.loads.fetch_add(1, Ordering::SeqCst);
    Json(json!({
        "loaded":true,"partial":g.fault=="partial","skill_name":"blender-camera",
        "dcc_type":"blender","instance_id":if g.fault=="wrong-receipt"{B}else{A}
    }))
}

struct Fixture {
    gateway: Gateway,
    adapter: DccMcpAdapter,
    server: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn open(fault: &'static str) -> Self {
        let gateway = Gateway {
            fault,
            ..Gateway::default()
        };
        let app = Router::new()
            .route("/v1/instances", get(instances))
            .route("/v1/list_skills", post(catalog))
            .route("/v1/load_skill", post(activate))
            .with_state(gateway.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter =
            DccMcpAdapter::new(format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            gateway,
            adapter,
            server,
        }
    }
}

#[tokio::test]
async fn lists_every_page_without_loading_and_only_activates_the_selected_instance() {
    let fixture = Fixture::open("").await;
    let rows = fixture.adapter.instance_skills(A).await.unwrap();
    assert_eq!(fixture.gateway.pages.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 0);
    assert_eq!(
        rows[0],
        json!({
            "name":"blender-camera","status":"discovered","loaded":false,"available":true,"tool_count":3
        })
    );
    assert_eq!(rows[1]["status"], "loaded");
    fixture
        .adapter
        .activate_instance_skill(A, "blender-camera")
        .await
        .unwrap();
    fixture
        .adapter
        .activate_instance_skill(A, "blender-camera")
        .await
        .unwrap();
    assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.adapter.instance_skills(B).await.unwrap()[0]["loaded"],
        false
    );
}

#[tokio::test]
async fn fails_closed_before_loading_on_ambiguous_catalogs_or_an_invalid_target() {
    for fault in [
        "wrong-owner",
        "wrong-row",
        "mixed",
        "duplicate",
        "dependency",
        "restarted",
        "cycle",
    ] {
        let fixture = Fixture::open(fault).await;
        assert!(
            fixture
                .adapter
                .activate_instance_skill(A, "blender-camera")
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 0);
    }
    let fixture = Fixture::open("").await;
    assert!(fixture.adapter.instance_skills(&A[..8]).await.is_err());
    assert!(fixture
        .adapter
        .activate_instance_skill(A, "unknown")
        .await
        .is_err());
    assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn turn_confirmation_distinguishes_unloaded_skills_from_changed_targets() {
    let fixture = Fixture::open("").await;
    let adapter = &fixture.adapter;
    assert!(adapter
        .confirm_instance_skill("blender", A, 111, "blender-scene")
        .await
        .is_ok());
    for name in ["blender-camera", "unknown"] {
        assert!(
            matches!(
                adapter
                    .confirm_instance_skill("blender", A, 111, name)
                    .await,
                Err(AdapterError::Unsupported(_))
            ),
            "{name}"
        );
    }
    assert!(matches!(
        adapter
            .confirm_instance_skill("blender", &A[..8], 111, "blender-scene")
            .await,
        Err(AdapterError::Unsupported(_))
    ));
    let missing = "00000000-0000-4000-8000-000000000001";
    for (host, id, pid) in [
        ("maya", A, 111),
        ("blender", A, 222),
        ("blender", missing, 111),
    ] {
        assert!(
            matches!(
                adapter
                    .confirm_instance_skill(host, id, pid, "blender-scene")
                    .await,
                Err(AdapterError::TargetChanged(_))
            ),
            "{host}:{id}:{pid}"
        );
    }
    assert!(matches!(
        adapter
            .confirm_instance_skill("blender", B, 222, "blender-camera")
            .await,
        Err(AdapterError::Unsupported(_))
    ));
    assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 0);

    let drifted = Fixture::open("restarted").await;
    assert!(matches!(
        drifted
            .adapter
            .confirm_instance_skill("blender", A, 111, "blender-scene")
            .await,
        Err(AdapterError::TargetChanged(_))
    ));
}

#[tokio::test]
async fn requires_both_a_matching_receipt_and_a_confirmed_loaded_row() {
    for fault in ["partial", "wrong-receipt", "not-loaded"] {
        let fixture = Fixture::open(fault).await;
        assert!(
            fixture
                .adapter
                .activate_instance_skill(A, "blender-camera")
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(fixture.gateway.loads.load(Ordering::SeqCst), 1);
    }
}
