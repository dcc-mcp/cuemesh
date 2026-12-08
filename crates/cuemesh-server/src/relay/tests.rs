use super::types::*;
use crate::{serve_until, AppState};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

async fn make_isolated_state(dir: &TempDir, bind: &str, token: Option<String>) -> AppState {
    let manifest_dir = dir.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).expect("mkdir manifests");
    std::fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents: []\n",
    )
    .expect("write team manifest");
    let store = Arc::new(SqliteStore::open_memory().expect("sqlite memory"));
    store.migrate().await.expect("migrate");
    AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).expect("load manifests")),
        store,
        "remote",
        bind.to_string(),
        token,
    )
    .expect("create AppState")
    .with_manifest_directory(manifest_dir)
}

#[test]
fn relay_url_normalization_and_node_id_validation() {
    assert_eq!(
        normalize_relay_http_url("relay.cuemesh.ai/"),
        Some("https://relay.cuemesh.ai".to_string())
    );
    assert_eq!(
        normalize_relay_http_url("wss://relay.cuemesh.ai"),
        Some("https://relay.cuemesh.ai".to_string())
    );
    assert_eq!(
        normalize_relay_http_url("ws://127.0.0.1:17480/"),
        Some("http://127.0.0.1:17480".to_string())
    );
    assert_eq!(
        relay_ws_tunnel_url("https://relay.cuemesh.ai"),
        Some("wss://relay.cuemesh.ai/api/v1/relay/tunnel".to_string())
    );
    assert_eq!(
        relay_ws_tunnel_url("http://127.0.0.1:17480"),
        Some("ws://127.0.0.1:17480/api/v1/relay/tunnel".to_string())
    );
    assert!(valid_relay_node_id("node_a1b2c3_studio-01"));
    assert!(!valid_relay_node_id(""));
    assert!(!valid_relay_node_id("../escape"));
    assert!(!valid_relay_node_id("node with spaces"));
}

#[tokio::test]
async fn end_to_end_cloud_relay_reverse_tunnel_mobile_pair_artifact_and_sse() {
    let relay_tmp = TempDir::new().expect("relay tempdir");
    let work_tmp = TempDir::new().expect("workstation tempdir");

    // 1. Bind Cloud Relay on ephemeral loopback port (protected by CUEMESH_TOKEN).
    let relay_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind relay listener");
    let relay_addr = relay_listener.local_addr().expect("relay addr");
    let relay_state = make_isolated_state(
        &relay_tmp,
        &relay_addr.to_string(),
        Some("cloud_relay_master_secret".to_string()),
    )
    .await;
    let (relay_stop_tx, relay_stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = serve_until(relay_listener, relay_state, async {
            let _ = relay_stop_rx.await;
        })
        .await;
    });

    // 2. Bind NAT-isolated Workstation on a separate ephemeral port (protected by its own local token).
    let work_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind workstation listener");
    let work_addr = work_listener.local_addr().expect("workstation addr");
    let work_state = make_isolated_state(
        &work_tmp,
        &work_addr.to_string(),
        Some("local_workstation_token".to_string()),
    )
    .await;
    let (work_stop_tx, work_stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = serve_until(work_listener, work_state, async {
            let _ = work_stop_rx.await;
        })
        .await;
    });

    let owner_client = reqwest::Client::new();

    // 3. Configure Workstation to dial outbound reverse WebSocket tunnel to Cloud Relay.
    let put_cfg_resp = owner_client
        .put(format!("http://{work_addr}/api/v1/relay/config"))
        .bearer_auth("local_workstation_token")
        .json(&json!({
            "enabled": true,
            "relay_url": format!("http://{relay_addr}"),
            "relay_token": "cloud_relay_master_secret",
            "node_label_override": "Studio Maya Workstation"
        }))
        .send()
        .await
        .expect("PUT /api/v1/relay/config");
    assert_eq!(put_cfg_resp.status(), 200);

    // Wait for outbound WebSocket tunnel handshake to complete.
    let mut node_id = String::new();
    let mut connected = false;
    for _ in 0..40 {
        let snap: RelayStatusSnapshot = owner_client
            .get(format!("http://{work_addr}/api/v1/relay/status"))
            .bearer_auth("local_workstation_token")
            .send()
            .await
            .expect("GET workstation relay status")
            .json()
            .await
            .expect("parse RelayStatusSnapshot");
        if snap.connected {
            node_id = snap.node_id;
            connected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(75)).await;
    }
    assert!(
        connected,
        "workstation did not connect to Cloud Relay within 3s"
    );
    assert!(!node_id.is_empty());

    // Verify Cloud Relay lists the hosted workstation tunnel.
    let relay_snap: RelayStatusSnapshot = owner_client
        .get(format!("http://{relay_addr}/api/v1/relay/status"))
        .bearer_auth("cloud_relay_master_secret")
        .send()
        .await
        .expect("GET cloud relay status")
        .json()
        .await
        .expect("parse relay snapshot");
    assert_eq!(relay_snap.hosted_tunnels.len(), 1);
    assert_eq!(relay_snap.hosted_tunnels[0].node_id, node_id);
    assert_eq!(
        relay_snap.hosted_tunnels[0].node_label,
        "Studio Maya Workstation"
    );

    // 4. Publish an interactive Magpie Artifact on the local Workstation via `/mcp`.
    let mcp_pub: Value = owner_client
        .post(format!("http://{work_addr}/mcp"))
        .bearer_auth("local_workstation_token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "publish_artifact",
                "arguments": {
                    "title": "Relay Mobile Shot Board",
                    "html": "<!doctype html><html><head><title>Relay Board</title><script src=\"/assets/app.js\"></script></head><body><h1>5G Relay Artifact</h1></body></html>",
                    "capabilities": { "db": {}, "comments": {} }
                }
            }
        }))
        .send()
        .await
        .expect("POST /mcp publish_artifact")
        .json()
        .await
        .expect("parse mcp response");
    let artifact_id = mcp_pub["result"]["structuredContent"]["id"]
        .as_str()
        .expect("artifact id")
        .to_string();

    // 5. Issue a Mobile QR pairing ticket on the Workstation and verify Cloud Relay URL is included.
    let pair_json: Value = owner_client
        .post(format!("http://{work_addr}/api/v1/web-auth/pair"))
        .bearer_auth("local_workstation_token")
        .json(&json!({ "label": "iPhone 16 Pro (5G)" }))
        .send()
        .await
        .expect("POST /api/v1/web-auth/pair")
        .json()
        .await
        .expect("parse pair ticket");
    assert_eq!(pair_json["relay_connected"], true);
    let relay_redeem_url = pair_json["relay_redeem_url"]
        .as_str()
        .expect("relay_redeem_url present");
    assert!(
        relay_redeem_url.starts_with(&format!(
            "http://{relay_addr}/r/{node_id}/api/v1/web-auth/pair/redeem"
        )),
        "unexpected relay_redeem_url: {relay_redeem_url}"
    );

    // 6. Simulate a 5G mobile browser communicating EXCLUSIVELY with `relay_addr` (zero direct access to `work_addr`).
    let phone_no_redirect = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("phone client");

    let redeem_resp = phone_no_redirect
        .get(relay_redeem_url)
        .header(
            "user-agent",
            "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X)",
        )
        .send()
        .await
        .expect("GET relay_redeem_url");
    assert!(redeem_resp.status().is_redirection());
    let location = redeem_resp
        .headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert_eq!(location, format!("/r/{node_id}/?mobile=1"));

    let set_cookie = redeem_resp
        .headers()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .expect("Set-Cookie header returned over Cloud Relay");
    assert!(
        set_cookie.contains(&format!("Path=/r/{node_id};")),
        "Set-Cookie should be path-scoped to /r/{node_id}: {set_cookie}"
    );
    let mobile_cookie_pair = set_cookie
        .split(';')
        .next()
        .expect("cookie key=val")
        .to_string();

    // 7. Fetch protected `/api/v1/artifacts` through Cloud Relay using ONLY `cuemesh-mobile` cookie!
    let list_resp = phone_no_redirect
        .get(format!("http://{relay_addr}/r/{node_id}/api/v1/artifacts"))
        .header("cookie", &mobile_cookie_pair)
        .send()
        .await
        .expect("GET relayed /api/v1/artifacts");
    assert_eq!(list_resp.status(), 200);
    let list_json: Value = list_resp.json().await.expect("artifacts list json");
    assert!(
        list_json["artifacts"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|a| a["id"] == artifact_id)),
        "relayed artifacts list missing {artifact_id}: {list_json}"
    );

    // 8. Fetch sandboxed Magpie Artifact shell over Cloud Relay and verify `<base href>` + `/r/{node_id}/assets/` rewrite!
    let frame_html = phone_no_redirect
        .get(format!(
            "http://{relay_addr}/r/{node_id}/a/{artifact_id}/v/1/"
        ))
        .header("cookie", &mobile_cookie_pair)
        .send()
        .await
        .expect("GET relayed artifact page")
        .text()
        .await
        .expect("frame text");
    let expected_base =
        format!("<base href=&quot;http://{relay_addr}/r/{node_id}/a/{artifact_id}/v/1/&quot;>");
    assert!(
        frame_html.contains(&expected_base),
        "frame_html missing relayed base href ({expected_base}): {frame_html}"
    );
    assert!(
        frame_html.contains(&format!("src=&quot;/r/{node_id}/assets/app.js&quot;")),
        "frame_html missing rewritten asset prefix: {frame_html}"
    );

    // 9. Open real-time SSE stream (`GET /r/{node_id}/api/v1/artifacts/events`) over the reverse WebSocket tunnel!
    let mut sse_resp = phone_no_redirect
        .get(format!(
            "http://{relay_addr}/r/{node_id}/api/v1/artifacts/events"
        ))
        .header("cookie", &mobile_cookie_pair)
        .send()
        .await
        .expect("GET relayed SSE stream");
    assert_eq!(sse_resp.status(), 200);
    assert!(sse_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .contains("text/event-stream"));

    // Trigger a live artifact comment event on the workstation and assert it streams through Cloud Relay!
    let comment_client = owner_client.clone();
    let work_addr_copy = work_addr;
    let art_id_copy = artifact_id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = comment_client
            .post(format!(
                "http://{work_addr_copy}/api/v1/artifacts/{art_id_copy}/comments"
            ))
            .bearer_auth("local_workstation_token")
            .json(&json!({
                "body": "Approved over 5G Cloud Relay!",
                "status": "approved"
            }))
            .send()
            .await;
    });

    let mut received_sse = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(Some(chunk))) =
            tokio::time::timeout(Duration::from_millis(500), sse_resp.chunk()).await
        {
            received_sse.push_str(&String::from_utf8_lossy(&chunk));
            if received_sse.contains("artifact_comment_created") {
                break;
            }
        }
    }
    assert!(
        received_sse.contains("artifact_comment_created"),
        "did not receive live SSE event over Cloud Relay reverse tunnel; got: {received_sse}"
    );

    let _ = work_stop_tx.send(());
    let _ = relay_stop_tx.send(());
}

#[tokio::test]
async fn multitenant_relay_hub_and_parallel_mesh_batch_dispatch_pc8_pc3_local() {
    use super::connector::{save_relay_config, start_relay_connector};

    // 1. Start Cloud Relay Hub (also acts as the user's Main Controller in this test).
    let relay_dir = TempDir::new().expect("relay tempdir");
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
    let relay_addr = relay_listener.local_addr().expect("relay addr");
    let relay_state = make_isolated_state(
        &relay_dir,
        &relay_addr.to_string(),
        Some("hub_master_token".to_string()),
    )
    .await;
    let relay_app = crate::router(relay_state.clone());
    let (relay_stop_tx, relay_stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(relay_listener, relay_app)
            .with_graceful_shutdown(async {
                let _ = relay_stop_rx.await;
            })
            .await;
    });

    // Helper to spin up a NAT-isolated worker workstation dialing outbound into Relay Hub.
    async fn spawn_worker(
        relay_addr: std::net::SocketAddr,
        tenant_id: &str,
        alias: &str,
        node_id: &str,
    ) -> (AppState, TempDir) {
        let dir = TempDir::new().expect("worker tempdir");
        let st =
            make_isolated_state(&dir, "127.0.0.1:0", Some("worker_local_secret".to_string())).await;
        save_relay_config(
            &st,
            &RelayConfig {
                enabled: true,
                relay_url: Some(format!("http://{relay_addr}")),
                relay_token: Some("hub_master_token".to_string()),
                node_id_override: Some(node_id.to_string()),
                node_label_override: Some(format!("{alias} Workstation")),
                tenant_id: tenant_id.to_string(),
                alias: Some(alias.to_string()),
                tags: vec!["gpu".to_string(), alias.to_ascii_lowercase()],
            },
        )
        .expect("save worker relay cfg");
        start_relay_connector(&st);
        (st, dir)
    }

    // 2. Boot PC8 & PC3 in `studio-a`, plus another account's PC8 in `studio-b`!
    let (pc8_state, _pc8_dir) = spawn_worker(relay_addr, "studio-a", "PC8", "node_pc8_a").await;
    let (pc3_state, _pc3_dir) = spawn_worker(relay_addr, "studio-a", "PC3", "node_pc3_a").await;
    let (other_pc8_state, _other_dir) =
        spawn_worker(relay_addr, "studio-b", "PC8", "node_pc8_b").await;

    // Wait until all 3 outbound reverse WebSocket tunnels are registered on the Hub.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let a_peers = relay_state
            .relay_hub
            .list_hosted_for_tenant("studio-a")
            .await;
        let b_peers = relay_state
            .relay_hub
            .list_hosted_for_tenant("studio-b")
            .await;
        if a_peers.len() == 2 && b_peers.len() == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 3 workers; studio-a={} studio-b={}",
            a_peers.len(),
            b_peers.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let client = reqwest::Client::new();

    // 3. Verify `GET /api/v1/mesh/nodes` enforces strict tenant isolation!
    let nodes_resp = client
        .get(format!("http://{relay_addr}/api/v1/mesh/nodes"))
        .bearer_auth("hub_master_token")
        .header("x-cuemesh-tenant-id", "studio-a")
        .send()
        .await
        .expect("GET mesh nodes")
        .json::<serde_json::Value>()
        .await
        .expect("mesh nodes json");
    let nodes_arr = nodes_resp["nodes"].as_array().expect("nodes array");
    // studio-a sees local + node_pc8_a + node_pc3_a, and MUST NOT see node_pc8_b!
    assert_eq!(nodes_arr.len(), 3);
    assert!(nodes_arr
        .iter()
        .any(|n| n["alias"] == "PC8" && n["node_id"] == "node_pc8_a"));
    assert!(nodes_arr
        .iter()
        .any(|n| n["alias"] == "PC3" && n["node_id"] == "node_pc3_a"));
    assert!(!nodes_arr.iter().any(|n| n["node_id"] == "node_pc8_b"));

    // 4. Parallel fan-out batch dispatch: "去 PC8 做 A，去 PC3 做 B，在本机做 C"!
    let batch_resp = client
        .post(format!("http://{relay_addr}/api/v1/mesh/dispatch/batch"))
        .bearer_auth("hub_master_token")
        .header("x-cuemesh-tenant-id", "studio-a")
        .json(&json!({
            "tasks": [
                { "target_node": "PC8", "goal": "Render hero shot in Blender on PC8", "mode": "agent" },
                { "target_node": "PC3", "goal": "Simulate cloth cache in Houdini on PC3", "mode": "agent" },
                { "target_node": "local", "goal": "Summarize pipeline notes locally", "mode": "agent" }
            ]
        }))
        .send()
        .await
        .expect("POST batch dispatch")
        .json::<serde_json::Value>()
        .await
        .expect("batch json");

    assert_eq!(batch_resp["total"], 3);
    assert_eq!(batch_resp["succeeded"], 3);
    assert_eq!(batch_resp["failed"], 0);

    // 5. Confirm tasks actually landed on each isolated SQLite store, and studio-b was untouched!
    let pc8_tasks = pc8_state.store.list_tasks().await.unwrap();
    let pc3_tasks = pc3_state.store.list_tasks().await.unwrap();
    let local_tasks = relay_state.store.list_tasks().await.unwrap();
    let other_tasks = other_pc8_state.store.list_tasks().await.unwrap();

    assert_eq!(pc8_tasks.len(), 1);
    assert!(pc8_tasks[0].prompt.contains("Blender on PC8"));
    assert_eq!(pc3_tasks.len(), 1);
    assert!(pc3_tasks[0].prompt.contains("Houdini on PC3"));
    assert_eq!(local_tasks.len(), 1);
    assert!(local_tasks[0].prompt.contains("pipeline notes locally"));
    assert_eq!(
        other_tasks.len(),
        0,
        "studio-b PC8 must be completely isolated from studio-a dispatches"
    );

    let _ = relay_stop_tx.send(());
}
