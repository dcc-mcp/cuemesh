use super::runtime_sdk::{mint_capability_token, verify_capability_token};
use super::store::{ArtifactStore, ArtifactStoreError};
use super::types::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

#[test]
fn publish_version_dedup_and_optimistic_conflict() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = ArtifactStore::open(tmp.path().to_path_buf()).expect("open store");

    let mut files = BTreeMap::new();
    files.insert(
        "assets/heavy.bin".to_string(),
        Some(ArtifactFileInput::Text {
            text: "SHARED_3D_MESH_PAYLOAD".repeat(128),
        }),
    );

    let mut caps = ArtifactCapabilities::new();
    caps.insert("db".to_string(), json!({}));
    caps.insert("comments".to_string(), json!({}));

    let v1 = store
        .publish(
            PublishArtifactRequest {
                html: Some("<!doctype html><html><head><title>Maya Rig Pad</title></head><body>v1</body></html>".into()),
                files,
                capabilities: Some(caps),
                ..Default::default()
            },
            "http://127.0.0.1:7474",
        )
        .expect("publish v1");

    assert_eq!(v1.summary.version, 1);
    assert_eq!(v1.summary.title, "Maya Rig Pad");
    let v1_mesh_sha = v1.files.get("assets/heavy.bin").unwrap().sha256.clone();

    // Update to v2 carrying forward `assets/heavy.bin` without re-uploading it!
    let v2 = store
        .publish(
            PublishArtifactRequest {
                id: Some(v1.summary.id.clone()),
                version: Some(1),
                label: Some("Add IK blend slider".into()),
                html: Some("<!doctype html><html><head><title>Maya Rig Pad</title></head><body>v2</body></html>".into()),
                ..Default::default()
            },
            "http://127.0.0.1:7474",
        )
        .expect("publish v2");

    assert_eq!(v2.summary.version, 2);
    assert_eq!(
        v2.files.get("assets/heavy.bin").unwrap().sha256,
        v1_mesh_sha,
        "carried-forward asset must share identical SHA-256 CAS blob"
    );

    // Stale base version (expected v1 when head is v2) must fail with VersionConflict!
    let stale = store.publish(
        PublishArtifactRequest {
            id: Some(v1.summary.id.clone()),
            version: Some(1),
            html: Some("<html><body>stale</body></html>".into()),
            ..Default::default()
        },
        "http://127.0.0.1:7474",
    );
    assert!(matches!(
        stale,
        Err(ArtifactStoreError::VersionConflict {
            expected: 1,
            actual: 2
        })
    ));

    // Historical v1 remains readable!
    let read_v1 = store
        .read(&v1.summary.id, Some(1), true, "http://127.0.0.1:7474")
        .expect("read v1");
    assert!(read_v1.html.unwrap().contains("<body>v1</body>"));
}

#[test]
fn db_mutations_and_gateway_review_overlay_comments() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = ArtifactStore::open(tmp.path().to_path_buf()).expect("open store");

    store
        .mutate_data(
            "art_demo",
            ArtifactDataRequest {
                op: "set".into(),
                collection: "sliders".into(),
                doc_id: Some("brow_up".into()),
                data: Some(json!({ "weight": 0.75 })),
            },
        )
        .expect("set doc");

    let got = store
        .mutate_data(
            "art_demo",
            ArtifactDataRequest {
                op: "get".into(),
                collection: "sliders".into(),
                doc_id: Some("brow_up".into()),
                data: None,
            },
        )
        .expect("get doc");
    assert_eq!(got["data"]["weight"], json!(0.75));

    // Overlay comment on an immutable Gateway #3069 review publication ID
    let review_id = "0123456789abcdef0123456789abcdef";
    let cmt = store
        .add_comment(
            "gateway_review",
            review_id,
            CreateCommentRequest {
                version: Some(3),
                author: Some("Mobile Reviewer".into()),
                surface: Some("mobile".into()),
                anchor: Some(json!({ "frame": 24, "x": 0.42, "y": 0.61 })),
                body: "Rim light on frame 24 looks clean, approved!".into(),
                status: Some("approved".into()),
            },
        )
        .expect("add overlay comment");
    assert_eq!(cmt.status, "approved");
    assert_eq!(store.count_comments("gateway_review", review_id), 1);
}

#[test]
fn capability_token_scopes_to_exact_artifact_and_account() {
    let secret = Uuid::new_v4();
    let tok = mint_capability_token(secret, "default", "art_maya_panel", 2);
    assert_eq!(
        verify_capability_token(secret, &tok, "default", "art_maya_panel"),
        Some(("art_maya_panel".to_string(), 2))
    );
    // Cross-artifact replay must be rejected!
    assert_eq!(
        verify_capability_token(secret, &tok, "default", "art_other_panel"),
        None
    );
    // Cross-account replay must be rejected even for the same artifact id!
    assert_eq!(
        verify_capability_token(secret, &tok, "alice", "art_maya_panel"),
        None
    );
    // A token signed with another account's derived key must be rejected.
    let other_secret = Uuid::new_v4();
    assert_eq!(
        verify_capability_token(other_secret, &tok, "default", "art_maya_panel"),
        None
    );
}

#[tokio::test]
async fn mcp_publish_sandbox_runtime_and_mobile_qr_pairing_end_to_end() {
    use crate::{router, AppState};
    use axum::body::{to_bytes, Body};
    use axum::http::{header, Request, StatusCode};
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::{SqliteStore, Store};
    use std::sync::Arc;
    use tower::ServiceExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let manifest_dir = tmp.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents: []\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();

    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
        store,
        "remote",
        "0.0.0.0:7474",
        Some("studio-master-token".to_string()),
    )
    .expect("app state")
    .with_manifest_directory(manifest_dir);

    let app = router(state.clone());

    // 1. Call permanent `/mcp` endpoint (`publish_artifact`) with owner Bearer token
    let mcp_req = json!({
        "jsonrpc": "2.0",
        "id": "call-1",
        "method": "tools/call",
        "params": {
            "name": "publish_artifact",
            "arguments": {
                "title": "Mobile Lighting Pad",
                "html": "<!doctype html><html><body><h1>Pad</h1></body></html>",
                "capabilities": { "db": {}, "comments": {} }
            }
        }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(mcp_req.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
    let art_id = body["result"]["structuredContent"]["id"]
        .as_str()
        .expect("published id")
        .to_string();

    // 2. Unauthenticated mobile access to `/a/{id}/` is blocked when `token` is configured
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/a/{art_id}/"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 3. Owner creates a one-time QR pairing ticket (`POST /api/v1/web-auth/pair`)
    let pair_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/web-auth/pair")
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"label":"iPhone 16 Pro"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pair_resp.status(), StatusCode::CREATED);
    let pair_json: Value =
        serde_json::from_slice(&to_bytes(pair_resp.into_body(), 65536).await.unwrap()).unwrap();
    let ticket = pair_json["ticket"].as_str().expect("ticket");

    // 4. Mobile phone scans QR (`GET /api/v1/web-auth/pair/redeem?ticket=...`) -> gets HttpOnly cookie
    let redeem = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/web-auth/pair/redeem?ticket={ticket}"))
                .header(
                    header::USER_AGENT,
                    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0)",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(redeem.status(), StatusCode::SEE_OTHER);
    let set_cookie = redeem
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();

    // Replaying the same ticket a second time must be rejected!
    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/web-auth/pair/redeem?ticket={ticket}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);

    // 5. Mobile phone accesses `/a/{id}/` and `/api/v1/artifacts` using ONLY the redeemed cookie!
    let authed_page = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/a/{art_id}/"))
                .header(header::COOKIE, &set_cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(authed_page.status(), StatusCode::OK);
    let html_str = String::from_utf8(
        to_bytes(authed_page.into_body(), 131072)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        html_str.contains("sandbox=\"allow-scripts allow-forms allow-downloads\""),
        "must isolate untrusted JS in opaque-origin sandbox without allow-same-origin"
    );

    // 6. Verify scoped runtime capability enforcement (`db` allowed, undeclared `mcp` forbidden)
    let cap_token = mint_capability_token(state.capability_key, &state.account_id, &art_id, 1);
    let db_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/artifact-runtime/{art_id}/db"))
                .header(header::AUTHORIZATION, format!("Bearer {cap_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"op":"set","collection":"rig","doc_id":"key","data":{"v":2.1}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(db_ok.status(), StatusCode::OK);

    let mcp_denied = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/artifact-runtime/{art_id}/mcp-call"))
                .header(header::AUTHORIZATION, format!("Bearer {cap_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"server":"dcc-mcp","tool":"maya_scene__get_scene_info"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_denied.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn closed_loop_mcp_and_http_memory_tools_e2e() {
    use crate::{router, AppState, MessageRecord, SessionRecord};
    use axum::body::{to_bytes, Body};
    use axum::http::{header, Request, StatusCode};
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::{SqliteStore, Store};
    use std::sync::Arc;
    use tower::ServiceExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let manifest_dir = tmp.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents: []\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();

    store
        .upsert_session(&SessionRecord {
            id: "personal_default".into(),
            agent_id: "default".into(),
            status: "active".into(),
            created_at: "2026-12-08T00:00:00Z".into(),
            updated_at: "2026-12-08T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    for (seq, content) in [
        (0, "Shader budget for hero_dragon is 120 draw calls max."),
        (1, "PC8 uses Blender 4.3 with Cycles OptiX backend."),
        (2, "Export alembic cache to D:/renders/hero_dragon.abc"),
    ] {
        store
            .append_message(&MessageRecord {
                id: format!("m_{seq}"),
                session_id: "personal_default".into(),
                role: if seq % 2 == 0 { "user" } else { "assistant" }.into(),
                content: content.into(),
                seq,
                created_at: format!("2026-12-08T00:0{seq}:00Z"),
                context: Some(json!({ "attrs": { "origin_node_id": "node_pc8" } })),
            })
            .await
            .unwrap();
    }

    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
        store,
        "local",
        "127.0.0.1:7474",
        None,
    )
    .expect("app state")
    .with_manifest_directory(manifest_dir);
    let app = router(state);

    // 1. MCP `memory_search`
    let search_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "m1",
                        "method": "tools/call",
                        "params": {
                            "name": "memory_search",
                            "arguments": { "query": "hero_dragon" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search_resp.status(), StatusCode::OK);
    let search_json: Value =
        serde_json::from_slice(&to_bytes(search_resp.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(search_json["result"]["structuredContent"]["total"], 2);

    // 2. MCP `memory_read`
    let read_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "m2",
                        "method": "tools/call",
                        "params": {
                            "name": "memory_read",
                            "arguments": { "session_id": "personal_default", "from_seq": 0, "to_seq": 1 }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_resp.status(), StatusCode::OK);
    let read_json: Value =
        serde_json::from_slice(&to_bytes(read_resp.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(
        read_json["result"]["structuredContent"]["total_returned"],
        2
    );

    // 3. MCP `memory_query` (SELECT allowed, DROP rejected)
    let sql_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "m3",
                        "method": "tools/call",
                        "params": {
                            "name": "memory_query",
                            "arguments": { "sql": "SELECT COUNT(*) AS cnt FROM messages" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sql_resp.status(), StatusCode::OK);
    let sql_json: Value =
        serde_json::from_slice(&to_bytes(sql_resp.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(sql_json["result"]["structuredContent"]["rows"][0]["cnt"], 3);

    // 4. HTTP L0 provenance + supersedes invalidation
    let rem1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/personal/default/memory/update")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "action": "remember",
                        "content": "Primary studio city is Shanghai",
                        "source": "desktop",
                        "source_event_id": "m_0"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rem1.status(), StatusCode::OK);

    let rem2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/personal/default/memory/update")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "action": "remember",
                        "content": "Primary studio city is Shenzhen",
                        "source": "desktop",
                        "source_event_id": "m_2",
                        "supersedes": "Shanghai"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rem2.status(), StatusCode::OK);
    let rem2_json: Value =
        serde_json::from_slice(&to_bytes(rem2.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(rem2_json["invalidated"], 1);

    let overview = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/personal/default/memory")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(overview.status(), StatusCode::OK);
    let ov_json: Value =
        serde_json::from_slice(&to_bytes(overview.into_body(), 65536).await.unwrap()).unwrap();
    let mem_md = ov_json["memory_md"].as_str().unwrap_or("");
    assert!(mem_md.contains("Shenzhen") && mem_md.contains("ref:m_2"));
    assert!(!mem_md.contains("Shanghai"));
}


#[tokio::test]
async fn bounded_tool_output_isolated_store_and_range_reads_e2e() {
    use crate::{router, AppState, SessionRecord};
    use axum::body::{to_bytes, Body};
    use axum::http::{header, Request, StatusCode};
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::{SqliteStore, Store};
    use std::sync::Arc;
    use tower::ServiceExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let manifest_dir = tmp.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents: []\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();

    for sess in ["sess_owner", "sess_other"] {
        store
            .upsert_session(&SessionRecord {
                id: sess.into(),
                agent_id: "blender".into(),
                status: "open".into(),
                created_at: "2026-12-21T00:00:00Z".into(),
                updated_at: "2026-12-21T00:00:00Z".into(),
                closed_at: None,
            })
            .await
            .unwrap();
    }

    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
        store,
        "remote",
        "0.0.0.0:7474",
        Some("studio-master-token".to_string()),
    )
    .expect("app state")
    .with_manifest_directory(manifest_dir);
    let app = router(state.clone());

    // Persist into the dedicated tool-output store, never the general store.
    let tool_store = state.tool_output_store().expect("tool output store");
    let mut log = String::new();
    for i in 0..1200 {
        log.push_str(&format!("line {i:04}: exporting mesh\n"));
    }
    log.push_str("ERROR: item 1187 (chair_back) failed: non-manifold geometry\n");
    let reference = crate::tool_output_preview::persist_tool_output(
        &tool_store,
        Some("sess_owner"),
        "run_export",
        &log,
        "http://127.0.0.1:7474",
    )
    .expect("persist tool output");

    // P1: general artifact endpoints cannot enumerate or download the log.
    let listed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/artifacts")
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let listed_body: Value =
        serde_json::from_slice(&to_bytes(listed.into_body(), 65536).await.unwrap()).unwrap();
    let ids: Vec<&str> = listed_body["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["id"].as_str())
        .collect();
    assert!(!ids.contains(&reference.id.as_str()), "toolout_* must not be listed");

    let read_direct = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/artifacts/{}", reference.id))
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_direct.status(), StatusCode::NOT_FOUND);

    // P1: the static supporting-file and blob routes (which read the shared
    // store) cannot reach the dedicated tool-output store either.
    let static_file = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/a/{}/v/1/tool-output.txt", reference.id))
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(static_file.status(), StatusCode::NOT_FOUND);

    let blob = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/_blob/{}", reference.sha256))
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blob.status(), StatusCode::NOT_FOUND);

    // Owner session reads the failing line back; end_line is inclusive.
    let uri = format!(
        "/api/v1/artifacts/{}/tool-output/range?session_id=sess_owner&read_token={}&start_line=1200&end_line=1200",
        reference.id, reference.read_token
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(body["lines"].as_array().unwrap().len(), 1, "inclusive end_line");
    assert!(body["lines"][0].as_str().unwrap().contains("chair_back"));

    // Another session with the right token is still denied.
    let uri_other = format!(
        "/api/v1/artifacts/{}/tool-output/range?session_id=sess_other&read_token={}&start_line=0&end_line=10",
        reference.id, reference.read_token
    );
    let denied = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&uri_other)
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    // A wrong token is denied even for the owning session.
    let uri_bad_token = format!(
        "/api/v1/artifacts/{}/tool-output/range?session_id=sess_owner&read_token=guessed&start_line=0&end_line=10",
        reference.id
    );
    let denied2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&uri_bad_token)
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied2.status(), StatusCode::FORBIDDEN);

    // A compact single-line JSON log is bounded by the char budget, and the
    // continuation page is retrievable by char_offset.
    let mut huge = "x".repeat(crate::tool_output_preview::MAX_RANGE_CHARS * 2 + 100);
    huge.push_str("\nEND\n");
    let huge_ref = crate::tool_output_preview::persist_tool_output(
        &tool_store,
        Some("sess_owner"),
        "run_huge",
        &huge,
        "http://127.0.0.1:7474",
    )
    .expect("persist huge");
    let mcp_page1 = json!({
        "jsonrpc": "2.0", "id": "p1", "method": "tools/call",
        "params": { "name": "read_tool_output", "arguments": {
            "id": huge_ref.id, "session_id": "sess_owner", "read_token": huge_ref.read_token,
            "start_line": 0, "end_line": 0
        }}
    });
    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST").uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(mcp_page1.to_string())).unwrap(),
        ).await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let b1: Value = serde_json::from_slice(&to_bytes(r1.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(b1["result"]["isError"], json!(false));
    let page1 = &b1["result"]["structuredContent"];
    assert_eq!(page1["lines"][0].as_str().unwrap().chars().count(), crate::tool_output_preview::MAX_RANGE_CHARS);
    assert_eq!(page1["truncated"], json!(true));

    // MCP surface: owning session with valid token succeeds on the normal log.
    let mcp_ok = json!({
        "jsonrpc": "2.0", "id": "range-2", "method": "tools/call",
        "params": { "name": "read_tool_output", "arguments": {
            "id": reference.id, "session_id": "sess_owner", "read_token": reference.read_token,
            "start_line": 1200, "end_line": 1200
        }}
    });
    let mcp2 = app
        .oneshot(
            Request::builder()
                .method("POST").uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer studio-master-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(mcp_ok.to_string())).unwrap(),
        ).await.unwrap();
    assert_eq!(mcp2.status(), StatusCode::OK);
    let mcp2_body: Value =
        serde_json::from_slice(&to_bytes(mcp2.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(mcp2_body["result"]["isError"], json!(false));
    assert!(mcp2_body["result"]["structuredContent"]["lines"][0]
        .as_str()
        .unwrap()
        .contains("chair_back"));
}
