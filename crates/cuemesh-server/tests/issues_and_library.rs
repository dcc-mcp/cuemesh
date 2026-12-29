//! Integration tests for CueMesh's upgraded Super Agent capabilities:
//! 1. Unified Issue Spine (`/api/v1/issues`) + Bidirectional Bridge (`jira`/`tapd`/`ftrack`/`multica`)
//!    with extensible metadata, PR links, compact mobile/DCC projection & PolicyGuard dry-run sync
//! 2. Subagent dispatch with explicit `issue_id` binding & optional `auto_create_issue: true`
//! 3. Muse-style Global Library (`/api/v1/library/outputs`) & per-thread output locator
//!    (`/api/v1/sessions/{id}/outputs`) including subagent outputs + Issue auto-attachment
//! 4. Custom Runtime dual-mode (`auth_mode: inherit_session`, `chat_enabled`, `delegate_enabled`)
//!    projected directly into `/api/v1/agents` for main chat switching.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::{delete, get, patch, post};
use axum::Json;
use cuemesh_core::Directory;
use cuemesh_manifest::profile::resolve_profile;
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

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: issues-library-test
agents:
  - id: claude-lead
    type: claude
    role: lead
    tags: [coding, dcc]
    entrypoints:
      acp:
        command: ["claude"]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app_with_options(
    api_token: Option<&str>,
    with_accounts_dir: bool,
) -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("profile");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let mut state = AppState::new(
        Directory::new(set),
        store,
        "local",
        "127.0.0.1:4318",
        api_token.map(str::to_owned),
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_manifest_directory(manifest_dir)
    .with_runtimes_directory(runtimes_dir);
    if with_accounts_dir {
        state = state.with_accounts_directory(dir.path().join("accounts"));
    }

    (router(state), dir)
}

async fn build_app() -> (axum::Router, tempfile::TempDir) {
    build_app_with_options(None, false).await
}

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
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send_json_with_auth(app, method, uri, None, body).await
}

#[tokio::test]
async fn projected_issue_reads_preserve_detail_and_filter_shapes() {
    let (app, _dir) = build_app().await;
    let (status, created) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({
            "title": "Indexed issue", "description": "Original body",
            "metadata": {"project": "Engine"}, "labels": ["storage"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let key = created["issue"]["key"].as_str().unwrap();
    let id = created["issue"]["id"].as_str().unwrap();
    let (status, child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({
            "title": "Child", "parent_id": key
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(child["issue"]["parent_id"], id);
    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/issues/{key}"),
        Some(json!({"status": "done"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/issues/{key}/comments"),
        Some(json!({"body": "Saved comment"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, detail) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{}", key.to_ascii_lowercase()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["issue"]["description"], "Original body");
    assert_eq!(detail["issue"]["comments"][0]["body"], "Saved comment");
    assert_eq!(detail["subtasks"][0]["id"], child["issue"]["id"]);
    assert_eq!(detail["pending_approvals"], json!([]));
    let (status, list) = send_json(
        &app,
        Method::GET,
        "/api/v1/issues?project=engine&status=closed&compact=true",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["count"], 1);
    assert_eq!(list["counts_by_status"]["done"], 1);
    assert_eq!(list["items"][0]["subtask_count"], 1);
    for field in [
        "items",
        "projects",
        "sources",
        "compact",
        "counts_by_status",
    ] {
        assert!(list.get(field).is_some(), "missing {field}");
    }
}

#[tokio::test]
async fn deleting_an_issue_removes_its_descendants_without_touching_external_bridges() {
    let external_mutations = Arc::new(AtomicUsize::new(0));
    let counter_delete = external_mutations.clone();
    let counter_patch = external_mutations.clone();
    let mock_tracker = axum::Router::new()
        .route(
            "/rest/api/3/search",
            get(|| async {
                Json(json!({
                    "issues": [
                        {
                            "id": "JIRA-501",
                            "title": "External parent ticket",
                            "status": "todo",
                            "priority": "high"
                        }
                    ]
                }))
            }),
        )
        .route(
            "/rest/api/3/issue/{id}",
            delete(move || {
                let c = counter_delete.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    StatusCode::NO_CONTENT
                }
            })
            .patch(move || {
                let c = counter_patch.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_tracker).await;
    });

    let (app, _dir) = build_app().await;
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "delete-test-jira",
            "name": "Delete Test Jira",
            "kind": "work-tracker",
            "enabled": true,
            "direction": "bidirectional",
            "config": { "driver": "jira", "base_url": mock_base }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, imported) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "delete-test-jira",
            "external_id": "JIRA-501"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{imported}");
    let imported_key = imported["issue"]["key"].as_str().unwrap().to_owned();

    // Child created with only `parent_key` referencing the future parent (`CM-103`).
    // `issues::detail` treats `parent_key` matches as subtasks even when `parent_id` is None.
    let (status, key_only_child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({"title": "Parent-key linked child", "parent_key": "CM-103"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(key_only_child["issue"]["parent_id"].is_null());
    assert_eq!(key_only_child["issue"]["parent_key"], "CM-103");
    let key_only_child_key = key_only_child["issue"]["key"].as_str().unwrap().to_owned();

    let (status, parent) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({"title": "Parent issue"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let parent_key = parent["issue"]["key"].as_str().unwrap().to_owned();
    assert_eq!(parent_key, "CM-103");

    let (status, child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({"title": "Child issue", "parent_id": parent_key})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let child_key = child["issue"]["key"].as_str().unwrap().to_owned();

    let (status, unrelated) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({"title": "Unrelated issue", "parent_key": "CM-999"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let unrelated_key = unrelated["issue"]["key"].as_str().unwrap().to_owned();

    // Detail confirms both `parent_id` and `parent_key`-only children belong to `CM-103`.
    let (status, detail) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{parent_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let subtask_keys: Vec<&str> = detail["subtasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["key"].as_str().unwrap())
        .collect();
    assert!(subtask_keys.contains(&child_key.as_str()));
    assert!(subtask_keys.contains(&key_only_child_key.as_str()));

    let (status, deleted) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{parent_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["deleted"], true);
    assert_eq!(deleted["count"], 3);

    for gone in [&parent_key, &child_key, &key_only_child_key] {
        let (status, _) =
            send_json(&app, Method::GET, &format!("/api/v1/issues/{gone}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{gone} should be deleted");
    }

    // Unrelated issue with a different `parent_key` and the imported external issue remain untouched.
    let (status, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{unrelated_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Deleting the imported issue locally must not send any mutation to the external tracker.
    let (status, deleted_ext) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{imported_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted_ext["deleted"], true);
    assert_eq!(deleted_ext["count"], 1);
    assert_eq!(external_mutations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn deleting_a_local_issue_skips_unresolved_external_parent_key_collisions() {
    let mock_tracker = axum::Router::new().route(
        "/rest/api/3/search",
        get(|| async {
            Json(json!({
                "issues": [
                    {
                        "id": "JIRA-601",
                        "title": "Imported child with colliding parent_key",
                        "status": "todo",
                        "priority": "high",
                        "parent_key": "CM-103"
                    },
                    {
                        "id": "JIRA-602",
                        "title": "External parent imported later",
                        "status": "todo",
                        "priority": "high"
                    },
                    {
                        "id": "JIRA-603",
                        "title": "Imported child awaiting JIRA-602",
                        "status": "todo",
                        "priority": "high",
                        "parent_key": "JIRA-602"
                    }
                ]
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_tracker).await;
    });

    let (app, _dir) = build_app().await;
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "collision-test-jira",
            "name": "Collision Test Jira",
            "kind": "work-tracker",
            "enabled": true,
            "direction": "bidirectional",
            "config": { "driver": "jira", "base_url": mock_base }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // Imported issue whose unresolved external `parent_key` collides with local `CM-103`.
    let (status, colliding) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "collision-test-jira",
            "external_id": "JIRA-601"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{colliding}");
    assert_eq!(colliding["issue"]["parent_key"], "CM-103");
    assert_eq!(
        colliding["issue"]["metadata"]["external_parent_unresolved"],
        true
    );
    let colliding_key = colliding["issue"]["key"].as_str().unwrap().to_owned();

    // Native child linked only by `parent_key` ("CM-103") that also carries an external binding.
    let (status, bound_native_child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({
            "title": "Bound native parent_key-only child",
            "parent_key": "CM-103",
            "external_binding": {
                "tracker_id": "collision-test-jira",
                "driver": "jira",
                "external_id": "JIRA-900",
                "external_key": "JIRA-900",
                "url": "https://example.invalid/browse/JIRA-900",
                "sync_direction": "bidirectional",
                "sync_state": "synced",
                "last_synced_at": null,
                "remote_status": "todo",
                "raw_metadata": {}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{bound_native_child}");
    assert!(bound_native_child["issue"]["parent_id"].is_null());
    assert_eq!(bound_native_child["issue"]["parent_key"], "CM-103");
    assert!(bound_native_child["issue"]["metadata"]
        .get("external_parent_unresolved")
        .is_none());
    let bound_native_key = bound_native_child["issue"]["key"]
        .as_str()
        .unwrap()
        .to_owned();

    // Create the unrelated local parent whose key (`CM-103`) collides with `JIRA-601`'s `parent_key`.
    let (status, local_parent) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(json!({"title": "Unrelated local parent"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let local_parent_key = local_parent["issue"]["key"].as_str().unwrap().to_owned();
    assert_eq!(local_parent_key, "CM-103");

    // Deleting `CM-103` cascades to the bound native child, but preserves the colliding imported issue.
    let (status, deleted) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{local_parent_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["deleted"], true);
    assert_eq!(deleted["count"], 2);

    for gone in [&local_parent_key, &bound_native_key] {
        let (status, _) =
            send_json(&app, Method::GET, &format!("/api/v1/issues/{gone}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{gone} should be deleted");
    }

    let (status, still_here) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{colliding_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        still_here["issue"]["metadata"]["external_parent_unresolved"],
        true
    );

    // Reparenting an unresolved imported issue clears `external_parent_unresolved`.
    let (status, reparented) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/issues/{colliding_key}"),
        Some(json!({"parent_id": ""})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reparented}");
    assert!(reparented["issue"]["metadata"]
        .get("external_parent_unresolved")
        .is_none());

    // Re-importing an unresolved child after its real external parent is imported resolves it and clears the flag.
    let (status, ext_child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "collision-test-jira",
            "external_id": "JIRA-603"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ext_child}");
    assert_eq!(
        ext_child["issue"]["metadata"]["external_parent_unresolved"],
        true
    );
    let ext_child_key = ext_child["issue"]["key"].as_str().unwrap().to_owned();

    let (status, ext_parent) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "collision-test-jira",
            "external_id": "JIRA-602"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ext_parent}");
    let ext_parent_id = ext_parent["issue"]["id"].as_str().unwrap().to_owned();
    let ext_parent_key = ext_parent["issue"]["key"].as_str().unwrap().to_owned();

    let (status, reimported_child) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "collision-test-jira",
            "external_id": "JIRA-603"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reimported_child}");
    assert_eq!(reimported_child["reused"], true);
    assert_eq!(reimported_child["issue"]["parent_id"], ext_parent_id);
    assert_eq!(reimported_child["issue"]["parent_key"], ext_parent_key);
    assert!(reimported_child["issue"]["metadata"]
        .get("external_parent_unresolved")
        .is_none());

    // Once resolved locally, deleting the real parent cascades to the imported child.
    let (status, deleted_resolved) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{ext_parent_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted_resolved}");
    assert_eq!(deleted_resolved["count"], 2);
    let (status, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{ext_child_key}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn delete_issue_enforces_auth_not_found_and_account_scope_isolation() {
    let owner_token = "issue-delete-owner-token-12345";
    let (app, _dir) = build_app_with_options(Some(owner_token), true).await;
    let owner_auth = format!("Bearer {owner_token}");

    let (status, alice_created) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/accounts",
        Some(&owner_auth),
        Some(json!({ "id": "delete-alice" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let alice_auth = format!("Bearer {}", alice_created["token"].as_str().unwrap());

    let (status, bob_created) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/accounts",
        Some(&owner_auth),
        Some(json!({ "id": "delete-bob" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let bob_auth = format!("Bearer {}", bob_created["token"].as_str().unwrap());

    let (status, alice_issue) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(&alice_auth),
        Some(json!({ "title": "Alice scoped issue" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let alice_key = alice_issue["issue"]["key"].as_str().unwrap().to_owned();

    let (status, bob_issue) = send_json_with_auth(
        &app,
        Method::POST,
        "/api/v1/issues",
        Some(&bob_auth),
        Some(json!({ "title": "Bob scoped issue" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let bob_key = bob_issue["issue"]["key"].as_str().unwrap().to_owned();
    assert_eq!(alice_key, bob_key);

    // Missing auth and invalid token must return 401 without deleting the issue.
    let (status, _) = send_json_with_auth(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{alice_key}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send_json_with_auth(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{alice_key}"),
        Some("Bearer invalid-token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Missing ID returns 404.
    let (status, _) = send_json_with_auth(
        &app,
        Method::DELETE,
        "/api/v1/issues/DOES-NOT-EXIST",
        Some(&alice_auth),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Deleting Alice's `CM-1` must not affect Bob's `CM-1`.
    let (status, deleted) = send_json_with_auth(
        &app,
        Method::DELETE,
        &format!("/api/v1/issues/{alice_key}"),
        Some(&alice_auth),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["deleted"], true);
    assert_eq!(deleted["count"], 1);

    let (status, _) = send_json_with_auth(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{alice_key}"),
        Some(&alice_auth),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, bob_still_there) = send_json_with_auth(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{bob_key}"),
        Some(&bob_auth),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bob_still_there["issue"]["title"], "Bob scoped issue");
}

#[tokio::test]
async fn unified_issues_bridge_pr_links_library_outputs_and_custom_runtime_chat() {
    // 1. Mock external Jira + TAPD + OpenAI-compatible runtime server
    let mock_router = axum::Router::new()
        .route(
            "/rest/api/3/search",
            get(|| async {
                Json(json!({
                    "issues": [
                        {
                            "id": "JIRA-402",
                            "title": "Unify multi-surface DCC sidebar & Mobile compact layouts",
                            "status": "In Progress",
                            "priority": "high",
                            "assignee": "alice",
                            "description": "Ensure mobile, web, desktop and Maya/Blender sidebars share one Issue API."
                        }
                    ]
                }))
            }),
        )
        .route(
            "/stories",
            get(|| async {
                Json(json!({
                    "data": [
                        {
                            "id": "TAPD-901",
                            "title": "Render turntable & attach StageCut demo video to review ticket",
                            "status": "todo",
                            "priority": "urgent",
                            "assignee": "bob"
                        }
                    ]
                }))
            }),
        )
        .route(
            "/items/{id}",
            patch(|| async { Json(json!({ "ok": true, "status": "review" })) }),
        )
        .route(
            "/v1/chat/completions",
            post(|| async {
                Json(json!({
                    "id": "chatcmpl-test",
                    "model": "private-coder-v2",
                    "choices": [{
                        "index": 0,
                        "message": { "role": "assistant", "content": "Verified topology and rendered /artifacts/hero_turntable_v3.mp4" },
                        "finish_reason": "stop"
                    }]
                }))
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_base = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_router).await;
    });

    let (app, _dir) = build_app().await;

    // 2. Register Jira + TAPD trackers and a chat-enabled custom runtime reusing local subscription
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "studio-jira",
            "name": "Studio Jira",
            "kind": "work-tracker",
            "enabled": true,
            "direction": "bidirectional",
            "config": { "driver": "jira", "base_url": mock_base }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "team-tapd",
            "name": "Team TAPD",
            "kind": "work-tracker",
            "enabled": true,
            "direction": "bidirectional",
            "config": { "driver": "tapd", "base_url": mock_base }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "my-private-coder",
            "name": "Private Coder (Subscription Reuse)",
            "kind": "model-api",
            "enabled": true,
            "direction": "bidirectional",
            "auth_mode": "inherit_session",
            "subscription_label": "Local Pro Subscription",
            "chat_enabled": true,
            "delegate_enabled": true,
            "capability_tags": ["coding", "dcc"],
            "config": {
                "base_url": format!("{mock_base}/v1"),
                "model": "private-coder-v2",
                "allow_private_base_url": true
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Verify custom runtime appears directly in /api/v1/agents with can_chat=true & auth tags
    let (st, agents_resp) = send_json(&app, Method::GET, "/api/v1/agents", None).await;
    assert_eq!(st, StatusCode::OK);
    let agent_list = agents_resp
        .as_array()
        .or_else(|| agents_resp.get("agents").and_then(Value::as_array))
        .expect("agents list envelope");
    let custom_agent = agent_list
        .iter()
        .find(|a| a["id"] == "my-private-coder")
        .expect("custom runtime projected into /api/v1/agents");
    assert_eq!(custom_agent["can_chat"], true);
    let tags: Vec<&str> = custom_agent["tags"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(tags.contains(&"auth:inherit_session"));
    assert!(tags.contains(&"chat-enabled"));
    assert!(tags.contains(&"delegate-enabled"));
    assert!(tags.contains(&"sub:Local Pro Subscription"));

    // Verify tracker list exposes bridge_capabilities for Jira & TAPD
    let (st, trackers_resp) = send_json(&app, Method::GET, "/api/v1/trackers", None).await;
    assert_eq!(st, StatusCode::OK);
    let jira_tracker = trackers_resp["trackers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == "studio-jira")
        .unwrap();
    assert_eq!(
        jira_tracker["bridge_capabilities"]["bidirectional_sync"],
        true
    );
    assert_eq!(jira_tracker["bridge_capabilities"]["pr_link"], true);

    // 3. Import external Jira ticket into unified CM-xxx Issue + bind PR + extensible metadata
    let (st, imported) = send_json(
        &app,
        Method::POST,
        "/api/v1/issues/import",
        Some(json!({
            "tracker_id": "studio-jira",
            "external_id": "JIRA-402"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let issue_id = imported["issue"]["id"].as_str().unwrap().to_owned();
    let issue_key = imported["issue"]["key"].as_str().unwrap().to_owned();
    assert!(issue_key.starts_with("CM-"));

    // Patch extensible metadata (sprint, story_points, department)
    let (st, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/issues/{issue_id}"),
        Some(json!({
            "metadata": { "sprint": "2026-W51", "story_points": 5, "surface": "dcc:maya" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(patched["issue"]["metadata"]["sprint"], "2026-W51");

    // Link a Git PR to the Issue
    let (st, pr_linked) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/issues/{issue_id}/prs"),
        Some(json!({
            "repo": "dcc-mcp/cuemesh",
            "number": 106,
            "title": "feat(issues): unified bidirectional issue bridge & library index",
            "url": "https://github.com/dcc-mcp/cuemesh/pull/106",
            "branch": "feat/unified-work-trackers",
            "status": "open",
            "ci_status": "passing"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        pr_linked["issue"]["linked_prs"].as_array().unwrap().len(),
        1
    );

    // Verify compact projection for Mobile / DCC embedded sidebar
    let (st, compact_list) = send_json(
        &app,
        Method::GET,
        "/api/v1/issues?has_pr=true&compact=true",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(compact_list["compact"], true);
    assert_eq!(compact_list["items"][0]["pr_count"], 1);

    // Bidirectional Sync dry_run preview
    let (st, sync_preview) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/issues/{issue_id}/sync"),
        Some(json!({
            "direction": "bidirectional",
            "status": "review",
            "dry_run": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sync_preview["dry_run"], true);
    assert_eq!(sync_preview["push"]["executed"], false);
    assert_eq!(sync_preview["push"]["plan"]["dry_run"], true);

    // 4. Create a parent chat session, dispatch a named subagent bound to the Issue + register generated videos
    let (st, parent_sess) = send_json(
        &app,
        Method::POST,
        "/api/v1/sessions",
        Some(json!({ "agent_id": "my-private-coder" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let parent_sid = parent_sess["id"].as_str().unwrap().to_owned();

    let (st, assigned) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_sid}/subagents/assign"),
        Some(json!({
            "key": "laplace-bind-issue",
            "recipient": {
                "agent_id": "my-private-coder",
                "label": "Laplace",
                "task": "Verify hero rig and render preview turntable video",
                "role": "rig-qa"
            },
            "options": {
                "model": "private-coder-v2",
                "issue_id": issue_id,
                "open_in_pane": true
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(assigned["issue"]["key"], issue_key);
    let child_sid = assigned["children"][0]["session_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Register 2 generated videos (1 in parent, 1 in subagent) with exact message_id & turn_index
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_sid}/outputs"),
        Some(json!({
            "title": "DCC Buddy StageCut Showcase v1.mp4",
            "path": "/artifacts/showcase_v1.mp4",
            "preview_url": "/artifacts/showcase_v1.mp4",
            "mime_type": "video/mp4",
            "size_bytes": 4200000,
            "duration_ms": 45000,
            "message_id": "msg_turn_3",
            "turn_index": 3,
            "agent_id": "my-private-coder",
            "issue_id": issue_id,
            "snippet": "Rendered full studio demo video with spotlight effects"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{child_sid}/outputs"),
        Some(json!({
            "title": "Hero Rig Turntable QA.mp4",
            "path": "/artifacts/hero_turntable_qa.mp4",
            "preview_url": "/artifacts/hero_turntable_qa.mp4",
            "mime_type": "video/mp4",
            "parent_session_id": parent_sid,
            "message_id": "msg_child_1",
            "turn_index": 1,
            "agent_id": "my-private-coder",
            "snippet": "Laplace 360 turntable render"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Thread outputs endpoint aggregates BOTH parent + subagent videos with jump-to-turn metadata
    let (st, thread_outputs) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{parent_sid}/outputs?kind=video"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(thread_outputs["count"], 2);
    assert_eq!(thread_outputs["facet_counts"]["video"], 2);

    // Global Library search filters cleanly by keyword & issue
    let (st, lib_resp) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/library/outputs?kind=video&issue_id={issue_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(lib_resp["count"].as_u64().unwrap() >= 1);

    // Issue detail reflects bound subagent session + linked PR + auto-attached video deliverables!
    let (st, detail) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/issues/{issue_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        detail["issue"]["bound_sessions"].as_array().unwrap().len(),
        1
    );
    assert_eq!(detail["issue"]["linked_prs"].as_array().unwrap().len(), 1);
    assert!(
        detail["issue"]["linked_artifacts"]
            .as_array()
            .unwrap()
            .len()
            >= 1
    );

    // 5. Voice / STT input modality metadata validation on prompt runs (`kind: "voice"` + `attrs.speech`).
    let (st, bad_mod) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_sid}/runs"),
        Some(json!({
            "content": "Check Java tickets",
            "context": {
                "kind": "voice",
                "app": "desktop_dictation",
                "attrs": { "input_modality": "telepathy" }
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "invalid input_modality should fail: {bad_mod}"
    );

    let (st, bad_conf) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_sid}/runs"),
        Some(json!({
            "content": "Check Java tickets",
            "context": {
                "kind": "voice",
                "app": "desktop_dictation",
                "attrs": {
                    "input_modality": "voice_dictation",
                    "speech": { "source": "stt", "confidence": 1.5 }
                }
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "out-of-range confidence should fail: {bad_conf}"
    );

    let (st, accepted_voice) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_sid}/runs"),
        Some(json!({
            "content": "Check Java issue and task hierarchy",
            "context": {
                "kind": "voice",
                "app": "desktop_dictation",
                "attrs": {
                    "input_modality": "voice_dictation",
                    "speech": {
                        "source": "stt",
                        "provider": "whisper",
                        "locale": "zh-CN",
                        "confidence": 0.87,
                        "possible_homophones": true
                    }
                }
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "valid voice run should be accepted: {accepted_voice}"
    );
}
