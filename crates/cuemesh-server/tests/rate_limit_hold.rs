#![cfg(feature = "rate-limit-hold-test")]
//! Scheduler rate-limit hold behavior through the store and HTTP status API.
//!
//! Covers: exhausted windows defer queued runs with a visible reason, holds
//! survive a fresh store handle (restart), reset or a newer healthy snapshot
//! releases them, stale snapshots do not hold, and an explicit run option opts
//! out of the hold.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use cuemesh_core::{Directory, TaskRecord};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: rate-limit-hold-test
agents:
  - id: fixture-agent
    type: generic
    entrypoints:
      acp:
        command: ["fixture-agent"]
        protocol: stdio
    capabilities:
      sessions: supported
"#;

struct Fixture {
    _temp: TempDir,
    state: AppState,
    manifest_dir: std::path::PathBuf,
    db: std::path::PathBuf,
}

impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("disposable fixture");
        let manifest_dir = temp.path().join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();
        let db = temp.path().join("cuemesh.db");
        let store = Arc::new(SqliteStore::open(&db).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir.clone())
        .with_accounts_directory(temp.path().join("accounts"));
        Self {
            _temp: temp,
            state,
            manifest_dir,
            db,
        }
    }

    /// Emulate a restart by reopening the same SQLite database and manifests.
    async fn restart(&self) -> AppState {
        let store = Arc::new(SqliteStore::open(&self.db).unwrap());
        store.migrate().await.unwrap();
        AppState::new(
            Directory::new(ManifestSet::load(&self.manifest_dir).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(self.manifest_dir.clone())
    }

    fn write_feed(&self, value: Value) {
        fs::write(
            self.manifest_dir.join("rate-limits.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
    }

    async fn enqueue(&self, id: &str, options: Option<Value>, run_after: &str) -> TaskRecord {
        let session_id = format!("session-{id}");
        self.state
            .store
            .upsert_session(&cuemesh_core::SessionRecord {
                id: session_id.clone(),
                agent_id: "fixture-agent".into(),
                status: "active".into(),
                created_at: now(),
                updated_at: now(),
                closed_at: None,
            })
            .await
            .unwrap();
        let at = now();
        let task = TaskRecord {
            id: id.into(),
            session_id: Some(session_id),
            agent_id: "fixture-agent".into(),
            kind: "prompt".into(),
            source: "api".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            prompt: "hello".into(),
            options_json: options.map(|v| v.to_string()),
            context: Some(json!({})),
            status: "queued".into(),
            attempts: 0,
            max_attempts: 1,
            run_after: run_after.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            last_error: None,
            created_at: at.clone(),
            updated_at: at,
            completed_at: None,
        };
        self.state.store.upsert_task(&task).await.unwrap();
        task
    }

    async fn get_task(&self, id: &str) -> TaskRecord {
        self.state
            .store
            .get_task(id)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("task {id} must exist"))
    }

    async fn status_json(&self, id: &str) -> Value {
        let app = router(self.state.clone());
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/tasks/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}

fn feed(now_ms: i64, used_percent: f64, resets_at_ms: i64) -> Value {
    json!({
        "updatedAt": now_ms,
        "agents": {
            "fixture-agent": {
                "updatedAt": now_ms,
                "limits": [{
                    "label": "primary (5h)",
                    "usedPercent": used_percent,
                    "resetsAt": resets_at_ms
                }]
            }
        }
    })
}

#[tokio::test]
async fn exhausted_window_defers_queued_run_and_release_survives_restart() {
    let fixture = Fixture::new().await;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let reset_ms = now_ms + 120_000;
    fixture.write_feed(feed(now_ms, 100.0, reset_ms));
    let due = now();

    // A due queued task is held before claim; the hold is persisted on the task.
    let task = fixture.enqueue("held-run", None, &due).await;
    let held = cuemesh_server::rate_limit_hold_test::apply(&fixture.state, &task)
        .await
        .unwrap();
    assert!(held);
    let persisted = fixture.get_task("held-run").await;
    assert!(persisted.run_after > due);
    let reason = persisted.context.as_ref().unwrap()["rate_limit_hold"]["reason"]
        .as_str()
        .unwrap();
    assert!(
        reason.starts_with("rate_limited_until:"),
        "unexpected reason: {reason}"
    );
    assert_eq!(
        fixture.status_json("held-run").await["context"]["rate_limit_hold"]["reason"],
        reason
    );

    // Holds survive a server restart because they live in the task store.
    let restarted = fixture.restart().await;
    let after_restart = restarted.store.get_task("held-run").await.unwrap().unwrap();
    assert_eq!(after_restart.run_after, persisted.run_after);
    assert_eq!(
        after_restart.context.as_ref().unwrap()["rate_limit_hold"]["reason"],
        reason
    );
    // A newer snapshot showing capacity releases the hold for dispatch.
    fixture.write_feed(feed(now_ms + 1000, 20.0, reset_ms));
    cuemesh_server::rate_limit_hold_test::release_expired(&fixture.state).await;
    let released = fixture.get_task("held-run").await;
    assert_eq!(
        released.context.as_ref().unwrap()["rate_limit_hold"],
        Value::Null
    );
    assert!(
        !cuemesh_server::rate_limit_hold_test::apply(&fixture.state, &released)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn stale_and_opted_out_tasks_are_not_held() {
    let fixture = Fixture::new().await;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let due = now();
    fixture.write_feed(feed(now_ms - 3_600_000, 100.0, now_ms + 120_000));
    let stale = fixture.enqueue("stale-run", None, &due).await;
    assert!(
        !cuemesh_server::rate_limit_hold_test::apply(&fixture.state, &stale)
            .await
            .unwrap()
    );
    assert_eq!(fixture.get_task("stale-run").await.run_after, due);

    fixture.write_feed(feed(now_ms, 100.0, now_ms + 120_000));
    let opted_out = fixture
        .enqueue(
            "interactive-run",
            Some(json!({"ignoreRateLimitHold": true})),
            &due,
        )
        .await;
    assert!(
        !cuemesh_server::rate_limit_hold_test::apply(&fixture.state, &opted_out)
            .await
            .unwrap()
    );
    assert_eq!(fixture.get_task("interactive-run").await.run_after, due);

    // A task that was already dispatched (attempts > 0) is never held.
    let mut dispatched = fixture.get_task("stale-run").await;
    dispatched.attempts = 1;
    fixture.state.store.upsert_task(&dispatched).await.unwrap();
    assert!(
        !cuemesh_server::rate_limit_hold_test::apply(&fixture.state, &dispatched)
            .await
            .unwrap()
    );
}
