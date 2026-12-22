//! Windows disposable-repository proof for task-owned Git worktree reclamation.
//!
//! Covers: clean delivered work removes only the owned checkout; failed,
//! cancelled, dirty, undelivered and designated-report-only worktrees remain
//! recoverable; the report is reclaimed once verified in durable storage;
//! regenerable ignored caches do not block cleanup.

use axum::http::StatusCode;
use cuemesh_core::{Directory, TaskRecord};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use cuemesh_server::artifacts::store::ArtifactStore;
use cuemesh_server::artifacts::types::{ArtifactFileInput, PublishArtifactRequest};
use cuemesh_server::{router, AppState};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: worktree-reclaim-test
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

fn git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git must be available on Windows");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

struct Fixture {
    _temp: TempDir,
    state: AppState,
    checkout: PathBuf,
    worktrees_root: PathBuf,
    artifacts: ArtifactStore,
}

impl Fixture {
    async fn new(name: &str) -> Self {
        let temp = tempfile::tempdir().expect("disposable fixture");
        let checkout = temp.path().join(name);
        fs::create_dir_all(&checkout).unwrap();
        git(&checkout, &["init", "-b", "main"]);
        git(&checkout, &["config", "user.name", "Fixture"]);
        git(
            &checkout,
            &["config", "user.email", "fixture@example.invalid"],
        );
        fs::write(checkout.join("README.md"), "# disposable\n").unwrap();
        fs::create_dir_all(checkout.join(".cuemesh")).unwrap();
        fs::write(
            checkout.join(".cuemesh").join(".gitignore"),
            "task-reports/\n",
        )
        .unwrap();
        git(&checkout, &["add", "."]);
        git(&checkout, &["commit", "-m", "initial"]);

        let worktrees_root = checkout.join(".worktrees");
        fs::create_dir_all(&worktrees_root).unwrap();

        let manifest_dir = temp.path().join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();
        let store = Arc::new(SqliteStore::open(&temp.path().join("cuemesh.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir)
        .with_accounts_directory(temp.path().join("accounts"));
        let artifacts = state.artifact_store().unwrap();
        Self {
            _temp: temp,
            state,
            checkout,
            worktrees_root,
            artifacts,
        }
    }

    fn worktree(&self, task_id: &str) -> PathBuf {
        self.worktrees_root.join(task_id)
    }

    fn add_worktree(&self, task_id: &str, base: &str) -> PathBuf {
        let path = self.worktree(task_id);
        git(
            &self.checkout,
            &[
                "worktree",
                "add",
                "-b",
                &format!("task/{task_id}"),
                path.to_str().unwrap(),
                base,
            ],
        );
        path
    }

    async fn task(&self, id: &str, status: &str) -> TaskRecord {
        let timestamp = now();
        let task = TaskRecord {
            id: id.to_owned(),
            session_id: None,
            agent_id: "fixture-agent".into(),
            kind: "prompt".into(),
            source: "test".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: Some(self.worktree(id).to_string_lossy().into_owned()),
            prompt: "fixture prompt".into(),
            options_json: None,
            context: Some(json!({})),
            status: status.into(),
            attempts: 1,
            max_attempts: 1,
            run_after: timestamp.clone(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            last_error: None,
            created_at: timestamp.clone(),
            updated_at: timestamp.clone(),
            completed_at: matches!(status, "completed" | "failed" | "cancelled")
                .then(|| timestamp.clone()),
        };
        self.state.store.upsert_task(&task).await.unwrap();
        task
    }

    async fn write_report_and_publish(&self, task_id: &str, path: &Path) -> String {
        let bytes = format!("durable report for {task_id}\n");
        fs::write(path, bytes.as_bytes()).unwrap();
        let sha = sha256(bytes.as_bytes());
        let mut files = BTreeMap::new();
        files.insert(
            "index.html".to_owned(),
            Some(ArtifactFileInput::Text { text: bytes }),
        );
        self.artifacts
            .publish(
                PublishArtifactRequest {
                    id: Some(format!("report_{task_id}")),
                    title: Some(format!("Report {task_id}")),
                    job_id: Some(task_id.to_owned()),
                    files,
                    ..Default::default()
                },
                "",
            )
            .unwrap();
        sha
    }

    async fn post_reclaim(&self, task_id: &str) -> (StatusCode, serde_json::Value) {
        let app = router(self.state.clone());
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/runs/{task_id}/worktree-reclaim"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
        (status, value)
    }
}

#[tokio::test]
async fn clean_delivered_worktree_is_removed_without_touching_original_or_user_worktrees() {
    let fixture = Fixture::new("delivered").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-delivered", &base);
    fs::write(owned.join("result.txt"), "delivered\n").unwrap();
    git(&owned, &["add", "result.txt"]);
    git(&owned, &["commit", "-m", "deliver task"]);
    let commit = git(&owned, &["rev-parse", "HEAD"]);
    // Publish the task branch to the original checkout so the delivery is
    // durable outside the owned worktree.
    git(
        &fixture.checkout,
        &[
            "fetch",
            owned.to_str().unwrap(),
            "HEAD:refs/heads/published/run-delivered",
        ],
    );
    let user_worktree = fixture.checkout.parent().unwrap().join("user-worktree");
    git(
        &fixture.checkout,
        &[
            "worktree",
            "add",
            "-b",
            "user-branch",
            user_worktree.to_str().unwrap(),
            &base,
        ],
    );

    fixture.task("run-delivered", "completed").await;
    let settings_key = "task_worktrees".to_owned();
    let (rev, _) = fixture.state.store.settings(&settings_key).await.unwrap();
    fixture
        .state
        .store
        .replace_settings(
            &settings_key,
            rev,
            json!({
                format!("{}", fixture.worktree("run-delivered").to_string_lossy()): {
                    "task_id": "run-delivered",
                    "checkout": fixture.checkout.to_string_lossy(),
                    "worktree": owned.to_string_lossy(),
                    "delivery": {"kind": "commit", "proof": commit}
                }
            }),
        )
        .await
        .unwrap();

    let (status, body) = fixture.post_reclaim("run-delivered").await;
    assert_eq!(status, StatusCode::OK, "reclaim failed: {body}");
    assert_eq!(body["status"], "removed");
    assert!(!owned.exists(), "owned worktree should be gone");
    assert!(
        fixture.checkout.join("README.md").is_file(),
        "original checkout must remain"
    );
    assert!(
        user_worktree.join("README.md").is_file(),
        "user worktree must remain"
    );
    assert_eq!(
        git(
            &fixture.checkout,
            &["branch", "--list", "published/run-delivered"]
        ),
        "published/run-delivered"
    );
}

#[tokio::test]
async fn pending_changes_and_undelivered_tasks_are_preserved() {
    let fixture = Fixture::new("preserved").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let failed = fixture.add_worktree("run-failed", &base);
    fs::write(failed.join("pending.txt"), "recover me\n").unwrap();
    let cancelled = fixture.add_worktree("run-cancelled", &base);
    fs::write(cancelled.join("pending.txt"), "recover me too\n").unwrap();
    let dirty = fixture.add_worktree("run-dirty", &base);
    fs::write(dirty.join("modified.txt"), "uncommitted\n").unwrap();
    let undelivered = fixture.add_worktree("run-undelivered", &base);
    fs::write(undelivered.join("work.txt"), "delivered but unpushed\n").unwrap();
    git(&undelivered, &["add", "work.txt"]);
    git(&undelivered, &["commit", "-m", "task work"]);

    for (id, status) in [
        ("run-failed", "failed"),
        ("run-cancelled", "cancelled"),
        ("run-dirty", "completed"),
        ("run-undelivered", "completed"),
    ] {
        fixture.task(id, status).await;
    }
    let report_sha = fixture
        .write_report_and_publish("run-undelivered", &undelivered.join("report.html"))
        .await;
    let settings_key = "task_worktrees";
    let (rev, _) = fixture.state.store.settings(settings_key).await.unwrap();
    let mut entries = serde_json::Map::new();
    for id in [
        "run-failed",
        "run-cancelled",
        "run-dirty",
        "run-undelivered",
    ] {
        let delivery = if id == "run-undelivered" {
            json!({"kind": "artifact", "proof": report_sha})
        } else {
            json!({"kind": "commit", "proof": base})
        };
        entries.insert(
            fixture.worktree(id).to_string_lossy().into_owned(),
            json!({
                "task_id": id,
                "checkout": fixture.checkout.to_string_lossy(),
                "worktree": fixture.worktree(id).to_string_lossy(),
                "delivery": delivery
            }),
        );
    }
    fixture
        .state
        .store
        .replace_settings(settings_key, rev, json!(entries))
        .await
        .unwrap();

    for id in [
        "run-failed",
        "run-cancelled",
        "run-dirty",
        "run-undelivered",
    ] {
        let (status, body) = fixture.post_reclaim(id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["status"], "deferred",
            "{id} should be preserved: {body}"
        );
        assert!(body["reason"].as_str().is_some_and(|r| !r.is_empty()));
        assert!(
            fixture.worktree(id).join(".cuemesh").is_dir(),
            "{id} must remain recoverable"
        );
    }
    assert_eq!(
        fs::read_to_string(failed.join("pending.txt")).unwrap(),
        "recover me\n"
    );
    assert_eq!(
        fs::read_to_string(cancelled.join("pending.txt")).unwrap(),
        "recover me too\n"
    );
    assert_eq!(
        fs::read_to_string(dirty.join("modified.txt")).unwrap(),
        "uncommitted\n"
    );
    // The ignored caches are regenerable and must not block cleanup.
    assert!(git(&fixture.checkout, &["worktree", "list"]).contains("task/run-dirty"));
}

#[tokio::test]
async fn ignored_designated_report_blocks_reclaim_until_verified_durably() {
    let fixture = Fixture::new("report").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-report", &base);
    fs::write(owned.join("work.txt"), "task output\n").unwrap();
    git(&owned, &["add", "work.txt"]);
    git(&owned, &["commit", "-m", "task work"]);
    fs::write(
        owned.join(".gitignore"),
        "target/\n.cuemesh/task-reports/\n",
    )
    .unwrap();
    git(&owned, &["add", ".gitignore"]);
    git(&owned, &["commit", "-m", "ignore task outputs"]);
    fs::create_dir_all(owned.join(".cuemesh").join("task-reports")).unwrap();
    fs::create_dir_all(owned.join("target")).unwrap();
    fs::write(owned.join("target").join("cache.o"), b"regenerable").unwrap();
    let report_path = owned
        .join(".cuemesh")
        .join("task-reports")
        .join("report.html");
    let sha = fixture
        .write_report_and_publish("run-report", &report_path)
        .await;
    assert!(
        fixture.artifacts.read_blob(&sha).is_ok(),
        "durable blob must exist"
    );

    fixture.task("run-report", "completed").await;
    let settings_key = "task_worktrees";
    let (rev, _) = fixture.state.store.settings(settings_key).await.unwrap();
    let entry = json!({
        "task_id": "run-report",
        "checkout": fixture.checkout.to_string_lossy(),
        "worktree": owned.to_string_lossy(),
        "delivery": {"kind": "artifact", "proof": sha}
    });
    fixture
        .state
        .store
        .replace_settings(settings_key, rev, json!({ owned.to_string_lossy(): entry }))
        .await
        .unwrap();

    // Git considers this worktree clean, but the only copy of the designated
    // report is inside it; durable verification must happen first.
    assert_eq!(git(&owned, &["status", "--porcelain"]), "");
    let (status, body) = fixture.post_reclaim("run-report").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["status"], "removed",
        "verified report should permit reclaim: {body}"
    );
    assert!(!owned.exists());

    // Now check the inverse: an unpublished designated report is retained even
    // though Git reports a clean worktree, and the task shows why.
    let owned2 = fixture.add_worktree("run-report-unverified", &base);
    fs::write(owned2.join("work.txt"), "task output 2\n").unwrap();
    git(&owned2, &["add", "work.txt"]);
    git(&owned2, &["commit", "-m", "task work"]);
    fs::write(owned2.join(".gitignore"), ".cuemesh/task-reports/\n").unwrap();
    git(&owned2, &["add", ".gitignore"]);
    git(&owned2, &["commit", "-m", "ignore task reports"]);
    fs::create_dir_all(owned2.join(".cuemesh").join("task-reports")).unwrap();
    fs::write(
        owned2
            .join(".cuemesh")
            .join("task-reports")
            .join("report.html"),
        "only copy here\n",
    )
    .unwrap();
    fixture.task("run-report-unverified", "completed").await;
    let (rev, _) = fixture.state.store.settings(settings_key).await.unwrap();
    fixture
        .state
        .store
        .replace_settings(
            settings_key,
            rev,
            json!({
                owned2.to_string_lossy(): {
                    "task_id": "run-report-unverified",
                    "checkout": fixture.checkout.to_string_lossy(),
                    "worktree": owned2.to_string_lossy(),
                    "delivery": null
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(git(&owned2, &["status", "--porcelain"]), "");
    let (status, body) = fixture.post_reclaim("run-report-unverified").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred");
    assert!(owned2.join(".cuemesh/task-reports/report.html").is_file());
    assert_eq!(
        fs::read_to_string(owned2.join(".cuemesh/task-reports/report.html")).unwrap(),
        "only copy here\n"
    );
    let task = fixture
        .state
        .store
        .get_task("run-report-unverified")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        task.context.unwrap()["worktree_reclamation"]["outcome"],
        "deferred"
    );
}
