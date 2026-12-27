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
        .with_accounts_directory(temp.path().join("accounts"))
        .with_artifact_directory(temp.path().join("artifacts"));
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
            waiting_reason: None,
            notification: None,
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
        let sha = self.publish_report_bytes(task_id, bytes.as_bytes());
        fs::write(path, bytes).unwrap();
        sha
    }

    fn publish_report_bytes(&self, task_id: &str, bytes: &[u8]) -> String {
        self.publish_report_files(task_id, &[("index.html", bytes)])
    }

    fn publish_report_files(&self, task_id: &str, files_in: &[(&str, &[u8])]) -> String {
        let mut files = BTreeMap::new();
        for (name, bytes) in files_in {
            files.insert(
                (*name).to_owned(),
                Some(ArtifactFileInput::Text {
                    text: String::from_utf8(bytes.to_vec()).unwrap(),
                }),
            );
        }
        let sha = sha256(files_in[0].1);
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
        self.post(&format!("/api/v1/runs/{task_id}/worktree-reclaim"))
            .await
    }

    async fn post(&self, uri: &str) -> (StatusCode, serde_json::Value) {
        let app = router(self.state.clone());
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(uri)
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

    async fn post_json(
        &self,
        uri: &str,
        payload: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let app = router(self.state.clone());
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(payload.to_string()))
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

    async fn register_entry(&self, task_id: &str, worktree: &Path, delivery: serde_json::Value) {
        let (rev, existing) = self.state.store.settings("task_worktrees").await.unwrap();
        let mut entries = existing.as_object().cloned().unwrap_or_default();
        entries.insert(
            worktree.to_string_lossy().into_owned(),
            json!({
                "task_id": task_id,
                "checkout": self.checkout.to_string_lossy(),
                "worktree": worktree.to_string_lossy(),
                "delivery": delivery
            }),
        );
        self.state
            .store
            .replace_settings("task_worktrees", rev, json!(entries))
            .await
            .unwrap();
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

    // Now check the inverse: a valid delivery proof exists, but an unpublished
    // designated report inside the ignored path must still block reclaim.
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
    // Publish a valid delivery proof for this exact task, but keep the ignored
    // report on disk unpublished so inspection must block reclamation.
    let sha2 = fixture.publish_report_bytes("run-report-unverified", b"durable proof\n");
    fixture.task("run-report-unverified", "completed").await;
    fixture
        .register_entry(
            "run-report-unverified",
            &owned2,
            json!({"kind": "artifact", "proof": sha2}),
        )
        .await;
    assert_eq!(git(&owned2, &["status", "--porcelain"]), "");
    let (status, body) = fixture.post_reclaim("run-report-unverified").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(
        body["reason"]
            .as_str()
            .is_some_and(|r| r.contains("report.html") && r.contains("not been verified")),
        "expected unverified designated report reason: {body}"
    );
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

#[tokio::test]
async fn every_designated_report_must_be_verified_not_only_the_first() {
    let fixture = Fixture::new("multi-report").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-multi-report", &base);
    fs::write(owned.join(".gitignore"), ".cuemesh/task-reports/\n").unwrap();
    git(&owned, &["add", ".gitignore"]);
    git(&owned, &["commit", "-m", "ignore reports"]);
    let reports = owned.join(".cuemesh").join("task-reports");
    fs::create_dir_all(&reports).unwrap();
    let verified = "verified a.html\n".as_bytes();
    let unverified = "only copy b.html\n".as_bytes();
    let sha = fixture.publish_report_bytes("run-multi-report", verified);
    fs::write(reports.join("a.html"), verified).unwrap();
    fs::write(reports.join("b.html"), unverified).unwrap();
    fixture.task("run-multi-report", "completed").await;
    fixture
        .register_entry(
            "run-multi-report",
            &owned,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;
    assert_eq!(git(&owned, &["status", "--porcelain"]), "");

    let (status, body) = fixture.post_reclaim("run-multi-report").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(owned.join(".cuemesh/task-reports/b.html").is_file());

    // Once b.html is published to the same task's artifact too, the worktree
    // becomes reclaimable.
    let bytes_b = fs::read(reports.join("b.html")).unwrap();
    fixture.publish_report_files(
        "run-multi-report",
        &[("a.html", verified), ("b.html", &bytes_b)],
    );
    let (status, body) = fixture.post_reclaim("run-multi-report").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "removed", "{body}");
    assert!(!owned.exists());
}

#[tokio::test]
async fn unpublished_local_task_branch_and_uncommitted_head_are_not_delivery() {
    let fixture = Fixture::new("unpublished-branch").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-unpublished", &base);
    fs::write(owned.join("result.txt"), "task output\n").unwrap();
    git(&owned, &["add", "result.txt"]);
    git(&owned, &["commit", "-m", "deliver task"]);
    let commit = git(&owned, &["rev-parse", "HEAD"]);
    // A local task/* branch exists in the shared .git, but it is NOT published.
    assert!(
        git(&fixture.checkout, &["branch", "--contains", &commit]).contains("task/run-unpublished")
    );
    fixture.task("run-unpublished", "completed").await;
    fixture
        .register_entry(
            "run-unpublished",
            &owned,
            json!({"kind": "commit", "proof": commit}),
        )
        .await;

    let (status, body) = fixture.post_reclaim("run-unpublished").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(owned.join("result.txt").is_file());

    // Publishing the branch must still not allow removal if the worktree HEAD
    // has an additional unpushed commit.
    git(
        &fixture.checkout,
        &[
            "fetch",
            owned.to_str().unwrap(),
            "HEAD:refs/heads/published/run-unpublished",
        ],
    );
    fs::write(owned.join("extra.txt"), "uncommitted work\n").unwrap();
    let (status, body) = fixture.post_reclaim("run-unpublished").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(owned.join("extra.txt").is_file());
}

#[tokio::test]
async fn artifact_ownership_requires_exact_job_id() {
    let fixture = Fixture::new("exact-job").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-1", &base);
    fs::write(owned.join(".gitignore"), ".cuemesh/task-reports/\n").unwrap();
    git(&owned, &["add", ".gitignore"]);
    git(&owned, &["commit", "-m", "ignore reports"]);
    let reports = owned.join(".cuemesh").join("task-reports");
    fs::create_dir_all(&reports).unwrap();
    let bytes = "report for run-10\n".as_bytes();
    // An artifact for run-10 must never satisfy run-1 even though "run-1" is a
    // substring of "run-10".
    let sha = fixture.publish_report_bytes("run-10", bytes);
    fs::write(reports.join("report.html"), bytes).unwrap();
    fixture.task("run-1", "completed").await;
    fixture
        .register_entry("run-1", &owned, json!({"kind": "artifact", "proof": sha}))
        .await;

    let (status, body) = fixture.post_reclaim("run-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(owned.join(".cuemesh/task-reports/report.html").is_file());

    let sha_owned = fixture.publish_report_bytes("run-1", bytes);
    let (status, body) = fixture.post_reclaim("run-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "removed", "proof {sha_owned}: {body}");
    assert!(!owned.exists());
}

#[tokio::test]
async fn unreadable_or_missing_gitdir_metadata_fails_closed() {
    let fixture = Fixture::new("fail-closed").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-metadata", &base);
    let sha = fixture.publish_report_bytes("run-metadata", b"verified report\n");
    fixture.task("run-metadata", "completed").await;
    fixture
        .register_entry(
            "run-metadata",
            &owned,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;

    // Remove only the ownership metadata file inside .git/worktrees/<name>/gitdir
    // while the worktree remains a valid Git worktree; fail-closed must defer.
    let admin = fixture
        .checkout
        .join(".git")
        .join("worktrees")
        .join("run-metadata");
    let gitdir = admin.join("gitdir");
    assert!(gitdir.is_file());
    fs::remove_file(&gitdir).unwrap();

    let (status, body) = fixture.post_reclaim("run-metadata").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(
        owned.is_dir(),
        "worktree must not be deleted on missing metadata"
    );
}

#[tokio::test]
async fn pure_deferral_scan_is_persisted_and_registration_endpoint_validates_input() {
    let fixture = Fixture::new("deferral-persist").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-deferred", &base);
    fs::write(owned.join("work.txt"), "uncommitted\n").unwrap();
    fixture.task("run-deferred", "completed").await;

    let (status, body) = fixture
        .post_json(
            "/api/v1/runs/run-deferred/worktree",
            json!({
                "checkout": fixture.checkout.to_string_lossy(),
                "worktree": owned.to_string_lossy(),
                "delivery_kind": "commit",
                "delivery_proof": base
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "registration failed: {body}");
    assert_eq!(body["status"], "registered");
    assert_eq!(body["task_id"], "run-deferred");

    // Reject relative checkout and missing delivery proof.
    let (status, _) = fixture
        .post_json(
            "/api/v1/runs/run-deferred/worktree",
            json!({"checkout": "relative", "worktree": owned.to_string_lossy()}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = fixture
        .post_json(
            "/api/v1/runs/run-deferred/worktree",
            json!({
                "checkout": fixture.checkout.to_string_lossy(),
                "worktree": owned.to_string_lossy(),
                "delivery_kind": "commit"
            }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = fixture.post_reclaim("run-deferred").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    let (_, statuses) = fixture
        .state
        .store
        .settings("task_worktree_reclamation")
        .await
        .unwrap();
    assert_eq!(statuses["run-deferred"]["status"], "deferred");
    assert!(statuses["run-deferred"]["reason"].as_str().is_some());
}

#[tokio::test]
async fn clean_extra_unpushed_commit_is_not_delivery_even_with_published_proof() {
    let fixture = Fixture::new("unpushed-head").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-unpushed-head", &base);
    fs::write(owned.join("result.txt"), "task output\n").unwrap();
    git(&owned, &["add", "result.txt"]);
    git(&owned, &["commit", "-m", "deliver task"]);
    let proof = git(&owned, &["rev-parse", "HEAD"]);
    git(
        &fixture.checkout,
        &[
            "fetch",
            owned.to_str().unwrap(),
            "HEAD:refs/heads/published/run-unpushed-head",
        ],
    );
    // Add a second, clean commit that was never pushed anywhere.
    fs::write(owned.join("extra.txt"), "unpushed committed work\n").unwrap();
    git(&owned, &["add", "extra.txt"]);
    git(&owned, &["commit", "-m", "unpushed extra"]);
    assert_eq!(git(&owned, &["status", "--porcelain"]), "");
    assert_ne!(git(&owned, &["rev-parse", "HEAD"]), proof);
    fixture.task("run-unpushed-head", "completed").await;
    fixture
        .register_entry(
            "run-unpushed-head",
            &owned,
            json!({"kind": "commit", "proof": proof}),
        )
        .await;

    let (status, body) = fixture.post_reclaim("run-unpushed-head").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(
        body["reason"]
            .as_str()
            .is_some_and(|r| r.contains("published")),
        "HEAD check must reject unpushed commit even when worktree is clean: {body}"
    );
    assert!(owned.join("extra.txt").is_file());
}

#[tokio::test]
async fn moved_worktree_uses_actual_admin_metadata() {
    let fixture = Fixture::new("moved-worktree").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-moved", &base);
    let sha = fixture.publish_report_bytes("run-moved", b"moved report\n");
    let reports = owned.join(".cuemesh").join("task-reports");
    fs::create_dir_all(&reports).unwrap();
    fs::write(reports.join("report.html"), b"moved report\n").unwrap();
    // Move the worktree: basename differs from the admin metadata entry name.
    let moved = fixture.worktrees_root.join("run-moved-relocated");
    git(
        &fixture.checkout,
        &[
            "worktree",
            "move",
            owned.to_str().unwrap(),
            moved.to_str().unwrap(),
        ],
    );
    fixture.task("run-moved", "completed").await;
    fixture
        .register_entry(
            "run-moved",
            &moved,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;

    let (status, body) = fixture.post_reclaim("run-moved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "removed", "{body}");
    assert!(!moved.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_in_designated_reports_defers_without_recursing() {
    use std::os::unix::fs::symlink;
    let fixture = Fixture::new("symlink-report").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-symlink", &base);
    fs::write(owned.join(".gitignore"), ".cuemesh/task-reports/\n").unwrap();
    git(&owned, &["add", ".gitignore"]);
    git(&owned, &["commit", "-m", "ignore reports"]);
    let reports = owned.join(".cuemesh").join("task-reports");
    fs::create_dir_all(&reports).unwrap();
    symlink(&owned, reports.join("loop")).unwrap();
    let sha = fixture.publish_report_bytes("run-symlink", b"verified report\n");
    fixture.task("run-symlink", "completed").await;
    fixture
        .register_entry(
            "run-symlink",
            &owned,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;

    let (status, body) = fixture.post_reclaim("run-symlink").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");
    assert!(body["reason"]
        .as_str()
        .is_some_and(|r| r.contains("symbolic link")));
    assert!(owned.is_dir());
}

#[tokio::test]
async fn artifact_store_inside_worktree_is_rejected() {
    let fixture = Fixture::new("store-inside").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-store", &base);
    let reports = owned.join(".cuemesh").join("task-reports");
    fs::create_dir_all(&reports).unwrap();
    // Point the store at a path inside the ignored worktree directory.
    let store = ArtifactStore::open(owned.join("target").join("artifacts")).unwrap();
    let mut files = BTreeMap::new();
    files.insert(
        "index.html".to_owned(),
        Some(ArtifactFileInput::Text {
            text: "report\n".to_owned(),
        }),
    );
    store
        .publish(
            PublishArtifactRequest {
                id: Some("report_run-store".to_owned()),
                title: Some("Report".to_owned()),
                job_id: Some("run-store".to_owned()),
                files,
                ..Default::default()
            },
            "",
        )
        .unwrap();
    let bytes = b"report\n";
    let sha = sha256(bytes);
    fs::write(reports.join("report.html"), bytes).unwrap();
    fixture.task("run-store", "completed").await;
    fixture
        .register_entry(
            "run-store",
            &owned,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;

    // Point the configured artifact root into the ignored worktree path via
    // state-scoped override so concurrent tests never observe process-wide env mutations.
    let inside_store = owned.join("target").join("artifacts");
    let inside_state = AppState::new(
        Directory::new(ManifestSet::load(&fixture._temp.path().join("manifests")).unwrap()),
        fixture.state.store.clone(),
        "local",
        "127.0.0.1:0",
        None,
    )
    .unwrap()
    .with_manifest_directory(fixture._temp.path().join("manifests"))
    .with_accounts_directory(fixture._temp.path().join("accounts"))
    .with_artifact_directory(inside_store);
    let response = router(inside_state)
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/v1/runs/run-store/worktree-reclaim")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["status"], "deferred", "{body}");
    assert_eq!(
        body["reason"], "durable artifact store is unavailable or inside the worktree",
        "expected containment rejection: {body}"
    );
    assert!(owned.join("target/artifacts/artifacts.sqlite3").is_file());
}

#[tokio::test]
async fn registration_requires_instance_owner_authorization() {
    let fixture = Fixture::new("owner-auth").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-auth", &base);
    fixture.task("run-auth", "completed").await;
    let app = router(fixture.state.clone());

    // No owner credential: must be rejected before any host path is registered.
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/v1/runs/run-auth/worktree")
                .header("x-cuemesh-token", "invalid-token")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({
                        "checkout": fixture.checkout.to_string_lossy(),
                        "worktree": owned.to_string_lossy(),
                        "delivery_kind": "commit",
                        "delivery_proof": base
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let (_, ownership) = fixture
        .state
        .store
        .settings("task_worktrees")
        .await
        .unwrap();
    assert!(ownership.as_object().is_none_or(|m| m.is_empty()));
}

#[tokio::test]
async fn deferred_running_task_is_reevaluated_after_completion() {
    let fixture = Fixture::new("transient-deferral").await;
    let base = git(&fixture.checkout, &["rev-parse", "HEAD"]);
    let owned = fixture.add_worktree("run-transient", &base);
    fixture.task("run-transient", "running").await;
    let sha = fixture.publish_report_bytes("run-transient", b"transient report\n");
    fixture
        .register_entry(
            "run-transient",
            &owned,
            json!({"kind": "artifact", "proof": sha}),
        )
        .await;

    let (status, body) = fixture.post_reclaim("run-transient").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred", "{body}");

    // A repeat scan on the unchanged deferral must not rewrite status or task context.
    let (_, before) = fixture
        .state
        .store
        .settings("task_worktree_reclamation")
        .await
        .unwrap();
    let (status, body) = fixture.post_reclaim("run-transient").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "deferred");
    let (_, after) = fixture
        .state
        .store
        .settings("task_worktree_reclamation")
        .await
        .unwrap();
    assert_eq!(before, after);

    // Once the runtime stops, the same task is reclaimed automatically.
    fixture.task("run-transient", "completed").await;
    let (status, body) = fixture.post_reclaim("run-transient").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "removed", "{body}");
    assert!(!owned.exists());
}

#[tokio::test]
async fn patch_task_context_preserves_concurrent_task_fields() {
    let fixture = Fixture::new("atomic-context").await;
    let mut task = fixture.task("run-atomic", "completed").await;
    task.status = "running".into();
    task.last_error = Some("concurrent update".into());
    fixture.state.store.upsert_task(&task).await.unwrap();
    fixture
        .state
        .store
        .patch_task_context(
            "run-atomic",
            "worktree_reclamation",
            &json!({"outcome": "deferred", "reason": "test"}),
        )
        .await
        .unwrap();
    let current = fixture
        .state
        .store
        .get_task("run-atomic")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status, "running");
    assert_eq!(current.last_error.as_deref(), Some("concurrent update"));
    assert_eq!(
        current.context.unwrap()["worktree_reclamation"]["outcome"],
        "deferred"
    );
}
