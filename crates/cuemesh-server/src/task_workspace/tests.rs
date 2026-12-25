//! Regression coverage for task-scoped Git worktrees on local ACP runtimes.
use super::*;
use crate::{
    conversations, now, router, task_workspace, timestamp_after_seconds, AppState, TaskRecord,
};
use axum::body::Body;
use axum::http::Request;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tower::ServiceExt;

struct Fixture {
    _dir: tempfile::TempDir,
    state: AppState,
    app: axum::Router,
    repo: PathBuf,
    cwd_log: PathBuf,
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

impl Fixture {
    async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let peer = dir.path().join("workspace_peer.cjs");
        fs::write(&peer, include_str!("workspace_peer.cjs")).unwrap();
        let repo = dir.path().join("repo");
        fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        git(&repo, &["config", "user.email", "fixture@example.invalid"]);
        git(&repo, &["config", "user.name", "Fixture"]);
        fs::write(repo.join("README.md"), "initial\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-q", "-m", "initial"]);

        let cwd_log = dir.path().join("peer-cwd.txt");
        let manifests = dir.path().join("manifests");
        fs::create_dir_all(&manifests).unwrap();
        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: workspace-test
agents:
  - id: acp
    type: generic
    entrypoints:
      acp:
        command: ["node", {peer}]
        cwd: {cwd}
        env:
          CUEMESH_TEST_CWD_LOG: {cwd_log}
    capabilities:
      sessions: supported
      acp: supported
"#,
            peer = json!(peer),
            cwd = json!(repo),
            cwd_log = json!(cwd_log)
        );
        fs::write(manifests.join("team.cuemesh.yaml"), manifest).unwrap();
        let set = ManifestSet::load(&manifests).unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_personal_directory(dir.path().join("personal"))
            .with_manifest_directory(manifests)
            .with_accounts_directory(dir.path().join("accounts"))
            .with_runtimes_directory(dir.path().join("runtimes"))
            .with_local_runtime_defaults(dir.path().join("workspace"));
        let app = router(state.clone());
        Self {
            _dir: dir,
            state,
            app,
            repo,
            cwd_log,
        }
    }

    fn entrypoint(&self) -> cuemesh_manifest::Entrypoint {
        self.state.directory.agent("acp").unwrap().entrypoints["acp"].clone()
    }

    async fn api(&self, path: &str, body: Value) -> Value {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/api/v1/{path}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = self.app.clone().oneshot(req).await.unwrap();

        let status = response.status();
        let data = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let result: Value =
            serde_json::from_slice(&data).unwrap_or_else(|_| json!(String::from_utf8_lossy(&data)));
        assert!(status.is_success(), "{path} {status} {result}");
        result
    }

    fn task(&self, id: &str, class: &str) -> TaskRecord {
        TaskRecord {
            id: id.into(),
            session_id: Some(format!("session_{id}")),
            agent_id: "acp".into(),
            kind: "prompt".into(),
            source: "api".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: Some(self.repo.to_string_lossy().into_owned()),
            prompt: "check this repository".into(),
            options_json: None,
            context: Some(json!({"task_class": class})),
            status: "running".into(),
            attempts: 1,
            max_attempts: 3,
            run_after: now(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 1,
            waiting_reason: None,
            last_error: None,
            created_at: now(),
            updated_at: now(),
            completed_at: None,
        }
    }

    async fn mode(&self, task_id: &str) -> Value {
        let (_, stored) = self
            .state
            .store
            .settings(&format!("task_workspace:{task_id}"))
            .await
            .unwrap();
        stored["workspace_mode"].clone()
    }
}

fn assert_clean(repo: &Path) {
    assert_eq!(git(repo, &["status", "--porcelain"]), "");
}

#[tokio::test]
async fn parallel_tasks_receive_distinct_worktrees_and_leave_checkout_clean() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let first = f.task("run_parallel_1", "repository_write");
    let second = f.task("run_parallel_2", "repository_write");
    let a = task_workspace::prepare(&f.state, &first, &entry)
        .await
        .unwrap()
        .expect("first worktree");
    let b = task_workspace::prepare(&f.state, &second, &entry)
        .await
        .unwrap()
        .expect("second worktree");
    assert_ne!(a, b);
    assert_ne!(a, f.repo);
    assert_ne!(b, f.repo);
    let base = git(&f.repo, &["rev-parse", "HEAD"]);
    assert_eq!(git(&a, &["rev-parse", "HEAD"]), base);
    assert_eq!(git(&b, &["rev-parse", "HEAD"]), base);

    fs::write(a.join("first.txt"), "first\n").unwrap();
    fs::write(b.join("second.txt"), "second\n").unwrap();
    assert!(!b.join("first.txt").exists());
    assert!(!a.join("second.txt").exists());
    assert!(!f.repo.join("first.txt").exists());
    assert!(!f.repo.join("second.txt").exists());
    assert_clean(&f.repo);
    assert_eq!(f.mode("run_parallel_1").await["mode"], json!(MODE_WORKTREE));
    assert_eq!(f.mode("run_parallel_2").await["mode"], json!(MODE_WORKTREE));
}

#[tokio::test]
async fn retry_reuses_existing_worktree_and_pinned_base() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let task = f.task("run_retry", "repository_write");
    let first = task_workspace::prepare(&f.state, &task, &entry)
        .await
        .unwrap()
        .unwrap();
    fs::write(first.join("pending.txt"), "in progress\n").unwrap();
    let pinned_base = git(&f.repo, &["rev-parse", "HEAD"]);
    fs::write(f.repo.join("README.md"), "updated\n").unwrap();
    git(&f.repo, &["add", "."]);
    git(&f.repo, &["commit", "-q", "-m", "advance"]);

    let second = task_workspace::prepare(&f.state, &task, &entry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, second);
    assert!(second.join("pending.txt").exists());
    assert_eq!(git(&second, &["rev-parse", "HEAD"]), pinned_base);
    assert_eq!(f.mode("run_retry").await["base_commit"], json!(pinned_base));
}

#[tokio::test]
async fn unsupported_runtime_blocks_writes_and_allows_read_fallback() {
    let f = Fixture::open().await;
    let mut entry = f.entrypoint();
    entry.command = None;
    entry.endpoint = Some("http://127.0.0.1:1".into());
    let write = f.task("run_blocked", "repository_write");
    let error = task_workspace::prepare(&f.state, &write, &entry)
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Unavailable(_)));
    assert_clean(&f.repo);
    assert_eq!(f.mode("run_blocked").await["mode"], json!(MODE_BLOCKED));
    assert!(f.mode("run_blocked").await["fallback_reason"].is_string());

    let read = f.task("run_read", "repository_read");
    let path = task_workspace::prepare(&f.state, &read, &entry)
        .await
        .unwrap();
    assert_eq!(path, None);
    assert_eq!(f.mode("run_read").await["mode"], json!(MODE_FALLBACK));
    assert!(f.mode("run_read").await["fallback_reason"].is_string());
}

#[tokio::test]
async fn failed_preparation_blocks_writes_and_preserves_checkout() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let target =
        task_workspace::worktree_path(&f.state, &f.task("run_failed", "repository_write"), &f.repo);
    fs::create_dir_all(&target).unwrap();
    fs::write(target.join("occupant.txt"), "keep\n").unwrap();
    let write = f.task("run_failed", "repository_write");
    let error = task_workspace::prepare(&f.state, &write, &entry)
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Unavailable(_)));
    assert_eq!(f.mode("run_failed").await["mode"], json!(MODE_BLOCKED));
    assert!(target.join("occupant.txt").exists());
    assert_clean(&f.repo);
}

#[tokio::test]
async fn acp_process_uses_the_task_worktree_as_its_working_directory() {
    let f = Fixture::open().await;
    let created = f
        .api(
            "tasks",
            json!({
                "agent_id": "acp",
                "prompt": "inspect the worktree",
                "context": {"kind": "other", "app": "cuemesh", "task_class": "repository_write"}
            }),
        )
        .await;
    let claimed = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, created["id"]);
    conversations::execute_task(&f.state, claimed.clone()).await;
    let finished = f.state.store.get_task(&claimed.id).await.unwrap().unwrap();
    assert_eq!(
        finished.status,
        "completed",
        "{}",
        finished.last_error.unwrap_or_default()
    );
    let mode = f.mode(&claimed.id).await;
    assert_eq!(mode["mode"], json!(MODE_WORKTREE));
    let cwd = PathBuf::from(mode["path"].as_str().unwrap());
    assert!(cwd.is_dir());
    assert!(
        f.cwd_log.exists(),
        "ACP peer did not record its session cwd"
    );
    assert_eq!(
        fs::read_to_string(&f.cwd_log).unwrap().trim(),
        cwd.to_string_lossy()
    );
    assert_clean(&f.repo);
    let events = f
        .state
        .store
        .event_page(claimed.session_id.as_deref().unwrap(), Some(&claimed.id), 0)
        .await
        .unwrap();
    assert!(events
        .iter()
        .any(|ev| ev.event_type == "task.workspace.resolved"
            && ev.data["mode"] == json!(MODE_WORKTREE)));
}

#[tokio::test]
async fn default_task_class_is_repository_write_and_never_falls_back_to_checkout() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let mut task = f.task("run_default", "repository_write");
    task.context = Some(json!({"kind": "other", "app": "cuemesh"}));
    let path = task_workspace::prepare(&f.state, &task, &entry)
        .await
        .unwrap()
        .expect("default repository task gets a worktree");
    assert_ne!(path, f.repo);
    assert_eq!(
        f.mode("run_default").await["class"],
        json!("repository_write")
    );

    let mut blocked = f.task("run_default_blocked", "repository_write");
    blocked.context = Some(json!({"kind": "other", "app": "cuemesh"}));
    let mut unsupported = f.entrypoint();
    unsupported.command = None;
    unsupported.endpoint = Some("http://127.0.0.1:1".into());
    let error = task_workspace::prepare(&f.state, &blocked, &unsupported)
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Unavailable(_)));
    assert_eq!(
        f.mode("run_default_blocked").await["mode"],
        json!(MODE_BLOCKED)
    );
    assert_clean(&f.repo);
}

#[tokio::test]
async fn non_repository_tasks_keep_default_routing() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let task = f.task("run_other", "other");
    let path = task_workspace::prepare(&f.state, &task, &entry)
        .await
        .unwrap();
    assert_eq!(path, None);
    assert_eq!(f.mode("run_other").await["mode"], json!(MODE_DEFAULT));

    let mut dcc = f.task("run_dcc", "repository_write");
    dcc.context = Some(json!({"kind": "dcc", "app": "maya"}));
    let dcc_path = task_workspace::prepare(&f.state, &dcc, &entry)
        .await
        .unwrap();
    assert_eq!(dcc_path, None);
    assert_eq!(f.mode("run_dcc").await["mode"], json!(MODE_DEFAULT));

    let mut non_repo = f.task("run_no_repo", "repository_write");
    non_repo.execution_dir = Some(f._dir.path().to_string_lossy().into_owned());
    non_repo.context = Some(json!({"kind": "other"}));
    let mut non_repo_entry = entry.clone();
    non_repo_entry.extra.insert(
        "cwd".into(),
        json!(f._dir.path().to_string_lossy().as_ref()),
    );
    let non_repo_path = task_workspace::prepare(&f.state, &non_repo, &non_repo_entry)
        .await
        .unwrap();
    assert_eq!(non_repo_path, None);
    assert_eq!(f.mode("run_no_repo").await["mode"], json!(MODE_DEFAULT));
}

#[tokio::test]
async fn delivery_receipt_is_published_and_worktree_reclaimed_after_completion() {
    let f = Fixture::open().await;
    let created = f
        .api(
            "tasks",
            json!({
                "agent_id": "acp",
                "prompt": "deliver the task",
                "context": {"kind": "other", "app": "cuemesh", "task_class": "repository_write"},
                "max_attempts": 1
            }),
        )
        .await;
    let claimed = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, created["id"]);
    conversations::execute_task(&f.state, claimed.clone()).await;
    let finished = f.state.store.get_task(&claimed.id).await.unwrap().unwrap();
    assert_eq!(finished.status, "completed");
    let mode = f.mode(&claimed.id).await;
    let cwd = PathBuf::from(mode["cwd"].as_str().unwrap());
    assert!(cwd.is_dir());
    let (_, registry) = f.state.store.settings("task_worktrees").await.unwrap();
    let entry = registry
        .as_object()
        .and_then(|map| map.values().find(|v| v["task_id"] == json!(claimed.id)))
        .expect("owned worktree registered");
    assert_eq!(entry["delivery"]["kind"], json!("artifact"));
    let proof = entry["delivery"]["proof"].as_str().unwrap();
    let store = f.state.artifact_store().unwrap();
    assert!(store.job_owns_blob(&claimed.id, proof).unwrap());
    let decision = crate::worktree_reclaim::retry_task(&f.state, &claimed.id)
        .await
        .unwrap();
    assert_eq!(decision, crate::worktree_reclaim::ReclaimDecision::Removed);
    assert!(!cwd.exists());
    assert_clean(&f.repo);
}

#[tokio::test]
async fn dirty_worktree_is_preserved_by_scheduler_reclaim_sweep() {
    let f = Fixture::open().await;
    let created = f
        .api(
            "tasks",
            json!({
                "agent_id": "acp",
                "prompt": "dirty delivery",
                "context": {"kind": "other", "app": "cuemesh"},
                "max_attempts": 1
            }),
        )
        .await;
    let claimed = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, created["id"]);
    conversations::execute_task(&f.state, claimed.clone()).await;
    let mode = f.mode(&claimed.id).await;
    let cwd = PathBuf::from(mode["cwd"].as_str().unwrap());
    fs::write(cwd.join("uncommitted.txt"), "keep\n").unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let scheduler = crate::scheduler::start(&f.state, stop_rx);
    for _ in 0..20 {
        let (_, statuses) = f
            .state
            .store
            .settings("task_worktree_reclamation")
            .await
            .unwrap();
        if statuses[claimed.id.as_str()]["status"] == json!("deferred") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let _ = stop_tx.send(true);
    scheduler.shutdown().await;
    assert!(cwd.exists());
    assert!(cwd.join("uncommitted.txt").exists());
    let (_, statuses) = f
        .state
        .store
        .settings("task_worktree_reclamation")
        .await
        .unwrap();
    assert_eq!(statuses[claimed.id.as_str()]["status"], json!("deferred"));
    assert_clean(&f.repo);
}

#[tokio::test]
async fn isolated_account_reclaim_sweep_is_bounded_and_preserves_dirty_work() {
    let f = Fixture::open().await;
    f.state
        .accounts
        .create_account("acct_probe", None, Default::default(), false)
        .unwrap();
    let scoped = f.state.for_account_id("acct_probe").await.unwrap();
    fs::create_dir_all(task_workspace::worktree_root(&scoped)).unwrap();
    let entry = f.entrypoint();
    let mut task = f.task("acct_dirty", "repository_write");
    task.id = "acct_dirty".into();
    task.session_id = None;
    scoped.store.upsert_task(&task).await.unwrap();
    let cwd = task_workspace::prepare(&scoped, &task, &entry)
        .await
        .unwrap()
        .unwrap();
    crate::worktree_reclaim::record_ownership(&scoped, &task.id, &f.repo, &cwd, None)
        .await
        .unwrap();
    fs::write(cwd.join("uncommitted.txt"), "keep\n").unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let scheduler = crate::scheduler::start(&scoped, stop_rx);
    for _ in 0..20 {
        let (_, statuses) = scoped
            .store
            .settings("task_worktree_reclamation")
            .await
            .unwrap();
        if statuses[task.id.as_str()]["status"] == json!("deferred") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let _ = stop_tx.send(true);
    scheduler.shutdown().await;
    assert!(cwd.exists(), "dirty isolated worktree must be preserved");
    let (_, statuses) = scoped
        .store
        .settings("task_worktree_reclamation")
        .await
        .unwrap();
    assert_eq!(statuses[task.id.as_str()]["status"], json!("deferred"));
    assert_clean(&f.repo);
}

#[tokio::test]
async fn unpushed_local_commit_is_not_marked_delivered_by_artifact_receipt() {
    let f = Fixture::open().await;
    let entry = f.entrypoint();
    let mut task = f.task("run_unpushed", "repository_write");
    task.session_id = None;
    f.state.store.upsert_task(&task).await.unwrap();
    let cwd = task_workspace::prepare(&f.state, &task, &entry)
        .await
        .unwrap()
        .expect("worktree created");
    fs::write(cwd.join("local.txt"), "unpushed\n").unwrap();
    git(&cwd, &["add", "."]);
    git(&cwd, &["commit", "-q", "-m", "local work"]);

    task_workspace::publish_delivery(&f.state, &task, None).await;
    let (_, registry) = f.state.store.settings("task_worktrees").await.unwrap();
    let owned = registry
        .as_object()
        .and_then(|map| map.values().find(|v| v["task_id"] == json!(task.id)))
        .expect("owned worktree registered");
    assert!(owned["delivery"].is_null());
    assert_clean(&f.repo);
}

#[tokio::test]
async fn parallel_api_runs_deliver_distinct_proofs_and_expose_workspace_status() {
    let dir = tempfile::tempdir().unwrap();
    let peer = dir.path().join("delivery_peer.cjs");
    fs::write(&peer, include_str!("delivery_peer.cjs")).unwrap();
    let repo = dir.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.email", "fixture@example.invalid"]);
    git(&repo, &["config", "user.name", "Fixture"]);
    fs::write(repo.join("README.md"), "initial\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "initial"]);

    let manifests = dir.path().join("manifests");
    fs::create_dir_all(&manifests).unwrap();
    fs::write(
        manifests.join("team.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: workspace-delivery-test
agents:
  - id: acp
    type: generic
    entrypoints:
      acp:
        command: ["node", {peer}]
        cwd: {cwd}
        env:
          CUEMESH_TEST_DELIVERY_NAME: "delivery.txt"
    capabilities:
      sessions: supported
      acp: supported
"#,
            peer = json!(peer),
            cwd = json!(repo)
        ),
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifests).unwrap()),
        store,
        "local",
        "127.0.0.1:0",
        None,
    )
    .unwrap()
    .with_personal_directory(dir.path().join("personal"))
    .with_manifest_directory(manifests)
    .with_accounts_directory(dir.path().join("accounts"))
    .with_runtimes_directory(dir.path().join("runtimes"))
    .with_local_runtime_defaults(dir.path().join("workspace"));
    let app = router(state.clone());

    let post_task = |prompt: &str| {
        let app = app.clone();
        let body = json!({
            "agent_id": "acp",
            "prompt": prompt,
            "context": {"kind": "other", "app": "cuemesh"},
            "max_attempts": 1
        });
        async move {
            let response = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/tasks")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::ACCEPTED);
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        }
    };
    post_task("first deliverable").await;
    post_task("second deliverable").await;

    let mut tasks = Vec::new();
    while tasks.len() < 2 {
        tasks.push(
            state
                .store
                .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let handles: Vec<_> = tasks
        .iter()
        .cloned()
        .map(|task| {
            let state = state.clone();
            tokio::spawn(async move { conversations::execute_task(&state, task).await })
        })
        .collect();
    for handle in handles {
        handle.await.unwrap();
    }

    let mut cwds = Vec::new();
    let mut proofs = Vec::new();
    for task in &tasks {
        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status,
            "completed",
            "{}",
            finished.last_error.unwrap_or_default()
        );
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/runs/{}", task.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let run: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(run["workspace"]["mode"], json!(MODE_WORKTREE), "{run}");
        let cwd = PathBuf::from(run["workspace"]["cwd"].as_str().unwrap());
        assert_ne!(cwd, repo);
        let proof = fs::read_to_string(cwd.join("delivery.txt")).unwrap();
        assert!(proof.contains(&task.prompt), "{proof}");
        let (_, registry) = state.store.settings("task_worktrees").await.unwrap();
        let entry = registry
            .as_object()
            .and_then(|map| map.values().find(|v| v["task_id"] == json!(task.id)))
            .expect("owned worktree registered");
        let sha = entry["delivery"]["proof"].as_str().unwrap();
        let blob = state.artifact_store().unwrap().read_blob(sha).unwrap();
        let receipt = String::from_utf8(blob).unwrap();
        assert!(receipt.contains(&task.id), "{receipt}");
        cwds.push(cwd);
        proofs.push(proof);
    }
    assert_ne!(cwds[0], cwds[1]);
    assert_ne!(proofs[0], proofs[1]);
    assert_clean(&repo);
}
