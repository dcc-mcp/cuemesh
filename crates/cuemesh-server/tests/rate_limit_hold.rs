//! End-to-end scheduler rate-limit hold coverage through `serve_until`,
//! `claim_next_task`, and the HTTP session/run/task/schedule APIs.

use axum::http::StatusCode;
use chrono::{Duration, Utc};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use cuemesh_server::{serve_until, AppState};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::sync::oneshot;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: rate-limit-hold-e2e
agents:
  - id: exhausted-agent
    type: model-api
    provider: fixture
    model: fixture-exhausted
    entrypoints:
      model:
        base_url: PLACEHOLDER
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
  - id: healthy-agent
    type: model-api
    provider: fixture
    model: fixture-healthy
    entrypoints:
      model:
        base_url: PLACEHOLDER
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
"#;

struct LiveServer {
    state: AppState,
    base: String,
    stop: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl LiveServer {
    async fn shutdown(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.join.await;
    }
}

struct Fixture {
    _temp: TempDir,
    manifest_dir: PathBuf,
    accounts_dir: PathBuf,
    personal_dir: PathBuf,
    db_path: PathBuf,
    calls: Arc<Mutex<HashMap<String, usize>>>,
    client: reqwest::Client,
}

impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("disposable fixture");
        let calls: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        let calls_for_mock = calls.clone();
        let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock provider listener");
        let mock_addr = mock_listener.local_addr().unwrap();
        let mock_router = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let calls = calls_for_mock.clone();
                async move {
                    let model = body["model"].as_str().unwrap_or("unknown").to_owned();
                    *calls.lock().unwrap().entry(model.clone()).or_insert(0) += 1;
                    axum::Json(json!({
                        "model": model,
                        "choices": [{"message": {"role": "assistant", "content": "ok"}}]
                    }))
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_listener, mock_router).await;
        });

        let manifest_dir = temp.path().join("manifests");
        let accounts_dir = temp.path().join("accounts");
        let personal_dir = temp.path().join("personal");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            TEAM_YAML.replace("PLACEHOLDER", &format!("http://{mock_addr}/v1")),
        )
        .unwrap();
        let db_path = temp.path().join("cuemesh.db");
        Self {
            _temp: temp,
            manifest_dir,
            accounts_dir,
            personal_dir,
            db_path,
            calls,
            client: reqwest::Client::new(),
        }
    }

    async fn start_server(&self) -> LiveServer {
        let store = Arc::new(SqliteStore::open(&self.db_path).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&self.manifest_dir).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(self.manifest_dir.clone())
        .with_accounts_directory(self.accounts_dir.clone())
        .with_personal_directory(self.personal_dir.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("service listener");
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let service_state = state.clone();
        let join = tokio::spawn(async move {
            let _ = serve_until(listener, service_state, async move {
                let _ = stopped.await;
            })
            .await;
        });
        LiveServer {
            state,
            base: format!("http://{address}"),
            stop: Some(stop),
            join,
        }
    }

    fn write_feed(&self, value: Value) {
        let tmp = self.manifest_dir.join("rate-limits.json.tmp");
        let dst = self.manifest_dir.join("rate-limits.json");
        fs::write(&tmp, serde_json::to_vec(&value).unwrap()).unwrap();
        if dst.exists() {
            let _ = fs::remove_file(&dst);
        }
        fs::rename(&tmp, &dst).unwrap();
    }

    fn provider_calls(&self, model: &str) -> usize {
        self.calls.lock().unwrap().get(model).copied().unwrap_or(0)
    }

    async fn request(
        &self,
        base: &str,
        method: reqwest::Method,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut req = self.client.request(method, format!("{base}{path}"));
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        if let Some(body) = body {
            req = req.json(&body);
        }
        let resp = req.send().await.expect("HTTP request");
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        let val = resp.json::<Value>().await.unwrap_or(Value::Null);
        (status, val)
    }

    async fn create_session(&self, base: &str, agent_id: &str, token: Option<&str>) -> String {
        let (status, body) = self
            .request(
                base,
                reqwest::Method::POST,
                "/api/v1/sessions",
                token,
                Some(json!({ "agent_id": agent_id })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "create session failed: {body}");
        body["id"].as_str().unwrap().to_owned()
    }

    async fn wait_for_completed(&self, base: &str, run_id: &str, token: Option<&str>) -> Value {
        for _ in 0..160 {
            let (status, run) = self
                .request(
                    base,
                    reqwest::Method::GET,
                    &format!("/api/v1/runs/{run_id}"),
                    token,
                    None,
                )
                .await;
            assert_eq!(status, StatusCode::OK);
            match run["status"].as_str() {
                Some("completed") => return run,
                Some("failed" | "cancelled") => panic!("run {run_id} ended early: {run}"),
                _ => tokio::time::sleep(std::time::Duration::from_millis(25)).await,
            }
        }
        panic!("timed out waiting for run {run_id} to complete");
    }

    async fn wait_for_hold(&self, base: &str, run_id: &str, token: Option<&str>) -> Value {
        for _ in 0..160 {
            let (status, run) = self
                .request(
                    base,
                    reqwest::Method::GET,
                    &format!("/api/v1/runs/{run_id}"),
                    token,
                    None,
                )
                .await;
            assert_eq!(status, StatusCode::OK);
            if run["context"]["rate_limit_hold"]["reason"]
                .as_str()
                .is_some_and(|r| r.starts_with("rate_limited_until:"))
            {
                return run;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for run {run_id} to enter rate-limit hold");
    }
}

fn feed(now_ms: i64, exhausted_percent: f64, resets_at_ms: i64) -> Value {
    json!({
        "updatedAt": now_ms,
        "agents": {
            "exhausted-agent": {
                "updatedAt": now_ms,
                "limits": [{
                    "label": "primary (5h)",
                    "usedPercent": exhausted_percent,
                    "resetsAt": resets_at_ms
                }]
            },
            "healthy-agent": {
                "updatedAt": now_ms,
                "limits": [{
                    "label": "primary (5h)",
                    "usedPercent": 15.0,
                    "resetsAt": resets_at_ms
                }]
            }
        }
    })
}

#[tokio::test]
async fn scheduler_holds_exhausted_runtime_before_claim_and_releases_after_restart_or_recovery() {
    let fixture = Fixture::new().await;
    let now_ms = Utc::now().timestamp_millis();
    let reset_ms = now_ms + 120_000;
    fixture.write_feed(feed(now_ms, 100.0, reset_ms));

    let server = fixture.start_server().await;
    let exhausted_session = fixture
        .create_session(&server.base, "exhausted-agent", None)
        .await;
    let healthy_session = fixture
        .create_session(&server.base, "healthy-agent", None)
        .await;
    let submitted_at = Utc::now();

    let (status, held_created) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{exhausted_session}/runs"),
            None,
            Some(json!({ "content": "queued while exhausted" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let held_id = held_created["id"].as_str().unwrap().to_owned();

    let (status, healthy_created) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{healthy_session}/runs"),
            None,
            Some(json!({ "content": "healthy runtime still dispatches" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let healthy_id = healthy_created["id"].as_str().unwrap().to_owned();

    // Healthy runtime is claimed and completed while exhausted runtime stays queued at 0 attempts.
    let healthy_done = fixture
        .wait_for_completed(&server.base, &healthy_id, None)
        .await;
    assert_eq!(healthy_done["attempts"], 1);
    assert_eq!(fixture.provider_calls("fixture-healthy"), 1);

    let held_run = fixture.wait_for_hold(&server.base, &held_id, None).await;
    assert_eq!(held_run["status"], "queued");
    assert_eq!(held_run["attempts"], 0);
    assert_eq!(fixture.provider_calls("fixture-exhausted"), 0);
    let held_run_after = held_run["run_after"].as_str().unwrap().to_owned();
    let held_dt = chrono::DateTime::parse_from_rfc3339(&held_run_after).unwrap();
    assert!(
        held_dt > submitted_at + Duration::seconds(60),
        "expected deferred run_after, got {held_run_after}"
    );
    let held_reason = held_run["context"]["rate_limit_hold"]["reason"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(held_reason.starts_with("rate_limited_until:"));

    let stored = server
        .state
        .store
        .get_task(&held_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, "queued");
    assert_eq!(stored.attempts, 0);
    assert!(stored.lease_until.is_none());
    assert!(stored.lease_owner.is_none());

    // Restart the server against the same SQLite database; hold metadata and run_after persist.
    server.shutdown().await;
    let restarted = fixture.start_server().await;
    let (status, after_restart) = fixture
        .request(
            &restarted.base,
            reqwest::Method::GET,
            &format!("/api/v1/runs/{held_id}"),
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(after_restart["status"], "queued");
    assert_eq!(after_restart["attempts"], 0);
    assert_eq!(after_restart["run_after"], held_run_after);
    assert_eq!(
        after_restart["context"]["rate_limit_hold"]["reason"],
        held_reason
    );
    assert_eq!(fixture.provider_calls("fixture-exhausted"), 0);

    // Publish a newer snapshot with available capacity; the scheduler releases and completes it.
    fixture.write_feed(feed(Utc::now().timestamp_millis() + 1_000, 20.0, reset_ms));
    let completed = fixture
        .wait_for_completed(&restarted.base, &held_id, None)
        .await;
    assert_eq!(completed["attempts"], 1);
    assert_eq!(completed["context"]["rate_limit_hold"], Value::Null);
    let released_run_after = completed["run_after"].as_str().unwrap();
    assert_ne!(released_run_after, held_run_after);
    assert!(
        chrono::DateTime::parse_from_rfc3339(released_run_after).unwrap() <= Utc::now(),
        "released run_after should be due: {released_run_after}"
    );
    assert_eq!(fixture.provider_calls("fixture-exhausted"), 1);
    restarted.shutdown().await;
}

#[tokio::test]
async fn release_makes_run_after_due_for_claim_and_covers_disabled_setting_and_isolated_accounts() {
    let fixture = Fixture::new().await;
    let now_ms = Utc::now().timestamp_millis();
    let reset_ms = now_ms + 120_000;
    fixture.write_feed(feed(now_ms, 100.0, reset_ms));

    // 1. Direct store release assertion: released task has due run_after and is claimable.
    {
        let store = Arc::new(SqliteStore::open(&fixture.db_path).unwrap());
        store.migrate().await.unwrap();
        let session = cuemesh_core::SessionRecord {
            id: "ses_direct".into(),
            agent_id: "exhausted-agent".into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        };
        store.upsert_session(&session).await.unwrap();
        let at = now();
        let future_until = (Utc::now() + Duration::seconds(120)).to_rfc3339();
        let task = cuemesh_core::TaskRecord {
            id: "run_direct_claim".into(),
            session_id: Some(session.id),
            agent_id: "exhausted-agent".into(),
            kind: "prompt".into(),
            source: "api".into(),
            thread_id: Some("ses_direct".into()),
            worker_id: None,
            execution_dir: None,
            prompt: "claim check".into(),
            options_json: None,
            context: Some(json!({"kind": "other", "app": "test"})),
            status: "queued".into(),
            attempts: 0,
            max_attempts: 1,
            run_after: at.clone(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            notification: None,
            last_error: None,
            created_at: at.clone(),
            updated_at: at.clone(),
            completed_at: None,
        };
        store.enqueue_task(&task, None).await.unwrap();
        assert!(store
            .defer_queued_task(
                &task.id,
                &at,
                &future_until,
                "rate_limit_hold",
                &json!({
                    "reason": format!("rate_limited_until:{future_until}"),
                    "until": future_until,
                    "agentId": "exhausted-agent"
                }),
            )
            .await
            .unwrap());
        assert!(store
            .claim_next_task(
                &now(),
                &(Utc::now() + Duration::seconds(60)).to_rfc3339(),
                "w1"
            )
            .await
            .unwrap()
            .is_none());

        let release_at = now();
        assert!(store
            .release_queued_task_hold(&task.id, &release_at, "rate_limit_hold")
            .await
            .unwrap());
        let released = store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            released.context.as_ref().unwrap()["rate_limit_hold"],
            Value::Null
        );
        assert_eq!(released.context.as_ref().unwrap()["app"], "test");
        assert!(released.run_after <= now());
        let claimed = store
            .claim_next_task(
                &now(),
                &(Utc::now() + Duration::seconds(60)).to_rfc3339(),
                "w1",
            )
            .await
            .unwrap()
            .expect("released task must be due and claimable");
        assert_eq!(claimed.id, task.id);
        assert_eq!(claimed.status, "running");
        assert_eq!(claimed.attempts, 1);
        store.cancel_task(&claimed.id, &now()).await.unwrap();
        let mut settled = store.get_task(&claimed.id).await.unwrap().unwrap();
        settled.status = "cancelled".into();
        settled.completed_at = Some(now());
        settled.updated_at = now();
        store
            .finish_claimed_task(&settled, None, None)
            .await
            .unwrap();
    }

    // 2. Disabling `scheduler_rate_limit_hold.enabled = false` releases an active hold.
    let server = fixture.start_server().await;
    let sid = fixture
        .create_session(&server.base, "exhausted-agent", None)
        .await;
    let (status, created) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{sid}/runs"),
            None,
            Some(json!({ "content": "release when disabled" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = created["id"].as_str().unwrap().to_owned();
    let _ = fixture.wait_for_hold(&server.base, &run_id, None).await;

    let (rev, _) = server
        .state
        .store
        .settings("scheduler_rate_limit_hold")
        .await
        .unwrap();
    server
        .state
        .store
        .replace_settings(
            "scheduler_rate_limit_hold",
            rev,
            json!({ "enabled": false }),
        )
        .await
        .unwrap();
    let completed = fixture
        .wait_for_completed(&server.base, &run_id, None)
        .await;
    assert_eq!(completed["context"]["rate_limit_hold"], Value::Null);

    // Re-enable holding and verify isolated accounts also release holds on quota recovery.
    let (rev, _) = server
        .state
        .store
        .settings("scheduler_rate_limit_hold")
        .await
        .unwrap();
    server
        .state
        .store
        .replace_settings("scheduler_rate_limit_hold", rev, json!({ "enabled": true }))
        .await
        .unwrap();

    let (status, account) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            "/api/v1/accounts",
            None,
            Some(json!({ "id": "tenant-alpha" })),
        )
        .await;
    assert!(
        matches!(status, StatusCode::OK | StatusCode::CREATED),
        "create account failed: {status} {account}"
    );
    let token = account["token"].as_str().unwrap().to_owned();
    let tenant_sid = fixture
        .create_session(&server.base, "exhausted-agent", Some(&token))
        .await;
    let (status, tenant_run) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{tenant_sid}/runs"),
            Some(&token),
            Some(json!({ "content": "isolated account held run" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let tenant_run_id = tenant_run["id"].as_str().unwrap().to_owned();
    let held_tenant = fixture
        .wait_for_hold(&server.base, &tenant_run_id, Some(&token))
        .await;
    assert_eq!(held_tenant["status"], "queued");
    assert_eq!(held_tenant["attempts"], 0);

    fixture.write_feed(feed(Utc::now().timestamp_millis() + 2_000, 10.0, reset_ms));
    let completed_tenant = fixture
        .wait_for_completed(&server.base, &tenant_run_id, Some(&token))
        .await;
    assert_eq!(completed_tenant["attempts"], 1);
    assert_eq!(completed_tenant["context"]["rate_limit_hold"], Value::Null);
    server.shutdown().await;
}

#[tokio::test]
async fn ignore_rate_limit_hold_works_standalone_across_session_runs_tasks_and_schedules() {
    let fixture = Fixture::new().await;
    let now_ms = Utc::now().timestamp_millis();
    let reset_ms = now_ms + 120_000;
    fixture.write_feed(feed(now_ms, 100.0, reset_ms));

    let server = fixture.start_server().await;
    let sid = fixture
        .create_session(&server.base, "exhausted-agent", None)
        .await;

    // 1. Standalone camelCase `ignoreRateLimitHold: true` on POST /api/v1/sessions/{id}/runs.
    let (status, interactive) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{sid}/runs"),
            None,
            Some(json!({
                "content": "interactive camelCase bypass",
                "options": { "ignoreRateLimitHold": true }
            })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "rejected camelCase: {interactive}"
    );
    assert_eq!(interactive["options"]["ignore_rate_limit_hold"], true);
    let interactive_id = interactive["id"].as_str().unwrap().to_owned();
    let done = fixture
        .wait_for_completed(&server.base, &interactive_id, None)
        .await;
    assert_eq!(done["attempts"], 1);

    // 2. POST /api/v1/tasks with options.ignoreRateLimitHold: true.
    let (status, task_created) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            "/api/v1/tasks",
            None,
            Some(json!({
                "agent_id": "exhausted-agent",
                "prompt": "task endpoint bypass",
                "options": { "ignoreRateLimitHold": true }
            })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "task endpoint failed: {task_created}"
    );
    let task_id = task_created["id"].as_str().unwrap().to_owned();
    let task_done = fixture
        .wait_for_completed(&server.base, &task_id, None)
        .await;
    assert_eq!(task_done["attempts"], 1);

    // 3. Personal schedule configured with ignoreRateLimitHold: true.
    let (status, saved_sched) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            "/api/v1/personal/exhausted-agent/schedules",
            None,
            Some(json!({
                "name": "urgent-check",
                "schedule_expr": "0 * * * *",
                "prompt": "scheduled opt-out turn",
                "ignoreRateLimitHold": true
            })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "save schedule failed: {saved_sched}"
    );
    let sched_id = saved_sched["schedules"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, triggered) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/personal/exhausted-agent/schedules/{sched_id}/run"),
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "run schedule failed: {triggered}");
    let sched_run_id = triggered["run_id"].as_str().unwrap().to_owned();
    let sched_done = fixture
        .wait_for_completed(&server.base, &sched_run_id, None)
        .await;
    assert_eq!(sched_done["attempts"], 1);

    // 4. Stale snapshot (1h old) does not hold an ordinary un-opted-out run.
    fixture.write_feed(feed(now_ms - 3_600_000, 100.0, now_ms + 120_000));
    let (status, stale_run) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{sid}/runs"),
            None,
            Some(json!({ "content": "stale feed should not hold" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let stale_id = stale_run["id"].as_str().unwrap().to_owned();
    let stale_done = fixture
        .wait_for_completed(&server.base, &stale_id, None)
        .await;
    assert_eq!(stale_done["attempts"], 1);

    server.shutdown().await;
}

#[tokio::test]
async fn caller_forged_hold_context_is_stripped_future_run_after_preserved_and_cancel_stays_terminal(
) {
    let fixture = Fixture::new().await;
    let now_ms = Utc::now().timestamp_millis();
    let reset_ms = now_ms + 120_000;
    fixture.write_feed(feed(now_ms, 100.0, reset_ms));

    let server = fixture.start_server().await;

    // 1. Caller-supplied `context.rate_limit_hold` on a future scheduled task is stripped
    //    and never causes `release_expired` to pull `run_after` forward to `now`.
    let future_start = (Utc::now() + Duration::hours(1)).to_rfc3339();
    let (status, scheduled_task) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            "/api/v1/tasks",
            None,
            Some(json!({
                "agent_id": "healthy-agent",
                "prompt": "do not run for an hour",
                "run_after": future_start,
                "context": {
                    "kind": "other",
                    "app": "caller",
                    "rate_limit_hold": {
                        "reason": "rate_limited_until:2020-01-01T00:00:00+00:00",
                        "until": "2020-01-01T00:00:00+00:00"
                    }
                }
            })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "create scheduled task: {scheduled_task}"
    );
    let scheduled_id = scheduled_task["id"].as_str().unwrap().to_owned();
    assert!(
        scheduled_task["context"].get("rate_limit_hold").is_none(),
        "caller rate_limit_hold must be stripped at admission: {scheduled_task}"
    );

    // 2. Submit a real held task for `exhausted-agent`, wait for the scheduler hold,
    //    cancel it, then restore capacity and ensure release never resurrects `cancelled`.
    let sid = fixture
        .create_session(&server.base, "exhausted-agent", None)
        .await;
    let (status, held) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/sessions/{sid}/runs"),
            None,
            Some(json!({ "content": "cancel while held" })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let held_id = held["id"].as_str().unwrap().to_owned();
    let _ = fixture.wait_for_hold(&server.base, &held_id, None).await;

    let (status, cancelled) = fixture
        .request(
            &server.base,
            reqwest::Method::POST,
            &format!("/api/v1/runs/{held_id}/cancel"),
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cancelled["status"], "cancelled");

    // Restore capacity and let at least two scheduler ticks run.
    fixture.write_feed(feed(Utc::now().timestamp_millis() + 2_000, 10.0, reset_ms));
    tokio::time::sleep(std::time::Duration::from_millis(650)).await;

    let (_, check_cancelled) = fixture
        .request(
            &server.base,
            reqwest::Method::GET,
            &format!("/api/v1/runs/{held_id}"),
            None,
            None,
        )
        .await;
    assert_eq!(check_cancelled["status"], "cancelled");
    assert_eq!(fixture.provider_calls("fixture-exhausted"), 0);

    let (_, check_scheduled) = fixture
        .request(
            &server.base,
            reqwest::Method::GET,
            &format!("/api/v1/runs/{scheduled_id}"),
            None,
            None,
        )
        .await;
    assert_eq!(check_scheduled["status"], "queued");
    assert_eq!(check_scheduled["attempts"], 0);
    let preserved_dt =
        chrono::DateTime::parse_from_rfc3339(check_scheduled["run_after"].as_str().unwrap())
            .unwrap();
    assert!(
        preserved_dt > Utc::now() + Duration::minutes(50),
        "scheduled run_after was pulled forward: {check_scheduled}"
    );
    assert_eq!(fixture.provider_calls("fixture-healthy"), 0);

    // 3. Direct store guard: even if a task with a future original `run_after` was deferred
    //    and then released, `release_queued_task_hold` preserves its original `run_after` lower bound.
    let at = now();
    let hold_until = (Utc::now() + Duration::hours(2)).to_rfc3339();
    assert!(server
        .state
        .store
        .defer_queued_task(
            &scheduled_id,
            &at,
            &hold_until,
            "rate_limit_hold",
            &json!({
                "reason": format!("rate_limited_until:{hold_until}"),
                "until": hold_until,
                "agentId": "healthy-agent"
            }),
        )
        .await
        .unwrap());
    assert!(server
        .state
        .store
        .release_queued_task_hold(&scheduled_id, &now(), "rate_limit_hold")
        .await
        .unwrap());
    let after_release = server
        .state
        .store
        .get_task(&scheduled_id)
        .await
        .unwrap()
        .unwrap();
    let after_release_dt = chrono::DateTime::parse_from_rfc3339(&after_release.run_after).unwrap();
    assert!(
        after_release_dt > Utc::now() + Duration::minutes(50),
        "original future run_after lower bound must be preserved: {}",
        after_release.run_after
    );

    server.shutdown().await;
}
