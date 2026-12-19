use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Request,
    Router,
};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

async fn fixture() -> AppState {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: usage-test }
agents:
  - id: helper
    type: generic
    entrypoints:
      acp:
        command: [fixture-agent]
    capabilities:
      acp: supported
"#,
    )
    .unwrap();
    let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap()
}

async fn call(app: &Router, path: &str, report: Option<Value>) -> (StatusCode, Value) {
    let mut request = Request::builder().uri(path);
    let payload = if let Some(report) = report {
        request = request
            .method("POST")
            .header("content-type", "application/json")
            .header("Idempotency-Key", "report-1");
        Body::from(report.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(request.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({"status":status.as_u16()})),
    )
}

#[tokio::test]
async fn external_reports_idempotent_across_aliases_and_reject_gateway_duplicates() {
    let app = crate::router(fixture().await);
    let event = json!({"agent_id":"helper","provider":"demo","model":"demo","input_tokens":6,"cost_micros":0});
    let mut requests = vec![];
    for index in 0..16 {
        let app = app.clone();
        let body = event.clone();
        requests.push(tokio::spawn(async move {
            call(
                &app,
                if index % 2 == 0 {
                    "/api/v1/usage"
                } else {
                    "/api/v1/billing/usage"
                },
                Some(body),
            )
            .await
        }));
    }
    let mut created = 0;
    let mut first = None;
    for task in requests {
        let (status, body) = task.await.unwrap();
        assert!(status.is_success(), "{status} {body}");
        created += usize::from(status == StatusCode::CREATED);
        assert_eq!(first.get_or_insert(body.clone()), &body);
        assert!(!body.to_string().contains("report-1"));
    }
    assert_eq!(created, 1);
    let mut changed = event.clone();
    changed["input_tokens"] = json!(10);
    assert_eq!(
        call(&app, "/api/v1/usage", Some(changed)).await.0,
        StatusCode::CONFLICT
    );
    let mut duplicate = event.clone();
    duplicate["attempt_id"] = json!("attempt_42");
    assert_eq!(
        call(&app, "/api/v1/usage", Some(duplicate)).await.0,
        StatusCode::CONFLICT
    );
    let mut fake = event;
    fake["origin"] = json!("gateway");
    assert_eq!(
        call(&app, "/api/v1/usage", Some(fake)).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, page) = call(
        &app,
        "/api/v1/billing/usage?group_by=agent&origin=external",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["groups"]["helper"]["input_tokens"], 6);
    assert_eq!(page["summary"]["requests"], 1);
    assert_eq!(page["summary"]["cost_known_requests"], 1);
    assert_eq!(page["records"][0]["origin"], "external");
    assert_eq!(
        call(&app, "/api/v1/usage?cursor=bad", None).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&app, "/api/v1/usage?from=bad", None).await.0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn partial_stream_cancellation_errors_and_success_have_one_record_each() {
    let state = fixture().await;
    let attempt = || {
        Attempt::start(
            &state,
            AttemptMeta {
                app: "bot".into(),
                workspace: "studio".into(),
                tenant: "team".into(),
                source: "wecom".into(),
                route: "issues/work.get".into(),
                service: "internal".into(),
                model: "example".into(),
                session_id: Some("foreign-session".into()),
                run_id: Some("r1".into()),
                ..Default::default()
            },
        )
    };
    let mut a = attempt();
    let id = a.id().to_string();
    a.input_bytes(7);
    a.output_bytes(3);
    a.output_bytes(9);
    a.usage(2, 0, None);
    a.usage(2, 5, Some(10));
    a.finish(true).await;
    attempt().finish(false).await;
    let mut abandoned = attempt();
    abandoned.output_bytes(4);
    abandoned.usage(2, 0, None);
    drop(abandoned);
    let app = crate::router(state);
    let uri="/api/v1/usage?limit=2&group_by=outcome&service=internal&workspace=studio&app=bot&run_id=r1&session_id=foreign-session";
    let page = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let (status, page) = call(&app, uri, None).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            if page["summary"]["requests"] == 3 {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(page["summary"]["output_bytes"], 16);
    assert_eq!(page["summary"]["total_tokens"], 9);
    assert_eq!(page["summary"]["cost_micros"], 10);
    assert_eq!(page["summary"]["timed_requests"], 3);
    assert_eq!(page["summary"]["errors"], 1);
    assert_eq!(page["summary"]["cancelled"], 1);
    assert_eq!(page["records"].as_array().unwrap().len(), 2);
    let next = format!(
        "{uri}&cursor={}&group_cursor={}&summary=false",
        page["next_cursor"].as_str().unwrap(),
        page["next_group_cursor"].as_str().unwrap()
    );
    let (_, last) = call(&app, &next, None).await;
    assert_eq!(last["records"][0]["id"], id);
    assert_eq!(last["groups"]["success"]["requests"], 1);
    assert!(last["summary"].is_null() && last["next_cursor"].is_null());
    let (_, other) = call(&app, "/api/v1/usage?service=cloud", None).await;
    assert_eq!(other["summary"]["requests"], 0);
    let (_, other) = call(&crate::router(fixture().await), "/api/v1/usage", None).await;
    assert_eq!(other["summary"]["requests"], 0);
}

#[tokio::test]
async fn interrupted_finish_preserves_terminal_outcome_under_write_pressure() {
    static PAUSED: Semaphore = Semaphore::const_new(0);
    let state = fixture().await;
    for (success, expected) in [(true, "success"), (false, "error")] {
        let (tx, mut rx) = mpsc::channel(1);
        let mut attempt = Attempt::start(&state, AttemptMeta::default());
        attempt.fallback = tx.clone();
        let id = attempt.id().to_owned();
        attempt.output_bytes(17);
        let mut persist = Box::pin(attempt.finish_with(success, &PAUSED));
        assert!(futures_util::poll!(&mut persist).is_pending());
        assert_eq!(tx.capacity(), 0);
        let mut disconnect = Attempt::start(&state, AttemptMeta::default());
        disconnect.fallback = tx;
        drop(disconnect);
        drop(persist);
        let (_, entry) = rx.try_recv().unwrap();
        assert_eq!(entry.record.id, id);
        assert_eq!(entry.record.output_bytes, 17);
        assert_eq!(entry.details.outcome, expected);
        assert!(entry.details.latency_ms.is_some());
        assert!(rx.try_recv().is_err());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn stalled_fallback_cannot_park_health_requests_or_grow_the_queue() {
    let state = fixture().await;
    let (tx, mut rx) = mpsc::channel(1);
    let app = Router::new().route("/health", axum::routing::get(|| async { StatusCode::OK }));
    // Leave the receiver unpolled to simulate a stalled storage worker.
    for _ in 0..32 {
        let mut attempt = Attempt::start(&state, AttemptMeta::default());
        attempt.fallback = tx.clone();
        drop(attempt);
    }
    assert_eq!(tx.capacity(), 0);
    assert_eq!(call(&app, "/health", None).await.0, StatusCode::OK);
    assert_eq!(rx.try_recv().unwrap().1.details.outcome, "cancelled");
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn unpolled_finish_keeps_success_and_discard_stays_unmetered() {
    let state = fixture().await;
    let (tx, mut rx) = mpsc::channel(2);
    let mut attempt = Attempt::start(&state, AttemptMeta::default());
    attempt.fallback = tx.clone();
    drop(attempt.finish(true));
    let mut replay = Attempt::start(&state, AttemptMeta::default());
    replay.fallback = tx;
    replay.discard();
    drop(replay);
    assert_eq!(rx.try_recv().unwrap().1.details.outcome, "success");
    assert!(rx.try_recv().is_err());
}
