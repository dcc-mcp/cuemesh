use super::*;
use axum::{
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::{stream, StreamExt};
use std::{
    collections::HashSet,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

struct Traffic {
    state: AppState,
    app: Router,
    arrivals: Arc<AtomicUsize>,
    _config: tempfile::TempDir,
    upstream: tokio::task::JoinHandle<()>,
}

impl Drop for Traffic {
    fn drop(&mut self) {
        self.upstream.abort();
    }
}

fn credential() -> String {
    format!("cmgw_{:032}", 3)
}

impl Traffic {
    async fn new(journal: Journal) -> Self {
        let arrivals = Arc::new(AtomicUsize::new(0));
        let received = arrivals.clone();
        let service = Router::new().route(
            "/v1/chat/completions",
            post(move |Json(body): Json<Value>| {
                let received = received.clone();
                async move {
                    received.fetch_add(1, Ordering::SeqCst);
                    match body["user"].as_str().unwrap() {
                        "disconnect" => {
                            let bytes = axum::body::Bytes::from_static(
                                b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3}}\n\n",
                            );
                            let stream =
                                stream::once(
                                    async move { Ok::<_, std::convert::Infallible>(bytes) },
                                )
                                .chain(stream::pending());
                            (
                                [("content-type", "text/event-stream")],
                                Body::from_stream(stream),
                            )
                                .into_response()
                        }
                        "error" => StatusCode::BAD_GATEWAY.into_response(),
                        _ => Json(
                            json!({"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2}}),
                        )
                        .into_response(),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let upstream = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("routes.json");
        std::fs::write(&path,json!({
            "version":1,"apps":[{"id":"pressure","account":"default","tenant":"a","workspace":"studio",
            "key_sha256":hex::encode(Sha256::digest(credential())),
            "bindings":[{"alias":"chat","connection":"fixture","capabilities":["chat.completions"]}]}],
            "connections":[{"id":"fixture","origin":origin,"protocol":"openai","version":"v1",
                "model":"model","secret_ref":"env:FIXTURE_SECRET"}]
        }).to_string()).unwrap();
        let mut state = fixture().await;
        state
            .account_secrets
            .write()
            .unwrap()
            .insert("FIXTURE_SECRET".into(), "only-for-local-fixture".into());
        state.gateway.path = Some(path);
        state.gateway.journal = journal;
        let app = crate::router(state.clone());
        Self {
            state,
            app,
            arrivals,
            _config: dir,
            upstream,
        }
    }

    async fn request(&self, kind: &str) -> Response {
        let data = json!({"model":"chat","messages":[],"user":kind,"stream":kind=="disconnect"});
        self.app
            .clone()
            .oneshot(
                Request::post("/v1/chat/completions")
                    .header("host", "127.0.0.1")
                    .header("authorization", format!("Bearer {}", credential()))
                    .header("content-type", "application/json")
                    .body(Body::from(data.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
    async fn exercise(&self, kind: &str) -> String {
        let response = self.request(kind).await;
        assert_eq!(
            response.status(),
            if kind == "error" {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::OK
            }
        );
        let id = response.headers()["x-cuemesh-attempt"]
            .to_str()
            .unwrap()
            .to_owned();
        if kind == "disconnect" {
            let mut body = response.into_body().into_data_stream();
            let chunk = body.next().await.unwrap().unwrap();
            assert!(std::str::from_utf8(&chunk)
                .unwrap()
                .contains("prompt_tokens"));
            // Drop without the terminal event. No synthetic cancellation API.
        }
        id
    }

    async fn verify(&self, ids: HashSet<String>, cancelled: i64, errors: i64) {
        let count = self.arrivals.load(Ordering::SeqCst);
        assert_eq!(ids.len(), count);
        let page = self
            .state
            .store
            .usage_page(UsageFilter {
                limit: 500,
                ..Default::default()
            })
            .await
            .unwrap();
        let totals = page.summary.unwrap();
        assert_eq!(totals.requests, count as i64);
        assert_eq!((totals.cancelled, totals.errors), (cancelled, errors));
        assert_eq!(page.records.len(), count);
        assert_eq!(
            page.records
                .into_iter()
                .map(|e| e.record.id)
                .collect::<HashSet<_>>(),
            ids
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn saturation_rejects_before_dispatch_and_drains_unpolled_bodies() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (journal, resume) = Journal::paused(32);
        let traffic = Traffic::new(journal.clone()).await;
        let mut ids = HashSet::new();
        for _ in 0..31 {
            ids.insert(traffic.exercise("disconnect").await);
        }
        let held = traffic.request("disconnect").await;
        ids.insert(
            held.headers()["x-cuemesh-attempt"]
                .to_str()
                .unwrap()
                .to_owned(),
        );
        for _ in 0..64 {
            assert_eq!(
                traffic.request("success").await.status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
        }
        assert_eq!(traffic.arrivals.load(Ordering::SeqCst), 32);
        assert!(traffic.state.store.list_usage().await.unwrap().is_empty());
        let mut shutting_down = Box::pin(journal.shutdown());
        assert!(futures_util::poll!(&mut shutting_down).is_pending());
        assert_eq!(
            traffic.request("success").await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        resume();
        shutting_down.await.unwrap();
        drop(held);
        journal.shutdown().await.unwrap();
        traffic.verify(ids, 32, 0).await;
        println!(
            "paused capacity=32, admitted=32, saturated=64, closed=1, cancelled=32, persisted=32"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unpolled_acknowledgements_and_replay_consume_exactly_one_slot_each() {
    let mut state = fixture().await;
    let (journal, resume) = Journal::paused(2);
    state.gateway.journal = journal.clone();
    let new = || Attempt::start(&state, AttemptMeta::default());
    let mut replay = new().unwrap();
    replay.discard();
    drop(new().unwrap().finish(true));
    drop(new().unwrap().finish(false));
    assert!(matches!(new(), Err(StatusCode::SERVICE_UNAVAILABLE)));
    resume();
    journal.shutdown().await.unwrap();
    let totals = state
        .store
        .usage_page(UsageFilter {
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .summary
        .unwrap();
    assert_eq!(
        (totals.requests, totals.errors, totals.cancelled),
        (2, 1, 0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_concurrent_streams_match_every_upstream_attempt() {
    tokio::time::timeout(Duration::from_secs(45),async{
        let journal=Journal::default();
        let traffic=Traffic::new(journal.clone()).await;
        let start=Instant::now();
        let ids=stream::iter(0..384).map(|n|traffic.exercise(match n%4{
            0=>"success",1=>"error",_=>"disconnect"
        })).buffer_unordered(48).collect::<HashSet<_>>().await;
        journal.shutdown().await.unwrap();
        let elapsed=start.elapsed();
        assert_eq!(ids.len(),384);
        traffic.verify(ids,192,96).await;
        println!("concurrency=48, upstream=384, success=96, error=96, cancelled=192, unique=384, elapsed_ms={}, attempts_per_sec={:.1}",elapsed.as_millis(),384./elapsed.as_secs_f64());
    }).await.unwrap();
}
