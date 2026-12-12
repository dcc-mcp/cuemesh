//! Opt-in service benchmark. Import the public synthetic dataset only.
use crate::{
    context_recall::tests::{self, session},
    router,
};
use axum::{
    body::{to_bytes, Body},
    http::Request,
    Router,
};
use cuemesh_core::MessageRecord;
use serde_json::Value;
use std::time::Instant;
use tower::ServiceExt;

async fn query(app: &Router, q: &str, mode: &str) -> Value {
    let url = reqwest::Url::parse_with_params(
        "http://127.0.0.1/api/v1/contexts/search",
        &[
            ("q", q),
            ("clientId", "client-27"),
            ("contextId", "ctx-river"),
            ("limit", "5"),
            ("retrieval", mode),
        ],
    )
    .unwrap();
    let req = Request::get(format!("{}?{}", url.path(), url.query().unwrap()))
        .header("Authorization", "Bearer owner-fixture")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(req).await.unwrap();
    assert!(response.status().is_success());
    serde_json::from_slice(&to_bytes(response.into_body(), 131072).await.unwrap()).unwrap()
}

#[tokio::test]
#[ignore = "requires synthetic CUEMESH_RECALL_FIXTURE and offline CUEMESH_RECALL_HOME"]
async fn service_benchmark() {
    let data: Value = serde_json::from_slice(
        &std::fs::read(
            std::env::var_os("CUEMESH_RECALL_FIXTURE").expect("supply the synthetic fixture"),
        )
        .unwrap(),
    )
    .unwrap();
    let rows = data["rows"].as_array().unwrap();
    let cases = data["cases"].as_array().unwrap();
    assert_eq!((rows.len(), cases.len()), (1200, 48));
    let primary = tests::state().await;
    let other = tests::state().await;
    session(&primary, "ctx-river", "client-27").await;
    session(&primary, "ctx-desert", "client-27").await;
    session(&primary, "elsewhere", "client-28").await;
    session(&primary, "other-instance", "client-27").await;
    session(&other, "ctx-river", "client-27").await;
    let start = Instant::now();
    for (seq, row) in rows.iter().enumerate() {
        let state = if row["owner"] == "studio-a" {
            &primary
        } else {
            &other
        };
        let sid = if row["client"] != "client-27" {
            "elsewhere"
        } else if !row["instance"].as_str().unwrap().ends_with("-1") {
            "other-instance"
        } else {
            row["context"].as_str().unwrap()
        };
        state
            .store
            .append_message(&MessageRecord {
                id: row["ref"].as_str().unwrap().into(),
                session_id: sid.to_owned(),
                role: "user".to_owned(),
                content: row["text"].as_str().unwrap().into(),
                seq: seq as i64,
                created_at: "2026-01-01T00:00:00Z".into(),
                context: None,
            })
            .await
            .unwrap();
    }
    println!("insert 1200 synthetic messages {:?}", start.elapsed());
    let app = router(primary.clone());
    let cold = Instant::now();
    let first = query(&app, "broken textures", "semantic").await;
    println!(
        "first semantic response {:?} {:?}",
        cold.elapsed(),
        first["retrieval"]
    );
    assert_eq!(first["retrieval"]["used"], "semantic");
    // Observe the actual background index through the DB, without issuing
    // new requests that could advance or duplicate the indexing work.
    let index = primary.store.history_embeddings().unwrap();
    let scope = cuemesh_persist::history_embeddings::Selection::Messages {
        agent: Some("client-27".into()),
        session: Some("ctx-river".into()),
    };
    let mut last = usize::MAX;
    tokio::time::timeout(std::time::Duration::from_secs(205), async {
        loop {
            let list = index
                .pending(&scope, super::encoder::MODEL, 1)
                .await
                .unwrap();
            if list.is_empty() {
                break;
            }
            let seq = list[0].seq.unwrap() as usize;
            assert!(seq <= last);
            last = seq;
            tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        }
    })
    .await
    .unwrap();
    println!("full background index completed {:?}", cold.elapsed());
    for mode in ["text", "semantic", "auto"] {
        let mut times = vec![];
        let mut hits = 0;
        let mut top = 0;
        let mut model_calls = 0;
        let mut groups = std::collections::BTreeMap::<String, usize>::new();
        for case in cases {
            let begin = Instant::now();
            let result = query(&app, case["query"].as_str().unwrap(), mode).await;
            times.push(begin.elapsed());
            if result["retrieval"]["used"] == "semantic" {
                assert_eq!(result["retrieval"]["vectorsScored"], 1008);
                model_calls += 1;
            }
            let found = result["items"].as_array().unwrap();
            for hit in found {
                assert_eq!(hit["reference"]["clientId"], "client-27");
                assert_eq!(hit["reference"]["contextId"], "ctx-river");
                assert!(!hit["reference"]["recordId"].as_str().unwrap().contains('-'));
            }
            let gold = &case["target"]["ref"];
            if let Some(pos) = found
                .iter()
                .position(|row| &row["reference"]["recordId"] == gold)
            {
                hits += 1;
                top += usize::from(pos == 0);
                *groups
                    .entry(case["group"].as_str().unwrap().into())
                    .or_default() += 1;
            }
        }
        times.sort();
        println!("{mode} hit@1={top}/48 hit@5={hits}/48 semantic={model_calls} warm p50={:?} p95={:?} groups={groups:?}",times[23],times[45]);
    }
}
