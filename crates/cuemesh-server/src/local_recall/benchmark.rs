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
use serde_json::{json, Value};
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
    super::LIVE_MODEL.scope((), run_benchmark()).await;
}

async fn run_benchmark() {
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
    let mut baseline = std::collections::BTreeMap::new();
    for label in ["text", "semantic", "auto", "reviewed"] {
        let mode = if label == "reviewed" {
            verify_evolution(&app, &primary, cases).await;
            "auto"
        } else {
            label
        };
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
            let rank = found
                .iter()
                .position(|row| &row["reference"]["recordId"] == gold);
            if label == "auto" {
                baseline.insert(gold.as_str().unwrap(), rank);
            } else if label == "reviewed" {
                let old = baseline[gold.as_str().unwrap()];
                assert!(old.is_none() || rank.is_some(), "lost {gold}");
                assert!(old != Some(0) || rank == Some(0), "lost first place {gold}");
            }
            if let Some(pos) = rank {
                hits += 1;
                top += usize::from(pos == 0);
                *groups
                    .entry(case["group"].as_str().unwrap().into())
                    .or_default() += 1;
            }
        }
        times.sort();
        println!("{label} hit@1={top}/48 hit@5={hits}/48 semantic={model_calls} warm p50={:?} p95={:?} groups={groups:?}",times[23],times[45]);
        if label == "reviewed" {
            assert!(hits > baseline.values().flatten().count());
            assert_eq!(groups["id"], 8);
        }
    }
}

async fn experiment(app: &Router, action: &str, body: Value) -> Value {
    let req = Request::post(format!("/api/v1/contexts/client-27/evolution/{action}"))
        .header("Authorization", "Bearer owner-fixture")
        .header("If-Match", "\"0\"")
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 131072).await.unwrap();
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(status.is_success(), "{status}: {result}");
    result
}

/// The training records have different IDs, phrasing and session. The existing
/// 48 queries only enter the final comparison. This is a public, known fixture.
async fn verify_evolution(app: &Router, state: &crate::AppState, cases: &[Value]) {
    session(state, "corrections", "client-27").await;
    let mut training = Vec::new();
    for (i, (term, alt, text)) in [
        (
            "黑帧",
            "black frame",
            "Investigate a black frame near the end of the preview.",
        ),
        (
            "漏光",
            "light leaking",
            "No more light leaking through the kitchen wall.",
        ),
        (
            "贴图路径",
            "missing texture",
            "The barn has a missing texture on its roof.",
        ),
        (
            "绿幕反色",
            "green spill",
            "Reduce green spill on the vehicle windows.",
        ),
        (
            "打包外部资源",
            "pack external resources",
            "Always pack external resources before sending the scene.",
        ),
        (
            "应用缩放",
            "apply scale",
            "Apply Scale before adding the bevel modifier.",
        ),
        (
            "镜头边缘变形",
            "lens undistortion",
            "Match plate geometry using lens undistortion.",
        ),
        (
            "布料稳定",
            "cloth simulation",
            "Run cloth simulation before the walk cycle.",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("training{i}");
        tests::message(state, "corrections", &id, "user", text).await;
        for wording in [format!("查一下{term}"), format!("{term}的记录")] {
            training.push(json!({"q":wording,"correction":alt,"contextId":"corrections",
                "target":{"kind":"message","clientId":"client-27","contextId":"corrections","recordId":id}}));
        }
    }
    let holdout: Vec<_> = cases
        .iter()
        .map(|case| {
            json!({"q":case["query"],"contextId":"ctx-river","target":{"kind":"message",
            "clientId":"client-27","contextId":"ctx-river","recordId":case["target"]["ref"]}})
        })
        .collect();
    let body = json!({"training":training,"holdout":holdout,"budget":{"rounds":8}});
    let review = experiment(app, "evaluate", body.clone()).await;
    let report = &review["report"];
    println!(
        "training={} holdout={} rounds={} evaluations={} rules={}",
        report["training"],
        report["holdout"],
        report["rounds"].as_array().unwrap().len(),
        report["evaluations"],
        report["candidate"]
    );
    assert_eq!(report["decision"], "improved");
    assert_eq!(report["holdout"]["regressions"], 0);
    experiment(
        app,
        "promote",
        json!({"digest":review["digest"],"experiment":body}),
    )
    .await;
}
