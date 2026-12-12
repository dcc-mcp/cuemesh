use cuemesh_persist::context_index::{ContextIndex, ContextQuery, ContextRecord};
use serde_json::json;

fn record(id: &str, summary: &str) -> ContextRecord {
    ContextRecord {
        client_id: "maya-A".into(),
        context_id: "session-42".into(),
        record_id: id.into(),
        kind: "message".into(),
        summary: summary.into(),
        payload: json!({"content":"private transcript"}),
        created_at: "2026-12-12T01:30:00Z".into(),
    }
}
fn search(q: &str) -> ContextQuery {
    ContextQuery {
        q: Some(q.into()),
        limit: Some(5),
        ..Default::default()
    }
}

#[tokio::test]
async fn local_vectors_survive_reopening_and_do_not_cross_owner_or_model_boundaries() {
    let temporary = tempfile::tempdir().unwrap();
    let location = temporary.path().join("recall.sqlite");
    let a = record("message-a", "调整角色材质");
    let b = record("message-b", "Light bake settings");
    let c = record("message-c", "unrelated owner");
    {
        let index = ContextIndex::open(&location).unwrap();
        for (owner, entry, v) in [
            ("alpha", &a, [1., 0.]),
            ("alpha", &b, [0., 1.]),
            ("beta", &c, [1., 0.]),
        ] {
            index.put(owner, entry).await.unwrap();
            index
                .put_embedding(owner, entry, "encoder-v1", &v)
                .await
                .unwrap();
        }
    }
    let index = ContextIndex::open(&location).unwrap();
    let q = search("character shader");
    let hits = index
        .recall("alpha", &q, "encoder-v1", &[1., 0.])
        .await
        .unwrap();
    assert_eq!(hits["items"][0]["recordId"], "message-a");
    assert_eq!(hits["vectorsScored"], 2);
    assert!(!hits.to_string().contains("private transcript"));
    assert!(!hits.to_string().contains("message-c"));
    let changed = index
        .recall("alpha", &q, "encoder-v2", &[1., 0.])
        .await
        .unwrap();
    assert_eq!(changed["retrieval"], "lexical");
    assert_eq!(changed["items"], json!([]));
    assert_eq!(
        index
            .recall("alpha", &q, "encoder-v1", &[1., 0., 2.])
            .await
            .unwrap()["vectorsScored"],
        0
    );
    assert_eq!(
        index
            .recall("beta", &q, "encoder-v1", &[1., 0.])
            .await
            .unwrap()["vectorsScored"],
        1
    );
    assert!(index
        .put_embedding("beta", &a, "encoder-v1", &[1., 0.])
        .await
        .is_err());
    let mut restricted = search("shader");
    restricted.client_id = Some("maya-B".into());
    assert_eq!(
        index
            .recall("alpha", &restricted, "encoder-v1", &[1., 0.])
            .await
            .unwrap()["items"],
        json!([])
    );
    restricted.client_id = Some("maya-A".into());
    restricted.context_id = Some("other".into());
    assert_eq!(
        index
            .recall("alpha", &restricted, "encoder-v1", &[1., 0.])
            .await
            .unwrap()["items"],
        json!([])
    );
    assert!(index
        .remove("alpha", "maya-A", "session-42", "message-a")
        .await
        .unwrap());
    index
        .put("alpha", &record("message-a", "replacement"))
        .await
        .unwrap();
    assert!(index
        .put_embedding("alpha", &a, "encoder-v1", &[1., 0.])
        .await
        .is_err());
    let hits = index
        .recall("alpha", &q, "encoder-v1", &[1., 0.])
        .await
        .unwrap();
    assert_eq!(hits["vectorsScored"], 1);
    assert!(!hits.to_string().contains("message-a"));
}

#[tokio::test]
async fn invalid_vectors_never_replace_a_valid_one_and_lexical_search_never_requires_a_model() {
    let index = ContextIndex::open_memory().unwrap();
    let a = record("rec-1", "Maya 2022 灯光");
    index.put("client", &a).await.unwrap();
    let q = search("灯光");
    let lexical = index
        .recall("client", &q, "model", &[1., 0.])
        .await
        .unwrap();
    assert_eq!(lexical["retrieval"], "lexical");
    assert_eq!(lexical["items"][0]["recordId"], "rec-1");
    index
        .put_embedding("client", &a, "model", &[1., 0.])
        .await
        .unwrap();
    for v in [
        vec![],
        vec![0., 0.],
        vec![1., f32::NAN],
        vec![f32::INFINITY],
        vec![0.1; 2049],
    ] {
        assert!(index
            .put_embedding("client", &a, "model", &v)
            .await
            .is_err());
        assert!(index.recall("client", &q, "model", &v).await.is_err());
    }
    let hybrid = index
        .recall("client", &q, "model", &[1., 0.])
        .await
        .unwrap();
    assert_eq!(hybrid["items"].as_array().unwrap().len(), 1);
    assert_eq!(hybrid["retrieval"], "hybrid");
    assert_eq!(hybrid["vectorsScored"], 1);
    assert!(index
        .recall(
            "client",
            &ContextQuery {
                before: Some(1),
                ..q
            },
            "model",
            &[1., 0.]
        )
        .await
        .is_err());
}
