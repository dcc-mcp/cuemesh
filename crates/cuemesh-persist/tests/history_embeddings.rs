use cuemesh_core::{MessageRecord, SessionRecord};
use cuemesh_persist::{history_embeddings::Selection, NewMemory, SqliteStore, Store};
use serde_json::json;

const TIME: &str = "2026-12-10T08:00:00Z";
const MODEL: &str = "test-embedding-2";
async fn add(db: &SqliteStore, agent: &str, session: &str, id: &str, text: &str, role: &str) {
    db.upsert_session(&SessionRecord {
        id: session.into(),
        agent_id: agent.into(),
        created_at: TIME.into(),
        updated_at: TIME.into(),
        status: "open".into(),
        closed_at: None,
    })
    .await
    .unwrap();
    db.append_message(&MessageRecord {
        id: id.into(),
        session_id: session.into(),
        role: role.into(),
        content: text.into(),
        created_at: TIME.into(),
        seq: 0,
        context: Some(json!({"private":"not source text"})),
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn vectors_survive_reopen_and_respect_live_visibility_before_scoring() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.db");
    let one = Selection::Messages {
        agent: Some("maya".into()),
        session: Some("s1".into()),
    };
    let all = Selection::Messages {
        agent: None,
        session: None,
    };
    {
        let db = SqliteStore::open(&path).unwrap();
        db.migrate().await.unwrap();
        add(&db, "maya", "s1", "a", "asset transfer", "user").await;
        add(&db, "ue", "s2", "b", "different project", "assistant").await;
        add(&db, "maya", "s3", "c", "hidden instruction", "system").await;
        add(&db, "maya", "s4", "compact_cp_1", "checkpoint", "assistant").await;
        let index = db.history_embeddings().unwrap();
        index.prepare().await.unwrap();
        index.prepare().await.unwrap();
        let pending = index.pending(&all, MODEL, 20).await.unwrap();
        assert_eq!(pending.len(), 2);
        let batch = pending
            .into_iter()
            .map(|p| {
                let v = if p.id == "a" {
                    vec![2.0, 0.0]
                } else {
                    vec![0.0, 1.0]
                };
                (p, Some(v))
            })
            .collect();
        assert_eq!(index.store_batch(&all, MODEL, batch).await.unwrap(), 2);
        assert!(index.pending(&one, MODEL, 20).await.unwrap().is_empty());
        assert_eq!(index.pending(&one, "new-model", 20).await.unwrap().len(), 1);
        assert!(index.nearest(&all, MODEL, &[0.0, 0.0], 10).await.is_err());
    }
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    let index = db.history_embeddings().unwrap();
    let found = index.nearest(&one, MODEL, &[0.0, 1.0], 10).await.unwrap();
    assert_eq!(found.scored, 1);
    assert_eq!(found.hits[0].0.id, "a");
    assert_eq!(found.hits[0].0.text, "asset transfer");
    assert_eq!(found.hits[0].1, 0.0);
    let found = index.nearest(&all, MODEL, &[0.0, 1.0], 10).await.unwrap();
    assert_eq!(found.scored, 2);
    assert_eq!(found.hits[0].0.id, "b");
    let other = SqliteStore::open_memory().unwrap();
    other.migrate().await.unwrap();
    let independent = other.history_embeddings().unwrap();
    independent.prepare().await.unwrap();
    assert_eq!(
        independent
            .nearest(&all, MODEL, &[0.0, 1.0], 10)
            .await
            .unwrap()
            .scored,
        0
    );
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute("UPDATE sessions SET status='archived' WHERE id='s2'", [])
        .unwrap();
    let filtered = index.nearest(&all, MODEL, &[0.0, 1.0], 10).await.unwrap();
    assert_eq!(filtered.scored, 1);
    assert_eq!(filtered.hits[0].0.id, "a");
    raw.execute("UPDATE messages SET content='changed' WHERE id='a'", [])
        .unwrap();
    let changed = index.nearest(&all, MODEL, &[1.0, 0.0], 10).await.unwrap();
    assert_eq!((changed.scored, changed.pending), (0, 1));
    let outdated = index.pending(&one, MODEL, 5).await.unwrap().pop().unwrap();
    raw.execute("DELETE FROM messages WHERE id='a'", [])
        .unwrap();
    assert_eq!(
        index
            .store_batch(&one, MODEL, vec![(outdated, Some(vec![1.0]))])
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn forgotten_memory_is_absent_from_exact_postings_and_vectors_even_when_inference_finishes_late(
) {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    let scope = Selection::Memories {
        agent: "artist".into(),
    };
    let index = db.history_embeddings().unwrap();
    index.prepare().await.unwrap();
    assert!(index
        .search_memories("artist", "贴图丢失", 10)
        .await
        .unwrap()
        .is_empty());
    let mut ids = vec![];
    for agent in ["artist", "other"] {
        for n in 1..=2 {
            let row = db
                .add_memory(
                    agent,
                    NewMemory {
                        source: "manual".into(),
                        event_key: format!("project-{n}"),
                        priority: n,
                        content: format!("贴图丢失 {n} lighting"),
                    },
                )
                .await
                .unwrap();
            ids.push(row.id);
        }
    }
    assert_eq!(
        index
            .search_memories("artist", "贴图丢失", 10)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        index
            .search_memories("artist", "贴图", 10)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        index
            .search_memories("artist", "LIGHTING", 10)
            .await
            .unwrap()[0]
            .id,
        ids[1].to_string()
    );
    assert!(index
        .read_memory("other", &ids[0].to_string())
        .await
        .unwrap()
        .is_none());
    let mut batch = index.pending(&scope, MODEL, 10).await.unwrap();
    assert_eq!(batch.len(), 2);
    let late = batch.remove(0);
    let first = batch.remove(0);
    assert_eq!(first.id, ids[0].to_string());
    assert_eq!(
        index
            .store_batch(&scope, MODEL, vec![(first, Some(vec![1.0]))])
            .await
            .unwrap(),
        1
    );
    assert!(db.remove_memory("artist", ids[0]).await.unwrap());
    assert!(db.remove_memory("artist", ids[1]).await.unwrap());
    assert_eq!(
        index
            .store_batch(&scope, MODEL, vec![(late, Some(vec![1.0]))])
            .await
            .unwrap(),
        0
    );
    assert!(index
        .read_memory("artist", &ids[0].to_string())
        .await
        .unwrap()
        .is_none());
    assert!(index
        .search_memories("artist", "贴图丢失", 10)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        index
            .nearest(&scope, MODEL, &[1.0], 10)
            .await
            .unwrap()
            .scored,
        0
    );
    assert_eq!(
        index
            .search_memories("other", "lighting", 10)
            .await
            .unwrap()
            .len(),
        2
    );
}
