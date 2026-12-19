use cuemesh_core::{SessionRecord, TaskRecord};
use cuemesh_persist::{
    Admission, NewHandoff, PersistError, ReturnReason, RunCheckpoint, SqliteStore, Store,
};
use serde_json::json;

const AT: &str = "2026-01-01T00:00:00Z";

async fn session(db: &dyn Store, id: &str, agent: &str) {
    db.upsert_session(&SessionRecord {
        id: id.into(),
        agent_id: agent.into(),
        status: "open".into(),
        created_at: AT.into(),
        updated_at: AT.into(),
        closed_at: None,
    })
    .await
    .unwrap();
}

fn task(id: &str, target: &str, agent: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id, "session_id":target, "source":"subagent", "agent_id":agent,
        "kind":"prompt", "prompt":"work", "status":"queued", "attempts":0,
        "max_attempts":1, "created_at":AT, "updated_at":AT, "run_after":AT
    }))
    .unwrap()
}

fn request(source: &str, key: &str) -> NewHandoff {
    NewHandoff {
        source_session_id: source.into(),
        source_run_id: None,
        key: key.into(),
        checkpoint: RunCheckpoint {
            key: format!("index-{source}-{key}"),
            revision: 0,
            value: json!({"source":source}),
        },
    }
}

#[tokio::test]
async fn changing_session_owner_does_not_rewrite_pairs_or_ancestors() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(&db, "main", "a").await;
    session(&db, "worker", "b").await;
    session(&db, "fresh", "a").await;
    let policy = Admission::default();
    for key in ["one", "two", "three"] {
        db.admit_handoff(
            &task(key, "worker", "b"),
            &policy,
            &request("main", key),
            "fp",
        )
        .await
        .unwrap();
    }
    session(&db, "main", "c").await;
    db.migrate().await.unwrap();
    let back = db
        .admit_handoff(
            &task("back", "fresh", "a"),
            &policy,
            &request("worker", "back"),
            "fp",
        )
        .await;
    assert!(matches!(
        back,
        Err(PersistError::HandoffReturned {
            reason: ReturnReason::Ancestor,
            ..
        })
    ));
    db.admit_handoff(
        &task("first-c", "worker", "b"),
        &policy,
        &request("main", "first-c"),
        "fp",
    )
    .await
    .unwrap();
    session(&db, "main", "a").await;
    let fourth = db
        .admit_handoff(
            &task("fourth-a", "worker", "b"),
            &policy,
            &request("main", "fourth-a"),
            "fp",
        )
        .await;
    assert!(matches!(
        fourth,
        Err(PersistError::HandoffReturned {
            reason: ReturnReason::RoundTripLimit,
            ..
        })
    ));
    assert_eq!(db.list_tasks().await.unwrap().len(), 4);
}

#[tokio::test]
async fn managed_replays_use_source_keys_and_leave_target_prompt_keys_independent() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    for id in ["left", "right", "target"] {
        session(&db, id, id).await;
    }
    let policy = Admission::default();
    for source in ["left", "right"] {
        let child = task(source, "target", "target");
        let new = request(source, "shared");
        for _ in 0..2 {
            db.admit_handoff(&child, &policy, &new, "fp").await.unwrap();
        }
        assert!(matches!(
            db.admit_handoff(&child, &policy, &new, "changed").await,
            Err(PersistError::Conflict(_))
        ));
        assert_eq!(db.settings(&new.checkpoint.key).await.unwrap().0, 1);
        let rows = db.handoffs(source).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].target_run_id, source);
    }
    let mut prompt = task("ordinary", "target", "target");
    prompt.source = "api".into();
    for created in [true, false] {
        let (run, admitted) = db
            .enqueue_task(&prompt, Some(("shared", "fp")))
            .await
            .unwrap();
        assert_eq!(run.id, "ordinary");
        assert_eq!(admitted, created);
    }
    assert_eq!(db.list_tasks().await.unwrap().len(), 3);
}

#[tokio::test]
async fn legacy_receipt_moves_once_and_uses_the_original_source_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    session(&db, "main", "a").await;
    session(&db, "worker", "b").await;
    let mut origin = task("origin", "main", "a");
    origin.source = "api".into();
    db.enqueue_task(&origin, Some(("shared", "normal")))
        .await
        .unwrap();
    let child = task("child", "worker", "b");
    let mut new = request("main", "shared");
    new.source_run_id = Some(origin.id.clone());
    db.admit_handoff(&child, &Admission::default(), &new, "fp")
        .await
        .unwrap();
    session(&db, "main", "c").await;
    drop(db);

    // Recreate the pre-migration receipt layout in the disposable fixture.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "PRAGMA user_version=0;
         DROP TABLE handoff_senders;
         INSERT INTO prompt_requests(session_id,key,fingerprint,task_id)
         VALUES ('worker','shared','fp','child');",
    )
    .unwrap();
    drop(raw);
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    db.migrate().await.unwrap();
    db.admit_handoff(&child, &Admission::default(), &new, "fp")
        .await
        .unwrap();
    let (_, created) = db
        .enqueue_task(&origin, Some(("shared", "normal")))
        .await
        .unwrap();
    assert!(!created);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let sender: String = raw
        .query_row(
            "SELECT agent_id FROM handoff_senders WHERE fingerprint='fp'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(sender, "a");
    let count: i64 = raw
        .query_row("SELECT COUNT(*) FROM prompt_requests", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}
