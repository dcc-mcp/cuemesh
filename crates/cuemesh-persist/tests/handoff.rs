//! Run the same admission, recovery and outbox contract against either backend.
use cuemesh_core::{SessionRecord, TaskRecord};
use cuemesh_persist::{
    Admission, NewHandoff, PersistError, PostgresStore, ReturnReason, RunCheckpoint, SqliteStore,
    Store, REQUEST_CANCEL,
};
use serde_json::json;

const START: &str = "2010-01-01T00:00:00Z";
const EXPIRE: &str = "2010-01-01T00:01:00Z";
const END: &str = "2010-01-01T00:02:00Z";

fn task(id: &str, session: &str, source: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id,"session_id":session,"source":source,"kind":"prompt","agent_id":"fixture",
        "prompt":"work","status":"queued","attempts":0,"max_attempts":1,
        "created_at":START,"updated_at":START,"run_after":START
    }))
    .unwrap()
}

async fn contract(db: &dyn Store) {
    db.migrate().await.unwrap();
    db.migrate().await.unwrap();
    for id in [
        "handoff-parent",
        "handoff-child",
        "handoff-step1",
        "handoff-step2",
    ] {
        db.upsert_session(&SessionRecord {
            id: id.into(),
            agent_id: "fixture".into(),
            status: "open".into(),
            created_at: START.into(),
            updated_at: START.into(),
            closed_at: None,
        })
        .await
        .unwrap();
    }
    let child = task("handoff-run", "handoff-child", "subagent");
    let admission = Admission::default();
    let mut new = NewHandoff {
        source_session_id: "handoff-parent".into(),
        source_run_id: None,
        key: "assign:fixture".into(),
        checkpoint: RunCheckpoint {
            key: "handoff-index".into(),
            revision: 1,
            value: json!({}),
        },
    };
    // Reject the stale index without publishing a claimable child.
    assert!(db
        .admit_handoff(&child, &admission, &new, "digest")
        .await
        .is_err());
    assert!(db.get_task(&child.id).await.unwrap().is_none());
    new.checkpoint.revision = 0;
    for _ in 0..2 {
        db.admit_handoff(&child, &admission, &new, "digest")
            .await
            .unwrap();
    }
    let first = db
        .claim_next_task(START, EXPIRE, "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.id, child.id);
    db.recover_running_tasks(EXPIRE).await.unwrap();
    assert!(db.handoff_batch("handoff-parent").await.unwrap().is_empty());
    let second = db
        .claim_next_task(EXPIRE, END, "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.id, child.id);
    db.recover_running_tasks(END).await.unwrap();
    let pending = db.handoff_batch("handoff-parent").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].status, "failed");
    let record = db.handoff(&pending[0].handoff_id).await.unwrap().unwrap();
    let states: Vec<_> = serde_json::to_value(&record).unwrap()["audit"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["status"].clone())
        .collect();
    assert_eq!(
        states,
        json!(["queued", "running", "waiting", "running", "failed"])
            .as_array()
            .unwrap()
            .clone()
    );
    let wake = task("handoff-wake", "handoff-parent", "handoff_wake");
    let mut uncertain = task("uncertain-parent", "handoff-parent", "api");
    uncertain.status = "failed".into();
    uncertain.completed_at = Some(END.into());
    uncertain.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    db.upsert_task(&uncertain).await.unwrap();
    assert!(db.pending_handoff_sessions().await.unwrap().is_empty());
    assert!(db.handoff_batch("handoff-parent").await.unwrap().is_empty());
    assert!(!db
        .admit_handoff_wake(&wake, &pending, "batch", "digest")
        .await
        .unwrap());
    db.acknowledge_uncertain("handoff-parent", &uncertain.id, "checked")
        .await
        .unwrap();
    assert_eq!(db.handoff_batch("handoff-parent").await.unwrap(), pending);
    assert!(db
        .admit_handoff_wake(&wake, &pending, "batch", "digest")
        .await
        .unwrap());
    db.cancel_task(&wake.id, END).await.unwrap();
    assert!(!db
        .admit_handoff_wake(&wake, &pending, "batch", "digest")
        .await
        .unwrap());
    assert!(db.pending_handoff_sessions().await.unwrap().is_empty());

    let mut team = task("workflow", "handoff-parent", "team-workflow");
    team.session_id = None;
    team.kind = "team".into();
    db.enqueue_task(&team, None).await.unwrap();
    let link = Admission {
        goal: None,
        parent: Some((team.id, REQUEST_CANCEL.into())),
    };
    for step in ["handoff-step1", "handoff-step2"] {
        let prompt = task(step, step, "team-workflow");
        db.admit_task(&prompt, Some((step, "digest")), &link)
            .await
            .unwrap();
        db.cancel_task(step, END).await.unwrap();
    }
    let first = db.handoffs("handoff-step1").await.unwrap().pop().unwrap();
    let second = db.handoffs("handoff-step2").await.unwrap().pop().unwrap();
    assert_eq!(second.parent_handoff_id, Some(first.handoff_id));
    assert_eq!(second.root_id, first.root_id);
    assert_eq!(second.depth, 1);
    // A workflow has a run but no chat. Returning to its first agent fails
    // the step without inventing a chat message, a child run or a wake.
    let third = task("handoff-step3", "handoff-step1", "team-workflow");
    let error = db
        .admit_task(&third, Some(("again", "digest")), &link)
        .await
        .unwrap_err();
    let PersistError::HandoffReturned { handoff_id, reason } = error else {
        panic!("unexpected workflow error: {error}");
    };
    assert_eq!(reason, ReturnReason::Ancestor);
    let declined = db.handoff(&handoff_id).await.unwrap().unwrap();
    assert!(declined.returned_to.is_none() && declined.result_ref.is_none());
    assert!(db.get_task(&third.id).await.unwrap().is_none());
    assert!(db.pending_handoff_sessions().await.unwrap().is_empty());
}

#[tokio::test]
async fn sqlite_handoff_contract() {
    contract(&SqliteStore::open_memory().unwrap()).await;
}

#[tokio::test]
#[ignore = "requires an isolated disposable PostgreSQL database"]
async fn postgres_handoff_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    contract(&PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap()).await;
}

async fn session(db: &dyn Store, id: &str, agent: &str) {
    db.upsert_session(&SessionRecord {
        id: id.into(),
        agent_id: agent.into(),
        status: "open".into(),
        created_at: START.into(),
        updated_at: START.into(),
        closed_at: None,
    })
    .await
    .unwrap();
}

async fn delegate(
    db: &dyn Store,
    source: &str,
    target: &str,
    agent: &str,
    key: &str,
    at: &str,
) -> Result<(), PersistError> {
    let mut child = task(key, target, "subagent");
    child.agent_id = agent.into();
    child.created_at = at.into();
    let new = NewHandoff {
        source_session_id: source.into(),
        source_run_id: None,
        key: key.into(),
        checkpoint: RunCheckpoint {
            key: format!("index-{key}"),
            revision: 0,
            value: json!({}),
        },
    };
    db.admit_handoff(&child, &Admission::default(), &new, "digest")
        .await
}

async fn refused(
    db: &dyn Store,
    key: &str,
    result: Result<(), PersistError>,
    expected: ReturnReason,
) {
    let Err(PersistError::HandoffReturned { reason, handoff_id }) = result else {
        panic!("unexpected admission: {result:?}");
    };
    assert_eq!(reason, expected);
    assert!(db.get_task(key).await.unwrap().is_none());
    assert_eq!(db.settings(&format!("index-{key}")).await.unwrap().0, 0);
    let item = db.handoff(&handoff_id).await.unwrap().unwrap();
    assert_eq!(item.returned_to.as_deref(), Some("main"));
    assert!(item.target_run_id.is_empty());
    assert_eq!(item.audit.len(), 1);
    assert_eq!(json!(item)["audit"][0]["return_reason"], json!(expected));
    let note = db
        .message_content("main", item.result_ref.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(note.contains(&expected.to_string()));
}

#[tokio::test]
async fn depth_and_ancestor_returns_are_durable_without_children_or_checkpoint_changes() {
    let db = &SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(db, "main", "a").await;
    let mut source = "main";
    for target in ["b", "c", "d", "e"] {
        session(db, target, target).await;
        delegate(db, source, target, target, target, START)
            .await
            .unwrap();
        source = target;
    }
    for (key, from, to, agent, reason) in [
        ("deep", "e", "f", "f", ReturnReason::DepthLimit),
        ("session", "c", "main", "different", ReturnReason::Ancestor),
        ("agent", "c", "fresh", "a", ReturnReason::Ancestor),
        ("empty", "b", "unknown", "  ", ReturnReason::MissingOwner),
    ] {
        for _ in 0..2 {
            refused(
                db,
                key,
                delegate(db, from, to, agent, key, START).await,
                reason,
            )
            .await;
        }
    }
    assert_eq!(db.list_tasks().await.unwrap().len(), 4);
    assert_eq!(db.list_messages("main").await.unwrap().len(), 4);
    assert_eq!(db.handoff_batch("main").await.unwrap().len(), 4);
    assert!(db.handoff_batch("c").await.unwrap().is_empty());
}

#[tokio::test]
async fn pair_counts_repeated_followups_and_fresh_sessions_in_one_tree_only() {
    let db = &SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    for id in ["main", "b", "c", "other"] {
        session(db, id, id).await;
    }
    for key in ["one", "two", "three"] {
        session(db, key, "c").await;
        delegate(db, "main", "b", "b", key, START).await.unwrap();
        delegate(db, "b", key, "c", &format!("nested-{key}"), START)
            .await
            .unwrap();
    }
    for (from, to, agent, key) in [("main", "b", "b", "four"), ("b", "c", "c", "nested-four")] {
        refused(
            db,
            key,
            delegate(db, from, to, agent, key, START).await,
            ReturnReason::RoundTripLimit,
        )
        .await;
    }
    delegate(db, "main", "other", "b", "independent", START)
        .await
        .unwrap();
}

#[tokio::test]
async fn root_window_counts_admissions_across_siblings_and_expires_without_replaying_a_refusal() {
    let db = &SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(db, "main", "a").await;
    session(db, "b", "b").await;
    delegate(db, "main", "b", "b", "initial", START)
        .await
        .unwrap();
    for i in 1..=15 {
        let id = format!("sibling-{i}");
        session(db, &id, &id).await;
        delegate(db, "b", &id, &id, &id, START).await.unwrap();
    }
    let later = "2010-01-01T00:10:00Z";
    for at in [END, later] {
        refused(
            db,
            "blocked",
            delegate(db, "sibling-1", "beyond", "x", "blocked", at).await,
            ReturnReason::TotalLimit,
        )
        .await;
    }
    session(db, "next", "next").await;
    delegate(db, "sibling-1", "next", "next", "next", later)
        .await
        .unwrap();
    assert_eq!(db.list_messages("main").await.unwrap().len(), 1);
}
