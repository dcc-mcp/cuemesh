//! ADR 0006 lineage contract: explicit cancellation reaches `request_cancel`
//! descendants in one transaction, `abandon` subtrees survive, a parent that
//! merely finishes leaves its children alone, and links cannot form cycles.
use cuemesh_core::{SessionRecord, TaskRecord};
use cuemesh_persist::{PersistError, SqliteStore, Store, ABANDON, REQUEST_CANCEL};
use serde_json::json;

const START: &str = "2011-01-01T00:00:00Z";
const LATER: &str = "2011-01-01T00:05:00Z";
const EXPIRE: &str = "2011-01-01T00:10:00Z";

fn task(id: &str, run_after: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id": id, "agent_id": "tree-agent", "kind": "prompt", "source": "test",
        "session_id": format!("ses_{id}"), "prompt": "work", "status": "queued",
        "attempts": 0, "max_attempts": 1, "run_after": run_after,
        "created_at": START, "updated_at": START
    }))
    .unwrap()
}

async fn store(ids: &[(&str, &str)]) -> SqliteStore {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    for (id, run_after) in ids {
        store
            .upsert_session(&SessionRecord {
                id: format!("ses_{id}"),
                agent_id: "tree-agent".into(),
                status: "open".into(),
                created_at: START.into(),
                updated_at: START.into(),
                closed_at: None,
            })
            .await
            .unwrap();
        store
            .enqueue_task(&task(id, run_after), None)
            .await
            .unwrap();
    }
    store
}

async fn status(store: &SqliteStore, id: &str) -> String {
    store.get_task(id).await.unwrap().unwrap().status
}

#[tokio::test]
async fn cancelling_a_parent_reaches_request_cancel_descendants_only() {
    let store = store(&[
        ("parent", START),
        ("child", START),
        ("grandchild", START),
        ("abandoned", START),
        ("below_abandoned", START),
    ])
    .await;
    store
        .link_run("child", "parent", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .link_run("grandchild", "child", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .link_run("abandoned", "parent", ABANDON, START)
        .await
        .unwrap();
    store
        .link_run("below_abandoned", "abandoned", REQUEST_CANCEL, START)
        .await
        .unwrap();

    store.cancel_task("parent", LATER).await.unwrap().unwrap();

    assert_eq!(status(&store, "parent").await, "cancelled");
    assert_eq!(status(&store, "child").await, "cancelled");
    assert_eq!(status(&store, "grandchild").await, "cancelled");
    // An abandon edge stops the walk: that subtree outlives the cancel.
    assert_eq!(status(&store, "abandoned").await, "queued");
    assert_eq!(status(&store, "below_abandoned").await, "queued");
}

#[tokio::test]
async fn a_running_child_is_asked_to_stop_cooperatively() {
    let store = store(&[("parent", LATER), ("child", START)]).await;
    store
        .link_run("child", "parent", REQUEST_CANCEL, START)
        .await
        .unwrap();
    let claimed = store
        .claim_next_task(START, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, "child");

    store.cancel_task("parent", LATER).await.unwrap();

    // Like Temporal's REQUEST_CANCEL: the worker observes and finishes the stop.
    assert_eq!(status(&store, "child").await, "cancel_requested");
    assert_eq!(status(&store, "parent").await, "cancelled");
}

#[tokio::test]
async fn a_parent_that_finishes_does_not_touch_its_children() {
    let store = store(&[("parent", START), ("child", LATER)]).await;
    store
        .link_run("child", "parent", REQUEST_CANCEL, START)
        .await
        .unwrap();
    let mut parent = store
        .claim_next_task(START, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.id, "parent");
    parent.status = "completed".into();
    parent.updated_at = LATER.into();
    parent.completed_at = Some(LATER.into());
    assert!(store
        .finish_claimed_task(&parent, None, None)
        .await
        .unwrap());

    // Delegated work normally outlives the turn that delegated it.
    assert_eq!(status(&store, "child").await, "queued");
}

#[tokio::test]
async fn repeating_a_cancel_repairs_an_interrupted_one() {
    let store = store(&[("parent", START), ("child", START)]).await;
    store.cancel_task("parent", START).await.unwrap();
    // A child linked after the parent was cancelled (or missed by an interrupted
    // cascade) is reached by cancelling the parent again.
    store
        .link_run("child", "parent", REQUEST_CANCEL, START)
        .await
        .unwrap();
    assert_eq!(status(&store, "child").await, "queued");
    store.cancel_task("parent", LATER).await.unwrap();
    assert_eq!(status(&store, "child").await, "cancelled");
}

#[tokio::test]
async fn links_are_idempotent_acyclic_and_single_parent() {
    let store = store(&[("a", START), ("b", START), ("c", START)]).await;
    let first = store
        .link_run("b", "a", REQUEST_CANCEL, START)
        .await
        .unwrap();
    // The same link again is a no-op, so a retried admission stays idempotent.
    assert_eq!(
        store
            .link_run("b", "a", REQUEST_CANCEL, LATER)
            .await
            .unwrap(),
        first
    );
    assert!(matches!(
        store
            .link_run("b", "c", REQUEST_CANCEL, START)
            .await
            .unwrap_err(),
        PersistError::Conflict(_)
    ));
    store
        .link_run("c", "b", REQUEST_CANCEL, START)
        .await
        .unwrap();
    assert!(matches!(
        store
            .link_run("a", "c", REQUEST_CANCEL, START)
            .await
            .unwrap_err(),
        PersistError::Conflict(_)
    ));
    assert!(matches!(
        store
            .link_run("a", "a", REQUEST_CANCEL, START)
            .await
            .unwrap_err(),
        PersistError::InvalidInput(_)
    ));
    assert!(matches!(
        store
            .link_run("a", "missing", REQUEST_CANCEL, START)
            .await
            .unwrap_err(),
        PersistError::NotFound(_)
    ));
    assert!(matches!(
        store
            .link_run("a", "b", "terminate", START)
            .await
            .unwrap_err(),
        PersistError::InvalidInput(_)
    ));

    let children = store.run_children("a").await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].run_id, "b");
    assert_eq!(
        store.run_parent("c").await.unwrap().unwrap().parent_run_id,
        "b"
    );
    assert!(store.run_parent("a").await.unwrap().is_none());
}
