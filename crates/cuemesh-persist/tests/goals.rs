//! ADR 0007 goal contract: a goal bounds admission for its whole run tree, is
//! enforced at claim time, winds the tree down when a limit is reached, and
//! never kills a run that is already executing.
use cuemesh_core::{SessionRecord, TaskRecord, UsageRecord};
use cuemesh_persist::{GoalLimits, PersistError, SqliteStore, Store, ABANDON, REQUEST_CANCEL};
use serde_json::json;

const START: &str = "2011-01-01T00:00:00Z";
const LATER: &str = "2011-01-01T00:05:00Z";
const EXPIRE: &str = "2011-01-01T00:10:00Z";
const AFTER_DEADLINE: &str = "2011-01-01T01:00:00Z";

fn task(id: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id": id, "agent_id": "goal-agent", "kind": "prompt", "source": "test",
        "session_id": format!("ses_{id}"), "prompt": "work", "status": "queued",
        "attempts": 0, "max_attempts": 3, "run_after": START,
        "created_at": START, "updated_at": START
    }))
    .unwrap()
}

async fn store(ids: &[&str]) -> SqliteStore {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    for id in ids {
        store
            .upsert_session(&SessionRecord {
                id: format!("ses_{id}"),
                agent_id: "goal-agent".into(),
                status: "open".into(),
                created_at: START.into(),
                updated_at: START.into(),
                closed_at: None,
            })
            .await
            .unwrap();
        store.enqueue_task(&task(id), None).await.unwrap();
    }
    store
}

async fn status(store: &SqliteStore, id: &str) -> String {
    store.get_task(id).await.unwrap().unwrap().status
}

/// Claim the next runnable task and complete it, recording `tokens` of usage.
async fn run_one(store: &SqliteStore, tokens: i64) -> Option<String> {
    let mut claimed = store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()?;
    claimed.status = "completed".into();
    claimed.updated_at = LATER.into();
    claimed.completed_at = Some(LATER.into());
    let usage = UsageRecord {
        id: format!("usage_{}", claimed.id),
        session_id: claimed.session_id.clone(),
        agent_id: "goal-agent".into(),
        provider: "test".into(),
        model: "test".into(),
        source: "prompt".into(),
        input_tokens: tokens,
        output_tokens: 0,
        input_bytes: 0,
        output_bytes: 0,
        cost_micros: 0,
        created_at: LATER.into(),
    };
    assert!(store
        .finish_claimed_task(&claimed, None, Some(&usage))
        .await
        .unwrap());
    Some(claimed.id)
}

fn limits(runs: Option<i64>, tokens: Option<i64>, deadline: Option<&str>) -> GoalLimits {
    GoalLimits {
        max_runs: runs,
        max_total_tokens: tokens,
        max_cost_micros: None,
        deadline: deadline.map(str::to_owned),
    }
}

#[tokio::test]
async fn max_runs_stops_admission_and_winds_the_tree_down() {
    let store = store(&["root", "a", "b", "c"]).await;
    for child in ["a", "b", "c"] {
        store
            .link_run(child, "root", REQUEST_CANCEL, START)
            .await
            .unwrap();
    }
    store
        .set_goal("root", "ship it", &limits(Some(2), None, None), START)
        .await
        .unwrap();

    // Two runs fit the budget.
    assert!(run_one(&store, 10).await.is_some());
    assert!(run_one(&store, 10).await.is_some());
    // The third is refused at claim time, and the rest of the tree is stopped.
    assert!(run_one(&store, 10).await.is_none());
    let remaining = ["root", "a", "b", "c"];
    let mut stopped = 0;
    for id in remaining {
        let task = store.get_task(id).await.unwrap().unwrap();
        if task.status == "cancelled" {
            stopped += 1;
        }
    }
    assert_eq!(stopped, 2, "the two unadmitted runs are cancelled");

    let (goal, used) = store.goal_for_run("c").await.unwrap().unwrap();
    assert_eq!(goal.status, "exhausted");
    assert_eq!(goal.stop_reason.as_deref(), Some("max_runs"));
    assert_eq!(used.runs, 2, "a refused run is not counted as admitted");
}

#[tokio::test]
async fn the_refused_run_carries_the_limit_that_stopped_it() {
    let store = store(&["root", "child"]).await;
    store
        .link_run("child", "root", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .set_goal("root", "", &limits(None, Some(100), None), START)
        .await
        .unwrap();
    assert!(run_one(&store, 150).await.is_some());
    assert!(run_one(&store, 1).await.is_none());

    let refused = ["root", "child"]
        .into_iter()
        .map(|id| futures_lite_get(&store, id));
    let mut reasons = Vec::new();
    for future in refused {
        if let Some(error) = future.await {
            reasons.push(error);
        }
    }
    assert!(
        reasons.iter().any(|e| e == "goal_limit:max_total_tokens"),
        "{reasons:?}"
    );
}

async fn futures_lite_get(store: &SqliteStore, id: &str) -> Option<String> {
    store.get_task(id).await.unwrap().unwrap().last_error
}

#[tokio::test]
async fn a_deadline_stops_the_tree_without_counting_usage() {
    let store = store(&["root"]).await;
    store
        .set_goal(
            "root",
            "",
            &limits(None, None, Some("2011-01-01T00:01:00Z")),
            START,
        )
        .await
        .unwrap();
    // LATER (00:05) is past the 00:01 deadline.
    assert!(run_one(&store, 1).await.is_none());
    assert_eq!(status(&store, "root").await, "cancelled");
    let (goal, _) = store.goal_for_run("root").await.unwrap().unwrap();
    assert_eq!(goal.stop_reason.as_deref(), Some("deadline"));
}

#[tokio::test]
async fn a_running_run_is_never_killed_by_a_limit() {
    let store = store(&["root", "child"]).await;
    store
        .link_run("child", "root", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .set_goal("root", "", &limits(Some(1), None, None), START)
        .await
        .unwrap();
    // The root is admitted and is still executing when the child is claimed.
    let running = store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert!(store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .is_none());
    // The executing run is asked to stop cooperatively, not terminated.
    assert_eq!(status(&store, &running.id).await, "cancel_requested");
}

#[tokio::test]
async fn an_abandon_subtree_still_counts_against_the_goal() {
    // Abandon decides who survives a cancel, not who pays.
    let store = store(&["root", "kept", "kept_child"]).await;
    store
        .link_run("kept", "root", ABANDON, START)
        .await
        .unwrap();
    store
        .link_run("kept_child", "kept", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .set_goal("root", "", &limits(Some(1), None, None), START)
        .await
        .unwrap();
    assert!(run_one(&store, 1).await.is_some());
    assert!(run_one(&store, 1).await.is_none());
    let (goal, used) = store.goal_for_run("kept_child").await.unwrap().unwrap();
    assert_eq!(goal.status, "exhausted");
    assert_eq!(used.runs, 1);
}

#[tokio::test]
async fn goals_are_validated_idempotent_and_root_only() {
    let store = store(&["root", "child"]).await;
    store
        .link_run("child", "root", REQUEST_CANCEL, START)
        .await
        .unwrap();
    let first = store
        .set_goal("root", "ship", &limits(Some(5), None, None), START)
        .await
        .unwrap();
    assert_eq!(
        store
            .set_goal("root", "ship", &limits(Some(5), None, None), LATER)
            .await
            .unwrap(),
        first,
        "repeating the same goal is a no-op"
    );
    assert!(matches!(
        store
            .set_goal("root", "ship", &limits(Some(6), None, None), LATER)
            .await
            .unwrap_err(),
        PersistError::Conflict(_)
    ));
    assert!(matches!(
        store
            .set_goal("child", "", &limits(Some(1), None, None), START)
            .await
            .unwrap_err(),
        PersistError::InvalidInput(_)
    ));
    for bad in [
        limits(Some(0), None, None),
        limits(None, Some(-1), None),
        limits(None, None, Some("tomorrow")),
    ] {
        assert!(matches!(
            store.set_goal("root", "", &bad, START).await.unwrap_err(),
            PersistError::InvalidInput(_) | PersistError::Conflict(_)
        ));
    }
    assert!(matches!(
        store
            .set_goal("missing", "", &limits(Some(1), None, None), START)
            .await
            .unwrap_err(),
        PersistError::NotFound(_)
    ));
    assert!(store.goal_for_run("child").await.unwrap().is_some());
    let _ = AFTER_DEADLINE;
}
