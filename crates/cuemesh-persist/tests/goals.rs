//! ADR 0007 goal contract: a goal bounds admission for its whole run tree, is
//! enforced at claim time, winds the tree down when a limit is reached, and
//! never kills a run that is already executing.
use cuemesh_core::{SessionRecord, TaskRecord, UsageRecord};
use cuemesh_persist::{
    Admission, GoalLimits, PersistError, SqliteStore, Store, ABANDON, REQUEST_CANCEL,
};

fn bounded(objective: &str, limits: GoalLimits) -> Admission {
    Admission {
        goal: Some((objective.into(), limits)),
        parent: None,
    }
}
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
        measurement: Default::default(),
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
    // The executing run is left alone: no cancel request that would make its
    // worker abort, and its output and usage are kept when it finishes.
    assert_eq!(status(&store, &running.id).await, "running");
    let other = if running.id == "root" {
        "child"
    } else {
        "root"
    };
    assert_eq!(status(&store, other).await, "cancelled");
    let mut done = running.clone();
    done.status = "completed".into();
    done.updated_at = LATER.into();
    done.completed_at = Some(LATER.into());
    let usage = UsageRecord {
        measurement: Default::default(),
        id: "usage_running".into(),
        session_id: done.session_id.clone(),
        agent_id: "goal-agent".into(),
        provider: "test".into(),
        model: "test".into(),
        source: "prompt".into(),
        input_tokens: 42,
        output_tokens: 0,
        input_bytes: 0,
        output_bytes: 0,
        cost_micros: 0,
        created_at: LATER.into(),
    };
    assert!(store
        .finish_claimed_task(&done, None, Some(&usage))
        .await
        .unwrap());
    assert_eq!(status(&store, &running.id).await, "completed");
    let (goal, used) = store.goal_for_run("root").await.unwrap().unwrap();
    assert_eq!(goal.status, "exhausted");
    assert_eq!(
        used.total_tokens, 42,
        "the finished turn's usage is recorded"
    );
}

#[tokio::test]
async fn usage_covers_a_tree_larger_than_one_walk() {
    // A budget read from part of a tree would let the omitted runs through.
    let store = store(&["root"]).await;
    let children = 1001;
    for n in 0..children {
        let mut child = task("root");
        child.id = format!("wide_{n}");
        child.status = "completed".into();
        child.attempts = 1;
        child.lease_generation = 1;
        store.upsert_task(&child).await.unwrap();
        store
            .link_run(&child.id, "root", REQUEST_CANCEL, START)
            .await
            .unwrap();
    }
    store
        .set_goal("root", "", &limits(Some(5000), None, None), START)
        .await
        .unwrap();
    let (_, used) = store.goal_for_run("root").await.unwrap().unwrap();
    assert_eq!(used.runs, children);
}

#[tokio::test]
async fn a_deferred_team_run_still_counts_as_admitted() {
    // Deferral gives the attempt back; it does not give the budget back.
    // Claim order is (run_after, created_at, id): "lead" sorts before "worker".
    let store = store(&["lead", "worker"]).await;
    let mut team = task("lead");
    team.kind = "team".into();
    store.upsert_task(&team).await.unwrap();
    store
        .link_run("worker", "lead", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .set_goal("lead", "", &limits(Some(1), None, None), START)
        .await
        .unwrap();
    let claimed = store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, "lead");
    assert!(store
        .defer_team_task(&claimed, LATER, AFTER_DEADLINE)
        .await
        .unwrap());
    assert_eq!(store.get_task("lead").await.unwrap().unwrap().attempts, 0);
    let (_, used) = store.goal_for_run("lead").await.unwrap().unwrap();
    assert_eq!(used.runs, 1);
    // The child would be a second admitted run.
    assert!(store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .is_none());
    assert_eq!(status(&store, "worker").await, "cancelled");
}

#[tokio::test]
async fn a_leaf_far_below_the_root_still_finds_the_root_goal() {
    // Stopping the upward walk early would return an ancestor without a goal.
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
    let mut root = store.get_task("root").await.unwrap().unwrap();
    root.status = "completed".into();
    store.upsert_task(&root).await.unwrap();
    let mut parent = "root".to_string();
    for n in 0..1100 {
        let mut run = task("root");
        run.id = format!("deep_{n}");
        run.status = if n == 1099 { "queued" } else { "completed" }.into();
        store.upsert_task(&run).await.unwrap();
        store
            .link_run(&run.id, &parent, REQUEST_CANCEL, START)
            .await
            .unwrap();
        parent = run.id;
    }
    let (goal, _) = store.goal_for_run(&parent).await.unwrap().unwrap();
    assert_eq!(goal.root_run_id, "root");
    assert!(store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .is_none());
    let refused = store.get_task(&parent).await.unwrap().unwrap();
    assert_eq!(refused.last_error.as_deref(), Some("goal_limit:deadline"));
}

#[tokio::test]
async fn roots_that_share_a_session_do_not_pay_for_each_other() {
    let store = store(&["a"]).await;
    let mut b = task("b");
    b.session_id = Some("ses_a".into());
    store.enqueue_task(&b, None).await.unwrap();
    store
        .set_goal("b", "", &limits(None, Some(50), None), START)
        .await
        .unwrap();
    // "a" has no goal and spends 100 tokens in the shared session.
    assert_eq!(run_one(&store, 100).await.as_deref(), Some("a"));
    let (_, used) = store.goal_for_run("b").await.unwrap().unwrap();
    assert_eq!(used.total_tokens, 0);
    assert_eq!(run_one(&store, 10).await.as_deref(), Some("b"));
    let (goal, used) = store.goal_for_run("b").await.unwrap().unwrap();
    assert_eq!((goal.status.as_str(), used.total_tokens), ("active", 10));
}

#[tokio::test]
async fn an_admitted_team_run_resumes_after_its_children_use_the_budget() {
    // max_runs refuses a third distinct run, not the leader coming back.
    let store = store(&["lead", "worker"]).await;
    let mut team = task("lead");
    team.kind = "team".into();
    store.upsert_task(&team).await.unwrap();
    store
        .link_run("worker", "lead", REQUEST_CANCEL, START)
        .await
        .unwrap();
    store
        .set_goal("lead", "", &limits(Some(2), None, None), START)
        .await
        .unwrap();
    let claimed = store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, "lead");
    assert!(store.defer_team_task(&claimed, LATER, LATER).await.unwrap());
    // The worker (run_after START) is due before the deferred leader.
    assert_eq!(run_one(&store, 1).await.as_deref(), Some("worker"));
    let (_, used) = store.goal_for_run("lead").await.unwrap().unwrap();
    assert_eq!(used.runs, 2);
    let resumed = store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .expect("the leader resumes to collect its child's result");
    assert_eq!(resumed.id, "lead");
}

#[tokio::test]
async fn a_child_is_linked_in_the_transaction_that_admits_it() {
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
    let mut root = store.get_task("root").await.unwrap().unwrap();
    root.status = "completed".into();
    store.upsert_task(&root).await.unwrap();
    let admission = Admission {
        goal: None,
        parent: Some(("root".into(), REQUEST_CANCEL.into())),
    };
    let mut child = task("root");
    child.id = "linked_child".into();
    store
        .admit_task(&child, Some(("child-key", "fp")), &admission)
        .await
        .unwrap();
    // Linked as soon as it exists, so the first claim already sees the root's goal.
    assert_eq!(
        store
            .run_parent("linked_child")
            .await
            .unwrap()
            .unwrap()
            .parent_run_id,
        "root"
    );
    // A replay with another parent is a conflict, not a silent re-parent.
    let other = Admission {
        goal: None,
        parent: Some(("elsewhere".into(), REQUEST_CANCEL.into())),
    };
    assert!(store
        .admit_task(&child, Some(("child-key", "fp")), &other)
        .await
        .is_err());
    assert!(store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .is_none());
    let refused = store.get_task("linked_child").await.unwrap().unwrap();
    assert_eq!(refused.last_error.as_deref(), Some("goal_limit:deadline"));
}

#[tokio::test]
async fn a_run_and_its_goal_are_admitted_together() {
    let store = store(&[]).await;
    store
        .upsert_session(&SessionRecord {
            id: "ses_bounded".into(),
            agent_id: "goal-agent".into(),
            status: "open".into(),
            created_at: START.into(),
            updated_at: START.into(),
            closed_at: None,
        })
        .await
        .unwrap();
    // An invalid goal admits nothing: no unbounded run is left queued.
    assert!(matches!(
        store
            .admit_task(
                &task("bounded"),
                None,
                &bounded("", limits(Some(0), None, None))
            )
            .await
            .unwrap_err(),
        PersistError::InvalidInput(_)
    ));
    assert!(store.get_task("bounded").await.unwrap().is_none());
    // A valid goal is visible as soon as the run is.
    let past = limits(None, None, Some("2011-01-01T00:01:00Z"));
    store
        .admit_task(
            &task("bounded"),
            Some(("k", "fp")),
            &bounded("late", past.clone()),
        )
        .await
        .unwrap();
    // A replay with the same key and fingerprint is the same admission.
    let (_, created) = store
        .admit_task(
            &task("bounded"),
            Some(("k", "fp")),
            &bounded("late", past.clone()),
        )
        .await
        .unwrap();
    assert!(!created);
    // So the very first claim already sees the deadline.
    assert!(store
        .claim_next_task(LATER, EXPIRE, "worker")
        .await
        .unwrap()
        .is_none());
    let refused = store.get_task("bounded").await.unwrap().unwrap();
    assert_eq!(refused.last_error.as_deref(), Some("goal_limit:deadline"));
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

#[tokio::test]
async fn batch_admission_rolls_back_children_and_receipt_together() {
    let store = store(&["existing"]).await;
    let mut first = task("first");
    first.session_id = Some("ses_existing".into());
    let mut second = first.clone();
    second.id = "second".into();
    let root = (first, bounded("objective", GoalLimits::default()));
    let child = (second, Admission {
        parent: Some(("missing".into(), REQUEST_CANCEL.into())),
        goal: None,
    });
    let checkpoint = cuemesh_persist::RunCheckpoint {
        key: "batch".into(),
        revision: 0,
        value: json!({"root": "first"}),
    };
    let checkpoints = std::slice::from_ref(&checkpoint);
    assert!(store.commit_run_batch(&[root.clone(), child], checkpoints).await.is_err());
    assert_eq!(store.settings("batch").await.unwrap().0, 0);
    assert!(store.get_task("first").await.unwrap().is_none());
    assert!(store.get_task("second").await.unwrap().is_none());
    store.commit_run_batch(&[root], checkpoints).await.unwrap();
    assert!(matches!(
        store.commit_run_batch(&[], checkpoints).await,
        Err(PersistError::StaleRevision)
    ));
    assert_eq!(store.settings("batch").await.unwrap(), (1, checkpoint.value));
}
