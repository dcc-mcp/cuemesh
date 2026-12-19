use super::*;

#[tokio::test]
async fn forward_replays_unconfirmed_receipt_but_fences_new_keys() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "background").await;
    let mut run = f.claim().await;
    let path = format!("personal/codex/runs/{id}/steer");
    let body = json!({"mode":"forward", "note":"adjust", "idempotency_key":"retry"});
    let first = f.api(&path, body.clone()).await;
    let reserved = f.state.store.reserve_input(&run).await.unwrap().unwrap();
    assert_eq!(first["input_id"], reserved.id);
    run.status = "failed".into();
    run.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    run.updated_at = now();
    run.completed_at = Some(now());
    assert!(f
        .state
        .store
        .finish_claimed_task(&run, None, None)
        .await
        .unwrap());
    let retry = f.api(&path, body).await;
    assert_eq!(retry["input_id"], first["input_id"]);
    assert_eq!(retry["reason"], "provider_outcome_unconfirmed");
    let new = f
        .api(
            &path,
            json!({"mode":"forward", "note":"new", "idempotency_key":"new"}),
        )
        .await;
    assert_eq!(new["reason"], "needs_reconciliation");
    assert!(new.get("input_id").is_none());
}

#[tokio::test]
async fn exhausted_worker_goal_does_not_block_dispatcher_questions() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("acp", "background").await;
    let limits = cuemesh_persist::GoalLimits {
        max_runs: Some(1),
        ..Default::default()
    };
    f.state
        .store
        .set_goal(&id, "one run", &limits, &now())
        .await
        .unwrap();
    f.finish(f.claim().await).await;
    let path = format!("personal/acp/runs/{id}/steer");
    let result = f.api(&path, json!({"note":"what happened?"})).await;
    let dispatcher = f.claim().await;
    assert_eq!(result["id"], dispatcher.id);
    assert!(f
        .state
        .store
        .run_parent(&dispatcher.id)
        .await
        .unwrap()
        .is_none());
    assert!(dispatcher.prompt.contains(&id));
}

#[tokio::test]
async fn busy_snapshot_keeps_the_running_dispatcher_outside_the_preview_limit() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("acp", "background").await;
    let path = format!("personal/acp/runs/{id}/steer");
    f.claim().await;
    f.api(&path, json!({"note":"progress?"})).await;
    let dispatcher = f.claim().await;
    let session = dispatcher.session_id.as_deref().unwrap();
    for i in 0..65 {
        let mut worker = dispatcher.clone();
        worker.id = format!("worker-{i}");
        worker.thread_id = Some(format!("{session}:lane:worker_{i}"));
        worker.prompt = "长".repeat(100);
        worker.updated_at = timestamp_after_seconds(1);
        f.state.store.upsert_task(&worker).await.unwrap();
    }
    let (recipient, previews) = f
        .state
        .store
        .dispatcher_snapshot(session, "acp")
        .await
        .unwrap();
    assert_eq!(recipient.unwrap().id, dispatcher.id);
    assert_eq!(previews.len(), 64);
    let expected = "长".repeat(88);
    assert!(previews.iter().all(|item| item["preview"] == expected));
}
