use super::*;

#[tokio::test]
async fn a_source_label_cannot_claim_the_dispatcher_cancellation_policy() {
    for (lane, source, expected) in [
        ("serial", "frontdesk_report", "source:frontdesk_report"),
        ("serial", "dispatcher", "source:dispatcher"),
        ("auto", "frontdesk_abcdef01", "source:frontdesk_abcdef01"),
        ("auto", "dispat!cher", "source:dispatcher"),
        ("auto", "desktop", "desktop"),
        ("serial", "frontdesk", "frontdesk"),
        ("serial", "dispatcher_extra", "dispatcher_extra"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let parent = f
            .api(
                "personal/acp/runs",
                json!({"lane":lane,"content":"execute","source":source}),
            )
            .await;
        let active = f.claim().await;
        assert_eq!(parent["id"], active.id);
        let session = active.session_id.as_deref().unwrap();
        assert_eq!(parent["lane_id"], format!("{session}:lane:{expected}"));
        let result = f
            .api(
                &format!("sessions/{session}/subagents/assign"),
                json!({"key":"sample","parent_run_id":active.id,
                "recipient":{"agent_id":"acp","task":"check","label":"child"}}),
            )
            .await;
        let child = result["children"][0]["run_id"].as_str().unwrap();
        let links = f.state.store.run_children(&active.id).await.unwrap();
        assert_eq!(
            links[0].on_parent_cancel, "request_cancel",
            "{lane} {source}"
        );
        f.api(
            &format!("personal/acp/runs/{}/steer", active.id),
            json!({"mode":"stop"}),
        )
        .await;
        let run = f.state.store.get_task(child).await.unwrap().unwrap();
        assert_eq!(run.status, "cancelled");
    }
}

#[tokio::test]
async fn stopping_a_personal_dispatcher_spares_managed_children_and_their_reports() {
    for lane in ["dispatcher", "frontdesk", "worker"] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let parent = if lane == "dispatcher" {
            let seed = f.run("acp", "initial task").await;
            f.finish(f.claim().await).await;
            f.api(
                &format!("personal/acp/runs/{seed}/steer"),
                json!({"note":"check progress"}),
            )
            .await
        } else {
            f.api(
                "personal/acp/runs",
                json!({"lane":lane,"content":"coordinate"}),
            )
            .await
        };
        let active = f.claim().await;
        assert_eq!(parent["id"], active.id);
        let session = active.session_id.as_deref().unwrap();
        let path = format!("sessions/{session}/subagents/assign");
        let mut children = Vec::new();
        for key in ["first", "second"] {
            let body = json!({
                "key":key, "parent_run_id":active.id,
                "recipient":{"agent_id":"acp","label":key,"task":"check sample"}
            });
            let child = f.api(&path, body.clone()).await["children"][0].clone();
            assert_eq!(
                f.api(&path, body).await["children"][0]["run_id"],
                child["run_id"]
            );
            children.push(child);
        }
        let links = f.state.store.run_children(&active.id).await.unwrap();
        assert_eq!(links.len(), 2);
        let cascades = lane == "worker";
        let policy = if cascades {
            "request_cancel"
        } else {
            "abandon"
        };
        assert!(links.iter().all(|link| link.on_parent_cancel == policy));
        f.api(
            &format!("personal/acp/runs/{}/steer", active.id),
            json!({"mode":"stop"}),
        )
        .await;
        for link in &links {
            let child = f.state.store.get_task(&link.run_id).await.unwrap().unwrap();
            assert_eq!(child.status, if cascades { "cancelled" } else { "queued" });
        }
        if cascades {
            continue;
        }
        let parent_id = session.to_owned();
        f.finish(active).await;
        let selected = children[0]["session_id"].as_str().unwrap();
        f.api(
            &format!("sessions/{parent_id}/subagents/{selected}/cancel"),
            json!({}),
        )
        .await;
        let sibling = f.claim().await;
        assert_eq!(sibling.id, children[1]["run_id"]);
        f.finish(sibling).await;
        let batch = f.state.store.handoff_batch(&parent_id).await.unwrap();
        assert_eq!(batch.len(), 2);
        for (child, status) in children.iter().zip(["cancelled", "completed"]) {
            assert!(batch.iter().any(|row| row.target_run_id == child["run_id"]
                && row.status == status
                && !row.result_ref.is_empty()));
        }
    }
}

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
