//! Exercise the actual prompt builders and the public history endpoint against
//! the same synthetic session. No provider or external account is involved.
use super::*;

#[tokio::test]
async fn prior_dcc_sources_do_not_follow_a_conversation_to_another_host() {
    let f = Fixture::new("claude-cli").await;
    let mut own = panel();
    own["attrs"]["scene"] = json!("same-scene");
    own["attrs"]["requested_dcc_skill"] = json!("maya-scene");
    let other = json!({
        "kind":"dcc","app":"maya","host":"old-host","origin_source":"maya",
        "attrs":{"gateway_session":B,"instance_id":B,"dcc_lock":B,"pid":PID+1,
            "target_online":true,"scene":"old-scene","file":"old-file.ma",
            "selection":["old-node"],"turn_context":"old-turn",
            "requested_dcc_skill":"old-skill","dcc_refs":["old-host"]}
    });
    let browser = json!({"kind":"browser","app":"docs","attrs":{"url":"https://example.invalid"}});
    let mut reused = own.clone();
    reused["attrs"]["pid"] = json!(PID + 1);
    reused["attrs"]["scene"] = json!("reused-pid");
    let mut contradictory = own.clone();
    contradictory["attrs"]["instance_id"] = json!(B);
    let mut legacy = own.clone();
    legacy["attrs"] = json!({"gateway_session":B,"pid":PID+1,"scene":"old-legacy"});
    legacy.as_object_mut().unwrap().remove("origin_source");
    for (id, role, context) in [
        ("foreign", "user", other.clone()),
        ("answer", "assistant", other.clone()),
        ("own", "user", own.clone()),
        ("browser", "user", browser.clone()),
        ("reused", "user", reused),
        ("conflict", "assistant", contradictory),
        ("legacy", "user", legacy),
        ("cutoff", "user", panel()),
        ("future", "assistant", panel()),
    ] {
        let mut message =
            crate::conversations::message_record(&f.session, role, &format!("body-{id}"));
        message.id = id.into();
        message.context = Some(context);
        f.state.store.append_message(&message).await.unwrap();
    }
    let raw = f.state.store.list_messages(&f.session).await.unwrap();
    assert!(crate::prompt_with_history(&raw, "current").contains(B));
    assert!(crate::claude_prompt_blocks(&raw, "current")
        .to_string()
        .contains(B));
    let mut task = f.claim(false).await;
    let history = crate::task_checkpoints::history(&f.state, &task, &f.session, "cutoff")
        .await
        .unwrap();
    assert_eq!(history.len(), 7);
    for prompt in [
        crate::prompt_with_history(&history, "current"),
        crate::claude_prompt_blocks(&history, "current").to_string(),
    ] {
        for forbidden in [
            B,
            "old-host",
            "old-scene",
            "old-file.ma",
            "old-node",
            "old-turn",
            "old-skill",
            "reused-pid",
            "old-legacy",
            "body-cutoff",
            "body-future",
        ] {
            assert!(!prompt.contains(forbidden), "foreign metadata: {forbidden}");
        }
        for expected in [
            "body-foreign",
            "body-answer",
            "body-own",
            "body-browser",
            "body-reused",
            "body-conflict",
            "body-legacy",
            "current",
            A,
            "same-scene",
            "maya-scene",
            "https://example.invalid",
        ] {
            assert!(prompt.contains(expected), "missing: {expected}");
        }
    }
    assert!(history[5].context.is_none());
    assert_eq!(history[2].context.as_ref(), Some(&own));
    assert_eq!(history[3].context.as_ref(), Some(&browser));

    // Switching back recovers B's context. An unbound Desktop turn has no DCC target.
    task.context = Some(other);
    let switched = crate::task_checkpoints::history(&f.state, &task, &f.session, "cutoff")
        .await
        .unwrap();
    assert_eq!(
        switched[0].context.as_ref().unwrap()["attrs"]["scene"],
        "old-scene"
    );
    assert!(switched[2].context.is_none());
    let mut different_app = panel();
    different_app["app"] = json!("blender");
    different_app["origin_source"] = json!("blender");
    task.context = Some(different_app);
    let other_app = crate::task_checkpoints::history(&f.state, &task, &f.session, "cutoff")
        .await
        .unwrap();
    assert!(other_app[2].context.is_none());
    task.context = Some(json!({"kind":"other","app":"desktop","attrs":{}}));
    let plain = crate::task_checkpoints::history(&f.state, &task, &f.session, "cutoff")
        .await
        .unwrap();
    assert_eq!(plain[3].context.as_ref(), Some(&browser));
    assert!(plain
        .iter()
        .filter(|row| row.id != "browser")
        .all(|row| row.context.is_none()));

    let request = Request::get(format!("/api/v1/sessions/{}/messages", f.session))
        .body(Body::empty())
        .unwrap();
    let response = router(f.state.clone()).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let display: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(display["messages"].as_array().unwrap().len(), 9);
    assert_eq!(
        display["messages"][0]["context"]["attrs"]["gateway_session"],
        B
    );
    assert_eq!(
        display["messages"][1]["context"]["attrs"]["selection"][0],
        "old-node"
    );
    assert_eq!(display["messages"][2]["context"], own);
}

#[tokio::test]
async fn rewind_scopes_metadata_after_applying_the_original_transcript_cutoff() {
    use cuemesh_persist::task_checkpoints::RewindRequest;

    let f = Fixture::new("claude-cli").await;
    let store = &f.state.store;
    let mut foreign = crate::conversations::message_record(&f.session, "user", "earlier");
    foreign.context = Some(json!({"kind":"dcc","app":"maya","attrs":{
        "gateway_session":B,"pid":PID,"scene":"other-scene"
    }}));
    store.append_message(&foreign).await.unwrap();
    let mut local = crate::conversations::message_record(&f.session, "assistant", "answer");
    local.context = Some(panel());
    store.append_message(&local).await.unwrap();
    let original = f.claim(false).await;
    let mut current = crate::conversations::message_record(&f.session, "user", &original.prompt);
    current.id = format!("msg_{}_user", original.id);
    current.context = original.context.clone();
    assert!(store
        .prepare_prompt_attempt(&original, &current)
        .await
        .unwrap());
    assert!(store
        .start_prompt_attempt(&original, &current)
        .await
        .unwrap());
    let page = store.task_checkpoints(&original.id, 0, 5).await.unwrap();
    let receipt = store
        .rewind_task(RewindRequest {
            task_id: original.id,
            checkpoint_id: page.checkpoints[0].checkpoint_id.clone(),
            key_digest: "test-rewind".into(),
            new_run_id: "rewind_fixture".into(),
            at: now(),
        })
        .await
        .unwrap();
    let restored = store.get_task(&receipt.attempt_id).await.unwrap().unwrap();
    let history = crate::task_checkpoints::history(&f.state, &restored, &f.session, "unused")
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].content, "earlier");
    assert!(history[0].context.is_none());
    assert_eq!(history[1].context, local.context);
    assert_eq!(
        store
            .rewind_history(&restored.id, &f.session)
            .await
            .unwrap()[0]
            .context,
        foreign.context
    );
}
