use super::*;

#[tokio::test]
async fn failed_deletion_keeps_wecom_connector_running() {
    let (_tmp, state) = crate::personal::tests::pairing_test_state().await;
    let root = workspace_root(&state, "lead");
    ensure_workspace_dirs(&root).unwrap();
    fs::write(root.join("wecom_installations.json"), "[").unwrap();
    let id = Uuid::new_v4().to_string();
    let key = runtime_key("lead", &id);
    live_registry().lock().unwrap().insert(
        key.clone(),
        LiveWecomEntry {
            handle: tokio::spawn(std::future::pending()),
            status: WecomRuntimeStatus::default(),
        },
    );
    let result = delete_wecom_installation(State(state), Path(("lead".into(), id))).await;
    let entry = live_registry().lock().unwrap().remove(&key).unwrap();
    assert!(result.is_err());
    assert!(!entry.handle.is_finished());
    assert_eq!(
        fs::read_to_string(root.join("wecom_installations.json")).unwrap(),
        "["
    );
    entry.handle.abort();
}
