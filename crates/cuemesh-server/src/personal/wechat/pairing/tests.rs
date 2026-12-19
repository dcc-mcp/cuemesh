use super::*;

fn pending() -> WechatScanSession {
    WechatScanSession {
        session_id: "scan".into(),
        agent_id: "lead".into(),
        bot_name: "bot".into(),
        base_url: String::new(),
        qr_id: String::new(),
        qr_code_url: String::new(),
        pending_verify_code: None,
        status: "pending".into(),
        created_epoch: 0,
        expires_epoch: 100,
        installation_id: None,
        error_reason: None,
        error_detail: None,
        generation: 0,
    }
}

#[test]
fn redirect_rejects_prior_confirmation_and_allows_a_fresh_poll() {
    let mut scan = pending();
    let sent = scan.generation;
    assert!(scan.apply_poll(sent, 95, |s| s
        .redirect("https://next.weixin.qq.com".into())));
    assert!(!scan.apply_poll(sent, 96, WechatScanSession::claim_confirmation));
    assert_eq!(scan.status, "scanned");
    assert_eq!(scan.base_url, "https://next.weixin.qq.com");
    assert!(scan.apply_poll(scan.generation, 97, WechatScanSession::claim_confirmation));
}

fn saved_bindings() -> Vec<WechatInstallation> {
    // Older records can lack the optional credential fields.
    serde_json::from_value(serde_json::json!([{
        "id": "first", "agent_id": "lead", "bot_id": "bot", "bot_name": "original",
        "owner_id": "owner", "owner_id_masked": "", "base_url": "", "cursor": "checkpoint",
        "status": "active", "created_at": "before", "updated_at": "before"
    }]))
    .unwrap()
}

#[test]
fn changed_owner_cannot_inherit_installation() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bindings.json");
    let before = serde_json::to_vec(&saved_bindings()).unwrap();
    std::fs::write(&path, &before).unwrap();
    for (agent, owner) in [("lead", "other"), ("other", "owner")] {
        let mut bindings = crate::personal::installation_store::load(&path).unwrap();
        let result = WechatInstallation::for_renewal(&mut bindings, agent, "bot", owner);
        assert!(matches!(result, Err(BindingMismatch)));
        assert!(serde_json::to_vec(&bindings).unwrap() == before);
        assert!(std::fs::read(&path).unwrap() == before);
    }
}

#[test]
fn matching_owner_retains_installation_and_cursor() {
    let mut bindings = saved_bindings();
    let current = WechatInstallation::for_renewal(&mut bindings, "lead", "bot", "owner")
        .unwrap()
        .unwrap();
    assert_eq!(current.id, "first");
    assert_eq!(current.cursor, "checkpoint");
    assert!(
        WechatInstallation::for_renewal(&mut bindings, "lead", "new", "owner")
            .unwrap()
            .is_none()
    );
    assert_eq!(bindings.len(), 1);
}

#[test]
fn only_one_concurrent_poll_can_claim() {
    let mut scan = pending();
    // Two GETs took the same snapshot before either HTTP response arrived.
    let generation = scan.generation;
    let mut claims = 0;
    for received in [95, 96] {
        if scan.apply_poll(generation, received, WechatScanSession::claim_confirmation) {
            claims += 1;
        }
    }
    assert_eq!(claims, 1);
    assert_eq!(scan.status, "confirming");
    assert!(!scan.can_poll());
}

#[test]
fn late_poll_cannot_overwrite_claim() {
    let mut scan = pending();
    let sent = scan.generation;
    assert!(scan.apply_poll(sent, 95, WechatScanSession::claim_confirmation));
    assert!(!scan.apply_poll(sent, 96, |s| s.status = "scanned".into()));
    assert!(!scan.apply_poll(scan.generation, 97, |_| panic!("claim overwritten")));
    assert_eq!(scan.status, "confirming");
}

#[test]
fn receipt_at_deadline_cannot_pair() {
    for received in [100, 101] {
        let mut scan = pending();
        scan.submit_pin("fixture");
        let sent = scan.generation;
        assert!(!scan.apply_poll(sent, received, WechatScanSession::claim_confirmation));
        assert_eq!(scan.status, "error");
        assert_eq!(scan.error_reason.as_deref(), Some("expired"));
        assert!(scan.pending_verify_code.is_none());
        assert!(scan.installation_id.is_none());
        assert!(!scan.apply_poll(scan.generation, received, |_| panic!(
            "revived expired scan"
        )));
    }
}

#[test]
fn a_new_pin_rejects_the_prior_poll_without_losing_the_new_input() {
    let mut scan = pending();
    let old = scan.generation;
    scan.submit_pin("fixture");
    assert!(!scan.apply_poll(old, 97, |s| s.pending_verify_code = None));
    assert!(scan.pending_verify_code.is_some());
    assert!(scan.apply_poll(scan.generation, 99, WechatScanSession::claim_confirmation));
    assert!(scan.pending_verify_code.is_none());
}

#[test]
fn identity_mismatch_is_terminal() {
    let mut scan = pending();
    assert!(scan.apply_poll(scan.generation, 95, WechatScanSession::claim_confirmation));
    scan.fail_confirmation(ConfirmationFailure::IdentityMismatch);
    assert_eq!(scan.error_reason.as_deref(), Some("identity_mismatch"));
    assert!(!scan.apply_poll(scan.generation, 96, |_| panic!("reused mismatched pairing")));
    assert!(scan.installation_id.is_none());
}

#[test]
fn write_failure_allows_only_a_fresh_poll_before_the_original_deadline() {
    let mut scan = pending();
    let sent = scan.generation;
    assert!(scan.apply_poll(sent, 95, WechatScanSession::claim_confirmation));
    scan.fail_confirmation(ConfirmationFailure::Retryable);
    assert_eq!(scan.status, "needs_verify_code");
    assert!(!scan.apply_poll(sent, 96, |_| panic!("stale receipt after failure")));
    assert!(scan.apply_poll(scan.generation, 99, WechatScanSession::claim_confirmation));
    scan.fail_confirmation(ConfirmationFailure::Retryable);
    assert!(!scan.apply_poll(scan.generation, 100, |_| panic!("deadline extended")));
    assert_eq!(scan.error_reason.as_deref(), Some("expired"));
}
