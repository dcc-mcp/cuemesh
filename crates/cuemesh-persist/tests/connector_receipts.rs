//! Integration tests for persistent 5-tuple connector receipts in `cuemesh-persist`.
//! Covers restart survival, Feishu's 1-hour `uuid` dedupe window, accept-then-lost-response
//! (`Uncertain`), monotonic delivery/read transitions, payload conflict, and account isolation.

use cuemesh_core::connector_contract::{
    AccountScope, ConnectorErrorCode, InvocationReceipt, InvocationRequest, ReceiptStatus,
    ReplayDecision, SanitizedError, CONNECTOR_CONTRACT_V1, FEISHU_SEND_DEDUPE_WINDOW_SECS,
};
use cuemesh_persist::{quota::Subject, PersistError, SqliteStore, Store};
use serde_json::json;
use tempfile::tempdir;

fn feishu_send_req(key: &str, text: &str) -> InvocationRequest {
    InvocationRequest::parse(json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "feishu",
        "capability": "feishu/send_message",
        "catalogRevision": 1,
        "connectionId": "conn-feishu-1",
        "idempotencyKey": key,
        "input": {
            "conversationId": "oc_authorized_test",
            "text": text
        }
    }))
    .unwrap()
}

fn feishu_receipt(req: &InvocationRequest, receipt_id: &str, status: &str) -> InvocationReceipt {
    InvocationReceipt::parse(json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": req.provider,
        "capability": req.capability,
        "catalogRevision": req.catalog_revision,
        "connectionId": req.connection_id,
        "idempotencyKey": req.idempotency_key,
        "receiptId": receipt_id,
        "bindingRevision": 2,
        "status": status,
        "payloadFingerprint": req.payload_fingerprint(),
        "replayed": false
    }))
    .unwrap()
}

#[tokio::test]
async fn sqlite_receipts_survive_restart_and_enforce_feishu_dedupe_window() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("cuemesh.db");
    let scope = AccountScope::new("tenant-a", "acct-bot", "ws-a", "conn-feishu-1").unwrap();
    let req = feishu_send_req("uuid-feishu-001", "hello test room");
    let accepted = feishu_receipt(&req, "rcpt-001", "accepted");
    let t0 = 1_700_000_000;

    // Session 1: persist accepted receipt and close DB.
    {
        let store = SqliteStore::open(&db_path).unwrap();
        store.migrate().await.unwrap();
        let inserted = store
            .record_connector_receipt(
                &scope,
                &req,
                &accepted,
                t0,
                Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
            )
            .await
            .unwrap();
        assert!(!inserted.replayed);
        assert_eq!(inserted.status, ReceiptStatus::Accepted);
    }

    // Session 2 (simulated restart): reopen same DB and verify replay & window boundaries.
    let store = SqliteStore::open(&db_path).unwrap();
    store.migrate().await.unwrap();

    // Inside 1-hour window -> Replay
    match store
        .lookup_connector_receipt(
            &scope,
            &req,
            t0 + FEISHU_SEND_DEDUPE_WINDOW_SECS - 1,
            Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
        )
        .await
        .unwrap()
    {
        ReplayDecision::Replay(r) => {
            assert!(r.replayed);
            assert_eq!(r.receipt_id, "rcpt-001");
            assert_eq!(r.status, ReceiptStatus::Accepted);
            assert!(r.status.forbids_auto_resend());
        }
        other => panic!("expected Replay inside window after restart, got {other:?}"),
    }

    // At/outside 1-hour window -> UncertainWindowExpired (must not auto-resend)
    match store
        .lookup_connector_receipt(
            &scope,
            &req,
            t0 + FEISHU_SEND_DEDUPE_WINDOW_SECS,
            Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
        )
        .await
        .unwrap()
    {
        ReplayDecision::UncertainWindowExpired(r) => {
            assert!(r.replayed);
            assert_eq!(r.receipt_id, "rcpt-001");
            assert!(r.status.forbids_auto_resend());
        }
        other => panic!("expected UncertainWindowExpired at boundary, got {other:?}"),
    }

    // Same idempotency key with different payload -> Conflict
    let conflicting = feishu_send_req("uuid-feishu-001", "different payload");
    assert!(matches!(
        store
            .lookup_connector_receipt(&scope, &conflicting, t0 + 10, None)
            .await,
        Err(PersistError::Conflict(_))
    ));
    let conflicting_rcpt = feishu_receipt(&conflicting, "rcpt-conflict", "accepted");
    assert!(matches!(
        store
            .record_connector_receipt(&scope, &conflicting, &conflicting_rcpt, t0 + 10, None)
            .await,
        Err(PersistError::Conflict(_))
    ));

    // Monotonic progression: Accepted -> Delivered -> Read; downgrade rejected.
    let delivered = store
        .transition_connector_receipt(&scope, &req, ReceiptStatus::Delivered, None, t0 + 15)
        .await
        .unwrap();
    assert_eq!(delivered.status, ReceiptStatus::Delivered);

    let read = store
        .transition_connector_receipt(&scope, &req, ReceiptStatus::Read, None, t0 + 20)
        .await
        .unwrap();
    assert_eq!(read.status, ReceiptStatus::Read);

    assert!(matches!(
        store
            .transition_connector_receipt(&scope, &req, ReceiptStatus::Accepted, None, t0 + 25)
            .await,
        Err(PersistError::Conflict(_))
    ));

    // Confirmed Read receipt replays cleanly even past the dedupe window.
    match store
        .lookup_connector_receipt(
            &scope,
            &req,
            t0 + FEISHU_SEND_DEDUPE_WINDOW_SECS + 1000,
            Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
        )
        .await
        .unwrap()
    {
        ReplayDecision::Replay(r) => assert_eq!(r.status, ReceiptStatus::Read),
        other => panic!("expected Replay for confirmed Read receipt, got {other:?}"),
    }
}

#[tokio::test]
async fn lost_response_persists_uncertain_and_forbids_auto_resend() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("cuemesh.db");
    let scope = AccountScope::new("tenant-a", "acct-bot", "ws-a", "conn-feishu-1").unwrap();
    let req = feishu_send_req("uuid-lost-resp-001", "did server accept?");
    let mut uncertain = feishu_receipt(&req, "rcpt-lost-001", "uncertain");
    uncertain.error = Some(SanitizedError::new(
        ConnectorErrorCode::UpstreamFailed,
        "connection reset after HTTP request dispatch",
        false,
    ));
    let t0 = 1_700_000_100;

    {
        let store = SqliteStore::open(&db_path).unwrap();
        store.migrate().await.unwrap();
        store
            .record_connector_receipt(
                &scope,
                &req,
                &uncertain,
                t0,
                Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
            )
            .await
            .unwrap();
    }

    // After restart, replay must preserve Uncertain and forbid auto-resend.
    let store = SqliteStore::open(&db_path).unwrap();
    store.migrate().await.unwrap();
    match store
        .lookup_connector_receipt(&scope, &req, t0 + 60, Some(FEISHU_SEND_DEDUPE_WINDOW_SECS))
        .await
        .unwrap()
    {
        ReplayDecision::Replay(r) => {
            assert!(r.replayed);
            assert_eq!(r.status, ReceiptStatus::Uncertain);
            assert!(r.status.forbids_auto_resend());
        }
        other => panic!("expected Uncertain replay, got {other:?}"),
    }

    // Reject invalid receipt (>256-byte error.message) on INSERT so the 5-tuple cannot be poisoned.
    let bad_req = feishu_send_req("uuid-invalid-rcpt", "bad error test");
    let mut bad_rcpt = feishu_receipt(&bad_req, "rcpt-bad-001", "uncertain");
    bad_rcpt.error = Some(SanitizedError {
        code: ConnectorErrorCode::UpstreamFailed,
        message: "x".repeat(300),
        retryable: false,
    });
    assert!(matches!(
        store
            .record_connector_receipt(&scope, &bad_req, &bad_rcpt, t0 + 70, None)
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    assert_eq!(
        store
            .lookup_connector_receipt(&scope, &bad_req, t0 + 70, None)
            .await
            .unwrap(),
        ReplayDecision::NotSeen
    );

    // Reject invalid error (>256-byte message) on UPDATE without corrupting the stored receipt.
    let oversized_err = SanitizedError {
        code: ConnectorErrorCode::UpstreamFailed,
        message: "y".repeat(300),
        retryable: false,
    };
    assert!(matches!(
        store
            .transition_connector_receipt(
                &scope,
                &req,
                ReceiptStatus::Failed,
                Some(oversized_err),
                t0 + 75
            )
            .await,
        Err(PersistError::InvalidInput(_))
    ));

    // Advancing Uncertain (with old error) -> Accepted clears stale error.
    let accepted = store
        .transition_connector_receipt(&scope, &req, ReceiptStatus::Accepted, None, t0 + 80)
        .await
        .unwrap();
    assert_eq!(accepted.status, ReceiptStatus::Accepted);
    assert!(accepted.error.is_none());

    // Missing receipt returns NotSeen / transition returns NotFound.
    let missing = feishu_send_req("uuid-missing", "never sent");
    assert_eq!(
        store
            .lookup_connector_receipt(&scope, &missing, t0 + 60, None)
            .await
            .unwrap(),
        ReplayDecision::NotSeen
    );
    assert!(matches!(
        store
            .transition_connector_receipt(&scope, &missing, ReceiptStatus::Accepted, None, t0 + 65)
            .await,
        Err(PersistError::NotFound(_))
    ));
}

#[tokio::test]
async fn cross_account_subject_cannot_read_or_write_foreign_receipts() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let scope = AccountScope::new("tenant-a", "acct-alice", "ws-a", "conn-feishu-1").unwrap();
    let req = feishu_send_req("uuid-alice-001", "private message");
    let receipt = feishu_receipt(&req, "rcpt-alice-001", "accepted");

    let owner = cuemesh_core::platform::Principal::local_owner();
    let bob = Subject::for_account(&owner, "acct-bob").unwrap();
    assert!(matches!(
        bob.clone()
            .scope(store.record_connector_receipt(&scope, &req, &receipt, 100, None))
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        bob.scope(store.lookup_connector_receipt(&scope, &req, 100, None))
            .await,
        Err(PersistError::Conflict(_))
    ));
}
