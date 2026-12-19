use super::*;

// Exercise the same split lifecycle as the connector without filesystem I/O.
impl WecomScanSession {
    fn confirm<T, E>(
        &mut self,
        receipt: Receipt<'_>,
        now: i64,
        persist: impl FnOnce() -> Result<(String, T), E>,
    ) -> Result<Option<T>, E> {
        if !self.claim_confirmation(receipt, now) {
            return Ok(None);
        }
        match persist() {
            Ok((id, value)) => {
                self.complete_confirmation(id);
                Ok(Some(value))
            }
            Err(err) => {
                self.fail_confirmation(now);
                Err(err)
            }
        }
    }
}

fn pending() -> WecomScanSession {
    WecomScanSession {
        session_id: "scan".into(),
        agent_id: "lead".into(),
        provider_mode: "official_wecom_qc".into(),
        scode: Some("challenge".into()),
        source_id: Some("source".into()),
        qr_code_url: String::new(),
        status: "pending".into(),
        created_epoch: 0,
        expires_epoch: 100,
        installation_id: None,
        error_reason: None,
        error_detail: None,
    }
}

fn must_not_install() -> Result<(String, ()), ()> {
    panic!("an invalid receipt reached the installation writer");
}

#[test]
fn accepted_confirmation_cannot_expire_during_persistence() {
    for poll in [false, true] {
        let mut scan = pending();
        let sent = scan.clone();
        let receipt = if poll {
            Receipt::Poll(&sent)
        } else {
            Receipt::Companion
        };
        assert!(scan.claim_confirmation(receipt, 99));
        scan.expire_if_due(100);
        assert_eq!(scan.status, "confirming");
        assert!(scan.error_reason.is_none());
        assert!(!scan.claim_confirmation(Receipt::Companion, 101));
        scan.complete_confirmation("saved".into());
        assert_eq!(scan.status, "success");
        assert!(scan.error_reason.is_none());
    }
}

#[test]
fn failed_confirmation_only_retries_before_original_deadline() {
    for now in [99, 100] {
        let mut scan = pending();
        assert!(scan.claim_confirmation(Receipt::Companion, 98));
        scan.fail_confirmation(now);
        if now < 100 {
            assert_eq!(scan.status, "pending");
            assert!(scan.scode.is_some());
        } else {
            assert_expired(&scan);
        }
        assert_eq!(scan.expires_epoch, 100);
    }
}

#[test]
fn registry_is_reserved_while_commit_persists_and_failure_expires_it() {
    use super::super::{commit_wecom_scan, scan_sessions, wecom_scan_snapshot};
    use crate::ServerError;

    for poll in [false, true] {
        let mut scan = pending();
        scan.session_id = uuid::Uuid::new_v4().to_string();
        scan.expires_epoch = chrono::Utc::now().timestamp() + 100;
        let id = scan.session_id.clone();
        scan_sessions()
            .lock()
            .unwrap()
            .insert(id.clone(), scan.clone());
        let receipt = if poll {
            Receipt::Poll(&scan)
        } else {
            Receipt::Companion
        };
        let result = commit_wecom_scan("lead", &id, receipt, || {
            // A status request can acquire the registry mutex during persistence.
            scan_sessions()
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .expires_epoch = 0;
            let status = wecom_scan_snapshot("lead", &id).unwrap();
            assert_eq!(status.status, "confirming");
            assert!(status.error_reason.is_none());
            Err(ServerError::InvalidRequest("injected write failure".into()))
        });
        assert!(result.is_err());
        let current = scan_sessions().lock().unwrap().remove(&id).unwrap();
        assert_expired(&current);
    }
}

fn assert_expired(scan: &WecomScanSession) {
    assert_eq!(scan.status, "error");
    assert_eq!(scan.error_reason.as_deref(), Some("expired"));
    assert!(scan.scode.is_none());
    assert!(scan.installation_id.is_none());
}

#[test]
fn expired_manual_confirmation_cannot_install() {
    let mut scan = pending();
    // No preceding status request is needed to expire the scan.
    assert_eq!(
        scan.confirm(Receipt::Companion, 100, must_not_install),
        Ok(None)
    );
    assert_expired(&scan);
    assert_eq!(
        scan.confirm(Receipt::Companion, 101, must_not_install),
        Ok(None)
    );
}

#[test]
fn poll_crossing_deadline_cannot_install() {
    for received in [100, 101] {
        let mut scan = pending();
        scan.expire_if_due(99);
        let sent = scan.clone();
        assert_eq!(sent.status, "pending");
        assert_eq!(
            scan.confirm(Receipt::Poll(&sent), received, must_not_install),
            Ok(None)
        );
        assert_expired(&scan);
    }
}

#[test]
fn completed_pairing_cannot_be_overwritten_by_a_late_poll() {
    let mut scan = pending();
    let sent = scan.clone();
    let result = scan.confirm(Receipt::Companion, 95, || {
        Ok::<_, ()>(("winner".into(), ()))
    });
    assert_eq!(result, Ok(Some(())));
    assert_eq!(
        scan.confirm(Receipt::Poll(&sent), 96, must_not_install),
        Ok(None)
    );
    assert_eq!(
        scan.confirm(Receipt::Companion, 97, must_not_install),
        Ok(None)
    );
    assert_eq!(scan.status, "success");
    assert_eq!(scan.installation_id.as_deref(), Some("winner"));
    assert!(scan.scode.is_none());
}

#[test]
fn overlapping_poll_receipts_write_once() {
    let mut scan = pending();
    let first = scan.clone();
    let second = scan.clone();
    let mut writes = 0;
    // Deliver the second response first, without depending on thread timing.
    for (request, id) in [(&second, "second"), (&first, "first")] {
        let result = scan
            .confirm(Receipt::Poll(request), 99, || {
                writes += 1;
                Ok::<_, ()>((id.into(), id))
            })
            .unwrap();
        assert_eq!(result, (id == "second").then_some(id));
    }
    assert_eq!(writes, 1);
    assert_eq!(scan.installation_id.as_deref(), Some("second"));
}

#[test]
fn a_changed_agent_session_source_or_challenge_rejects_the_old_receipt() {
    let sent = pending();
    let changes: [fn(&mut WecomScanSession); 4] = [
        |s| s.agent_id = "other".into(),
        |s| s.session_id = "other".into(),
        |s| s.source_id = Some("other".into()),
        |s| s.scode = Some("other".into()),
    ];
    for change in changes {
        let mut current = sent.clone();
        change(&mut current);
        assert_eq!(
            current.confirm(Receipt::Poll(&sent), 90, must_not_install),
            Ok(None)
        );
        assert_eq!(current.status, "pending");
        assert!(current.installation_id.is_none());
    }
}

#[test]
fn failed_write_does_not_consume_a_valid_challenge_or_extend_its_lifetime() {
    let mut scan = pending();
    let sent = scan.clone();
    let fail = || Err::<(String, ()), _>("write failed");
    assert_eq!(
        scan.confirm(Receipt::Poll(&sent), 98, fail),
        Err("write failed")
    );
    assert_eq!(scan.status, "pending");
    assert!(scan.scode == sent.scode);
    assert!(scan.installation_id.is_none());
    let mut retry = scan.clone();
    let saved = retry.confirm(Receipt::Poll(&sent), 99, || {
        Ok::<_, ()>(("saved".into(), ()))
    });
    assert_eq!(saved, Ok(Some(())));
    assert_eq!(
        scan.confirm(Receipt::Poll(&sent), 100, must_not_install),
        Ok(None)
    );
    assert_expired(&scan);
}
