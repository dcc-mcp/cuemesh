//! Durable 5-tuple idempotent connector receipt persistence over the existing
//! relational store (SQLite and PostgreSQL). Mirrors `cuemesh-core`'s
//! `ReceiptLedger` contract with finite provider deduplication window support
//! (e.g. Feishu's 1-hour `uuid` window) and monotonic delivery/read transitions.

use crate::{
    db::{Connection, OptionalExtension},
    quota, PersistError,
};
use cuemesh_core::connector_contract::{
    AccountScope, InvocationReceipt, InvocationRequest, ReceiptStatus, ReplayDecision,
    SanitizedError,
};
use rusqlite::params;

fn check_account(scope: &AccountScope) -> Result<(), PersistError> {
    if !quota::Subject::current().permits(&scope.account_id) {
        return Err(PersistError::Conflict(
            "connector receipt account scope mismatch",
        ));
    }
    Ok(())
}

fn validate_receipt_alignment(
    scope: &AccountScope,
    req: &InvocationRequest,
    receipt: &InvocationReceipt,
) -> Result<(), PersistError> {
    if receipt.connection_id != scope.connection_id || receipt.connection_id != req.connection_id {
        return Err(PersistError::Conflict(
            "connector receipt connection mismatch",
        ));
    }
    if receipt.provider != req.provider
        || receipt.capability != req.capability
        || receipt.catalog_revision != req.catalog_revision
        || receipt.idempotency_key != req.idempotency_key
    {
        return Err(PersistError::InvalidInput(
            "connector receipt does not match invocation request",
        ));
    }
    if receipt.payload_fingerprint != req.payload_fingerprint() {
        return Err(PersistError::Conflict(
            "idempotency key reused with a different request payload",
        ));
    }
    Ok(())
}

fn encode_validated_receipt(receipt: &InvocationReceipt) -> Result<String, PersistError> {
    let value = serde_json::to_value(receipt)?;
    let validated = InvocationReceipt::parse(value)
        .map_err(|_| PersistError::InvalidInput("invalid connector receipt"))?;
    Ok(serde_json::to_string(&validated)?)
}

fn parse_stored_receipt(receipt_json: &str) -> Result<InvocationReceipt, PersistError> {
    let value = serde_json::from_str(receipt_json)?;
    InvocationReceipt::parse(value)
        .map_err(|_| PersistError::Conflict("invalid stored connector receipt"))
}

pub(super) fn lookup(
    db: &Connection,
    scope: &AccountScope,
    req: &InvocationRequest,
    now_epoch_secs: i64,
    window_secs: Option<i64>,
) -> Result<ReplayDecision, PersistError> {
    check_account(scope)?;
    let row: Option<(String, String, i64, Option<i64>)> = db
        .query_row(
            "SELECT payload_fingerprint, receipt_json, recorded_at, dedupe_window_secs
             FROM connector_receipts
             WHERE tenant_id=?1 AND account_id=?2 AND connection_id=?3
               AND capability=?4 AND idempotency_key=?5",
            params![
                scope.tenant_id,
                scope.account_id,
                scope.connection_id,
                req.capability,
                req.idempotency_key
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((stored_fp, receipt_json, recorded_at, stored_window)) = row else {
        return Ok(ReplayDecision::NotSeen);
    };
    if stored_fp != req.payload_fingerprint() {
        return Err(PersistError::Conflict(
            "idempotency key reused with a different request payload",
        ));
    }
    let mut replay = parse_stored_receipt(&receipt_json)?;
    replay.replayed = true;
    let effective_window = window_secs.or(stored_window);
    if let Some(window) = effective_window {
        let elapsed = now_epoch_secs.saturating_sub(recorded_at);
        if elapsed >= window
            && !matches!(
                replay.status,
                ReceiptStatus::Delivered | ReceiptStatus::Read
            )
        {
            return Ok(ReplayDecision::UncertainWindowExpired(replay));
        }
    }
    Ok(ReplayDecision::Replay(replay))
}

/// Record a receipt under the store's write lock. If the 5-tuple already exists:
/// - matching payload returns the original receipt with `replayed = true`
/// - different payload fails closed with `PersistError::Conflict`
pub(super) fn record(
    db: &Connection,
    scope: &AccountScope,
    req: &InvocationRequest,
    receipt: &InvocationReceipt,
    recorded_at_epoch_secs: i64,
    dedupe_window_secs: Option<i64>,
) -> Result<InvocationReceipt, PersistError> {
    check_account(scope)?;
    validate_receipt_alignment(scope, req, receipt)?;
    let receipt_json = encode_validated_receipt(receipt)?;
    let tx = db.begin(true)?;
    let existing: Option<(String, String)> = tx
        .query_row(
            "SELECT payload_fingerprint, receipt_json
             FROM connector_receipts
             WHERE tenant_id=?1 AND account_id=?2 AND connection_id=?3
               AND capability=?4 AND idempotency_key=?5",
            params![
                scope.tenant_id,
                scope.account_id,
                scope.connection_id,
                req.capability,
                req.idempotency_key
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((stored_fp, receipt_json)) = existing {
        if stored_fp != req.payload_fingerprint() {
            return Err(PersistError::Conflict(
                "idempotency key reused with a different request payload",
            ));
        }
        let mut replay = parse_stored_receipt(&receipt_json)?;
        replay.replayed = true;
        tx.commit()?;
        return Ok(replay);
    }

    let catalog_rev = i64::try_from(receipt.catalog_revision)
        .map_err(|_| PersistError::InvalidInput("catalog revision out of range"))?;
    let binding_rev = i64::try_from(receipt.binding_revision)
        .map_err(|_| PersistError::InvalidInput("binding revision out of range"))?;

    tx.execute(
        "INSERT INTO connector_receipts (
            tenant_id, account_id, connection_id, capability, idempotency_key,
            provider, catalog_revision, binding_revision, receipt_id, status,
            payload_fingerprint, recorded_at, updated_at, dedupe_window_secs, receipt_json
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![
            scope.tenant_id,
            scope.account_id,
            scope.connection_id,
            req.capability,
            req.idempotency_key,
            receipt.provider,
            catalog_rev,
            binding_rev,
            receipt.receipt_id,
            receipt.status.as_str(),
            receipt.payload_fingerprint,
            recorded_at_epoch_secs,
            recorded_at_epoch_secs,
            dedupe_window_secs,
            receipt_json,
        ],
    )?;
    tx.commit()?;
    Ok(receipt.clone())
}

/// Atomically advance a stored receipt's delivery status while enforcing
/// monotonic transitions and payload fingerprint consistency.
pub(super) fn transition_status(
    db: &Connection,
    scope: &AccountScope,
    req: &InvocationRequest,
    next_status: ReceiptStatus,
    error: Option<SanitizedError>,
    updated_at_epoch_secs: i64,
) -> Result<InvocationReceipt, PersistError> {
    check_account(scope)?;
    let tx = db.begin(true)?;
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT payload_fingerprint, receipt_json
             FROM connector_receipts
             WHERE tenant_id=?1 AND account_id=?2 AND connection_id=?3
               AND capability=?4 AND idempotency_key=?5",
            params![
                scope.tenant_id,
                scope.account_id,
                scope.connection_id,
                req.capability,
                req.idempotency_key
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((stored_fp, receipt_json)) = row else {
        return Err(PersistError::NotFound(req.idempotency_key.clone()));
    };
    if stored_fp != req.payload_fingerprint() {
        return Err(PersistError::Conflict(
            "idempotency key reused with a different request payload",
        ));
    }
    let mut receipt = parse_stored_receipt(&receipt_json)?;
    if !receipt.status.can_transition_to(next_status) {
        return Err(PersistError::Conflict(
            "invalid connector receipt status transition",
        ));
    }
    receipt.status = next_status;
    if let Some(err) = error {
        receipt.error = Some(err);
    } else if matches!(
        next_status,
        ReceiptStatus::Accepted
            | ReceiptStatus::Delivered
            | ReceiptStatus::Read
            | ReceiptStatus::Succeeded
    ) {
        receipt.error = None;
    }
    let updated_json = encode_validated_receipt(&receipt)?;
    tx.execute(
        "UPDATE connector_receipts
         SET status=?6, updated_at=?7, receipt_json=?8
         WHERE tenant_id=?1 AND account_id=?2 AND connection_id=?3
           AND capability=?4 AND idempotency_key=?5",
        params![
            scope.tenant_id,
            scope.account_id,
            scope.connection_id,
            req.capability,
            req.idempotency_key,
            receipt.status.as_str(),
            updated_at_epoch_secs,
            updated_json,
        ],
    )?;
    tx.commit()?;
    Ok(receipt)
}
