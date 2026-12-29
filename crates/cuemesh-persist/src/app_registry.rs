//! Internal durable metadata operations over the existing relational store.
//! This is not a second registry service, a provider loader or an admission
//! mechanism. Only a trusted service may supply the resolved scope.

use crate::{
    db::{Connection, OptionalExtension},
    quota, PersistError,
};
use cuemesh_core::app_registry_contract::{
    AppDefinition, AppDraft, AppMutation, AppMutationAction, AppRegistryError, AppScope,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

const PAGE_MAX: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppMutationKind {
    Registered,
    Replaced,
    Unregistered,
}

/// Snapshot of the first committed effect. A replay returns the same result
/// even when that registration has subsequently changed or been removed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AppMutationReceipt {
    pub kind: AppMutationKind,
    pub app_id: String,
    pub revision: u64,
    pub app: Option<AppDefinition>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredReceipt {
    kind: AppMutationKind,
    app_id: String,
    revision: u64,
    definition: Option<Value>,
}

impl StoredReceipt {
    fn from_result(result: &AppMutationReceipt) -> Result<Self, PersistError> {
        Ok(Self {
            kind: result.kind,
            app_id: result.app_id.clone(),
            revision: result.revision,
            definition: result
                .app
                .as_ref()
                .map(|app| serde_json::to_value(app.draft()))
                .transpose()?,
        })
    }

    fn restore(self, scope: &AppScope) -> Result<AppMutationReceipt, PersistError> {
        let app = match (self.kind, self.definition) {
            (AppMutationKind::Unregistered, None) => None,
            (AppMutationKind::Registered | AppMutationKind::Replaced, Some(definition)) => {
                Some(AppDefinition::restore(
                    scope.clone(),
                    self.app_id.clone(),
                    self.revision,
                    AppDraft::parse(definition)?,
                )?)
            }
            _ => return Err(PersistError::Conflict("invalid app mutation receipt")),
        };
        Ok(AppMutationReceipt {
            kind: self.kind,
            app_id: self.app_id,
            revision: self.revision,
            app,
        })
    }
}

fn scope_key(scope: &AppScope) -> Result<String, PersistError> {
    // The service selects the account-private Store. Reuse the existing
    // authenticated subject fence to catch accidental cross-account access.
    // This does not replace project/node grants at the service boundary.
    if !quota::Subject::current().permits(&scope.account_id) {
        return Err(AppRegistryError::NotFound.into());
    }
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(scope)?)))
}

fn restore_row(
    scope: &AppScope,
    id: String,
    revision: i64,
    definition: String,
) -> Result<AppDefinition, PersistError> {
    let revision = u64::try_from(revision)
        .map_err(|_| PersistError::Conflict("invalid app registration revision"))?;
    Ok(AppDefinition::restore(
        scope.clone(),
        id,
        revision,
        AppDraft::parse(serde_json::from_str(&definition)?)?,
    )?)
}

fn db_revision(revision: u64) -> Result<i64, PersistError> {
    i64::try_from(revision).map_err(|_| PersistError::Conflict("app revision exhausted"))
}

fn read(
    db: &Connection,
    scope: &AppScope,
    key: &str,
    app_id: &str,
) -> Result<AppDefinition, PersistError> {
    let row: Option<(i64, String)> = db
        .query_row(
            "SELECT revision, definition_json FROM app_registry_records
             WHERE scope_key=?1 AND app_id=?2 AND removed=0",
            params![key, app_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (revision, definition) = row.ok_or(AppRegistryError::NotFound)?;
    restore_row(scope, app_id.into(), revision, definition)
}

pub(super) fn get(
    db: &Connection,
    scope: &AppScope,
    app_id: &str,
) -> Result<AppDefinition, PersistError> {
    read(db, scope, &scope_key(scope)?, app_id)
}

pub(super) fn list(
    db: &Connection,
    scope: &AppScope,
    after: Option<&str>,
    limit: usize,
) -> Result<Vec<AppDefinition>, PersistError> {
    if !(1..=PAGE_MAX).contains(&limit) {
        return Err(PersistError::InvalidInput("app page size must be 1..=100"));
    }
    let key = scope_key(scope)?;
    let mut statement = db.prepare(
        "SELECT app_id, revision, definition_json FROM app_registry_records
         WHERE scope_key=?1 AND removed=0 AND app_id>?2
         ORDER BY app_id LIMIT ?3",
    )?;
    let rows = statement.query_map(params![key, after.unwrap_or(""), limit as i64], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })?;
    rows.map(|row| {
        let (id, revision, definition) = row?;
        restore_row(scope, id, revision, definition)
    })
    .collect()
}

/// Alias matching uses the exact Unicode normalization of the shared core
/// contract; do not delegate that behavior to backend-specific SQL collations.
fn check_aliases(
    db: &Connection,
    scope: &AppScope,
    key: &str,
    candidate: &AppDefinition,
) -> Result<(), PersistError> {
    let mut statement = db.prepare(
        "SELECT app_id, revision, definition_json FROM app_registry_records
         WHERE scope_key=?1 AND removed=0",
    )?;
    let rows = statement.query_map([key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    let apps: Vec<AppDefinition> = rows
        .map(|row| {
            let (id, revision, definition) = row?;
            restore_row(scope, id, revision, definition)
        })
        .collect::<Result<_, PersistError>>()?;
    candidate.check_alias_conflicts(&apps)?;
    Ok(())
}

/// Hold the existing write reservation from receipt lookup through mutation
/// and receipt commit. The caller allocates a fresh ID for register only; a
/// retry may have a different unused allocation, but the original receipt wins.
pub(super) fn mutate(
    db: &Connection,
    scope: &AppScope,
    request: &AppMutation,
    registration_id: Option<&str>,
) -> Result<AppMutationReceipt, PersistError> {
    let key = scope_key(scope)?;
    let subject = quota::Subject::current();
    let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(&request.action)?));
    let tx = db.begin(true)?;
    let previous: Option<(String, String)> = tx
        .query_row(
            "SELECT fingerprint, receipt_json FROM app_registry_receipts
             WHERE scope_key=?1 AND subject_id=?2 AND request_key=?3",
            params![key, subject.as_str(), request.idempotency_key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((old_fingerprint, receipt)) = previous {
        if old_fingerprint != fingerprint {
            return Err(PersistError::Conflict(
                "idempotency key already used for a different app mutation",
            ));
        }
        let receipt: StoredReceipt = serde_json::from_str(&receipt)?;
        let result = receipt.restore(scope)?;
        tx.commit()?;
        return Ok(result);
    }

    let result = match &request.action {
        AppMutationAction::Register { definition } => {
            let id = registration_id.ok_or(PersistError::InvalidInput(
                "missing allocated app registration id",
            ))?;
            let app = AppDefinition::register(scope.clone(), id.into(), definition.clone())?;
            let existing: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM app_registry_records
                 WHERE scope_key=?1 AND app_id=?2)",
                params![key, id],
                |row| row.get(0),
            )?;
            if existing {
                return Err(PersistError::Conflict("app registration id already used"));
            }
            check_aliases(&tx, scope, &key, &app)?;
            tx.execute(
                "INSERT INTO app_registry_records
                 (scope_key, app_id, revision, removed, definition_json)
                 VALUES (?1, ?2, 1, 0, ?3)",
                params![key, id, serde_json::to_string(app.draft())?],
            )?;
            AppMutationReceipt {
                kind: AppMutationKind::Registered,
                app_id: app.id().into(),
                revision: app.revision(),
                app: Some(app),
            }
        }
        AppMutationAction::Replace {
            app_id,
            expected_revision,
            definition,
        } => {
            let current = read(&tx, scope, &key, app_id)?;
            let app = current.replace(scope, app_id, *expected_revision, definition.clone())?;
            check_aliases(&tx, scope, &key, &app)?;
            let changed = tx.execute(
                "UPDATE app_registry_records SET revision=?3, definition_json=?4
                 WHERE scope_key=?1 AND app_id=?2 AND removed=0 AND revision=?5",
                params![
                    key,
                    app_id,
                    db_revision(app.revision())?,
                    serde_json::to_string(app.draft())?,
                    db_revision(*expected_revision)?
                ],
            )?;
            if changed != 1 {
                return Err(PersistError::StaleRevision);
            }
            AppMutationReceipt {
                kind: AppMutationKind::Replaced,
                app_id: app.id().into(),
                revision: app.revision(),
                app: Some(app),
            }
        }
        AppMutationAction::Unregister {
            app_id,
            expected_revision,
        } => {
            let current = read(&tx, scope, &key, app_id)?;
            current.check_revision(scope, app_id, *expected_revision)?;
            let revision = db_revision(*expected_revision)?
                .checked_add(1)
                .ok_or(PersistError::Conflict("app revision exhausted"))?;
            let changed = tx.execute(
                "UPDATE app_registry_records SET revision=?3, removed=1, definition_json=NULL
                 WHERE scope_key=?1 AND app_id=?2 AND removed=0 AND revision=?4",
                params![key, app_id, revision, db_revision(*expected_revision)?],
            )?;
            if changed != 1 {
                return Err(PersistError::StaleRevision);
            }
            // No AppGrant table or execution route exists in this slice.
            // Future grant revocation must share this same write transaction.
            AppMutationReceipt {
                kind: AppMutationKind::Unregistered,
                app_id: app_id.clone(),
                revision: revision as u64,
                app: None,
            }
        }
    };
    tx.execute(
        "INSERT INTO app_registry_receipts
         (scope_key, subject_id, request_key, fingerprint, receipt_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            key,
            subject.as_str(),
            request.idempotency_key,
            fingerprint,
            serde_json::to_string(&StoredReceipt::from_result(&result)?)?
        ],
    )?;
    tx.commit()?;
    Ok(result)
}
