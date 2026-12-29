//! Candidate installed-application registration contract (#297).
//!
//! Descriptors are metadata, not installation plans or grants. This module
//! deliberately owns neither a registry store nor an execution adapter. The
//! server must supply an authenticated scope, enforce admission and commit
//! mutations/idempotency through its existing persistence boundary.

use crate::harness::{HarnessError, HarnessKernel, ProviderBinding};
use cuemesh_manifest::profile::validate_plugin_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use thiserror::Error;

pub const APP_REGISTRY_CONTRACT_V1: &str = "cuemesh.app-registry.v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppKind {
    Interactive,
    Job,
    Service,
}

/// User-editable metadata. A capability is a declaration, never verification
/// or authorization. No executable paths, environment values or grants cross
/// this envelope; the node provider owns physical bindings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftWire {
    name: String,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default)]
    tags: Vec<String>,
    kind: AppKind,
    #[serde(default)]
    declared_capabilities: Vec<String>,
    resolver_provider: String,
}

/// A structurally validated draft. Only the boundary parser constructs it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct AppDraft(DraftWire);

impl AppDraft {
    /// Validate metadata read from the durable store at its decoding boundary.
    pub fn parse(value: Value) -> Result<Self, AppRegistryError> {
        serde_json::from_value::<DraftWire>(value)?.validate()
    }

    pub fn name(&self) -> &str {
        &self.0.name
    }

    pub fn aliases(&self) -> &[String] {
        &self.0.aliases
    }

    pub fn kind(&self) -> AppKind {
        self.0.kind
    }

    pub fn declared_capabilities(&self) -> &[String] {
        &self.0.declared_capabilities
    }

    pub fn resolver_provider(&self) -> &str {
        &self.0.resolver_provider
    }
}

/// Exact, trusted IDs from the existing authenticated account/project/node
/// resolution. Do not deserialize these from a mutation envelope or match
/// on a workstation alias. Scope matching does not itself authorize access.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AppScope {
    pub tenant_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub project_id: String,
    pub execution_node: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AppDefinition {
    id: String,
    revision: u64,
    scope: AppScope,
    #[serde(flatten)]
    draft: AppDraft,
}

#[derive(Debug, Error)]
pub enum AppRegistryError {
    #[error("invalid app registry mutation: {0}")]
    Invalid(#[from] serde_json::Error),
    #[error("incompatible app registry contract")]
    Incompatible,
    #[error("invalid app descriptor or mutation")]
    InvalidDefinition,
    #[error("app registration not found in the resolved scope")]
    NotFound,
    #[error("app alias is ambiguous")]
    AmbiguousApp(Vec<String>),
    #[error("app name or alias conflicts with an existing registration")]
    AliasConflict(Vec<String>),
    #[error("app revision conflict (expected {expected}, current {current})")]
    RevisionConflict { expected: u64, current: u64 },
    #[error("app revision exhausted")]
    RevisionExhausted,
    #[error("app resolver unavailable or mismatched")]
    ResolverUnavailable,
    #[error("app binding no longer current")]
    StaleBinding,
    #[error(transparent)]
    Harness(#[from] HarnessError),
}

/// Wire mutation accepted by the boundary parser. Every write requires an
/// idempotency key; persistence must compare the key and normalized request
/// in the same transaction, not issue a new mutation on retry.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MutationWire {
    contract: String,
    idempotency_key: String,
    action: MutationActionWire,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum MutationActionWire {
    Register {
        definition: DraftWire,
    },
    Replace {
        app_id: String,
        expected_revision: u64,
        definition: DraftWire,
    },
    Unregister {
        app_id: String,
        expected_revision: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum AppMutationAction {
    Register {
        definition: AppDraft,
    },
    Replace {
        app_id: String,
        expected_revision: u64,
        definition: AppDraft,
    },
    Unregister {
        app_id: String,
        expected_revision: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppMutation {
    pub idempotency_key: String,
    pub action: AppMutationAction,
}

fn valid_record_id(value: &str) -> bool {
    validate_plugin_id(value).is_ok() && !value.contains('/') && value != "." && value != ".."
}

fn valid_label(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

fn alias_key(value: &str) -> String {
    value.trim().to_lowercase()
}

impl DraftWire {
    fn validate(self) -> Result<AppDraft, AppRegistryError> {
        let mut names = BTreeSet::from([alias_key(&self.name)]);
        let mut caps = BTreeSet::new();
        if !valid_label(&self.name)
            || self.aliases.len() > 32
            || self.tags.len() > 32
            || self.declared_capabilities.len() > 64
            || validate_plugin_id(&self.resolver_provider).is_err()
            || self
                .aliases
                .iter()
                .any(|alias| !valid_label(alias) || !names.insert(alias_key(alias)))
            || self.tags.iter().any(|tag| !valid_label(tag))
            || self.declared_capabilities.iter().any(|capability| {
                validate_plugin_id(capability).is_err() || !caps.insert(capability.as_str())
            })
        {
            return Err(AppRegistryError::InvalidDefinition);
        }
        Ok(AppDraft(self))
    }
}

impl AppMutation {
    pub fn parse(value: Value) -> Result<Self, AppRegistryError> {
        let wire: MutationWire = serde_json::from_value(value)?;
        if wire.contract != APP_REGISTRY_CONTRACT_V1 {
            return Err(AppRegistryError::Incompatible);
        }
        if !valid_label(&wire.idempotency_key) {
            return Err(AppRegistryError::InvalidDefinition);
        }
        let action = match wire.action {
            MutationActionWire::Register { definition } => AppMutationAction::Register {
                definition: definition.validate()?,
            },
            MutationActionWire::Replace {
                app_id,
                expected_revision,
                definition,
            } => {
                if !valid_record_id(&app_id) || expected_revision == 0 {
                    return Err(AppRegistryError::InvalidDefinition);
                }
                AppMutationAction::Replace {
                    app_id,
                    expected_revision,
                    definition: definition.validate()?,
                }
            }
            MutationActionWire::Unregister {
                app_id,
                expected_revision,
            } => {
                if !valid_record_id(&app_id) || expected_revision == 0 {
                    return Err(AppRegistryError::InvalidDefinition);
                }
                AppMutationAction::Unregister {
                    app_id,
                    expected_revision,
                }
            }
        };
        Ok(Self {
            idempotency_key: wire.idempotency_key,
            action,
        })
    }
}

impl AppDefinition {
    /// Called after the service authorizes registration and assigns a new
    /// stable ID. The store must not recycle an unregistered ID.
    pub fn register(
        scope: AppScope,
        id: String,
        draft: AppDraft,
    ) -> Result<Self, AppRegistryError> {
        Self::restore(scope, id, 1, draft)
    }

    /// Restore a durable row. The service/store supplies the authenticated
    /// scope; metadata is already parsed at the storage boundary.
    pub fn restore(
        scope: AppScope,
        id: String,
        revision: u64,
        draft: AppDraft,
    ) -> Result<Self, AppRegistryError> {
        if !valid_record_id(&id) || revision == 0 {
            return Err(AppRegistryError::InvalidDefinition);
        }
        Ok(Self {
            id,
            revision,
            scope,
            draft,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn scope(&self) -> &AppScope {
        &self.scope
    }

    pub fn draft(&self) -> &AppDraft {
        &self.draft
    }

    /// Check the candidate against rows from the same authorized transaction,
    /// excluding its own stable ID during replacement.
    pub fn check_alias_conflicts<'a>(
        &self,
        records: impl IntoIterator<Item = &'a AppDefinition>,
    ) -> Result<(), AppRegistryError> {
        let names: BTreeSet<_> = std::iter::once(self.draft().name())
            .chain(self.draft().aliases().iter().map(String::as_str))
            .map(alias_key)
            .collect();
        let conflicts: BTreeSet<_> = records
            .into_iter()
            .filter(|app| {
                app.scope() == self.scope()
                    && app.id() != self.id()
                    && (names.contains(&alias_key(app.draft().name()))
                        || app
                            .draft()
                            .aliases()
                            .iter()
                            .any(|name| names.contains(&alias_key(name))))
            })
            .map(|app| app.id.clone())
            .collect();
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(AppRegistryError::AliasConflict(
                conflicts.into_iter().collect(),
            ))
        }
    }

    /// Evaluate against the current row in the authorized transaction. An
    /// unregister must also revoke grants in that transaction; this check
    /// alone does not remove a registration or revoke access.
    pub fn check_revision(
        &self,
        scope: &AppScope,
        id: &str,
        expected: u64,
    ) -> Result<(), AppRegistryError> {
        if &self.scope != scope || self.id != id {
            return Err(AppRegistryError::NotFound);
        }
        if self.revision != expected {
            return Err(AppRegistryError::RevisionConflict {
                expected,
                current: self.revision,
            });
        }
        Ok(())
    }

    pub fn replace(
        &self,
        scope: &AppScope,
        id: &str,
        expected_revision: u64,
        draft: AppDraft,
    ) -> Result<Self, AppRegistryError> {
        self.check_revision(scope, id, expected_revision)?;
        let revision = self
            .revision
            .checked_add(1)
            .ok_or(AppRegistryError::RevisionExhausted)?;
        Ok(Self {
            id: self.id.clone(),
            revision,
            scope: self.scope.clone(),
            draft,
        })
    }
}

/// Search only rows visible in the already authorized scope. A shared name
/// returns stable candidate IDs instead of silently selecting another tool.
pub fn resolve_alias<'a>(
    records: impl IntoIterator<Item = &'a AppDefinition>,
    scope: &AppScope,
    alias: &str,
) -> Result<&'a AppDefinition, AppRegistryError> {
    let key = alias_key(alias);
    let matches: Vec<_> = records
        .into_iter()
        .filter(|app| {
            app.scope() == scope
                && (alias_key(app.draft().name()) == key
                    || app
                        .draft()
                        .aliases()
                        .iter()
                        .any(|name| alias_key(name) == key))
        })
        .collect();
    match &matches[..] {
        [] => Err(AppRegistryError::NotFound),
        [app] => Ok(*app),
        _ => {
            let ids: BTreeSet<_> = matches.iter().map(|app| app.id.clone()).collect();
            Err(AppRegistryError::AmbiguousApp(ids.into_iter().collect()))
        }
    }
}

/// An in-process selection from the existing harness; not a persistent binding
/// record, execution token, capability verification or proof of installed code.
/// The authenticated service supplies its account/node-local harness and exact
/// resolver seam. App/provider identity must match; there is no fallback.
#[derive(Debug, Clone)]
pub struct AppResolverSelection {
    scope: AppScope,
    app_id: String,
    app_revision: u64,
    provider: ProviderBinding,
}

impl AppResolverSelection {
    pub fn bind(
        scope: &AppScope,
        app: &AppDefinition,
        harness: &HarnessKernel,
        resolver_seam: &str,
    ) -> Result<Self, AppRegistryError> {
        if app.scope() != scope {
            return Err(AppRegistryError::NotFound);
        }
        let provider = harness.bind_provider(resolver_seam)?;
        if provider.provider_id() != app.draft().resolver_provider() {
            return Err(AppRegistryError::ResolverUnavailable);
        }
        Ok(Self {
            scope: scope.clone(),
            app_id: app.id.clone(),
            app_revision: app.revision,
            provider,
        })
    }

    pub fn provider(&self) -> &ProviderBinding {
        &self.provider
    }

    /// Call with the fresh row and same account/node-local harness at the
    /// admission boundary. Independently recheck grants, executable identity,
    /// capability evidence and provider contract before any real dispatch.
    pub fn verify_current(
        &self,
        scope: &AppScope,
        app: &AppDefinition,
        harness: &HarnessKernel,
    ) -> Result<(), AppRegistryError> {
        if scope != &self.scope
            || app.scope() != scope
            || app.id != self.app_id
            || app.revision != self.app_revision
            || app.draft().resolver_provider() != self.provider.provider_id()
        {
            return Err(AppRegistryError::StaleBinding);
        }
        harness.verify_provider_binding(&self.provider)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
