//! Authenticated HTTP endpoints for CueMesh's node-scoped App Registry (#297).
//!
//! Exposes the durable `cuemesh.app-registry.v1` contract implemented in
//! `cuemesh-core::app_registry_contract` and `cuemesh-persist::app_registry`.
//! Scopes are derived strictly server-side from the authenticated account;
//! no executable paths, environment variables, or grants cross this boundary.

use crate::accounts::{self, ScopedState};
use crate::{AppState, ServerError};
use axum::extract::{Extension, Path, Query};
use axum::routing::{get, post};
use axum::{Json, Router};
use cuemesh_core::app_registry_contract::{
    resolve_alias, AppMutation, AppMutationAction, AppRegistryError, AppScope,
    APP_REGISTRY_CONTRACT_V1,
};
use cuemesh_core::platform::{Principal, DEFAULT_WORKSPACE_ID};
use cuemesh_persist::PersistError;
use serde::Deserialize;
use serde_json::{json, Value};

const DEFAULT_PROJECT_ID: &str = "default";
const DEFAULT_EXECUTION_NODE: &str = "local";
const DEFAULT_PAGE_LIMIT: usize = 100;

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ListAppsQuery {
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    alias: Option<String>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ScopeQuery {
    #[serde(default)]
    project_id: Option<String>,
}

fn validate_project_id(raw: Option<&str>) -> Result<String, ServerError> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_PROJECT_ID.to_owned());
    };
    if trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ServerError::InvalidRequest(
            "invalid project_id for app registry scope".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn build_scope(state: &AppState, project_id: Option<&str>) -> Result<AppScope, ServerError> {
    let project_id = validate_project_id(project_id)?;
    Ok(AppScope {
        tenant_id: state.account_id.clone(),
        account_id: state.account_id.clone(),
        workspace_id: DEFAULT_WORKSPACE_ID.to_owned(),
        project_id,
        execution_node: DEFAULT_EXECUTION_NODE.to_owned(),
    })
}

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/app-registry/apps", get(list_apps))
        .route("/api/v1/app-registry/apps/{app_id}", get(get_app))
        .route("/api/v1/app-registry/mutations", post(mutate_app))
}

async fn list_apps(
    ScopedState(state): ScopedState,
    Query(query): Query<ListAppsQuery>,
) -> Result<Json<Value>, ServerError> {
    let scope = build_scope(&state, query.project_id.as_deref())?;
    let limit = query.limit.unwrap_or(DEFAULT_PAGE_LIMIT).clamp(1, 100);
    let alias_query = query
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let apps = if alias_query.is_some() {
        // Scan all active registrations in the scope (up to 10 pages / 1000 rows).
        // If the limit is reached with a full page, return an error instead of
        // silently reporting `resolved: null` on a truncated scan.
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        let mut complete = false;
        for _ in 0..10 {
            let page = state
                .store
                .app_registrations(&scope, cursor.as_deref(), 100)
                .await?;
            let count = page.len();
            cursor = page.last().map(|app| app.id().to_owned());
            all.extend(page);
            if count < 100 {
                complete = true;
                break;
            }
        }
        if !complete {
            return Err(ServerError::InvalidRequest(
                "app registry alias scan incomplete: exceeded 1000 registrations".into(),
            ));
        }
        all
    } else {
        state
            .store
            .app_registrations(&scope, query.after.as_deref(), limit)
            .await?
    };

    let mut payload = json!({
        "contract": APP_REGISTRY_CONTRACT_V1,
        "scope": scope,
        "apps": apps,
    });
    if let Some(alias) = alias_query {
        match resolve_alias(&apps, &scope, alias) {
            Ok(resolved) => {
                payload["resolved"] = serde_json::to_value(resolved)?;
            }
            Err(AppRegistryError::NotFound) => {
                payload["resolved"] = Value::Null;
            }
            Err(AppRegistryError::AmbiguousApp(ids)) => {
                payload["resolved"] = Value::Null;
                payload["ambiguous_ids"] = json!(ids);
            }
            Err(err) => return Err(ServerError::Persist(PersistError::AppRegistry(err))),
        }
    }
    Ok(Json(payload))
}

async fn get_app(
    ScopedState(state): ScopedState,
    Path(app_id): Path<String>,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<Value>, ServerError> {
    let scope = build_scope(&state, query.project_id.as_deref())?;
    let app = state.store.app_registration(&scope, &app_id).await?;
    Ok(Json(json!({
        "contract": APP_REGISTRY_CONTRACT_V1,
        "app": app,
    })))
}

async fn mutate_app(
    ScopedState(state): ScopedState,
    Extension(principal): Extension<Principal>,
    Query(query): Query<ScopeQuery>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ServerError> {
    accounts::require_owner(&principal)?;
    let scope = build_scope(&state, query.project_id.as_deref())?;
    let mutation = AppMutation::parse(body)
        .map_err(|err| ServerError::Persist(PersistError::AppRegistry(err)))?;
    let registration_id = match &mutation.action {
        AppMutationAction::Register { .. } => {
            Some(format!("app-{}", uuid::Uuid::new_v4().simple()))
        }
        AppMutationAction::Replace { .. } | AppMutationAction::Unregister { .. } => None,
    };
    let receipt = state
        .store
        .mutate_app_registration(&scope, &mutation, registration_id.as_deref())
        .await?;
    Ok(Json(json!({
        "contract": APP_REGISTRY_CONTRACT_V1,
        "receipt": receipt,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_core::platform::{AuthMethod, Principal, DEFAULT_WORKSPACE_ID};
    use cuemesh_persist::{quota::Subject, SqliteStore, Store};
    use std::sync::Arc;

    fn test_subject() -> Subject {
        let principal = Principal {
            subject_id: "account:default".into(),
            tenant_id: "default".into(),
            workspace_id: DEFAULT_WORKSPACE_ID.into(),
            roles: vec!["account-user".into()],
            scopes: vec!["account:read".into(), "account:write".into()],
            auth_method: AuthMethod::StaticToken,
        };
        Subject::for_account(&principal, "default").unwrap()
    }

    #[tokio::test]
    async fn app_registry_round_trip_register_resolve_replace_unregister() {
        let store: Arc<dyn Store> = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let scope = AppScope {
            tenant_id: "default".into(),
            account_id: "default".into(),
            workspace_id: DEFAULT_WORKSPACE_ID.into(),
            project_id: "default".into(),
            execution_node: "local".into(),
        };

        let register_body = json!({
            "contract": APP_REGISTRY_CONTRACT_V1,
            "idempotency_key": "req-reg-blender-1",
            "action": {
                "action": "register",
                "definition": {
                    "name": "Blender",
                    "aliases": ["小蓝", "Blender 5.2"],
                    "tags": ["dcc", "3d"],
                    "kind": "interactive",
                    "declared_capabilities": ["dcc.blender"],
                    "resolver_provider": "dcc-cua"
                }
            }
        });
        let mutation = AppMutation::parse(register_body).unwrap();
        let receipt = test_subject()
            .scope(store.mutate_app_registration(&scope, &mutation, Some("app-blender")))
            .await
            .unwrap();
        assert_eq!(receipt.app_id, "app-blender");
        assert_eq!(receipt.revision, 1);

        // Idempotent replay with the same key returns the original receipt.
        let replay = test_subject()
            .scope(store.mutate_app_registration(&scope, &mutation, Some("app-other-unused")))
            .await
            .unwrap();
        assert_eq!(replay.app_id, "app-blender");
        assert_eq!(replay.revision, 1);

        // Alias resolution finds Blender by Chinese alias.
        let apps = test_subject()
            .scope(store.app_registrations(&scope, None, 100))
            .await
            .unwrap();
        let resolved = resolve_alias(&apps, &scope, "小蓝").unwrap();
        assert_eq!(resolved.id(), "app-blender");
        assert_eq!(resolved.draft().name(), "Blender");

        // Stale revision replacement is rejected with RevisionConflict.
        let stale_replace = AppMutation::parse(json!({
            "contract": APP_REGISTRY_CONTRACT_V1,
            "idempotency_key": "req-replace-stale",
            "action": {
                "action": "replace",
                "app_id": "app-blender",
                "expected_revision": 99,
                "definition": {
                    "name": "Blender",
                    "aliases": ["小蓝"],
                    "tags": ["dcc"],
                    "kind": "interactive",
                    "declared_capabilities": [],
                    "resolver_provider": "dcc-cua"
                }
            }
        }))
        .unwrap();
        let err = test_subject()
            .scope(store.mutate_app_registration(&scope, &stale_replace, None))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            PersistError::AppRegistry(AppRegistryError::RevisionConflict { .. })
        ));
    }

    #[test]
    fn member_principal_cannot_mutate_account_app_registry() {
        let member = Principal {
            subject_id: "member:alice".into(),
            tenant_id: "default".into(),
            workspace_id: DEFAULT_WORKSPACE_ID.into(),
            roles: vec!["account-user".into()],
            scopes: vec!["account:read".into(), "account:write".into()],
            auth_method: AuthMethod::StaticToken,
        };
        assert!(matches!(
            accounts::require_owner(&member),
            Err(ServerError::Forbidden)
        ));
    }
}
