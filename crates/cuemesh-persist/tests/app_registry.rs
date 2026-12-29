use cuemesh_core::{
    app_registry_contract::{AppMutation, AppRegistryError, AppScope, APP_REGISTRY_CONTRACT_V1},
    platform::Principal,
};
use cuemesh_persist::{
    app_registry::AppMutationKind, quota::Subject, PersistError, PostgresStore, SqliteStore, Store,
    TenantStorage,
};
use serde_json::{json, Value};

fn scope() -> AppScope {
    AppScope {
        tenant_id: "studio".into(),
        account_id: "default".into(),
        workspace_id: "workspace".into(),
        project_id: "shot".into(),
        execution_node: "artist-01".into(),
    }
}

fn definition(name: &str, aliases: &[&str]) -> Value {
    json!({
        "name":name,
        "aliases":aliases,
        "kind":"interactive",
        "declared_capabilities":["scene.inspect"],
        "resolver_provider":"studio.resolve"
    })
}

fn mutation(key: &str, action: Value) -> AppMutation {
    AppMutation::parse(json!({
        "contract":APP_REGISTRY_CONTRACT_V1,
        "idempotency_key":key,
        "action":action
    }))
    .unwrap()
}

fn register(key: &str, name: &str, aliases: &[&str]) -> AppMutation {
    mutation(
        key,
        json!({"action":"register", "definition":definition(name, aliases)}),
    )
}

fn replace(key: &str, id: &str, revision: u64, name: &str) -> AppMutation {
    mutation(
        key,
        json!({
            "action":"replace",
            "app_id":id,
            "expected_revision":revision,
            "definition":definition(name, &[])
        }),
    )
}

fn unregister(key: &str, id: &str, revision: u64) -> AppMutation {
    mutation(
        key,
        json!({"action":"unregister","app_id":id,"expected_revision":revision}),
    )
}

fn is_not_found(result: Result<cuemesh_core::app_registry_contract::AppDefinition, PersistError>) {
    assert!(matches!(
        result,
        Err(PersistError::AppRegistry(AppRegistryError::NotFound))
    ));
}

// The same contract exercises both backends. A new allocation on retry must
// not insert a second registration; the first committed result is immutable.
async fn lifecycle(store: &dyn Store, observer: &dyn Store) {
    let scope = scope();
    let create = register("create-a", "Editor A", &["editor"]);
    let first = store
        .mutate_app_registration(&scope, &create, Some("app-a"))
        .await
        .unwrap();
    assert_eq!(first.kind, AppMutationKind::Registered);
    assert_eq!(first.app_id, "app-a");
    assert_eq!(first.revision, 1);
    assert_eq!(
        observer.app_registration(&scope, "app-a").await.unwrap(),
        first.app.clone().unwrap()
    );
    assert_eq!(
        store
            .mutate_app_registration(&scope, &create, Some("unused-id"))
            .await
            .unwrap(),
        first
    );
    assert!(matches!(
        store
            .mutate_app_registration(
                &scope,
                &register("create-a", "Changed", &[]),
                Some("unused-id")
            )
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        store
            .mutate_app_registration(
                &scope,
                &register("alias-conflict", "Other editor", &[" EDITOR "]),
                Some("app-b")
            )
            .await,
        Err(PersistError::AppRegistry(AppRegistryError::AliasConflict(ids))) if ids == vec!["app-a"]
    ));
    store
        .mutate_app_registration(
            &scope,
            &register("create-b", "Editor B", &[]),
            Some("app-b"),
        )
        .await
        .unwrap();
    assert_eq!(
        observer.app_registrations(&scope, None, 1).await.unwrap()[0].id(),
        "app-a"
    );
    assert_eq!(
        observer
            .app_registrations(&scope, Some("app-a"), 1)
            .await
            .unwrap()[0]
            .id(),
        "app-b"
    );
    assert!(observer
        .app_registrations(&scope, Some("app-b"), 1)
        .await
        .unwrap()
        .is_empty());

    let edit = replace("replace-a", "app-a", 1, "New name");
    let second = store
        .mutate_app_registration(&scope, &edit, None)
        .await
        .unwrap();
    assert_eq!(second.kind, AppMutationKind::Replaced);
    assert_eq!(second.revision, 2);
    assert_eq!(
        observer.app_registration(&scope, "app-a").await.unwrap(),
        second.app.clone().unwrap()
    );
    assert!(matches!(
        observer
            .mutate_app_registration(&scope, &replace("stale", "app-a", 1, "No"), None)
            .await,
        Err(PersistError::AppRegistry(
            AppRegistryError::RevisionConflict {
                expected: 1,
                current: 2
            }
        ))
    ));
    assert_eq!(
        observer
            .mutate_app_registration(&scope, &create, None)
            .await
            .unwrap(),
        first
    );

    let remove = unregister("remove-a", "app-a", 2);
    let removed = observer
        .mutate_app_registration(&scope, &remove, None)
        .await
        .unwrap();
    assert_eq!(removed.kind, AppMutationKind::Unregistered);
    assert_eq!(removed.revision, 3);
    assert!(removed.app.is_none());
    is_not_found(store.app_registration(&scope, "app-a").await);
    assert_eq!(
        store
            .mutate_app_registration(&scope, &remove, None)
            .await
            .unwrap(),
        removed
    );
    assert_eq!(
        store
            .mutate_app_registration(&scope, &edit, None)
            .await
            .unwrap(),
        second
    );
    assert!(matches!(
        store
            .mutate_app_registration(
                &scope,
                &register("recycle-a", "New app", &[]),
                Some("app-a")
            )
            .await,
        Err(PersistError::Conflict(_))
    ));
    let apps = store.app_registrations(&scope, None, 100).await.unwrap();
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].id(), "app-b");
}

#[tokio::test]
async fn sqlite_app_registry_replays_first_commit_and_persists_across_reopen() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("metadata.db");
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    let observer = SqliteStore::open(&path).unwrap();
    lifecycle(&store, &observer).await;
    drop(observer);
    drop(store);

    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(
        reopened
            .app_registrations(&scope(), None, 100)
            .await
            .unwrap()[0]
            .id(),
        "app-b"
    );
    let original = reopened
        .mutate_app_registration(
            &scope(),
            &register("create-a", "Editor A", &["editor"]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(original.revision, 1);
    assert_eq!(original.app.unwrap().draft().name(), "Editor A");
    is_not_found(reopened.app_registration(&scope(), "app-a").await);
}

#[tokio::test]
async fn scoped_rows_and_idempotency_are_not_shared_across_scope_or_subject() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let own = scope();
    let create = register("same-key", "Editor A", &[]);
    store
        .mutate_app_registration(&own, &create, Some("app-a"))
        .await
        .unwrap();
    for foreign in [
        AppScope {
            tenant_id: "other".into(),
            ..own.clone()
        },
        AppScope {
            account_id: "other".into(),
            ..own.clone()
        },
        AppScope {
            workspace_id: "other".into(),
            ..own.clone()
        },
        AppScope {
            project_id: "other".into(),
            ..own.clone()
        },
        AppScope {
            execution_node: "other".into(),
            ..own.clone()
        },
    ] {
        is_not_found(store.app_registration(&foreign, "app-a").await);
        assert!(store
            .app_registrations(&foreign, None, 100)
            .await
            .unwrap()
            .is_empty());
        is_not_found(
            store
                .mutate_app_registration(&foreign, &replace("edit", "app-a", 1, "No"), None)
                .await
                .map(|receipt| receipt.app.unwrap()),
        );
        let separate = store
            .mutate_app_registration(&foreign, &create, Some("foreign-id"))
            .await
            .unwrap();
        assert_eq!(separate.app_id, "foreign-id");
    }

    let owner = Principal::local_owner();
    let subject = Subject::for_account(&owner, &own.account_id).unwrap();
    let foreign = AppScope {
        account_id: "other".into(),
        ..own.clone()
    };
    subject
        .scope(async {
            is_not_found(store.app_registration(&foreign, "foreign-id").await);
            assert!(matches!(
                store.app_registrations(&foreign, None, 100).await,
                Err(PersistError::AppRegistry(AppRegistryError::NotFound))
            ));
            assert!(matches!(
                store.mutate_app_registration(&foreign, &create, None).await,
                Err(PersistError::AppRegistry(AppRegistryError::NotFound))
            ));
            let owner_receipt = store
                .mutate_app_registration(
                    &own,
                    &register("same-key", "Owner editor", &[]),
                    Some("owner-app"),
                )
                .await
                .unwrap();
            assert_eq!(owner_receipt.app_id, "owner-app");
            assert_eq!(
                store
                    .app_registrations(&own, None, 100)
                    .await
                    .unwrap()
                    .len(),
                2
            );
        })
        .await;
}

#[tokio::test]
async fn sqlite_failure_writing_receipt_rolls_back_the_metadata_mutation() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("metadata.db");
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    let block = || {
        connection
            .execute_batch(
                "CREATE TRIGGER block_receipt BEFORE INSERT ON app_registry_receipts
         BEGIN SELECT RAISE(ABORT,'fixture receipt fault'); END;",
            )
            .unwrap()
    };
    let unblock = || {
        connection
            .execute_batch("DROP TRIGGER block_receipt;")
            .unwrap()
    };
    let scope = scope();
    let create = register("create", "Editor", &[]);
    block();
    assert!(store
        .mutate_app_registration(&scope, &create, Some("app-a"))
        .await
        .is_err());
    assert!(store
        .app_registrations(&scope, None, 100)
        .await
        .unwrap()
        .is_empty());
    unblock();
    store
        .mutate_app_registration(&scope, &create, Some("app-a"))
        .await
        .unwrap();

    let edit = replace("edit", "app-a", 1, "Renamed");
    block();
    assert!(store
        .mutate_app_registration(&scope, &edit, None)
        .await
        .is_err());
    assert_eq!(
        store
            .app_registration(&scope, "app-a")
            .await
            .unwrap()
            .revision(),
        1
    );
    unblock();
    store
        .mutate_app_registration(&scope, &edit, None)
        .await
        .unwrap();
    assert_eq!(
        store
            .app_registration(&scope, "app-a")
            .await
            .unwrap()
            .revision(),
        2
    );
}

#[tokio::test]
async fn sqlite_append_migration_preserves_existing_settings() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("legacy.db");
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    store
        .replace_settings("fixture", 0, json!({"saved":"yes"}))
        .await
        .unwrap();
    drop(store);
    // Build the immediately preceding schema in this disposable fixture only.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("DROP TABLE app_registry_receipts; DROP TABLE app_registry_records;")
        .unwrap();
    raw.pragma_update(None, "user_version", SqliteStore::SCHEMA_VERSION as i64 - 1)
        .unwrap();
    drop(raw);
    let upgraded = SqliteStore::open(&path).unwrap();
    upgraded.migrate().await.unwrap();
    upgraded.migrate().await.unwrap();
    assert_eq!(
        upgraded.settings("fixture").await.unwrap(),
        (1, json!({"saved":"yes"}))
    );
    upgraded
        .mutate_app_registration(&scope(), &register("create", "Editor", &[]), Some("app-a"))
        .await
        .unwrap();
    assert_eq!(
        upgraded
            .app_registration(&scope(), "app-a")
            .await
            .unwrap()
            .revision(),
        1
    );
}

#[test]
#[ignore = "requires disposable non-bypass PostgreSQL database"]
fn postgres_app_registry_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    // Match the existing migrations fixture: isolate from the other Full
    // harness contracts in this disposable cluster, not the default schema.
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let schema = format!("app_registry_{}", std::process::id());
    raw.batch_execute(&format!("CREATE SCHEMA {schema}"))
        .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(async {
        let store = PostgresStore::open_with_pool_size(url.as_str(), 1)
            .await
            .unwrap();
        store.validate_role().unwrap();
        store.migrate().await.unwrap();
        let observer = PostgresStore::open_with_pool_size(url.as_str(), 1)
            .await
            .unwrap();
        lifecycle(&store, &observer).await;
    });
}
