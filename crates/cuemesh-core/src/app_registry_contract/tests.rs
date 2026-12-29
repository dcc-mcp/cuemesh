use super::*;
use cuemesh_manifest::profile::PluginEntry;
use serde_json::json;

fn scope() -> AppScope {
    AppScope {
        tenant_id: "studio".into(),
        account_id: "artist".into(),
        workspace_id: "work".into(),
        project_id: "shot".into(),
        execution_node: "node-1".into(),
    }
}

fn definition(name: &str, aliases: &[&str], provider: &str) -> AppDraft {
    DraftWire {
        name: name.into(),
        aliases: aliases.iter().map(|alias| (*alias).into()).collect(),
        tags: vec!["tools".into()],
        kind: AppKind::Interactive,
        declared_capabilities: vec!["scene.inspect".into()],
        resolver_provider: provider.into(),
    }
    .validate()
    .unwrap()
}

fn registered(scope: AppScope, id: &str, name: &str, provider: &str) -> AppDefinition {
    AppDefinition::register(scope, id.into(), definition(name, &["editor"], provider)).unwrap()
}

fn plugin(id: &str) -> PluginEntry {
    PluginEntry {
        id: id.into(),
        name: id.into(),
        disabled: false,
        order: 80,
        config: json!({}),
    }
}

fn fixture() -> Value {
    let doc = include_str!("../../../../docs/app-registry-contract.md").replace("\r\n", "\n");
    let sample = doc
        .split_once("```json\n")
        .unwrap()
        .1
        .split_once("\n```")
        .unwrap()
        .0;
    serde_json::from_str(sample).unwrap()
}

#[test]
fn documented_registration_is_executable_metadata_contract_fixture() {
    let wire = fixture();
    let mutation = AppMutation::parse(wire.clone()).unwrap();
    assert_eq!(mutation.idempotency_key, "register-editor-1");
    let AppMutationAction::Register { definition } = mutation.action else {
        panic!("expected an app registration");
    };
    assert_eq!(definition.kind(), AppKind::Interactive);
    assert_eq!(definition.declared_capabilities(), ["scene.inspect"]);
    let app = AppDefinition::register(scope(), "app-1".into(), definition).unwrap();
    let serialized = serde_json::to_value(&app).unwrap();
    assert_eq!(serialized["id"], "app-1");
    assert_eq!(serialized["revision"], 1);
    assert_eq!(serialized["name"], wire["action"]["definition"]["name"]);
    assert_eq!(serialized["scope"]["execution_node"], "node-1");
    assert!(serialized.get("verified_capabilities").is_none());
    assert!(serialized.get("grants").is_none());
    assert!(serialized.get("installation").is_none());
}

#[test]
fn parser_rejects_untrusted_authority_execution_and_readiness_fields() {
    for (field, value) in [
        ("scope", json!({"account_id": "other"})),
        ("revision", json!(99)),
        ("executable", json!("opaque-or-path")),
        ("env", json!({"SECRET": "value"})),
        ("grants", json!(["*"])),
        ("verified_capabilities", json!(["scene.inspect"])),
        ("install", json!(true)),
    ] {
        let mut wire = fixture();
        wire["action"]["definition"][field] = value;
        assert!(AppMutation::parse(wire).is_err(), "{field} accepted");
    }
    let mut wire = fixture();
    wire["scope"] = json!({"execution_node": "other"});
    assert!(AppMutation::parse(wire).is_err());
}

#[test]
fn strict_version_and_mutation_envelopes_are_required() {
    let mut wire = fixture();
    wire["contract"] = json!("cuemesh.app-registry.v0");
    assert!(matches!(
        AppMutation::parse(wire),
        Err(AppRegistryError::Incompatible)
    ));
    let mut wire = fixture();
    wire.as_object_mut().unwrap().remove("idempotency_key");
    assert!(AppMutation::parse(wire).is_err());
    let mut wire = fixture();
    wire["idempotency_key"] = json!("");
    assert!(AppMutation::parse(wire).is_err());
    let mut wire = fixture();
    wire["action"] = json!({"action":"unregister","app_id":"app-1","expected_revision":0});
    assert!(AppMutation::parse(wire).is_err());
    let mut wire = fixture();
    wire["action"] = json!({"action":"unregister","app_id":"../other","expected_revision":1});
    assert!(AppMutation::parse(wire).is_err());
}

#[test]
fn declarations_reject_duplicate_alias_or_capability_and_oversized_inputs() {
    let mut wire = fixture();
    wire["action"]["definition"]["aliases"] = json!(["Editor", " editor "]);
    assert!(matches!(
        AppMutation::parse(wire),
        Err(AppRegistryError::InvalidDefinition)
    ));
    let mut wire = fixture();
    wire["action"]["definition"]["declared_capabilities"] =
        json!(["scene.inspect", "scene.inspect"]);
    assert!(AppMutation::parse(wire).is_err());
    let mut wire = fixture();
    wire["action"]["definition"]["name"] = json!("x".repeat(129));
    assert!(AppMutation::parse(wire).is_err());
}

#[test]
fn alias_lookup_is_scoped_and_never_selects_an_ambiguous_candidate() {
    let own = scope();
    let mut foreign = own.clone();
    foreign.execution_node = "node-2".into();
    let a = registered(own.clone(), "a", "Editor A", "studio.resolve");
    let b = registered(own.clone(), "b", "Editor B", "studio.resolve");
    let c = registered(foreign.clone(), "c", "Editor C", "studio.resolve");
    assert_eq!(resolve_alias([&a, &c], &own, " EDITOR ").unwrap().id(), "a");
    assert!(matches!(
        resolve_alias([&b, &a, &c], &own, "editor"),
        Err(AppRegistryError::AmbiguousApp(ids)) if ids == vec!["a", "b"]
    ));
    assert!(matches!(
        resolve_alias([&a], &foreign, "editor"),
        Err(AppRegistryError::NotFound)
    ));
    assert_eq!(
        resolve_alias([&a, &c], &foreign, "editor").unwrap().id(),
        "c"
    );
}

#[test]
fn replacement_and_unregister_preconditions_use_exact_scope_and_revision() {
    let own = scope();
    let a = registered(own.clone(), "a", "Editor A", "studio.resolve");
    let mut wire = fixture();
    let draft_wire = wire["action"]["definition"].clone();
    wire["action"] = json!({
        "action":"replace",
        "app_id":"a",
        "expected_revision":1,
        "definition":draft_wire
    });
    let AppMutationAction::Replace {
        app_id,
        expected_revision,
        definition: draft,
    } = AppMutation::parse(wire).unwrap().action
    else {
        panic!("expected replacement");
    };
    let revised = a
        .replace(&own, &app_id, expected_revision, draft.clone())
        .unwrap();
    assert_eq!(revised.id(), a.id());
    assert_eq!(revised.revision(), 2);
    assert_eq!(a.revision(), 1);
    assert!(matches!(
        revised.replace(&own, &app_id, 1, draft.clone()),
        Err(AppRegistryError::RevisionConflict {
            expected: 1,
            current: 2
        })
    ));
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
        assert!(matches!(
            revised.replace(&foreign, &app_id, 2, draft.clone()),
            Err(AppRegistryError::NotFound)
        ));
        assert!(matches!(
            revised.check_revision(&foreign, &app_id, 2),
            Err(AppRegistryError::NotFound)
        ));
    }
    let unregister = AppMutation::parse(json!({
        "contract":APP_REGISTRY_CONTRACT_V1,
        "idempotency_key":"remove-a",
        "action":{"action":"unregister","app_id":"a","expected_revision":2}
    }))
    .unwrap();
    let AppMutationAction::Unregister {
        app_id,
        expected_revision,
    } = unregister.action
    else {
        panic!("expected unregister");
    };
    revised
        .check_revision(&own, &app_id, expected_revision)
        .unwrap();
    assert!(matches!(
        revised.check_revision(&own, &app_id, 1),
        Err(AppRegistryError::RevisionConflict { .. })
    ));
}

#[test]
fn resolver_selection_reuses_the_real_harness_and_never_silently_falls_back() {
    let own = scope();
    let app = registered(own.clone(), "a", "Editor A", "studio.resolve");
    let harness = HarnessKernel::default_local();
    assert!(AppResolverSelection::bind(&own, &app, &harness, "studio.resolve").is_err());

    harness.mount_plugin(plugin("studio.other")).unwrap();
    assert!(matches!(
        AppResolverSelection::bind(&own, &app, &harness, "studio.other"),
        Err(AppRegistryError::ResolverUnavailable)
    ));

    harness.mount_plugin(plugin("studio.resolve")).unwrap();
    let selection = AppResolverSelection::bind(&own, &app, &harness, "studio.resolve").unwrap();
    assert_eq!(selection.provider().provider_id(), "studio.resolve");
    selection.verify_current(&own, &app, &harness).unwrap();

    for foreign in [
        AppScope {
            account_id: "other".into(),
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
        assert!(selection.verify_current(&foreign, &app, &harness).is_err());
        assert!(AppResolverSelection::bind(&foreign, &app, &harness, "studio.resolve").is_err());
    }
    let changed = app
        .replace(&own, "a", 1, definition("Renamed", &[], "studio.resolve"))
        .unwrap();
    assert!(matches!(
        selection.verify_current(&own, &changed, &harness),
        Err(AppRegistryError::StaleBinding)
    ));
    harness.toggle_plugin("studio.resolve", false).unwrap();
    assert!(selection.verify_current(&own, &app, &harness).is_err());
    harness.toggle_plugin("studio.resolve", true).unwrap();
    assert!(selection.verify_current(&own, &app, &harness).is_err());
    let fresh = AppResolverSelection::bind(&own, &app, &harness, "studio.resolve").unwrap();
    fresh.verify_current(&own, &app, &harness).unwrap();
    harness
        .replace_plugin_config("studio.resolve", json!({"changed": true}))
        .unwrap();
    assert!(fresh.verify_current(&own, &app, &harness).is_err());
}

#[test]
fn aliases_conflict_only_with_other_records_in_the_same_resolved_scope() {
    let own = scope();
    let foreign = AppScope {
        execution_node: "other".into(),
        ..own.clone()
    };
    let a = registered(own.clone(), "a", "Editor A", "studio.resolve");
    let b = registered(own.clone(), "b", "Editor B", "studio.resolve");
    let c = registered(foreign, "c", "Editor C", "studio.resolve");
    assert!(matches!(
        a.check_alias_conflicts([&a, &b, &c]),
        Err(AppRegistryError::AliasConflict(ids)) if ids == vec!["b"]
    ));
    a.check_alias_conflicts([&a, &c]).unwrap();
    let renamed = a
        .replace(&own, "a", 1, definition("Editor B", &[], "studio.resolve"))
        .unwrap();
    assert!(matches!(
        renamed.check_alias_conflicts([&a, &b]),
        Err(AppRegistryError::AliasConflict(ids)) if ids == vec!["b"]
    ));
}
