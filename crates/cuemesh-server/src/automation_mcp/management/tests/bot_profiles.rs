use super::*;

async fn advertised(scope: &Scope, read: bool, write: bool) {
    let list = invoke(scope, "tools/list", json!({})).await;
    let caps = call(scope, "get_effective_capabilities", json!({}), false).await;
    for (tool, permission, expected) in [
        ("list_bot_runtimes", "read", read),
        ("create_bot", "write", write),
    ] {
        assert_eq!(
            list["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == tool),
            expected
        );
        assert_eq!(caps["domains"]["bots"][permission], expected);
        assert_eq!(
            caps["tools"]["available"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == tool),
            expected
        );
    }
}

async fn denied(scope: &Scope) {
    advertised(scope, false, false).await;
    call(scope, "list_bot_runtimes", json!({}), true).await;
    call(
        scope,
        "create_bot",
        json!({"template_id":"worker","name":"Denied"}),
        true,
    )
    .await;
}

#[tokio::test]
async fn selected_runtime_is_real_and_shared_with_native_profiles_without_inheriting_authority() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    advertised(&scope, true, true).await;
    let directory = f.http(AGENTS, Value::Null, StatusCode::OK).await;
    let list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert_eq!(
        list,
        json!({"runtimes":[{"template_id":"buddy"},{"template_id":"worker"},{"template_id":"model"}],"truncated":false})
    );
    for item in list["runtimes"].as_array().unwrap() {
        assert!(directory["templates"]
            .as_array()
            .unwrap()
            .contains(&item["template_id"]));
    }
    let bot = call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"  Layout  "}),
        false,
    )
    .await;
    let id = bot["id"].as_str().unwrap();
    assert!(id.starts_with("custom-"));
    assert_eq!(
        bot,
        json!({"id":id, "name":"Layout","template_id":"worker"})
    );
    let fresh = custom_agents::for_agent(&f.state, id).await.unwrap();
    let agent = fresh.agent(id).unwrap();
    let original = f.state.directory.agent("worker").unwrap();
    let transport = &agent.entrypoints["acp"];
    assert_eq!(transport.command, original.entrypoints["acp"].command);
    assert_eq!(transport.extra["protocol"], "claude-cli");
    assert!(!enabled(transport));
    assert!(agent.instructions.is_none() && agent.role.is_none());
    assert!(agent.mcp_servers.items.is_empty() && agent.skills.items.is_empty());
    assert!(agent
        .tags
        .contains(&"cuemesh:runtime-source:worker".to_string()));
    for key in ["permission_mode", "leader_memory", "env"] {
        assert!(!transport.extra.contains_key(key));
    }
    let (_, settings) = f.state.store.settings("custom-agents").await.unwrap();
    for private in [
        "fixture-only",
        "private fixture instructions",
        "bypassPermissions",
        "command",
        OWNER,
    ] {
        assert!(!settings.to_string().contains(private));
    }
    let native = f
        .http(
            AGENTS,
            json!({"template_id":"worker","name":"Native","instructions":"owner settings"}),
            StatusCode::CREATED,
        )
        .await;
    assert_eq!(native["instructions"], "owner settings");
    let after = f.http(AGENTS, Value::Null, StatusCode::OK).await;
    assert!(after["agents"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["id"] == id));
    assert_eq!(directory["templates"], after["templates"]);
    call(
        &scope,
        "create_bot",
        json!({"template_id":id,"name":"Recursive"}),
        true,
    )
    .await;
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 1);
}

#[tokio::test]
async fn both_owner_entrypoints_admit_but_cookies_and_context_cannot_mint_a_grant() {
    for explicit_owner in [false, true] {
        let f = Fixture::new().await;
        let session = personal::ensure_personal_session(&f.state, "buddy")
            .await
            .unwrap();
        let browser = cookie(&f.app).await;
        let token = if explicit_owner {
            OWNER
        } else {
            browser.as_str()
        };
        request(
            &f.app,
            &format!("/api/v1/sessions/{}/runs", session.id),
            Some(token),
            json!({"content":"Prepare","context":{"kind":"other","app":"desktop",
                "attrs":{"role":"lead","actor":"owner","bot_profiles":true}}}),
            StatusCode::ACCEPTED,
        )
        .await;
        let scope = f.claim().await;
        if explicit_owner {
            advertised(&scope, true, true).await;
        } else {
            denied(&scope).await;
        }
    }
}

#[tokio::test]
async fn nonleaders_custom_copies_and_untrusted_sources_cannot_impersonate_the_lead() {
    for (agent, source) in [
        ("worker", "desktop"),
        ("buddy", "schedule"),
        ("buddy", "web"),
        ("copy", "desktop"),
    ] {
        let f = Fixture::new().await;
        let id = if agent == "copy" {
            let profile = f
                .http(
                    AGENTS,
                    json!({"name":"Copy","template_id":"buddy"}),
                    StatusCode::CREATED,
                )
                .await;
            profile["id"].as_str().unwrap().to_owned()
        } else {
            agent.to_owned()
        };
        f.http(
            &format!("/api/v1/personal/{id}/runs"),
            json!({"content":"Test access","source":source}),
            StatusCode::ACCEPTED,
        )
        .await;
        let scope = f.claim().await;
        denied(&scope).await;
    }
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    f.http(
        &format!("/api/v1/sessions/{}/runs", session.id),
        json!({"content":"Regular thread"}),
        StatusCode::ACCEPTED,
    )
    .await;
    denied(&f.claim().await).await;
}

#[tokio::test]
async fn direct_calls_recheck_policy_lease_and_revocation_after_discovery() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    let mut stale = scope.clone();
    stale.lease_generation += 1;
    denied(&stale).await;
    f.policy(json!({"runtimes":{"worker":"disabled","model":"read_only"}}));
    let list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert_eq!(list["runtimes"], json!([{"template_id":"buddy"}]));
    call(
        &scope,
        "create_bot",
        json!({"name":"New","template_id":"worker"}),
        true,
    )
    .await;
    f.policy(json!({"mcp_servers":{"cuemesh_automation":"read_only"}}));
    advertised(&scope, true, false).await;
    call(
        &scope,
        "create_bot",
        json!({"name":"New","template_id":"buddy"}),
        true,
    )
    .await;
    f.policy(json!({}));
    f.http(
        "/api/v1/sessions/personal_buddy/policy/revoke",
        json!({"expected_revision":0}),
        StatusCode::OK,
    )
    .await;
    denied(&scope).await;
    assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 0);
}

#[tokio::test]
async fn unknown_fields_invalid_profiles_and_disabled_templates_never_reach_storage() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    let input = json!({"name":"New","template_id":"worker"});
    for key in [
        "id",
        "agent_id",
        "role",
        "model",
        "command",
        "token",
        "env",
        "instructions",
        "permissions",
        "mcp_servers",
        "channels",
        "im",
        "deploy",
        "start",
    ] {
        let mut attack = input.clone();
        attack[key] = json!("fixture-input");
        let error = call(&scope, "create_bot", attack, true).await;
        assert!(!error.to_string().contains("fixture-input"));
    }
    call(
        &scope,
        "list_bot_runtimes",
        json!({"agent_id":"other"}),
        true,
    )
    .await;
    for id in [
        "off",
        "missing",
        "no-chat",
        "unknown",
        "worker ",
        "../worker",
        "fixture-owner",
    ] {
        let error = call(
            &scope,
            "create_bot",
            json!({"name":"New","template_id":id}),
            true,
        )
        .await;
        assert!(!error.to_string().contains(OWNER));
    }
    for name in [
        " ".to_owned(),
        "owner".into(),
        "main  AGENT".into(),
        "buddy".into(),
        "name\ncommands".into(),
        OWNER.into(),
        "a".repeat(241),
    ] {
        call(
            &scope,
            "create_bot",
            json!({"name":name,"template_id":"worker"}),
            true,
        )
        .await;
    }
    assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 0);
}

#[tokio::test]
async fn concurrent_creates_check_quota_at_the_merged_revision() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    let mut profiles = json!({});
    for i in 0..49 {
        profiles[format!("custom-fixture-{i}")] =
            json!({"name":format!("Existing {i}"),"template_id":"worker"});
    }
    f.state
        .store
        .merge_settings("custom-agents", 0, profiles)
        .await
        .unwrap();
    let create = |name: &str| {
        bots::call(
            &scope,
            "create_bot",
            json!({"name":name,"template_id":"model"}),
        )
    };
    let (a, b) = tokio::join!(create("Final"), create("Another"));
    assert_ne!(a.is_ok(), b.is_ok());
    assert!(create("Overflow").await.is_err());
    let (_, after) = f.state.store.settings("custom-agents").await.unwrap();
    assert_eq!(after.as_object().unwrap().len(), 50);
}

#[tokio::test]
async fn policy_relaxation_cannot_add_a_template_or_upgrade_read_only_turns() {
    let f = Fixture::new().await;
    f.policy(json!({"runtimes":{"worker":"disabled"}}));
    let scope = f.lead().await;
    f.policy(json!({}));
    let list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert!(!list.to_string().contains("worker"));
    call(
        &scope,
        "create_bot",
        json!({"name":"Layout","template_id":"worker"}),
        true,
    )
    .await;
    let f = Fixture::new().await;
    f.http(
        "/api/v1/personal/buddy/runs",
        json!({"content":"Inspect runtimes","options":{"permission_mode":"read-only"}}),
        StatusCode::ACCEPTED,
    )
    .await;
    let read_only = f.claim().await;
    advertised(&read_only, true, false).await;
    call(
        &read_only,
        "create_bot",
        json!({"name":"Layout","template_id":"worker"}),
        true,
    )
    .await;
    assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 0);
}

#[tokio::test]
async fn duplicate_display_names_are_rejected_without_overwriting_native_or_saved_profiles() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    f.http(
        AGENTS,
        json!({"name":"Layout","template_id":"worker"}),
        StatusCode::CREATED,
    )
    .await;
    call(
        &scope,
        "create_bot",
        json!({"name":"lAyOuT","template_id":"worker"}),
        true,
    )
    .await;
    let saved = call(
        &scope,
        "create_bot",
        json!({"name":"Lighting","template_id":"model"}),
        false,
    )
    .await;
    call(
        &scope,
        "create_bot",
        json!({"name":"Lighting","template_id":"worker"}),
        true,
    )
    .await;
    let id = saved["id"].as_str().unwrap();
    let directory = custom_agents::for_agent(&f.state, id).await.unwrap();
    let agent = directory.agent(id).unwrap();
    let resolved = directory.team().resolve_model_api(agent).unwrap();
    assert_eq!(resolved.model.as_deref(), Some("configured-model"));
    assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 2);
}
