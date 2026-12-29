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
        list["runtimes"],
        json!([{"template_id":"buddy"},{"template_id":"worker"},{"template_id":"model"}])
    );
    assert_eq!(list["truncated"], false);
    assert_eq!(list["profession_catalog"]["version"], 2);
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
async fn profession_bot_profiles_are_persistent_and_do_not_grant_resources() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    let list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    let categories = list["profession_catalog"]["categories"].as_array().unwrap();
    let category_ids: Vec<_> = categories
        .iter()
        .map(|c| c["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        category_ids,
        vec!["art", "qa", "engineering", "game-design"]
    );
    for category in categories {
        for field in ["name", "name_zh", "description", "description_zh"] {
            assert!(
                category[field]
                    .as_str()
                    .is_some_and(|value| !value.trim().is_empty()),
                "category {} missing {field}",
                category["id"]
            );
        }
    }
    let recipes = list["profession_catalog"]["templates"].as_array().unwrap();
    let ids: std::collections::BTreeSet<_> =
        recipes.iter().map(|p| p["id"].as_str().unwrap()).collect();
    assert_eq!(ids.len(), 10);
    assert_eq!(ids.len(), recipes.len());
    let art_ids: std::collections::BTreeSet<_> = recipes
        .iter()
        .filter(|p| p["category"] == "art")
        .map(|p| p["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        art_ids,
        std::collections::BTreeSet::from([
            "generalist",
            "modeling",
            "material",
            "rigging-animation",
            "vfx",
            "lighting-rendering",
            "technical-artist-qa",
        ])
    );
    assert_eq!(
        list["profession_catalog"]["skill_binding_status"],
        "not_granted_by_template"
    );
    assert_eq!(list["profession_catalog"]["custom_supported"], true);
    for recipe in recipes {
        assert!(
            category_ids.contains(&recipe["category"].as_str().unwrap_or("")),
            "recipe {} has unknown category {}",
            recipe["id"],
            recipe["category"]
        );
        assert!(recipe["version"].as_u64().is_some_and(|v| v >= 1));
        for field in [
            "name",
            "name_zh",
            "description",
            "description_zh",
            "instructions",
            "example_task",
            "expected_evidence",
        ] {
            assert!(
                recipe[field]
                    .as_str()
                    .is_some_and(|value| !value.trim().is_empty()),
                "recipe {} missing {field}",
                recipe["id"]
            );
        }
        assert!(recipe["capability_hints"]
            .as_array()
            .is_some_and(|hints| !hints.is_empty()));
        let object = recipe.as_object().unwrap();
        for forbidden in [
            "token",
            "secret",
            "password",
            "credential",
            "api_key",
            "account_id",
            "permission_mode",
            "mcp_servers",
            "skills",
        ] {
            assert!(
                !object.contains_key(forbidden),
                "recipe {} contains forbidden field {forbidden}",
                recipe["id"]
            );
        }
    }
    let existing_sessions = f.state.store.list_sessions().await.unwrap().len();
    let existing_tasks = f.state.store.list_tasks().await.unwrap().len();
    let mut bots = Vec::new();
    for (profession_id, expected_category, name) in [
        ("modeling", "art", "Modeling Fixture"),
        ("vfx", "art", "VFX Fixture"),
        ("qa-engineer", "qa", "QA Fixture"),
        (
            "engineering-developer",
            "engineering",
            "Engineering Fixture",
        ),
        ("game-designer", "game-design", "Design Fixture"),
    ] {
        let receipt = call(
            &scope,
            "create_bot",
            json!({"template_id":"worker","name":name,"profession_id":profession_id}),
            false,
        )
        .await;
        assert_eq!(receipt["category"], expected_category);
        assert_eq!(receipt["profession_id"], profession_id);
        assert_eq!(receipt["skill_binding_status"], "not_granted_by_template");
        let id = receipt["id"].as_str().unwrap().to_owned();
        let directory = custom_agents::for_agent(&f.state, &id).await.unwrap();
        let agent = directory.agent(&id).unwrap();
        let template = recipes
            .iter()
            .find(|item| item["id"] == profession_id)
            .unwrap();
        assert_eq!(
            agent.instructions.as_deref(),
            template["instructions"].as_str()
        );
        assert!(agent
            .tags
            .contains(&format!("cuemesh:profession:{profession_id}")));
        assert!(agent.mcp_servers.items.is_empty() && agent.skills.items.is_empty());
        assert_eq!(agent.capabilities.mcp, Capability::Unsupported);
        assert_eq!(agent.capabilities.skills, Capability::Unsupported);
        assert_eq!(agent.capabilities.channels, Capability::Unsupported);
        assert!(!agent.entrypoints["acp"]
            .extra
            .contains_key("permission_mode"));
        let reopened = f
            .http(&format!("{AGENTS}/{id}"), Value::Null, StatusCode::OK)
            .await;
        assert_eq!(reopened["instructions"], template["instructions"]);
        bots.push(id);
    }
    assert_ne!(bots[0], bots[1]);
    assert_eq!(
        f.state.store.list_sessions().await.unwrap().len(),
        existing_sessions
    );
    assert_eq!(
        f.state.store.list_tasks().await.unwrap().len(),
        existing_tasks
    );
    let (_, profiles) = f.state.store.settings("custom-agents").await.unwrap();
    assert_eq!(profiles[&bots[0]]["profession_id"], "modeling");
    assert_eq!(profiles[&bots[1]]["profession_id"], "vfx");
    assert_eq!(profiles[&bots[2]]["profession_id"], "qa-engineer");
    assert_eq!(profiles[&bots[3]]["profession_id"], "engineering-developer");
    assert_eq!(profiles[&bots[4]]["profession_id"], "game-designer");
    // Persisted profiles keep no silent category migration field; previously
    // saved art profiles load unchanged under the v2 catalog.
    assert!(profiles[&bots[0]].get("category").is_none());

    // Updating a saved Bot via PATCH /api/v1/agents/{id} persists the edit
    // without clearing its profession_id, tag or restricted capabilities.
    let patch_resp = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("{AGENTS}/{}", bots[0]))
                .header(header::AUTHORIZATION, format!("Bearer {OWNER}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("if-match", "\"0\"")
                .body(Body::from(
                    json!({"instructions":"Edited modeling instructions"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), StatusCode::OK);
    let patched: Value =
        serde_json::from_slice(&to_bytes(patch_resp.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(patched["instructions"], "Edited modeling instructions");
    let (_, profiles_after_patch) = f.state.store.settings("custom-agents").await.unwrap();
    assert_eq!(profiles_after_patch, profiles);
    let dir_after_patch = custom_agents::for_agent(&f.state, &bots[0]).await.unwrap();
    let agent_after_patch = dir_after_patch.agent(&bots[0]).unwrap();
    assert!(agent_after_patch
        .tags
        .contains(&"cuemesh:profession:modeling".to_owned()));
    assert_eq!(agent_after_patch.capabilities.mcp, Capability::Unsupported);
    assert_eq!(
        agent_after_patch.capabilities.skills,
        Capability::Unsupported
    );
    assert_eq!(
        agent_after_patch.capabilities.channels,
        Capability::Unsupported
    );
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"NoSuchRole","profession_id":"unknown"}),
        true,
    )
    .await;
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"Modeling Fixture","profession_id":"vfx"}),
        true,
    )
    .await;
    assert_eq!(
        f.state.store.settings("custom-agents").await.unwrap().1,
        profiles
    );
    f.http(
        AGENTS,
        json!({"template_id":"worker","name":"Generic","profession_id":"modeling"}),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // The operator can use the existing managed child API with this Bot ID.
    // Its role catalog is not a skill grant; an unbound skill must refuse.
    let parent = scope.session_id.as_deref().unwrap();
    let assign = format!("/api/v1/sessions/{parent}/subagents/assign");
    f.http(&assign, json!({"key":"denied-skill","recipient":{"agent_id":bots[0],"label":"Modeling","task":"Inspect fixture","skill_ids":["unbound-skill"]},"parent_run_id":scope.run}), StatusCode::BAD_REQUEST).await;
    let request = json!({"key":"modeling-task","recipient":{"agent_id":bots[0],"label":"Modeling","task":"Inspect fixture"},"parent_run_id":scope.run});
    let first = f.http(&assign, request.clone(), StatusCode::OK).await;
    let replay = f.http(&assign, request, StatusCode::OK).await;
    assert_eq!(first["children"][0]["agent_id"], bots[0]);
    assert_eq!(
        first["children"][0]["session_id"],
        replay["children"][0]["session_id"]
    );
    assert_eq!(
        first["children"][0]["run_id"],
        replay["children"][0]["run_id"]
    );
    assert_eq!(
        f.state.store.settings("custom-agents").await.unwrap().1,
        profiles
    );
}
#[tokio::test]
async fn managed_child_keeps_declared_guidance_but_cannot_inject_elevated_options() {
    let f = Fixture::with_read_guidance(true).await;
    f.http(
        "/api/v1/personal/buddy/runs",
        json!({"content":"Inspect read-only fixture","options":{"permission_mode":"read-only"}}),
        StatusCode::ACCEPTED,
    )
    .await;
    let scope = f.claim().await;
    let session = scope.session_id.as_deref().unwrap();
    let path = format!("/api/v1/sessions/{session}/subagents/assign");
    let before = f.state.store.list_tasks().await.unwrap().len();
    let mut request = json!({"key":"read-child","parent_run_id":scope.run,
        "recipient":{"agent_id":"buddy","label":"Read fixture","task":"Inspect only fixture","skill_ids":["fixture-read-guidance"]}});
    let mut elevated = request.clone();
    elevated["key"] = json!("elevated-child");
    elevated["options"] = json!({"permission_mode":"danger-full-access"});
    f.http(&path, elevated, StatusCode::UNPROCESSABLE_ENTITY)
        .await;
    let mut unknown = request.clone();
    unknown["key"] = json!("unknown-child");
    unknown["recipient"]["skill_ids"] = json!(["not-declared"]);
    f.http(&path, unknown, StatusCode::BAD_REQUEST).await;
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), before);
    let child = f.http(&path, request.clone(), StatusCode::OK).await;
    let child = &child["children"][0];
    let id = child["run_id"].as_str().unwrap();
    let task = f.state.store.get_task(id).await.unwrap().unwrap();
    let options: run_options::RunOptions =
        serde_json::from_str(task.options_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        options.skill_ids.as_deref(),
        Some(&["fixture-read-guidance".to_owned()][..])
    );
    assert!(options.permission_mode.is_none());
    assert!(task.context.is_none());
    let entry = &f.state.directory.agent("buddy").unwrap().entrypoints["acp"];
    let plan = runtime_policy::resolve_codex_turn_policy(
        f.state.store.as_ref(),
        task.session_id.as_deref().unwrap(),
        &f.state.account_id,
        entry,
        Some(&options),
        false,
    )
    .await
    .unwrap();
    assert_eq!(plan.expected_sandbox.as_deref(), Some("read-only"));
    assert_eq!(plan.expected_approval_policy.as_deref(), Some("on-request"));
    // This is an admission/policy fixture only; it does not execute a Skill
    // or a DCC tool or grant a real provider approval.
    request["recipient"]["task"] = json!("Changed text on same key");
    let replay = f.http(&path, request, StatusCode::OK).await;
    assert_eq!(replay["children"][0]["run_id"], id);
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
