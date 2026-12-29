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
    assert_eq!(
        list["template_catalog"]["contract"],
        "cuemesh.bot-templates.v1"
    );
    assert_eq!(list["template_catalog"]["catalogs"], json!([]));
    assert_eq!(list["template_catalog"]["categories"], json!([]));
    assert_eq!(list["template_catalog"]["templates"], json!([]));
    assert_eq!(list["template_catalog"]["custom_supported"], true);
    assert_eq!(
        list["template_catalog"]["skill_binding_status"],
        "not_granted_by_template"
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

fn mount_catalog(state: &AppState, provider: &str, config: Value) {
    state
        .harness
        .kernel
        .mount_plugin(cuemesh_manifest::profile::PluginEntry {
            id: provider.into(),
            name: provider.into(),
            disabled: false,
            order: 90,
            config,
        })
        .unwrap();
}

#[tokio::test]
async fn extension_template_catalogs_support_dynamic_lifecycle_and_preserve_saved_profiles() {
    let f = Fixture::new().await;
    let scope = f.lead().await;

    // 1. Empty registry works and ships zero built-in product roles/categories.
    let empty = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert_eq!(empty["template_catalog"]["catalogs"], json!([]));
    assert_eq!(empty["template_catalog"]["categories"], json!([]));
    assert_eq!(empty["template_catalog"]["templates"], json!([]));
    assert!(empty.get("profession_catalog").is_none());
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"MissingRole","profession_id":"modeling"}),
        true,
    )
    .await;

    // Legacy persisted profiles (without template_provider/version) still reopen
    // cleanly even when no catalog is registered.
    let legacy_id = "custom-bot-legacy0001";
    f.state
        .store
        .merge_settings(
            "custom-agents",
            0,
            json!({
                legacy_id: {
                    "template_id": "worker",
                    "name": "Legacy Bot",
                    "description": "Legacy description",
                    "instructions": "Legacy instructions",
                    "profession_id": "legacy-role"
                }
            }),
        )
        .await
        .unwrap();
    let legacy_reopened = f
        .http(
            &format!("{AGENTS}/{legacy_id}"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
    assert_eq!(legacy_reopened["instructions"], "Legacy instructions");

    // 2. Register an arbitrary non-DCC catalog and a Desktop-style fixture through
    // the exact same HarnessKernel extension API.
    let acme_v1 = json!({
        "contract": "cuemesh.bot-templates.v1",
        "provider": "acme.ops",
        "revision": 1,
        "categories": [{
            "id": "operations",
            "name": "Operations",
            "description": "Non-DCC operational guidance."
        }],
        "templates": [
            {
                "id": "triage-helper",
                "category": "operations",
                "version": 1,
                "name": "Triage Helper",
                "description": "Summarize incoming items.",
                "instructions": "Summarize authorized inputs without modifying source data.",
                "capability_hints": ["Read-only inspection"],
                "example_task": "Summarize open items.",
                "expected_evidence": "Summary note"
            },
            {
                "id": "shared-reviewer",
                "category": "operations",
                "version": 1,
                "name": "Shared Reviewer (Acme)",
                "description": "Review checklist items.",
                "instructions": "Acme review instructions.",
                "capability_hints": ["Checklist review"]
            }
        ]
    });
    let desktop_fixture = json!({
        "contract": "cuemesh.bot-templates.v1",
        "provider": "desktop.roles",
        "revision": 1,
        "categories": [
            {"id": "art", "name": "Art", "name_zh": "美术", "description": "Art fixture."},
            {"id": "qa", "name": "QA", "name_zh": "QA", "description": "QA fixture."},
            {"id": "engineering", "name": "Engineering", "name_zh": "程序", "description": "Engineering fixture."},
            {"id": "game-design", "name": "Game Design", "name_zh": "策划", "description": "Design fixture."}
        ],
        "templates": [
            {
                "id": "qa-helper",
                "category": "qa",
                "version": 1,
                "name": "QA Helper",
                "description": "Verify builds against checklists.",
                "instructions": "Desktop QA instructions without implicit grants.",
                "capability_hints": ["Test execution"]
            },
            {
                "id": "shared-reviewer",
                "category": "engineering",
                "version": 2,
                "name": "Shared Reviewer (Desktop)",
                "description": "Review engineering changes.",
                "instructions": "Desktop review instructions.",
                "capability_hints": ["Diff review"]
            }
        ]
    });
    mount_catalog(&f.state, "acme.ops", acme_v1.clone());
    mount_catalog(&f.state, "desktop.roles", desktop_fixture.clone());

    // Invalid contract version is never discovered.
    mount_catalog(
        &f.state,
        "invalid.old",
        json!({
            "contract": "cuemesh.bot-templates.v0",
            "provider": "invalid.old",
            "revision": 1,
            "templates": []
        }),
    );

    let list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    let catalogs = list["template_catalog"]["catalogs"].as_array().unwrap();
    assert_eq!(catalogs.len(), 2);
    let templates = list["template_catalog"]["templates"].as_array().unwrap();
    assert_eq!(templates.len(), 4);
    assert_eq!(
        list["template_catalog"]["categories"]
            .as_array()
            .unwrap()
            .len(),
        5
    );

    // 3. Create from both providers, verify copied profile, provenance, and zero grants.
    let existing_sessions = f.state.store.list_sessions().await.unwrap().len();
    let existing_tasks = f.state.store.list_tasks().await.unwrap().len();

    let acme_bot = call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"Acme Triage","profession_id":"triage-helper"}),
        false,
    )
    .await;
    assert_eq!(acme_bot["template_provider"], "acme.ops");
    assert_eq!(acme_bot["template_version"], 1);
    assert_eq!(acme_bot["category"], "operations");
    assert_eq!(acme_bot["profession_id"], "triage-helper");
    assert_eq!(acme_bot["skill_binding_status"], "not_granted_by_template");
    let acme_id = acme_bot["id"].as_str().unwrap().to_owned();

    let desktop_bot = call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"Desktop QA","profession_id":"qa-helper"}),
        false,
    )
    .await;
    assert_eq!(desktop_bot["template_provider"], "desktop.roles");
    assert_eq!(desktop_bot["template_version"], 1);
    assert_eq!(desktop_bot["category"], "qa");
    assert_eq!(desktop_bot["profession_id"], "qa-helper");
    assert_eq!(
        desktop_bot["skill_binding_status"],
        "not_granted_by_template"
    );
    let desktop_id = desktop_bot["id"].as_str().unwrap().to_owned();

    // Ambiguous ID requires explicit template_provider.
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"Ambiguous","profession_id":"shared-reviewer"}),
        true,
    )
    .await;
    let disambiguated = call(
        &scope,
        "create_bot",
        json!({
            "template_id":"worker",
            "name":"Disambiguated",
            "profession_id":"shared-reviewer",
            "template_provider":"desktop.roles"
        }),
        false,
    )
    .await;
    assert_eq!(disambiguated["template_provider"], "desktop.roles");
    assert_eq!(disambiguated["template_version"], 2);

    // Generic POST /api/v1/agents rejects template fields.
    f.http(
        AGENTS,
        json!({"template_id":"worker","name":"Generic","profession_id":"triage-helper"}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.http(
        AGENTS,
        json!({"template_id":"worker","name":"Generic2","template_provider":"acme.ops"}),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // Verify no implicit grants or auto-started runs.
    for (id, expected_instructions, expected_tag) in [
        (
            &acme_id,
            "Summarize authorized inputs without modifying source data.",
            "cuemesh:profession:triage-helper",
        ),
        (
            &desktop_id,
            "Desktop QA instructions without implicit grants.",
            "cuemesh:profession:qa-helper",
        ),
    ] {
        let dir = custom_agents::for_agent(&f.state, id).await.unwrap();
        let agent = dir.agent(id).unwrap();
        assert_eq!(agent.instructions.as_deref(), Some(expected_instructions));
        assert!(agent.tags.contains(&expected_tag.to_owned()));
        assert!(agent.mcp_servers.items.is_empty() && agent.skills.items.is_empty());
        assert_eq!(agent.capabilities.mcp, Capability::Unsupported);
        assert_eq!(agent.capabilities.skills, Capability::Unsupported);
        assert_eq!(agent.capabilities.channels, Capability::Unsupported);
        assert!(!agent.entrypoints["acp"]
            .extra
            .contains_key("permission_mode"));
    }
    assert_eq!(
        f.state.store.list_sessions().await.unwrap().len(),
        existing_sessions
    );
    assert_eq!(
        f.state.store.list_tasks().await.unwrap().len(),
        existing_tasks
    );

    // 4. Scoped policy deny/read-only controls discovery & create per provider.
    f.policy(json!({"tool_providers": {"acme.ops": "disabled"}}));
    let filtered = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert_eq!(
        filtered["template_catalog"]["catalogs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        filtered["template_catalog"]["catalogs"][0]["provider"],
        "desktop.roles"
    );
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"DeniedAcme","profession_id":"triage-helper"}),
        true,
    )
    .await;

    f.policy(json!({"tool_providers": {"desktop.roles": "read_only"}}));
    let ro_list = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert!(ro_list["template_catalog"]["catalogs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["provider"] == "desktop.roles"));
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"ReadOnlyDesktop","profession_id":"qa-helper"}),
        true,
    )
    .await;
    f.policy(json!({}));

    let (_, profiles_before_update) = f.state.store.settings("custom-agents").await.unwrap();

    // 5. Updating a catalog does not overwrite existing saved Bot profiles.
    f.state
        .harness
        .kernel
        .replace_plugin_config(
            "acme.ops",
            json!({
                "contract": "cuemesh.bot-templates.v1",
                "provider": "acme.ops",
                "revision": 2,
                "categories": [{"id": "operations", "name": "Ops v2", "description": "Updated."}],
                "templates": [{
                    "id": "triage-helper",
                    "category": "operations",
                    "version": 2,
                    "name": "Triage Helper v2",
                    "description": "Updated description.",
                    "instructions": "Completely different v2 instructions."
                }]
            }),
        )
        .unwrap();
    let reopened_acme = f
        .http(&format!("{AGENTS}/{acme_id}"), Value::Null, StatusCode::OK)
        .await;
    assert_eq!(
        reopened_acme["instructions"],
        "Summarize authorized inputs without modifying source data."
    );
    assert_eq!(
        f.state.store.settings("custom-agents").await.unwrap().1,
        profiles_before_update
    );

    // 6. Unmounting catalogs removes them from discovery/creation while preserving
    // existing saved profiles untouched.
    assert!(f.state.harness.kernel.unmount_plugin("acme.ops").unwrap());
    assert!(f
        .state
        .harness
        .kernel
        .unmount_plugin("desktop.roles")
        .unwrap());
    let after_unmount = call(&scope, "list_bot_runtimes", json!({}), false).await;
    assert_eq!(after_unmount["template_catalog"]["catalogs"], json!([]));
    assert_eq!(after_unmount["template_catalog"]["templates"], json!([]));
    call(
        &scope,
        "create_bot",
        json!({"template_id":"worker","name":"AfterUnmount","profession_id":"qa-helper"}),
        true,
    )
    .await;
    let reopened_desktop = f
        .http(
            &format!("{AGENTS}/{desktop_id}"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
    assert_eq!(
        reopened_desktop["instructions"],
        "Desktop QA instructions without implicit grants."
    );
    assert_eq!(
        f.state.store.settings("custom-agents").await.unwrap().1,
        profiles_before_update
    );

    // Reopening with PATCH still preserves provenance tag and restricted capabilities.
    let patch_resp = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("{AGENTS}/{acme_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {OWNER}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("if-match", "\"0\"")
                .body(Body::from(
                    json!({"instructions":"Edited acme instructions"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), StatusCode::OK);
    let dir_after_patch = custom_agents::for_agent(&f.state, &acme_id).await.unwrap();
    let agent_after_patch = dir_after_patch.agent(&acme_id).unwrap();
    assert!(agent_after_patch
        .tags
        .contains(&"cuemesh:profession:triage-helper".to_owned()));
    assert_eq!(agent_after_patch.capabilities.mcp, Capability::Unsupported);
    assert_eq!(
        agent_after_patch.capabilities.skills,
        Capability::Unsupported
    );
    assert_eq!(
        agent_after_patch.capabilities.channels,
        Capability::Unsupported
    );

    // Managed child API still refuses unbound skills on template-created Bots.
    let parent = scope.session_id.as_deref().unwrap();
    let assign = format!("/api/v1/sessions/{parent}/subagents/assign");
    f.http(
        &assign,
        json!({
            "key": "denied-skill",
            "recipient": {
                "agent_id": desktop_id,
                "label": "QA",
                "task": "Inspect fixture",
                "skill_ids": ["unbound-skill"]
            },
            "parent_run_id": scope.run
        }),
        StatusCode::BAD_REQUEST,
    )
    .await;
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
