//! Unified integration tests verifying:
//! 1. DSH layered profiles, HarnessKernel reversible toggles, BGPD topology & DCC profiles
//! 2. Unified `/mcp` endpoint: SEP-2640 (`io.modelcontextprotocol/skills`) + Magpie artifacts + compact Super Agent meta-tools
//! 3. Complete Gear Evolution HTTP lifecycle (Evidence -> Diagnose -> Strategy GEPA + DarwinX -> Promote/Rollback -> Curriculum -> OPRO -> RRSI)
//! 4. Super Agent delegation (`POST /api/v1/super/runs`, `cuemesh_delegate`, `/a2a` auto-route) honoring promoted strategies + anti-recursion 409 guard + multi-account isolation (ADR 0008).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::profile::{parse_patch_str, resolve_profile};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use tower::ServiceExt;

async fn build_app(
    manifests_yaml: &str,
    profile: &str,
    patch_yaml: Option<&str>,
    extra_skill_dirs: Vec<std::path::PathBuf>,
) -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), manifests_yaml).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let inline = match patch_yaml {
        Some(raw) => vec![(
            "test-patch".to_string(),
            parse_patch_str(raw, "test-patch").expect("parse patch"),
        )],
        None => Vec::new(),
    };
    let resolved = resolve_profile(profile, &set.team.plugins, &[], &inline).expect("resolve");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");
    let accounts_dir = dir.path().join("accounts");
    fs::create_dir_all(&accounts_dir).unwrap();

    let state = AppState::new(
        Directory::new(set),
        store,
        "local",
        "127.0.0.1:0",
        None,
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_skills_dirs(extra_skill_dirs)
    .with_manifest_directory(manifest_dir)
    .with_accounts_directory(accounts_dir);

    (router(state), dir)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let hdrs = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, hdrs, val)
}

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio-superagent
agents:
  - id: generalist
    type: claude
    role: general-coder
    tags: [coding, review]
    capabilities: { sessions: supported, acp: supported, skills: supported }
    entrypoints:
      acp:
        protocol: claude-cli
        command: ["echo", "generalist"]
  - id: blender-specialist
    type: claude
    role: blender-3d-artist
    tags: [blender, fbx, export, uv]
    capabilities: { sessions: supported, acp: supported, skills: supported }
    entrypoints:
      acp:
        protocol: claude-cli
        command: ["echo", "blender"]
"#;

#[tokio::test]
async fn dsh_profiles_harness_topology_and_reversible_toggles_work_end_to_end() {
    let patch = r#"
- insert:
    - id: custom-studio-preset
      name: "@studio/worker-preset"
      order: 85
      config:
        specialty: houdini
- id: dcc-capabilities
  config:
    include_builtins: true
    profiles:
      substance:
        scene_list:
          skill: substance-layers
          tool: substance_layers__list_stack
"#;
    let (app, _tmp) = build_app(TEAM_YAML, "superagent", Some(patch), vec![]).await;

    let (status, _, runtime) = send_json(&app, Method::GET, "/api/v1/runtime", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(runtime["profile"], "superagent");
    assert_eq!(runtime["features"]["dsh_profiles"], true);
    assert_eq!(runtime["features"]["skills_over_mcp"], true);
    assert_eq!(runtime["features"]["gear_evolution"], true);

    let (status, _, topo) =
        send_json(&app, Method::GET, "/api/v1/harness/topology", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(topo["warnings"], json!([]));
    assert!(topo["seams"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["seam"] == "evolution" && s["active"] == true));

    let (status, _, dcc) =
        send_json(&app, Method::GET, "/api/v1/harness/dcc-profiles", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    let apps: Vec<&str> = dcc["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["app"].as_str())
        .collect();
    assert!(apps.contains(&"houdini"));
    assert!(apps.contains(&"3dsmax"));
    assert!(apps.contains(&"unreal"));
    assert!(apps.contains(&"substance"));

    // Reversible toggle disables skills-provider, surfaces warning, then restores cleanly.
    let (status, _, toggled) = send_json(
        &app,
        Method::PATCH,
        "/api/v1/harness/plugins/skills-provider",
        &[],
        Some(json!({ "enabled": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(toggled["enabled"], false);

    let (_, _, degraded) =
        send_json(&app, Method::GET, "/api/v1/harness/topology", &[], None).await;
    assert!(!degraded["warnings"].as_array().unwrap().is_empty());

    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/api/v1/harness/plugins/skills-provider",
        &[],
        Some(json!({ "enabled": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, _, restored) =
        send_json(&app, Method::GET, "/api/v1/harness/topology", &[], None).await;
    assert_eq!(restored["warnings"], json!([]));

    // Audit sink recorded the plugin mutations.
    let (status, _, audit) =
        send_json(&app, Method::GET, "/api/v1/harness/audit", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(audit["count"].as_u64().unwrap() >= 2);
}

#[tokio::test]
async fn unified_mcp_exposes_sep2640_skills_superagent_tools_and_magpie_artifacts() {
    let skills_root = tempdir().unwrap();
    let sample_skill = skills_root.path().join("blender-fbx-audit");
    fs::create_dir_all(sample_skill.join("scripts")).unwrap();
    fs::write(
        sample_skill.join("SKILL.md"),
        "---\nname: blender-fbx-audit\ndescription: Verify transforms and instances before FBX export.\n---\n# Checklist\n1. Apply scale.\n",
    )
    .unwrap();
    fs::write(
        sample_skill.join("scripts").join("check.py"),
        "print('ok')\n",
    )
    .unwrap();

    let (app, _tmp) = build_app(
        TEAM_YAML,
        "desktop",
        None,
        vec![skills_root.path().to_path_buf()],
    )
    .await;

    // 1. Initialize advertises SEP-2640 skills extension.
    let (status, hdrs, init) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26" }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(hdrs.get("mcp-session-id").is_some());
    assert_eq!(
        init["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/skills"]["directoryRead"],
        true
    );

    // 2. tools/list retains Magpie artifacts + mesh + adds compact Super Agent & Evolution tools.
    let (_, _, tools_resp) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" })),
    )
    .await;
    let names: Vec<&str> = tools_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names.contains(&"publish_artifact"));
    assert!(names.contains(&"mesh_list_nodes"));
    assert!(names.contains(&"cuemesh_discover"));
    assert!(names.contains(&"cuemesh_delegate"));
    assert!(names.contains(&"cuemesh_evolution"));

    // 3. SEP-2640 3-tier progressive skill loading: skills/list -> skills/get -> resources/read + directory/read.
    let (_, _, listed) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({ "jsonrpc": "2.0", "id": 3, "method": "skills/list" })),
    )
    .await;
    let skills = listed["result"]["skills"].as_array().unwrap();
    let fbx = skills
        .iter()
        .find(|s| s["uri"] == "skill://blender-fbx-audit/SKILL.md")
        .expect("local skill discovered");
    assert!(fbx["resources"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| r["digest"].as_str().unwrap().starts_with("sha256:")));
    assert!(skills.iter().any(|s| s["uri"] == "skill://cuemesh-harness/SKILL.md"));
    assert!(skills.iter().any(|s| s["uri"] == "skill://cuemesh-evolution/SKILL.md"));

    // Tier 2: read SKILL.md
    let (_, _, read_md) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "resources/read",
            "params": { "uri": "skill://blender-fbx-audit/SKILL.md" }
        })),
    )
    .await;
    assert!(read_md["result"]["contents"][0]["text"]
        .as_str()
        .unwrap()
        .contains("Apply scale."));

    // Tier 3: directory read + traversal blocked.
    let (_, _, dir_read) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "resources/directory/read",
            "params": { "uri": "skill://blender-fbx-audit/scripts" }
        })),
    )
    .await;
    assert_eq!(dir_read["result"]["entries"][0]["name"], "check.py");

    let (_, _, traversal) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "resources/read",
            "params": { "uri": "skill://blender-fbx-audit/../../secret.txt" }
        })),
    )
    .await;
    assert!(traversal.get("error").is_some());

    // Read dynamic evolution summary resource.
    let (_, _, evo_res) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "resources/read",
            "params": { "uri": "cuemesh://evolution/summary" }
        })),
    )
    .await;
    let evo_txt = evo_res["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(evo_txt.contains("darwinx"));
    assert!(evo_txt.contains("curriculum"));
}

#[tokio::test]
async fn complete_gear_evolution_loop_drives_reviewed_superagent_routing_and_blocks_recursion() {
    let (app, _tmp) = build_app(TEAM_YAML, "superagent", None, vec![]).await;

    // 1. Record verified failure + success contrast and run Gear failure diagnosis.
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/evidence",
        &[],
        Some(json!({
            "evidence": {
                "runId": "run_fail_1",
                "agentId": "generalist",
                "mode": "fast",
                "intentTag": "batch-fbx-export",
                "outcome": "failed",
                "failureClass": "wrongRoute",
                "durationMs": 500,
                "iterations": 1,
                "verified": true
            },
            "ingestCurriculum": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/evidence",
        &[],
        Some(json!({
            "evidence": {
                "runId": "run_win_1",
                "agentId": "blender-specialist",
                "mode": "hyra",
                "intentTag": "batch-fbx-export",
                "outcome": "succeeded",
                "durationMs": 700,
                "iterations": 2,
                "verified": true
            },
            "ingestCurriculum": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, diag) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/diagnose",
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(diag["verifiedFailures"], 1);
    assert_eq!(diag["verifiedSuccesses"], 1);
    let proposed_edits = diag["proposedEdits"].as_array().unwrap().clone();
    assert_eq!(proposed_edits.len(), 1);

    // 2. Evaluate proposed strategy with training + holdout + DarwinX disjoint fresh split!
    let experiment = json!({
        "training": [
            { "q": "run batch-fbx-export on prop", "expectedAgent": "blender-specialist" },
            { "q": "start batch-fbx-export now", "expectedAgent": "blender-specialist" }
        ],
        "holdout": [
            { "q": "verify batch-fbx-export pipeline", "expectedAgent": "blender-specialist" }
        ],
        "fresh": [
            { "q": "today batch-fbx-export assets", "expectedAgent": "blender-specialist" },
            { "q": "studio batch-fbx-export job", "expectedAgent": "blender-specialist" }
        ],
        "edits": proposed_edits
    });

    let (status, _, preview) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/evaluate",
        &[],
        Some(experiment.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["report"]["decision"], "improved");
    assert_eq!(preview["freshCheck"]["verdict"], "confirmed");
    let digest = preview["digest"].as_str().unwrap().to_string();

    // Unpromoted preview MUST NOT affect live suggestion!
    let (_, _, before_suggest) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/suggest",
        &[],
        Some(json!({ "q": "please do batch-fbx-export" })),
    )
    .await;
    assert!(before_suggest["rule"].is_null());

    // 3. Promote with CAS If-Match header -> active revision becomes 1!
    let (status, _, promoted) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/promote",
        &[("If-Match", "\"0\"")],
        Some(json!({ "digest": digest, "experiment": experiment })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(promoted["revision"], 1);

    // Stale revision is rejected with 412 Precondition Failed.
    let (stale_status, _, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/rollback",
        &[("If-Match", "\"0\"")],
        Some(json!({ "revision": 0 })),
    )
    .await;
    assert_eq!(stale_status, StatusCode::PRECONDITION_FAILED);

    // 4. Super Agent delegation (wait=false) routes directly to blender-specialist via promoted strategy!
    let (status, _, super_run) = send_json(
        &app,
        Method::POST,
        "/api/v1/super/runs",
        &[("X-CueMesh-Caller", "codex")],
        Some(json!({
            "goal": "please do batch-fbx-export for hero mesh",
            "mode": "auto",
            "wait": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(super_run["primary_agent_id"], "blender-specialist");
    assert_eq!(super_run["effective_mode"], "hyra");
    assert_eq!(super_run["evolution_applied"]["strategy_revision"], 1);

    // 5. Anti-recursion guard blocks call cycle / exceeded depth with HTTP 409!
    let (blocked_status, _, blocked_body) = send_json(
        &app,
        Method::POST,
        "/api/v1/super/runs",
        &[
            ("X-CueMesh-Call-Depth", "4"),
            ("X-CueMesh-Call-Chain", "codex,blender-specialist"),
        ],
        Some(json!({
            "goal": "please do batch-fbx-export again",
            "wait": false
        })),
    )
    .await;
    assert_eq!(blocked_status, StatusCode::CONFLICT);
    assert!(blocked_body["error"].as_str().unwrap().contains("call depth"));

    // 6. Curriculum, OPRO, RRSI, and DarwinX endpoints all succeed end-to-end.
    let (status, _, curr) =
        send_json(&app, Method::GET, "/api/v1/evolution/curriculum", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(curr["count"], 1);
    let case_id = curr["cases"][0]["id"].as_str().unwrap().to_string();

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/evolution/curriculum/{case_id}/pass"),
        &[],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, opro_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/opro/record",
        &[],
        Some(json!({
            "candidate": {
                "id": "fbx-v1",
                "label": "Scale check",
                "guidance": "Apply transforms and check hidden collections before exporting FBX."
            },
            "training": {
                "total": 4,
                "before": { "top5": 2, "top1": 1 },
                "after": { "top5": 4, "top1": 4 },
                "regressions": 0
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(opro_res["step"]["verdict"], "accepted");

    let (status, _, rrsi_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/rrsi/screen",
        &[],
        Some(json!({
            "baselineRanks": ["miss", "miss", "miss", "first"],
            "candidateRanks": {
                "weak": ["miss", "miss", "miss", "first"],
                "best": ["first", "first", "first", "first"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rrsi_res["exactMode"], true);
    assert_eq!(rrsi_res["winnerId"], "best");

    let (status, _, dx_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/darwinx/verify",
        &[],
        Some(json!({
            "base": [],
            "candidate": [{ "id": "zh-black", "trigger": "黑帧", "alternative": "black frame" }],
            "priorQueries": ["查黑帧"],
            "freshCases": [
                { "q": "今天导出黑帧", "expectedAlternative": "black frame" },
                { "q": "检查黑帧原因", "expectedAlternative": "black frame" }
            ],
            "holdout": {
                "total": 2,
                "before": { "top5": 0, "top1": 0 },
                "after": { "top5": 2, "top1": 2 },
                "regressions": 0
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dx_res["verdict"], "confirmed");

    // 7. Rollback cleanly restores empty strategy playbook.
    let (status, _, rolled) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/rollback",
        &[("If-Match", "\"1\"")],
        Some(json!({ "revision": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rolled["revision"], 2);
    assert_eq!(rolled["playbook"], json!([]));
}

#[tokio::test]
async fn gear_evolution_strategies_and_super_runs_stay_isolated_per_account() {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("resolve");
    let store = Arc::new(SqliteStore::open(&dir.path().join("cuemesh.db")).expect("sqlite"));
    store.migrate().await.expect("migrate");
    let accounts_dir = dir.path().join("accounts");
    fs::create_dir_all(&accounts_dir).unwrap();

    let state = AppState::new(
        Directory::new(set),
        store,
        "local",
        "127.0.0.1:0",
        Some("owner-secret-token-for-multi-account-test".into()),
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_manifest_directory(manifest_dir)
    .with_accounts_directory(accounts_dir);

    let app = router(state);
    let owner_auth = ("Authorization", "Bearer owner-secret-token-for-multi-account-test");

    // Create two isolated accounts via the public accounts API.
    let (s_a, _, acc_a) = send_json(
        &app,
        Method::POST,
        "/api/v1/accounts",
        &[owner_auth],
        Some(json!({ "id": "studio-alpha" })),
    )
    .await;
    assert_eq!(s_a, StatusCode::CREATED, "{acc_a}");
    let tok_a = format!("Bearer {}", acc_a["token"].as_str().unwrap());

    let (s_b, _, acc_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/accounts",
        &[owner_auth],
        Some(json!({ "id": "studio-beta" })),
    )
    .await;
    assert_eq!(s_b, StatusCode::CREATED, "{acc_b}");
    let tok_b = format!("Bearer {}", acc_b["token"].as_str().unwrap());

    // Promote a strategy in studio-alpha.
    let exp = json!({
        "training": [
            { "q": "alpha fbx export mesh", "expectedAgent": "blender-specialist" },
            { "q": "alpha fbx export scene", "expectedAgent": "blender-specialist" }
        ],
        "holdout": [
            { "q": "alpha fbx export asset", "expectedAgent": "blender-specialist" }
        ],
        "edits": [{
            "op": "add",
            "id": "alpha-fbx",
            "trigger": "alpha fbx export",
            "preferredAgent": "blender-specialist",
            "preferredMode": "fast"
        }]
    });
    let (st, _, prev) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/evaluate",
        &[("Authorization", tok_a.as_str())],
        Some(exp.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{prev}");
    let (st, _, prom) = send_json(
        &app,
        Method::POST,
        "/api/v1/evolution/strategies/promote",
        &[("Authorization", tok_a.as_str()), ("If-Match", "\"0\"")],
        Some(json!({ "digest": prev["digest"], "experiment": exp })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{prom}");
    assert_eq!(prom["revision"], 1);

    // studio-beta MUST still see revision 0 and empty playbook (ADR 0008 isolation)!
    let (st, _, beta_strat) = send_json(
        &app,
        Method::GET,
        "/api/v1/evolution/strategies",
        &[("Authorization", tok_b.as_str())],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(beta_strat["revision"], 0);
    assert_eq!(beta_strat["playbook"], json!([]));
}

#[tokio::test]
async fn cloud_profile_decouples_dcc_orders_hot_topics_and_hydrates_context_refs() {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let skills_root = dir.path().join("skills");
    let custom_skill = skills_root.join("z-custom-audit");
    fs::create_dir_all(&custom_skill).unwrap();
    fs::write(
        custom_skill.join("SKILL.md"),
        "---\nname: z-custom-audit\ndescription: General platform audit skill.\n---\n# Audit\n",
    )
    .unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("cloud", &set.team.plugins, &[], &[]).expect("resolve");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    // Seed feed entries: first an older highlight, then a newer normal digest.
    let e_older_highlight = store
        .append_feed(cuemesh_persist::NewFeedEntry {
            agent_id: Some("generalist".into()),
            source: "hot-topics".into(),
            event_key: "hot-older-highlight".into(),
            kind: "digest".into(),
            style: Some("highlight".into()),
            title: "Older Highlight Digest".into(),
            body: "Important highlighted body.".into(),
        })
        .await
        .expect("append highlight");
    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    let e_newer_normal = store
        .append_feed(cuemesh_persist::NewFeedEntry {
            agent_id: Some("generalist".into()),
            source: "hot-topics".into(),
            event_key: "hot-newer-normal".into(),
            kind: "digest".into(),
            style: None,
            title: "Newer Normal Digest".into(),
            body: "Latest normal topic body.".into(),
        })
        .await
        .expect("append newer normal");
    assert!(e_newer_normal.observed_at_ms > e_older_highlight.observed_at_ms);

    // Also add a non-matching general feed entry to confirm active-subscription filtering.
    store
        .append_feed(cuemesh_persist::NewFeedEntry {
            agent_id: Some("generalist".into()),
            source: "noise-source".into(),
            event_key: "noise-1".into(),
            kind: "status".into(),
            style: None,
            title: "Background status ping".into(),
            body: "Should not displace subscribed hot topics.".into(),
        })
        .await
        .expect("append noise");

    store
        .put_subscription(
            "ai-hot-topics",
            None,
            cuemesh_persist::SubscriptionConfig {
                filter: cuemesh_persist::SubscriptionFilter {
                    sources: vec!["hot-topics".into()],
                    kinds: vec!["digest".into()],
                    ..Default::default()
                },
                view: Default::default(),
                label: Some("AI Hot Topics".into()),
                active: true,
            },
        )
        .await
        .expect("put subscription");

    store
        .add_memory(
            "generalist",
            cuemesh_persist::NewMemory {
                source: "prefs".into(),
                event_key: "pref-1".into(),
                content: "Always cite the exact hot-topic title.".into(),
                priority: 90,
            },
        )
        .await
        .expect("add memory");

    let state = AppState::new(
        Directory::new(set),
        store.clone(),
        "local",
        "127.0.0.1:0",
        Some("cloud-owner-token".into()),
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_skills_dirs(vec![skills_root])
    .with_manifest_directory(manifest_dir);
    let app = router(state);
    let auth = [("Authorization", "Bearer cloud-owner-token")];

    // 1. Cloud profile decouples DCC & Magpie artifacts cleanly.
    let (st, _, init_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-11-25", "capabilities": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(init_r["result"]["serverInfo"]["name"], "cuemesh");

    let (st, _, tools_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tool_names: Vec<&str> = tools_r["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!tool_names.contains(&"publish_artifact"));
    assert!(tool_names.contains(&"cuemesh_feed"));
    assert!(tool_names.contains(&"cuemesh_delegate"));

    // A group excluded by this profile must be unavailable on the call path too.
    let (_, _, disabled) = send_json(
        &app, Method::POST, "/mcp", &auth, Some(json!({
            "jsonrpc":"2.0", "id":22, "method":"tools/call",
            "params":{"name":"mesh_list_nodes","arguments":{}}
        })),
    ).await;
    assert_eq!(disabled["result"]["isError"], true);

    // Local user skill must come first ahead of dynamic skills.
    let (st, _, skills_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({ "jsonrpc": "2.0", "id": 3, "method": "skills/list", "params": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        skills_r["result"]["skills"][0]["uri"],
        "skill://z-custom-audit/SKILL.md"
    );

    // Discover must report zero DCC footprint.
    let (st, _, disc) = send_json(&app, Method::GET, "/api/v1/super/discover", &auth, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(disc["dcc_enabled"], false);
    assert_eq!(disc["dcc_instances"], json!([]));
    assert_eq!(disc["dcc_profiles"], json!([]));

    // 2. Deterministic hot-topic ordering (latest vs highlight_first, excluding cuemesh.run).
    let (st, _, latest_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_feed",
                "arguments": { "action": "hot_topics", "sort": "latest" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let latest_payload: Value =
        serde_json::from_str(latest_r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let latest_items = latest_payload["items"].as_array().unwrap();
    assert_eq!(latest_items.len(), 2, "{latest_payload}");
    // Newer observed_at_ms MUST come first even though it had a smaller local seq!
    assert_eq!(latest_items[0]["event_key"], "hot-newer-normal");
    assert_eq!(latest_items[1]["event_key"], "hot-older-highlight");
    assert_eq!(
        latest_items[0]["matched_subscriptions"],
        json!(["ai-hot-topics"])
    );

    let (st, _, hi_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_feed",
                "arguments": { "action": "hot_topics", "sort": "highlight_first" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hi_payload: Value =
        serde_json::from_str(hi_r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(hi_payload["items"][0]["event_key"], "hot-older-highlight");

    // 3. `context_refs` hydrates subscribed hot-topic body & hot memory into the delegated prompt!
    let (st, _, del) = send_json(
        &app,
        Method::POST,
        "/api/v1/super/runs",
        &auth,
        Some(json!({
            "goal": "Summarize my subscribed hot topics",
            "mode": "fast",
            "agent_id": "generalist",
            "context_refs": ["subscription:ai-hot-topics", "memory:generalist"],
            "wait": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{del}");
    assert_eq!(
        del["hydrated_context_refs"],
        json!(["subscription:ai-hot-topics", "memory:generalist"])
    );
    let root_run_id = del["root_run_id"].as_str().unwrap();
    let task = store
        .get_task(root_run_id)
        .await
        .unwrap()
        .expect("queued prompt task");
    assert!(task.prompt.contains("[CueMesh Referenced Context]"));
    assert!(task.prompt.contains("Latest normal topic body."));
    assert!(task
        .prompt
        .contains("Always cite the exact hot-topic title."));
}

#[tokio::test]
async fn desktop_surface_hotspots_merge_and_sort_deterministically_with_cuemesh_feed() {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("cloud", &set.team.plugins, &[], &[]).expect("resolve");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    // Seed a CueMesh native feed item plus an internal `cuemesh.run` entry (as
    // emitted by `project_terminal`) and a sync-inverted older feed row with a
    // higher `seq` but older `observed_ms`.
    store
        .append_feed(cuemesh_persist::NewFeedEntry {
            agent_id: Some("generalist".into()),
            source: "hot-topics".into(),
            event_key: "sub-mid".into(),
            kind: "digest".into(),
            style: None,
            title: "CueMesh Native Mid Topic".into(),
            body: "Native feed item.".into(),
        })
        .await
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
        conn.execute(
            "INSERT INTO feed_entries(agent_id,source,event_key,kind,title,body,created_at,style,observed_ms) \
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![
                "generalist",
                "cuemesh.run",
                "run-noise-99:1:completed",
                "run.completed",
                "Run completed",
                "",
                "2099-12-31T23:59:59Z",
                Option::<String>::None,
                4_102_444_799_000_i64,
            ],
        )
        .expect("insert cuemesh.run noise row");
    }

    let state = AppState::new(
        Directory::new(set),
        store.clone(),
        "local",
        "127.0.0.1:0",
        Some("surface-hotspot-token".into()),
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_manifest_directory(manifest_dir);
    let app = router(state);
    let auth = [("Authorization", "Bearer surface-hotspot-token")];

    // Push unsorted desktop hotspots with mixed RFC 3339 offsets (+08:00 vs Z),
    // RFC 2822 RSS dates, and an undated item via POST /api/v1/client/state.
    let (st, _, pushed) = send_json(
        &app,
        Method::POST,
        "/api/v1/client/state",
        &auth,
        Some(json!({
            "clientId": "dcc-mcp-desktop",
            "appName": "DCC Buddy Desktop",
            "hotspots": [
                {
                    "id": "undated-desktop",
                    "title": "Undated Desktop Note",
                    "publishedAt": "just now"
                },
                {
                    "id": "cn-older",
                    "title": "Desktop CST 10:00+08:00 (02:00 UTC)",
                    "source": "RSS",
                    "publishedAt": "2026-12-15T10:00:00+08:00"
                },
                {
                    "id": "utc-newer",
                    "title": "Desktop UTC 05:00Z",
                    "source": "GitHub",
                    "publishedAt": "2026-12-15T05:00:00Z",
                    "liked": true
                },
                {
                    "id": "rss-future-newest",
                    "title": "Desktop RSS Breaking 2099",
                    "source": "HN",
                    "linkUrl": "https://news.ycombinator.com/item?id=99999",
                    "publishedAt": "Fri, 18 Dec 2099 09:00:00 GMT"
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{pushed}");

    // GET /api/v1/client/state must already expose hotspots sorted newest-first.
    let (st, _, client_state) =
        send_json(&app, Method::GET, "/api/v1/client/state", &auth, None).await;
    assert_eq!(st, StatusCode::OK);
    let snap_ids: Vec<&str> = client_state["state"]["hotspots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        snap_ids,
        vec!["rss-future-newest", "utc-newer", "cn-older", "undated-desktop"]
    );

    // Calling MCP `cuemesh_feed(action="hot_topics", sort="latest")` merges desktop
    // hotspots + CueMesh native feed in strict UTC timestamp order with zero run noise.
    let (st, _, r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &auth,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_feed",
                "arguments": { "action": "hot_topics", "sort": "latest" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{r}");
    let payload: Value =
        serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let items = payload["items"].as_array().unwrap();
    assert!(
        !items.iter().any(|i| i["source"] == "cuemesh.run"),
        "cuemesh.run noise must be excluded: {payload}"
    );
    let titles: Vec<&str> = items
        .iter()
        .map(|i| i["title"].as_str().unwrap())
        .collect();
    // 2099 desktop RSS item MUST rank #1, current-time CueMesh feed item #2 (or ahead of 2026-12-15),
    // and undated desktop item MUST rank last.
    assert_eq!(titles[0], "Desktop RSS Breaking 2099");
    let idx_utc = titles
        .iter()
        .position(|t| *t == "Desktop UTC 05:00Z")
        .unwrap();
    let idx_cn = titles
        .iter()
        .position(|t| *t == "Desktop CST 10:00+08:00 (02:00 UTC)")
        .unwrap();
    let idx_undated = titles
        .iter()
        .position(|t| *t == "Undated Desktop Note")
        .unwrap();
    assert!(
        idx_utc < idx_cn,
        "05:00Z MUST sort ahead of 10:00+08:00 (02:00 UTC): {titles:?}"
    );
    assert_eq!(
        idx_undated,
        titles.len() - 1,
        "undated item MUST sink to the end: {titles:?}"
    );
}

#[tokio::test]
async fn superagent_profile_exposes_dcc_and_surface_ecosystem_tools_with_policy_guard() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, Vec::new()).await;

    // 1. `superagent` profile exposes full ecosystem compact meta-tools (including
    //    `cuemesh_dcc`, `cuemesh_surface`, `mesh_*`, `cuemesh_feed`, `cuemesh_*`, `memory_*`)
    //    while omitting Magpie `publish_artifact` bloat (`serverInfo.name == "cuemesh"`).
    let (st, _, init_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-11-25", "capabilities": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{init_r}");
    assert_eq!(init_r["result"]["serverInfo"]["name"], "cuemesh");

    let (st, _, list_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {}
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = list_r["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"cuemesh_dcc"), "missing cuemesh_dcc: {names:?}");
    assert!(
        names.contains(&"cuemesh_surface"),
        "missing cuemesh_surface: {names:?}"
    );
    assert!(names.contains(&"mesh_delegate"), "missing mesh_delegate: {names:?}");
    assert!(names.contains(&"cuemesh_feed"), "missing cuemesh_feed: {names:?}");
    assert!(
        !names.contains(&"publish_artifact"),
        "superagent profile should omit Magpie artifacts bloat: {names:?}"
    );

    // 2. `cuemesh_discover` reports desktop_surface, mcp_tool_groups, and dcc_profiles.
    let (st, _, disc_r) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "cuemesh_discover", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{disc_r}");
    let disc: Value =
        serde_json::from_str(disc_r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(disc["profile"], "superagent");
    assert_eq!(disc["dcc_enabled"], true);
    assert!(disc["dcc_profiles"].as_array().unwrap().len() >= 5);
    assert!(disc["desktop_surface"].is_object());
    assert!(disc["mcp_tool_groups"].is_array());

    // 3. `cuemesh_dcc(action="instances")` returns gateway_url + declared profiles,
    //    and mutating `cuemesh_dcc(action="call")` is gated by PolicyGuard (`requires_approval`).
    let (st, _, dcc_inst) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "cuemesh_dcc", "arguments": { "action": "instances" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let inst_payload: Value =
        serde_json::from_str(dcc_inst["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(inst_payload["profiles"].as_array().unwrap().len() >= 5);

    let (st, _, dcc_gate) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_dcc",
                "arguments": {
                    "action": "call",
                    "app": "maya",
                    "capability": "maya_primitives__delete_all",
                    "arguments": {}
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let gate_payload: Value =
        serde_json::from_str(dcc_gate["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(gate_payload["requires_approval"], true);
    assert!(gate_payload["approval_id"]
        .as_str()
        .unwrap()
        .starts_with("apr_"));

    // 4. `cuemesh_surface(action="dispatch")` validates and dispatches `open_report`
    //    while rejecting unsafe `javascript:` URLs.
    let (st, _, surf_ok) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[("x-cuemesh-caller", "workbuddy")],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_surface",
                "arguments": {
                    "action": "dispatch",
                    "ui_action": "open_report",
                    "params": {
                        "title": "WorkBuddy Ecosystem Report",
                        "markdown": "# Summary\nAll systems online."
                    }
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let surf_payload: Value =
        serde_json::from_str(surf_ok["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(surf_payload["dispatched"], true);
    assert_eq!(surf_payload["event"]["action"], "open_report");
    assert_eq!(surf_payload["event"]["agentId"], "workbuddy");

    let (st, _, surf_bad) = send_json(
        &app,
        Method::POST,
        "/mcp",
        &[],
        Some(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "cuemesh_surface",
                "arguments": {
                    "action": "dispatch",
                    "ui_action": "open_url",
                    "params": { "url": "javascript:alert(1)" }
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(surf_bad["result"]["isError"], true);
}

#[tokio::test]
async fn pending_run_is_not_verified_failure() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let (st,_,r)=send_json(&app,Method::POST,"/api/v1/super/runs",&[],Some(json!({"goal":"run pending sample","agent_id":"generalist","mode":"fast","wait":true,"budget":{"timeout_secs":5}}))).await;
    assert_eq!(st, StatusCode::ACCEPTED, "{r}");
    let (_, _, ev) = send_json(&app, Method::GET, "/api/v1/evolution/evidence", &[], None).await;
    assert_eq!(
        ev["count"], 0,
        "status={} evidence={} cases={}",
        r["status"], ev, r["curriculum_case_ids"]
    );
}

#[tokio::test]
async fn fanout_validates_workers_before_enqueue() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let (st,_,body)=send_json(&app,Method::POST,"/api/v1/super/runs",&[],Some(json!({"goal":"fanout sample","mode":"fanout","workers":[{"instruction":"work 1","agent_id":"generalist"},{"instruction":"work 2","agent_id":"missing"}]}))).await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{body}");
    let (st, _, tasks) = send_json(&app, Method::GET, "/api/v1/tasks", &[], None).await;
    assert_eq!(st, StatusCode::OK, "{tasks}");
    assert_eq!(tasks["tasks"], json!([]));
}

#[tokio::test]
async fn same_request_reuses_run() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let path = "/api/v1/super/runs";
    let hdrs = [("Idempotency-Key", "example-retry")];
    let body = json!({"goal":"assemble sample","mode":"fast","agent_id":"generalist","wait":false});
    let (st, _, first) = send_json(&app, Method::POST, path, &hdrs, Some(body.clone())).await;
    assert_eq!(st, StatusCode::ACCEPTED, "{first}");
    let (st, _, second) = send_json(&app, Method::POST, path, &hdrs, Some(body)).await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (conflict, _, _) = send_json(&app, Method::POST, path, &hdrs,
        Some(json!({"goal":"other work","agent_id":"generalist"}))).await;
    assert_eq!(conflict, StatusCode::CONFLICT);
    let (_, _, tasks) = send_json(&app, Method::GET, "/api/v1/tasks", &[], None).await;
    assert!(
        first["id"] == second["id"] && first["root_run_id"] == second["root_run_id"],
        "retry {st}, tasks={}, same root={}",
        tasks["tasks"].as_array().unwrap().len(),
        first["root_run_id"] == second["root_run_id"]
    );
}
#[tokio::test]
async fn existing_session_and_route_must_match() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let path = "/api/v1/super/runs";
    let (st, _, first) = send_json(
        &app,
        Method::POST,
        path,
        &[],
        Some(json!({"goal":"first task","agent_id":"generalist","mode":"fast"})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st,_,second)=send_json(&app,Method::POST,path,&[],Some(json!({"goal":"next task","agent_id":"blender-specialist","session_id":first["root_session_id"],"mode":"fast"}))).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{second}");
    let (_, _, tasks) = send_json(&app, Method::GET, "/api/v1/tasks", &[], None).await;
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn removing_profile_dirs_removes_skills() {
    let tmp = tempdir().unwrap();
    let leaf = tmp.path().join("sample-audit");
    fs::create_dir_all(&leaf).unwrap();
    fs::write(
        leaf.join("SKILL.md"),
        "---\nname: sample-audit\ndescription: Fixture\n---\n# Sample\n",
    )
    .unwrap();
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    for (entries, expected) in [(json!([tmp.path()]), true), (json!([]), false)] {
        let (st, _, _) = send_json(
            &app,
            Method::PATCH,
            "/api/v1/harness/plugins/skills-provider",
            &[],
            Some(json!({"config":{"dirs":entries,"include_live_dcc_skills":false}})),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (_, _, r) = send_json(
            &app,
            Method::POST,
            "/mcp",
            &[],
            Some(json!({"jsonrpc":"2.0","id":1,"method":"skills/list"})),
        )
        .await;
        assert_eq!(
            r["result"]["skills"].to_string().contains("sample-audit"),
            expected
        );
    }
}

#[tokio::test]
async fn fanout_honors_worker_lineage_and_profile_limits() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let path = "/api/v1/super/runs";
    let body = json!({"goal":"verify", "mode":"fanout", "workers":[
        {"agent_id":"generalist","instruction":"one"},
        {"agent_id":"blender-specialist","instruction":"two"}
    ]});
    let (status, _, _) = send_json(&app, Method::POST, path,
        &[("X-CueMesh-Call-Chain", "blender-specialist")], Some(body.clone())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _, _) = send_json(&app, Method::PATCH,
        "/api/v1/harness/plugins/subagent-orchestrator", &[],
        Some(json!({"config":{"max_parallel_subagents":1,"max_hyra_iterations":2}}))).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send_json(&app, Method::POST, path, &[], Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _, run) = send_json(&app, Method::POST, path, &[],
        Some(json!({"goal":"retry","mode":"hyra","budget":{"max_iterations":5}}))).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(run["max_iterations"], 2);
}

#[tokio::test]
async fn simultaneous_delegations_share_one_durable_receipt() {
    let (app, _dir) = build_app(TEAM_YAML, "superagent", None, vec![]).await;
    let submit = || send_json(&app, Method::POST, "/api/v1/super/runs",
        &[("Idempotency-Key","shared")], Some(json!({"goal":"one job","mode":"fast"})));
    let ((a, _, first), (b, _, second)) = tokio::join!(submit(), submit());
    assert_eq!((a, b), (StatusCode::ACCEPTED, StatusCode::ACCEPTED));
    assert_eq!(first["id"], second["id"]);
    assert_eq!(first["root_run_id"], second["root_run_id"]);
    let (_, _, tasks) = send_json(&app, Method::GET, "/api/v1/tasks", &[], None).await;
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1);
}
