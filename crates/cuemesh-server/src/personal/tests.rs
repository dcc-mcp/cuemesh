use super::context::recall_passages;
use super::lanes::infer_dcc_lock;
use super::scheduler::matches_cron_5field;
use super::types::MEMORY_MAX_LINES;
use super::workspace::{
    append_memory_fact, atomic_write, ensure_workspace_dirs, parse_identity_name,
    parse_schedule_timezone, replace_self_name_in_prose, sync_identity_across_memory,
    DEFAULT_PERSONAL_NAME,
};
use chrono::TimeZone;
use serde_json::json;
use std::fs;
use uuid::Uuid;

/// Workspace root two levels below a temporary fixture. `append_trace_event`
/// writes a shared trace to the workspace's grandparent, so this keeps both
/// the workspace and that shared log inside an auto-cleaned TempDir.
fn test_workspace(name: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("cuemesh").join("personal").join(name);
    ensure_workspace_dirs(&root).unwrap();
    (tmp, root)
}

pub(super) async fn pairing_test_state() -> (tempfile::TempDir, crate::AppState) {
    let tmp = tempfile::tempdir().unwrap();
    let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
    let state = pairing_state_with_store(tmp.path(), store).await;
    (tmp, state)
}

pub(super) async fn pairing_state_with_store(
    home: &std::path::Path,
    store: cuemesh_persist::SqliteStore,
) -> crate::AppState {
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::Store;
    use std::sync::Arc;
    let manifests = home.join("manifests");
    fs::create_dir(&manifests).unwrap();
    fs::write(manifests.join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: pairing-test\nagents:\n  - id: lead\n    type: generic\n    entrypoints:\n      acp:\n        command: [echo, ok]\n").unwrap();
    let directory = Directory::new(ManifestSet::load(&manifests).unwrap());
    store.migrate().await.unwrap();
    crate::AppState::new(directory, Arc::new(store), "local", "127.0.0.1:7474", None)
        .unwrap()
        .with_personal_directory(home.join("personal"))
}

#[test]
fn atomic_write_replacement_cleans_up_on_success_and_rename_failure() {
    use super::workspace::atomic_write_raw;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("installations.json");
    atomic_write_raw(&path, "original").unwrap();
    atomic_write_raw(&path, "replacement").unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "replacement");
    let blocked = tmp.path().join("directory");
    fs::create_dir(&blocked).unwrap();
    fs::write(blocked.join("keep"), "original").unwrap();
    assert!(atomic_write_raw(&blocked, "replacement").is_err());
    assert_eq!(
        fs::read_to_string(blocked.join("keep")).unwrap(),
        "original"
    );
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 2);
}

#[cfg(unix)]
#[test]
fn atomic_write_keeps_private_installation_permissions() {
    use super::workspace::atomic_write_raw;
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("installations.json");
    atomic_write_raw(&path, "original").unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    for mode in [0o600, 0o640] {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        atomic_write_raw(&path, "replacement").unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            mode
        );
    }
}

#[test]
fn memory_budget_archives_oldest_and_recalls_from_archive() {
    let dir =
        std::env::temp_dir().join(format!("cuemesh_personal_test_{}", Uuid::new_v4().simple()));
    ensure_workspace_dirs(&dir).unwrap();
    assert!(dir.join("IDENTITY.md").exists());
    assert!(dir.join("SOUL.md").exists());
    assert!(dir.join("HEARTBEAT.md").exists());
    for i in 0..205 {
        append_memory_fact(
            &dir,
            &format!("Fact number {i} for studio pipelinecape"),
            "maya",
            None,
        )
        .unwrap();
    }
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    let archive = fs::read_to_string(dir.join("memory").join("archive.md")).unwrap();
    assert!(mem.lines().count() <= MEMORY_MAX_LINES);
    assert!(archive.contains("Fact number 0"));
    assert!(mem.contains("Fact number 204"));
    let recalled = recall_passages(&dir, &[], "Fact number 0 pipelinecape");
    assert!(recalled.iter().any(|r| r.contains("Fact number 0")));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn recall_finds_cjk_and_ascii_facts_across_topics_and_history() {
    let dir = std::env::temp_dir().join(format!("cuemesh_recall_test_{}", Uuid::new_v4().simple()));
    ensure_workspace_dirs(&dir).unwrap();
    atomic_write(
        &dir.join("memory").join("cloth.md"),
        "# 布料解算规范\n\n角色披风使用 40x40 细分平面，导出路径为 P:/proj/cape.obj。\n",
    )
    .unwrap();
    let hits = recall_passages(&dir, &[], "上次那个披风布料的导出路径是什么");
    assert!(!hits.is_empty());
    assert!(hits[0].contains("P:/proj/cape.obj"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cron_and_dcc_lock_inference_remain_parameterized() {
    let dt = chrono::Local
        .with_ymd_and_hms(2026, 12, 7, 9, 30, 0)
        .single()
        .unwrap();
    assert!(matches_cron_5field("30 9 * * *", &dt));
    assert!(matches_cron_5field("*/15 * * * *", &dt));
    assert!(!matches_cron_5field("0 10 * * *", &dt));

    assert_eq!(
        infer_dcc_lock("blender", None, None),
        Some("blender".to_string())
    );
    assert_eq!(
        infer_dcc_lock(
            "desktop",
            Some(&json!({ "attrs": { "dcc_refs": ["houdini"] } })),
            None
        ),
        Some("houdini".to_string())
    );
    assert_eq!(infer_dcc_lock("desktop", None, None), None);
}

#[test]
fn schedule_timezone_accepts_iana_names_and_rejects_unknown() {
    assert_eq!(parse_schedule_timezone(None).unwrap(), None);
    assert_eq!(parse_schedule_timezone(Some("  ")).unwrap(), None);
    assert_eq!(
        parse_schedule_timezone(Some("asia/tokyo"))
            .unwrap()
            .as_deref(),
        Some("Asia/Tokyo")
    );
    assert_eq!(
        parse_schedule_timezone(Some("America/New_York"))
            .unwrap()
            .as_deref(),
        Some("America/New_York")
    );
    for invalid in ["Mars/Olympus", "UTC+8", "not-a-zone", "Etc/GMT+99"] {
        assert!(parse_schedule_timezone(Some(invalid)).is_err(), "{invalid}");
    }
}

#[test]
fn cron_matches_in_the_schedules_explicit_timezone() {
    use chrono_tz::Tz;
    // 00:30 UTC is 09:30 in Asia/Tokyo and 16:30 the previous day in America/Los_Angeles.
    let utc = chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 12, 7, 0, 30, 0)
        .single()
        .unwrap();
    let tokyo = utc.with_timezone(&Tz::Asia__Tokyo);
    let la = utc.with_timezone(&Tz::America__Los_Angeles);
    assert!(matches_cron_5field("30 9 * * *", &tokyo));
    assert!(!matches_cron_5field("30 9 * * *", &la));
    assert!(matches_cron_5field("30 16 * * *", &la));
    assert!(!matches_cron_5field("30 9 * * *", &utc));
    assert!(matches_cron_5field("30 0 * * *", &utc));
}

#[tokio::test]
async fn http_schedule_api_validates_and_persists_an_explicit_timezone() {
    use super::autonomy_api::save_personal_schedule;
    use axum::extract::Path;
    use axum::Json;

    let (_tmp, state) = pairing_test_state().await;
    let path = || Path("lead".to_string());
    let req = |value: serde_json::Value| {
        Json(
            serde_json::from_value::<super::autonomy_api::SavePersonalScheduleRequest>(value)
                .unwrap(),
        )
    };

    let bad = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "name": "tz", "schedule_expr": "0 9 * * *", "prompt": "check",
            "timezone": "Mars/Olympus"
        })),
    )
    .await;
    assert!(bad.is_err());
    assert!(
        super::workspace::load_schedules(&super::workspace::workspace_root(&state, "lead"))
            .is_empty()
    );

    let created = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "name": "tz", "schedule_expr": "0 9 * * *", "prompt": "check",
            "timezone": "Asia/Tokyo"
        })),
    )
    .await
    .unwrap();
    assert_eq!(created.0["schedules"][0]["timezone"], "Asia/Tokyo");
    let id = created.0["schedules"][0]["id"].as_str().unwrap();

    // Omitting timezone on an update preserves the existing explicit timezone.
    let preserved = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "id": id, "name": "tz", "schedule_expr": "0 10 * * *", "prompt": "check"
        })),
    )
    .await
    .unwrap();
    assert_eq!(preserved.0["schedules"][0]["timezone"], "Asia/Tokyo");
    assert_eq!(preserved.0["schedules"][0]["schedule_expr"], "0 10 * * *");

    // Explicit "" also clears the timezone back to host-local time.
    let cleared_blank = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "id": id, "name": "tz", "schedule_expr": "0 11 * * *", "prompt": "check",
            "timezone": ""
        })),
    )
    .await
    .unwrap();
    assert!(cleared_blank.0["schedules"][0]["timezone"].is_null());

    // Restore, then clear with explicit null.
    let restored = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "id": id, "name": "tz", "schedule_expr": "0 12 * * *", "prompt": "check",
            "timezone": "Europe/Paris"
        })),
    )
    .await
    .unwrap();
    assert_eq!(restored.0["schedules"][0]["timezone"], "Europe/Paris");

    let cleared = save_personal_schedule(
        crate::accounts::ScopedState(state.clone()),
        path(),
        req(json!({
            "id": id, "name": "tz", "schedule_expr": "0 10 * * *", "prompt": "check",
            "timezone": null
        })),
    )
    .await
    .unwrap();
    assert!(cleared.0["schedules"][0]["timezone"].is_null());
    assert_eq!(cleared.0["schedules"][0]["schedule_expr"], "0 10 * * *");
}

#[test]
fn personal_identity_defaults_to_dcc_buddy_and_cascades_rename_across_memory() {
    let (_tmp, dir) = test_workspace("workspace");
    let initial_id = fs::read_to_string(dir.join("IDENTITY.md")).unwrap();
    assert!(
        initial_id.contains("- **Name**: DCC Buddy"),
        "the identity template must carry the Name field"
    );
    assert_eq!(parse_identity_name(&initial_id), DEFAULT_PERSONAL_NAME);
    assert_eq!(DEFAULT_PERSONAL_NAME, "DCC Buddy");

    // Seed companion prose references alongside technical identifiers that must stay untouched
    atomic_write(
        &dir.join("MEMORY.md"),
        "# MEMORY.md\n\n## Facts\n- 2026-12-08 · [maya] DCC Buddy exports USD for `buddy`.\n",
    )
    .unwrap();
    atomic_write(
        &dir.join("memory").join("rigging.md"),
        "# Rigging\n\nDCC Buddy 协同校验骨骼。\n",
    )
    .unwrap();

    let (synced_name, report) = sync_identity_across_memory(&dir, "Studio Buddy").unwrap();
    assert_eq!(synced_name, "Studio Buddy");
    assert_eq!(report["verified"], true);
    assert_eq!(report["identity_md_name"], "Studio Buddy");
    assert_eq!(report["soul_md_synced"], true);
    assert_eq!(report["memory_md_synced"], true);
    assert_eq!(report["stale_references_remaining"], 0);

    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(mem.contains("Studio Buddy exports USD for `buddy`."));
    assert!(mem.contains("全局智能体名称统一为「Studio Buddy」"));

    let topic = fs::read_to_string(dir.join("memory").join("rigging.md")).unwrap();
    assert!(topic.contains("Studio Buddy 协同校验骨骼。"));

    // Second rename cleanly supersedes previous custom name and deduplicates [identity] fact
    let (synced_name2, report2) = sync_identity_across_memory(&dir, "星辰伙伴").unwrap();
    assert_eq!(synced_name2, "星辰伙伴");
    assert_eq!(report2["verified"], true);
    assert_eq!(report2["stale_references_remaining"], 0);
    let mem2 = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(!mem2.contains("Studio Buddy"));
    assert_eq!(mem2.matches("[identity]").count(), 1);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rename_replaces_old_name_that_is_a_prefix_of_the_new_name() {
    // "Nova" is a standalone old name that is contained in "Nova Studio"; it
    // must still be rewritten, while existing "Nova Studio" text stays intact.
    let old = vec!["Nova".to_string()];
    let text =
        "Nova leads the team. Nova Studio owns the runway. `Nova` is code.\n```\nNova\n```\n";
    let rewritten = replace_self_name_in_prose(text, &old, "Nova Studio");
    assert_eq!(
        rewritten,
        "Nova Studio leads the team. Nova Studio owns the runway. `Nova` is code.\n```\nNova\n```\n"
    );
}

#[test]
fn identity_sync_replaces_old_name_contained_in_new_name_across_memory() {
    let (_tmp, dir) = test_workspace("prefix");
    atomic_write(
        &dir.join("IDENTITY.md"),
        "# IDENTITY.md\n\n- **Name**: Nova\n",
    )
    .unwrap();
    atomic_write(
        &dir.join("MEMORY.md"),
        "# MEMORY.md\n\n## Facts\n- Nova helps with rigging.\n",
    )
    .unwrap();
    atomic_write(
        &dir.join("memory").join("notes.md"),
        "# Notes\n\nNova and Nova Studio collaborate.\n",
    )
    .unwrap();

    let (synced_name, report) = sync_identity_across_memory(&dir, "Nova Studio").unwrap();
    assert_eq!(synced_name, "Nova Studio");
    assert_eq!(report["verified"], true);
    assert_eq!(report["stale_references_remaining"], 0);

    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(mem.contains("Nova Studio helps with rigging."));
    let topic = fs::read_to_string(dir.join("memory").join("notes.md")).unwrap();
    assert!(topic.contains("Nova Studio and Nova Studio collaborate."));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rename_preserves_code_fences_identifiers_and_terminal_punctuation() {
    let old = vec!["Nova".to_string()];
    let text = concat!(
        "Ask Nova. Use Nova Studio.config here.\n",
        "Use ``Nova`` as the token.\n",
        "~~~\nNova stays in a tilde fence.\n~~~\n",
        "```\nNova stays in a backtick fence.\n```\n",
        "Nova leads the team.\n",
    );
    let rewritten = replace_self_name_in_prose(text, &old, "Nova Studio");
    assert_eq!(
        rewritten,
        concat!(
            "Ask Nova Studio. Use Nova Studio.config here.\n",
            "Use ``Nova`` as the token.\n",
            "~~~\nNova stays in a tilde fence.\n~~~\n",
            "```\nNova stays in a backtick fence.\n```\n",
            "Nova Studio leads the team.\n",
        )
    );
}

#[test]
fn rename_preserves_indentation_after_generated_identity_policy() {
    let (_tmp, dir) = test_workspace("indent");
    atomic_write(
        &dir.join("SOUL.md"),
        "# SOUL.md\n\n<!-- BEGIN_GLOBAL_BUDDY_IDENTITY -->\nold policy\n<!-- END_GLOBAL_BUDDY_IDENTITY -->\n\n    indented code\n",
    )
    .unwrap();

    let (_, report) = sync_identity_across_memory(&dir, "New Name").unwrap();
    assert_eq!(report["verified"], true);
    let soul = fs::read_to_string(dir.join("SOUL.md")).unwrap();
    assert!(
        soul.contains("    indented code"),
        "indentation after the identity policy must be preserved"
    );
    assert!(soul.contains("New Name"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reverse_rename_rewrites_longer_old_name_and_preserves_shorter_target() {
    // Nova Studio -> Nova: the longer old name must be matched before the
    // shorter protected target, or "Ask Nova Studio" would stay stale and the
    // verifier would falsely report zero stale references.
    let old = vec!["Nova Studio".to_string()];
    let text = "Ask Nova Studio for help. Existing Nova stays.\n";
    let rewritten = replace_self_name_in_prose(text, &old, "Nova");
    assert_eq!(rewritten, "Ask Nova for help. Existing Nova stays.\n");
}

#[test]
fn case_only_rename_updates_prose_and_keeps_exact_target() {
    let old = vec!["Nova".to_string()];
    let text = "Nova leads. NOVA already runs. `Nova` is code.\n";
    let rewritten = replace_self_name_in_prose(text, &old, "NOVA");
    assert_eq!(
        rewritten,
        "NOVA leads. NOVA already runs. `Nova` is code.\n"
    );
}

#[test]
fn prose_rewrite_preserves_indented_code_blocks() {
    let old = vec!["Nova".to_string()];
    let text = "Intro:\n\n    Nova = 1\n\nNova leads the team.\n";
    let rewritten = replace_self_name_in_prose(text, &old, "Nova Studio");
    assert_eq!(
        rewritten,
        "Intro:\n\n    Nova = 1\n\nNova Studio leads the team.\n"
    );
}

#[test]
fn remember_dedup_keeps_generated_identity_fact() {
    let (_tmp, dir) = test_workspace("dedup");
    let (synced_name, _) = sync_identity_across_memory(&dir, "Studio Buddy").unwrap();
    assert_eq!(synced_name, "Studio Buddy");
    let before = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert_eq!(before.matches("[cuemesh-generated-name]").count(), 1);

    // Use a substring that actually occurs in the generated Chinese fact so
    // this exercises the substring-deduplication path. Without the generated-
    // record exemption, `append_memory_fact` would delete that fact here.
    append_memory_fact(&dir, "全局智能体名称统一为「Studio Buddy」", "maya", None).unwrap();
    let after = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert_eq!(
        after.matches("[cuemesh-generated-name]").count(),
        1,
        "the generated identity fact must survive ordinary remember dedup"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn identity_insert_archives_displaced_fact_within_budget() {
    let (_tmp, dir) = test_workspace("budget_insert");
    // Fill MEMORY.md with exactly the line budget, no generated fact yet.
    let mut lines = vec![
        "# MEMORY.md".to_string(),
        "".to_string(),
        "## Facts".to_string(),
    ];
    for i in 0..(MEMORY_MAX_LINES - 3) {
        lines.push(format!("- 2026-12-01 · [maya] Routine fact {i}"));
    }
    atomic_write(&dir.join("MEMORY.md"), &format!("{}\n", lines.join("\n"))).unwrap();

    let (_, report) = sync_identity_across_memory(&dir, "Studio Buddy").unwrap();
    assert_eq!(report["verified"], true);
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(
        mem.lines().count() <= MEMORY_MAX_LINES,
        "insert must keep the active memory within the line budget"
    );
    assert!(mem.contains("[cuemesh-generated-name]"));
    let archive = fs::read_to_string(dir.join("memory").join("archive.md")).unwrap();
    assert!(
        archive.contains("moved "),
        "the displaced fact must be archived, not silently dropped"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ordinary_fact_mentioning_identity_is_evictable_but_generated_fact_is_not() {
    let (_tmp, dir) = test_workspace("evict");
    // A user-authored fact whose text mentions [identity] must still be a
    // normal eviction candidate; only the generated record is exempt.
    let fact = "- 2026-12-01 · [maya] Keep the [identity] label next to the global companion name.";
    let mut lines = vec![
        "# MEMORY.md".to_string(),
        "".to_string(),
        "## Facts".to_string(),
    ];
    lines.push(fact.to_string());
    for i in 0..(MEMORY_MAX_LINES + 5) {
        lines.push(format!("- 2026-12-01 · [maya] Routine fact {i}"));
    }
    atomic_write(&dir.join("MEMORY.md"), &format!("{}\n", lines.join("\n"))).unwrap();

    // Trigger the eviction path via remember; the loop must be able to evict
    // facts mentioning [identity] and reach the line budget.
    append_memory_fact(&dir, "A brand new fact", "maya", None).unwrap();
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(mem.lines().count() <= MEMORY_MAX_LINES);
    let archive = fs::read_to_string(dir.join("memory").join("archive.md")).unwrap();
    assert!(
        archive.contains("Keep the [identity] label"),
        "an ordinary fact mentioning [identity] must be evictable"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn unreadable_topic_blocks_identity_commit_for_resumable_retry() {
    let (_tmp, dir) = test_workspace("unreadable");
    atomic_write(
        &dir.join("IDENTITY.md"),
        "# IDENTITY.md\n\n- **Name**: Nova\n",
    )
    .unwrap();
    // An invalid UTF-8 topic cannot be rewritten; the rename must fail before
    // committing IDENTITY.md so a retry still sees the original name.
    fs::write(dir.join("memory").join("rigging.md"), [0xFF, 0xFE]).unwrap();
    let result = sync_identity_across_memory(&dir, "Atlas");
    assert!(result.is_err(), "an unreadable topic must fail the rename");
    let id = fs::read_to_string(dir.join("IDENTITY.md")).unwrap();
    assert!(
        parse_identity_name(&id) == "Nova",
        "IDENTITY.md must keep the source name for a resumable retry"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn memory_budget_keeps_generated_identity_fact_active() {
    let (_tmp, dir) = test_workspace("fact_eviction");
    sync_identity_across_memory(&dir, "Studio Buddy").unwrap();
    for i in 0..(MEMORY_MAX_LINES + 10) {
        append_memory_fact(&dir, &format!("Routine fact number {i}"), "maya", None).unwrap();
    }
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(
        mem.contains("[identity]"),
        "the generated identity fact must survive ordinary archival"
    );
    assert!(mem.contains("Studio Buddy"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn case_only_rename_preserves_dotted_identifier() {
    // A case-only rename must not change `Nova.config`: the old-name boundary
    // check rejects the dotted continuation, so the protected match is kept.
    let old = vec!["Nova".to_string()];
    let text = "Ask Nova. Open Nova.config. NOVA already runs.\n";
    let rewritten = replace_self_name_in_prose(text, &old, "NOVA");
    assert_eq!(
        rewritten,
        "Ask NOVA. Open Nova.config. NOVA already runs.\n"
    );
}

#[test]
fn case_distinct_old_names_are_all_rewrite_targets() {
    // Both spellings survive exact dedup; both must be rewritten.
    let old = vec!["NOVA".to_string(), "Nova".to_string()];
    let text = "Nova and NOVA both work.\n";
    let rewritten = replace_self_name_in_prose(text, &old, "Astra");
    assert_eq!(rewritten, "Astra and Astra both work.\n");
}

#[test]
fn failed_rename_leaves_no_partial_intermediate_name() {
    // With an unreadable topic, the cascade must fail before writing SOUL.md,
    // so a later different target cannot leave a stale intermediate name.
    let (_tmp, dir) = test_workspace("partial_write");
    atomic_write(
        &dir.join("IDENTITY.md"),
        "# IDENTITY.md\n\n- **Name**: Nova\n",
    )
    .unwrap();
    atomic_write(
        &dir.join("SOUL.md"),
        "# SOUL.md\n\nNova is the companion.\n",
    )
    .unwrap();
    fs::write(dir.join("memory").join("rigging.md"), [0xFF, 0xFE]).unwrap();

    assert!(sync_identity_across_memory(&dir, "Atlas").is_err());
    let soul = fs::read_to_string(dir.join("SOUL.md")).unwrap();
    assert!(
        soul.contains("Nova is the companion."),
        "no intermediate name may be written before all topics are readable"
    );
    assert!(!soul.contains("Atlas"));

    // Repair the topic and apply a different target; no "Atlas" remains.
    atomic_write(
        &dir.join("memory").join("rigging.md"),
        "# Rigging\n\nNova helps.\n",
    )
    .unwrap();
    let (name, report) = sync_identity_across_memory(&dir, "Orion").unwrap();
    assert_eq!(name, "Orion");
    assert_eq!(report["verified"], true);
    let soul = fs::read_to_string(dir.join("SOUL.md")).unwrap();
    assert!(soul.contains("Orion is the companion."));
    assert!(!soul.contains("Atlas"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn unreadable_archive_is_not_replaced_by_identity_insert() {
    let (_tmp, dir) = test_workspace("archive_preserve");
    // Fill to budget so the identity fact displaces a dated fact and the
    // archive must be appended to.
    let mut lines = vec![
        "# MEMORY.md".to_string(),
        "".to_string(),
        "## Facts".to_string(),
    ];
    for i in 0..(MEMORY_MAX_LINES - 3) {
        lines.push(format!("- 2026-12-0{} · [maya] Fact {i}", (i % 9) + 1));
    }
    atomic_write(&dir.join("MEMORY.md"), &format!("{}\n", lines.join("\n"))).unwrap();
    fs::write(dir.join("memory").join("archive.md"), [0xFF, 0xFE]).unwrap();

    assert!(
        sync_identity_across_memory(&dir, "Studio Buddy").is_err(),
        "an unreadable archive must fail the insert rather than be replaced"
    );
    let archive = fs::read(dir.join("memory").join("archive.md")).unwrap();
    assert_eq!(
        archive,
        [0xFF, 0xFE],
        "the original archive bytes must remain"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rename_does_not_duplicate_generated_identity_fact() {
    let (_tmp, dir) = test_workspace("fact_dedup_rename");
    let (_, first) = sync_identity_across_memory(&dir, "Lyra").unwrap();
    assert_eq!(first["verified"], true);
    let (name, second) = sync_identity_across_memory(&dir, "Atlas").unwrap();
    assert_eq!(name, "Atlas");
    assert_eq!(second["verified"], true);
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert_eq!(
        mem.matches("[cuemesh-generated-name]").count(),
        1,
        "exactly one generated identity fact must remain after a rename"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn identity_insert_keeps_undated_file_within_budget_and_archives_displaced_fact() {
    let (_tmp, dir) = test_workspace("over_budget");
    // 200 undated bullets: identity insertion must archive one displaced
    // bullet rather than commit an over-budget file or drop a fact silently.
    let mut lines = vec![
        "# MEMORY.md".to_string(),
        "".to_string(),
        "## Facts".to_string(),
    ];
    for i in 0..(MEMORY_MAX_LINES - 3) {
        lines.push(format!("- note {i}"));
    }
    atomic_write(&dir.join("MEMORY.md"), &format!("{}\n", lines.join("\n"))).unwrap();
    let (name, report) = sync_identity_across_memory(&dir, "Studio Buddy").unwrap();
    assert_eq!(name, "Studio Buddy");
    assert_eq!(report["verified"], true);
    let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
    assert!(
        mem.lines().count() <= MEMORY_MAX_LINES,
        "the committed file must stay within the active-memory line budget"
    );
    let archive = fs::read_to_string(dir.join("memory").join("archive.md")).unwrap();
    assert!(
        archive.contains("moved "),
        "the displaced undated fact must be archived"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn schedule_revision_guards_stale_writes_and_run_now() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let (_tmp, state) = pairing_test_state().await;
    let root = super::workspace::workspace_root(&state, "lead");
    super::workspace::ensure_workspace_dirs(&root).unwrap();
    let app = super::routes(&state)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            crate::authenticate,
        ))
        .with_state(state.clone());

    let post_json = |uri: String, payload: Option<serde_json::Value>| {
        let app = app.clone();
        async move {
            let mut builder = Request::builder().method(Method::POST).uri(uri);
            let body = if let Some(v) = payload {
                builder = builder.header("content-type", "application/json");
                Body::from(serde_json::to_vec(&v).unwrap())
            } else {
                Body::empty()
            };
            let req = builder.body(body).unwrap();
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_else(|err| {
                panic!(
                    "expected JSON response (status {status}): {err}; body={}",
                    String::from_utf8_lossy(&bytes)
                )
            });
            (status, json)
        }
    };

    // 1. Legacy record without `revision` deserializes as revision 1.
    let legacy_raw = serde_json::json!([{
        "id": "sched_legacy",
        "name": "legacy",
        "schedule_expr": "0 9 * * *",
        "prompt": "legacy check",
        "target_dcc": null,
        "enabled": true,
        "created_at": "2026-01-01T00:00:00Z",
        "last_run_at": null,
        "last_run_id": null,
        "last_minute_key": null,
        "run_count": 0
    }]);
    fs::write(
        root.join("schedules.json"),
        serde_json::to_string_pretty(&legacy_raw).unwrap(),
    )
    .unwrap();
    let loaded = super::workspace::load_schedules(&root);
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].revision, 1);

    // 2. Creating a new schedule with non-zero expected_revision returns 409 without writing files or trace.
    let before_bytes = fs::read_to_string(root.join("schedules.json")).unwrap();
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules".into(),
        Some(json!({
            "id": "sched_new",
            "expected_revision": 1,
            "name": "new",
            "schedule_expr": "0 10 * * *",
            "prompt": "hello"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["revision"], 0);
    assert_eq!(
        fs::read_to_string(root.join("schedules.json")).unwrap(),
        before_bytes
    );
    let trace_before = fs::read_to_string(root.join("trace.jsonl")).unwrap_or_default();
    assert!(!trace_before.contains("schedule.saved"));

    // 3. Updating with matching expected_revision increments revision 1 -> 2.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules".into(),
        Some(json!({
            "id": "sched_legacy",
            "expected_revision": 1,
            "name": "legacy",
            "schedule_expr": "0 9 * * *",
            "prompt": "updated check",
            "enabled": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["schedules"][0]["revision"], 2);
    assert_eq!(body["schedules"][0]["enabled"], false);

    // 4. Stale expected_revision returns 409 with current revision, preserves file, and skips schedule.saved trace.
    let saved_after_v2 = fs::read_to_string(root.join("schedules.json")).unwrap();
    let trace_after_v2 = fs::read_to_string(root.join("trace.jsonl")).unwrap_or_default();
    let saved_count_before = trace_after_v2.matches("schedule.saved").count();
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules".into(),
        Some(json!({
            "id": "sched_legacy",
            "expected_revision": 1,
            "name": "stale overwrite",
            "schedule_expr": "0 12 * * *",
            "prompt": "must not persist"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["revision"], 2);
    assert_eq!(
        fs::read_to_string(root.join("schedules.json")).unwrap(),
        saved_after_v2
    );
    let trace_after_conflict = fs::read_to_string(root.join("trace.jsonl")).unwrap_or_default();
    assert_eq!(
        trace_after_conflict.matches("schedule.saved").count(),
        saved_count_before
    );

    // 5. No-op update (omitting expected_revision) stays compatible and does not increment revision.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules".into(),
        Some(json!({
            "id": "sched_legacy",
            "name": "legacy",
            "schedule_expr": "0 9 * * *",
            "prompt": "updated check",
            "enabled": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["schedules"][0]["revision"], 2);

    // 6. Config edit without expected_revision stays backward-compatible and increments revision 2 -> 3.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules".into(),
        Some(json!({
            "id": "sched_legacy",
            "name": "legacy-v3",
            "schedule_expr": "0 9 * * *",
            "prompt": "updated check",
            "enabled": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["schedules"][0]["revision"], 3);

    // 7. Manual run-now with stale expected_revision returns 409 without enqueuing a task.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules/sched_legacy/run".into(),
        Some(json!({ "expected_revision": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["revision"], 3);
    assert!(state.store.list_tasks().await.unwrap().is_empty());

    // 8. Manual run-now on disabled schedule still succeeds, records schedule_revision, and keeps revision at 3.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules/sched_legacy/run".into(),
        Some(json!({ "expected_revision": 3 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let run_id = body["run_id"].as_str().unwrap().to_string();
    assert_eq!(body["schedules"][0]["revision"], 3);
    assert_eq!(body["schedules"][0]["run_count"], 1);
    let tasks = state.store.list_tasks().await.unwrap();
    let task = tasks.iter().find(|t| t.id == run_id).unwrap();
    assert_eq!(
        task.context.as_ref().unwrap()["attrs"]["schedule_revision"],
        3
    );

    // 9. Manual run-now with empty body stays backward-compatible and keeps revision unchanged.
    let (status, body) = post_json(
        "/api/v1/personal/lead/schedules/sched_legacy/run".into(),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["schedules"][0]["revision"], 3);
    assert_eq!(body["schedules"][0]["run_count"], 2);
}
