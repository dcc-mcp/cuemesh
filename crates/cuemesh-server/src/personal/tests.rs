use super::context::recall_passages;
use super::lanes::infer_dcc_lock;
use super::scheduler::matches_cron_5field;
use super::types::MEMORY_MAX_LINES;
use super::workspace::{
    append_memory_fact, atomic_write, ensure_workspace_dirs, parse_identity_name,
    replace_self_name_in_prose, sync_identity_across_memory, DEFAULT_PERSONAL_NAME,
};
use chrono::TimeZone;
use serde_json::json;
use std::fs;
use uuid::Uuid;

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
fn personal_identity_defaults_to_dcc_buddy_and_cascades_rename_across_memory() {
    let dir = std::env::temp_dir().join(format!(
        "cuemesh_identity_sync_test_{}",
        Uuid::new_v4().simple()
    ));
    ensure_workspace_dirs(&dir).unwrap();
    let initial_id = fs::read_to_string(dir.join("IDENTITY.md")).unwrap();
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
    let dir = std::env::temp_dir().join(format!(
        "cuemesh_identity_prefix_test_{}",
        Uuid::new_v4().simple()
    ));
    ensure_workspace_dirs(&dir).unwrap();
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
    let dir = std::env::temp_dir().join(format!(
        "cuemesh_identity_indent_test_{}",
        Uuid::new_v4().simple()
    ));
    ensure_workspace_dirs(&dir).unwrap();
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
fn memory_budget_keeps_generated_identity_fact_active() {
    let dir = std::env::temp_dir().join(format!(
        "cuemesh_identity_fact_eviction_test_{}",
        Uuid::new_v4().simple()
    ));
    ensure_workspace_dirs(&dir).unwrap();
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
