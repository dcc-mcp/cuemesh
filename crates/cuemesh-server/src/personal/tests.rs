use super::context::recall_passages;
use super::lanes::infer_dcc_lock;
use super::scheduler::matches_cron_5field;
use super::types::MEMORY_MAX_LINES;
use super::workspace::{append_memory_fact, atomic_write, ensure_workspace_dirs};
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
    let dir =
        std::env::temp_dir().join(format!("cuemesh_recall_test_{}", Uuid::new_v4().simple()));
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
