use super::*;
use crate::new_session;

fn limits(idle_ms: u64, absolute_ms: u64, tool_idle_ms: u64) -> TurnLimits {
    TurnLimits {
        idle: Duration::from_millis(idle_ms),
        absolute: Duration::from_millis(absolute_ms),
        tool_idle: Duration::from_millis(tool_idle_ms),
    }
}

#[test]
fn acp_limits_follow_codex_policy_with_claude_compatibility_override() {
    let default = acp_turn_timeouts(|_| None);
    assert_eq!(default.idle, Duration::from_millis(DEFAULT_IDLE_LIMIT_MS));
    assert_eq!(default.absolute, Duration::from_millis(DEFAULT_TURN_LIMIT_MS));
    assert_eq!(
        default.tool_idle,
        Duration::from_millis(DEFAULT_TOOL_IDLE_LIMIT_MS)
    );

    // CUEMESH_CLAUDE_TIMEOUT_MS remains the absolute limit.
    let compat = acp_turn_timeouts(|name| {
        (name == "CUEMESH_CLAUDE_TIMEOUT_MS").then(|| "45000".to_string())
    });
    assert_eq!(compat.absolute, Duration::from_millis(45_000));
    assert_eq!(compat.idle, Duration::from_millis(45_000));
    assert_eq!(compat.tool_idle, Duration::from_millis(45_000));

    let explicit = acp_turn_timeouts(|name| match name {
        "CUEMESH_CLAUDE_TIMEOUT_MS" => Some("60000".into()),
        "CUEMESH_CLAUDE_IDLE_TIMEOUT_MS" => Some("10000".into()),
        "CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS" => Some("30000".into()),
        _ => None,
    });
    assert_eq!(
        (explicit.idle, explicit.absolute, explicit.tool_idle),
        (
            Duration::from_millis(10_000),
            Duration::from_millis(60_000),
            Duration::from_millis(30_000)
        )
    );

    // Tool idle never drops below idle or exceeds absolute; bad values fall back.
    let clamped = acp_turn_timeouts(|name| match name {
        "CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS" => Some("1000".into()),
        _ => None,
    });
    assert_eq!(clamped.tool_idle, clamped.idle);
    let garbage = acp_turn_timeouts(|name| match name {
        "CUEMESH_CLAUDE_IDLE_TIMEOUT_MS" => Some("0".into()),
        "CUEMESH_CLAUDE_TIMEOUT_MS" => Some("soon".into()),
        _ => None,
    });
    assert_eq!(garbage.idle, Duration::from_millis(DEFAULT_IDLE_LIMIT_MS));
    assert_eq!(
        garbage.absolute,
        Duration::from_millis(DEFAULT_TURN_LIMIT_MS)
    );
}

#[tokio::test]
async fn continuous_activity_outlives_the_old_fixed_limit_up_to_absolute() {
    let activity = TurnActivity::new();
    let limits = limits(60, 240, 120);
    let watchdog = tokio::spawn({
        let activity = activity.clone();
        async move { turn_watchdog(activity, limits).await }
    });
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(30)).await;
        activity.notify();
    }
    let fired = tokio::time::timeout(Duration::from_millis(300), watchdog)
        .await
        .expect("absolute limit must fire")
        .unwrap();
    assert_eq!(fired.reason, TimeoutReason::Absolute);
    assert_eq!(fired.limit, Duration::from_millis(240));
    assert!(fired.error("ACP").to_string().contains("timeout=absolute"));
}

#[tokio::test]
async fn silence_fires_idle_with_longer_limit_for_open_tool_calls() {
    let activity = TurnActivity::new();
    let limits = limits(60, 500, 180);
    activity.open_tool();
    let watchdog = tokio::spawn({
        let activity = activity.clone();
        async move { turn_watchdog(activity, limits).await }
    });
    // An open tool call silent past the turn idle limit stays alive.
    assert!(tokio::time::timeout(Duration::from_millis(130), async {
        loop {
            if watchdog.is_finished() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_err());
    let fired = watchdog.await.unwrap();
    assert_eq!(fired.reason, TimeoutReason::Idle);
    assert_eq!(fired.limit, Duration::from_millis(180));
    assert_eq!(fired.open_tools, 1);
    assert!(fired.error("ACP").to_string().contains("tool call"));
    assert!(fired.error("ACP").to_string().contains("timeout=idle"));
}

#[tokio::test]
async fn approval_wait_pauses_both_limits_and_resumes_after_resolution() {
    let activity = TurnActivity::new();
    let limits = limits(120, 260, 120);
    let watchdog = tokio::spawn({
        let activity = activity.clone();
        async move { turn_watchdog(activity, limits).await }
    });

    // Request approval near the end of the old fixed window.
    tokio::time::sleep(Duration::from_millis(90)).await;
    assert!(!watchdog.is_finished(), "watchdog fired before the approval");
    activity.set_waiting(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!watchdog.is_finished(), "approval TTL must not race the turn");

    // Resolve the approval; the turn gets a full fresh idle slice, then fails idle.
    activity.set_waiting(false);
    let fired = tokio::time::timeout(Duration::from_millis(200), watchdog)
        .await
        .expect("idle limit must fire after resume")
        .unwrap();
    assert_eq!(fired.reason, TimeoutReason::Idle);
}

#[tokio::test]
async fn timeout_record_contains_reason_and_produced_output() {
    let store = cuemesh_persist::SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let session = new_session("test-agent");
    store.upsert_session(&session).await.unwrap();
    let at = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id":"timeout_test", "agent_id":"test-agent", "session_id":session.id,
        "source":"fixture", "kind":"prompt", "prompt":"test", "status":"running", "attempts":1,
        "max_attempts":2, "run_after":at, "created_at":at, "updated_at":at
    }))
    .unwrap();
    store.enqueue_task(&task, None).await.unwrap();
    let mut claim = store
        .claim_next_task(&at, &super::super::timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    let user = super::super::conversations::message_record(&session.id, "user", "test");
    assert!(store.prepare_prompt_attempt(&claim, &user).await.unwrap());
    claim.status = "running".into();
    let approvals = super::super::run_approvals::PendingRunApprovals::default();
    let privacy = super::super::stream_privacy::Stream::default();
    let sink = DeltaSink {
        store: &store,
        task: &claim,
        approvals: &approvals,
        media: None,
        privacy: &privacy,
    };
    let timeout = TurnTimeout {
        reason: TimeoutReason::Idle,
        limit: Duration::from_secs(120),
        open_tools: 0,
    };
    let error = record_timeout(Some(sink), timeout, Some("approval"), true, "claude-cli").await;
    assert_eq!(error.to_string(), timeout.error("claude-cli").to_string());
    let events = store.list_events(&session.id, 0).await.unwrap();
    let recorded = events
        .iter()
        .find(|ev| ev.event_type == "prompt.timed_out")
        .unwrap_or_else(|| panic!("timeout event recorded; events={events:?}"));
    assert_eq!(recorded.data["timeout"], json!("idle"));
    assert_eq!(recorded.data["produced_output"], json!(true));
    assert_eq!(recorded.data["reason"], json!("approval"));
}
