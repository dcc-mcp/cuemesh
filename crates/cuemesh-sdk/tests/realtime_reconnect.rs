//! Synthetic two-client acceptance for the narrow SSE readback/reconnect slice.
//!
//! Client A is an embedded Rust SDK client; client B emulates a browser
//! `EventSource` UI over the same authoritative session SSE endpoints. Both
//! consume one isolated on-disk CueMesh database, with no new broker,
//! scheduler, storage, or publication path.

use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use cuemesh_core::{Directory, EventRecord, SessionRecord};
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_sdk::{
    realtime::{
        is_transport_frame, next_sse_chunk, next_sse_chunk_with_parser, open_sse_tail,
        parse_sse_frames, readback_page, reconcile_readback, resume_from_cursor, ReadbackPage,
        RealtimeError, RecoveryOutcome, ReplayCursor, SseFrame, SseFrameParser,
    },
    CuemeshEmbedded, EmbeddedConfig,
};
use cuemesh_server::{router, AppState};
use futures_util::StreamExt;
use serde_json::json;
use std::{path::Path, sync::Arc, time::Duration};
use tower::ServiceExt;

fn now() -> String {
    "2027-01-02T00:00:00Z".into()
}

async fn fixture_state(path: &Path, session_id: &str) -> AppState {
    fixture_state_with_token(path, session_id, None).await
}

async fn fixture_state_with_token(
    path: &Path,
    session_id: &str,
    token: Option<String>,
) -> AppState {
    let store = Arc::new(SqliteStore::open(path).expect("open sqlite"));
    store.migrate().await.expect("migrate");
    store
        .upsert_session(&SessionRecord {
            id: session_id.into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .expect("upsert session");
    AppState::new(
        Directory::new(ManifestSet {
            team: TeamManifest::default(),
            files: vec![],
        }),
        store,
        "local",
        "127.0.0.1:0",
        token,
    )
    .expect("AppState")
}

fn bearer(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    headers
}

async fn append(state: &AppState, session_id: &str, event_type: &str, data: serde_json::Value) {
    let seq = state.store.event_cursor(session_id).await.expect("cursor") + 1;
    state
        .store
        .append_event(&EventRecord {
            id: format!("evt-{session_id}-{seq}"),
            session_id: session_id.into(),
            seq,
            event_type: event_type.into(),
            data,
            created_at: now(),
        })
        .await
        .expect("append durable event");
}

fn durable_frames(frames: &[SseFrame]) -> Vec<(i64, String, String, serde_json::Value)> {
    frames
        .iter()
        .filter_map(|frame| {
            let seq = frame.id.as_deref()?.parse::<i64>().ok()?;
            let data = serde_json::from_str(frame.data.as_deref()?).expect("valid SSE JSON");
            Some((
                seq,
                frame.event.clone().unwrap_or_default(),
                frame.data.clone().unwrap_or_default(),
                data,
            ))
        })
        .collect()
}

/// Collect durable SSE frames from a tail until `expected` events arrive.
async fn collect_durable(
    stream: &mut axum::body::BodyDataStream,
    parser: &mut SseFrameParser,
    expected: usize,
) -> Vec<(i64, String, String, serde_json::Value)> {
    let mut collected = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while collected.len() < expected {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for {expected} SSE frames"
        );
        let frames = next_sse_chunk_with_parser(stream, parser, remaining)
            .await
            .expect("next SSE chunk");
        collected.extend(durable_frames(&frames));
    }
    collected
}

fn apply_live_frames(
    events: &[(i64, String, String, serde_json::Value)],
    cursor: &mut ReplayCursor,
    received: &mut Vec<(i64, String, serde_json::Value)>,
) {
    for (seq, event_type, raw, data) in events {
        let frame = SseFrame {
            id: Some(seq.to_string()),
            event: Some(event_type.clone()),
            data: Some(raw.clone()),
            retry_ms: None,
        };
        if let Some(seq) = cursor.apply_frame(&frame) {
            received.push((seq, event_type.clone(), data.clone()));
        }
    }
}

/// Both clients observe identical durable progress, approval, receipt and
/// artifact events; client A disconnects mid-stream and resumes via bounded
/// readback + `Last-Event-ID` with zero lost or duplicated durable events.
#[tokio::test]
async fn two_clients_reconnect_without_lost_or_duplicated_durable_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("cuemesh.db");
    let session = "session-reconnect";
    let state = fixture_state(&db, session).await;
    let app = router(state.clone());
    let headers = HeaderMap::new();

    let mut sdk_cursor = ReplayCursor::new(-1);
    let mut ui_cursor = ReplayCursor::new(-1);
    let mut sdk_received: Vec<(i64, String, serde_json::Value)> = Vec::new();
    let mut ui_received: Vec<(i64, String, serde_json::Value)> = Vec::new();

    // Both clients start with an authoritative live tail.
    let (_, retry_ms, mut sdk_tail, mut sdk_parser, sdk_initial) =
        open_sse_tail(&app, &headers, session, -1)
            .await
            .expect("sdk tail");
    let (_, ui_retry, mut ui_tail, mut ui_parser, ui_initial) =
        open_sse_tail(&app, &headers, session, -1)
            .await
            .expect("ui tail");
    assert!(retry_ms >= 1000 && ui_retry >= 1000);
    assert_eq!(sdk_initial.len(), 1);
    assert_eq!(sdk_initial[0].event.as_deref(), Some("live.config"));
    assert_eq!(
        sdk_initial[0].data.as_deref(),
        Some("{\"keepalive_ms\":15000}")
    );

    let (progress, approval, receipt, artifact) = (
        json!({"kind":"progress","percent":40}),
        json!({"kind":"approval","decision":"required"}),
        json!({"kind":"receipt","outcome":"completed"}),
        json!({"kind":"artifact","name":"report"}),
    );
    append(&state, session, "prompt.delta", progress.clone()).await;
    append(
        &state,
        session,
        "prompt.approval.requested",
        approval.clone(),
    )
    .await;

    for (frames, cursor, received) in [
        (&sdk_initial, &mut sdk_cursor, &mut sdk_received),
        (&ui_initial, &mut ui_cursor, &mut ui_received),
    ] {
        for frame in frames {
            if let Some(seq) = cursor.apply_frame(frame) {
                received.push((seq, String::new(), serde_json::Value::Null));
            }
        }
    }
    let sdk_chunk = collect_durable(&mut sdk_tail, &mut sdk_parser, 2).await;
    let ui_chunk = collect_durable(&mut ui_tail, &mut ui_parser, 2).await;
    assert_eq!(sdk_chunk.len(), 2);
    assert_eq!(ui_chunk.len(), 2);
    for (events, cursor, received) in [
        (&sdk_chunk, &mut sdk_cursor, &mut sdk_received),
        (&ui_chunk, &mut ui_cursor, &mut ui_received),
    ] {
        apply_live_frames(events, cursor, received);
    }
    let first_two = vec![
        (0, "prompt.delta".to_string(), progress.clone()),
        (1, "prompt.approval.requested".to_string(), approval.clone()),
    ];
    assert_eq!(sdk_received, first_two);
    assert_eq!(ui_received, first_two);

    // Client A (headless Rust SDK) stops/disconnects; client B stays connected.
    drop(sdk_tail);

    // Durable events produced while A is offline, including approval resolution
    // and an artifact update after the final receipt.
    append(
        &state,
        session,
        "prompt.approval.resolved",
        json!({"decision":"approved"}),
    )
    .await;
    append(&state, session, "run.receipt", receipt.clone()).await;
    append(&state, session, "artifact.updated", artifact.clone()).await;

    // UI client receives the offline window live, in order, exactly once.
    let ui_live = collect_durable(&mut ui_tail, &mut ui_parser, 3).await;
    assert_eq!(
        ui_live
            .iter()
            .map(|(seq, _, _, _)| *seq)
            .collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    apply_live_frames(&ui_live, &mut ui_cursor, &mut ui_received);

    // Headless client reconnects via bounded readback + Last-Event-ID.
    let (replayed, resumed, mut sdk_tail, mut sdk_parser, sdk_initial, _) =
        resume_from_cursor(&app, &headers, session, sdk_cursor.value(), 16)
            .await
            .expect("sdk resume");
    assert_eq!(sdk_initial.len(), 1);
    assert_eq!(sdk_initial[0].event.as_deref(), Some("live.config"));
    assert_eq!(resumed, 4);
    assert_eq!(
        replayed.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert_eq!(replayed[0].data, json!({"decision":"approved"}));
    assert_eq!(replayed[1].data, receipt);
    assert_eq!(replayed[2].data, artifact);
    for event in &replayed {
        let replay_frame = SseFrame {
            id: Some(event.seq.to_string()),
            event: Some(event.event_type.clone()),
            data: Some(event.data.to_string()),
            retry_ms: None,
        };
        if let Some(seq) = sdk_cursor.apply_frame(&replay_frame) {
            sdk_received.push((seq, event.event_type.clone(), event.data.clone()));
        }
        // Replay of the same durable event must be idempotent in consumer state.
        assert_eq!(sdk_cursor.apply_frame(&replay_frame), None);
    }

    // A post-reconnect live event is observed by both clients exactly once.
    let completed = json!({"kind":"completed"});
    append(&state, session, "prompt.completed", completed.clone()).await;
    let sdk_live = collect_durable(&mut sdk_tail, &mut sdk_parser, 1).await;
    let ui_final = collect_durable(&mut ui_tail, &mut ui_parser, 1).await;
    assert_eq!(sdk_live.len(), 1);
    assert_eq!(ui_final.len(), 1);
    for (events, cursor, received) in [
        (&sdk_live, &mut sdk_cursor, &mut sdk_received),
        (&ui_final, &mut ui_cursor, &mut ui_received),
    ] {
        apply_live_frames(events, cursor, received);
    }

    let expected = vec![
        (0, "prompt.delta".to_string(), progress),
        (1, "prompt.approval.requested".to_string(), approval),
        (
            2,
            "prompt.approval.resolved".to_string(),
            json!({"decision":"approved"}),
        ),
        (3, "run.receipt".to_string(), receipt),
        (4, "artifact.updated".to_string(), artifact),
        (5, "prompt.completed".to_string(), completed),
    ];
    assert_eq!(sdk_received, expected);
    assert_eq!(ui_received, expected);
    assert_eq!(sdk_cursor.value(), 5);
    assert_eq!(ui_cursor.value(), 5);

    // Drop the server state to simulate process restart with the same database,
    // then confirm both clients recover from their durable cursors.
    drop(app);
    drop(state);
    let restarted = fixture_state(&db, session).await;
    let restarted_app = router(restarted.clone());
    append(
        &restarted,
        session,
        "run.receipt",
        json!({"restarted":true}),
    )
    .await;
    let (replayed, resumed, _, _, _, _) =
        resume_from_cursor(&restarted_app, &headers, session, sdk_cursor.value(), 16)
            .await
            .expect("sdk restart resume");
    assert_eq!(resumed, 6);
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].seq, 6);
    let ui_page = readback_page(&restarted_app, &headers, session, ui_cursor.value(), 16)
        .await
        .expect("ui restart readback");
    assert_eq!(ui_page.events.len(), 1);
    assert_eq!(ui_page.events[0].seq, 6);
}

/// Cursor gaps and bounded replay overflow demand explicit authoritative
/// snapshot recovery instead of silently skipping or duplicating events.
#[tokio::test]
async fn cursor_gap_and_replay_bound_require_snapshot_recovery() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("cuemesh.db");
    let state = fixture_state(&db, "session-gap").await;
    let app = router(state.clone());
    let headers = HeaderMap::new();

    append(&state, "session-gap", "prompt.delta", json!({"n":0})).await;
    // Simulate a pruned/expired ledger prefix: durable seq 1 is no longer retained.
    {
        let raw = rusqlite::Connection::open(&db).expect("open raw sqlite");
        raw.execute(
            "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
             VALUES ('evt-session-gap-2', 'session-gap', 2, 'prompt.delta', '{\"n\":2}', ?1)",
            [now()],
        )
        .expect("insert gap event");
    }

    let gap_page = readback_page(&app, &headers, "session-gap", -1, 16)
        .await
        .expect("gap readback");
    assert_eq!(
        reconcile_readback(-1, &gap_page),
        RecoveryOutcome::SnapshotRequired {
            gap_after: 0,
            next_after: 2,
        }
    );
    assert!(matches!(
        resume_from_cursor(&app, &headers, "session-gap", -1, 16).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: 0,
            next_after: 2
        })
    ));

    // A contiguous ledger whose backlog exceeds max_replay is also a snapshot signal.
    append(&state, "session-gap", "prompt.delta", json!({"n":3})).await;
    assert!(matches!(
        resume_from_cursor(&app, &headers, "session-gap", 1, 1).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: 1,
            next_after: 3
        })
    ));

    // An unbounded replay limit must not overflow when computing the readback window.
    let (replayed, resumed, _, _, _, _) =
        resume_from_cursor(&app, &headers, "session-gap", 1, usize::MAX)
            .await
            .expect("unbounded replay limit");
    assert_eq!(
        replayed.iter().map(|event| event.seq).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(resumed, 3);

    // A gap beyond the first 128-event page must also be detected before SSE opens.
    let dir_paged = tempfile::tempdir().expect("tempdir");
    let db_paged = dir_paged.path().join("cuemesh.db");
    let paged_state = fixture_state(&db_paged, "session-paged").await;
    let paged_app = router(paged_state.clone());
    {
        let mut raw = rusqlite::Connection::open(&db_paged).expect("open raw sqlite");
        let tx = raw.transaction().expect("transaction");
        for seq in 0..128 {
            tx.execute(
                "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
                 VALUES (?1, 'session-paged', ?2, 'prompt.delta', '{}', ?3)",
                rusqlite::params![format!("evt-paged-{seq}"), seq, now()],
            )
            .expect("insert contiguous event");
        }
        tx.execute(
            "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
             VALUES ('evt-paged-129', 'session-paged', 129, 'prompt.delta', '{}', ?1)",
            [now()],
        )
        .expect("insert gap event");
        tx.commit().expect("commit");
    }
    assert!(matches!(
        resume_from_cursor(&paged_app, &headers, "session-paged", -1, 256).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: 127,
            next_after: 129
        })
    ));
    drop(paged_app);
    drop(paged_state);

    // A gap on the second page must be detected with max_replay below the gap.
    let dir_second = tempfile::tempdir().expect("tempdir");
    let db_second = dir_second.path().join("cuemesh.db");
    let second_state = fixture_state(&db_second, "session-second-page").await;
    let second_app = router(second_state.clone());
    {
        let mut raw = rusqlite::Connection::open(&db_second).expect("open raw sqlite");
        let tx = raw.transaction().expect("transaction");
        for seq in 0..128 {
            tx.execute(
                "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
                 VALUES (?1, 'session-second-page', ?2, 'prompt.delta', '{}', ?3)",
                rusqlite::params![format!("evt-second-{seq}"), seq, now()],
            )
            .expect("insert contiguous event");
        }
        tx.execute(
            "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
             VALUES ('evt-second-129', 'session-second-page', 129, 'prompt.delta', '{}', ?1)",
            [now()],
        )
        .expect("insert gap event");
        tx.commit().expect("commit");
    }
    assert!(matches!(
        resume_from_cursor(&second_app, &headers, "session-second-page", -1, 200).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: 127,
            next_after: 129
        })
    ));
    drop(second_app);
    drop(second_state);

    // A contiguous backlog of 129 events exceeds max_replay=128 even across pages.
    let dir_backlog = tempfile::tempdir().expect("tempdir");
    let db_backlog = dir_backlog.path().join("cuemesh.db");
    let backlog_state = fixture_state(&db_backlog, "session-backlog").await;
    let backlog_app = router(backlog_state.clone());
    {
        let mut raw = rusqlite::Connection::open(&db_backlog).expect("open raw sqlite");
        let tx = raw.transaction().expect("transaction");
        for seq in 0..129 {
            tx.execute(
                "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
                 VALUES (?1, 'session-backlog', ?2, 'prompt.delta', '{}', ?3)",
                rusqlite::params![format!("evt-backlog-{seq}"), seq, now()],
            )
            .expect("insert backlog event");
        }
        tx.commit().expect("commit");
    }
    assert!(matches!(
        resume_from_cursor(&backlog_app, &headers, "session-backlog", -1, 128).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: -1,
            next_after: 128
        })
    ));
    let (replayed, resumed, mut tail, _, _, _) =
        resume_from_cursor(&backlog_app, &headers, "session-backlog", -1, 129)
            .await
            .expect("paged resume");
    assert_eq!(replayed.len(), 129);
    assert_eq!(resumed, 128);
    assert_eq!(replayed.last().map(|event| event.seq), Some(128));
    tail.next().await;
}

/// Existing owner token authorization and account isolation still apply to
/// both the readback and SSE endpoints used by the SDK slice.
#[tokio::test]
async fn sdk_replay_and_sse_respect_existing_authorization_and_account_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Provision a real isolated account before AppState loads the registry, so
    // the router's own registry authenticates it and opens its isolated scope.
    let accounts_dir = dir.path().join("accounts");
    let (_, foreign_token) = cuemesh_server::accounts::AccountRegistry::new(
        Some(accounts_dir.clone()),
        uuid::Uuid::new_v4(),
    )
    .create_account("foreign", None, Default::default(), false)
    .expect("provision isolated account");
    let state = fixture_state_with_token(
        &dir.path().join("cuemesh.db"),
        "session-auth",
        Some("owner-token".into()),
    )
    .await
    .with_accounts_directory(accounts_dir);
    let app = router(state.clone());
    append(
        &state,
        "session-auth",
        "prompt.delta",
        json!({"secret":"owner-only"}),
    )
    .await;

    let unauthorized = HeaderMap::new();
    let owner = bearer("owner-token");
    let foreign_account = bearer(&foreign_token);
    let invalid_account = bearer("cm_acct_unprovisioned");

    // A valid account token authenticates, but its isolated store has no owner session.
    let me = app
        .clone()
        .oneshot(
            axum::http::Request::get("/api/v1/accounts/me")
                .header(
                    axum::http::header::AUTHORIZATION,
                    format!("Bearer {foreign_token}"),
                )
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .expect("accounts/me request");
    assert_eq!(me.status(), StatusCode::OK);
    let mut owner_headers = owner.clone();
    owner_headers.insert(
        HeaderName::from_static("last-event-id"),
        HeaderValue::from_static("10"),
    );
    // An inherited Last-Event-ID must not override an explicit cursor of -1.
    let (_, _, mut beginning, mut beginning_parser, _) =
        open_sse_tail(&app, &owner_headers, "session-auth", -1)
            .await
            .expect("SSE from beginning despite inherited header");
    let beginning_frames = collect_durable(&mut beginning, &mut beginning_parser, 1).await;
    assert_eq!(beginning_frames[0].0, 0);
    drop(beginning);

    assert!(matches!(
        readback_page(&app, &unauthorized, "session-auth", -1, 16).await,
        Err(RealtimeError::Transport(msg)) if msg.contains("401")
    ));
    assert!(matches!(
        open_sse_tail(&app, &unauthorized, "session-auth", -1).await,
        Err(RealtimeError::Transport(msg)) if msg.contains("401")
    ));
    for headers in [&foreign_account, &invalid_account] {
        assert!(matches!(
            readback_page(&app, headers, "session-auth", -1, 16).await,
            Err(RealtimeError::Transport(msg)) if msg.contains("404") || msg.contains("401") || msg.contains("403")
        ));
        assert!(matches!(
            open_sse_tail(&app, headers, "session-auth", -1).await,
            Err(RealtimeError::Transport(msg)) if msg.contains("404") || msg.contains("401") || msg.contains("403")
        ));
    }

    let page = readback_page(&app, &owner, "session-auth", -1, 16)
        .await
        .expect("owner readback");
    assert_eq!(page.events.len(), 1);
    let (status, _, tail, _, frames) = open_sse_tail(&app, &owner, "session-auth", 0)
        .await
        .expect("owner SSE");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(frames.len(), 1);
    drop(tail);
}

/// Duplicate SSE frame delivery (transport retries) is idempotent in cursor state.
#[test]
fn parse_sse_frames_and_cursor_dedupe_duplicates_and_control_frames() {
    let raw = b": keep-alive\n\nevent: live.config\nretry: 2000\ndata: {\"keepalive_ms\":30000}\n\nid: 0\nevent: prompt.delta\ndata: {\"n\":0}\n\nid: 0\nevent: prompt.delta\ndata: {\"n\":0}\n\nid: 1\nevent: run.receipt\ndata: {\"ok\":true}\n\n";
    let frames = parse_sse_frames(raw);
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[0].retry_ms, Some(2000));
    let mut cursor = ReplayCursor::new(-1);
    let accepted: Vec<i64> = frames
        .iter()
        .filter_map(|frame| cursor.apply_frame(frame))
        .collect();
    assert_eq!(accepted, vec![0, 1]);
    assert_eq!(cursor.value(), 1);
}

/// Incomplete trailing frames are not emitted, and incremental chunks retain
/// partial bytes until the terminating blank line arrives.
#[test]
fn sse_parser_ignores_incomplete_frames_and_reassembles_incremental_chunks() {
    assert!(parse_sse_frames(b"id: 12\ndata: {\"n\":").is_empty());

    let mut parser = SseFrameParser::new();
    assert!(parser.push(b"id: 12\ndata: {\"n\":").is_empty());
    let frames = parser.push(b"12}\n\n");
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].id.as_deref(), Some("12"));
    assert_eq!(frames[0].data.as_deref(), Some("{\"n\":12}"));
    let mut cursor = ReplayCursor::new(11);
    assert_eq!(cursor.apply_frame(&frames[0]), Some(12));
    assert_eq!(cursor.value(), 12);
}

/// Splitting a multibyte UTF-8 character across body chunks must preserve the
/// original payload rather than replacing it with lossy decoding markers.
#[test]
fn sse_parser_reassembles_split_multibyte_utf8_characters() {
    let raw = b"id: 12\ndata: {\"text\":\"\xc3\xa9\"}\n\n";
    assert_eq!(parse_sse_frames(raw).len(), 1);
    let split_at = raw
        .iter()
        .position(|b| *b == 0xc3)
        .expect("multibyte start")
        + 1;
    let mut parser = SseFrameParser::new();
    assert!(parser.push(&raw[..split_at]).is_empty());
    let frames = parser.push(&raw[split_at..]);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].id.as_deref(), Some("12"));
    assert_eq!(frames[0].data.as_deref(), Some("{\"text\":\"é\"}"));
    assert_eq!(parse_sse_frames(raw), frames);
    assert_eq!(parser.completed_comments(), 0);
}

/// Keep-alive comment text (`: keep-alive`) is a completed comment chunk;
/// partial field bytes stay buffered for the next chunk.
#[test]
fn sse_parser_detects_completed_keep_alive_comments() {
    let mut parser = SseFrameParser::new();
    assert!(parser.push(b": keep-alive\n\n").is_empty());
    assert_eq!(parser.completed_comments(), 1);

    assert!(parser.push(b"id: 0\ndata: {\"n\":").is_empty());
    assert_eq!(parser.completed_comments(), 0);
    let frames = parser.push(b"0}\n\n");
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data.as_deref(), Some("{\"n\":0}"));
}

/// A readback page whose `next_after` jumps forward (empty or truncated page)
/// must demand a snapshot rather than silently skipping durable events.
#[test]
fn reconcile_readback_rejects_forward_next_after_jump() {
    let empty_page = ReadbackPage {
        session_id: "session-forward".into(),
        events: vec![],
        next_after: 3,
    };
    assert_eq!(
        reconcile_readback(-1, &empty_page),
        RecoveryOutcome::SnapshotRequired {
            gap_after: -1,
            next_after: 3,
        }
    );

    let truncated_page = ReadbackPage {
        session_id: "session-forward".into(),
        events: vec![cuemesh_sdk::realtime::EventRecord {
            seq: 0,
            event_type: "prompt.delta".into(),
            data: json!({"n":0}),
        }],
        next_after: 2,
    };
    assert_eq!(
        reconcile_readback(-1, &truncated_page),
        RecoveryOutcome::SnapshotRequired {
            gap_after: 0,
            next_after: 2,
        }
    );

    let contiguous_page = ReadbackPage {
        session_id: "session-forward".into(),
        events: vec![cuemesh_sdk::realtime::EventRecord {
            seq: 0,
            event_type: "prompt.delta".into(),
            data: json!({"n":0}),
        }],
        next_after: 0,
    };
    assert_eq!(
        reconcile_readback(-1, &contiguous_page),
        RecoveryOutcome::Contiguous { cursor: 0 }
    );
}

/// `resume_from_cursor` must not open an SSE tail at a jumped `next_after`,
/// otherwise the events between the consumer cursor and that position are lost.
#[tokio::test]
async fn resume_from_cursor_rejects_forward_readback_jump_before_opening_sse() {
    let app = axum::Router::new()
        .route(
            "/api/v1/sessions/{id}/events.json",
            axum::routing::get(|| async {
                axum::Json(json!({
                    "session_id": "session-forward",
                    "events": [],
                    "next_after": 5
                }))
            }),
        )
        .route(
            "/api/v1/sessions/{id}/events",
            axum::routing::get(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
        );
    assert!(matches!(
        resume_from_cursor(&app, &HeaderMap::new(), "session-forward", -1, 16).await,
        Err(RealtimeError::SnapshotRequired {
            gap_after: -1,
            next_after: 5
        })
    ));
}

/// Control frames without a `data:` line carry `None`, making the
/// `is_transport_frame` data-less branch reachable in both parsers.
#[test]
fn sse_control_frames_without_data_are_transport_frames() {
    let raw = b": keep-alive\n\nevent: live.config\nretry: 2000\n\n";
    let frames = parse_sse_frames(raw);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("live.config"));
    assert_eq!(frames[0].retry_ms, Some(2000));
    assert_eq!(frames[0].data, None);
    assert!(frames.iter().all(is_transport_frame));

    let mut parser = SseFrameParser::new();
    let mut streamed = Vec::new();
    for chunk in raw.chunks(7) {
        streamed.extend(parser.push(chunk));
    }
    assert_eq!(streamed, frames);
    assert!(streamed.iter().all(is_transport_frame));

    let mut cursor = ReplayCursor::new(-1);
    assert_eq!(cursor.apply_frame(&frames[0]), None);
    assert_eq!(cursor.value(), -1);
}

/// Monotonic cursor state rejects duplicates and out-of-order frames without
/// retaining per-sequence history.
#[test]
fn replay_cursor_dedupes_without_bounded_growth() {
    let mut cursor = ReplayCursor::new(-1);
    for seq in 0..10_000 {
        let frame = SseFrame {
            id: Some(seq.to_string()),
            event: Some("prompt.delta".into()),
            data: Some("{}".into()),
            retry_ms: None,
        };
        assert_eq!(cursor.apply_frame(&frame), Some(seq));
        assert_eq!(cursor.apply_frame(&frame), None);
    }
    let stale = SseFrame {
        id: Some("500".into()),
        event: Some("prompt.delta".into()),
        data: Some("{}".into()),
        retry_ms: None,
    };
    assert_eq!(cursor.apply_frame(&stale), None);
    assert_eq!(cursor.value(), 9_999);
}

/// Parser state must survive across body chunks so an event split mid-frame
/// cannot cause the cursor to skip a durable sequence number.
#[tokio::test]
async fn sse_tail_retains_parser_state_across_body_chunks() {
    let app = axum::Router::new().route(
        "/events",
        axum::routing::get(|| async {
            let chunks: Vec<&[u8]> = vec![
                b"event: live.config\nretry: 2000\ndata: {\"keepalive_ms\":30000}\n\nid: 0\ndata: {}\n\nid: 1\ndata: {\"n\":",
                b"1}\n\nid: 2\ndata: {}\n\n",
            ];
            let stream = futures_util::stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(chunk))),
            );
            axum::body::Body::from_stream(stream)
        }),
    );
    let response = app
        .oneshot(
            axum::http::Request::get("/events")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .expect("SSE response");
    let mut stream = response.into_body().into_data_stream();
    let mut parser = SseFrameParser::new();
    let mut cursor = ReplayCursor::new(-1);
    let mut seen = Vec::new();
    for _ in 0..2 {
        let frames = next_sse_chunk_with_parser(&mut stream, &mut parser, Duration::from_secs(1))
            .await
            .expect("SSE chunk");
        seen.extend(frames.iter().filter_map(|frame| cursor.apply_frame(frame)));
    }
    assert_eq!(seen, vec![0, 1, 2]);
    assert_eq!(cursor.value(), 2);
}

/// Stream closure is surfaced as a transport error instead of an empty frame
/// list indistinguishable from a live keep-alive chunk.
#[tokio::test]
async fn closed_sse_stream_is_reported_as_transport_error() {
    let app = axum::Router::new().route(
        "/events",
        axum::routing::get(|| async {
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = tx.send(());
            });
            let stream = futures_util::stream::once(async move {
                let _ = rx.await;
                Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(
                    b": keep-alive\n\n",
                ))
            });
            axum::body::Body::from_stream(stream)
        }),
    );
    let response = app
        .oneshot(
            axum::http::Request::get("/events")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .expect("keep-alive response");
    let mut stream = response.into_body().into_data_stream();
    let frames = next_sse_chunk(&mut stream, Duration::from_secs(1))
        .await
        .expect("keep-alive comment chunk");
    assert!(frames.is_empty());
    assert!(matches!(
        next_sse_chunk(&mut stream, Duration::from_secs(1)).await,
        Err(RealtimeError::Transport(msg)) if msg.contains("closed")
    ));
}

/// The real embedded SDK server participates in the same SSE contract, with
/// its existing owner token and no extra configuration.
#[tokio::test]
async fn embedded_sdk_server_serves_readback_and_sse_over_owner_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let embedded = CuemeshEmbedded::attach_or_start(EmbeddedConfig {
        home: Some(dir.path().to_path_buf()),
        prefer_warm_daemon: Some(false),
        ..Default::default()
    })
    .await
    .expect("start embedded cuemesh");

    // Seed one session in the embedded server's own SQLite lineage.
    let store = Arc::new(
        SqliteStore::open(&dir.path().join("data").join("cuemesh.db"))
            .expect("open embedded sqlite"),
    );
    store.migrate().await.expect("migrate");
    store
        .upsert_session(&SessionRecord {
            id: "embedded-session".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .expect("upsert session");
    store
        .append_event(&EventRecord {
            id: "evt-embedded-0".into(),
            session_id: "embedded-session".into(),
            seq: 0,
            event_type: "prompt.delta".into(),
            data: json!({"delta":"hello"}),
            created_at: now(),
        })
        .await
        .expect("append event");
    drop(store);

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = client
        .get(format!(
            "{}/api/v1/sessions/embedded-session/events.json?after=-1",
            embedded.url()
        ))
        .bearer_auth(embedded.token())
        .send()
        .await
        .expect("GET events.json");
    assert!(
        resp.status().is_success(),
        "readback returned {}",
        resp.status()
    );
    let page: serde_json::Value = resp.json().await.expect("readback JSON");
    assert_eq!(page["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(page["next_after"], 0);

    let sse = client
        .get(format!(
            "{}/api/v1/sessions/embedded-session/events",
            embedded.url()
        ))
        .bearer_auth(embedded.token())
        .header("last-event-id", "0")
        .send()
        .await
        .expect("GET events SSE");
    assert!(sse.status().is_success(), "SSE returned {}", sse.status());

    embedded.shutdown().await;
}
