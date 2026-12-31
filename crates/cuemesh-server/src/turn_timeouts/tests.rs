use super::*;
use crate::conversations::execute_task;
use crate::{acp_session_key, new_session, router, AppState};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use tower::ServiceExt;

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
    assert_eq!(
        default.absolute,
        Duration::from_millis(DEFAULT_TURN_LIMIT_MS)
    );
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
    assert!(
        !watchdog.is_finished(),
        "watchdog fired before the approval"
    );
    let approval = activity.begin_waiting();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !watchdog.is_finished(),
        "approval TTL must not race the turn"
    );

    // Resolve the approval; the turn gets a full fresh idle slice, then fails idle.
    drop(approval);
    let fired = tokio::time::timeout(Duration::from_millis(200), watchdog)
        .await
        .expect("idle limit must fire after resume")
        .unwrap();
    assert_eq!(fired.reason, TimeoutReason::Idle);
}

#[tokio::test(start_paused = true)]
async fn resolved_approval_does_not_spend_active_time_between_watchdog_polls() {
    let activity = TurnActivity::new();
    let watchdog = turn_watchdog(activity.clone(), limits(1_000, 1_500, 1_000));
    tokio::pin!(watchdog);
    assert!(futures_util::poll!(&mut watchdog).is_pending());
    tokio::time::advance(Duration::from_millis(600)).await;

    // Both edges of a wait can be delivered as one notification.
    let approval = activity.begin_waiting();
    tokio::time::advance(Duration::from_secs(2)).await;
    drop(approval);
    assert!(
        futures_util::poll!(&mut watchdog).is_pending(),
        "time spent on the approval must not expire the turn"
    );

    // The pre-approval work still counts toward the absolute limit.
    tokio::time::advance(Duration::from_millis(899)).await;
    assert!(futures_util::poll!(&mut watchdog).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let std::task::Poll::Ready(fired) = futures_util::poll!(&mut watchdog) else {
        panic!("the original active time budget must be enforced");
    };
    assert_eq!(fired.reason, TimeoutReason::Absolute);
}

#[tokio::test(start_paused = true)]
async fn overlapping_waits_resume_only_after_the_last_decision() {
    let activity = TurnActivity::new();
    let watchdog = turn_watchdog(activity.clone(), limits(100, 500, 200));
    tokio::pin!(watchdog);
    assert!(futures_util::poll!(&mut watchdog).is_pending());
    let first = activity.begin_waiting();
    let second = activity.begin_waiting();
    drop(first);
    assert!(activity.is_waiting());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(futures_util::poll!(&mut watchdog).is_pending());
    drop(second);
    assert!(!activity.is_waiting());
    assert!(futures_util::poll!(&mut watchdog).is_pending());
    let timeout = watchdog.await;
    assert_eq!(timeout.reason, TimeoutReason::Idle);
    assert_eq!(timeout.limit, Duration::from_millis(100));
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
        receipts: None,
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

#[test]
fn http_acp_prompt_timeout_preserves_300s_default_and_claude_override() {
    assert_eq!(
        http_acp_prompt_timeout(|_| None),
        Duration::from_millis(DEFAULT_HTTP_ACP_PROMPT_LIMIT_MS)
    );
    assert_eq!(
        http_acp_prompt_timeout(|name| {
            (name == "CUEMESH_CLAUDE_TIMEOUT_MS").then(|| "45000".to_string())
        }),
        Duration::from_millis(45_000)
    );
    assert_eq!(
        http_acp_prompt_timeout(|name| {
            (name == "CUEMESH_CLAUDE_TIMEOUT_MS").then(|| "0".to_string())
        }),
        Duration::from_millis(DEFAULT_HTTP_ACP_PROMPT_LIMIT_MS)
    );
}

#[tokio::test]
async fn dropping_waiting_guard_on_cancellation_restores_watchdog_progress() {
    let activity = TurnActivity::new();
    {
        let cancelled = async {
            let _guard = activity.begin_waiting();
            assert!(activity.is_waiting());
            std::future::pending::<()>().await;
        };
        assert!(tokio::time::timeout(Duration::from_millis(20), cancelled)
            .await
            .is_err());
    }
    assert!(
        !activity.is_waiting(),
        "dropping cancelled approval wait must clear waiting state"
    );
    let fired = tokio::time::timeout(
        Duration::from_millis(200),
        turn_watchdog(activity, limits(50, 200, 100)),
    )
    .await
    .expect("watchdog must fire once waiting guard dropped");
    assert_eq!(fired.reason, TimeoutReason::Idle);
}

const TIMEOUT_PEER_JS: &str = r#"
const fs = require('node:fs');
const { createInterface } = require('node:readline');

const logFile = process.env.PEER_INBOX_LOG;
const pidFile = process.env.PEER_PID_FILE;
if (pidFile) {
  fs.writeFileSync(pidFile, String(process.pid));
}

const send = (value) => process.stdout.write(JSON.stringify(value) + '\n');
let claudeStarted = false;
let timers = [];
const clearTimers = () => {
  for (const t of timers) clearTimeout(t);
  timers = [];
};

const rl = createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  if (logFile) {
    fs.appendFileSync(logFile, line + '\n');
  }
  const msg = JSON.parse(line);

  // Claude CLI stream-json dialect
  if (msg.type === 'user') {
    const blocks = Array.isArray(msg.message?.content) ? msg.message.content : [];
    const text = String(blocks[blocks.length - 1]?.text ?? '');
    if (!claudeStarted) {
      claudeStarted = true;
      if (text.includes('scenario:claude-stream')) {
        const parts = ['alpha-', 'beta-', 'gamma-', 'delta-', 'omega'];
        parts.forEach((part, idx) => {
          timers.push(setTimeout(() => {
            send({
              type: 'stream_event',
              event: { type: 'content_block_delta', delta: { type: 'text_delta', text: part } }
            });
            if (idx === parts.length - 1) {
              send({ type: 'result', is_error: false, result: '' });
            }
          }, (idx + 1) * 700));
        });
        return;
      }
      if (text.includes('scenario:claude-tool-ok')) {
        send({
          type: 'stream_event',
          event: { type: 'content_block_start', content_block: { type: 'tool_use', id: 'tool_1', name: 'Read' } }
        });
        timers.push(setTimeout(() => {
          send({
            type: 'user',
            message: { content: [{ type: 'tool_result', tool_use_id: 'tool_1', content: 'ok' }] }
          });
          send({
            type: 'stream_event',
            event: { type: 'content_block_delta', delta: { type: 'text_delta', text: 'tool-finished' } }
          });
          send({ type: 'result', is_error: false, result: 'tool-finished' });
        }, 3600));
        return;
      }
      if (text.includes('scenario:claude-silent')) {
        return;
      }
      if (text.includes('scenario:claude-cmd-timeout')) {
        send({
          type: 'stream_event',
          event: { type: 'content_block_start', content_block: { type: 'tool_use', id: 'cmd_claude_to', name: 'Bash' } }
        });
        return;
      }
      if (text.includes('scenario:claude-tool-steer-silent')) {
        send({
          type: 'stream_event',
          event: { type: 'content_block_delta', delta: { type: 'text_delta', text: 'pre-tool' } }
        });
        send({
          type: 'stream_event',
          event: { type: 'content_block_start', content_block: { type: 'tool_use', id: 'tool_s', name: 'Read' } }
        });
        timers.push(setTimeout(() => {
          send({
            type: 'user',
            message: { content: [{ type: 'tool_result', tool_use_id: 'tool_s', content: 'done' }] }
          });
        }, 30));
        return;
      }
    }
    // Follow-up steered user input (`priority: "next"`): stay silent to trigger idle timeout while `awaiting` is set.
    return;
  }

  // ACP JSON-RPC dialect
  const { id, method, params } = msg;
  if (method === 'initialize') {
    if (params?.hang === true) return;
    return send({ jsonrpc: '2.0', id, result: { protocolVersion: 1, agentCapabilities: {} } });
  }
  if (method === 'session/new') {
    if (params?.hang === true) return;
    return send({ jsonrpc: '2.0', id, result: { sessionId: 'acp-sess-1' } });
  }
  if (method === 'session/set_config_option') {
    if (params?.value === 'hang') return;
    return send({ jsonrpc: '2.0', id, result: {} });
  }
  if (method === 'session/cancel') {
    clearTimers();
    return;
  }
  if (method === 'session/prompt') {
    const sid = params.sessionId;
    const blocks = Array.isArray(params.prompt) ? params.prompt : [];
    const lastText = String(blocks[blocks.length - 1]?.text ?? '');
    const text = lastText.split('\n').pop() ?? lastText;
    const update = (u, targetSid = sid) =>
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: targetSid, update: u } });

    if (text.includes('scenario:acp-stream')) {
      const parts = ['one-', 'two-', 'three-', 'four-', 'five'];
      parts.forEach((part, idx) => {
        timers.push(setTimeout(() => {
          update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: part } });
          if (idx === parts.length - 1) {
            send({ jsonrpc: '2.0', id, result: { stopReason: 'end_turn' } });
          }
        }, (idx + 1) * 320));
      });
      return;
    }
    if (text.includes('scenario:acp-foreign-only-silent')) {
      for (let i = 1; i <= 8; i++) {
        timers.push(setTimeout(() => {
          update(
            { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'noise' } },
            'foreign-session'
          );
        }, i * 220));
      }
      return;
    }
    if (text.includes('scenario:acp-output-silent')) {
      update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'partial-reply' } });
      return;
    }
    if (text.includes('scenario:acp-cmd-timeout')) {
      update({ sessionUpdate: 'tool_call', toolCallId: 'cmd_acp_to', kind: 'execute', title: 'sleep 99', status: 'in_progress' });
      return;
    }
    if (text.includes('scenario:acp-wedged-stdin')) {
      rl.close();
      process.stdin.pause();
      timers.push(setTimeout(() => {}, 60000));
      const pad = 'w'.repeat(65536);
      for (let i = 0; i < 20; i++) {
        send({ jsonrpc: '2.0', id: `${i}-${pad}`, method: 'vendor/ping' });
      }
      return;
    }
    if (text.includes('scenario:acp-tool-ok')) {
      update({ sessionUpdate: 'tool_call', toolCallId: 'call_1', status: 'in_progress' });
      timers.push(setTimeout(() => {
        update({ sessionUpdate: 'tool_call_update', toolCallId: 'call_1', status: 'completed' });
        update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'acp-tool-done' } });
        send({ jsonrpc: '2.0', id, result: { stopReason: 'end_turn' } });
      }, 1800));
      return;
    }
    if (text.includes('scenario:acp-approval')) {
      globalThis.__promptId = id;
      globalThis.__promptSid = sid;
      timers.push(setTimeout(() => {
        send({
          jsonrpc: '2.0',
          id: 'perm-1',
          method: 'session/request_permission',
          params: {
            sessionId: sid,
            title: 'Allow tool execution',
            options: [
              { optionId: 'allow', name: 'Allow once', kind: 'allow_once' },
              { optionId: 'deny', name: 'Deny', kind: 'reject_once' }
            ]
          }
        });
      }, 20));
      return;
    }
    return send({ jsonrpc: '2.0', id, result: { stopReason: 'end_turn' } });
  }

  // Reply to agent->client permission request
  if (id === 'perm-1') {
    const selected = msg.result?.outcome?.optionId ?? 'none';
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: {
        sessionId: globalThis.__promptSid,
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'approved:' + selected } }
      }
    });
    send({ jsonrpc: '2.0', id: globalThis.__promptId, result: { stopReason: 'end_turn' } });
  }
});
"#;

struct StdioFixture {
    state: AppState,
    app: axum::Router,
    inbox_log: std::path::PathBuf,
    pid_file: std::path::PathBuf,
}

impl StdioFixture {
    async fn open(
        dir: &std::path::Path,
        idle_ms: u64,
        tool_idle_ms: u64,
        absolute_ms: u64,
    ) -> Self {
        let peer = dir.join("timeout_peer.cjs");
        std::fs::write(&peer, TIMEOUT_PEER_JS).unwrap();
        let inbox_log = dir.join("inbox.jsonl");
        let pid_file = dir.join("peer.pid");
        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: timeout-test
agents:
  - id: acp
    type: generic
    entrypoints:
      acp:
        automatic: true
        command: ["node", {peer}]
        env:
          PEER_INBOX_LOG: {inbox_log}
          PEER_PID_FILE: {pid_file}
          CUEMESH_CLAUDE_IDLE_TIMEOUT_MS: "{idle_ms}"
          CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS: "{tool_idle_ms}"
          CUEMESH_CLAUDE_TIMEOUT_MS: "{absolute_ms}"
        cwd: '{cwd}'
    capabilities:
      sessions: supported
      acp: supported
  - id: claude
    type: claude
    entrypoints:
      acp:
        command: ["node", {peer}]
        protocol: claude-cli
        env:
          PEER_INBOX_LOG: {inbox_log}
          PEER_PID_FILE: {pid_file}
          CUEMESH_CLAUDE_IDLE_TIMEOUT_MS: "{idle_ms}"
          CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS: "{tool_idle_ms}"
          CUEMESH_CLAUDE_TIMEOUT_MS: "{absolute_ms}"
        cwd: '{cwd}'
    capabilities:
      sessions: supported
      acp: supported
"#,
            peer = json!(peer),
            inbox_log = json!(inbox_log),
            pid_file = json!(pid_file),
            cwd = dir.to_string_lossy().replace('\\', "/"),
        );
        let manifests = dir.join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(manifests.join("team.cuemesh.yaml"), manifest).unwrap();
        let set = ManifestSet::load(&manifests).unwrap();
        let store = Arc::new(SqliteStore::open(&dir.join("timeout.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_personal_directory(dir.join("personal"))
            .with_manifest_directory(manifests)
            .with_runtimes_directory(dir.join("runtimes"));
        Self {
            app: router(state.clone()),
            state,
            inbox_log,
            pid_file,
        }
    }

    async fn request(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(if body.is_null() { "GET" } else { "POST" })
            .uri(format!("/api/v1/{path}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = self.app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let data = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&data).unwrap_or_else(|_| json!(String::from_utf8_lossy(&data))),
        )
    }

    async fn api(&self, path: &str, body: Value) -> Value {
        let mut body = body;
        if path.ends_with("/runs") {
            if let Some(object) = body.as_object_mut() {
                object.entry("context").or_insert_with(
                    || json!({"kind":"other","app":"timeout-test","task_class":"other"}),
                );
            }
        }
        let (status, result) = self.request(path, body).await;
        assert!(status.is_success(), "{path} {status} {result}");
        result
    }

    async fn enqueue_and_claim(&self, agent: &str, prompt: &str) -> TaskRecord {
        let id = self
            .api(
                &format!("personal/{agent}/runs"),
                json!({"content": prompt}),
            )
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let claimed = self
            .state
            .store
            .claim_next_task(&now(), &super::super::timestamp_after_seconds(120), "test")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, id);
        claimed
    }

    fn logged_frames(&self) -> Vec<Value> {
        let Ok(raw) = std::fs::read_to_string(&self.inbox_log) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect()
    }

    fn last_pid(&self) -> Option<u32> {
        std::fs::read_to_string(&self.pid_file)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
    }
}

#[tokio::test]
async fn acp_stdio_active_stream_and_open_tool_complete_without_waiting_for_watchdog() {
    let dir = tempfile::tempdir().unwrap();
    let f = StdioFixture::open(dir.path(), 1_200, 4_500, 20_000).await;

    // 1. Active chunks every 320ms (~1_600ms > 1_200ms idle) complete and return immediately
    //    without waiting out the 20_000ms absolute watchdog.
    let started = std::time::Instant::now();
    let task = f.enqueue_and_claim("acp", "scenario:acp-stream").await;
    let session_id = task.session_id.clone().unwrap();
    execute_task(&f.state, task.clone()).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(15),
        "completed ACP turn must not wait for 20s watchdog; elapsed={elapsed:?}"
    );
    let finished = f.state.store.get_task(&task.id).await.unwrap().unwrap();
    assert_eq!(finished.status, "completed", "{finished:?}");
    let messages = f.state.store.list_messages(&session_id).await.unwrap();
    assert_eq!(messages.last().unwrap().content, "one-two-three-four-five");

    // 2. Open tool call silent for 1_800ms (> 1_200ms idle, < 4_500ms tool_idle) on the
    //    reused ACP session completes cleanly, and does not leak open_tools into a
    //    subsequent silent turn.
    let tool_task = f.enqueue_and_claim("acp", "scenario:acp-tool-ok").await;
    execute_task(&f.state, tool_task.clone()).await;
    let tool_finished = f
        .state
        .store
        .get_task(&tool_task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tool_finished.status, "completed", "{tool_finished:?}");
    let messages = f.state.store.list_messages(&session_id).await.unwrap();
    assert_eq!(messages.last().unwrap().content, "acp-tool-done");

    // 3. Subsequent turn on the same reused process has fresh TurnActivity (open_tools == 0)
    //    and ignores foreign-session updates, timing out near the 1_200ms idle limit rather
    //    than the 4_500ms tool_idle limit.
    let silent_started = std::time::Instant::now();
    let silent_task = f
        .enqueue_and_claim("acp", "scenario:acp-foreign-only-silent")
        .await;
    execute_task(&f.state, silent_task.clone()).await;
    let silent_elapsed = silent_started.elapsed();
    assert!(
        silent_elapsed < Duration::from_millis(3_800),
        "foreign updates or prior tool_call must not extend idle window; elapsed={silent_elapsed:?}"
    );
    let silent_finished = f
        .state
        .store
        .get_task(&silent_task.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        silent_finished.needs_reconciliation(),
        "{silent_finished:?}"
    );
    let events = f.state.store.list_events(&session_id, 0).await.unwrap();
    let timed_out = events
        .iter()
        .find(|ev| ev.event_type == "prompt.timed_out" && ev.data["run_id"] == silent_task.id)
        .expect("ACP idle timeout event must be recorded");
    assert_eq!(timed_out.data["provider"], json!("acp"));
    assert_eq!(timed_out.data["timeout"], json!("idle"));
    assert_eq!(timed_out.data["produced_output"], json!(false));

    let frames = f.logged_frames();
    let cancel = frames
        .iter()
        .find(|frame| frame["method"] == "session/cancel")
        .expect("ACP timeout must send session/cancel notification");
    assert!(
        cancel.get("id").is_none(),
        "session/cancel is a JSON-RPC notification and must not carry id: {cancel}"
    );
    assert_eq!(cancel["params"]["sessionId"], json!("acp-sess-1"));
    let key = acp_session_key("acp", "acp-sess-1", Some(&session_id));
    assert!(
        !f.state.acp_sessions.lock().await.contains_key(&key),
        "timed-out ACP session must be evicted"
    );
}

#[tokio::test]
async fn acp_stdio_timeout_records_produced_output_and_approval_pauses_both_limits() {
    // Part A: partial output before silence records produced_output = true.
    {
        let dir = tempfile::tempdir().unwrap();
        let f = StdioFixture::open(dir.path(), 1_000, 3_000, 10_000).await;
        let task = f
            .enqueue_and_claim("acp", "scenario:acp-output-silent")
            .await;
        let session_id = task.session_id.clone().unwrap();
        execute_task(&f.state, task.clone()).await;
        let events = f.state.store.list_events(&session_id, 0).await.unwrap();
        let timed_out = events
            .iter()
            .find(|ev| ev.event_type == "prompt.timed_out" && ev.data["run_id"] == task.id)
            .expect("ACP timeout event recorded");
        assert_eq!(timed_out.data["timeout"], json!("idle"));
        assert_eq!(timed_out.data["produced_output"], json!(true));
    }

    // Part B: approval wait pauses both idle (900ms) and absolute (1_500ms) limits.
    {
        let dir = tempfile::tempdir().unwrap();
        let f = StdioFixture::open(dir.path(), 900, 900, 1_500).await;
        let task = f.enqueue_and_claim("acp", "scenario:acp-approval").await;
        let run_id = task.id.clone();
        let session_id = task.session_id.clone().unwrap();
        let state = f.state.clone();
        let exec = tokio::spawn(async move { execute_task(&state, task).await });

        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let events = f.state.store.list_events(&session_id, 0).await.unwrap();
                if events.iter().any(|ev| {
                    ev.event_type == "prompt.approval.requested" && ev.data["run_id"] == run_id
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("approval request must arrive");

        // Hold the approval longer than both idle (900ms) and absolute (1_500ms).
        tokio::time::sleep(Duration::from_millis(1_900)).await;
        let approvals = f
            .api(&format!("sessions/{session_id}/approvals"), Value::Null)
            .await;
        let approval_id = approvals["approvals"][0]["approval_id"]
            .as_str()
            .expect("approval remains pending while turn limits are paused");
        f.api(
            &format!("runs/{run_id}/approvals/{approval_id}"),
            json!({"option_id": "allow"}),
        )
        .await;

        tokio::time::timeout(Duration::from_secs(15), exec)
            .await
            .expect("turn must finish after approval")
            .unwrap();
        let finished = f.state.store.get_task(&run_id).await.unwrap().unwrap();
        assert_eq!(finished.status, "completed", "{finished:?}");
        let messages = f.state.store.list_messages(&session_id).await.unwrap();
        assert_eq!(messages.last().unwrap().content, "approved:allow");
        let events = f.state.store.list_events(&session_id, 0).await.unwrap();
        assert!(
            !events.iter().any(|ev| ev.event_type == "prompt.timed_out"),
            "paused approval turn must not record prompt.timed_out"
        );
    }
}

#[tokio::test]
async fn acp_non_prompt_and_direct_http_prompt_timeouts_return_errors_without_panicking() {
    let dir = tempfile::tempdir().unwrap();
    let f = StdioFixture::open(dir.path(), 100, 200, 800).await;

    // 1. Non-prompt request (`initialize` with cancel_target == None) times out cleanly.
    let (status, body) = f
        .request(
            "agents/acp/acp",
            json!({
                "method": "initialize",
                "params": { "protocolVersion": 1, "hang": true },
                "timeout_ms": 80
            }),
        )
        .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");

    // 2. Open a session, then time out a non-prompt `session/set_config_option` (`cancel_target == None`).
    let opened = f
        .api(
            "agents/acp/acp",
            json!({ "method": "session/new", "params": { "mcpServers": [] } }),
        )
        .await;
    let sid = opened["result"]["sessionId"].as_str().unwrap().to_owned();
    let (opt_status, opt_body) = f
        .request(
            "agents/acp/acp",
            json!({
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "mode", "value": "hang" },
                "timeout_ms": 80
            }),
        )
        .await;
    assert_eq!(opt_status, StatusCode::GATEWAY_TIMEOUT, "{opt_body}");
    let key = acp_session_key("acp", &sid, None);
    assert!(
        !f.state.acp_sessions.lock().await.contains_key(&key),
        "timed-out set_config_option must evict hung session"
    );

    // 3. Open a session, then time out a direct HTTP `session/prompt` (`delta_sink == None`):
    //    must still send `session/cancel` without `id` and evict the session from `acp_sessions`.
    let opened2 = f
        .api(
            "agents/acp/acp",
            json!({ "method": "session/new", "params": { "mcpServers": [] } }),
        )
        .await;
    let sid2 = opened2["result"]["sessionId"].as_str().unwrap().to_owned();
    let (prompt_status, prompt_body) = f
        .request(
            "agents/acp/acp",
            json!({
                "method": "session/prompt",
                "params": {
                    "sessionId": sid2,
                    "prompt": [{ "type": "text", "text": "scenario:acp-foreign-only-silent" }]
                },
                "timeout_ms": 250
            }),
        )
        .await;
    assert_eq!(prompt_status, StatusCode::GATEWAY_TIMEOUT, "{prompt_body}");
    let key2 = acp_session_key("acp", &sid2, None);
    assert!(
        !f.state.acp_sessions.lock().await.contains_key(&key2),
        "direct HTTP session/prompt timeout must evict hung session"
    );
    let cancels: Vec<_> = f
        .logged_frames()
        .into_iter()
        .filter(|frame| frame["method"] == "session/cancel")
        .collect();
    assert!(
        !cancels.is_empty(),
        "direct HTTP session/prompt timeout must send session/cancel"
    );
    assert!(cancels.iter().all(|c| c.get("id").is_none()));
}

#[tokio::test]
async fn acp_concurrent_prompt_timeout_and_session_close_do_not_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let f = Arc::new(StdioFixture::open(dir.path(), 1_000, 2_000, 10_000).await);

    let opened = f
        .api(
            "agents/acp/acp",
            json!({ "method": "session/new", "params": { "mcpServers": [] } }),
        )
        .await;
    let sid = opened["result"]["sessionId"].as_str().unwrap().to_owned();

    let f_prompt = f.clone();
    let sid_prompt = sid.clone();
    let prompt_task = tokio::spawn(async move {
        f_prompt
            .request(
                "agents/acp/acp",
                json!({
                    "method": "session/prompt",
                    "params": {
                        "sessionId": sid_prompt,
                        "prompt": [{ "type": "text", "text": "scenario:acp-foreign-only-silent" }]
                    },
                    "timeout_ms": 200
                }),
            )
            .await
    });

    // Barrier: wait until the in-flight prompt owns the process lock and has written to stdin.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if f.logged_frames()
                .iter()
                .any(|frame| frame["method"] == "session/prompt")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("session/prompt must reach peer");

    let f_close = f.clone();
    let sid_close = sid.clone();
    let close_task = tokio::spawn(async move {
        f_close
            .request(
                "agents/acp/acp",
                json!({
                    "method": "session/close",
                    "params": { "sessionId": sid_close }
                }),
            )
            .await
    });

    let (prompt_res, close_res) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(prompt_task, close_task)
    })
    .await
    .expect("concurrent prompt timeout and session/close must not deadlock");
    let (prompt_status, prompt_body) = prompt_res.unwrap();
    let (close_status, close_body) = close_res.unwrap();
    assert_eq!(prompt_status, StatusCode::GATEWAY_TIMEOUT, "{prompt_body}");
    assert_eq!(close_status, StatusCode::OK, "{close_body}");

    let key = acp_session_key("acp", &sid, None);
    assert!(
        !f.state.acp_sessions.lock().await.contains_key(&key),
        "closed/timed-out ACP session must not remain in acp_sessions"
    );

    // `acp_sessions` must remain usable for new sessions and prompts afterward.
    let reopened = tokio::time::timeout(
        Duration::from_secs(20),
        f.api(
            "agents/acp/acp",
            json!({ "method": "session/new", "params": { "mcpServers": [] } }),
        ),
    )
    .await
    .expect("acp_sessions must accept new session/new requests");
    let new_sid = reopened["result"]["sessionId"].as_str().unwrap().to_owned();
    let reply = f
        .api(
            "agents/acp/acp",
            json!({
                "method": "session/prompt",
                "params": {
                    "sessionId": new_sid,
                    "prompt": [{ "type": "text", "text": "hello" }]
                }
            }),
        )
        .await;
    assert_eq!(reply["result"]["stopReason"], json!("end_turn"));
    f.api(
        "agents/acp/acp",
        json!({ "method": "session/close", "params": { "sessionId": new_sid } }),
    )
    .await;
}

#[tokio::test]
async fn acp_timeout_terminates_wedged_child_when_stdin_pipe_is_saturated() {
    let dir = tempfile::tempdir().unwrap();
    let f = StdioFixture::open(dir.path(), 800, 1_600, 5_000).await;
    let task = f
        .enqueue_and_claim("acp", "scenario:acp-wedged-stdin")
        .await;
    let run_id = task.id.clone();
    let session_id = task.session_id.clone().unwrap();

    tokio::time::timeout(Duration::from_secs(12), execute_task(&f.state, task))
        .await
        .expect("saturated stdin pipe must not block session/cancel or process.terminate()");

    let pid = f.last_pid().expect("wedged ACP child recorded pid");
    tokio::time::timeout(Duration::from_secs(5), async {
        while cuemesh_lifecycle::is_alive(pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("wedged ACP child must be terminated even when stdin write blocks");

    let finished = f.state.store.get_task(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.status, "failed", "{finished:?}");
    let events = f.state.store.list_events(&session_id, 0).await.unwrap();
    let timed_out = events
        .iter()
        .find(|ev| ev.event_type == "prompt.timed_out" && ev.data["run_id"] == run_id)
        .expect("ACP timeout event must be recorded after process termination");
    assert_eq!(timed_out.data["provider"], json!("acp"));
    assert_eq!(timed_out.data["timeout"], json!("idle"));
}

#[tokio::test]
async fn claude_cli_stdio_stream_open_tool_and_timeout_metadata_behave_accurately() {
    let dir = tempfile::tempdir().unwrap();
    let f = StdioFixture::open(dir.path(), 3_000, 7_500, 25_000).await;

    // 1. Streaming deltas every 700ms (~3_500ms > 3_000ms idle) complete without waiting for 25s absolute.
    let started = std::time::Instant::now();
    let stream_task = f
        .enqueue_and_claim("claude", "scenario:claude-stream")
        .await;
    let session_id = stream_task.session_id.clone().unwrap();
    execute_task(&f.state, stream_task.clone()).await;
    assert!(started.elapsed() < Duration::from_secs(18));
    let stream_done = f
        .state
        .store
        .get_task(&stream_task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stream_done.status, "completed", "{stream_done:?}");
    let messages = f.state.store.list_messages(&session_id).await.unwrap();
    assert_eq!(
        messages.last().unwrap().content,
        "alpha-beta-gamma-delta-omega"
    );

    // 2. Open tool_use silent for 3_600ms (> 3_000ms idle, < 7_500ms tool_idle) completes cleanly.
    let tool_task = f
        .enqueue_and_claim("claude", "scenario:claude-tool-ok")
        .await;
    execute_task(&f.state, tool_task.clone()).await;
    let tool_done = f
        .state
        .store
        .get_task(&tool_task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tool_done.status, "completed", "{tool_done:?}");

    // 3. Silent Claude CLI turn records produced_output = false and terminates child process.
    let dir_silent = tempfile::tempdir().unwrap();
    let f_silent = StdioFixture::open(dir_silent.path(), 2_500, 5_000, 15_000).await;
    let silent_task = f_silent
        .enqueue_and_claim("claude", "scenario:claude-silent")
        .await;
    let silent_sid = silent_task.session_id.clone().unwrap();
    execute_task(&f_silent.state, silent_task.clone()).await;
    let pid = f_silent.last_pid().expect("child peer wrote pid");
    tokio::time::timeout(Duration::from_secs(5), async {
        while cuemesh_lifecycle::is_alive(pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed-out Claude CLI child process must be terminated");
    let silent_events = f_silent
        .state
        .store
        .list_events(&silent_sid, 0)
        .await
        .unwrap();
    let silent_ev = silent_events
        .iter()
        .find(|ev| ev.event_type == "prompt.timed_out" && ev.data["run_id"] == silent_task.id)
        .expect("Claude CLI timeout event recorded");
    assert_eq!(silent_ev.data["provider"], json!("claude-cli"));
    assert_eq!(silent_ev.data["timeout"], json!("idle"));
    assert_eq!(silent_ev.data["produced_output"], json!(false));
    assert!(silent_ev.data.get("reason").is_none());

    // 4. Text streamed BEFORE tool_use (which resets `streamed = false`), followed by
    //    tool_result + a steered input (`awaiting = Some(uuid)`) + silence:
    //    must record monotonic `produced_output = true` and MUST NOT leak input UUID into `reason`.
    let dir_steered = tempfile::tempdir().unwrap();
    let f_steered = StdioFixture::open(dir_steered.path(), 2_500, 6_000, 20_000).await;
    let steered_task = f_steered
        .enqueue_and_claim("claude", "scenario:claude-tool-steer-silent")
        .await;
    let steered_id = steered_task.id.clone();
    let steered_sid = steered_task.session_id.clone().unwrap();
    let state_clone = f_steered.state.clone();
    let task_clone = steered_task.clone();
    let exec = tokio::spawn(async move { execute_task(&state_clone, task_clone).await });

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let events = f_steered
                .state
                .store
                .list_events(&steered_sid, 0)
                .await
                .unwrap();
            if events.iter().any(|ev| {
                ev.event_type == "prompt.tool.completed" && ev.data["run_id"] == steered_id
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("tool_result must arrive before steering");

    let steer_receipt = f_steered
        .api(
            &format!("runs/{steered_id}/inputs"),
            json!({"content": "follow-up", "idempotency_key": "k1"}),
        )
        .await;
    let input_uuid = steer_receipt["input_id"].as_str().unwrap().to_owned();

    tokio::time::timeout(Duration::from_secs(15), exec)
        .await
        .expect("silent steered Claude CLI turn must time out")
        .unwrap();

    let events = f_steered
        .state
        .store
        .list_events(&steered_sid, 0)
        .await
        .unwrap();
    let timed_out = events
        .iter()
        .find(|ev| ev.event_type == "prompt.timed_out" && ev.data["run_id"] == steered_id)
        .expect("timeout event recorded for steered Claude CLI turn");
    assert_eq!(
        timed_out.data["produced_output"],
        json!(true),
        "monotonic produced_output must stay true across tool subturn resets"
    );
    assert!(
        timed_out.data.get("reason").is_none(),
        "steered input UUID ({input_uuid}) must not be written into prompt.timed_out.reason: {}",
        timed_out.data
    );
}

#[tokio::test]
async fn claude_cli_and_acp_timeouts_flush_timed_out_command_receipts() {
    // A cold Node process on Windows can exhaust the 500 ms budget before
    // reporting its first command. Exercise receipt flushing after startup.
    let (idle, tool_idle, absolute) = if cfg!(windows) {
        (10_000, 11_000, 25_000)
    } else {
        (500, 1_200, 3_000)
    };

    // Claude CLI real timeout flushes open command as TimedOut (not dropped).
    {
        let dir = tempfile::tempdir().unwrap();
        let f = StdioFixture::open(dir.path(), idle, tool_idle, absolute).await;
        let task = f
            .enqueue_and_claim("claude", "scenario:claude-cmd-timeout")
            .await;
        let session_id = task.session_id.clone().unwrap();
        execute_task(&f.state, task.clone()).await;
        let events = f.state.store.list_events(&session_id, 0).await.unwrap();
        let receipt = events
            .iter()
            .filter(|ev| ev.data["run_id"] == task.id)
            .filter_map(|ev| ev.data.get("command_receipt"))
            .filter(|r| r["command_id"] == "cmd_claude_to")
            .last()
            .expect("claude timeout must flush command_receipt");
        assert_eq!(receipt["state"], json!("timed_out"));
        assert_eq!(receipt["termination_reason"], json!("timeout"));
    }

    // ACP real timeout flushes open execute command as TimedOut (not dropped).
    {
        let dir = tempfile::tempdir().unwrap();
        let f = StdioFixture::open(dir.path(), idle, tool_idle, absolute).await;
        let task = f.enqueue_and_claim("acp", "scenario:acp-cmd-timeout").await;
        let session_id = task.session_id.clone().unwrap();
        execute_task(&f.state, task.clone()).await;
        let events = f.state.store.list_events(&session_id, 0).await.unwrap();
        let receipt = events
            .iter()
            .filter(|ev| ev.data["run_id"] == task.id)
            .filter_map(|ev| ev.data.get("command_receipt"))
            .filter(|r| r["command_id"] == "cmd_acp_to")
            .last()
            .expect("ACP timeout must flush command_receipt");
        assert_eq!(receipt["state"], json!("timed_out"));
        assert_eq!(receipt["termination_reason"], json!("timeout"));
    }
}
