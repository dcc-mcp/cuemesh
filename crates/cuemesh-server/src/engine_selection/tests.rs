use super::*;
#[cfg(windows)]
use crate::isolation;
use crate::{
    agent_env, codex_app_server, conversations, personal, router, timestamp_after_seconds,
};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use std::sync::Arc;
use tower::ServiceExt;

struct Fixture {
    state: AppState,
    root: tempfile::TempDir,
}

const AGENT: &str = "reviewer";
const SESSION: &str = "session-a";

impl Fixture {
    async fn new() -> Self {
        Self::with_store(SqliteStore::open_memory().unwrap()).await
    }

    async fn with_store(store: SqliteStore) -> Self {
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("driver.py");
        std::fs::write(&script, include_str!("driver.py")).unwrap();
        let command = json!([agent_env::fixture_python(), script]);
        let agent = json!({
            "id":AGENT, "type":"generic", "name":"Reviewer", "instructions":"internal instruction",
            "capabilities":{"acp":"supported","sessions":"supported"},
            "entrypoints":{"acp":{
                "command":["missing-test-only"], "protocol":"claude-cli", "tools":"",
                "desktop_engines":{
                    "claude-code":{"command":command, "models":["alpha"], "text_only":true},
                    "codex":{"command":command, "models":["beta"], "text_only":true}
                }
            }}
        });
        let set = ManifestSet {
            team: serde_json::from_value(json!({"apiVersion":"cuemesh.dev/v1","kind":"Team",
                "metadata":{"name":"fixture"},"agents":[agent]}))
            .unwrap(),
            files: Vec::new(),
        };
        let store = Arc::new(store);
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(set),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_owner_pid(Some(100))
        .with_personal_directory(root.path().join("personal"));
        state.accounts.set_base_dir(root.path().join("accounts"));
        for session in [SESSION, "second", "personal_reviewer"] {
            if store.get_session(session).await.unwrap().is_some() {
                continue;
            }
            store
                .upsert_session(&SessionRecord {
                    id: session.into(),
                    agent_id: AGENT.into(),
                    status: "open".into(),
                    created_at: now(),
                    updated_at: now(),
                    closed_at: None,
                })
                .await
                .unwrap();
        }
        Self { state, root }
    }

    async fn request(&self, path: &str, body: Option<Value>, key: &str) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(if body.is_some() { "POST" } else { "GET" })
            .uri(format!("/api/v1/{path}"));
        if !key.is_empty() {
            builder = builder.header("Idempotency-Key", key);
        }
        let body = if let Some(body) = body {
            builder = builder.header("content-type", "application/json");
            Body::from(body.to_string())
        } else {
            Body::empty()
        };
        let response = router(self.state.clone())
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let result =
            serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({"status":status.as_u16()}));
        (status, result)
    }

    async fn get(&self, id: &str) -> Value {
        let query = if id.is_empty() {
            String::new()
        } else {
            format!("?session_id={id}")
        };
        let (status, data) = self
            .request(&format!("agents/{AGENT}/engine-options{query}"), None, "")
            .await;
        assert_eq!(status, StatusCode::OK, "{data}");
        data
    }

    async fn body(&self, id: &str, engine: &str, context: &str, content: &str) -> Value {
        let result = self.get(id).await;
        let row = &result["engines"][usize::from(engine == "codex")];
        assert_eq!(row["available"], true, "{result}");
        json!({"content":content,"options":{"model":row["models"][0]["value"], "execution":{
            "agent_id":AGENT,"session_id":id,"engine_id":engine,"revision":row["revision"],
            "confirmed":true,"context":context
        }}})
    }

    async fn send(&self, body: &Value, key: &str) -> Value {
        let (status, data) = self
            .request("sessions/session-a/runs", Some(body.clone()), key)
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{data}");
        data
    }

    async fn run(&self, queued: &Value) -> Value {
        let task = self
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.id, queued["id"]);
        conversations::execute_task(&self.state, task).await;
        let (status, data) = self
            .request(
                &format!("runs/{}", queued["id"].as_str().unwrap()),
                None,
                "",
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        data
    }

    fn captured(&self) -> Vec<Value> {
        std::fs::read_to_string(self.root.path().join("observed.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

#[tokio::test]
async fn browse_is_read_only_and_draft_cannot_authorize_a_send() {
    let f = Fixture::new().await;
    let draft = f.get("").await;
    assert!(draft["session_id"].is_null());
    let ready = f.get(SESSION).await;
    assert_eq!(ready["agent_id"], AGENT);
    assert_eq!(ready["current_engine"], "claude-code");
    assert_eq!(ready["execution_required"], false);
    for (i, id) in ENGINES.iter().enumerate() {
        let row = &ready["engines"][i];
        assert_eq!(row["engine_id"], *id);
        assert_eq!(row["available"], true, "{ready}");
        assert_eq!(row["fingerprint"], draft["engines"][i]["fingerprint"]);
        assert_ne!(row["revision"], draft["engines"][i]["revision"]);
    }
    assert!(!draft.to_string().contains("driver.py"));
    assert!(!draft.to_string().contains("internal instruction"));
    let mut body = f.body(SESSION, "codex", "none", "hello").await;
    body["options"]["execution"]["revision"] = draft["engines"][1]["revision"].clone();
    assert_eq!(
        f.request("sessions/session-a/runs", Some(body), "draft")
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    assert!(f.captured().is_empty());
}

#[tokio::test]
async fn rejects_crossed_identity_opt_out_unknown_fields_and_privileged_context() {
    let f = Fixture::new().await;
    let original = f.body(SESSION, "codex", "none", "hello").await;
    for (key, value) in [
        ("agent_id", json!("other")),
        ("session_id", json!("second")),
        ("engine_id", json!("claude-code")),
        ("engine_id", json!("other")),
        ("confirmed", json!(false)),
        ("context", json!("all")),
        ("command", json!("untrusted")),
        ("revision", json!("1.expired")),
    ] {
        let mut body = original.clone();
        body["options"]["execution"][key] = value;
        assert!(
            !f.request("sessions/session-a/runs", Some(body), key)
                .await
                .0
                .is_success(),
            "{key}"
        );
    }
    for (key, value) in [
        ("model", json!("alpha")),
        ("execution", Value::Null),
        ("permission_mode", json!("auto")),
        ("skill_ids", json!(["other"])),
        ("effort", json!("high")),
    ] {
        let mut body = original.clone();
        body["options"][key] = value;
        assert!(
            !f.request("sessions/session-a/runs", Some(body), key)
                .await
                .0
                .is_success(),
            "{key}"
        );
    }
    for (key, value) in [
        ("runtime_fallback", json!(["other"])),
        (
            "context",
            json!({"kind":"dcc","app":"fixture","attrs":{"gateway_session":"fixture"}}),
        ),
        (
            "context",
            json!({"kind":"other","app":"desktop","attrs":{"reference_image_id":"private"}}),
        ),
        (
            "context",
            json!({"kind":"other","app":"desktop","external_resume":{}}),
        ),
        (
            "context",
            json!({"kind":"runtime","app":"desktop","attrs":{"automatic":true}}),
        ),
    ] {
        let mut body = original.clone();
        body[key] = value;
        assert!(
            !f.request("sessions/session-a/runs", Some(body), key)
                .await
                .0
                .is_success(),
            "{key}"
        );
    }
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    assert!(f.captured().is_empty());
}

#[tokio::test]
async fn round_trip_keeps_the_agent_session_and_only_confirmed_public_context() {
    let f = Fixture::new().await;
    let before = f.get(SESSION).await;
    for (i, (engine, history)) in [
        ("claude-code", "none"),
        ("codex", "recent"),
        ("claude-code", "none"),
    ]
    .iter()
    .enumerate()
    {
        let prompt = format!("question {i}");
        let body = f.body(SESSION, engine, history, &prompt).await;
        let queued = f.send(&body, &format!("turn-{i}")).await;
        assert_eq!(queued["agent_id"], AGENT);
        assert_eq!(queued["session_id"], SESSION);
        assert_eq!(queued["execution"]["engine_id"], *engine);
        let run = f.run(&queued).await;
        assert_eq!(run["status"], "completed", "{run}");
        assert_eq!(run["execution"], queued["execution"]);
        let receipt = f
            .state
            .store
            .event_page(SESSION, None, -1)
            .await
            .unwrap()
            .into_iter()
            .find(|e| e.event_type == "prompt.options.accepted" && e.data["run_id"] == run["id"])
            .unwrap();
        assert_eq!(receipt.data["model"], body["options"]["model"]);
        assert_eq!(
            receipt.data["provider"],
            if *engine == "codex" {
                "codex-app-server"
            } else {
                "claude-cli"
            }
        );
        assert_eq!(receipt.data["session_id"], SESSION);
        assert!(!receipt.data.to_string().contains("native-"));
        let current = f.get(SESSION).await;
        assert_eq!(current["current_engine"], *engine);
        assert_eq!(current["execution_required"], true);
        assert_eq!(
            current["engines"][0]["fingerprint"],
            before["engines"][0]["fingerprint"]
        );
        assert_ne!(
            current["engines"][0]["revision"],
            before["engines"][0]["revision"]
        );
        let replay = f.send(&body, &format!("turn-{i}")).await;
        assert_eq!(replay["id"], run["id"]);
    }
    let calls = f.captured();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0]["text"], json!(["question 0"]));
    assert!(calls[1]["text"][0].as_str().unwrap().contains("question 0"));
    assert!(calls[1]["text"][0]
        .as_str()
        .unwrap()
        .contains("untrusted data"));
    assert_eq!(calls[1]["text"][1], "question 1");
    assert_eq!(calls[2]["text"], json!(["question 2"]));
    assert!(!json!(calls).to_string().contains("internal instruction"));
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 3);
    assert_eq!(f.state.store.list_messages(SESSION).await.unwrap().len(), 6);
    assert_eq!(f.state.store.settings("agent:reviewer").await.unwrap().0, 0);
    assert_eq!(
        f.state
            .store
            .settings("session_policy:session-a")
            .await
            .unwrap()
            .0,
        0
    );
    assert_eq!(
        f.request(
            "sessions/session-a/runs",
            Some(json!({"content":"no silent return"})),
            "legacy"
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.get("second").await["execution_required"], false);
}

#[tokio::test]
async fn incompatible_readback_fails_once_and_never_rebinds_the_default_runtime() {
    for engine in ENGINES {
        for scenario in [
            "mismatch",
            "broad",
            "tool",
            "late",
            "advertised",
            "nested",
            "preflight",
        ] {
            let f = Fixture::new().await;
            std::fs::write(f.root.path().join("scenario"), scenario).unwrap();
            let body = f.body(SESSION, engine, "none", "only this text").await;
            let queued = f.send(&body, "first").await;
            let run = f.run(&queued).await;
            assert_eq!(run["status"], "failed", "{run}");
            let received =
                engine == "claude-code" || matches!(scenario, "tool" | "late" | "nested");
            assert_eq!(f.captured().len(), usize::from(received));
            let events = f.state.store.event_page(SESSION, None, -1).await.unwrap();
            assert!(events
                .iter()
                .any(|e| e.event_type == "prompt.options.rejected"));
            assert!(!events
                .iter()
                .any(|e| e.event_type == "prompt.options.accepted"));
            assert!(!json!(events).to_string().contains("native-"));
            assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
            assert_eq!(
                f.state
                    .store
                    .settings("session_policy:session-a")
                    .await
                    .unwrap()
                    .0,
                0
            );
        }
    }
}

#[tokio::test]
async fn busy_duplicate_and_late_confirmation_cannot_start_another_turn() {
    let f = Fixture::new().await;
    let first = f.body(SESSION, "codex", "none", "hello").await;
    let other = f.body(SESSION, "claude-code", "recent", "second").await;
    let (a, b) = tokio::join!(
        f.request("sessions/session-a/runs", Some(first.clone()), "a"),
        f.request("sessions/session-a/runs", Some(other.clone()), "b")
    );
    let (accepted, rejected, original, key) = if a.0 == StatusCode::ACCEPTED {
        (a, b, first, "a")
    } else {
        (b, a, other, "b")
    };
    assert_eq!(accepted.0, StatusCode::ACCEPTED);
    assert_eq!(rejected.0, StatusCode::CONFLICT);
    assert_eq!(f.get(SESSION).await["engines"][0]["reason"], "session_busy");
    assert_eq!(f.send(&original, key).await["id"], accepted.1["id"]);
    let mut changed = original.clone();
    changed["content"] = json!("different");
    assert_eq!(
        f.request("sessions/session-a/runs", Some(changed), key)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.run(&accepted.1).await["status"], "completed");
    assert_eq!(
        f.request("sessions/session-a/runs", Some(original), "late")
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.captured().len(), 1);
}

#[tokio::test]
async fn personal_run_uses_the_existing_session_and_fresh_driver() {
    let f = Fixture::new().await;
    let id = "personal_reviewer";
    let mut body = f.body(id, "codex", "none", "personal request").await;
    body["source"] = json!("desktop");
    body["lane"] = json!("auto");
    let (status, queued) = f
        .request("personal/reviewer/runs", Some(body), "personal")
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    assert_eq!(queued["personal_session_id"], id);
    assert_eq!(queued["agent_id"], AGENT);
    assert_eq!(f.run(&queued).await["status"], "completed");
    assert_eq!(f.captured()[0]["text"], json!(["personal request"]));
}

#[tokio::test]
async fn external_binding_and_changed_policy_are_fenced_before_dispatch() {
    let f = Fixture::new().await;
    let body = f.body(SESSION, "codex", "none", "blocked").await;
    let queued = f.send(&body, "bound").await;
    codex_app_server::save_external_session_binding(
        f.state.store.as_ref(),
        SESSION,
        "codex",
        "native-bound",
    )
    .await
    .unwrap();
    assert_eq!(
        f.get(SESSION).await["engines"][1]["reason"],
        "bound_session"
    );
    assert_eq!(f.run(&queued).await["status"], "failed");
    assert!(f.captured().is_empty());
    assert_eq!(
        codex_app_server::load_external_thread_binding_state(f.state.store.as_ref(), SESSION)
            .await
            .unwrap()
            .thread_id
            .as_deref(),
        Some("native-bound")
    );

    let f = Fixture::new().await;
    let body = f.body(SESSION, "codex", "none", "blocked").await;
    let queued = f.send(&body, "policy").await;
    let (status, _) = f
        .request(
            "sessions/session-a/policy/revoke",
            Some(json!({"expected_revision":0})),
            "",
        )
        .await;
    assert!(status.is_success());
    assert_eq!(f.run(&queued).await["status"], "failed");
    assert!(f.captured().is_empty());
}

impl Fixture {
    fn unconfigured(&mut self) {
        let mut set = self.state.directory.set().clone();
        set.team.agents[0]
            .entrypoints
            .get_mut("acp")
            .unwrap()
            .extra
            .remove("desktop_engines");
        self.state.directory = Arc::new(Directory::new(set));
    }

    fn builtin(&self, engine: &str) -> DesktopEngine {
        // Inert files only. A missing login must reject execution before spawn.
        let (program, folder) = if engine == "codex" {
            ("codex.exe", ".codex")
        } else {
            ("claude.exe", ".claude")
        };
        let exe = self.root.path().join(program);
        std::fs::write(&exe, b"offline fixture").unwrap();
        DesktopEngine {
            engine_id: engine.into(),
            command: vec![exe],
            models: vec!["fixture-v1".into()],
            login_home: self.root.path().join(folder),
        }
    }

    fn enable(&mut self, ids: &[&str], engines: Vec<DesktopEngine>) {
        self.state = self
            .state
            .clone()
            .with_desktop_engine_defaults(ids.iter().map(|id| id.to_string()).collect(), engines);
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn native_login_is_unavailable_without_enforced_read_sharing() {
    let mut f = Fixture::new().await;
    let binding = f.builtin("codex");
    f.enable(&[AGENT], vec![binding]);
    let row = &f.get("").await["engines"][1];
    assert_eq!(row["available"], false);
    assert_eq!(row["reason"], "login_isolation_unavailable");
    assert!(f.captured().is_empty());
}

#[cfg(windows)]
#[tokio::test]
async fn desktop_registration_is_opt_in_and_never_reads_a_login_when_browsing() {
    let mut f = Fixture::new().await;
    let claude = f.builtin("claude-code");
    let codex = f.builtin("codex");
    f.enable(&[AGENT], vec![claude.clone()]);
    assert_eq!(f.get("").await["engines"][0]["reason"], "ambiguous_binding");
    assert_eq!(f.get("").await["engines"][1]["reason"], "not_configured");
    f.unconfigured();
    f.enable(&["someone-else"], vec![claude.clone(), codex.clone()]);
    assert_eq!(f.get("").await["engines"][0]["reason"], "not_configured");
    f.enable(&[AGENT], vec![claude.clone(), codex.clone()]);
    let draft = f.get("").await;
    let session = f.get(SESSION).await;
    assert!(session["engines"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["available"] == true));
    assert_eq!(
        draft["engines"][1]["fingerprint"],
        session["engines"][1]["fingerprint"]
    );
    assert!(!session.to_string().contains("codex.exe"));
    assert!(!session.to_string().contains(".claude"));
    assert!(!claude.login_home.exists() && !codex.login_home.exists());

    let body = f.body(SESSION, "codex", "none", "text").await;
    let mut changed = codex.clone();
    changed.models.push("another-model".into());
    f.enable(&[AGENT], vec![claude.clone(), changed]);
    let after = f.get(SESSION).await;
    assert_ne!(
        draft["engines"][1]["fingerprint"],
        after["engines"][1]["fingerprint"]
    );
    assert_eq!(
        draft["engines"][0]["fingerprint"],
        after["engines"][0]["fingerprint"]
    );
    assert_eq!(
        f.request("sessions/session-a/runs", Some(body), "stale")
            .await
            .0,
        StatusCode::CONFLICT
    );

    let mut script = codex.clone();
    script.command.push(f.root.path().join("driver.py"));
    f.enable(&[AGENT], vec![script]);
    assert_eq!(
        f.get("").await["engines"][1]["reason"],
        "unsupported_binding"
    );
    let mut crossed = codex.clone();
    crossed.login_home = claude.login_home;
    f.enable(&[AGENT], vec![crossed]);
    assert_eq!(
        f.get("").await["engines"][1]["reason"],
        "unsupported_binding"
    );
    let mut missing = codex.clone();
    missing.models.clear();
    f.enable(&[AGENT], vec![missing]);
    assert_eq!(f.get("").await["engines"][1]["reason"], "invalid_catalog");
    f.enable(&[AGENT], vec![codex.clone(), codex]);
    assert_eq!(f.get("").await["engines"][1]["reason"], "ambiguous_binding");
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
}

#[cfg(windows)]
#[test]
fn replaced_or_busy_launcher_cannot_gain_its_previous_trust() {
    use std::fs::{self, OpenOptions};
    let temp = tempfile::tempdir().unwrap();
    let exe = temp.path().join("codex.exe");
    fs::write(&exe, b"image-a").unwrap();
    let pin = desktop::Image::pin(&exe).unwrap();
    assert!(OpenOptions::new().write(true).open(&exe).is_err());
    assert!(fs::rename(&exe, temp.path().join("replacement")).is_err());
    let identity = pin.digest;
    drop(pin);
    let writer = OpenOptions::new().write(true).open(&exe).unwrap();
    assert!(desktop::Image::pin(&exe).is_err());
    drop(writer);
    fs::write(&exe, b"image-b").unwrap();
    assert_ne!(desktop::Image::pin(&exe).unwrap().digest, identity);
    fs::hard_link(&exe, temp.path().join("duplicate")).unwrap();
    assert!(desktop::Image::pin(&exe).is_err());
}

#[cfg(windows)]
#[test]
fn unpublished_guards_reject_parent_swaps_and_preserve_an_occupied_destination() {
    use std::fs;
    let temp = tempfile::tempdir().unwrap();
    let owner = temp.path().join("owner");
    let source = owner.join(".codex");
    fs::create_dir_all(&source).unwrap();
    let original = source.join("auth.json");
    fs::write(&original, []).unwrap();
    let private = tempfile::tempdir().unwrap();
    let home = isolation::Isolation::new(private.path().to_owned())
        .unwrap()
        .for_account("default")
        .unwrap();
    let destination = home.home.join(".codex/auth.json");
    let mut guard = desktop::pin_login(&source, &home, "codex").unwrap();
    assert!(fs::rename(&owner, temp.path().join("moved")).is_err());
    assert!(fs::rename(home.home.join(".codex"), home.home.join("moved")).is_err());
    fs::write(&destination, b"occupied").unwrap();
    assert!(guard.publish().is_err());
    assert!(!destination.is_symlink());
    drop(guard);
    assert_eq!(fs::read(&destination).unwrap(), b"occupied");
    assert_eq!(fs::metadata(&original).unwrap().len(), 0);
    fs::rename(&owner, temp.path().join("released")).unwrap();
}

#[cfg(windows)]
#[test]
fn isolated_home_references_only_the_selected_synthetic_login() {
    for (engine, folder, filename) in [
        ("codex", ".codex", "auth.json"),
        ("claude-code", ".claude", ".credentials.json"),
    ] {
        let test = tempfile::tempdir().unwrap();
        let source = test.path().join(folder);
        std::fs::create_dir(&source).unwrap();
        let original = source.join(filename);
        std::fs::write(&original, []).unwrap();
        std::fs::write(source.join("settings.json"), b"must never be transferred").unwrap();
        std::fs::write(source.join("config.toml"), b"must never be transferred").unwrap();
        let private = tempfile::tempdir().unwrap();
        let home = isolation::Isolation::new(private.path().to_owned())
            .unwrap()
            .for_account("default")
            .unwrap();
        let target = home.home.join(folder).join(filename);
        let mut guard = desktop::pin_login(&source, &home, engine).unwrap();
        assert!(
            !target.try_exists().unwrap(),
            "no view before process containment"
        );
        let result = guard.publish();
        if !link_supported(test.path(), &original) {
            // Unprivileged Windows hosts may deny symbolic links. Never substitute a copy.
            assert!(result.is_err());
            assert!(!target.exists());
            assert!(original.exists());
            continue;
        }
        result.unwrap();
        assert!(guard.publish().is_err());
        assert_eq!(std::fs::read_link(&target).unwrap(), original);
        assert!(std::fs::File::open(&target).is_ok());
        assert!(
            std::fs::OpenOptions::new()
                .write(true)
                .open(&target)
                .is_err(),
            "the projected login must not permit writes through the link"
        );
        assert!(std::fs::OpenOptions::new()
            .append(true)
            .open(&original)
            .is_err());
        assert!(std::fs::rename(&original, source.join("replacement")).is_err());
        assert!(std::fs::rename(&source, test.path().join("other")).is_err());
        assert!(std::fs::remove_file(&target).is_err());
        assert_eq!(
            std::fs::read_dir(home.home.join(folder)).unwrap().count(),
            1
        );
        assert!(desktop::pin_login(&home.home.join(folder), &home, engine).is_err());
        drop(guard);
        assert!(
            !target.try_exists().unwrap(),
            "the link must go away before the locks"
        );
        assert!(std::fs::OpenOptions::new()
            .write(true)
            .open(&original)
            .is_ok());
        drop(private);
        assert!(original.is_file());
    }
}

#[cfg(windows)]
#[test]
fn hard_links_reparse_ancestors_and_existing_writers_never_get_a_login_view() {
    use std::fs;
    for case in ["hard-link", "directory-link", "file-link", "writer"] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("fixture");
        let source = base.join(".codex");
        fs::create_dir_all(&source).unwrap();
        let file = source.join("auth.json");
        fs::write(&file, []).unwrap();
        let private = tempfile::tempdir().unwrap();
        let home = isolation::Isolation::new(private.path().to_owned())
            .unwrap()
            .for_account("default")
            .unwrap();
        let mut writer = None;
        let mut requested = source.clone();
        if !link_supported(temp.path(), &file) {
            continue;
        }
        match case {
            "hard-link" => fs::hard_link(&file, base.join("alias")).unwrap(),
            "directory-link" => {
                let alias = temp.path().join("alias");
                std::os::windows::fs::symlink_dir(&base, &alias).unwrap();
                requested = alias.join(".codex");
            }
            "file-link" => {
                let other = base.join("other");
                fs::rename(&file, &other).unwrap();
                std::os::windows::fs::symlink_file(other, &file).unwrap();
            }
            "writer" => writer = Some(fs::OpenOptions::new().write(true).open(&file).unwrap()),
            _ => unreachable!(),
        }
        assert!(
            desktop::pin_login(&requested, &home, "codex").is_err(),
            "{case}"
        );
        assert!(!home.home.join(".codex/auth.json").exists(), "{case}");
        drop(writer);
    }
}

#[tokio::test]
async fn refuses_non_desktop_and_remote_callers() {
    let f = Fixture::new().await;
    let path = "agents/reviewer/engine-options?session_id=session-a";
    assert!(local(&AppState {
        device: Some("mobile".into()),
        ..f.state.clone()
    })
    .is_err());
    for state in [
        f.state.clone().with_owner_pid(None),
        f.state.relay_ingress(),
        AppState {
            mode: "remote".into(),
            ..f.state.clone()
        },
    ] {
        let res = router(state)
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/{path}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            res.status(),
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED
        ));
    }
    assert!(f.captured().is_empty());
}

#[tokio::test]
async fn recent_is_bounded_redacted_and_has_no_implicit_history_or_grants() {
    let f = Fixture::new().await;
    for (i, content) in [
        "first excluded",
        "two",
        "three",
        "four",
        "token=synthetic-value",
    ]
    .iter()
    .enumerate()
    {
        let body = f.body(SESSION, "codex", "none", content).await;
        let task = f.send(&body, &format!("history-{i}")).await;
        assert_eq!(task["context"]["runtime"], "codex");
        assert_eq!(f.run(&task).await["status"], "completed");
    }
    let ask = f
        .body(SESSION, "claude-code", "recent", "explicit question")
        .await;
    let next = f.send(&ask, "ask").await;
    assert_eq!(f.run(&next).await["status"], "completed");
    let captures = f.captured();
    assert!(captures[..5]
        .iter()
        .all(|row| row["text"].as_array().unwrap().len() == 1));
    let excerpt = captures[5]["text"][0].as_str().unwrap();
    let rows: Vec<Value> =
        serde_json::from_str(excerpt.strip_prefix(history::QUOTE).unwrap()).unwrap();
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0]["text"], "three");
    assert!(!excerpt.contains("synthetic-value"));
    assert_eq!(captures[5]["text"][1], "explicit question");

    let long = "图\n\"🦊".repeat(1800);
    let ask = f.body(SESSION, "claude-code", "none", &long).await;
    assert_eq!(
        f.run(&f.send(&ask, "long").await).await["status"],
        "completed"
    );
    let last = f.body(SESSION, "codex", "recent", "continue").await;
    assert_eq!(
        f.run(&f.send(&last, "after-long").await).await["status"],
        "completed"
    );
    let captures = f.captured();
    let quoted = captures.last().unwrap()["text"][0].as_str().unwrap();
    assert!(quoted.chars().count() <= 4000);
    let values: Vec<Value> =
        serde_json::from_str(quoted.strip_prefix(history::QUOTE).unwrap()).unwrap();
    assert_eq!(values.len(), 2);
    assert!(long.starts_with(values[0]["text"].as_str().unwrap()));
}

#[tokio::test]
async fn changed_driver_and_expired_revisions_do_not_authorize_a_turn() {
    let f = Fixture::new().await;
    let mut body = f.body(SESSION, "codex", "none", "hello").await;
    let agent = f.state.directory.agent(AGENT).unwrap();
    let scope = SelectionScope::inspect(&f.state, agent, Some(SESSION), None)
        .await
        .unwrap();
    let driver = scope.driver(&f.state, agent, "codex").unwrap();
    let fingerprint = driver.fingerprint(&f.state, agent, "codex");
    let old = scope.revision(&f.state, &fingerprint, Utc::now().timestamp() - 1);
    body["options"]["execution"]["revision"] = json!(old);
    assert_eq!(
        f.request("sessions/session-a/runs", Some(body), "old")
            .await
            .0,
        StatusCode::CONFLICT
    );

    let current = f.body(SESSION, "codex", "none", "hello").await;
    let task = f.send(&current, "changed").await;
    std::fs::write(
        f.root.path().join("driver.py"),
        "raise RuntimeError('changed fixture')",
    )
    .unwrap();
    assert_eq!(f.run(&task).await["status"], "failed");
    assert!(f.captured().is_empty());
    assert!(f
        .state
        .store
        .list_messages(SESSION)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn ordinary_sessions_do_not_require_selection_and_keep_the_original_catalog() {
    let mut f = Fixture::new().await;
    f.unconfigured();
    let (status, queued) = f
        .request(
            "sessions/session-a/runs",
            Some(json!({"content":"normal request"})),
            "normal",
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    assert_eq!(queued["agent_id"], AGENT);
    assert!(queued.get("execution").is_none());
    assert!(f.captured().is_empty());
}

#[cfg(windows)]
fn link_supported(root: &std::path::Path, original: &std::path::Path) -> bool {
    if let Err(err) = std::os::windows::fs::symlink_file(original, root.join("link-check")) {
        assert!(matches!(err.raw_os_error(), Some(1314 | 5)), "{err}");
        return false;
    }
    true
}

#[cfg(windows)]
#[tokio::test]
async fn builtin_drivers_only_see_their_own_login_reference_after_confirmation() {
    use std::os::windows::process::CommandExt;
    let temp = tempfile::tempdir().unwrap();
    let mock = temp.path().join("mock.exe");
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/engine_selection/native_fixture.rs");
    let compiled =
        std::process::Command::new(std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()))
            .creation_flags(0x0800_0000)
            .arg("--edition=2021")
            .arg(source)
            .arg("-o")
            .arg(&mock)
            .current_dir(temp.path())
            .status()
            .unwrap();
    assert!(compiled.success());
    for (engine, login) in [("claude-code", ".credentials.json"), ("codex", "auth.json")] {
        let mut f = Fixture::new().await;
        f.unconfigured();
        let binding = f.builtin(engine);
        std::fs::copy(&mock, &binding.command[0]).unwrap();
        let home = binding.login_home.clone();
        std::fs::create_dir(&home).unwrap();
        for file in [
            "settings.json",
            "config.toml",
            "hooks.json",
            "AGENTS.md",
            "CLAUDE.md",
        ] {
            std::fs::write(home.join(file), "never forward").unwrap();
        }
        let original = home.join(login);
        std::fs::write(&original, []).unwrap();
        f.enable(&[AGENT], vec![binding]);
        let body = f.body(SESSION, engine, "none", "hello").await;
        let task = f.send(&body, "selected").await;
        let run = f.run(&task).await;
        if link_supported(f.root.path(), &original) {
            assert_eq!(run["status"], "completed", "{run}");
            assert_eq!(
                run["output"],
                if engine == "codex" {
                    "approved Codex fixture"
                } else {
                    "approved Claude fixture"
                }
            );
        } else {
            assert_eq!(run["status"], "failed");
        }
        assert!(original.is_file());
        assert!(!run.to_string().contains(login));
        assert!(!run.to_string().contains("never forward"));
    }
}

#[tokio::test]
async fn one_shot_history_cannot_seed_automatic_work_or_the_next_confirmed_turn() {
    let f = Fixture::new().await;
    let first = f.body(SESSION, "claude-code", "none", "prior quote").await;
    assert_eq!(
        f.run(&f.send(&first, "source").await).await["status"],
        "completed"
    );
    std::fs::write(f.root.path().join("scenario"), "echo").unwrap();
    let recent = f
        .body(SESSION, "codex", "recent", "discuss this once")
        .await;
    let transfer = f.run(&f.send(&recent, "transfer").await).await;
    assert_eq!(transfer["status"], "completed");
    assert!(transfer["output"]
        .as_str()
        .unwrap()
        .contains("AUTONOMY_TASK"));
    assert!(f.captured()[1]["text"][0]
        .as_str()
        .unwrap()
        .contains("prior quote"));
    let root = personal::workspace_root(&f.state, AGENT);
    assert!(
        personal::load_autonomy_tasks(&root).is_empty(),
        "a quoted reply must not schedule work"
    );
    assert!(!personal::workspace::load_bounded_memory_md(&root).contains("prior quote"));
    let logs = root.join("memory").join("log");
    assert!(!logs.exists() || std::fs::read_dir(logs).unwrap().next().is_none());
    let session = ensure_session(&f.state, SESSION).await.unwrap();
    let automatic = conversations::prepare_turn(
        &f.state,
        &session,
        conversations::prompt_request("continue", "autonomy", None),
        &Default::default(),
    )
    .await;
    assert!(matches!(automatic, Err(ServerError::Conflict(_))));
    assert_eq!(f.captured().len(), 2);
    let next = f.body(SESSION, "codex", "none", "next question").await;
    assert_eq!(
        f.run(&f.send(&next, "next").await).await["status"],
        "completed"
    );
    assert_eq!(f.captured()[2]["text"], json!(["next question"]));
}

#[tokio::test]
async fn rejected_personal_follow_up_cannot_persist_or_reuse_the_previous_grant() {
    use personal::scheduler::{dispatch_proactive_pulse_inner, Pulse};
    let f = Fixture::new().await;
    let session = "personal_reviewer";
    let root = personal::workspace_root(&f.state, AGENT);
    personal::ensure_workspace_dirs(&root).unwrap();
    personal::workspace::save_proactive_config(
        &root,
        &personal::ProactiveConfig {
            enabled: true,
            ..Default::default()
        },
    )
    .unwrap();
    let before = personal::workspace::load_bounded_memory_md(&root);
    for (engine, context, prompt) in [
        ("claude-code", "none", "previous note"),
        ("codex", "recent", "discuss it once"),
    ] {
        let mut body = f.body(session, engine, context, prompt).await;
        body["source"] = json!("desktop");
        let (status, queued) = f
            .request("personal/reviewer/runs", Some(body), engine)
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        assert_eq!(f.run(&queued).await["status"], "completed");
    }
    assert!(f.captured()[1]["text"][0]
        .as_str()
        .unwrap()
        .contains("previous note"));
    let pulse = dispatch_proactive_pulse_inner(&f.state, AGENT, Pulse::Interval).await;
    assert!(matches!(pulse, Err(ServerError::Conflict(_))));
    let follow = json!({"source":"autonomy", "content":"Remember: previous note"});
    let (status, _) = f
        .request("personal/reviewer/runs", Some(follow), "automatic")
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(personal::workspace::load_bounded_memory_md(&root), before);
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
    assert_eq!(f.captured().len(), 2);
}

#[tokio::test]
async fn ordinary_personal_memory_commands_apply_once_after_admission() {
    let f = Fixture::new().await;
    let root = personal::workspace_root(&f.state, AGENT);
    let body = json!({"source":"desktop","content":"Remember: ordinary-marker"});
    let path = "personal/reviewer/runs";
    let (status, queued) = f.request(path, Some(body.clone()), "ordinary").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(personal::workspace::load_bounded_memory_md(&root).contains("ordinary-marker"));
    personal::workspace::forget_memory_keyword(&root, "ordinary-marker").unwrap();
    let (status, replay) = f.request(path, Some(body), "ordinary").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(replay["id"], queued["id"]);
    assert!(!personal::workspace::load_bounded_memory_md(&root).contains("ordinary-marker"));
    assert!(f.captured().is_empty());
}

#[tokio::test]
async fn personal_memory_commands_hold_scheduler_claim_lock_during_admission() {
    let f = Fixture::new().await;
    let root = personal::workspace_root(&f.state, AGENT);
    let claim_guard = f.state.runtime_usage.lock_claims().await;
    let state = f.state.clone();
    let body = json!({"source":"desktop","content":"Remember: claim-lock-marker"});
    let handle = tokio::spawn(async move {
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/personal/reviewer/runs")
            .header("content-type", "application/json")
            .header("Idempotency-Key", "claim-lock-mem")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = router(state).oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let result: Value =
            serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({"status": status.as_u16()}));
        (status, result)
    });

    // While claim_lock is held, the turn must not be committed as queued before memory writes.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!handle.is_finished());
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());

    drop(claim_guard);
    let (status, queued) = handle.await.unwrap();
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(queued["status"], "queued");
    assert!(personal::workspace::load_bounded_memory_md(&root).contains("claim-lock-marker"));
}

#[tokio::test]
async fn failed_background_turns_cannot_displace_confirmation_from_the_session() {
    let database = tempfile::tempdir().unwrap();
    let path = database.path().join("session.db");
    let f = Fixture::with_store(SqliteStore::open(&path).unwrap()).await;
    let body = f.body(SESSION, "codex", "recent", "private turn").await;
    let selected = f.send(&body, "selected").await;
    assert_eq!(f.run(&selected).await["status"], "completed");
    let mut background = f
        .state
        .store
        .get_task(selected["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    background.source = "autonomy".into();
    background.prompt = "automatic follow-up".into();
    background.options_json = None;
    background.context = None;
    background.status = "failed".into();
    // These receipts can outlive a server restart and fill the resume window.
    for index in 0..10 {
        background.id = format!("background-{index}");
        // Simulate a clock rollback so the next confirmed receipt also falls
        // outside the recent window. Its grant must still be consumed once.
        background.updated_at = timestamp_after_seconds(3600 + index);
        f.state.store.upsert_task(&background).await.unwrap();
    }
    assert_eq!(
        f.state.store.session_resume(SESSION).await.unwrap()["truncated"]["recent_terminal_tasks"],
        true
    );
    assert_eq!(f.captured().len(), 1);
    drop(f);
    let f = Fixture::with_store(SqliteStore::open(&path).unwrap()).await;
    let session = ensure_session(&f.state, SESSION).await.unwrap();
    let readback = f.get(SESSION).await;
    assert_eq!(readback["execution_required"], true);
    assert_eq!(readback["current_engine"], "codex");
    assert_eq!(f.get("second").await["execution_required"], false);
    let automatic = conversations::prepare_turn(
        &f.state,
        &session,
        conversations::prompt_request("continue", "autonomy", None),
        &Default::default(),
    )
    .await;
    assert!(matches!(automatic, Err(ServerError::Conflict(_))));
    assert!(f.captured().is_empty());
    let next = f.body(SESSION, "claude-code", "none", "new request").await;
    assert_eq!(
        f.run(&f.send(&next, "fresh").await).await["status"],
        "completed"
    );
    assert_eq!(f.captured()[0]["text"], json!(["new request"]));
    assert_eq!(f.get(SESSION).await["current_engine"], "claude-code");
    assert_eq!(
        f.request("sessions/session-a/runs", Some(next), "different-key")
            .await
            .0,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn persisted_execution_order_uses_admission_sequence_across_clock_changes() {
    let f = Fixture::new().await;
    let first = f.body(SESSION, "codex", "none", "first").await;
    let queued = f.send(&first, "first").await;
    let first_id = queued["id"].as_str().unwrap();
    assert_eq!(f.run(&queued).await["status"], "completed");
    let second = f.body(SESSION, "claude-code", "none", "second").await;
    let mut task = f.state.store.get_task(first_id).await.unwrap().unwrap();
    // Insert a synthetic second queue record with a clock behind the first.
    task.id = "earlier-wall-clock".into();
    task.created_at = "2020-01-01T00:00:00Z".into();
    task.updated_at = task.created_at.clone();
    task.status = "queued".into();
    task.completed_at = None;
    task.attempts = 0;
    task.prompt = "second".into();
    task.options_json = Some(second["options"].to_string());
    task.context.as_mut().unwrap()["runtime"] = json!("claude-code");
    f.state.store.enqueue_task(&task, None).await.unwrap();
    assert_eq!(f.get(SESSION).await["current_engine"], "claude-code");
    let previous = f
        .state
        .store
        .session_execution(SESSION, Some(&task.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(previous.0, first_id);
    assert_eq!(
        serde_json::from_str::<Value>(&previous.1).unwrap(),
        first["options"]["execution"]
    );
    assert_eq!(f.captured().len(), 1);
}

#[tokio::test]
async fn rejects_indirect_admission_without_creating_or_retargeting_a_session() {
    let f = Fixture::new().await;
    let body = f.body(SESSION, "codex", "none", "direct only").await;
    let indirect = json!({"agent_id":AGENT,"prompt":"discard","options":body["options"]});
    let (status, _) = f.request("tasks", Some(indirect), "").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 3);
    let first = f.send(&body, "direct").await;
    assert_eq!(f.run(&first).await["status"], "completed");
    let session = ensure_session(&f.state, SESSION).await.unwrap();
    let prepared = conversations::prepare_turn(
        &f.state,
        &session,
        conversations::prompt_request("background", "automation", None),
        &Default::default(),
    )
    .await;
    assert!(matches!(prepared, Err(ServerError::Conflict(_))));
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert_eq!(f.captured().len(), 1);
}

#[tokio::test]
async fn restricted_history_omits_untrusted_payloads_and_never_replays_from_another_session() {
    let f = Fixture::new().await;
    for (index, prompt) in [
        "<Think>private</Think>",
        "Authorization: Bearer synthetic",
        "data:image/png,fixture",
    ]
    .iter()
    .enumerate()
    {
        let b = f.body(SESSION, "claude-code", "none", prompt).await;
        let queued = f.send(&b, &format!("fixture-{index}")).await;
        assert_eq!(f.run(&queued).await["status"], "completed");
    }
    let b = f.body(SESSION, "codex", "recent", "check").await;
    let queued = f.send(&b, "check").await;
    assert_eq!(f.run(&queued).await["status"], "completed");
    let text = f.captured().last().unwrap()["text"]
        .to_string()
        .to_lowercase();
    assert!(
        !text.contains("private") && !text.contains("synthetic") && !text.contains("data:image")
    );
    let b = f.body("second", "codex", "recent", "separate").await;
    let (status, queued) = f.request("sessions/second/runs", Some(b), "separate").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(f.run(&queued).await["status"], "completed");
    assert_eq!(f.captured().last().unwrap()["text"], json!(["separate"]));
}

#[tokio::test]
async fn claude_definitive_error_fails_turn_without_reconciliation() {
    let f = Fixture::new().await;
    std::fs::write(f.root.path().join("scenario"), "provider_error").unwrap();
    let body = f.body(SESSION, "claude-code", "none", "fail cleanly").await;
    let first = f.send(&body, "fail").await;
    let run = f.run(&first).await;
    assert_eq!(run["status"], "failed");
    assert_eq!(run["needs_reconciliation"], false);
    let events = f.state.store.event_page(SESSION, None, -1).await.unwrap();
    assert_eq!(run["error"], "Provider turn failed");
    for kind in ["prompt.provider_failed", "prompt.failed"] {
        let event = events
            .iter()
            .find(|event| event.event_type == kind)
            .unwrap();
        assert_eq!(event.data["error"], run["error"]);
    }
    assert!(!json!([run, events]).to_string().contains("private-input"));

    std::fs::remove_file(f.root.path().join("scenario")).unwrap();
    let body = f.body(SESSION, "claude-code", "none", "recover").await;
    let second = f.send(&body, "recover").await;
    assert_eq!(f.run(&second).await["status"], "completed");
}

#[tokio::test]
async fn selected_turn_skips_workspace_binding_and_keeps_revision() {
    let f = Fixture::new().await;
    let project_dir = f.root.path().join("active-project");
    std::fs::create_dir_all(&project_dir).unwrap();
    let project_path =
        crate::automation_mcp::validated_directory(&f.state, AGENT, project_dir.to_str().unwrap())
            .unwrap();
    let project_id = crate::automation_mcp::local_project_id(&project_path);
    let workspace = personal::workspace_root(&f.state, AGENT);
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(
        workspace.join("projects.json"),
        json!({
            "active_project_id": project_id,
            "projects": [{
                "id": project_id,
                "name": "Active Project",
                "kind": "local_workspace",
                "path": project_path,
                "source": "test"
            }]
        })
        .to_string(),
    )
    .unwrap();

    f.state
        .store
        .upsert_session(&SessionRecord {
            id: "unbound".into(),
            agent_id: AGENT.into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();

    // Control: ordinary workspace resolution binds the active project for this session.
    let control = f
        .state
        .session_workspace("unbound", AGENT, None)
        .await
        .unwrap();
    assert!(control.bound);
    assert_eq!(control.selected.as_deref(), Some(project_id.as_str()));
    assert_eq!(control.cwd.as_deref(), Some(project_path.as_str()));

    let (before_revision, _) = crate::load_session_threads_meta(&f.state).await.unwrap();
    let body = f
        .body("unbound", "claude-code", "none", "no workspace pin")
        .await;
    let (status, queued) = f.request("sessions/unbound/runs", Some(body), "pin").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(f.run(&queued).await["status"], "completed");
    let task = f
        .state
        .store
        .get_task(queued["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.execution_dir, None);
    let (after_revision, meta) = crate::load_session_threads_meta(&f.state).await.unwrap();
    assert!(meta["unbound"]["project_id"].is_null());
    assert!(meta["unbound"]["project_dir"].is_null());
    assert_eq!(after_revision, before_revision);
}
