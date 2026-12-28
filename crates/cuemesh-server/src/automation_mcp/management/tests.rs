//! Exercise the router, durable admission, lease and RPC dispatcher. The
//! availability check only inspects file metadata. No worker is started.
use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use std::fs;
use tower::ServiceExt;

mod bot_profiles;
mod embedded_host;
mod project_api;

const OWNER: &str = "fixture-owner";
const PROJECTS: &str = "/api/v1/personal/buddy/projects";
const AGENTS: &str = "/api/v1/agents";

struct Fixture {
    app: Router,
    state: AppState,
    root: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let executable = std::env::current_exe().unwrap();
        let manifest_dir = home.join("manifests");
        fs::create_dir(&manifest_dir).unwrap();
        let agents = json!([
            {"id":"buddy","type":"generic","name":"Main Agent","role":"lead",
                "entrypoints":{"acp":{"protocol":"codex-app-server","command":[executable]}},
                "capabilities":{"sessions":"supported","acp":"supported","mcp":"unsupported"}},
            {"id":"worker","type":"generic","role":"worker","name":"Worker",
                "instructions":"private fixture instructions",
                "entrypoints":{"acp":{"command":[executable],"protocol":"claude-cli",
                    "permission_mode":"bypassPermissions","leader_memory":true,"env":{"EXAMPLE":"fixture-only"}}},
                "capabilities":{"sessions":"supported","acp":"supported","mcp":"unsupported"}},
            {"id":"model","type":"model-api","entrypoints":{"model":{
                "base_url":"https://models.example.invalid/v1","model":"configured-model"}}},
            {"id":"off","type":"generic","enabled":false,
                "entrypoints":{"acp":{"command":[executable]}},"capabilities":{"acp":"supported"}},
            {"id":"missing","type":"generic","entrypoints":{"acp":{"command":[home.join("absent")]}},
                "capabilities":{"acp":"supported"}},
            {"id":"no-chat","type":"generic"}
        ]);
        let set = ManifestSet {
            team: cuemesh_manifest::TeamManifest {
                agents: serde_json::from_value(agents).unwrap(),
                ..Default::default()
            },
            files: vec![],
        };
        let policy = home.join("policy.json");
        fs::write(&policy, "{}").unwrap();
        let store = Arc::new(SqliteStore::open(&home.join("state.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(set),
            store,
            "local",
            "127.0.0.1:0",
            Some(OWNER.into()),
        )
        .unwrap()
        .with_manifest_directory(manifest_dir)
        .with_accounts_directory(home.join("accounts"))
        .with_personal_directory(home.join("personal"))
        .with_runtimes_directory(home.join("runtimes"))
        .with_artifact_directory(home.join("artifacts"))
        .with_resource_policy(policy)
        .unwrap();
        Self {
            app: router(state.clone()),
            state,
            root,
        }
    }

    fn policy(&self, policy: Value) {
        fs::write(self.root.path().join("policy.json"), policy.to_string()).unwrap();
    }

    async fn http(&self, path: &str, body: Value, expected: StatusCode) -> Value {
        request(&self.app, path, Some(OWNER), body, expected).await
    }

    async fn claim(&self) -> Scope {
        let task = self
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(300), "fixture")
            .await
            .unwrap()
            .unwrap();
        Scope {
            state: deployment::for_attempt(&self.state, &task).await.unwrap(),
            agent: task.agent_id,
            run: task.id,
            session_id: task.session_id,
            lease_generation: task.lease_generation,
            active: Arc::new(AtomicBool::new(true)),
            session_meta: Arc::new(std::sync::Mutex::new(SessionMeta::default())),
        }
    }

    async fn lead(&self) -> Scope {
        self.http(
            "/api/v1/personal/buddy/runs",
            json!({"content":"Prepare a project"}),
            StatusCode::ACCEPTED,
        )
        .await;
        self.claim().await
    }
}

async fn request(
    app: &Router,
    path: &str,
    credential: Option<&str>,
    body: Value,
    expected: StatusCode,
) -> Value {
    let mut builder = if body.is_null() {
        Request::get(path)
    } else {
        Request::post(path)
    };
    if let Some(value) = credential {
        builder = if value.contains('=') {
            builder
                .header(header::COOKIE, value)
                .header("sec-fetch-site", "same-origin")
        } else {
            builder.header(header::AUTHORIZATION, format!("Bearer {value}"))
        };
    }
    let response = app
        .clone()
        .oneshot(
            builder
                .header(header::CONTENT_TYPE, "application/json")
                .body(if body.is_null() {
                    Body::empty()
                } else {
                    Body::from(body.to_string())
                })
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    if status.is_success() && path.contains("/projects") {
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
    }
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        status,
        expected,
        "{path} {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn cookie(app: &Router) -> String {
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/web-auth")
                .header("sec-fetch-site", "same-origin")
                .header("x-cuemesh-token", OWNER)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

async fn invoke(scope: &Scope, method: &str, params: Value) -> Value {
    let req = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
    let response = rpc(State(scope.clone()), HeaderMap::new(), Json(req))
        .await
        .into_response();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 512 * 1024).await.unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}

async fn call(scope: &Scope, name: &str, args: Value, error: bool) -> Value {
    let result = invoke(scope, "tools/call", json!({"name":name,"arguments":args})).await;
    assert_eq!(result["isError"], error, "{name} {result}");
    let payload = result["content"][0]["text"].as_str().unwrap();
    if error {
        json!(payload)
    } else {
        serde_json::from_str(payload).unwrap()
    }
}
