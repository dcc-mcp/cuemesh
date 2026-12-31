use super::*;
use crate::{context_recall::tests as history, router};
use axum::{
    body::{to_bytes, Body},
    routing::get,
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use chrono::Utc;
use http::{request::Builder, Request, StatusCode};
use p256::{
    ecdsa::{signature::Signer, Signature, SigningKey},
    elliptic_curve::Generate,
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    RwLock,
};
use tower::ServiceExt;

mod lifecycle;
mod tenants;
mod validation;

const ME: &str = "/api/v1/accounts/me";
const MEMORY: &str = "/api/v1/personal/maya/memory/records";
const OWNER: &str = "owner-fixture";

struct Key {
    kid: &'static str,
    signing: SigningKey,
}

impl Key {
    fn new(kid: &'static str) -> Self {
        Self {
            kid,
            signing: SigningKey::generate(),
        }
    }

    fn jwk(&self) -> Value {
        let point = self.signing.verifying_key().to_sec1_point(false);
        json!({
            "kty":"EC", "crv":"P-256", "kid":self.kid, "alg":"ES256",
            "use":"sig", "key_ops":["verify"],
            "x":B64.encode(point.x().unwrap()), "y":B64.encode(point.y().unwrap())
        })
    }

    fn issue(&self, claims: &Value) -> String {
        self.sign(&json!({"alg":"ES256","kid":self.kid,"typ":"JWT"}), claims)
    }

    fn sign(&self, header: &Value, claims: &Value) -> String {
        let data = format!(
            "{}.{}",
            B64.encode(header.to_string()),
            B64.encode(claims.to_string())
        );
        let signature: Signature = self.signing.sign(data.as_bytes());
        format!("{data}.{}", B64.encode(signature.to_bytes()))
    }
}

/// A real local JWKS endpoint. A failed assertion also tears down its listener.
struct Issuer {
    url: String,
    response: Arc<RwLock<(StatusCode, Value)>>,
    hits: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Issuer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Issuer {
    async fn start(key: &Key) -> Self {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", socket.local_addr().unwrap());
        let response = Arc::new(RwLock::new((StatusCode::OK, json!({"keys":[key.jwk()]}))));
        let hits = Arc::new(AtomicUsize::new(0));
        let reply = response.clone();
        let count = hits.clone();
        let app = Router::new().route(
            "/keys",
            get(move |headers: HeaderMap| {
                count.fetch_add(1, Ordering::SeqCst);
                let (status, value) = reply.read().unwrap().clone();
                async move {
                    assert!(!headers.contains_key(header::AUTHORIZATION));
                    assert!(!headers.contains_key(header::COOKIE));
                    (status, Json(value))
                }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
        Self {
            url,
            response,
            hits,
            task,
        }
    }

    fn publish(&self, status: StatusCode, response: Value) {
        *self.response.write().unwrap() = (status, response);
    }

    fn requests(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

fn policy(issuer: &Issuer) -> Value {
    json!({
        "providers":[{
            "id":"company", "kind":"oidc_jwt", "issuer":issuer.url,
            "audience":"cuemesh", "jwks_url":format!("{}/keys", issuer.url),
            "jwks_ttl_seconds":60, "algorithms":["ES256"],
            "claim_roles":[{"claim":"/groups","value":"artists","role":"designer"},
                           {"claim":"/realm_access/roles","value":"lead","role":"reviewer"}]
        }],
        "mappings":[{
            "provider":"company", "issuer":issuer.url, "external_subject":"id-7",
            "account_id":"alice", "tenant_id":"studio", "workspace_id":"lighting",
            "roles":["artist"], "enabled":true
        }]
    })
}

fn claims(issuer: &Issuer) -> Value {
    let now = Utc::now().timestamp();
    json!({
        "iss": issuer.url, "sub":"id-7", "aud":["other","cuemesh"],
        "exp": now+900, "iat":now-5, "nbf":now-10,
        "account_id":"default", "tenant_id":"bob", "workspace_id":"other",
        "roles":["admin","owner"], "scopes":["*"], "admin":true,
        "groups":["artists","owner"], "realm_access":{"roles":"lead"}
    })
}

struct Fixture {
    app: Router,
    state: AppState,
    key: Key,
    issuer: Issuer,
    file: PathBuf,
    alice: String,
    bob: String,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_state(history::state().await).await
    }

    async fn with_state(base: AppState) -> Self {
        let key = Key::new("one");
        let issuer = Issuer::start(&key).await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("identity.json");
        std::fs::write(&file, policy(&issuer).to_string()).unwrap();
        let state = base
            .with_personal_directory(dir.path().join("personal"))
            .with_accounts_directory(dir.path().join("accounts"))
            .with_identity_file(file.clone())
            .unwrap();
        let (_, alice) = state
            .accounts
            .create_account("alice", None, Default::default(), false)
            .unwrap();
        let (_, bob) = state
            .accounts
            .create_account("bob", None, Default::default(), false)
            .unwrap();
        let app = router(state.clone());
        Self {
            app,
            state,
            key,
            issuer,
            file,
            alice,
            bob,
            _dir: dir,
        }
    }

    fn configure(&self, next: &Value) {
        std::fs::write(&self.file, next.to_string()).unwrap();
    }

    fn jwt(&self) -> String {
        self.key.issue(&claims(&self.issuer))
    }

    async fn seed(&self) {
        for id in ["default", "alice", "bob"] {
            let state = self.state.for_account_id(id).await.unwrap();
            history::session(&state, "personal_maya", "maya").await;
            history::session(&state, id, "maya").await;
            history::message(
                &state,
                "personal_maya",
                "m1",
                "user",
                &format!("lighting {id}private"),
            )
            .await;
        }
    }
}

async fn call(app: &Router, request: Builder, body: Option<Value>, status: StatusCode) -> Value {
    let request = match body {
        Some(data) => request
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(data.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let path = request.uri().path().to_owned();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), status, "{path}");
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

fn bearer(request: Builder, token: &str) -> Builder {
    request.header(header::AUTHORIZATION, format!("Bearer {token}"))
}

async fn read(app: &Router, path: &str, token: &str, status: StatusCode) -> Value {
    call(app, bearer(Request::get(path), token), None, status).await
}

#[tokio::test]
async fn only_the_server_mapping_selects_the_account_and_roles() {
    let f = Fixture::new().await;
    f.seed().await;
    let jwt = f.jwt();
    let spoof = |path| {
        bearer(Request::get(path), &jwt)
            .header("x-cuemesh-tenant-id", "bob")
            .header("x-cuemesh-account-id", "default")
            .header("x-cuemesh-user-id", "owner")
            .header("x-cuemesh-workspace-id", "forged")
    };
    let me = call(&f.app, spoof(ME), None, StatusCode::OK).await;
    assert_eq!(
        me,
        json!({
            "account_id":"alice", "subject_id":"account:alice",
            "tenant_id":"studio", "workspace_id":"lighting",
            "auth_method":"oidc_jwt", "roles":["account-user","artist","designer","reviewer"],
            "scopes":["account:read","account:write"]
        })
    );
    for path in [
        "/api/v1/accounts",
        "/api/v1/backups",
        "/api/v1/inbox",
        "/api/v1/personal/maya/github/status",
        "/api/v1/personal/maya/wechat/installations",
        "/api/v1/personal/maya/watchers",
        "/api/v1/sessions/personal_maya/images/secret",
    ] {
        read(&f.app, path, &jwt, StatusCode::FORBIDDEN).await;
    }
    call(
        &f.app,
        bearer(Request::post("/api/v1/approvals/other"), &jwt),
        Some(json!({"decision":"allow","account_id":"bob"})),
        StatusCode::FORBIDDEN,
    )
    .await;
    let list = call(&f.app, spoof("/api/v1/sessions"), None, StatusCode::OK).await;
    let ids: Vec<_> = list["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&"alice") && ids.contains(&"personal_maya"));
    for id in ["bob", "default"] {
        read(
            &f.app,
            &format!("/api/v1/sessions/{id}"),
            &jwt,
            StatusCode::NOT_FOUND,
        )
        .await;
    }
    for path in [
        "/api/v1/sessions/personal_maya/messages",
        "/api/v1/contexts/search?q=lighting",
        "/api/v1/contexts/maya/personal_maya/records/m1",
        "/api/v1/personal/maya/memory/recall?q=lighting",
        "/api/v1/personal/maya/memory/read?from_seq=0&to_seq=20",
    ] {
        let response = call(&f.app, spoof(path), None, StatusCode::OK)
            .await
            .to_string();
        assert!(response.contains("aliceprivate"), "{path} {response}");
        assert!(!response.contains("bobprivate") && !response.contains("defaultprivate"));
    }
    let query = json!({"sql":"SELECT content FROM messages","tenant_id":"bob","user_id":"owner","account_id":"default"});
    let result = call(
        &f.app,
        bearer(Request::post("/api/v1/personal/maya/memory/query"), &jwt),
        Some(query),
        StatusCode::OK,
    )
    .await
    .to_string();
    assert!(
        result.contains("aliceprivate")
            && !result.contains("bobprivate")
            && !result.contains("defaultprivate")
    );
    assert_eq!(f.issuer.requests(), 1);
}

#[tokio::test]
async fn loopback_http_checks_the_mapping_again_on_a_reused_connection() {
    let f = Fixture::new().await;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/api/v1/personal/maya/memory",
        socket.local_addr().unwrap()
    );
    let app = f.app.clone();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let jwt = f.jwt();
    let send = || client.get(&url).bearer_auth(&jwt).send();
    let exercise = async {
        let response = send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let memory = response.json::<Value>().await.unwrap();
        assert!(memory["federation"].is_null());
        assert!(!memory.to_string().contains("pairing_token"));
        let user = f.state.for_account_id("alice").await.unwrap();
        let workspace = crate::personal::workspace_root(&user, "maya");
        assert_eq!(
            memory["workspace_path"],
            workspace.to_string_lossy().as_ref()
        );
        assert!(!workspace.join("federation.json").exists());
        let mut config = policy(&f.issuer);
        config["mappings"][0]["enabled"] = json!(false);
        f.configure(&config);
        assert_eq!(send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    };
    tokio::select! {
        result = async move { axum::serve(socket, app).await } => panic!("HTTP listener stopped: {result:?}"),
        () = exercise => {}
    }
}

#[tokio::test]
async fn retained_memory_is_shared_only_with_credentials_for_the_same_account() {
    let f = Fixture::new().await;
    let mut config = policy(&f.issuer);
    let mut second = config["mappings"][0].clone();
    second["external_subject"] = json!("id-8");
    second["account_id"] = json!("bob");
    config["mappings"].as_array_mut().unwrap().push(second);
    f.configure(&config);
    let jwt = f.jwt();
    let mut other = claims(&f.issuer);
    other["sub"] = json!("id-8");
    let bob = f.key.issue(&other);
    for (token, label) in [(&jwt, "alice"), (&bob, "bob")] {
        let write =
            json!({"op":"write","source":"task-1","text":format!("lighting {label}retained")});
        call(
            &f.app,
            bearer(Request::post(MEMORY), token),
            Some(write),
            StatusCode::OK,
        )
        .await;
    }
    for (token, label) in [(&jwt, "alice"), (&bob, "bob")] {
        let search = json!({"op":"search","query":"lighting"});
        let result = call(
            &f.app,
            bearer(Request::post(MEMORY), token),
            Some(search),
            StatusCode::OK,
        )
        .await;
        assert_eq!(result["hits"].as_array().unwrap().len(), 1);
        assert_eq!(
            result["hits"][0]["text"],
            format!("lighting {label}retained")
        );
    }
    for (token, own, other) in [
        (&jwt, "aliceretained", "bobretained"),
        (&f.alice, "aliceretained", "bobretained"),
        (&f.bob, "bobretained", "aliceretained"),
    ] {
        let results = read(
            &f.app,
            "/api/v1/contexts/search?scope=memory&clientId=maya&q=lighting",
            token,
            StatusCode::OK,
        )
        .await;
        assert_eq!(results["count"], 1);
        assert!(results.to_string().contains(own));
        assert!(!results.to_string().contains(other));
    }
}
