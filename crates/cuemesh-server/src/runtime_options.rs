//! Internal adapter boundary for managed session configuration. HTTP handlers
//! own session identity, locking and caching; adapters own protocol validation,
//! acknowledgement and persistence. This is not an external plugin ABI.
use super::*;
use futures_util::future::BoxFuture;
pub(super) mod catalog;

pub(super) struct Context<'a> {
    pub state: &'a AppState,
    pub agent: &'a cuemesh_manifest::AgentManifest,
    pub session: &'a str,
    pub entry: &'a cuemesh_manifest::Entrypoint,
    pub runtime: &'a mut session_runtime::RuntimeSession,
    pub update: Option<session_runtime::SetAcpOption>,
}

pub(super) trait Adapter: Send + Sync {
    fn matches(
        &self,
        agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> bool;
    fn options<'a>(&'a self, context: Context<'a>) -> BoxFuture<'a, Result<Value, ServerError>>;
    fn confirmation(&self) -> Arc<dyn session_runtime::OptionConfirmation> {
        Arc::new(session_runtime::ExactConfirmation)
    }
}

#[derive(Clone)]
pub(super) struct Registry(Vec<Arc<dyn Adapter>>);

impl Default for Registry {
    fn default() -> Self {
        // Specific protocols precede the generic ACP transport.
        Self(vec![
            Arc::new(NativeCodex),
            Arc::new(codebuddy_acp::CodeBuddy),
            Arc::new(StdioAcp),
        ])
    }
}

impl Registry {
    pub(super) fn resolve(
        &self,
        agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Option<Arc<dyn Adapter>> {
        self.0
            .iter()
            .find(|adapter| adapter.matches(agent, entry))
            .cloned()
    }

    pub(super) fn confirmation(
        &self,
        agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Arc<dyn session_runtime::OptionConfirmation> {
        self.resolve(agent, entry)
            .map(|adapter| adapter.confirmation())
            .unwrap_or_else(|| Arc::new(session_runtime::ExactConfirmation))
    }
}

struct NativeCodex;

impl Adapter for NativeCodex {
    fn matches(
        &self,
        _agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> bool {
        codex_app_server::matches(entry)
    }

    fn options<'a>(&'a self, context: Context<'a>) -> BoxFuture<'a, Result<Value, ServerError>> {
        Box::pin(async move {
            codex_app_server::session_options(
                context.state,
                context.session,
                context.entry,
                context.update.as_ref(),
            )
            .await
        })
    }
}

struct StdioAcp;

impl Adapter for StdioAcp {
    fn matches(
        &self,
        _agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> bool {
        session_runtime::managed_stdio(entry)
    }

    fn options<'a>(&'a self, context: Context<'a>) -> BoxFuture<'a, Result<Value, ServerError>> {
        Box::pin(session_runtime::stdio_options(context))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::SqliteStore;
    use tower::ServiceExt;

    struct Fixture;

    impl Adapter for Fixture {
        fn matches(
            &self,
            _agent: &cuemesh_manifest::AgentManifest,
            entry: &cuemesh_manifest::Entrypoint,
        ) -> bool {
            entry.extra.get("protocol").and_then(Value::as_str) == Some("fixture-options")
        }

        fn options<'a>(
            &'a self,
            context: Context<'a>,
        ) -> BoxFuture<'a, Result<Value, ServerError>> {
            Box::pin(async move {
                let key = format!("session:{}:fixture", context.session);
                let (revision, mut value) = context.state.store.settings(&key).await?;
                if let Some(option) = context.update {
                    if option.config_id != "model"
                        || !["alpha", "beta"].contains(&option.value.as_str())
                    {
                        return Err(ServerError::InvalidRequest(
                            "Unadvertised fixture option".into(),
                        ));
                    }
                    value = json!({"model":option.value});
                    context
                        .state
                        .store
                        .merge_settings(&key, revision, value.clone())
                        .await?;
                }
                Ok(json!({"configOptions":[{"id":"model", "type":"select",
                    "currentValue":value["model"].as_str().unwrap_or("alpha"),
                    "options":[{"value":"alpha"},{"value":"beta"}]}]}))
            })
        }
    }

    async fn request(app: &Router, id: &str, body: Option<Value>) -> (StatusCode, Value) {
        let mut request = Request::builder().uri(format!("/api/v1/sessions/{id}/acp-options"));
        let body = if let Some(body) = body {
            request = request
                .method("PUT")
                .header("content-type", "application/json");
            Body::from(body.to_string())
        } else {
            Body::empty()
        };
        let response = app
            .clone()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn new_adapter_uses_the_same_route_and_session_guards() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("fixture.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: fixture}
agents:
  - id: fixture
    type: generic
    entrypoints:
      acp: {command: [unused-fixture], protocol: fixture-options}
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state =
            AppState::new(directory, store.clone(), "local", "127.0.0.1:7474", None).unwrap();
        state.runtime_options.0.insert(0, Arc::new(Fixture));
        let app = router(state.clone());
        let mut ids = Vec::new();
        for _ in 0..2 {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/sessions")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"agent_id":"fixture"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let bytes = axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            ids.push(
                serde_json::from_slice::<Value>(&bytes).unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        let selected = json!({"configId":"model","value":"beta"});
        assert_eq!(
            request(&app, &ids[0], Some(selected.clone())).await.0,
            StatusCode::OK
        );
        assert_eq!(
            request(&app, &ids[0], None).await.1["configOptions"][0]["currentValue"],
            "beta"
        );
        assert_eq!(
            request(&app, &ids[1], None).await.1["configOptions"][0]["currentValue"],
            "alpha"
        );
        assert_eq!(
            request(
                &app,
                &ids[0],
                Some(json!({"configId":"model","value":"missing"}))
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let handle = state.runtime_sessions.get(&ids[0]).await;
        let guard = handle.session.lock().await;
        assert_eq!(
            request(&app, &ids[0], Some(selected)).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            request(&app, &ids[0], None).await.1["configOptions"][0]["currentValue"],
            "beta"
        );
        drop(guard);
        assert_eq!(
            request(&app, "missing", None).await.0,
            StatusCode::NOT_FOUND
        );
        let mut restarted = AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:7474",
            None,
        )
        .unwrap();
        restarted.runtime_options.0.insert(0, Arc::new(Fixture));
        let restarted = router(restarted);
        assert_eq!(
            request(&restarted, &ids[0], None).await.1["configOptions"][0]["currentValue"],
            "beta"
        );
    }
}
