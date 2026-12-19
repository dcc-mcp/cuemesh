use super::*;
use crate::gateway::usage::{Attempt, AttemptMeta};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Hit {
    pub id: String,
    pub text: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    scope: String,
    instance: String,
    hits: Vec<Hit>,
    ok: bool,
}

impl ScopedMemory<'_> {
    pub(super) async fn call(&self, b: &Binding, op: Op, args: Value) -> Result<Vec<Hit>> {
        let token = crate::model_api::resolve_env_secret(&self.state.scope, &b.token_env)
            .ok_or_else(unavailable)?;
        let scope = self.ledger().namespace;
        let payload =
            serde_json::to_vec(&json!({"scope":scope,"instance":b.instance,"op":op,"args":args}))?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .map_err(|_| unavailable())?;
        let request = client
            .post(format!("http://127.0.0.1:{}/v1/memory", b.port))
            .bearer_auth(token)
            .header("content-type", "application/json");
        let mut attempt = Attempt::start(
            self.state,
            AttemptMeta {
                app: if self.kind == Namespace::Agent {
                    "personal"
                } else {
                    "super-agent"
                }
                .into(),
                tenant: self.state.account_id.clone(),
                workspace: scope.clone(),
                source: "memory".into(),
                service: b.instance.clone(),
                agent_id: scope.clone(),
                route: format!("memory.{}", json!(op).as_str().unwrap_or_default()),
                ..Default::default()
            },
        )
        .map_err(|_| unavailable())?;
        attempt.input_bytes(payload.len());
        let result = async {
            let mut response = request
                .body(payload)
                .send()
                .await
                .map_err(|_| unavailable())?;
            if !response.status().is_success() {
                return Err(unavailable());
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
                attempt.output_bytes(chunk.len());
                if bytes.len() + chunk.len() > 512 * 1024 {
                    return Err(unavailable());
                }
                bytes.extend_from_slice(&chunk);
            }
            let reply: Reply = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
            if !reply.ok
                || reply.scope != scope
                || reply.instance != b.instance
                || reply.hits.len() > 50
                || (matches!(op, Op::Forget | Op::Write) && !reply.hits.is_empty())
            {
                return Err(unavailable());
            }
            Ok(reply.hits)
        }
        .await;
        attempt.finish(result.is_ok()).await;
        result
    }
}
