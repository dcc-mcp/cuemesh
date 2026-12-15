//! Local, per-bot OpenMausBot Bot API. A paired desktop session has broader
//! privileges and is never needed by this client.
use reqwest::{redirect::Policy, Client, RequestBuilder, StatusCode, Url};
use serde_json::{json, Value};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Unauthorized,
    Transport,
    InvalidResponse,
    Rejected(u16),
}

pub enum Answer {
    Complete {
        thread: String,
        reply: String,
    },
    Pending {
        thread: String,
        approval: bool,
        delay: Duration,
    },
}

pub struct BotApi {
    client: Client,
    endpoint: Url,
    key: String,
}

fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn local_endpoint(raw: &str) -> Result<Url, Error> {
    let mut url = Url::parse(raw.trim()).map_err(|_| Error::Configuration)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url
            .host_str()
            .is_some_and(cuemesh_manifest::is_loopback_host)
    {
        return Err(Error::Configuration);
    }
    if url.host_str() == Some("localhost") {
        url.set_host(Some("127.0.0.1"))
            .map_err(|_| Error::Configuration)?;
    }
    let path = url.path().trim_end_matches('/');
    if !path
        .strip_prefix("/hooks/api/bots/")
        .and_then(|p| p.strip_suffix("/messages"))
        .is_some_and(valid_id)
    {
        return Err(Error::Configuration);
    }
    let path = path.to_owned();
    url.set_path(&path);
    Ok(url)
}

impl BotApi {
    pub fn configured(url: &str, key: &str) -> bool {
        Self::validate(url, key).is_ok()
    }

    fn validate(url: &str, key: &str) -> Result<Url, Error> {
        if key.trim().is_empty() || !key.trim().bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Error::Configuration);
        }
        local_endpoint(url)
    }

    pub fn new(url: &str, key: String) -> Result<Self, Error> {
        let endpoint = Self::validate(url, &key)?;
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(4))
            .build()
            .map_err(|_| Error::Transport)?;
        Ok(Self {
            client,
            endpoint,
            key: key.trim().to_owned(),
        })
    }

    fn read(&self, thread: &str) -> RequestBuilder {
        self.client
            .get(self.endpoint.clone())
            .query(&[("thread", thread)])
            .timeout(Duration::from_secs(8))
    }

    async fn request(
        &self,
        request: RequestBuilder,
    ) -> Result<(StatusCode, Value, Duration), Error> {
        let mut response = request
            .bearer_auth(&self.key)
            .send()
            .await
            .map_err(|_| Error::Transport)?;
        let status = response.status();
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => return Err(Error::Unauthorized),
            StatusCode::OK | StatusCode::ACCEPTED | StatusCode::NOT_FOUND => {}
            _ => return Err(Error::Rejected(status.as_u16())),
        }
        let seconds = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(7);
        let mut bytes = Vec::new();
        while let Some(part) = response.chunk().await.map_err(|_| Error::Transport)? {
            if bytes.len() + part.len() > 1_000_000 {
                return Err(Error::InvalidResponse);
            }
            bytes.extend_from_slice(&part);
        }
        let body = serde_json::from_slice(&bytes).map_err(|_| Error::InvalidResponse)?;
        Ok((status, body, Duration::from_secs(seconds.clamp(1, 300))))
    }

    /// The upstream key check reads a random nonexistent thread. Only this
    /// specific 404 means the key was accepted. A generic proxy 404 does not.
    pub async fn check(&self) -> Result<(), Error> {
        let (status, body, _) = self
            .request(self.read(&format!("omb-check-{}", Uuid::new_v4())))
            .await?;
        if status == StatusCode::NOT_FOUND && body["error"] == "no such thread" {
            Ok(())
        } else {
            Err(Error::InvalidResponse)
        }
    }

    pub async fn send(&self, message: &str, thread: Option<&str>) -> Result<Answer, Error> {
        let mut body = json!({"message": message, "wait": 50});
        if let Some(id) = thread {
            body["thread"] = json!(id);
        }
        let request = self
            .client
            .post(self.endpoint.clone())
            .timeout(Duration::from_secs(60))
            .json(&body);
        self.answer(request, thread).await
    }

    pub async fn poll(&self, thread: &str) -> Result<Answer, Error> {
        self.answer(self.read(thread), Some(thread)).await
    }

    async fn answer(
        &self,
        request: RequestBuilder,
        expected: Option<&str>,
    ) -> Result<Answer, Error> {
        let (status, body, delay) = self.request(request).await?;
        let thread = body["thread"]
            .as_str()
            .filter(|id| valid_id(id) && expected.is_none_or(|prior| prior == *id))
            .ok_or(Error::InvalidResponse)?
            .to_owned();
        match status {
            StatusCode::OK => {
                let reply = body["reply"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or(Error::InvalidResponse)?
                    .replace(&self.key, "[redacted]");
                Ok(Answer::Complete { thread, reply })
            }
            StatusCode::ACCEPTED
                if matches!(body["status"].as_str(), Some("working" | "needs_approval")) =>
            {
                Ok(Answer::Pending {
                    thread,
                    approval: body["status"] == "needs_approval",
                    delay,
                })
            }
            _ => Err(Error::InvalidResponse),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_local_bot_message_urls_accept_credentials() {
        let route = "/hooks/api/bots/foo-01/messages";
        for base in ["http://127.0.0.1:8799", "https://[::1]", "http://localhost"] {
            assert!(BotApi::configured(&format!("{base}{route}"), "test-key"));
        }
        for base in [
            "https://example.org",
            "http://127.0.0.1.evil",
            "http://user@localhost",
            "file://localhost",
        ] {
            assert!(!BotApi::configured(&format!("{base}{route}"), "test-key"));
        }
        for path in [
            "/",
            "/hooks/api/bots/x%2Fy/messages",
            "/hooks/api/bots/x/messages?thread=a",
            "/api/bots/x",
        ] {
            assert!(!BotApi::configured(
                &format!("http://localhost{path}"),
                "test-key"
            ));
        }
        assert!(!BotApi::configured(
            &format!("http://localhost{route}"),
            "  "
        ));
    }
}
