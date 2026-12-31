//! Native WebRTC signaling for a trusted local peer. The embedding host
//! qualifies the peer and pins one voice model before constructing the router.
//! This is a separate, explicitly selected transport, never an auto fallback.
use super::*;
use std::net::SocketAddr;

const PROVIDER: &str = "local-webrtc";
const MAX_ANSWER_BYTES: usize = 64 * 1024;
const SIGNALING_TIMEOUT: Duration = Duration::from_secs(10);

struct LocalWebRtc {
    fallback: Arc<dyn LiveCallBackend>,
    client: reqwest::Client,
    address: SocketAddr,
    capability: LiveVideoCapabilityEntry,
}

impl AppState {
    /// Register one independently qualified H.264 peer for this account.
    /// The host must own the loopback listener and verify the effective
    /// limits, model input and stop behavior before advertising the tuple.
    /// This does not discover a provider, grant consent or open a device.
    pub fn with_verified_local_webrtc(
        mut self,
        address: SocketAddr,
        voice_model: &str,
        limits: LiveVideoLimits,
    ) -> Result<Self, LiveCallError> {
        if !address.ip().is_loopback()
            || address.port() == 0
            || !limits.valid()
            || voice_model.is_empty()
            || voice_model.len() > 128
            || voice_model.eq_ignore_ascii_case("auto")
            || voice_model.eq_ignore_ascii_case("default")
            || !voice_model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(LiveCallError::ProviderMisconfigured(
                "local-webrtc requires a loopback address, a voice model alias and positive limits"
                    .into(),
            ));
        }
        let scope = Arc::get_mut(&mut self.scope).ok_or_else(|| {
            LiveCallError::ProviderMisconfigured(
                "register the peer before sharing server state".into(),
            )
        })?;
        let fallback = scope.live_calls.backend.clone();
        if fallback.live_video_capabilities().is_some_and(|cfg| {
            cfg.version != LIVE_VIDEO_VERSION
                || cfg
                    .capabilities
                    .iter()
                    .any(|c| c.provider.eq_ignore_ascii_case(PROVIDER))
        }) {
            return Err(LiveCallError::ProviderMisconfigured(
                "incompatible or duplicate local-webrtc registration".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(SIGNALING_TIMEOUT)
            .build()
            .map_err(|_| {
                LiveCallError::ProviderMisconfigured("local signaling is unavailable".into())
            })?;
        scope.live_calls.backend = Arc::new(LocalWebRtc {
            fallback,
            client,
            address,
            capability: LiveVideoCapabilityEntry {
                provider: PROVIDER.into(),
                voice_model: voice_model.to_owned(),
                transport: "webrtc".into(),
                mode: LiveVideoMode::WebrtcVideo,
                verified: true,
                verified_codecs: vec!["H264".into()],
                limits: Some(limits),
                unavailable_reasons: vec![],
            },
        });
        Ok(self)
    }
}

impl LiveCallBackend for LocalWebRtc {
    fn live_video_capabilities(&self) -> Option<LiveVideoConfigV1> {
        let mut config =
            self.fallback
                .live_video_capabilities()
                .unwrap_or_else(|| LiveVideoConfigV1 {
                    version: LIVE_VIDEO_VERSION,
                    capabilities: vec![],
                });
        config.capabilities.push(self.capability.clone());
        Some(config)
    }

    fn prewarm<'a>(
        &'a self,
        req: PrewarmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<bool, LiveCallError>> + Send + 'a>> {
        self.fallback.prewarm(req)
    }

    fn shutdown<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.fallback.shutdown()
    }

    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>> {
        if req.provider != PROVIDER {
            return self.fallback.negotiate(req);
        }
        Box::pin(async move {
            if !req
                .voice_model
                .as_deref()
                .is_some_and(|model| model.eq_ignore_ascii_case(&self.capability.voice_model))
            {
                return Err(LiveCallError::LiveVideoUnsupported(
                    "unknown local-webrtc voice model".into(),
                ));
            }
            // No local session, call, window, grant, prompt, or share identifiers
            // cross this boundary. Only the fixed alias and offer go to the peer.
            let handle = Arc::new(PeerHandle {
                client: self.client.clone(),
                resource: format!(
                    "http://{}/v1/webrtc/calls/{}",
                    self.address,
                    Uuid::new_v4().simple()
                ),
                closed: std::sync::atomic::AtomicBool::new(false),
            });
            let answer_sdp = match handle
                .exchange(&self.capability.voice_model, req.offer_sdp)
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    handle.stop().await;
                    return Err(error);
                }
            };
            Ok(NegotiatedUpstream {
                provider: PROVIDER.into(),
                answer_sdp,
                voice: "default".into(),
                handle,
                server_utterances: None,
                live_video: None,
                server_video_events: None,
            })
        })
    }
}

struct PeerHandle {
    client: reqwest::Client,
    resource: String,
    closed: std::sync::atomic::AtomicBool,
}

fn signaling_failed() -> LiveCallError {
    // Never interpolate the request URL, response body or network error.
    LiveCallError::Upstream("local WebRTC signaling failed".into())
}

impl PeerHandle {
    async fn exchange(&self, model: &str, offer: String) -> Result<String, LiveCallError> {
        let mut response = self
            .client
            .put(&self.resource)
            .query(&[("model", model)])
            .header("Content-Type", "application/sdp")
            .header("Accept", "application/sdp")
            .body(offer)
            .send()
            .await
            .map_err(|_| signaling_failed())?;
        if !matches!(response.status(), StatusCode::OK | StatusCode::CREATED)
            || !response
                .headers()
                .get("content-type")
                .and_then(|h| h.to_str().ok())
                .and_then(|mime| mime.split(';').next())
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/sdp"))
        {
            return Err(signaling_failed());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| signaling_failed())? {
            if chunk.len() > MAX_ANSWER_BYTES - body.len() {
                return Err(signaling_failed());
            }
            body.extend_from_slice(&chunk);
        }
        let sdp = String::from_utf8(body).map_err(|_| signaling_failed())?;
        if sdp.lines().next() != Some("v=0") {
            return Err(signaling_failed());
        }
        Ok(sdp)
    }

    async fn change_video(&self, action: &'static str) -> bool {
        self.client
            .patch(&self.resource)
            .json(&json!({ "video": action }))
            .send()
            .await
            .is_ok_and(|res| res.status() == StatusCode::NO_CONTENT)
    }

    async fn release(client: reqwest::Client, resource: String) {
        let _ = client
            .delete(resource)
            .timeout(VIDEO_CONTROL_ACK_TIMEOUT)
            .send()
            .await;
    }
}

impl LiveUpstreamHandle for PeerHandle {
    fn append_speech(&self, _text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        // Like direct SDP calls, audio and transcript handoff are client-managed.
        Box::pin(async { false })
    }

    fn pause_video(&self, _: String, _: u64) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(self.change_video("pause"))
    }

    fn stop_video(
        &self,
        _: String,
        _: u64,
        _: String,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(self.change_video("stop"))
    }

    fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            Self::release(self.client.clone(), self.resource.clone()).await;
            self.closed
                .store(true, std::sync::atomic::Ordering::Release);
        })
    }
}

impl Drop for PeerHandle {
    fn drop(&mut self) {
        // Best effort if the requesting client vanished during negotiation.
        if !self.closed.load(std::sync::atomic::Ordering::Acquire) {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(Self::release(self.client.clone(), self.resource.clone()));
            }
        }
    }
}
