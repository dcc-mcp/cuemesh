use super::*;
use crate::{router, AppState};
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use tower::ServiceExt;

const PROVIDERS: &str = "/api/v1/audio/providers";
const HEALTH: &str = "/api/v1/audio/providers/stub/health";
const STT: &str = "/v1/audio/transcriptions";
const TTS: &str = "/v1/audio/speech";
const FORM: &str = "multipart/form-data; boundary=part";
const JSON: &str = "application/json";

fn wave(samples: usize) -> Vec<u8> {
    let size = (samples * 2) as u32;
    let mut file = b"RIFF".to_vec();
    file.extend((36 + size).to_le_bytes());
    file.extend(b"WAVEfmt \x10\0\0\0\x01\0\x01\0");
    file.extend(8000u32.to_le_bytes());
    file.extend(16000u32.to_le_bytes());
    file.extend(b"\x02\0\x10\0data");
    file.extend(size.to_le_bytes());
    file.resize(44 + size as usize, 0);
    file
}

#[derive(Default)]
struct Stub {
    alias: Option<&'static str>,
    calls: AtomicUsize,
    remote: bool,
    stall: bool,
    disable_stt: bool,
    disable_tts: bool,
}

impl Stub {
    async fn start(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.stall {
            std::future::pending::<()>().await;
        }
    }
}

impl AudioProvider for Stub {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            id: self.alias.unwrap_or("stub").into(),
            locality: if self.remote {
                Locality::Remote
            } else {
                Locality::Local
            },
            languages: vec!["zh".into()],
            input_formats: if self.disable_stt {
                vec![]
            } else {
                vec![Format::Wav]
            },
            output_formats: if self.disable_tts {
                vec![]
            } else {
                vec![Format::Wav]
            },
            max_bytes: 2048,
            max_duration_ms: 100,
            streaming: false,
        }
    }

    fn health(&self) -> BoxFuture<'_, Result<(), ProviderError>> {
        Box::pin(async {
            self.start().await;
            Ok(())
        })
    }

    fn transcribe(&self, req: Transcription) -> BoxFuture<'_, Result<String, ProviderError>> {
        Box::pin(async move {
            self.start().await;
            assert_eq!(req.file, wave(800));
            assert_eq!(req.language.as_deref(), Some("zh"));
            assert_eq!(req.prompt.as_deref(), Some("context"));
            Ok("hello".into())
        })
    }

    fn synthesize(&self, req: Speech) -> BoxFuture<'_, Result<Bytes, ProviderError>> {
        Box::pin(async move {
            self.start().await;
            assert_eq!(req.voice, "test");
            match req.input.as_str() {
                "busy" => Err(ProviderError::RateLimited),
                "too-long" => Ok(wave(801).into()),
                "hello" => Ok(wave(800).into()),
                _ => panic!("unexpected dispatch"),
            }
        })
    }
}

async fn app(stubs: impl IntoIterator<Item = Arc<Stub>>, token: Option<&str>) -> Router {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        r#"apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: local }
agents:
  - id: stub
    type: generic
    entrypoints:
      acp:
        command: [echo]
"#,
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet::load(dir.path()).unwrap()),
        store,
        "local",
        "127.0.0.1:0",
        token.map(str::to_owned),
    )
    .unwrap();
    let mut registry = Registry::default();
    for stub in stubs {
        registry.register(stub).unwrap();
    }
    if registry.entries.is_empty() {
        return router(state);
    }
    router(state.with_audio_providers(registry))
}

async fn send(
    app: &Router,
    path: &str,
    mime: &str,
    body: impl Into<Body>,
    status: StatusCode,
) -> Value {
    let mut req = Request::builder()
        .uri(path)
        .header("authorization", "Bearer fixture");
    if !mime.is_empty() {
        req = req.method("POST").header("content-type", mime);
    }
    let res = app
        .clone()
        .oneshot(req.body(body.into()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), status, "{path}");
    if status == StatusCode::OK {
        assert_eq!(res.headers()["cache-control"], "no-store");
    }
    let audio = res
        .headers()
        .get("content-type")
        .is_some_and(|v| v == "audio/wav");
    let data = to_bytes(res.into_body(), 1 << 16).await.unwrap();
    if audio {
        assert_eq!(data, wave(800));
        return Value::Bool(true);
    }
    serde_json::from_slice(&data).unwrap_or(Value::Null)
}

fn upload(file: Vec<u8>, language: &str) -> Vec<u8> {
    let mut data = Vec::new();
    for (key, value) in [
        ("model", "stub"),
        ("language", language),
        ("prompt", "context"),
    ] {
        data.extend(
            format!("--part\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n")
                .as_bytes(),
        );
    }
    data.extend(b"--part\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.wav\"\r\nContent-Type: audio/wav\r\n\r\n");
    data.extend(file);
    data.extend(b"\r\n--part--\r\n");
    data
}

fn speech(input: &str) -> String {
    json!({"model":"stub","voice":"test","input":input,"response_format":"wav"}).to_string()
}

#[tokio::test]
async fn disabled_and_unauthorized_routes_never_dispatch() {
    let stub = Arc::new(Stub::default());
    let disabled = app(None, Some("fixture")).await;
    let enabled = app(Some(stub.clone()), Some("fixture")).await;
    let anonymous = app(Some(stub.clone()), None).await;
    let discovery = Request::builder()
        .uri(PROVIDERS)
        .header("x-cuemesh-token", "fixture")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        enabled.clone().oneshot(discovery).await.unwrap().status(),
        StatusCode::OK
    );
    for (path, mime) in [(STT, FORM), (TTS, JSON), (PROVIDERS, ""), (HEALTH, "")] {
        // The server's catch-all static file route only handles GET.
        let fallback = if mime.is_empty() {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::METHOD_NOT_ALLOWED
        };
        send(&disabled, path, mime, "", fallback).await;
        for router in [&anonymous, &enabled] {
            let req = Request::builder()
                .method(if mime.is_empty() { "GET" } else { "POST" })
                .uri(path)
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                router.clone().oneshot(req).await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
    }
    assert_eq!(stub.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn directions_are_independent_and_registration_fails_closed() {
    let mut registry = Registry::default();
    let disabled = Arc::new(Stub {
        disable_stt: true,
        disable_tts: true,
        ..Default::default()
    });
    assert!(registry.register(disabled).is_err());
    let stt = Arc::new(Stub {
        disable_tts: true,
        ..Default::default()
    });
    let tts = Arc::new(Stub {
        disable_stt: true,
        ..Default::default()
    });
    registry.register(stt.clone()).unwrap();
    assert!(registry.register(tts.clone()).is_err());
    let transcriber = app(Some(stt), Some("fixture")).await;
    let speaker = app(Some(tts), Some("fixture")).await;
    send(
        &transcriber,
        TTS,
        JSON,
        speech("hello"),
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
    send(
        &speaker,
        STT,
        FORM,
        upload(wave(800), "zh"),
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
    send(
        &transcriber,
        STT,
        FORM,
        upload(wave(800), "zh"),
        StatusCode::OK,
    )
    .await;
    send(&speaker, TTS, JSON, speech("hello"), StatusCode::OK).await;
}

#[tokio::test]
async fn discovery_is_passive_and_remote_consent_is_per_call() {
    let stub = Arc::new(Stub {
        remote: true,
        ..Default::default()
    });
    let app = app(Some(stub.clone()), Some("fixture")).await;
    let result = send(&app, PROVIDERS, "", "", StatusCode::OK).await;
    assert_eq!(
        result["providers"],
        json!([{"id":"stub","locality":"remote","languages":["zh"],"input_formats":["wav"],"output_formats":["wav"],"max_bytes":2048,"max_duration_ms":100,"streaming":false}])
    );
    send(&app, HEALTH, "", "", StatusCode::FORBIDDEN).await;
    send(
        &app,
        STT,
        FORM,
        upload(wave(800), "zh"),
        StatusCode::FORBIDDEN,
    )
    .await;
    send(&app, TTS, JSON, speech("hello"), StatusCode::FORBIDDEN).await;
    assert_eq!(stub.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        send(
            &app,
            &format!("{HEALTH}?allow_remote=true"),
            "",
            "",
            StatusCode::OK
        )
        .await["ready"],
        true
    );
    send(&app, TTS, JSON, speech("hello"), StatusCode::FORBIDDEN).await;
    assert_eq!(stub.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn model_selects_one_provider_without_fallback() {
    let local = Arc::new(Stub::default());
    let remote = Arc::new(Stub {
        alias: Some("second"),
        remote: true,
        disable_stt: true,
        ..Default::default()
    });
    let app = app([local.clone(), remote.clone()], Some("fixture")).await;
    let request = speech("hello").replace("stub", "second");
    send(&app, TTS, JSON, request.clone(), StatusCode::FORBIDDEN).await;
    let allowed = format!("{TTS}?allow_remote=true");
    send(&app, &allowed, JSON, request, StatusCode::OK).await;
    let busy = speech("busy").replace("stub", "second");
    assert_eq!(
        send(&app, &allowed, JSON, busy, StatusCode::TOO_MANY_REQUESTS).await,
        json!({"error":{"code":"rate_limited"}})
    );
    assert_eq!(remote.calls.load(Ordering::SeqCst), 2);
    assert_eq!(local.calls.load(Ordering::SeqCst), 0);
    let reply = send(&app, STT, FORM, upload(wave(800), "zh"), StatusCode::OK).await;
    let context = json!({
        "kind": "voice", "app": "desktop_dictation",
        "attrs": {"input_modality":"voice_dictation","speech":{"source":"stt","provider":reply["provider"]}}
    });
    crate::conversations::validate_context(Some(&context)).unwrap();
    assert!(crate::speech_modality_prompt_notice(&context).is_some());
    assert_eq!(local.calls.load(Ordering::SeqCst), 1);
    assert_eq!(remote.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn malformed_envelopes_return_stable_errors_without_dispatch() {
    let stub = Arc::new(Stub::default());
    let app = app(Some(stub.clone()), Some("fixture")).await;
    for (path, mime) in [
        (STT, "multipart/form-data"),
        ("/v1/audio/speech?allow_remote=invalid", JSON),
        ("/api/v1/audio/providers/stub/health?unknown=1", ""),
    ] {
        assert_eq!(
            send(&app, path, mime, "", StatusCode::BAD_REQUEST).await,
            json!({"error":{"code":"invalid_request"}})
        );
    }
    assert_eq!(stub.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn batch_round_trip_and_typed_provider_errors() {
    let app = app(Some(Arc::default()), Some("fixture")).await;
    let reply = send(&app, STT, FORM, upload(wave(800), "zh"), StatusCode::OK).await;
    assert_eq!(reply, json!({"text":"hello","provider":"stub"}));
    assert_eq!(
        send(&app, TTS, JSON, speech("hello"), StatusCode::OK).await,
        true
    );
    for (input, status, code) in [
        ("busy", StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
        ("too-long", StatusCode::BAD_GATEWAY, "invalid_response"),
    ] {
        assert_eq!(
            send(&app, TTS, JSON, speech(input), status).await,
            json!({"error":{"code":code}})
        );
    }
}

#[tokio::test]
async fn rejects_untrusted_input_before_dispatch() {
    let stub = Arc::new(Stub::default());
    let app = app(Some(stub.clone()), Some("fixture")).await;
    let mut forged = wave(801);
    forged[28..32].copy_from_slice(&32000u32.to_le_bytes());
    for (file, status, code) in [
        (forged, StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_wav"),
        (wave(801), StatusCode::PAYLOAD_TOO_LARGE, "duration_limit"),
        (wave(1024), StatusCode::PAYLOAD_TOO_LARGE, "size_limit"),
        (
            vec![0; MAX_BYTES + 16384],
            StatusCode::PAYLOAD_TOO_LARGE,
            "size_limit",
        ),
    ] {
        assert_eq!(
            send(&app, STT, FORM, upload(file, "zh"), status).await["error"]["code"],
            code
        );
    }
    send(
        &app,
        STT,
        FORM,
        upload(wave(1), "fr"),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    for body in [
        speech(" "),
        speech(&"a".repeat(4097)),
        speech("hello").replace("wav", "mp3"),
        r#"{"model":"stub","url":"invalid","voice":"test","input":"hello"}"#.into(),
    ] {
        send(&app, TTS, JSON, body, StatusCode::BAD_REQUEST).await;
    }
    send(
        &app,
        TTS,
        JSON,
        speech(&"a".repeat(32768)),
        StatusCode::PAYLOAD_TOO_LARGE,
    )
    .await;
    send(
        &app,
        TTS,
        JSON,
        speech("hello").replace("stub", "unknown"),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(stub.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn batch_deadline_includes_body_reads() {
    let stub = Arc::new(Stub::default());
    let app = app(Some(stub.clone()), Some("fixture")).await;
    for (path, mime) in [(STT, FORM), (TTS, JSON)] {
        let body =
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
        let start = tokio::time::Instant::now();
        assert_eq!(
            send(&app, path, mime, body, StatusCode::GATEWAY_TIMEOUT).await["error"]["code"],
            "timeout"
        );
        assert_eq!(start.elapsed().as_secs(), 30);
    }
    assert_eq!(stub.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn health_and_batch_deadlines_cancel_stalled_providers() {
    let app = app(
        Some(Arc::new(Stub {
            stall: true,
            ..Default::default()
        })),
        Some("fixture"),
    )
    .await;
    for (path, mime, body, seconds) in [
        (HEALTH, "", vec![], 2),
        (STT, FORM, upload(wave(800), "zh"), 30),
        (TTS, JSON, speech("hello").into_bytes(), 30),
    ] {
        let start = tokio::time::Instant::now();
        assert_eq!(
            send(&app, path, mime, body, StatusCode::GATEWAY_TIMEOUT).await["error"]["code"],
            "timeout"
        );
        assert_eq!(start.elapsed().as_secs(), seconds);
    }
}
