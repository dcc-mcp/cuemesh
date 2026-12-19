# Optional batch speech in CueMesh

An embedding host can accept short recordings for transcription and return
synthesized audio. The stock CLI has an empty registry and mounts no audio
routes. The existing fallback returns 404 for API GETs and 405 for POSTs.

## Register an adapter

Implement `cuemesh_server::audio::AudioProvider` and install trusted adapters
before building the router.

```rust
let mut registry = cuemesh_server::audio::Registry::default();
registry.register(adapter)?; // Arc<dyn AudioProvider>
let app = cuemesh_server::router(state.with_audio_providers(registry));
```

Omit registration or pass an empty registry to disable. There is no remote
registration API, environment auto-detection, bundled inference, microphone
access or automatic fallback. Use one public model alias per adapter.
The host owns endpoints, credentials, model mapping and network policy.
Never include secrets in capabilities, logs or provider output.
A local adapter must keep content on the host.
Adapters must use nonblocking, cancellable I/O, cap responses while reading
and map upstream failures to `ProviderError` without forwarding raw messages.

The registry snapshots `capabilities()` once at registration. Duplicate
aliases, empty language lists, empty input and output lists together,
and limits outside 46–8,388,608 bytes or 1–120,000 ms fail registration.
Implement `health()` and the operations advertised in that snapshot.
`transcribe(Transcription)` receives the WAV bytes, optional language and
prompt, and returns UTF-8 text. `synthesize(Speech)` receives the alias,
input, voice and response format, and returns WAV bytes. Unimplemented
operations default to `ProviderError::Unsupported`.

## Access and discovery

All routes require the configured instance owner token via Bearer or
`X-CueMesh-Token`, even on loopback. Browser cookies, account tokens and
gateway app keys alone grant no access. Keep the owner token in a trusted
host process, outside browser and Desktop clients. For any remote health
or batch call, obtain user consent and append `?allow_remote=true` to that
request only. Omission denies remote dispatch with 403. No grant is stored.

* `GET /api/v1/audio/providers` returns a registration snapshot without probes.
  Each provider in `providers` has a unique `id`, `locality` (local or remote),
  `languages` (exact tags), `input_formats` for STT, `output_formats` for TTS,
  `max_bytes`, `max_duration_ms` and native `streaming` support. An empty
  format list disables that direction. A POST route is absent (405) if no
  provider supports its direction. Both HTTP operations are buffered.
* `GET /api/v1/audio/providers/{id}/health` invokes only the readiness probe.
  A ready provider returns 200 and `{"provider":"stub","ready":true}`.
  A failed probe returns a typed error. The deadline is two seconds.
  Health must never start an inference job.

## OpenAI-compatible subset

Both POST routes use `model` equal to the registered alias and have a
30-second deadline including body reads. Model and voice IDs are 1–64 ASCII
characters, starting with a letter or digit and allowing dots, dashes and
underscores. Requests cannot select URLs. Unknown or duplicate fields fail.

* `POST /v1/audio/transcriptions` accepts multipart `file`, `model`, optional
  `language` from the declared list and optional UTF-8 `prompt` up to 4096
  bytes. The whole form is limited to 8 MiB plus 16 KiB. The response is
  `{"text":"hello","provider":"stub"}` with up to 64 KiB of transcript.
  Clients may copy the alias into `context.attrs.speech.provider`.
* `POST /v1/audio/speech` accepts up to 32 KiB of JSON, such as
  `{"model":"stub","input":"hello","voice":"test","response_format":"wav"}`.
  Input is nonblank and limited to 4096 UTF-8 bytes. The only response format
  is WAV (the default). Success returns `audio/wav` bytes.

Audio in either direction must fit the provider limits, at most 8 MiB and
120 seconds. The proxy checks canonical RIFF/WAVE PCM16, mono or stereo,
8–48 kHz, a 16-byte fmt chunk and one data chunk. It verifies byte rate and
frame alignment, then calculates duration from actual frames. Unsupported
containers, extra chunks and malformed lengths are rejected. The adapter
must also bound synthesis during generation.

Provider failures have the shape `{"error":{"code":"rate_limited"}}`.
Codes include `unsupported` and `invalid_input` (422), `rate_limited` (429),
`invalid_response` (502), `unavailable` (503) and `timeout` (504). Unknown
providers return 404. Invalid WAV input returns 415 and audio limit
violations return 413. A malformed form or query returns `invalid_request`
(400). Invalid or over-limit provider audio returns `invalid_response` (502).

The proxy does not create conversation turns or change [voice metadata](frontend-contract.md#voice-dictation--live-call-input-modality-metadata)
or the Live Call control plane. Run `vx cargo test --locked --offline -p cuemesh-server --lib -- audio:: live_call::tests`
with dependencies cached. The audio tests use an in-memory router, a stub,
synthetic silence and a virtual clock.
