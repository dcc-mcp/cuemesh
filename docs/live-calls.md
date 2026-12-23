# CueMesh Live Call contract

CueMesh owns the Live Call control plane used by DCC Buddy. The desktop keeps
the WebRTC peer connection and microphone permission in the renderer. CueMesh
negotiates the upstream realtime provider, binds the call to one account and
session, delegates final user transcripts into the normal run pipeline, and
publishes the authoritative result stream.

## Endpoints

| Method | Route | Purpose |
| --- | --- | --- |
| `GET` / `PATCH` | `/api/v1/live/config` | Read or update voice and approval defaults |
| `POST` | `/api/v1/live/sessions` | Negotiate a WebRTC offer and create a call |
| `GET` | `/api/v1/live/sessions` | List calls in the authenticated account |
| `GET` / `PATCH` / `DELETE` | `/api/v1/live/sessions/{call_id}` | Inspect, update execution options, or hang up |
| `POST` | `/api/v1/live/sessions/{call_id}/utterances` | Submit a partial or final transcript |
| `POST` | `/api/v1/live/sessions/{call_id}/interrupt` | Cancel the active backend turn and keep the transport alive |
| `GET` | `/api/v1/live/sessions/{call_id}/events?after={seq}` | Replay and follow sequenced `live.*` SSE events |

`POST /live/sessions` accepts the renderer's real WebRTC SDP offer. A minimal
or hand-written SDP value is rejected. The response contains the provider
answer SDP and an `eventsUrl`. `live.connected` is retained in the event history
so a subscriber that attaches after negotiation can replay it.

## Codex CLI requirement

Codex live voice uses the v3 WebRTC realtime API
(`thread/realtime/start` with `version: "v3"` and a `webrtc` transport), which
shipped in Codex CLI 0.145.0. Older CLIs (for example 0.114.0) reject the call
with `thread ... does not support realtime conversation`; CueMesh reports that
as `codex_outdated` (HTTP 412) with upgrade instructions instead of surfacing
the raw JSON-RPC error.

The live thread resets `features.realtime_conversation = true` in its
per-thread feature overrides. Codex releases before 0.153 require that opt-in
and replace the global `[features]` table with the thread-scoped map; newer
releases accept the key as a no-op. The same map disables tool features so the
realtime payload cannot execute anything on its own.

Upgrade a stale CLI with `npm install -g @openai/codex@latest`, check
`codex --version`, then restart DCC Buddy. The Codex desktop app's bundled
binary is not on `PATH` and is not what live calls spawn.

Final utterances require a client-generated `utteranceId`. Repeating the same
ID returns the original `runId` without dispatching another turn. The server's
Codex transcript pump uses the same path and applies a short text deduplication
window to avoid duplicate speech dispatch.

## Interrupt and cleanup

The interrupt endpoint cancels the first active or queued CueMesh run owned by
the call, emits `live.interrupted` and one cancelled `live.reply.done`, and
returns `202`. The response includes `transport: "client_managed"` because the
WebRTC audio path remains owned by DCC Buddy. Provider-level audio barge-in can
continue while the backend tool turn is cancelled. `DELETE` closes the call,
emits `live.closed`, stops the upstream provider handle, and frees the bound
session. Server shutdown stops calls in the default account and every opened
isolated account.

## Authorization and recovery

Live Call handlers use the authenticated `ScopedState`. Calls, session locks,
approval queues, event history and provider handles are isolated per account.
An account credential cannot list, read, interrupt or delete another account's
call. SSE events have monotonically increasing sequence numbers and retain a
bounded replay tail. A reconnecting client should pass its last received
sequence in `after` and treat a missing call as a terminal result.

The stock CueMesh server does not install speech models, open audio devices, or
persist provider credentials. Codex subscription negotiation removes API-key
overrides from the child environment. OpenAI fallback reads its key only inside
the service process and never returns it to the client.
