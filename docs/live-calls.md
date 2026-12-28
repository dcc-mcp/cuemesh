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
| `POST` | `/api/v1/live/dcc-sessions` | Create a call pinned to a verified DCC instance |
| `GET` | `/api/v1/live/sessions` | List calls in the authenticated account |
| `GET` / `PATCH` / `DELETE` | `/api/v1/live/sessions/{call_id}` | Inspect the call, change options, control a share or hang up |
| `POST` | `/api/v1/live/sessions/{call_id}/utterances` | Submit a partial or final transcript |
| `POST` | `/api/v1/live/sessions/{call_id}/interrupt` | Cancel the active backend turn and keep the transport alive |
| `GET` | `/api/v1/live/sessions/{call_id}/events?after={seq}` | Replay and follow sequenced `live.*` SSE events |

`POST /live/sessions` accepts the renderer's real WebRTC SDP offer. A minimal
or hand-written SDP value is rejected. The response contains the provider
answer SDP and an `eventsUrl`. `live.connected` is retained in the event history
so a subscriber that attaches after negotiation can replay it.

For one-window sharing, read the [live video v1 contract](live-video-contract.md)
before forming the offer. Both creation routes enforce the same optional
binding. Keep the sender off until discovery, signaling and local consent agree.
The stock server advertises no verified video input.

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

An actionable turn also returns a stable `userTaskId`. See
[User tasks](user-tasks.md) for corrections, aliases, task notes and recovery.
Reuse the original ID and payload across a reconnect to read the original
model, revision, user task and execution receipt. A replay from a previous
call cannot establish a new collaboration grant or change the new model picker.

## Control feedback and quiet runs

Model switches, status queries, stops and explicit approval replies use
control receipts. An approval reply with no pending decision returns
`ignored: true` and `reason: "no_pending_approval"`. A status query leaves a
pending approval alone. A control creates neither a user task nor an execution
prompt. Reusing a control ID with a different input conflicts. A control
whose outcome was lost remains fenced. Inspect the current call before
sending a fresh command.

Clients can display or read out the literal `text` on `live.control.feedback`
once, with immediate interruption on speech. The event carries `callId`,
`control`, `transport: "client_managed"` and `yieldOnSpeech: true`. Do not
feed it back to the realtime provider or submit it as a transcript.
The server keeps acknowledgements out of the provider's speech and text
prompt channels. Runtime requests for approval still receive attention.

An actionable utterance can set
[`notification`](notification-policy.md) to `"silent"` or a conditional policy.
Read the normal history and events for the result. For a filtered completion,
`live.reply.done` includes `notificationSuppressed: true`. Do not play that
result. Selection controls do not change the notification policy of a run.

## Change the execution model during a call

The owner can change the model that handles delegated tasks without a new
offer, a new session or a change to `voice`, `voiceModel`, or the agent profile.
Read `model` and `modelRevision` from the creation response or `live.connected`.
Each call starts at revision 0. Send the last revision to prevent a stale
client from undoing a voice change.

```http
PATCH /api/v1/live/sessions/{call_id}
Content-Type: application/json

{"model":"beta","expectedModelRevision":0}
```

For an agent that advertises `alpha` and `beta`, changing from `alpha` to
`beta` returns `model: "beta"` and `modelRevision: 1`. Listen for
`live.options.updated` on the call event stream. An unchanged model keeps
its revision, including when only effort or permissions change. Send
`"model":"default"` to select a known agent default. A model ID must match
the catalog exactly. Use `GET /api/v1/agents/{agentId}/run-options` for
declared choices. Native Codex also uses its model catalog when the
entrypoint does not declare a list. If the advertised Codex model omits
low reasoning effort, CueMesh uses the advertised default. An incompatible
explicit effort is rejected. Model API and Claude CLI use the agent's
advertised choices. Managed stdio ACP and native Pi RPC persist model changes
for the session, so this call-only control rejects those changes.

The same controls work on final user transcripts from the provider and
from `POST /live/sessions/{call_id}/utterances`. Say “switch model to beta”
or “把模型切换到 beta”. Spoken IDs can differ in case, spaces or hyphens
when exactly one catalog entry matches. A standalone command returns `control: "model"` with
the selection and revision, consumes no task and leaves pending approvals
alone. Partial transcripts never change options. To select a model and
submit a task together, send a final utterance with `model` and optionally
`expectedModelRevision`. The change takes effect only if the task is
admitted. Retrying a successful utterance ID returns its original receipt.

Already admitted tasks, including queued tasks, keep their original model
and revision. The next task response includes `runId`, `model` and
`modelRevision`. Match these to the `live.run.model` event. Its `reportedModel`
comes from the runtime's options receipt. Only an exact match in
`prompt.options.accepted` has `status: "verified"`. A different ID gives
`mismatch`, including provider aliases. Missing evidence gives `unverified`.
For native Codex, a mismatched thread model stops the prompt before dispatch
and produces `status: "rejected"`. Check the catalog and explicitly select
another model before retrying.

On reconnect, read `GET /api/v1/live/sessions/{call_id}` for the current
selection, its `lastModelReceipt` (if available), and `lastSeq`. Follow
`events?after={lastSeq}` and ignore older model revisions for the picker.
The list route also carries the current selection. A late receipt for an
older revision cannot change the current model.

Rejected changes return `code`, `error`, and the unchanged `model` and
`modelRevision` for a caller with access to this call. The
`live.options.rejected` event carries the same error for voice requests.
Use an owner principal for `403 forbidden`, refresh the call for
`409 model_revision_conflict`, and choose an advertised ID for
`422 unsupported_model`. No other model is substituted. Unauthenticated
requests and calls outside the account scope disclose no call state.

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

### Lost start responses

For an existing conversation, a client can send a fresh `startProof` with the
offer on either live-session creation route. Generate 32 random bytes for each
attempt and encode them as lowercase hex. Keep the value in memory only with
the original endpoint, account, conversation, agent and DCC target. Never
include it in URLs, logs or stored application state. Set `replaceExisting`
to false. Once the call ID is confirmed, discard the proof and use that ID
for normal teardown.

If the response is lost, an explicit retry uses a new offer and proof, plus
the last ambiguous offer's `previousStartProof`. An active call can only be
recovered when the caller, conversation, agent, target and server-observed
launch identity still match. A conflicting retry returns 409. Never replace
an unrelated call or reuse a saved SDP answer. Older servers that ignore
these fields keep their normal conflict behavior.

A bound call checks the original registration before accepting each turn and
validates the gateway response before using scene context. A legacy gateway
that omits launch metadata cannot distinguish two launches whose reported
identities and routes are identical. If the provider reports expiry, closure
or a broken stream, the service retires that call and emits `live.closed` with
`session_expired`, `provider_closed` or `provider_disconnected`. Silence alone
does not establish expiry.

The stock CueMesh server does not install speech models, open audio devices, or
persist provider credentials. Codex subscription negotiation removes API-key
overrides from the child environment. OpenAI fallback reads its key only inside
the service process and never returns it to the client.
