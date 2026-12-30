# CueMesh frontend contract

CueMesh connects agent workspaces to local and remote runtimes through one API.
It supplies agent profiles, conversations, tasks, channels, and usage data for
Web, desktop, and other clients.

See [Inbox, settings and backups](inbox-and-settings.md) for inbox SSE,
provider checks, connections, devices, history migration, and backup restore.

For reopening the last committed session, opt-in leader recall, and durable activity pages, see [activity and recall](activity-and-recall.md). For instance discovery and supported operations, see the [integration API](integration-api.md). For shared saved views, subscription history, SSE replay, scoped bot access and offline SDK caches, see [subscriptions](subscriptions.md). For the lean headless `super-agent` MCP surface (`/mcp/super-agent`), see [Super Agent MCP contract](super-agent-mcp-contract.md). For the Unified Issue Spine (`/api/v1/issues`), Deliverable Library (`/api/v1/library/outputs`), and private local Custom Runtimes (`/api/v1/custom-runtimes`), see [Issues, Library & Custom Runtimes contract](issues-and-library-contract.md).

## Connect

The frontend starts with these requests.

```text
GET  /api/v1/runtime
GET  /api/v1/gateway
GET  /api/v1/runtimes
GET  /api/v1/teams
GET  /api/v1/agents
GET  /api/v1/channels
```

`/api/v1/runtime` also reports `storage: "localfs"` and
`storage_mode: "local-first"`. The localfs backend stores runtime state below
`CUEMESH_HOME`. A remote deployment can use the same backend on its own host or
mounted volume. `version` is the CueMesh release and `api_version` is the
contract version, currently `v1`.

`/api/v1/runtimes` returns configured agents in `runtimes` and recognized
commands on the service host's PATH in `installed_commands`. An installed
command can be used to configure an agent. Entrypoint metadata reports local
executable availability or endpoint configuration. Use a session request to
verify that the selected runtime can respond.

For a remote deployment, send `Authorization: Bearer <CUEMESH_TOKEN>` or
`x-cuemesh-token: <CUEMESH_TOKEN>`. The token grants instance-wide access.
Set `CUEMESH_CORS_ORIGINS` to a comma-separated origin allowlist for
cross-origin frontends.

Browser requests from other origins receive HTTP 403 unless the origin is a
loopback origin or is listed in `CUEMESH_CORS_ORIGINS`. A loopback listener
without a token returns HTTP 421 for a `Host` that is not a loopback name.
Set `CUEMESH_ALLOWED_HOSTS` when a reverse proxy on the same machine preserves
its public host name. See [Desktop integration](desktop-integration.md#security-defaults).

Native local clients locate the service via `CUEMESH_HOME/run/cuemesh.endpoint.json`
and fall back to `http://127.0.0.1:7474`. `cuemesh paths` prints the path as
`endpoint`. The service publishes `product`, `pid`, `mode`, the actual `bind`,
and `token_required` after binding, together with `api_version`, `version`,
`started_at`, and `owner_pid` or `supervisor_pid` when present. It removes the
record when it stops. The record contains no credentials.
Confirm a loopback candidate with `GET /api/v1/runtime` and, when a record is
present, compare its PID with `GET /api/v1/daemon/status`. A protected candidate
requires a credential before it can be confirmed. Use an explicit HTTPS URL for
a remote deployment.

## Agent workspace

Use `GET /api/v1/agents/{id}` for the identity card. The response includes the
name, avatar, provider, model, description, instructions, declared capabilities,
and manifest sources. Use the capability status before rendering a feature.
`supported` with an empty `items` array means confirmed empty. `unknown` means
the frontend should show an unconfirmed state and wait for discovery.

Each agent in `GET /api/v1/agents` may carry `available` (and
`available_pending` while a local runtime probe is in flight); both fields are
optional and omitted when the server has no answer. When present, this is the
same availability that `/api/v1/runtimes` reports for the agent's entrypoints;
it is independent of the declared `capabilities`. Use `can_chat` to decide
whether to offer a prompt composer: it mirrors prompt admission (a model API
transport or an ACP entrypoint) and stays false for MCP-only agents even when
`available` is true. `available` is for display and probe state only.

`GET /api/v1/agents` also returns `templates`, the IDs of registered agents that
can serve as a runtime template. `POST /api/v1/agents` accepts `template_id`,
`name`, and optional `avatar`, `description`, and `instructions`. It returns a
new agent with its own ID, profile and sessions. Runtime and tool bindings come
from the template. Existing profiles can be edited with `PATCH /api/v1/agents/{id}`
and the `If-Match` revision supplied by the profile endpoint.

Desktop and Web Chat render `avatar` values of the form `open-bot-avatar:<id>`
and validated Open Bot Avatar v1 definitions stored as JSON strings. An empty
value selects the default avatar. The same profile value can travel through the
manifest or profile API. Clients render the bundled avatars locally.

The feature panels map to these routes.

| Frontend feature | CueMesh route |
| --- | --- |
| Skills | `/api/v1/agents/{id}/skills` |
| MCP servers | `/api/v1/agents/{id}/mcp` |
| MCP tools | `/api/v1/agents/{id}/mcp/{server}/tools` |
| Tool call | `POST /api/v1/agents/{id}/mcp/{server}/tools/{tool}/call` |
| Computers | `/api/v1/agents/{id}/computers` |
| Routines | `/api/v1/agents/{id}/routines` |
| Protocol card | `/.well-known/agent-card.json` (advertises `mcpEndpoint` & `superAgentMcpEndpoint`) |
| Unified Issues & PR Index | `/api/v1/issues`, `/api/v1/issues/prs`, `/api/v1/trackers` |
| Deliverable Library | `/api/v1/library/outputs`, `/api/v1/sessions/{id}/outputs` |
| Custom Runtimes | `/api/v1/custom-runtimes` |

### Agent home shortcuts

An optional namespaced `<provider>.shortcuts` entry in the existing skill
catalog describes where a consumer UI may offer a draft chip. CueMesh stays
agnostic to product-specific host, stage and group vocabularies; each consumer
validates its own semantics and defaults. Bind the skill to each participating
agent.

```yaml
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  skills:
    - id: scene-inspect
      prompt_guidance: "Report selection and scene units."
      example-ui:
        shortcuts:
          - { host: custom-host, phase: custom-stage, group: gallery }
agents:
  - id: lead-agent
    type: claude
    entrypoints:
      acp: { command: [claude], protocol: claude-cli }
    skills:
      items: [{ ref: scene-inspect, enabled: true }]
    capabilities: { skills: supported, acp: supported }
```

`GET /api/v1/agents/lead-agent/skills` (optionally filtered with
`?provider=example-ui`) can return the following top-level field alongside
`agent_id`, `skills` and `prompt_guidance`.

```json
{
  "home_shortcuts": [
    {"skillId":"scene-inspect","provider":"example-ui","host":"custom-host","phase":"custom-stage","group":"gallery"}
  ]
}
```

The service omits the field when no rows qualify. An invalid `?provider=`
filter returns 400. An ID must occur exactly once in this agent's effective
inventory, with `source: declared`, `enabled: true`, `drift: false`, and be
present in the agent's `prompt_guidance` list. The catalog supplies `skillId`.
Each namespace key must match `[a-z0-9][a-z0-9_-]{0,63}`, its object accepts
only `shortcuts`, and each placement accepts exactly `host`, `phase` and
`group`. Unknown fields invalidate that namespace object or placement. The
first 32 distinct rows follow the agent's guidance order, sorted namespace
order, and placement order. IDs, hosts, phases and groups follow the
[shared preference rules](inbox-and-settings.md#shared-assistant-skill-shortcuts).
Listing suggestions never saves pins, installs, enables, loads or runs a skill.
The client must check the active instance separately.

## Chat and history

Create a session, append messages, and render the durable history.

```text
POST /api/v1/sessions                       { "agent_id": "..." }
GET  /api/v1/sessions/{session_id}
GET  /api/v1/sessions/{session_id}/messages
POST /api/v1/sessions/{session_id}/messages { "content": "..." }
POST /api/v1/sessions/{session_id}/runs     { "content": "..." }
GET  /api/v1/runs/{run_id}
GET  /api/v1/runs/{run_id}/events
POST /api/v1/runs/{run_id}/cancel
POST /api/v1/sessions/import
```

Messages, prompt runs, and individual imported messages accept an optional
`context` object. Its required fields are `kind` and `app`. Supported kinds
are `dcc`, `channel`, `runtime`, `browser`, `shell`, `voice`, and `other`. Optional
fields include `host`, RFC3339 `captured_at`, and an `attrs` object. A context
is limited to 16 KiB. Message history, run details, and lifecycle events
preserve its original JSON values. Text deltas keep their compact payload.
Reusing a run idempotency key with a different context returns a conflict.

### Voice dictation & Live Call input modality metadata

The full Live Call transport contract is documented in
[live-calls.md](live-calls.md).

Any client performing speech-to-text dictation (Desktop, Web, Mobile, or DCC
sidebar) or Live Voice Calls may attach typed input-modality metadata on
`context.attrs` (either with `kind: "voice"` or alongside another source kind
such as `kind: "dcc"`):

```json
{
  "kind": "voice",
  "app": "desktop_dictation",
  "attrs": {
    "input_modality": "voice_dictation",
    "speech": {
      "source": "stt",
      "provider": "whisper",
      "locale": "zh-CN",
      "confidence": 0.87,
      "possible_homophones": true,
      "utterance_id": "utt_01"
    }
  }
}
```

- `attrs.input_modality` accepts `"text"`, `"voice_dictation"`, or
  `"voice_live_call"` (invalid values return `400`).
- `attrs.speech.confidence`, when present, must be a finite number in `0.0..=1.0`.
- CueMesh preserves `input_modality`, `speech`, `call_id`, and `voice_directive`
  inside the turn's prompt metadata and appends a server-owned, injection-safe
  voice-transcription notice across both ACP/CLI runtimes and `model-api`
  backends so agents charitably resolve phonetic/accent homophones using
  conversation context while still confirming destructive or ambiguous actions.
- Live Voice Calls (`/api/v1/live-calls/*`) automatically populate
  `kind: "voice"`, `input_modality: "voice_live_call"`, and `attrs.speech`.

For an embedded local DCC client, request
`GET /api/v1/dcc/context?app=blender&pid=<host-pid>` when sending a message.
CueMesh resolves the native host PID to exactly one available DCC-MCP instance
on the local gateway. A target picker can list available instances with
`GET /api/v1/dcc/instances` and request a fresh context using
`GET /api/v1/dcc/context?instance_id=<id>`. The list provides instance IDs,
app names, display labels, reported versions, document basenames, and the
reported `instance_type` for target pickers and `@` menus. CueMesh copies the
DCC-MCP Core gateway's `lifecycle.instance_type` string verbatim. Core currently
defines `gui` and `standalone`. Missing metadata is `null` in the list.
Web Chat offers viewport capture for confirmed GUI instances on supported
hosts. Service health, dispatch readiness, and gateway startup policy belong
to Core and are independent of the instance type. The captured context includes the full
instance ID in `attrs.gateway_session`, the label in `attrs.display_id`,
the reported mode in `attrs.instance_type`, and a
file value when the gateway reports exactly one document. If the registration
has no documents, Maya and Blender also support a read-only scene query on the
selected instance at send time. An explicitly unsaved scene has
`attrs.file_state: "unsaved"`. Context-bound runs
check that exact instance with a
read-only gateway diagnostic before prompting the agent. The
`dcc.context.resolved` event records its gateway receipt. An unavailable
or mismatched instance fails the run. Approval of a Blender Studio proposal
or Maya Studio proposal requires the instance captured on its original prompt.

An embedded chat defaults to its current host and remembers the selected
conversation per host process. Users can explicitly open a shared history item
or select a different instance with `@`. Desktop starts a new conversation in
global context. A scene request without a target asks for an online instance
before generating an executable plan. Local inventory items include `host_pid`
so clients can display the native host binding.

`GET /api/v1/dcc/instances/{id}/skills` returns Skill names, loaded state, and
tool counts for that exact instance. `POST` to the same route with a `name`
loads a Skill offered by the gateway for the instance. For a bound Claude
Studio turn, CueMesh also connects a local, per-run MCP server with read-only
instance and Skill discovery tools, plus scene inspection on Maya and Blender.
Scene writes go through the plan endpoint. One approval starts the entire
batch. Repeating that decision returns the saved execution status.

Set `attrs.file`, `attrs.scene`, and `attrs.selection` when the host can
capture actual values. Prompt context also recognizes `conversation_id` and
`thread_id` for channels, `workspace` and `item` for runtimes, `url` for
browsers, and `cwd` for shells. Extra fields are preserved for clients.

Run submission returns HTTP 202 and a durable run ID. Send an
`Idempotency-Key` to safely repeat a submission within the same session.
Reusing a key with a different request returns HTTP 409. Runs are executed
one at a time per session, including across workers sharing the database.
An optional RFC3339 `run_after` schedules the run instead of starting it now;
it stays `queued` until it is due and is claimed by any worker after that.

Synchronous callers (`POST .../runs` with a wait, `POST /a2a`, integrations)
receive a status that matches the outcome, so a client never has to parse text:

| Status | Meaning | What a client should do |
| --- | --- | --- |
| 409 + `needs_reconciliation: true` and `run_id` | The runtime was dispatched and its outcome is unconfirmed | Inspect that run and acknowledge it; a retry is not a fix |
| 502 | The runtime reported a failure | Show a recognized diagnostic and offer a manual retry when safe |
| 504 | The runtime did not finish: no output within the idle limit, or past the absolute limit | Retry; long tool work is not killed while it keeps reporting progress |
| 400 | The request itself is invalid | Fix the request |

A dispatched run is limited by silence. Codex turns default to 120 s without
any event and 30 minutes absolute; `CUEMESH_CODEX_IDLE_TIMEOUT_MS` and
`CUEMESH_CODEX_TIMEOUT_MS` override them. Codex sends nothing between a tool
call's start and completion, so while a command, MCP, file or web-search call is
open the silence limit is 15 minutes (`CUEMESH_CODEX_TOOL_IDLE_TIMEOUT_MS`,
never below the idle limit and never above the absolute limit).

While Codex waits for an approval or form response, the request's own expiry
applies. Execution and idle timers pause. Resolving the request renews the idle
window while retaining the active time spent before the decision.

Managed stdio ACP and Claude CLI turns use the same activity-aware model:
120 s idle, 30 minutes absolute, and 15 minutes silence while a tool call is
open. Every runtime event for the session resets the idle limit, and both
limits pause while a turn waits for an approval or user input so the approval
TTL stays authoritative for the wait itself. Explicit overrides are
`CUEMESH_CLAUDE_IDLE_TIMEOUT_MS`, `CUEMESH_CLAUDE_TOOL_IDLE_TIMEOUT_MS`, and
`CUEMESH_CLAUDE_TIMEOUT_MS` (the absolute limit, previously the fixed
per-request limit; remote HTTP ACP endpoints retain the 300 s default and
`CUEMESH_CLAUDE_TIMEOUT_MS` per-request override). On timeout the run records `prompt.timed_out` with
`timeout` (`idle` or `absolute`) and `produced_output`, asks the ACP runtime to
cancel via `session/cancel`, and terminates only that runtime process. A
timeout of an interrupted dispatched prompt still requires reconciliation
rather than an automatic retry.

`GET /api/v1/agents/{id}/run-options` provides the available `models`, `tiers`,
`efforts`, optional `model_labels`, and the `fast_models` allowlist. A Claude
entrypoint can declare `models` or set `discover_models: true` to use the local
Claude Code model picker. To override defaults, send an
`options` object with `model`, `effort`, or `tier` on run creation. The run record
retains the submitted options. Fast tier requires an explicitly eligible model.

Both SSE endpoints replay stored events and then follow new events. Start with
`after=-1` or omit the cursor. Reconnect with `Last-Event-ID` or
`?after=<seq>` to resume after the last processed event. Run streams close
after completion, failure, or cancellation. Session streams stay open. The
JSON event endpoint returns one batch and a `next_after` cursor.

The message history includes an `event_cursor` for the selected session.
Use that cursor to start a session stream or read from `events.json`.
On `message.created` or `session.imported`, reload durable messages. The
history may already include a message reported by a replayed event, so
replace the displayed history by snapshot or reconcile by message ID.
Keep the run stream for the sending client's token deltas.

### Live tool activity

A `prompt.tool.started`, `prompt.tool.updated` or `prompt.tool.completed` event can carry two additional fields in `data`. Session JSON pages and run/session SSE use the same fields. Existing `run_id`, `attempt`, `tool_id`, `tool_name`, `title` and `status` keep their meanings.

| `tool_transport` | `kind` | Source |
| --- | --- | --- |
| `native` | `commandExecution`, `webSearch`, `fileChange` | Codex app-server item discriminator |
| `mcp` | `mcp` | Codex `mcpToolCall` or a qualified Claude MCP tool use |
| `mcp` | `cua` | A DCC-CUA task call or an unambiguous DCC-MCP gateway UI-control dispatch over MCP |

These fields are optional presentation metadata. They grant no authority. A shell invocation remains native even if its command mentions MCP or CUA. The projection does not copy tool arguments. Claude tool results can carry only a tool ID, and older events may omit both fields. Match active calls by session, run, attempt and tool ID. Retire them on completion or when the run stops. Never infer execution from titles, message text, approval requests or history.

A running cancellation enters `cancel_requested` until the worker stops
publishing that run and releases its lease. Local processes are stopped when
possible. A remote provider may already have performed side effects.

Session import accepts `agent_id` and an ordered `messages` array. Each
message has `role` (`user` or `assistant`), `content`, and an optional RFC3339
`created_at`. Supply `source` with `external_id` to deduplicate an external
transcript. A conflicting import returns HTTP 409. Imported messages are
stored as history and can be used by the next run.

## Reference images

Upload one PNG, JPEG, or WebP image up to 1 MiB to
`POST /api/v1/sessions/{session_id}/images`. The JSON body contains
`name`, `mime_type`, and base64 `data`. The response contains the image ID
and metadata. The session image route returns the original bytes as base64.

Read `GET /api/v1/runtimes` and select the row by `agent_id`. Its
`capabilities` object contains `reference_images`, `max_reference_images`,
and `max_reference_image_bytes`. Available native Claude CLI, Codex
app-server and Pi RPC expose `true`, `12`, `1048576`. Unavailable, text-only
and unconfirmed transports expose `false`, `0`, `0`. The adapter hint
`entrypoints.acp.image_input` is `supported`, `unsupported` or `unknown`.
A specific model can still reject images. Older services without limits
can use one image if they already support it. Never silently truncate a
selection.

After uploading each image to the same session, send **one** of these
forms in `POST /api/v1/sessions/{session_id}/runs` under `context.attrs`.

* `reference_image_id` holds one upload ID string.
* `reference_image_ids` holds an ordered array of 1–12 distinct ID strings.
  Each verified image precedes the current user text in the same order.

Empty, duplicate, invalid or excessive IDs and conflicting fields return 400.
A missing or foreign-session upload returns 404. The entire group is checked
again before dispatch. Display-only `desktop_image_ids` never authorize
model input. Rust clients can use `cuemesh_server::DCC_MAX_REFERENCE_IMAGES`
and `cuemesh_server::DCC_MAX_REFERENCE_IMAGE_BYTES`.

For follow-ups without an explicit selection, preserve the DCC app, host,
`gateway_session` and PID. Only the last same-target selection before the
current turn is eligible. A stale group is skipped in full. Managed ACP
requires `agentCapabilities.promptCapabilities.image` for a batch. An older
adapter without a declaration retains the legacy single-image transport.
See [assistant media](assistant-media.md) for output and inspection receipts.

## DCC Studio

For a Studio-enabled agent, `GET /api/v1/agents/{id}/studio/instances` lists
available Maya and Blender targets. Read scene objects with
`GET .../studio/instances/{instance_id}/scene`.

Request a frame with
`POST /api/v1/agents/{id}/studio/instances/{instance_id}/preview`.
Send `Accept: image/png` to receive binary PNG bytes for an object URL.
Clients using the JSON response receive `image` as a PNG data URL.
The response uses `Cache-Control: no-store`. Keep each request scoped to the
selected GUI instance and release the previous object URL when it changes.

The gateway dispatches `maya_render__capture_viewport_frame` or
`blender_render__capture_viewport_frame` on that instance. Both tools accept
maximum width and height and return a bounded PNG in `context.image` with
its actual dimensions. CueMesh requests a frame within 640 × 360 pixels.
The clients capture on demand and preserve the source aspect ratio.

`GET /api/v1/sessions/{id}/dcc-plan` returns the latest actionable proposal from
a completed CueMesh run. Confirm it with `POST` to the same route and supply the
proposal's `message_id` and the chosen `instance_id`. The response represents
the accepted execution. Poll `GET` for step receipts and the final result.
The same proposal accepts a single confirmation. Imported messages remain
available as conversation context.

The confirmation action uses the target from
`context.attrs.gateway_session`. The inspector can show a different target
selected through the instance picker. This leaves the approval bound to the
instance captured with the proposal.

The Web chat attaches a sandboxed MCP Apps view to the assistant's proposal.
The app loads when the user expands the preview and receives the proposed
primitive operations. The confirmation button uses the host's proposal API.

## Durable work

Use tasks when a prompt must survive a browser disconnect or service restart.

```text
POST /api/v1/tasks
GET  /api/v1/tasks
GET  /api/v1/tasks/{task_id}
POST /api/v1/tasks/{task_id}/cancel
GET  /api/v1/scheduler
```

Task records expose `source`, `thread_id`, `worker_id`, and `execution_dir`.
The fields make the source channel, conversation thread, worker instance, and
declared ACP working directory visible to a frontend. `lease_owner` remains the
current lease and is cleared when the task leaves the running state.

Optional concurrency limits can be declared per agent or custom runtime as
`max_concurrent_runs`, overridden per agent via `PATCH /api/v1/agents/{id}`, or
supplied as `scheduler_concurrency` in `PATCH /api/v1/settings/preferences`
(positive integers, or `null` to clear an override; read back via
`GET /api/v1/settings/preferences` and `GET /api/v1/runtimes`). With no limit
configured, scheduling is unchanged. When a runtime or agent permit pool is
full, the scheduler skips saturated tasks without claiming them and continues
claiming other eligible tasks. Skipped tasks remain queued and expose
`waiting_reason: "waiting_for_runtime_capacity"`; `GET /api/v1/scheduler`
reports account-scoped `runtime_capacity` (`runtime`, `limit`, `active`) and
`waiting_for_runtime_capacity` task ids.

Tasks are claimed through an atomic lease. Multiple CueMesh instances can use
one shared database. The task response exposes `lease_owner` while work is
running, and the scheduler leaves another instance's active lease intact.

## Team workflows

```text
GET  /api/v1/team-workflows
POST /api/v1/team-workflows/{id}/runs
GET  /api/v1/team-runs
GET  /api/v1/team-runs/{id}
POST /api/v1/team-runs/{id}/cancel
```

The Cuefile declares `workflows`, their application, the step limit, and
ordered steps. Each step selects an `agent_id`. A `tool` step names a bound MCP
server and a DCC tool. A `prompt` step uses an ACP agent and gets its own child
session and run, linked to the team run by `thread_id`.

Start requests take `instance_id` and an `input` JSON object. Send an
`Idempotency-Key` when a client might repeat submission. The response is
HTTP 202 and includes the run ID and step states. Poll that ID for progress,
tool receipts, and child run IDs. The client can offer `example_input` from
the workflow as editable input.

Argument values and prompt context support `{"$ref":"/input/key"}` and
`{"$ref":"/steps/step-id/output/context/key"}`. References keep the original
JSON type. A `tool` step can declare `expect`, a map from JSON Pointer to an
expected value within the tool output. The next role receives the recorded
values after the current step succeeds. A failed assertion stops the run and
keeps the receipt available for inspection.

Team runs share the task scheduler and store their step checkpoints in SQLite.
Runs against the same DCC instance serialize within a shared database.
Recovery continues after a recorded step. An interrupted DCC call with no
saved receipt is left for inspection, since the external scene may already
have changed. The Desktop example is declared in
[`blender-team.cuemesh.yaml`](../examples/cuemesh/blender-team.cuemesh.yaml).

## Cuefile agent changes

Use `POST /api/v1/manifests/agents/changes` on a loopback local service
launched with a manifest directory. It uses the service's existing Bearer
authentication. Local administration owns writes to executable entrypoints.

| Action | Request fields |
| --- | --- |
| `create` | `definition` and optional `manifest` |
| `update` | `id`, `definition`, and optional `manifest` |
| `delete` | `id` and optional `manifest` |
| `disable` | `id` |

`definition` takes an agent mapping or a single-agent Cuefile document.
An update applies the supplied top-level fields to the selected declaration.
If an agent spans multiple files, specify the manifest ID for an update or
declaration removal. The response lists any remaining declarations.
Disabling writes `enabled: false` to the highest-precedence declaration.

CueMesh validates the candidate against the full composition and atomically
replaces the selected file. The writer reserializes the selected YAML or JSON
document. YAML formatting and comments may be lost. The result includes
`source: "cuefile"`, `restart_required: true`, and `enabled_after_restart`.
Restart the service to load the new declarations. Workspace profile fields
configured through `PATCH /api/v1/agents/{id}` keep their runtime precedence.

## Approvals and channels

Approval state is durable and frontend-controlled.

```text
GET  /api/v1/approvals
POST /api/v1/approvals/{approval_id}
```

Channels reuse the same agent/session model. A frontend can render channel
status from `GET /api/v1/channels` and send through
`POST /api/v1/channels/{id}/messages`. For WeCom WebSocket replies, include
the CueMesh `session_id` with `text`. A missing ID or a channel disconnected
for this account returns 400. A connected channel returns 409 if its latest
callback belongs to another session or no callback has arrived since reconnect.
Automatic replies keep the original request and stream IDs for each turn.
After reconnect, wait for a fresh callback in the same session before sending
a manual reply. Never retry a conflict against a different session.

The personal WeChat iLink bridge posts normalized events to
`POST /api/v1/channels/{id}/ingress`. Use the same CueMesh account to submit
an event and read its run. Replays reuse a run within that account, channel
and conversation. The separate signed WeCom HTTP route deduplicates events
per account and channel. A revoked account token returns 401 even when the
service permits anonymous loopback access.

WeCom chat IDs and Feishu reply targets are bound to agent sessions in SQLite.
A restarted service can reopen the same CueMesh conversation and its history.

Each channel includes a redacted `status` object with `configured`,
`transport`, and `connected`. It never returns secret values. WebSocket
channels report `connected` only for the account that owns the active
connection. Both `GET /api/v1/channels` and `GET /api/v1/connections` show
this account-specific status. A manifest-configured WeCom socket belongs to
the default owner.

See the [extension API](extensions.md) for plugin search, remote MCP bindings,
and `POST /api/v1/channels/{id}/ingress` for external bridges. A completed
prompt run includes `output` in `GET /api/v1/runs/{id}`.

## Usage and billing

```text
GET  /api/v1/usage
POST /api/v1/usage
GET  /api/v1/billing/usage
POST /api/v1/billing/usage
```

The summary includes request count, token counts, byte counts, and cost micros.
Filter by `agent_id` or `source` for per-agent and per-provider views.
Claude Code runs use the CLI's reported token usage and cost estimate when
available. CueMesh estimates token counts when the runtime provides no usage.

## Protocol adapters

Protocol clients can use `/agui`, `/a2a`, and `/api/v1/agents/{id}/acp`.
AG-UI maps each `threadId` to a durable CueMesh session for the selected
agent. An existing CueMesh session ID can be used as the thread ID. When a
client provides `runId`, retries of the same latest user message replay the
same run. The response emits a state snapshot with both IDs.

`POST /a2a` is JSON-RPC 2.0. Every response is `200` with either `result` or
`error`; errors carry `code`, `message`, and, when the run is fenced, `data`
with `needs_reconciliation` and `run_id`.

| Method | Behaviour |
| --- | --- |
| `message/send`, `tasks/send` | Accepts `params.agent_id`, `params.message` (with `messageId`), optional `message.contextId`. The message ID is the idempotency key and is scoped per context like every CueMesh idempotency key, so a retry that repeats both `messageId` and `contextId` returns the original run; without a context each send opens a new session and cannot be deduplicated. Blocking by default; `params.blocking: false` (or `configuration.blocking`) returns the run immediately. |
| `tasks/get` | `params.id` returns the task receipt, including artifacts for a completed run. |
| `tasks/cancel` | `params.id` requests cancellation of the underlying run. |
| `tasks/resubscribe`, `message/stream` | Server-sent `status-update` and `artifact-update` events for a run. `params.after` resumes at an event cursor. |

Task states map from the durable run status: `queued` → `submitted`,
`running`/`retry_wait`/`cancel_requested` → `working`, `completed` →
`completed`, `cancelled` → `canceled`, anything else → `failed`. A fenced run
stays `failed` with `needs_reconciliation` in `metadata`, so an A2A caller sees
the same truth as every other client instead of a placeholder success.

Set `entrypoints.acp.endpoint` to an HTTP JSON-RPC runtime on another host.
For bearer authentication set `entrypoints.acp.token_env` to the name of an
environment variable on the CueMesh host.
## Bots and schedules

```text
GET  /api/v1/bots
GET  /api/v1/bots/{id}
PUT  /api/v1/bots/{id}
POST /api/v1/bots/{id}/runs
GET  /api/v1/bots/{id}/schedules
PUT  /api/v1/bots/{id}/schedules/{schedule_id}
```

Save a Bot with `{"revision":0,"config":{...}}`. Its config includes
`name`, `agent_id`, `workflow_id`, `instance_id`, `input`, and `enabled`.
The Agent supplies its profile and the Cuefile supplies the roles, tools, and
steps. The instance ID pins the DCC target. Use the returned revision for
updates. Manual runs accept an `Idempotency-Key` and can test a paused Bot.

Schedule updates use the same revision envelope, with
`start_at_unix` in UTC epoch seconds, `interval_seconds` (5 to 31536000), and
`enabled`. Both the Bot and its schedule must be enabled for dispatch. Data
includes `next_run_at_unix`, `last_run_id`, and the last scheduling error.
SQLite advances the schedule and queues the execution in one transaction.
On recovery, elapsed intervals coalesce into one occurrence and an active
previous run prevents overlap. All schedule and manual runs return the same
team receipts. Terminal results enter the inbox with `target.team_run_id`
and `target.instance_id`.

## Workspaces, work items, and reviews

All routes are relative to `/api/v1`. Workspace data lives in the existing
CueMesh SQLite database and is available to Desktop and Web clients.

| Route | Purpose |
| --- | --- |
| `GET /workspaces`, `PUT /workspaces/{workspace}` | List visible workspaces or save a name |
| `GET,POST /workspaces/{workspace}/work-items` | List by cursor or create a triage item |
| `GET,PATCH .../work-items/{item}` | Read or change status and assignee using the current `revision` |
| `GET .../work-items/{item}/events?after={seq}` | Read ordered activity with `next_after` |
| `GET .../work-items/{item}/session` | Read the linked conversation |
| `GET,POST .../work-items/{item}/runs` | Read execution history or dispatch a saved Bot with `Idempotency-Key` |
| `GET,POST .../work-items/{item}/artifacts` | List versions or upload the first version |
| `POST .../artifacts/{artifact}/versions` | Append with `expected_version` |
| `GET .../artifacts/{artifact}/versions/{version}` | Download an exact version |
| `PUT .../artifacts/{artifact}/versions/{version}/review` | Record `approved` or `changes_requested` and an optional note |
| `GET,POST /workspaces/{workspace}/grants` | List or issue a device or plugin grant |
| `DELETE /workspaces/{workspace}/grants/{grant}` | Revoke the invitation and credential |
| `POST /work/pair`, `GET /work/me` | Exchange a one-time code or resolve the authenticated actor |
| `GET,POST /workspaces/{workspace}/triggers` | List or add signed webhook triggers |
| `DELETE .../triggers/{trigger}`, `GET .../triggers/{trigger}/deliveries` | Stop intake or page through accepted deliveries |

The instance owner configures workspace access, triggers, and Bot dispatch.
Viewer grants read their workspace. Operator grants also create, assign, and
transition items and upload artifacts. Reviewer device grants record
decisions using the authenticated grant ID. Plugin grants can be viewers or
operators. The owner can link an existing session when creating an item.
Scoped credentials use `Authorization: Bearer <token>` on work routes.
Remote Desktop pairing requires HTTPS. An invitation can be exchanged only
once before its expiry, and revocation applies to subsequent requests.

Work items move through `triage`, `ready`, `in_progress`, `in_review`, and
`done`. An item can also be closed and reopened. A stale item revision or
artifact append returns HTTP 412. A transition to `done` checks that the
latest version of each uploaded artifact is approved. Each version stores
up to 16 MiB of decoded bytes and a server-calculated SHA-256. Upload and
download bodies use base64 in their `data` field. A repeated identical review
returns the same decision. A conflicting decision returns HTTP 409.
Uploading another version starts a new review.

Send the raw JSON body to `POST /work/ingress/{trigger}` with
`X-CueMesh-Timestamp` as integer Unix seconds and `X-CueMesh-Signature` as
`sha256=<hex>`. Compute HMAC SHA-256 over the timestamp, a period, and the
exact body bytes. The trigger references a `CUEMESH_WEBHOOK_*` environment
variable. The server accepts timestamps within five minutes of its clock.
Include `event_id`, `event_type`, `external_id`, and `title`. The event-type
filter selects the trigger. A trigger without a Bot routes an item to triage.
A trigger with an enabled Bot dispatches its saved inputs and exact DCC
target for eligible work items. Replaying the same event returns its
original delivery receipt. Reusing its ID with a different body returns
HTTP 409.

### Calendar schedules

`PUT /bots/{bot}/schedules/{schedule}` accepts `revision` and `config`.
Fixed intervals take `interval_seconds`, `start_at_unix`, and `enabled`.
Calendar configuration takes `enabled` and
`calendar: {timezone, local_time, weekdays}`. Use an IANA timezone such as
`Asia/Tokyo`, an `HH:MM:SS` wall clock time, and ISO weekday numbers from
1 (Monday) to 7 (Sunday). The scheduler skips nonexistent daylight-saving
times and uses the earlier instant for a repeated local time. It persists
the next occurrence, coalesces missed occurrences, and skips dispatch when
the preceding run for that schedule is active.

## Tool calls, approvals and resuming

CueMesh already records tool activity and approval requests durably, so the
AG-UI stream projects them instead of leaving a client to guess:

| CueMesh event | AG-UI event |
| --- | --- |
| `prompt.tool.started` | `TOOL_CALL_START` with `toolCallId`, `toolCallName`, `parentMessageId` |
| `prompt.tool.completed`, `prompt.tool.failed` | `TOOL_CALL_END` |
| `prompt.approval.requested` | `CUSTOM` with `name: "cuemesh.approval.requested"` and the approval payload as `value` |
| `prompt.approval.resolved` | `CUSTOM` with `name: "cuemesh.approval.resolved"` |

A run that is waiting for approval therefore looks like a tool call plus an
interrupt a client can render, not like a stalled stream. The approval decision
itself goes through the approvals API; the stream only reports it.

Send `after` on `POST /agui` to resume a dropped stream from an event cursor.
The cursor is the same one `GET /api/v1/runs/{id}/events` uses, so a client can
switch transports mid-run without losing tool calls or approvals.

`STATE_DELTA` and step events are not emitted: CueMesh does not own a client
state model, and inventing one here would be a second source of truth.

## Run lineage

A run can name the run it was started on behalf of
([ADR 0006](adr/0006-event-fanout-and-run-lineage.md)):

```http
POST /api/v1/sessions/{session}/runs
Content-Type: application/json

{"content": "Render the turntable", "parent_run_id": "run_parent",
 "on_parent_cancel": "request_cancel"}
```

`on_parent_cancel` is `request_cancel` (default) or `abandon`. Subagent
assignment accepts `parent_run_id` (a run in the delegating session), and team
workflow step runs are linked to their team run automatically.

- `POST /api/v1/runs/{id}/cancel` cancels every `request_cancel` descendant in
  the same transaction: a queued child is cancelled, a running child becomes
  `cancel_requested`. An `abandon` child and everything below it keep running.
- A parent that completes or fails leaves its children alone; delegated work
  normally outlives the turn that started it.
- Cancelling again re-walks the tree, so an interrupted cascade is repaired by
  repeating the call.
- `GET /api/v1/runs/{id}/children` returns `parent` (or `null`) and the direct
  `children` with their `status`, `agent_id`, `session_id` and policy.

Linking a run to a different parent, to itself, or into a cycle is refused
(409 / 400). Lineage is local execution state and is not synchronized to a hub.

## Goals: budgets for a run tree

A **goal** bounds everything a run tree may do
([ADR 0007](adr/0007-goals-bound-a-run-tree.md)). Attach it to the **root**
run, at creation or afterwards:

```http
POST /api/v1/sessions/{session}/runs
Content-Type: application/json

{"content": "Ship the turntable",
 "goal": {"objective": "ship the turntable", "max_runs": 20,
          "max_total_tokens": 400000, "deadline": "2026-12-10T18:00:00Z"}}
```

```http
PUT /api/v1/runs/{root}/goal
{"objective": "ship the turntable", "max_runs": 20}
```

| Limit | Counts |
| --- | --- |
| `max_runs` | Runs in the tree admitted to execution, including the root |
| `max_total_tokens` | Input + output tokens recorded for the tree's runs |
| `max_cost_micros` | Recorded cost; only runtimes that report cost are bounded |
| `deadline` | No run in the tree starts after this RFC 3339 instant |

- **Enforced at claim time**, in the claim transaction. A run whose tree has
  reached a limit is never dispatched: it ends `cancelled` with
  `error = "goal_limit:<limit>"`, and the goal becomes `exhausted` with
  `stop_reason`.
- **The tree is wound down**: runs that have not started (through
  `request_cancel` edges) are cancelled.
- **A run already executing is never stopped by a limit.** It stays `running`,
  finishes its turn, and its output and usage are kept; the overshoot is at most
  the work already in flight. Anything it delegates afterwards is refused.
- A run created with `goal` or `parent_run_id` is stored together with its goal
  or parent link, so even the first claim is bounded.
- `max_runs` counts distinct runs: a run already admitted (a team run resuming
  after deferral) is not refused by it. Token and cost usage is attributed to
  the run that produced it, so roots sharing a session have separate budgets. The goal is part of the `Idempotency-Key` fingerprint:
  retrying the same key with a different or missing goal is 409.
- `abandon` subtrees survive a *cancel*, but still count against the goal.
- `GET /api/v1/runs/{id}/goal` works for any run in the tree and returns `goal`,
  `used` and `remaining` per declared limit, so a leader can check its budget
  before delegating more.
- A goal belongs to a root: setting one on a child, or with `parent_run_id`, is
  400. Repeating the same goal is a no-op; a different goal for the same root is
  409. Goals are local execution state and are not synchronized to a hub.
