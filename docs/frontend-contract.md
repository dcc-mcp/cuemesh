# CueMesh frontend contract

CueMesh connects agent workspaces to local and remote runtimes through one API.
It supplies agent profiles, conversations, tasks, channels, and usage data for
Web, desktop, and other clients.

See [Inbox, settings and backups](inbox-and-settings.md) for inbox SSE,
provider checks, connections, devices, history migration, and backup restore.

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
mounted volume.

`/api/v1/runtimes` returns configured agents in `runtimes` and recognized
commands on the service host's PATH in `installed_commands`. An installed
command can be used to configure an agent. Entrypoint metadata reports local
executable availability or endpoint configuration. Use a session request to
verify that the selected runtime can respond.

For a remote deployment, send `Authorization: Bearer <CUEMESH_TOKEN>` or
`x-cuemesh-token: <CUEMESH_TOKEN>`. The token grants instance-wide access.
Set `CUEMESH_CORS_ORIGINS` to a comma-separated origin allowlist for
cross-origin frontends.

## Agent workspace

Use `GET /api/v1/agents/{id}` for the identity card. The response includes the
name, avatar, provider, model, description, instructions, declared capabilities,
and manifest sources. Use the capability status before rendering a feature.
`supported` with an empty `items` array means confirmed empty. `unknown` means
the frontend should show an unconfirmed state and wait for discovery.

The feature panels map to these routes.

| Frontend feature | CueMesh route |
| --- | --- |
| Skills | `/api/v1/agents/{id}/skills` |
| MCP servers | `/api/v1/agents/{id}/mcp` |
| MCP tools | `/api/v1/agents/{id}/mcp/{server}/tools` |
| Tool call | `POST /api/v1/agents/{id}/mcp/{server}/tools/{tool}/call` |
| Computers | `/api/v1/agents/{id}/computers` |
| Routines | `/api/v1/agents/{id}/routines` |
| Protocol card | `/.well-known/agent-card.json` |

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

Run submission returns HTTP 202 and a durable run ID. Send an
`Idempotency-Key` to safely repeat a submission within the same session.
Reusing a key with a different request returns HTTP 409. Runs are executed
one at a time per session, including across workers sharing the database.

Both SSE endpoints replay stored events and then follow new events. Start with
`after=-1` or omit the cursor. Reconnect with `Last-Event-ID` or
`?after=<seq>` to resume after the last processed event. Run streams close
after completion, failure, or cancellation. Session streams stay open. The
JSON event endpoint returns one batch and a `next_after` cursor.

A running cancellation enters `cancel_requested` until the worker stops
publishing that run and releases its lease. Local processes are stopped when
possible. A remote provider may already have performed side effects.

Session import accepts `agent_id` and an ordered `messages` array. Each
message has `role` (`user` or `assistant`), `content`, and an optional RFC3339
`created_at`. Supply `source` with `external_id` to deduplicate an external
transcript. A conflicting import returns HTTP 409. Imported messages are
stored as history and can be used by the next run.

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

Tasks are claimed through an atomic lease. Multiple CueMesh instances can use
one shared database. The task response exposes `lease_owner` while work is
running, and the scheduler leaves another instance's active lease intact.

## Approvals and channels

Approval state is durable and frontend-controlled.

```text
GET  /api/v1/approvals
POST /api/v1/approvals/{approval_id}
```

Channels reuse the same agent/session model. A frontend can render channel
status from `GET /api/v1/channels` and send through
`POST /api/v1/channels/{id}/messages`. Feishu and WeCom inbound events enter
through their signed backend routes and do not require a separate frontend
protocol.

WeCom chat IDs and Feishu reply targets are bound to agent sessions in SQLite.
A restarted service can reopen the same CueMesh conversation and its history.

Each channel includes a redacted `status` object with `configured`,
`transport`, and `connected`. It never returns secret values. WebSocket
channels report `connected` only after the CueMesh process has an active
connection to the platform.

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

Set `entrypoints.acp.endpoint` to an HTTP JSON-RPC runtime on another host.
For bearer authentication set `entrypoints.acp.token_env` to the name of an
environment variable on the CueMesh host.
