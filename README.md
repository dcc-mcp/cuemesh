# CueMesh

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/lockup-dark.svg">
  <img src="docs/brand/lockup-light.svg" width="260" alt="CueMesh">
</picture>

CueMesh is a lightweight, local-first backend for building apps around existing
agents. One HTTP API connects agent runtimes and MCP tools, keeps conversation
history, and runs durable tasks. Start with a single process and SQLite.

[Download the CueMesh brand kit](docs/brand/cuemesh-brand-kit.zip?raw=true) for desktop, web, mobile, and social media.

## Build a team

Copy the two folders under `skills/` into your agent's skill directory. Use the [team Skill](skills/cuemesh-teams/SKILL.md) to configure agent roles,
instructions and WeCom, Feishu, or [personal WeChat](docs/wechat.md) routing. The [extensions Skill](skills/cuemesh-extensions/SKILL.md)
covers per-agent MCP plugins, marketplace discovery and custom channel bridges.
See the [extension API](docs/extensions.md) for the catalog and the Python
SuperAgent workflow.

## Local development

Install [vx](https://github.com/vx-org/vx). The repository declares tool
versions in `vx.toml` and `rust-toolchain.toml`. List recipes with
`vx just --list`.

```sh
vx sync
vx just test
vx just build
```

Create a directory with one or more `*.cuemesh.yaml` files. An optional `cuemesh.yaml` controls include order.
To validate the example manifests and start the local server:

```sh
vx just check-manifests
vx just dev
```

See the [frontend contract](docs/frontend-contract.md) for the local HTTP API. An `unknown` capability omits `items`; a confirmed empty capability returns an empty array.

Agent manifests can declare `name`, `avatar`, `provider`, `model`, `description`,
and `instructions`. CueMesh returns these fields from `/api/v1/agents` so a
frontend can bind a named Claude or other upstream agent without duplicating
provider metadata.

WorkBuddy is a first-class manifest agent type. The local WorkBuddy/CodeBuddy
runtime can be launched through its official `codebuddy --acp` stdio entrypoint.
WorkBuddy Enterprise uses a separate endpoint overlay because its ACP URL and
short-lived token come from the OpenAPI session flow.

Set `CUEMESH_HOME` to move the CueMesh runtime root. The default is
`~/.cuemesh`, with `manifests`, `data`, `run`, `logs`, and `upgrades` below it.
Use `cuemesh paths` to inspect the resolved locations.

CueMesh defaults to `localfs` storage. Sessions, messages, events, tasks,
usage, approvals, channel idempotency, and local artifacts stay under
`CUEMESH_HOME` and do not require Postgres, COS, or another external service.
In a remote deployment, the same mode uses the remote machine's local disk or
its mounted container volume. Multiple cloud replicas need one shared
transactional database when they must coordinate the same task queue.

CueMesh also owns the local daemon lifecycle. `daemon start` launches the
supervisor, `daemon status` reports supervisor liveness, and `daemon stop`
stops the complete process tree. The supervisor restarts the HTTP service and
the SQLite database keeps sessions, messages, events, runs, usage records, and
queued tasks across service replacement. Unix uses a process group, while
Windows uses native process-tree termination.

Remote mode requires `CUEMESH_TOKEN`.

```powershell
$env:CUEMESH_TOKEN = "local-test-token"
vx cargo run --locked --bin cuemesh -- serve --mode remote --bind 0.0.0.0:7474 --dir .\examples\cuemesh
```

## DCC-MCP Desktop integration

The example CueMesh targets the local DCC-MCP gateway at `http://127.0.0.1:9765`. Set `CUEMESH_DCC_MCP_URL` when the gateway uses another address. The `dcc-mcp` adapter discovers gateway tools, loads a declared progressive skill when the gateway reports `skill-not-loaded`, retries the call, and persists the resulting run.

```powershell
vx just dev
```

The local test fixture uses the Blender agent and its declared `blender-animation` and `blender-scene` skills.

Custom frontends can use the backend contract in
`docs/frontend-contract.md`. Set `CUEMESH_CORS_ORIGINS` to a comma-separated
origin allowlist for a frontend hosted on another origin.

Python integrations can install the zero-dependency client from `python/`.
It exposes synchronous and async calls for sessions, history, durable tasks,
channels, usage, MCP, ACP, A2A, and AG-UI. See `python/README.md`.

The real Monica, WorkBuddy, Feishu, WeCom, and DCC-MCP checks are documented
in `docs/real-e2e.md`.

## CueMesh Chat in AuroraView

Start a CueMesh server with an ACP chat agent such as `examples/claude`.
Check out the standalone Agent UI in a sibling directory at the same revision as CI.

```powershell
vx git clone https://github.com/try-auroraview/auroraview-agent-ui.git ../auroraview-agent-ui
vx git -C ../auroraview-agent-ui checkout --detach 790a5a92b4b3e2a8d5606395859a6beb15e0cb5e
```

Install, build and preview Web Chat from the repository root.

```powershell
vx just install-web
$env:CUEMESH_API_URL = "http://127.0.0.1:7474"
vx just build-web
vx just preview-web
```

From another terminal, open the compiled frontend in AuroraView.

```powershell
auroraview-cli run --url http://127.0.0.1:7510/ --title "CueMesh Chat"
```

CueMesh persists the session and message history. The sidebar groups existing
sessions by Agent and searches titles drawn from each first user message. The client reads prompt
events by cursor and displays the active agent's manifest profile. Set
`CUEMESH_API_TOKEN` on the preview process if the backend requires bearer auth.
For a hosted frontend, serve `web/chat/dist` with `/api/v1` routed to CueMesh.

## CueMesh Console and durable tasks

Open the local server root at `http://127.0.0.1:7476/` to use the CueMesh
Console. It exercises agent selection, sessions, messages, channels, scheduler
health, and durable prompt tasks from the same API used by a frontend.

Submit a turn at `POST /api/v1/sessions/{id}/runs` and subscribe to
`GET /api/v1/runs/{id}/events`. Event streams replay from a cursor and follow
new events. A run stream closes after the run reaches a terminal state.
Use `POST /api/v1/sessions/import` to bring existing conversations into CueMesh.

Create a durable prompt task through the backend with `POST /api/v1/tasks`.
Tasks are stored in SQLite, claimed with a lease, retried with backoff, and
returned to retryable state when the service starts again.

Run the local supervisor when the process itself should be restarted after an
exit.

```powershell
cuemesh supervise --mode local --bind 127.0.0.1:7476 --dir .\examples\claude --database .\data\cuemesh.db
```

For a persistent daemon with an inspectable state file, use the lifecycle
commands instead.

```powershell
cuemesh daemon start --bind 127.0.0.1:7476 --dir .\manifests --database .\data\cuemesh.db
cuemesh daemon status
cuemesh daemon stop
```

The same scheduler can run in multiple CueMesh instances. Each worker claims a
SQLite task lease with an instance owner and renews it until completion. A
second instance leaves another worker's active lease intact. SQLite is suitable
for same-host or shared-volume tests. Cloud replicas should point to one shared
database backend when the Postgres adapter is added.

Use `cuemesh update check --manifest release.json` to check a local release
manifest. Its `binary` path resolves relative to the manifest and its `sha256`
comes from the trusted release source. Use `cuemesh update apply --manifest
release.json` to verify and stage the binary under `CUEMESH_HOME/upgrades`.
Start a loopback-only local supervisor with `CUEMESH_AUTO_UPGRADE=apply` to
select the verified candidate at the next worker launch. The supervisor
verifies the staged file again and falls back to the current binary if the
candidate cannot start. Worker restarts continue through the same SQLite database.

## Manage agents and conversations

Management commands discover the local service through `CUEMESH_HOME`.
Use `--url` or `CUEMESH_API_URL` for an explicit service. Set `CUEMESH_TOKEN`
in the environment for a protected listener. Commands return JSON by
default and also accept `--output table`.

```sh
cuemesh agents list
cuemesh agents get blender-studio
cuemesh sessions create blender-studio
cuemesh sessions list
cuemesh sessions get <session-id>
cuemesh sessions send <session-id> --content "The review notes are ready."
cuemesh sessions run <session-id> --content "Summarize the review notes."
cuemesh sessions messages <session-id>
cuemesh runs get <run-id>
cuemesh runs events <run-id>
cuemesh tasks list
cuemesh tasks get <task-id>
cuemesh tasks cancel <task-id>
```

`sessions send` appends a message. `sessions run` queues an agent turn.
Both take optional `--context` JSON or `--context-file`. Supply
`--idempotency-key` when resubmitting the same run request.

```sh
cuemesh agents create --file ./agent.yaml
cuemesh agents update my-agent --file ./changes.yaml
cuemesh agents disable my-agent
cuemesh agents delete my-agent --manifest studio
```

Cuefile writes use the local loopback service. The result identifies the
file and whether the agent will be active after a restart. See the
[Cuefile API contract](docs/frontend-contract.md#cuefile-agent-changes)
for source selection and serialization behavior.

## Current boundary

The DCC-MCP adapter connects to a declared endpoint or the local gateway at
`http://127.0.0.1:9765`. It discovers gateway tools, loads skills, and calls tools.
ACP, AG-UI, and A2A are available for protocol clients. The
[frontend contract](docs/frontend-contract.md) describes the current
conversation and event behavior. See [Inbox, settings and backups](docs/inbox-and-settings.md)
for cross-client inbox state, runtime checks, and workspace snapshots.
