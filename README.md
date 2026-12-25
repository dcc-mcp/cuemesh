# CueMesh

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/lockup-dark.svg">
  <img src="docs/brand/lockup-light.svg" width="260" alt="CueMesh">
</picture>

CueMesh is a lightweight, local-first backend for building apps around existing
agents. One HTTP API connects agent runtimes and MCP tools, keeps conversation
history, and runs durable tasks. Start with a single process and SQLite.

[Download the CueMesh brand kit](docs/brand/cuemesh-brand-kit.zip) for desktop, web, mobile, and social media.

## Start here

Each first check assumes a local `cuemesh serve` at `http://127.0.0.1:7474` from a [downloaded build](#download-a-build) unless the row names another mode.

| Path | First check | Credentials and run mode | Read next |
| --- | --- | --- | --- |
| **Agents and SDKs** | Run `cuemesh serve`, then `cuemesh agents list` or `GET /api/v1/agents` from a second terminal. | No CueMesh token on a local loopback service. Live replies need the runtime's own sign-in for Claude Code, Codex or WorkBuddy Code. Remote mode requires `CUEMESH_TOKEN`. | [First-run walkthrough](skills/cuemesh-quickstart/references/first-run.md) · [Quickstart Skill](skills/cuemesh-quickstart/SKILL.md) · [Runtime presets](examples/integrations/) · [Python client](python/README.md) |
| **Chat and frontends** | Start with `--web-enabled true` (or `CUEMESH_WEB_ENABLED=true`, or enable `web-ui` in `cuemesh.patch.yaml`), then open `http://127.0.0.1:7474/` for Web Chat or `/console` for the Console. A custom client checks that `GET /api/v1/runtime` returns `api_version: "v1"`. | The built-in Web UI is disabled by default so API/headless hosts expose only APIs; pass `--web-dir <DIR>` / `CUEMESH_WEB_DIR` to serve a custom bundle. Remote services need the token at Web Chat sign-in or as `Authorization: Bearer`. A frontend on another origin needs `CUEMESH_CORS_ORIGINS`. Self-hosted Web Chat proxies `/api/v1` to CueMesh on the same origin. | [Frontend contract](docs/frontend-contract.md#connect) · [Host Web Chat separately](skills/cuemesh-quickstart/references/first-run.md#host-the-static-web-chat-separately) |
| **Bots, channels and bridges** | Add an overlay from `examples/channels/` to a manifest directory, run `cuemesh check --dir ./my-team`, start with the same `--dir`, and read each channel's `status` from `GET /api/v1/channels`. | Inject platform credentials into the service or bridge at runtime. Personal WeChat pairs by QR code. Custom bridges post to `/api/v1/channels/{id}/ingress` with `CUEMESH_TOKEN`. Subscription relays use a scoped `cm_sub_` grant, never the owner token. | [Channel overlays](skills/cuemesh-quickstart/references/channels.md) · [Personal WeChat](docs/wechat.md) · [Channel adapters](docs/extensions.md#channel-adapters) · [Subscription relays](docs/subscriptions.md#remote-and-enterprise-wechat-wecom) |
| **DCC and Desktop** | Find a live DCC with `dccmcp list`. A host app starts `cuemesh serve --mode local --bind 127.0.0.1:0 --owner-pid <host-pid>` and confirms `GET /api/v1/runtime` returns `api_version: "v1"`. | CueMesh reaches the DCC-MCP gateway at `http://127.0.0.1:9765` or `CUEMESH_DCC_MCP_URL`; keep it private. The host passes a private `CUEMESH_HOME` and a random `CUEMESH_TOKEN` of at least 32 bytes in the child environment. | [DCC-MCP Desktop integration](#dcc-mcp-desktop-integration) · [Desktop integration contract](docs/desktop-integration.md#start-an-owned-service) |
| **Tasks, workflows and automation** | Queue a prompt from `/console` or `POST /api/v1/tasks`, then run `cuemesh tasks list`. A five-minute bot schedule reports its receipts at `GET /api/v1/runs`. | Send the API token when the service requires one. A webhook trigger needs a `CUEMESH_WEBHOOK_*` secret of at least 32 bytes on the service host. Agent processes never receive the service token. | [Durable work](docs/frontend-contract.md#durable-work) · [Team workflows](docs/frontend-contract.md#team-workflows) · [Automation](docs/automation.md) · [Automation Skill](skills/cuemesh-automation/SKILL.md) |
| **Usage and cost** | `GET /api/v1/usage?group_by=agent` or Python `client.usage()` returns request, token, byte and `cost_micros` totals with the records. Goals limit a run tree by runs, tokens, reported cost or deadline. | Send the API token when the service requires one. CueMesh records usage and does not price it: tokens are estimated when a runtime reports none, and cost comes only from runtime reports or `POST /api/v1/usage`. `/api/v1/billing/usage` returns the same data; there are no payments, invoices, plans or settlement. | [Usage API](docs/frontend-contract.md#usage-and-billing) · [Usage filters](docs/inbox-and-settings.md#settings) · [Run-tree goals](docs/frontend-contract.md#goals-budgets-for-a-run-tree) |
| **Super Agent, MCP Skills & Gear Evolution** | Run `cuemesh config dump --profile superagent`, connect external agents via `cuemesh mcp --mode super-agent --caller codex` (`/mcp/super-agent`, `<= 7` meta-tools + SEP-2640 `skills/list`), or delegate via `cuemesh delegate`. | Account-isolated (`ScopedState`). Evolution playbooks (ACE, GEPA, RRSI, OPRO, DarwinX, Curriculum) never mutate live routing without explicit `evaluate` → `promote` review (`If-Match` + digest). | [Super Agent Harness guide](docs/super-agent-harness.md) · [`super-agent` MCP contract](docs/super-agent-mcp-contract.md) · [Issues, Library & Runtimes contract](docs/issues-and-library-contract.md) · [ADR 0009](docs/adr/0009-super-agent-harness-skills-mcp-and-gear-evolution.md) |

## Build a team

Copy the relevant folders under `skills/` into your agent's skill directory. The [quickstart Skill](skills/cuemesh-quickstart/SKILL.md) walks through the first saved conversation. Use the [team Skill](skills/cuemesh-teams/SKILL.md) to configure agent roles,
instructions and WeCom, Feishu, or [personal WeChat](docs/wechat.md) routing. The [extensions Skill](skills/cuemesh-extensions/SKILL.md)
covers per-agent MCP plugins, marketplace discovery and custom channel bridges.
See the [extension API](docs/extensions.md) for the catalog and the Python
SuperAgent workflow.

These folders use the portable Agent Skills format: each directory needs only a
`SKILL.md` plus its own references and assets. They are not DCC-MCP gateway
skills, so they do not declare `tools.yaml`; CueMesh discovers the gateway-side
tool contract over MCP.

## Download a build

[Distribution runs on main](https://github.com/dcc-mcp/cuemesh/actions/workflows/distribution.yml?query=branch%3Amain)
contain native packages for Windows x86-64, Linux x86-64 and macOS Apple
Silicon. The artifact name includes the source commit. Download the matching
archive and its SHA-256 sidecar, verify the sidecar, and extract the archive.
These are CI builds, distinct from [versioned releases](https://github.com/dcc-mcp/cuemesh/releases).

Run the executable from the extracted directory in PowerShell.

```powershell
.\cuemesh.exe --version
.\cuemesh.exe update check --manifest release.json
.\cuemesh.exe serve --web-enabled true
```

The built-in Web UI (`/` and `/console`) is disabled by default; enable it with
`--web-enabled true`, `CUEMESH_WEB_ENABLED=true`, a custom bundle via
`--web-dir <DIR>` / `CUEMESH_WEB_DIR`, or a profile patch (`{ id: "web-ui", disabled: false }`).
When enabled, open `http://127.0.0.1:7474/` for the embedded Web Chat and `/console` for
the lightweight Console. When the default local manifest directory is empty,
CueMesh checks installed runtimes on the service host with bounded concurrency
(up to 4 parallel probes, 300s cache TTL with fast `PATH` diffing, and
`GET /api/v1/runtimes?refresh=true`) and recommends the first ready one in
priority order: Claude Code, Codex, WorkBuddy Code, Grok Bot, Cursor,
OpenCode, followed by Gemini CLI, GitHub Copilot, Qwen Code, Kimi CLI, Goose,
Kiro CLI, Hermes Agent, OpenClaw, Cline, Qoder, Auggie, Mistral Vibe,
Pi (native RPC), Pi ACP, DeepSeek Harness (DSH) and OpenMausBot. Settings show missing or
pending runtimes without starting a login. Existing manifests, explicit choices and saved sessions are preserved.
Default sessions use a workspace under `CUEMESH_HOME`.
Use `./cuemesh` on Linux or macOS. The packaged
[first-run walkthrough](skills/cuemesh-quickstart/references/first-run.md)
covers the built-in ACP CLI runtimes and recovering a conversation after
restart. The archive includes [channel overlays](skills/cuemesh-quickstart/references/channels.md)
for WeCom, personal WeChat, and Feishu, along with the Python client and bridge
wheel. Native Linux uses the OS OpenSSL 3 runtime (`libssl3` on Ubuntu 22.04).

The versioned Web Chat zip contains the same frontend files for independent
hosting. Serve it with `/api/v1` proxied to CueMesh on the same origin.

## Run with Docker or Podman

Load the CI image with `docker load -i cuemesh-linux-amd64-image.tar.gz` and
use the printed `cuemesh-ci:<commit>` tag. For a versioned deployment, use
the release's `cuemesh-image-digest.txt` when available. Export a unique
`CUEMESH_TOKEN` using your secret store and use a named volume.

```sh
docker volume create cuemesh-runtime
docker run --rm -p 127.0.0.1:7474:7474 -e CUEMESH_TOKEN -e CUEMESH_WEB_ENABLED=true \
  -v cuemesh-runtime:/var/lib/cuemesh cuemesh-ci:COMMIT_FROM_DOCKER_LOAD
```

Use the same commands with Podman (omit `CUEMESH_WEB_ENABLED=true` to run API-only). Sign in to Web Chat using the CueMesh
token. For a remote host, tunnel the loopback port over SSH or terminate TLS
at a trusted reverse proxy. Keep the token required and turn off buffering
for event streams. Run one process per SQLite volume.
For a separate or managed database, see [PostgreSQL persistence](docs/postgresql.md).

Web Chat, the Console, and the API run in the base image. The
[runtime walkthrough](skills/cuemesh-quickstart/references/first-run.md#start-with-docker-on-a-linux-host)
includes a derived image for the upstream you choose. `127.0.0.1` inside the
container is the container itself.
Provide `CUEMESH_DCC_MCP_URL` as an address reachable from the engine, or use
the documented engine host gateway. Keep the DCC gateway private. For
self-hosted integrations, mount a directory of your own manifests at
`/app/manifests` and inject upstream credentials at runtime, not at image build.
See the [real environment checks](docs/real-e2e.md) for the local Desktop
handshake and provider-specific checks.

### Supported runtimes and Magpie bridge

CueMesh prioritizes **Claude Code**, **Codex**, **WorkBuddy Code** (with `codebuddy` accepted as a manifest alias), and **Grok Bot**, speaks **Pi**'s native `--mode rpc` protocol directly and supports the legacy **Pi ACP** adapter, discovers mainstream stdio ACP CLIs (**Cursor**, **OpenCode**, **Gemini CLI**, **GitHub Copilot**, **Qwen Code**, **Kimi CLI**, **Goose**, **Kiro CLI**, **Hermes Agent**, **OpenClaw**, **Cline**, **Qoder**, **Auggie**, **Mistral Vibe**, **Pi ACP**, **DeepSeek Harness**), connects to the local **OpenMausBot** Bot API, and includes direct `type: model-api` presets (**Magpie**, **OpenAI Responses**, **OpenAI Chat**, **Anthropic Messages**, **Google Gemini**) under `examples/integrations/`.

If you need to connect other models, custom endpoints, or third-party gateways, we recommend bridging them through **Magpie** as a local relay rather than adding ad-hoc provider overrides directly to CueMesh. Magpie handles model catalog mapping and protocol translation while keeping CueMesh's runtime contract clean.

### Integration gateway and personal agent state

Use [reviewed playbooks](docs/evolution.md) to improve an agent's history and memory
search or suggest an enabled Skill from past selections. Start with
`cuemesh evolution show <agent-id>`. Experiments run locally and activation is explicit.

Web and Desktop clients can use the [integration catalog](docs/integration-api.md) to discover configured operations rather than guessing what a provider supports. The [activity, recall and session recovery APIs](docs/activity-and-recall.md) let clients reopen saved state and render the same durable feed without contacting an upstream agent. Use [subscriptions and terminal caches](docs/subscriptions.md) to share a saved view across devices or let a scoped consumer follow it. For workstations that must keep working offline against a central server, see [hybrid local/hub sync](docs/hybrid-sync.md). These are single-owner APIs; workspace grants are not an authorization model for a shared personal feed.

### External task services

[Multica](https://github.com/multica-ai/multica) is an optional upstream task
service to assess separately. Its public API is versioned independently of
CueMesh. A compatible adapter must verify workspace authorization, task
assignment, idempotency, progress and recovery against the selected upstream
version before sending work. The packaged Claude Code, Codex and WorkBuddy Code
examples do not require an external task service.

### Maintainer release gate

Distribution builds the Web Chat bundle once and uses it for the static zip,
native executable archives, and image. It tests the extracted archives and
Linux image on PRs and pushes to `main`. Maintainers enable release jobs with
the `CUEMESH_RELEASE_READY=true` repository Actions variable. Release Please
uses the configured `PERSONAL_ACCESS_TOKEN` or the workflow token with its
existing repository permissions.
For a local native distribution build, prepare the Web Chat bundle and client
wheel, then run `vx just build-distribution`. This remaps compiler source paths
and statically links the Windows C runtime before `scripts/package_distribution.py`
verifies and archives the executable. The Windows check rejects a separate
Visual C++ runtime dependency.
A release requires a draft whose versioned tag matches the tested main commit.
A fresh dispatch on that same main commit can resume a partial draft. CI
pushes the tested image with `GITHUB_TOKEN`, pulls and verifies it by digest,
then verifies all uploaded asset names and SHA-256 digests before publishing.

If GHCR reports `permission_denied: write_package`, open the existing
`dcc-mcp/cuemesh` package settings and add the `dcc-mcp/cuemesh` repository
under **Manage Actions access** with **Write**. The workflow token needs both
the workflow's `packages: write` setting and permission on the package.
Package visibility is an independent audience decision.
[GitHub package access](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)

For the existing `v0.2.0` draft, after an authorized maintainer grants access
and decides to publish, rerun just `release-assets` in the original run while
its artifacts and the job rerun are available.

```sh
gh run rerun 46476042009 --job 142054915012 --repo dcc-mcp/cuemesh
```

That job uses the original commit and assets. The embedded Web Chat, presets,
and wheel require a later release tag.
[GitHub job reruns](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs)


## Local development

For a source image with embedded Web Chat, check out the pinned shared UI
sibling described below, run `vx just install-web build-web build-python-wheel`,
then run `docker build -f Containerfile -t cuemesh:local .` or use Podman.
A plain Cargo build serves the lightweight Console at `/` when Web UI is enabled
(`--web-enabled true` or `CUEMESH_WEB_ENABLED=true`). Pass
`--features web-chat` to embed the built Web Chat in a local CLI build.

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

### Local runtimes

| Agent ID | Local entrypoint | Preset |
| --- | --- | --- |
| `workbuddy` | WorkBuddy Code uses `codebuddy --acp`. Existing `type: codebuddy` manifests still work. | [WorkBuddy Code](examples/integrations/workbuddy/cuemesh.yaml) |
| `grok-bot` | Grok Bot ACP bridge or the native Grok CLI with `grok agent stdio` | [Grok Bot](examples/integrations/grok-bot/cuemesh.yaml) |
| `dsh` | DeepSeek Harness with `dsh --profile acp` | [DSH](examples/integrations/dsh/cuemesh.yaml) |
| `openmausbot` | Local Bot API with `CUEMESH_OPENMAUSBOT_URL` and `CUEMESH_OPENMAUSBOT_KEY` | [OpenMausBot](examples/integrations/openmausbot/cuemesh.yaml) |

See [local setup and readiness checks](docs/runtime-adapters.md#local-runtime-setup).
Each preset works independently with `cuemesh serve --dir examples/integrations/<id>`.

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
stops the complete process tree. The supervisor restarts the HTTP service with
an increasing delay, and the configured database keeps sessions, messages,
events, runs, usage records, and queued tasks across service replacement.
Each `CUEMESH_HOME` runs at most one service. Agent runtimes start in their own
process tree, a job object on Windows and a process group on Unix, so
cancellation and shutdown also stop the processes they started.
`--owner-pid` stops the service when a host application exits. See
[Desktop integration](docs/desktop-integration.md) for the lifecycle contract,
exit codes and security defaults.

Remote mode requires `CUEMESH_TOKEN`.

```powershell
$env:CUEMESH_TOKEN = "local-test-token"
vx cargo run --locked --bin cuemesh -- serve --mode remote --bind 0.0.0.0:7474 --dir .\examples\cuemesh
```

## DCC-MCP Desktop integration

Use the official `dccmcp` CLI as the standard installation and control path for
DCC-MCP. Install it from the [DCCMCP CLI releases](https://github.com/dcc-mcp/dcc-mcp-cli#install),
then discover a live DCC instance and call its tools through the CLI:

```sh
dccmcp dcc-types
dccmcp list
dccmcp mcp initialize --url http://127.0.0.1:9765/mcp
dccmcp mcp tools list --url http://127.0.0.1:9765/mcp
dccmcp mcp tools call --url http://127.0.0.1:9765/mcp \
  --name <tool-name> --json '{"key":"value"}'
```

Set `CUEMESH_DCC_MCP_URL` when CueMesh should reach a gateway at another
address. The adapter discovers gateway tools, loads a declared progressive
skill when the gateway reports `skill-not-loaded`, retries the call, and
persists the resulting run. The `cuemesh` executable below is the CueMesh
service itself, not a DCC-MCP installation path.

Desktop starts, discovers and stops CueMesh through the
[Desktop integration contract](docs/desktop-integration.md).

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

The real WorkBuddy, Feishu, WeCom, and DCC-MCP checks are documented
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
Tasks are persisted and claimed with a renewable lease. On restart the UI can read the last committed state immediately. Queued work can proceed; another worker's unexpired lease is respected. A prompt that crossed the dispatch marker but lost its final receipt is **not** replayed. Its session requires [explicit reconciliation](docs/activity-and-recall.md#desktop-restart-sequence) before new work may proceed.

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

CueMesh workers claim tasks with an instance-owned lease and renew it until
completion. Services coordinating the same queue across hosts can share one
[PostgreSQL database and schema](docs/postgresql.md).

Use `cuemesh update check --manifest release.json` to check a local release
manifest. Its `binary` path resolves relative to the manifest and its `sha256`
comes from the trusted release source. Use `cuemesh update apply --manifest
release.json` to verify and stage the binary under `CUEMESH_HOME/upgrades`.
Start a loopback-only local supervisor with `CUEMESH_AUTO_UPGRADE=apply` to
select the verified candidate at the next worker launch. The supervisor
verifies the staged file again and falls back to the current binary if the
candidate cannot start. Worker restarts continue through the same database.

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
