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

## Download a build

[Distribution runs on main](https://github.com/dcc-mcp/cuemesh/actions/workflows/distribution.yml?query=branch%3Amain)
contain native packages for Windows x86-64, Linux x86-64 and macOS Apple
Silicon. The artifact name includes the source commit. Download the matching
archive and its SHA-256 sidecar, verify the sidecar, and extract the archive.
These are CI builds, distinct from [versioned releases](https://github.com/dcc-mcp/cuemesh/releases).

Run the executable from the extracted directory (use `.cuemesh.exe` in
PowerShell):

```sh
./cuemesh --version
./cuemesh update check --manifest release.json
./cuemesh check --dir examples
./cuemesh serve --mode local --bind 127.0.0.1:7474 --dir examples
```

Open `http://127.0.0.1:7474/` for the built-in console. The distribution
contains the CLI, embedded console, example manifests and license. The separate
Web Chat build, DCC applications, agent executables, and remote services are
not bundled. The native Linux build uses the OS OpenSSL 3 runtime
(`libssl3` on Ubuntu 22.04); the container includes it.

## Run with Docker or Podman

The same `Containerfile` builds with either engine. Run from the repository
root, export a unique `CUEMESH_TOKEN` using your secret store, and use a
named volume for SQLite and runtime state:

```sh
docker build -f Containerfile -t cuemesh:local .
docker volume create cuemesh-runtime
docker run --rm -p 127.0.0.1:7474:7474 -e CUEMESH_TOKEN \
  -v cuemesh-runtime:/var/lib/cuemesh cuemesh:local
```

Replace `docker` with `podman` for the equivalent commands, or use
`podman compose -f podman-compose.yaml up --build` with Compose installed.
A CI image artifact can be loaded with `docker load -i cuemesh-linux-amd64-image.tar.gz`
and run by its `cuemesh-ci:<commit>` tag; for a versioned deployment use the
registry digest from the Release's `cuemesh-image-digest.txt`, when published.
Do not expose port 7474 unauthenticated. To reach it from another machine,
terminate TLS at a trusted reverse proxy and keep the CueMesh token required.
Do not share one SQLite volume between concurrently running replicas.

The built-in console and the API run in the image; upstream agent services and
DCC gateways do not. `127.0.0.1` inside the container is the container itself.
Provide `CUEMESH_DCC_MCP_URL` as an address reachable from the engine, or use
the documented engine host gateway. Keep the DCC gateway private. For
self-hosted integrations, mount a directory of your own manifests at
`/app/manifests` and inject upstream credentials at runtime, not at image build.
See the [real environment checks](docs/real-e2e.md) for the local Desktop
handshake and provider-specific checks.

### Connect an existing Monica service

Keep Monica behind its existing HTTPS and authorization boundary. Add a
`*.cuemesh.yaml` file alongside your other CueMesh manifests:

```yaml
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: local-monica-example
agents:
  - id: monica-agent
    type: monica
    name: Monica
    entrypoints:
      monica:
        agent_id: your-authorized-agent-id
```

Provide `CUEMESH_MONICA_URL` (your approved Monica API origin),
`CUEMESH_MONICA_WORKSPACE` (the workspace slug) and `CUEMESH_MONICA_TOKEN`
(a token scoped by Monica) to the CueMesh server process. Pass those same
environment variables into Docker or Podman and mount the manifests at
`/app/manifests`. Never bake the token into an image or declare it in YAML.
The CueMesh listener token and Monica token are different credentials.

Check the configuration with `cuemesh check --dir <manifest-directory>`,
then read `GET /api/v1/agents/monica-agent/skills` through your CueMesh endpoint
to verify a real Monica read. Check the HTTP error if authorization fails;
do not bypass it. This example binds one existing agent. It does not import
all Monica agents or bundle Monica itself. See [Monica checks](docs/real-e2e.md#monica).

### Maintainer release gate

The distribution workflow always builds release-mode binaries and smoke-tests
the extracted archives and Linux container on PRs and pushes to `main`. For
formal publishing, an administrator must configure the existing organization
Release Please identity as `PERSONAL_ACCESS_TOKEN` and set
`CUEMESH_RELEASE_READY=true` as a repository Actions variable. Until both are
configured, the distribution build runs but the release jobs are skipped;
no release PR or published artifact is created. Release Please then updates
its release PR.
Merging that release PR is the release decision: the workflow matches its
immutable tag and SHA to the same run's artifacts, uploads verified assets,
pushes and re-pulls the versioned image by digest, then makes the draft visible.
The first run requires the repository's GHCR package access and public
visibility to be configured where an anonymous pull is expected. No
unqualified `latest` image is published by CI. Use the run artifacts when the
release gate is off.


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
