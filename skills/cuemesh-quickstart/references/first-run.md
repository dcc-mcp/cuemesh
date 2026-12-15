# First CueMesh session

The Windows x86-64 archive contains `cuemesh.exe`, the runtime presets under `examples/integrations/`, channel overlays under `examples/channels/`, and this Skill. Web Chat, its fonts and the MCP Apps sandbox are embedded. On Linux and macOS the executable is `./cuemesh`. For a Linux host, the image has the same paths under `/app` and `cuemesh` as its entry point.

## Start on Windows with automatic selection

From the extracted archive, run `.\cuemesh.exe serve` and open
`http://127.0.0.1:7474/`. With the default local manifest directory empty,
CueMesh checks the service host for Claude Code, Codex, WorkBuddy Code,
Grok Bot, Cursor, OpenCode, Gemini CLI, GitHub Copilot, Qwen Code, Kimi CLI,
Goose, Kiro CLI, Hermes Agent, OpenClaw, Cline, Qoder, Auggie, Mistral Vibe,
Pi ACP, DeepSeek Harness and OpenMausBot in that order (with up to 4 concurrent probes, a 300-second cache,
fast `PATH` diffing, and `?refresh=true` support). It chooses the first ready
runtime as soon as all higher-priority runtimes have returned a result. Checks
continue in the background using CLI login status, an ACP session handshake or a read-only Bot API key check.
Provider quotas and network access are checked when the provider receives a real message.

Open **运行时设置** in Web Chat to see installation and readiness, or see
`GET /api/v1/runtimes`. Install and sign in using your runtime's CLI first.
CueMesh does not start a login or send a test prompt during discovery. Default
sessions use the workspace under `CUEMESH_HOME`. Existing sessions keep their
agent when you change the default. The local Codex default uses the installed
`codex app-server`. Use the explicit presets below for a chosen workspace or
Docker/remote setup.

Desktop and other API clients can use `default_agent_id` from
`GET /api/v1/agents` when opening a new conversation. If
`recommendation_pending` is true, keep the current selection and read again.
`GET /api/v1/runtimes` reports which service host probes are still checking.
For an existing session, use `GET /api/v1/sessions/{id}/acp-options`.
To change a supported option, use `PUT` on the same path with
`{"configId":"…","value":"…"}`. CueMesh stores the confirmed session selection
independently of the model directory.

## Choose a runtime

All providers require their own authentication and network access for live replies. Install the chosen executable where CueMesh will run. For local setup, verify it from the same shell that launches CueMesh.

| Preset and agent ID | Prerequisites |
| --- | --- |
| `claude-code` | Install Claude Code, run `claude --version`, and authenticate it as the service user. For an unattended Anthropic API deployment, inject `ANTHROPIC_API_KEY`. CueMesh uses Claude Code's non-interactive stream-JSON mode. This preset disables Claude's tools. [Claude Code setup and authentication](https://code.claude.com/docs/en/setup) |
| `claude-acp` | Optional ACP adapter for Claude Code (`npm install -g @agentclientprotocol/claude-agent-acp`); launches `claude-agent-acp` over stdio. |
| `codex` | With Node.js installed, run `npm install -g @agentclientprotocol/codex-acp@2.12.1` explicitly and verify `codex-acp --version`. The npm package provides `codex-acp.cmd` on Windows. Put its npm global prefix on `PATH` as reported by `npm prefix -g`. Authenticate the adapter using an existing Codex login or the API-key setup below. CueMesh starts the installed command using generic stdio ACP. [Codex ACP 2.12.1](https://github.com/agentclientprotocol/codex-acp/tree/v2.12.1) |
| `workbuddy` / `codebuddy` | Install the WorkBuddy Code CLI for your account, run `codebuddy --version`, and complete the CLI's authentication. CueMesh launches `codebuddy --acp` over stdio (accepting both `type: workbuddy` and `type: codebuddy`). In a headless deployment use the supported `CODEBUDDY_API_KEY` setup with the environment appropriate for your tenant. [WorkBuddy Code CLI](https://www.workbuddy.ai/docs/cli/reference) |
| `grok-bot` | Authenticate the Grok CLI. CueMesh uses `grok agent stdio` when no `grok-bot` or `grokbot` ACP bridge is installed. `GROK_BOT_BIN` selects a specific executable. |
| `dsh` | Install `@deepseek-ai/dsh` and configure the local ACP profile. CueMesh runs `dsh --profile acp`. |
| `openmausbot` | Enable Bot API on the target bot. Give the CueMesh service the local URL from the Bot API card as `CUEMESH_OPENMAUSBOT_URL` and the dedicated key as `CUEMESH_OPENMAUSBOT_KEY`. Use a loopback URL ending in `/hooks/api/bots/<botId>/messages`. Keep the key out of manifests. |
| `cursor` | Install the Cursor CLI (`cursor-agent` or `agent` on `PATH`), sign in via `cursor-agent login` (or set `CURSOR_API_KEY`), and verify `cursor-agent --version` (or `agent --version`). CueMesh launches `cursor-agent acp` (falling back to `agent` during discovery). |
| `opencode` | Install the OpenCode CLI (`npm install -g @opencode/cli` or native binary), sign in via `opencode auth login` or configure `opencode.json`, and verify `opencode --version`. CueMesh launches `opencode acp` over stdio. |
| `gemini-cli` | Install Gemini CLI (`npm install -g @google/gemini-cli`), sign in or set `GEMINI_API_KEY`, and verify `gemini --version`. Launches `gemini --acp`. |
| `github-copilot` | Install GitHub Copilot CLI (`npm install -g @github/copilot`), sign in via Copilot CLI auth, and verify `copilot --version`. Launches `copilot --acp --stdio`. |
| `qwen-code` | Install Qwen Code (`npm install -g @qwen-code/qwen-code`), complete authentication, and verify `qwen --version`. Launches `qwen --acp`. |
| `kimi-cli` | Install Kimi CLI (`kimi`), authenticate, and verify `kimi --version`. Launches `kimi acp`. |
| `goose` | Install Goose (`goose`), configure a provider, and verify `goose --version`. Launches `goose acp`. |
| `kiro-cli` | Install Kiro CLI (`kiro-cli`), sign in, and verify `kiro-cli --version`. Launches `kiro-cli acp`. |
| `hermes-agent` | Install Hermes Agent (`hermes`), configure credentials, and verify `hermes --version`. Launches `hermes acp`. |
| `openclaw` | Install OpenClaw (`openclaw`), connect your gateway, and verify `openclaw --version`. Launches `openclaw acp`. |
| `cline` | Install Cline (`cline`), authenticate, and verify `cline --version`. Launches `cline --acp`. |
| `qoder` | Install Qoder (`qoder` or `qodercli`), authenticate, and verify `qoder --version`. Launches `qoder --acp`. |
| `auggie` | Install Auggie (`auggie`), authenticate, and verify `auggie --version`. Launches `auggie --acp`. |
| `mistral-vibe` | Install Mistral Vibe (`vibe-acp`), configure credentials, and verify `vibe-acp`. |
| `pi-acp` | Install Pi ACP (`pi-acp`), configure credentials, and verify `pi-acp`. |

The Codex preset requires an absolute, existing `CUEMESH_WORKSPACE`. For unattended Codex API-key authentication, inject `CODEX_API_KEY` or `OPENAI_API_KEY`, set `NO_BROWSER=1`, and set `DEFAULT_AUTH_REQUEST` to the JSON value `{"methodId":"api-key"}`. Provider credentials stay in the runtime environment or that runtime's own credential store. If your Windows npm shim is unavailable, use the installed JavaScript entry point explicitly in a copy of the preset.

```yaml
command: [node, 'C:/path/to/npm/node_modules/@agentclientprotocol/codex-acp/dist/index.js']
```

## Start with the Windows executable

Verify the extracted executable and choose one preset. These commands use the package directory as the worker workspace for the demonstration. Point `CUEMESH_WORKSPACE` at your actual workspace when the agent needs project files.

```powershell
.\cuemesh.exe --version
.\cuemesh.exe update check --manifest release.json
$runtime = 'claude-code' # or any preset folder under .\examples\integrations\ (e.g. 'codex', 'workbuddy', 'cursor', 'opencode', 'gemini-cli')
$env:CUEMESH_WORKSPACE = (Get-Location).Path
$env:CUEMESH_HOME = Join-Path $env:USERPROFILE '.cuemesh'
.\cuemesh.exe check --dir ".\examples\integrations\$runtime"
.\cuemesh.exe serve --bind 127.0.0.1:7474 --dir ".\examples\integrations\$runtime"
```

Open `http://127.0.0.1:7474/` for Web Chat and `/console` for the lightweight Console. With no provider credentials you can still open Web Chat and run `.\cuemesh.exe agents list` from a separate terminal. Set the same `CUEMESH_HOME` there if you changed it. The runtime preset is opt-in and CueMesh starts the provider on demand.

## Start with Docker on a Linux host

Load the CI image with `docker load -i cuemesh-linux-amd64-image.tar.gz` and use the printed `cuemesh-ci:<commit>` tag, or pull the authorized release image by its recorded digest. Use a private registry login when required. The base image can start Web Chat and serve the API by itself. To send a live prompt, build a derived image with the selected runtime or provide an independently reachable, compatible ACP endpoint in a custom manifest.

For stdio, the shared example Containerfile installs only the npm runtime you select. Build from the extracted archive. Substitute the base image you loaded and set the package for your chosen runtime from the table below.

If you have only the base image, use `docker create` and `docker cp` to extract `/app/examples` into `./examples`. The [channel instructions](channels.md) show how to copy the packaged files from the image. The image also includes a local guide at `/app/START-HERE.md`.

```sh
runtime=codex
runtime_pkg=@agentclientprotocol/codex-acp@2.12.1
base_image=cuemesh-ci:COMMIT_FROM_DOCKER_LOAD
docker build -f examples/integrations/Containerfile \
  --build-arg CUEMESH_IMAGE="$base_image" --build-arg RUNTIME_PKG="$runtime_pkg" \
  -t "cuemesh-$runtime:local" examples/integrations
docker volume create cuemesh-runtime
```

| Preset | npm build argument | Runtime settings |
| --- | --- | --- |
| `claude-code` | `@anthropic-ai/claude-code` | `ANTHROPIC_API_KEY`, or credentials for your configured Claude provider |
| `codex` | `@agentclientprotocol/codex-acp@2.12.1` | `CODEX_API_KEY` or `OPENAI_API_KEY`, `NO_BROWSER=1`, `DEFAULT_AUTH_REQUEST={"methodId":"api-key"}` |
| `workbuddy` | `@tencent-ai/codebuddy-code` | `CODEBUDDY_API_KEY` and, when required, `CODEBUDDY_INTERNET_ENVIRONMENT` |

For repeatable deployments, include your chosen version in the Claude Code or WorkBuddy package argument. Inject `CUEMESH_TOKEN` and the selected row's settings using a secret manager. With Docker CLI you can supply them from a protected `runtime.env` file outside the build context. Give the runtime a non-root workspace with the permissions it needs. `/app` is sufficient for the text prompt below. Mount a separate workspace for project work and set `CUEMESH_WORKSPACE` to its absolute path inside the container.

```sh
docker run --rm --name cuemesh -p 127.0.0.1:7474:7474 \
  --env-file /secure/path/runtime.env -e CUEMESH_WORKSPACE=/app \
  -v cuemesh-runtime:/var/lib/cuemesh "cuemesh-$runtime:local" \
  serve --mode remote --bind 0.0.0.0:7474 --dir "/app/examples/integrations/$runtime"
```

Open the same loopback URL locally. For a remote host, use an SSH tunnel or put an HTTPS reverse proxy in front of the loopback port. Keep the CueMesh token required, forward same-origin requests and cookies, and turn off buffering for Server-Sent Events. Enter the CueMesh token at the Web Chat sign-in. The CLI and HTTP clients use their own bearer header. Keep one CueMesh process per SQLite volume. The runtime must reach its provider from the container. Container loopback refers to the container itself.

## Send, inspect, and recover the same conversation

1. In Web Chat, select the configured agent and send `Reply with exactly CUEMESH_FIRST_RUN.` Wait for the reply. CueMesh stores the user message, run state, and assistant reply.
2. In a separate PowerShell terminal, inspect the session and run below. Copy the IDs belonging to your agent and conversation. For a remote authenticated instance, put the CueMesh token in `CUEMESH_TOKEN` in the client shell and point `CUEMESH_API_URL` at its HTTPS or tunneled URL.

   ```powershell
   $env:CUEMESH_API_URL = 'http://127.0.0.1:7474'
   .\cuemesh.exe agents list
   .\cuemesh.exe sessions list
   .\cuemesh.exe runs list
   .\cuemesh.exe runs get RUN_ID
   .\cuemesh.exe sessions messages SESSION_ID
   ```

   App developers can query the same records through `GET /api/v1/sessions`, `GET /api/v1/runs/{id}`, and `GET /api/v1/sessions/{id}/messages` with `Authorization: Bearer <CueMesh token>` when the service requires it. The run should be `completed` and its `session_id` should match the saved session. A `failed` run is terminal, but its error needs to be resolved before the walkthrough succeeds.
3. Stop CueMesh and repeat the same start command using the same `CUEMESH_HOME` or `cuemesh-runtime` volume. Sign in again if required. Reopen the same conversation in Web Chat and query the same CLI IDs. The reply and completed run should still be present. CueMesh persists this conversation in SQLite.

## Use the Skill from an existing coding agent

Copy the whole `skills/cuemesh-quickstart` directory into the target project under `.agents/skills/` for Codex or `.claude/skills/` for Claude Code. Start a new agent session and ask it to use the CueMesh quickstart to inspect an existing run. Give the agent the executable path or an approved API URL with access to the CueMesh token through its environment. An existing Codex session can act as a CueMesh client through these CLI and HTTP commands. The `codex` runtime preset runs the maintained external ACP adapter as a worker. [Skill installation paths](https://developers.openai.com/api/reference/cli)

## Host the static Web Chat separately

Extract the versioned `cuemesh-v<VERSION>-web-chat.zip` at the web origin's root, or in a directory served with a trailing slash. Route `/api/v1/*` on the same origin to a compatible CueMesh service, including `/api/v1/web-auth` and streaming endpoints, and serve HTML, JavaScript, CSS and fonts with their standard MIME types. Forward `Sec-Fetch-Site` and cookies, preserve the HTTPS origin in the browser, and disable SSE buffering. Supply credentials through the sign-in or a trusted reverse proxy. A loopback CueMesh without a token accepts only loopback host names; list a preserved public host name in `CUEMESH_ALLOWED_HOSTS`. The released static files can be hosted as-is.
