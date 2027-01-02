# Runtime adapter boundaries

## Service ingress

See [Run admission and resource access](deployment-contract.md) for
per-account runtime homes, the deployment contract delivered to each adapter,
and live device and resource revocation.

The optional [service gateway](service-gateway.md) resolves an app credential
to one account, tenant and workspace. A connection owns the protocol version,
origin or local runtime ID, target and secret reference. A binding grants an
alias a subset of operations. Native and common routes share this resolver.
The [Desktop directory](desktop-integrations.md) projects only those grants.

Use [local services](local-services.md) for managed ACP and model sessions,
registered work trackers, tool metadata and external client descriptors.
Only the local adapter projects an isolated runtime identity into the regular
session scheduler. Native model HTTP calls have separate request lifetimes.
An external service can implement the [plugin protocol](plugin-packages.md).

The [Super Agent](super-agent.md) validates each endpoint independently
and may delegate only under a matching internal chat grant. It references
[retained facts](memory-providers.md) separately from transcript history.
The [usage ledger](usage-analytics.md) differentiates dispatch from runtime
counters, external reports and historical imports. ADR 0003 remains a proposal
for broader delegation semantics.

CueMesh keeps runtime protocols behind server adapters. The first extraction
is deliberately limited to managed session options; it is not a dynamic
plugin loader or a new worker protocol.

For batch dictation and speech synthesis, an embedding host can register
[optional audio providers](audio-providers.md). These requests have their
own deadlines and do not start a session or a Live Call.

## Current contract

When a provider confirms a failed turn, record its session, run, attempt and a fixed diagnostic through the shared failure handler. Provider error text and nested payloads can contain private user input. Keep them out of durable events and run results. A transport failure alone does not establish a definitive rejection. The existing reconciliation rules still apply.

`GET/PUT /api/v1/sessions/{id}/acp-options` keeps the same wire format.
The shared route checks session identity and status, locks that session,
rejects updates during a running turn, and caches only a successful response.
An internal registry selects an adapter from the manifest entrypoint.

| Adapter | Model and option contract |
| --- | --- |
| Native Pi RPC (`pi --mode rpc`) | Use the agent run-options API (`model` and `effort`); it does not expose managed ACP session options (`GET/PUT /api/v1/sessions/{id}/acp-options`). Own the CueMesh session directory and resume the stored pi session across restarts, correlate JSONL commands and responses by string `id`, complete turns on `agent_settled`, apply `set_model` / `set_thinking_level` and confirm the effective values from `get_state`, surface `extension_ui_request` as pending approvals, and treat stderr as diagnostics only. |
| Native Codex app-server | Reuse the process-scoped validated model catalog; validate and persist a session selection. Confirm the actual selection when the next turn starts. |
| Managed stdio ACP across mainstream CLIs: Antigravity (`agy acp --stdio`), WorkBuddy Code (`codebuddy --acp`), Grok Bot (`grok-bot --acp` or `grok agent stdio`), DeepSeek Harness (`dsh --profile acp`), Cursor (`cursor-agent acp` / `agent acp`), OpenCode (`opencode acp`), Gemini CLI (`gemini --acp`), GitHub Copilot (`copilot --acp --stdio`), Qwen Code (`qwen --acp`), Kimi CLI (`kimi acp`), Goose (`goose acp`), Kiro CLI (`kiro-cli acp`), Hermes Agent (`hermes acp`), OpenClaw (`openclaw acp`), Cline (`cline --acp`), Qoder (`qoder --acp`), Auggie (`auggie --acp`), Mistral Vibe (`vibe-acp`), Pi ACP (`pi-acp`), and the optional Codex / Claude ACP adapters | Read advertised session options, wait for `session/set_config_option` acknowledgement, and persist the confirmed values for replay. |
| OpenMausBot Bot API | The ACP facade accepts text sessions. The bot owns its model, tools and approvals. |
| Claude Code CLI | Keep the existing agent run-options API. It does not advertise managed ACP session options. |

The registry and its async trait are internal Rust contracts. A new session
options adapter implements matching and protocol handling and is registered
before the generic transport. It does not add a provider branch to the HTTP
route. Adapters own validation, acknowledgement, revisioned persistence and
protocol-specific recovery. They must not start authentication or expose
credentials in their returned catalog.

The CodeBuddy stdio adapter recognizes its default-effort toggle resolving to
a concrete effective thought level. That compatibility rule requires an
advertised request, a successful response and an agreeing notification for the
same upstream session observed during this request. Missing, previously cached,
conflicting or foreign notifications cannot confirm a normalized default.
Models, concrete levels and generic ACP runtimes retain exact confirmation.
Persist the requested default intent for replay; return the actual effective
value to clients and run receipts. ACP notifications carry no request ID, so
the receive window cannot prove causal freshness of a delayed same-session
notification. This rule adds no login, provider prompt or background download.

The fixture adapter exercises the real HTTP route, selection validation,
separate sessions, busy-turn reads and rejected writes, missing sessions and
recovery with a new server state. Existing native and stdio E2E fixtures cover
catalog reuse, saved options, execution, restart and streaming isolation.

## Desktop HTML report source

The embedded Windows Desktop host can call
`AppState::with_desktop_html_previews(workspace)` with one fixed private
workspace. Registration performs no filesystem access. The service must
use its own process ID, a loopback listener in local mode and a single
default account. The local execution node must permit reads.

After an explicit open action, only a missing Studio metadata endpoint
(plain HTTP 404) on the current registered local service permits the native
client to request `GET /api/v1/files/html-source?path=<encoded-absolute-path>`.
Preserve 401 and 403 denials. Use the host's existing API authentication
and a normal absolute drive path. Browser cookies, browser-origin requests,
forwarded requests and credentials in the URL are not accepted.

This route returns the complete original bytes of a nonempty UTF-8
`.html` or `.htm` report up to 2 MiB. It checks the local volume, directory
chain and file under read locks and refuses redirects, hard links, hidden
entries, NUL bytes and detected credentials. Keep credentials out of reports.
Unsupported filesystems and platforms fail closed. The response is a
non-cacheable plain-text attachment with sniffing and script execution
disabled. The client must independently limit the bytes and render only a
static sandbox without scripts or external resources. The general file
streamer and attachment rules are unchanged.

## Desktop execution selection

An embedded Desktop owner can explicitly enable text-only turns on an
existing local Claude CLI or Codex app-server agent. Call
`AppState::with_desktop_engine_defaults(agent_ids, engines)` after installing
the final directory. Each `DesktopEngine` contains an engine ID, one
absolute Windows executable (`claude.exe` or `codex.exe`), exact model IDs
from a local declaration or confirmed cache, and the provider's login home.
The trusted host verifies publisher and signature before registration.
CueMesh checks image identity and content again under a read lock before
launch. Only register tool-disabled drivers and host-owned agent IDs.
Never forward user command lines, settings, model guesses or credentials.
The optional per-agent `entrypoints.acp.desktop_engines` map instead accepts
a local `command`, `models` and `text_only: true` per engine in an isolated
operator-managed launcher. Overlapping declarations are ambiguous.

`GET /api/v1/agents/{id}/engine-options` returns the current engine and
`engines` with `engine_id`, `available`, `models` (value and label),
`fingerprint`, `revision` and an optional reason. Browsing starts no provider
and checks no login. Use `?session_id={session}` after a draft materializes.
Verify the same service, agent, engine, fingerprint and exact model before
using the fresh revision. Reconfirm on changes. A revision is session-bound,
expires within five minutes and changes with policy and recent history.

Send through the existing ordinary or personal runs endpoint with the same
agent, session and idempotency key. The following is a request shape.
Replace placeholders with the exact advertised values.

```json
{
  "content": "Review the description",
  "options": {
    "model": "<advertised-model>",
    "execution": {
      "engine_id": "codex",
      "agent_id": "<current-agent>",
      "session_id": "<current-session>",
      "revision": "<session-revision>",
      "confirmed": true,
      "context": "none"
    }
  }
}
```

Use `none` for only the explicit input. With separate user consent, `recent`
quotes up to six completed public text messages within 4,000 Unicode
characters. No memory, tools, attachments, target grants, fallback,
provider-session reuse or permission override is carried over. Reject an
incompatible task, native binding, policy, DCC context or busy session.
When `execution_required` is true, refresh before a new turn. Never strip
the selection to retry. An exact replay uses the original key and body.
The latest admitted selection stays bound even when unrelated tasks push
it outside the recent activity window. Each new turn needs fresh consent.
A quoted reply cannot seed automatic follow-ups, personal memory or diary
entries. A later `none` turn sends only the new request.

Each turn uses a fresh private home. Built-in login is Windows-only.
Only after confirmation can the verified native driver read the selected
provider's regular login through a temporary, delete-on-close reference.
CueMesh locks the file and its ancestors against writes and replacement,
rejects reparse points and multiple hard links, and verifies that opening
the reference resolves to the locked file. These locks outlive the child.
No credential bytes are copied or passed in the environment. Login refresh
through this reference cannot write back. Unsupported filesystems, denied
locks, missing link privileges or unsupported login methods fail closed.
There is no fallback to an interpreter, another declaration or a shared
home. The admitted run's `execution` records
the requested target. Use a matching `prompt.options.accepted` for actual
model confirmation. Codex verifies before turn input. Claude reports its
initial selection after the prompt write. A mismatch fails the turn without
switching providers. A failure does not establish that no input was sent.

## Remaining extraction

Discovery/readiness, Claude CLI configuration, and prompt execution still have
their existing protocol dispatch. This change does not make every runtime
capability pluggable. Extract these independently with fixtures proving host
ownership, readiness distinct from a cached catalog, per-model options and
execution. Preserve first-run priority (Claude Code, Codex, WorkBuddy Code, Grok Bot, Cursor,
OpenCode, followed by Gemini CLI, GitHub Copilot, Qwen Code, Kimi CLI, Goose,
Kiro CLI, Hermes Agent, OpenClaw, Cline, Qoder, Auggie, Mistral Vibe, Pi (native RPC), Pi ACP, DeepSeek Harness and OpenMausBot), explicit choices and existing sessions. Local discovery bounds
concurrent probes to 4, caches snapshots for 300s with fast `PATH` diffing
for newly installed or removed binaries, and supports `GET /api/v1/runtimes?refresh=true`.
A remote runner must advertise its own host;
the Desktop PATH is not evidence that a remote CueMesh process can launch it.

For owner-authorized commands, file reads and scoped MCP calls in task-owned
Git worktrees, see [execution nodes](execution-nodes.md). Local, OpenSSH and
Windows Sandbox workers use the same Mesh dispatch and run receipts.

Durable tasks, event cursors and lease fencing stay provider-independent.
Future scheduling adapters should enqueue through these admission contracts;
they must not hold a database connection for a provider turn. MCP Apps and the
existing plugin catalog keep their manifest, authorization and installation
contracts. Session-option registration grants no tool or account access.

For external work, see the [leader gateway design review](adr/0003-leader-gateway.md).
It compares Multica v0.14.1's Plugin reads and preconfigured Autopilot trigger
with Jules and Devin sessions, and separates each provider's capabilities from
what CueMesh can safely expose. Remote job dispatch does not belong in the
session-options registry.

## `model-api` runtime (cloud model providers)

Agents with `type: model-api` execute directly against an HTTP model provider
through `entrypoints.model` without requiring a local agent CLI binary.

- **Protocols**:
  - `responses` (`POST {base_url}/responses`, default, `Authorization: Bearer`)
  - `chat` (`POST {base_url}/chat/completions`, `Authorization: Bearer`)
  - `messages` (`POST {base_url}/messages`, `x-api-key` + `anthropic-version: 2023-06-01`)
  - `gemini` (`POST {base_url}/models/{model}:generateContent` / `:streamGenerateContent?alt=sse`, `x-goog-api-key`)

  All four protocols stream SSE deltas into the standard `prompt.delta` /
  `prompt.thought.delta` run event ledger with full usage accounting
  (`input_tokens`, `output_tokens`, `cached_tokens`, `provider`, `model`).
  Ready-to-use `type: model-api` presets live under `examples/integrations/`
  (`magpie`, `openai-responses`, `openai-api`, `anthropic-api`, `gemini-api`).
- **Validation (`cuemesh check`)**: `entrypoints.model` uses strict schema
  validation (`deny_unknown_fields`), requires a valid `gateway` reference or
  inline `base_url`, enforces `https://` for non-loopback URLs, rejects embedded
  credentials, validates env var names (`token_env`, `headers_env`), enforces
  model allowlists, and forbids combining `type: model-api` with an `acp`
  command.
- **SSRF & secret guardrails**: Private/loopback/link-local/CGNAT hosts and DNS
  resolutions are blocked unless `allow_private_base_url: true` is set. Cross-host
  redirects are disabled, response sizes are capped, and tokens are never logged
  or persisted.

## Local runtime setup

Start `cuemesh serve` with an empty default manifest directory for discovery.
For an explicit team, copy the chosen agent definitions from
[the presets](../examples/integrations/) and set `CUEMESH_WORKSPACE` for CLI agents.
`GET /api/v1/runtimes?refresh=true` starts new checks. Poll `GET /api/v1/runtimes`
until `discovery_pending` is false, then inspect `local_discovery.runtimes`.
Discovery sends no model prompt. A provider check or a real task can consume quota.

### WorkBuddy Code

The [WorkBuddy Code CLI](https://www.workbuddy.ai/docs/cli/reference) retains
`codebuddy --acp`. The default ID and serialized manifest type stay `workbuddy`.
The type aliases `workbuddy-code`, `codebuddy` and `codebuddy-code` resolve to
the same adapter. CueMesh tries `WORKBUDDY_CODE_BIN` when set, otherwise
`codebuddy`, `workbuddy-code`, then `codebuddy-code` on the service PATH.
Use the CLI executable. A desktop launcher may open an IDE instead of speaking ACP.

### DeepSeek Harness

The `dsh` runtime starts the ACP profile with `dsh --profile acp`. Install
`@deepseek-ai/dsh` and configure its provider as the service user. The first
initialization can take up to 30 seconds while DSH loads its plugins.
This runtime is independent of CueMesh's own layered profile settings.

### OpenMausBot

Enable **Bot API** on the target bot and start the local server. Supply the
full messages URL and the per-bot key to the service process. In PowerShell 7
the following prompts keep the key out of command history.

```powershell
$env:CUEMESH_OPENMAUSBOT_URL = Read-Host "Local Bot API messages URL"
$env:CUEMESH_OPENMAUSBOT_KEY = Read-Host "Bot API key" -MaskInput
.\cuemesh.exe serve
```

Use an HTTP or HTTPS loopback URL like
`http://127.0.0.1:<port>/hooks/api/bots/<botId>/messages` with the port and ID
from the bot's card. Keep the key in the service environment or the isolated
account's secrets. Leave **Acts as me** off for normal use. CueMesh never
reads a desktop pairing token, changes bot access or follows redirects.

For isolated accounts, prefer storing `CUEMESH_OPENMAUSBOT_KEY` in the
account's secret store. The [account environment mapping](adr/0008-local-multi-account-isolation.md#account-environment-variables)
also supports a separate key per account. Migrate any account ID containing
`-` or `_` away from the ambiguous legacy variable name.

The [Bot API](https://github.com/milind-soni/OpenMausBot/blob/main/docs/bot-api.md)
has its own authorization. A detected installation without the URL or key
reports `needs_configuration`. A rejected key reports `needs_login`. Discovery
checks a random absent thread with GET. Only the Bot API's specific
`404 no such thread` proves the key was accepted.

Send text through CueMesh sessions or [integration tasks](integration-api.md).
The limit is 20,000 UTF-16 units including any assembled context. A live
session reuses its Bot API thread. After a service restart, a new bot thread
receives the usual CueMesh history. On HTTP 202 CueMesh polls the same thread
for up to five minutes. A pending approval produces an
`openmausbot.needs_approval` event. Approve in OpenMausBot. An unconfirmed
outcome requires reconciliation before another send. Cancelling a local wait
does not stop a bot that has already accepted the message.

## Grok Bot (`grok-bot`) runtime

CueMesh supports scheduling Grok Bot in two ways:

1. **Built-in local ACP discovery (`grok-bot`)**: Local runtime discovery probes
   `GROK_BOT_BIN` (if set) followed by `grok-bot`, `grokbot`, and `grok` on
   `PATH`, exposing `grok-bot` (`type: cloud-bot`) across `/api/v1/runtimes`,
   `/api/v1/providers`, and `/api/v1/integrations`. Any stdio ACP-compatible
   bridge (`initialize` + `session/new` + `session/prompt`) can run with `--acp`.
   The native `grok` executable uses `agent stdio` instead. It opens its own
   CLI session and does not import a Grok Bot desktop conversation.
2. **Cloud API (`type: model-api`)**: When no local Grok Bot CLI is installed,
   schedule Grok models directly via `type: model-api` pointing to
   `https://api.x.ai/v1` with `token_env: XAI_API_KEY` and `protocol: chat` or
   `responses`.
