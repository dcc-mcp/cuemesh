# Runtime adapter boundaries

CueMesh keeps runtime protocols behind server adapters. The first extraction
is deliberately limited to managed session options; it is not a dynamic
plugin loader or a new worker protocol.

## Current contract

`GET/PUT /api/v1/sessions/{id}/acp-options` keeps the same wire format.
The shared route checks session identity and status, locks that session,
rejects updates during a running turn, and caches only a successful response.
An internal registry selects an adapter from the manifest entrypoint.

| Adapter | Model and option contract |
| --- | --- |
| Native Codex app-server | Reuse the process-scoped validated model catalog; validate and persist a session selection. Confirm the actual selection when the next turn starts. |
| Managed stdio ACP across mainstream CLIs: WorkBuddy / CodeBuddy (`codebuddy --acp`), Grok Bot (`grok-bot --acp`), Cursor (`cursor-agent acp` / `agent acp`), OpenCode (`opencode acp`), Gemini CLI (`gemini --acp`), GitHub Copilot (`copilot --acp --stdio`), Qwen Code (`qwen --acp`), Kimi CLI (`kimi acp`), Goose (`goose acp`), Kiro CLI (`kiro-cli acp`), Hermes Agent (`hermes acp`), OpenClaw (`openclaw acp`), Cline (`cline --acp`), Qoder (`qoder --acp`), Auggie (`auggie --acp`), Mistral Vibe (`vibe-acp`), Pi ACP (`pi-acp`), and the optional Codex / Claude ACP adapters | Read advertised session options, wait for `session/set_config_option` acknowledgement, and persist the confirmed values for replay. |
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

## Remaining extraction

Discovery/readiness, Claude CLI configuration, and prompt execution still have
their existing protocol dispatch. This change does not make every runtime
capability pluggable. Extract these independently with fixtures proving host
ownership, readiness distinct from a cached catalog, per-model options and
execution. Preserve first-run priority (Claude Code, Codex, WorkBuddy, Grok Bot, Cursor,
OpenCode, followed by Gemini CLI, GitHub Copilot, Qwen Code, Kimi CLI, Goose,
Kiro CLI, Hermes Agent, OpenClaw, Cline, Qoder, Auggie, Mistral Vibe, and
Pi ACP), explicit choices and existing sessions. Local discovery bounds
concurrent probes to 4, caches snapshots for 300s with fast `PATH` diffing
for newly installed or removed binaries, and supports `GET /api/v1/runtimes?refresh=true`.
A remote runner must advertise its own host;
the Desktop PATH is not evidence that a remote CueMesh process can launch it.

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

## Grok Bot (`grok-bot`) runtime

CueMesh supports scheduling Grok Bot in two ways:

1. **Built-in local ACP discovery (`grok-bot`)**: Local runtime discovery probes
   `GROK_BOT_BIN` (if set) followed by `grok-bot`, `grokbot`, and `grok` on
   `PATH`, exposing `grok-bot` (`type: cloud-bot`) across `/api/v1/runtimes`,
   `/api/v1/providers`, and `/api/v1/integrations`. Any stdio ACP-compatible
   bridge (`initialize` + `session/new` + `session/prompt`) works out of the box.
2. **Cloud API (`type: model-api`)**: When no local Grok Bot CLI is installed,
   schedule Grok models directly via `type: model-api` pointing to
   `https://api.x.ai/v1` with `token_env: XAI_API_KEY` and `protocol: chat` or
   `responses`.
