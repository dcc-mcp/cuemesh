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
| Managed stdio ACP, including WorkBuddy and the optional Codex ACP adapter | Read advertised session options, wait for `session/set_config_option` acknowledgement, and persist the confirmed values for replay. |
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
execution. Preserve first-run priority (Claude Code, Codex, WorkBuddy), explicit
choices and existing sessions. A remote runner must advertise its own host;
the Desktop PATH is not evidence that a remote CueMesh process can launch it.

Durable tasks, event cursors and lease fencing stay provider-independent.
Future scheduling adapters should enqueue through these admission contracts;
they must not hold a database connection for a provider turn. MCP Apps and the
existing plugin catalog keep their manifest, authorization and installation
contracts. Session-option registration grants no tool or account access.

An external task service such as [Multica](https://github.com/multica-ai/multica)
needs its own versioned adapter and tenant/host grants. Its
[public v1 rollout ledger](https://github.com/multica-ai/multica/blob/1fe02b80bda83e8fdc26d20c9c332d7520900a70/server/pkg/publicapi/v1/README.md)
distinguishes deployed issue/comment reads and content writes from planned
issue creation, transitions, agents and task/run slices. Its App API and CLI
are separate compatibility surfaces. Before enabling dispatch, pin the
upstream contract, durably map a CueMesh request key to the upstream task/run,
and prove duplicate delivery, ambiguous timeouts, progress replay, revocation
and restart against an isolated fixture. Do not assume that accepting an
`Idempotency-Key` makes an operation durably idempotent. This slice performs no
external dispatch or account connection.
