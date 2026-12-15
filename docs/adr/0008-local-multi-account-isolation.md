# ADR 0008: Local Multi-Account Isolation on a Single CueMesh Service

- **Status**: Accepted
- **Date**: 2026-12-10
- **Related**: [ADR 0001](0001-local-first-enterprise-middleware-boundaries.md), [ADR 0002](0002-bitter-lesson-memory-and-personal-agent-mesh.md)

## Context

CueMesh is designed local-first: a single `cuemesh serve --mode local` daemon runs on a user's machine with zero-login loopback access for the default local owner.

However, as CueMesh is embedded into desktop apps, CLI integrations, and external tools, a single local CueMesh service increasingly needs to serve **two or more distinct accounts** (for example, `work` and `personal`, or two external client accounts) on the same host without running duplicate daemons or risking cross-account data leakage.

In the previous single-owner architecture, all sessions, messages, runs, events, usage records, settings, SQLite FTS5 indexes (`messages_fts`), read-only SQL queries (`query_memory_readonly`), personal memory files (`personal/<agent_id>`), interactive artifacts (`artifacts.sqlite3` + `blobs/`), and in-memory session/approval state lived in one shared store, and `x-cuemesh-tenant-id` in Relay/Mesh was trusted directly from request headers.

## Decision

### 1. `AccountScope`: One Arc, Not Thirteen Field Assignments

Every account-private resource lives on a single `Arc<AccountScope>` (`crates/cuemesh-server/src/accounts.rs`); `AppState` holds one `scope` field and derefs to it, so `state.store`, `state.acp_sessions`, `state.account_secrets` and friends resolve through the active account without any call-site change.

- `AppState::for_account_id(id)` is a **single `Arc` swap**. A newly added account-private resource cannot be forgotten in one place and leaked in another.
- Host-global resources (manifest directory, adapters, relay hub, process master key, audit sink, account registry) stay on `AppState` itself and are shared by every account.
- A regression test asserts that two scopes share no `Arc` allocation and derive different artifact capability keys.

### 2. Fail-Closed Scoping

`accounts::ScopedState` is the only extractor that yields an account-scoped `AppState`, and it **requires** a `ScopedAppState` request extension produced by an authentication middleware. Without one the request is rejected with `401 Unauthorized`; it never silently falls back to the `"default"` account.

Two middlewares produce that extension:

- `authenticate` — the global layer for `/api/v1/*`.
- `accounts::artifact_scope` — for the sandboxed artifact viewer/runtime routes, which are intentionally mounted outside the global layer so opaque-origin iframes can load them.

### 3. Principal-Scoped Authentication & Credential Separation

- Every authenticated request resolves to a `cuemesh_core::platform::Principal` injected into Axum request extensions alongside its `ScopedAppState`.
- **Default local owner (`"default"`)**: Existing zero-login loopback mode (when `state.token.is_none()`) and the instance owner token continue to resolve to `Principal::local_owner()` (`tenant_id = "default"`, `roles = ["owner"]`). Existing installations require zero configuration or migration.
- **Isolated account tokens (`cm_acct_<id>_<secret>`)**:
  - Provisioned by the instance owner via `POST /api/v1/accounts`, rotated via `POST /api/v1/accounts/{id}/rotate-token`, and revoked via `DELETE /api/v1/accounts/{id}` (purging data additionally requires `confirm=<id>`).
  - Stored on disk (`<accounts_dir>/accounts.json`, permissions restricted on every platform) only as SHA-256 digests and verified in constant time.
  - Any request presenting an invalid or revoked `cm_acct_` credential is **always rejected with `401`** and never falls through to anonymous local mode.
  - Non-owner accounts (`roles = ["account-user"]`) are denied (`403 Forbidden`) access to `/api/v1/accounts` administration endpoints; they may only inspect their own identity at `GET /api/v1/accounts/me`.
- **Anti-spoofing in Relay**: a non-default account is bound to its authenticated `Principal.tenant_id`. In the relay hub handshake, a client-supplied `x-cuemesh-tenant-id` only selects a tenant the presented credential already authorizes — the relay operator token may register any tenant, a `cmfed1` federation peer is pinned to its own local `relay.json` tenant, and a mismatching header is rejected with `403`.

### 4. Physical Storage & Runtime Partitioning

Each non-default account receives a physically isolated environment under `<accounts_dir>/<account_id>/`:

| Surface | `"default"` (Legacy Root) | Isolated Account `<id>` |
| --- | --- | --- |
| Relational DB (sessions, messages, runs, events, usage, settings, FTS5) | `<CUEMESH_HOME>/cuemesh.db` | `<accounts_dir>/<id>/cuemesh.db` |
| Personal workspace (`IDENTITY.md`, `MEMORY.md`, `episodes.json`, `trace.jsonl`) | `<personal_dir>/<agent_id>/` | `<accounts_dir>/<id>/personal/<agent_id>/` |
| Interactive Artifacts (`artifacts.sqlite3` + CAS `blobs/`) | `<CUEMESH_HOME>/artifacts/` | `<accounts_dir>/<id>/artifacts/` |
| In-memory runtime state (ACP sessions, hot memory, approvals, SSE channels, identity locks) | Root `AccountScope` | Dedicated `AccountScope` |
| Artifact capability HMAC key | `HMAC(master, "default")` | `HMAC(master, "<id>")` |
| Scheduler lane quota | Root scope semaphore | Per-account semaphore |
| `model-api` provider secrets (`token_env` / `headers_env`) and OpenMausBot keys | Process environment | Per-account secret store → [account environment variable](#account-environment-variables) → host env **only when `inherit_host_secrets: true`** |

The background scheduler claims and executes queued tasks, dispatches bot schedules and ticks the personal scheduler for the root scope **and** every active isolated account, each inside its own scoped `AppState` and its own lane quota. The personal scheduler's 10s throttle is keyed by `account_id` so one account's tick never suppresses another's.

### 5. Artifact Capability Tokens Are Account-Bound

Capability tokens are minted and verified with the **account's derived key** (`accounts::derive_capability_key(master, account_id)`), not the process master key, and their payload is `(account_id, artifact_id, version, expiry)`. A token minted for one account therefore cannot verify under another, even for an identical artifact id. `/_blob/{sha256}` and `/a/{id}/v/{version}/{file}` additionally require host credentials or a capability token whose artifact version actually references the requested blob.

### 6. Secrets at Rest

Per-account `model-api` secrets are stored as an AES-256-CBC + HMAC-SHA256 (encrypt-then-MAC) bundle keyed from `CUEMESH_ACCOUNTS_KEY`, resolved once per process so a mid-process change cannot encrypt with one key and decrypt with another. When no master key is configured, the bundle falls back to the permission-restricted plaintext file and the API reports `secrets_encrypted_at_rest: false`; an authenticated-but-undecryptable bundle fails loudly instead of silently degrading to "no secrets".

#### Account environment variables

The account secret store takes precedence over `CUEMESH_ACCOUNT_<ID>_<VAR>`.
For lowercase alphanumeric account IDs, use the uppercase ID as before.
For IDs containing `-` or `_`, use a leading underscore followed by the
uppercase hexadecimal encoding of the entire ASCII ID. The leading underscore
separates encoded IDs from all valid plain IDs.

| Account | Environment variable for `API_KEY` |
| --- | --- |
| `studio` | `CUEMESH_ACCOUNT_STUDIO_API_KEY` |
| `team-a` | `CUEMESH_ACCOUNT__7465616D2D61_API_KEY` |
| `team_a` | `CUEMESH_ACCOUNT__7465616D5F61_API_KEY` |

Both punctuated IDs previously mapped to `TEAM_A`. Move that credential
to the intended account's secret store or rename its variable before upgrading.
CueMesh ignores the old ambiguous spelling for both IDs.

### 7. Audit

`AppState::audit` is a pluggable `cuemesh_core::platform::AuditSink` (no-op by default, replaceable via `AppState::with_audit_sink`). Account creation, token rotation, secret updates, revocation and purge emit structured `AuditEvent`s carrying the acting `Principal`.

### 8. Host-Global vs. Account-Private Boundaries

- **Account-private** (physically isolated per `AccountScope`): sessions, messages, runs/tasks, events, usage, personal memory & identity, FTS5 search, `query_memory_readonly`, settings, artifacts, approvals, capability keys and per-account `model-api` secrets.
- **Host-global** (shared read-only capabilities on the local machine): installed CLI binaries, base team manifests (`AppState.directory`), and local DCC-MCP Gateway processes. Future host-level process/DCC mutations can be further gated by `PolicyEngine` + `Principal.roles`.

## Consequences

- **Strong defense in depth**: Even arbitrary read-only SQL (`query_memory_readonly`) or FTS5 searches executed by Account A physically cannot observe rows belonging to Account B because they open separate SQLite files.
- **Fail-closed by construction**: forgetting a scope on a new route produces a `401`, not a silent cross-account read; adding a new account-private resource means adding one field to `AccountScope`, not touching a hand-written assignment list.
- **Zero migration for single-user mode**: Users who never create additional accounts experience identical file paths, endpoints, and zero-login loopback ergonomics.
- **Clean cloud/external extension**: External tools, Desktop profiles, or multi-account bridges can share one local CueMesh daemon simply by provisioning an account token and passing `Authorization: Bearer cm_acct_...`.

## Known Gaps

- Shared PostgreSQL multi-tenancy (schema-per-tenant or row-level `tenant_id` + RLS) is not implemented; the `Principal` seam is the intended hook for a future cloud backend.
- Per-account `model-api` request rate limiting is not yet enforced (per-account scheduler lane quota is).
- The audit sink defaults to no-op; a durable local JSONL sink is a follow-up.
