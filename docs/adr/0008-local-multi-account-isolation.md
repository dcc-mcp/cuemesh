# ADR 0008: Local Multi-Account Isolation on a Single CueMesh Service

- **Status**: Accepted
- **Date**: 2026-12-10
- **Related**: [ADR 0001](0001-local-first-enterprise-middleware-boundaries.md), [ADR 0002](0002-bitter-lesson-memory-and-personal-agent-mesh.md)

## Context

CueMesh is designed local-first: a single `cuemesh serve --mode local` daemon runs on a user's machine with zero-login loopback access for the default local owner.

However, as CueMesh is embedded into desktop apps, CLI integrations, and external tools, a single local CueMesh service increasingly needs to serve **two or more distinct accounts** (for example, `work` and `personal`, or two external client accounts) on the same host without running duplicate daemons or risking cross-account data leakage.

In the previous single-owner architecture, all sessions, messages, runs, events, usage records, settings, SQLite FTS5 indexes (`messages_fts`), read-only SQL queries (`query_memory_readonly`), personal memory files (`personal/<agent_id>`), interactive artifacts (`artifacts.sqlite3` + `blobs/`), and in-memory session/approval state lived in one shared store, and `x-cuemesh-tenant-id` in Relay/Mesh was trusted directly from request headers.

## Decision

### 1. Principal-Scoped Authentication & Credential Separation

- Every authenticated request resolves to a `cuemesh_core::platform::Principal` injected into Axum request extensions alongside a `ScopedAppState` view (`accounts::ScopedState`).
- **Default local owner (`"default"`)**: Existing zero-login loopback mode (when `state.token.is_none()`) and the instance owner token continue to resolve to `Principal::local_owner()` (`tenant_id = "default"`, `roles = ["owner"]`). Existing installations require zero configuration or migration.
- **Isolated account tokens (`cm_acct_<id>_<secret>`)**:
  - Provisioned by the instance owner via `POST /api/v1/accounts`, rotated via `POST /api/v1/accounts/{id}/rotate-token`, and revoked via `DELETE /api/v1/accounts/{id}`.
  - Stored on disk (`<accounts_dir>/accounts.json`, mode `0600` on Unix) only as SHA-256 digests and verified in constant time.
  - Any request presenting an invalid or revoked `cm_acct_` credential is **always rejected with `401 Unauthorized`** and never falls through to anonymous local mode.
  - Non-owner accounts (`roles = ["account-user"]`) are denied (`403 Forbidden`) access to `/api/v1/accounts` administration endpoints; they may only inspect their own identity at `GET /api/v1/accounts/me`.
- **Anti-spoofing in Relay/Mesh**: Non-default accounts are strictly bound to their authenticated `Principal.tenant_id`; client-supplied `x-cuemesh-tenant-id` headers cannot switch or escalate across accounts.

### 2. Physical Storage & Runtime Partitioning (`AccountEnv`)

Rather than adding `tenant_id` columns to a single local SQLite database—which remains vulnerable to missed `WHERE` clauses, shared FTS5 indexes, and `query_memory_readonly` SQL exfiltration—each non-default account receives a physically isolated `AccountEnv` under `<accounts_dir>/<account_id>/`:

| Surface | `"default"` (Legacy Root) | Isolated Account `<id>` |
| --- | --- | --- |
| Relational DB (sessions, messages, runs, events, usage, settings, FTS5) | `<CUEMESH_HOME>/cuemesh.db` | `<accounts_dir>/<id>/cuemesh.db` |
| Personal workspace (`IDENTITY.md`, `MEMORY.md`, `episodes.json`, `trace.jsonl`) | `<personal_dir>/<agent_id>/` | `<accounts_dir>/<id>/personal/<agent_id>/` |
| Interactive Artifacts (`artifacts.sqlite3` + CAS `blobs/`) | `<CUEMESH_HOME>/artifacts/` | `<accounts_dir>/<id>/artifacts/` |
| In-memory runtime state (ACP sessions, hot memory, approvals, SSE channels, identity locks) | Root `AppState` | Dedicated `AccountEnv` maps & channels |
| `model-api` provider secrets (`token_env` / `headers_env`) | Process environment | Per-account secret store -> `CUEMESH_ACCOUNT_<ID>_<VAR>` -> process env fallback |

The background scheduler claims and executes queued tasks for both the `"default"` store and every active isolated account within that account's own scoped `AppState`.

### 3. Host-Global vs. Account-Private Boundaries

- **Account-private** (physically isolated per `AccountEnv`): sessions, messages, runs/tasks, events, usage, personal memory & identity, FTS5 search, `query_memory_readonly`, settings, artifacts, approvals, and per-account `model-api` secrets.
- **Host-global** (shared read-only capabilities on the local machine): installed CLI binaries, base team manifests (`AppState.directory`), and local DCC-MCP Gateway processes. Future host-level process/DCC mutations can be further gated by `PolicyEngine` + `Principal.roles`.

## Consequences

- **Strong defense in depth**: Even arbitrary read-only SQL (`query_memory_readonly`) or FTS5 searches executed by Account A physically cannot observe rows belonging to Account B because they open separate SQLite files.
- **Zero migration for single-user mode**: Users who never create additional accounts experience identical file paths, endpoints, and zero-login loopback ergonomics.
- **Clean cloud/external extension**: External tools, Desktop profiles, or multi-account bridges can share one local CueMesh daemon simply by provisioning an account token and passing `Authorization: Bearer cm_acct_...`.
