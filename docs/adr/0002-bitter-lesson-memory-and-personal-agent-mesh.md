# ADR 0002: Bitter-Lesson Memory Hierarchy and Multi-Node Personal Agent Mesh

- **Status**: Accepted
- **Date**: 2026-12-08
- **Scope**: `cuemesh-core`, `cuemesh-persist`, `cuemesh-server`

## Context

CueMesh already provides:
1. A local-first single-binary runtime with SQLite (and opt-in PostgreSQL) persisting full immutable `sessions`, `messages`, `events`, `runs`, and `tasks`.
2. A 5-tier Personal Agent workspace (`IDENTITY.md`, `SOUL.md`, `MEMORY.md`, topic files, episode rollouts) with Sovereign Federation sync (`cmfed1` HMAC + CRDT `MEMORY.md` merge).
3. An outbound Cloud Relay reverse WebSocket tunnel (`GET /api/v1/relay/tunnel`, `ANY /r/{node_id}/{*path}`) for NAT-isolated workstations.
4. Pluggable enterprise platform seams (`BlobStore`, `AuthProvider` / `Principal`, `AuditSink`, `DccCapabilityProfile`, `PolicyEngine`) from ADR 0001.

Two architectural limitations remain as CueMesh scales from a single workstation to a multi-machine, multi-account Personal Agent fleet:

1. **Lossy Open-Loop Memory Retrieval**:
   - The current `recall_passages()` scans only recent slices with heuristic substring matching before inference, and `EpisodeSummary` truncates history into 160-character clips.
   - Following *The Bitter Lesson for Agent Memory* (deferring compression until query time), frontier models achieve higher recall and transfer accuracy at lower cost when given **closed-loop agentic search tools** (FTS5 full-text search, verbatim window reads, and read-only SQL) over an **immutable raw event log**.
2. **Single-Node Control & Global Relay Namespace**:
   - `RelayHub` currently keys active tunnels by bare `node_id` without `tenant_id` isolation, and federation syncs memory to a single `cloud_upstream_url` without cross-machine task routing.
   - Users want to talk to their Personal Agent from any device (laptop, desktop, mobile, IM) and dispatch parallel work across named machines (e.g. *"Run A on PC8, run B on PC3, and run C locally"*) while keeping local-first resilience and multi-account security boundaries.

## Decision

### 1. Three-Tier Bitter-Lesson Memory Hierarchy (L0 / L1 / L2)

CueMesh standardizes Personal Agent memory around a CPU-cache-inspired hierarchy over the immutable relational event log:

- **L0 (Hot Cache — Zero Hop)**:
  - `IDENTITY.md`, `SOUL.md`, and bounded `MEMORY.md` (<= 200 lines / 24 KB, with `until` TTL).
  - Curated facts may carry optional provenance citations (`· ref:<event_or_msg_id>`) so superseding facts can invalidate stale cache entries while preserving full history in L2.
- **L1 (High-Scent Index — One Hop)**:
  - Local **SQLite FTS5** virtual index (`messages_fts`, auto-maintained by SQLite triggers; PostgreSQL `tsvector` fallback in PG mode) over all historical messages.
  - Compact `EpisodeSummary` directory entries pointing to exact `start_seq..end_seq` ranges instead of replacing raw history with lossy summaries.
  - **L1 indexes are never replicated over the network**; each node deterministically maintains its own local FTS5 index from replicated L2 logs.
- **L2 (Lossless Event Log — Source of Truth)**:
  - Append-only `sessions`, `messages`, `events`, and `runs` tables.
  - Exposed to Personal Agents via **closed-loop read-only tools** (HTTP + built-in MCP):
    - `memory_search` (FTS5 ranked snippet search)
    - `memory_read` (verbatim `(session_id, from_seq, to_seq)` window read)
    - `memory_query` (strictly read-only `SELECT`/`WITH` SQL over safe memory views)

### 2. Multi-Tenant Personal Agent Mesh & Cross-Machine Dispatch

- **Tenant-Scoped Relay Hub**:
  - `RelayHub` indexes tunnels by `(tenant_id, node_id)` (defaulting to `tenant_id = "default"` for backward-compatible local/single-tenant `/r/{node_id}/{*path}` routes, while supporting tenant-scoped `/r/t/{tenant_id}/{node_id}/{*path}`).
  - `RelayFrame::Hello` and `RelayFrame::Heartbeat` advertise node `alias` (e.g., `PC8`, `PC3`), `os`, `tags`, `runtimes`, and `live_dcc_sessions`.
- **Node Directory & Parallel Fan-Out Dispatch**:
  - `GET /api/v1/mesh/nodes` returns the local node plus all live/known peer nodes in the caller's tenant.
  - `POST /api/v1/mesh/dispatch` and `POST /api/v1/mesh/dispatch/batch` resolve friendly node aliases (`PC8`, `PC3`, `local`), enforce `PolicyEngine`, execute locally or proxy over `RelayHub`, and support concurrent fan-out across multiple machines.
  - Personal Agents receive a concise live node roster in L0 context and closed-loop MCP tools (`mesh_list_nodes`, `mesh_delegate`, `mesh_batch_delegate`, `mesh_task_status`).

### 3. Conflict-Free Watermark L2 Event Log Sync

- Federation replication upgrades from a single monotonic cursor to a **per-`origin_node_id` watermark vector clock** (`BTreeMap<String, i64>`).
- Each node exchanges only append-only events/messages newer than the peer's watermark, eliminating multi-writer merge conflicts on raw history while retaining CRDT + tombstone merge for L0 `MEMORY.md`.
- Sync can run directly over the existing Cloud Relay tunnel without requiring each workstation to expose a public federation endpoint.

### 4. Extensible Platform & Transport Seams (`cuemesh_core::mesh`)

Zero-dependency traits and contracts in `cuemesh_core::mesh` reserve clean extension points for:
- **Multi-Transport Mesh Routing (`MeshTransport`)**: `Local`, `CloudRelay`, `DirectLan`, `Tailscale`, or custom transports.
- **Zero-Knowledge Relay Encryption (`EnvelopeCipher`)**: `PlaintextEnvelopeCipher` by default, with a pluggable `EnvelopeCipher` trait for future X25519 / AES-256-GCM E2EE payloads.
- **Multi-Platform Client & IM Adapters (`PlatformChannelAdapter`)**: Unified contract for Desktop, Web, Mobile, WeCom, WeChat, Feishu, Slack, Discord, Telegram, and embedded DCC panels.

## Consequences

- **Positive**: Local-first zero-dependency default is strictly preserved (SQLite FTS5 is compiled into bundled `rusqlite`).
- **Positive**: Memory accuracy scales automatically with model capability because agents search lossless logs in a closed loop.
- **Positive**: Multi-machine orchestration ("PC8 + PC3 + local") reuses the existing outbound Cloud Relay tunnel and multi-lane task scheduler with full multi-tenant isolation.
- **Trade-off**: Read-only SQL queries exposed to agents require strict SQL statement validation and row/byte caps to prevent mutation or excessive context blowup.
