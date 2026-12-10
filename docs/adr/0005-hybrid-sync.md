# ADR 0005: Local node, central hub synchronization

- **Status:** Accepted for implementation.
- **Date:** 2026-12-08
- **Scope:** A Desktop/workstation CueMesh (the **node**, SQLite) keeps working offline and exchanges data with a central CueMesh service (the **hub**, PostgreSQL or SQLite) over HTTPS. Builds on [ADR 0004](0004-recovery.md) and the [subscription API](../subscriptions.md).

## Decision

1. A node always writes its own local database. Sync never sits on the write path: if the hub is unreachable, the local write still commits.
2. A node never connects to the hub's database. It talks to the hub's CueMesh API with a **node credential** that grants only sync operations for one node ID. Database passwords stay on the hub.
3. **Execution state is never synchronized.** Leases, attempts, dispatch markers, scheduler queues, relay checkpoints and pending approvals stay in the database that executes them. Only terminal results (run receipts) cross over. A task runs where it was created; a session belongs to the database that created it (its **home**).
4. Every sync record is **self-contained** (carries all context needed to apply it), so records can be applied independent of arrival order. The hub deduplicates by `(node_id, origin_seq)` and by each entity's natural key.
5. Mutable configuration never silently overwrites. A version mismatch becomes a visible **conflict** that the owner resolves.

## Roles and identity

`sync_identity` (singleton, both engines) stores a random `node_id` (UUID) generated once per database lineage, the configured `role` (`off` | `node` | `hub`), and on a node the hub's lineage ID once learned. Capturing changes happens only when the role is `node` or `hub`.

- **Hub:** enabled when `CUEMESH_SYNC_NODES_FILE` is set. The JSON array `[{"node_id":"<uuid>","token_sha256":"<64 lowercase hex>"}]` maps a `cm_node_` bearer (hash covers the whole token) to exactly one node. Re-read on every request; replacing the file revokes. `cm_node_` credentials are rejected on every non-sync route.
- **Node:** enabled when `CUEMESH_SYNC_HUB_URL` (HTTPS origin, or literal loopback HTTP) and `CUEMESH_SYNC_NODE_TOKEN` are set. Setting both roles at once is a configuration error. `CUEMESH_SYNC_*` is withheld from agent processes.
- The node's `node_id` is shown by `GET /api/v1/sync/status`; the operator copies it into the hub grant. `GET /api/v1/sync/hub/hello` returns the node ID the token is bound to and the hub's lineage ID. A node whose stored `node_id` differs, or whose stored hub lineage changes later (hub restored/replaced), **stops syncing** with `last_error_code` = `node_mismatch` / `hub_lineage_changed`.

## Capture

One table, `sync_log(seq, kind, entity_key, payload, origin_node, origin_seq)`:

- On a **node**, every local write of a synced kind appends a row in the **same transaction** as the business write (`origin_node` = NULL meaning "this node"). These rows are the outbox. Rows applied from the hub are **not** captured.
- On a **hub**, every write of a pullable kind (hub-native HTTP writes and applied node records) appends a row; `origin_node` is the pushing node or NULL for hub-native. These rows are the change feed nodes pull.

Enabling sync on a database with existing data runs a resumable **backfill** that enqueues current state (sessions with messages, usage, feed, memories incl. retired keys, subscriptions, terminal run receipts). Because records are self-contained and natural-key idempotent, backfill and live capture may overlap safely.

## Record kinds

| Kind | Direction | Payload | Hub/node apply rule |
|---|---|---|---|
| `session.upsert` | push | SessionRecord | Hub inserts if absent and records `home=node`. Same ID homed elsewhere or hub-native → `rejected/foreign_session`. Status/updated fields follow the node. |
| `session.message` | push | `{session, message}` (full session snapshot + MessageRecord) | Creates/homes the session if needed. Insert by message ID; same ID, different content → `rejected/content_mismatch`. Hub assigns its own `seq` in arrival order per session. |
| `usage.record` | push | UsageRecord | Insert by ID; idempotent; mismatch → `rejected`. |
| `run.receipt` | push | `{id, session_id, agent_id, kind, source, status, attempts, created_at, completed_at, original_outcome_unconfirmed, reconciled}` | Upsert into hub `sync_remote_runs (node_id, run_id)`, never into the hub scheduler `tasks` table. Later origin_seq wins (single origin). |
| `feed.append` | push + pull | NewFeedEntry + `observed_at_ms` + `created_at` | Insert by natural key `(agent_id, source, event_key)` preserving the original observation time. Identical → `duplicate`; different content → `conflict` (informational; immutable entries are never rewritten). |
| `memory.add` | push + pull | `{agent_id, source, event_key, content, priority, created_at}` | Natural key. Identical → duplicate; retired → stays retired (`duplicate`, code `retired`); different content → conflict. |
| `memory.retire` | push + pull | `{agent_id, source, event_key}` | Retire (or insert a retired tombstone). Retire always wins. |
| `subscription.put` | push + pull | `{id, base_revision, config}` | Hub: `base_revision` must equal the hub's current revision (or both absent for create). A config identical to the hub's current one is a `duplicate` whatever the base and returns the current `hub_revision`. Otherwise `conflict` with `current`. On success returns the new `hub_revision`. |
| `subscription.delete` | push + pull | `{id, base_revision}` | Same version rule. Deleting a subscription the hub no longer has is a `duplicate`. |

Validation failures return `rejected` with a stable code; they are acknowledged (not retried forever) and recorded locally as conflicts for visibility.

## Hub API (node credential)

| Route | Contract |
|---|---|
| `GET /api/v1/sync/hub/hello` | `{node_id, hub_lineage}` |
| `POST /api/v1/sync/hub/push` | Body `{records:[{origin_seq,kind,key,payload}]}` ≤ 100 records, ≤ 1 MiB, strictly increasing `origin_seq`. Response `{results:[{origin_seq,status,code?,hub_revision?,current?}], acked_through}`. A record whose `(node, origin_seq)` was already applied returns its **stored** original result. Same origin_seq with a different payload digest → HTTP 409 `node_lineage_mismatch` for the whole batch (node restored from an old backup); the node stops syncing. |
| `GET /api/v1/sync/hub/changes?after=N&limit=100` | `{changes:[{seq,kind,key,payload}], next_after, has_more}` in hub `seq` order, excluding records that originated from the requesting node. |

The node applies a push response atomically: delete outbox rows ≤ `acked_through`, store conflicts, map subscription hub revisions. Unsent edits of a mapped subscription then take the new hub revision as their base, except after a `duplicate` sent on an older base: edits queued after it keep their base, so they conflict if they differ from the hub value. A transport failure acknowledges nothing; the same batch is retried with the same `origin_seq`s.

## Node behavior

- Background loop: backfill step → push one batch → pull one batch. Idle polling every 2 s (also woken by local writes); exponential backoff to 60 s on failure. Never blocks or fails a local request.
- Pulled subscription changes for an entity with an unpushed local edit or an open conflict are **not** applied; they become a conflict (`server` = hub value). A pulled value equal to the unpushed local value is not a conflict: the pending push settles as a `duplicate`.
- Local subscription revisions remain a local namespace (local consumers and terminal caches pin them). `sync_subscription_map(id, hub_revision)` records the last known hub revision used as the next `base_revision`.
- `GET /api/v1/sync/status` (owner): `{role, node_id, hub_origin, pending, pushed_through, pull_after, backfill_done, open_conflicts, last_success_at, last_error_code, hub_lineage}`.
- `GET /api/v1/sync/conflicts?open=true` and `POST /api/v1/sync/conflicts/{id}` with `{"resolution": "keep_server" | "keep_local" | "acknowledge"}`. `keep_local` re-enqueues the local subscription value with the hub's current revision as base; `keep_server` applies the hub value locally without re-capturing; `acknowledge` closes informational feed/memory/rejected conflicts.

## Task ownership

- Sessions created on a node are homed there; their records are archived on the hub. The hub refuses new runs and new messages on a node-homed session (`409 session_homed_elsewhere`). To run on the server, a client uses the hub's normal API, creating a hub-homed session (online required).
- Node runs execute locally exactly as before; their terminal receipt (including `original_outcome_unconfirmed` and later reconciliation) is pushed as `run.receipt` for visibility. The hub scheduler never sees them.
- Relay delivery checkpoints and bot grants exist only on the hub. Offline, a node cannot acknowledge bot delivery.

## Not in this slice

Pulling other nodes' sessions/messages, cross-node task migration, hub-to-node push notifications (polling only), multi-tenant authorization (still one owner trust domain per hub), and automatic resolution of conflicting edits.
