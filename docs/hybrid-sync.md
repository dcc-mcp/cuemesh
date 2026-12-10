# Hybrid deployment: local nodes and a central hub

Each workstation runs its own CueMesh with a local SQLite database (a **node**). A central CueMesh with PostgreSQL (the **hub**) collects their records and distributes shared configuration. Nodes keep working when the hub is unreachable; changes queue locally and upload when the connection returns. Design and exact rules: [ADR 0005](adr/0005-hybrid-sync.md).

| Choose | Database | Use when |
|---|---|---|
| Standalone | Local SQLite | One person, no server |
| Central only | PostgreSQL, every client online | Server-side bots, shared queues, always-connected machines |
| **Hybrid** | SQLite per node + hub on PostgreSQL | A server exists but people must keep working offline |

## What syncs

| Data | Direction | Offline behavior |
|---|---|---|
| Feed entries, sessions/messages, usage | Node → hub | Written locally, uploaded later. Duplicate uploads are ignored. |
| Run results (receipts only) | Node → hub | Visible on the hub for audit; the hub never runs them. |
| Feed entries and memories created on the hub | Hub → node | Arrive at the next pull. |
| Memories | Both | Forgetting wins: a forgotten note is never revived by another side. |
| Subscriptions | Both, versioned | Concurrent edits on both sides become a **conflict** you resolve; neither side is silently overwritten. Edits that leave both sides with the same value, including deleting it on both, converge without a conflict. |
| Leases, retries, dispatch markers, scheduler queues, bot delivery checkpoints, credentials | **Never** | Stay in the database that executes them. |

A session belongs to the CueMesh that created it. Runs in a node's session execute on that node. The hub keeps an archive and refuses to start new runs in a node's session (`409 session_homed_elsewhere`); to run on the server, create the session on the hub (requires a connection). Bot relays and their delivery checkpoints live on the hub only.

## Set up

1. **Hub.** Deploy CueMesh with PostgreSQL ([guide](postgresql.md)) behind HTTPS, with an owner token. Set `CUEMESH_SYNC_NODES_FILE` to a private file path (it may start as `[]`).
2. **Node.** On the workstation, set `CUEMESH_SYNC_HUB_URL=https://hub.example.com` and `CUEMESH_SYNC_NODE_TOKEN` to a fresh random value starting with `cm_node_` (at least 32 URL-safe characters after the prefix). Start CueMesh as usual; the local database stays SQLite.
3. **Pair.** Read the node's ID from `GET /api/v1/sync/status` on the node. On the hub, add `{"node_id":"<that id>","token_sha256":"<lowercase SHA-256 of the whole token>"}` to the nodes file. Replace the file atomically; removing the entry revokes the node immediately.

Node tokens only work on `/api/v1/sync/hub/*`; owner and relay tokens do not work there. Agent processes never receive `CUEMESH_SYNC_*` variables. An existing database starts by uploading its current data (backfill); this is resumable and safe to interrupt.

## Monitor and resolve

`GET /api/v1/sync/status` on a node reports `pending` (queued uploads), `last_success_at`, `last_error_code`, `open_conflicts` and backfill progress. Show this in Desktop instead of failing user actions: offline is a normal state.

| `last_error_code` | Meaning | Action |
|---|---|---|
| `hub_unreachable` / `hub_error` | Network or hub failure | None; retries back off up to 60 s |
| `unauthorized` | Grant missing or revoked | Re-pair the node |
| `node_mismatch` | Token is bound to another node ID | Fix the hub grant |
| `hub_lineage_changed` | The hub database was replaced or restored | Stop; verify the hub, then re-pair deliberately |
| `node_lineage_mismatch` | This node's database was restored from an old copy and reuses upload numbers | Stop; treat it as a new node (new database or new node ID) |

`GET /api/v1/sync/conflicts?open=true` lists conflicts. `POST /api/v1/sync/conflicts/{id}` with `{"resolution":"keep_server"}`, `{"resolution":"keep_local"}` (subscriptions: re-submits the local value against the hub's current version) or `{"resolution":"acknowledge"}` (informational, e.g. a feed key reused with different content).

## Limits

The hub's PostgreSQL must be version 13 or newer (the sync migration uses `gen_random_uuid()`; tested on 16). Changing a node's role or hub URL clears its pending upload queue and re-uploads current state (backfill); existing data is not lost, but unsent history of intermediate edits is replaced by the current values. Sync is polling-based (about every 2 s when healthy). A node does not download other nodes' sessions. The hub is still one owner trust domain, not a multi-tenant service. Restoring either side from a backup requires re-pairing; sync stops rather than guessing.
