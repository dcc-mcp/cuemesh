# Retained memory providers v1

The service selects a backend for explicit facts. Unbound agents retain the existing SQLite `agent_memories` corpus with its live-source checks, FTS and local semantic retrieval. Unbound Super Agent scopes use a separate account-private SQLite ledger with literal search, so personal history tools cannot enumerate a room. Neither path requires Python. Historical transcripts, SQL, workspace Markdown, identity, topics, subscriptions and local hot memory stay local. Existing history tools and legacy local management routes keep their contracts. Selecting a bridge does not migrate past content or mirror writes to those routes.

## Call from a trusted client

Use an account token or the configured owner token. Anonymous loopback, browser cookies and unscoped delegated tools cannot call the new record API. HTTP and MCP apply the same context principal gate. Mutation additionally requires account write. Never put the owner token in a browser extension.

```python
import json, os, urllib.request

def record(**payload):
    req = urllib.request.Request(
        "http://127.0.0.1:7474/api/v1/personal/maya/memory/records",
        json.dumps(payload).encode(),
        {"Authorization": "Bearer " + os.environ["CUEMESH_TOKEN"],
         "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)

ref = record(op="write", source="ticket-73-event-1", text="Use warm lighting")["source"]
hits = record(op="search", query="lighting", limit=5)["hits"]
fact = record(op="read", source=ref)["hit"]
record(op="forget", source=ref)
```

The MCP equivalent uses `/mcp`, `tools/call`, tool `memory_records`, with the same arguments plus `agent_id`. For example

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_records","arguments":{"agent_id":"maya","op":"search","query":"lighting"}}}
```

Use a stable, non-secret event key for writes (up to 256 bytes). Retain the **returned** opaque source for read/forget. A hit has `source`, `text` and `created_at`. Search results can be previews. Text is bounded to 4096 bytes, queries to 256 bytes and results to 50. Reuse with different text conflicts. The first write pins the event to its destination, including across changes between local and external providers. Retiring the key blocks redelivery. Use a fresh event key for a correction.

The same facts are available through `GET /api/v1/contexts/search?scope=memory&clientId=maya&q=lighting` and the returned reference via `GET /api/v1/contexts/maya/memory/records/{recordId}?kind=memory`. A bridge owns ranking for that selection. There is no local fallback on an empty result, timeout or permission failure. Evolution replay data and learned alternative queries stay local. Historical facts never establish current permissions or live DCC targets.

Super Agent builds `ScopedMemory::super_agent(state, scope)` after validating a binding. Its `write`, `search`, `read`, and `forget` use the run ID as source. Empty query returns recent entries. Only trusted policy may construct a private or explicitly shared scope. For external routing use `kind: "super_agent"` and the exact opaque scope produced by `Binding::memory_scope`. Neither HTTP nor MCP record callers can supply this namespace.

## Opt in to a bridge

1. Protect the account personal base directory on disk. Copy [bindings.json](../examples/memory/bindings.json.txt) to `.memory-bindings.json` there (for the default account use `CUEMESH_PERSONAL_DIR`). Each row matches exactly one namespace kind and scope in that account. Duplicate matches, malformed configuration, unknown operations and missing credentials fail closed. The file is read on each new scoped operation. Update atomically. Only the host operator should have write access.
2. Use distinct instance names, private SDK data directories, ports, receipt databases and random bearer secrets. Resolve `token_env` through the same account-aware secret lookup as model adapters. The corresponding bridge process always receives its own matching value in `CUEMESH_MEMORY_TOKEN`. Credentials never appear in requests from the application to CueMesh beyond CueMesh authorization.
3. Install one optional SDK in an isolated Python environment. For [Hy-Memory](https://github.com/Tencent-Hunyuan/Hy-Memory/blob/main/docs/usage.md) use `hy-memory` with lite mode and configure the embedding backend. For [Mem0 OSS](https://github.com/mem0ai/mem0/blob/main/mem0/memory/main.py) use `mem0ai` with its configured environment. The sample uses `Memory.from_config` with a private on-disk Qdrant path and `infer=False`. Review SDK defaults, upstream model endpoints, telemetry and data retention before enabling. **A loopback bridge can still send data to an embedding service.** Do not enable it for unapproved content.
4. Start the selected adapter from [bridge.py](../examples/memory/bridge.py.txt). Example commands for separate environments

```sh
python examples/memory/bridge.py hy-memory --instance studio-hy --port 8129 --db /private/hy-receipts.sqlite
python examples/memory/bridge.py mem0 --instance studio-mem0 --port 8130 --db /private/mem0-receipts.sqlite
```

5. Set only the approved binding's `allow_egress` to true. The sample denies both by default. The intersection of adapter `capabilities` and operator `allow` controls each operation. Search grants access to matching text. Revoke by disabling egress or clearing `allow`. Let in-flight operations finish before changing a deployment. Purge existing records while the old binding is available. Removing a binding selects the local corpus again. It does not erase the remote copy.

## Bridge protocol and durability

Only `POST http://127.0.0.1:{port}/v1/memory` is used. No caller URL, redirects or system proxy. The client imposes a 15 second deadline and 512 KiB reply limit. Actual bridge requests use gateway attempt accounting with opaque identifiers. The body is never part of usage.

```json
{"instance":"studio-hy","scope":"<64 lowercase hex>","op":"write","args":{"id":"m_<64 lowercase hex>","text":"Use warm lighting"}}
```

Read and forget send only `id`. Search sends `query` and `limit`. Reply with HTTP 200 and `{"ok":true,"instance":"studio-hy","scope":"<same scope>","hits":[]}`. Read/search hits contain exactly `id` and `text`. Return the original text. The service verifies scope, instance, source and text digest against the live ledger before releasing results. Changed, foreign and retired records are discarded. Errors should return a non-2xx status without sensitive details.

Keep `.memory-v1.sqlite` and the bridge receipts durable. The server stores private local Super Agent text or external source metadata and fingerprints. It revokes before remote purge, even when the bridge is offline. Retry the same forget after recovery. The sample serializes requests in one process and records a pending receipt before SDK mutation. If the native write outcome is unknown, subsequent writes fail closed. Reconcile the native ID with the operator before clearing a pending receipt. No automatic migration, remote backup deletion, cross-server replication or exactly-once guarantee across an SDK crash is implied. Use one process per receipt database.

## Verification

The optional [offline SDK tests](../examples/memory/test_offline_sdk.py.txt) exercise
Mem0 2.2.1 and Hy-Memory 2.0.17 across process restarts with local Qdrant
and simulated embeddings. Both SDKs can retain text in their native history
after deletion. Forgetting prevents retrieval through CueMesh and its bridge.
In these tests, `history()` still returned the original text after forget even when
exact read and search no longer returned the record after a restart. This does
not certify physical deletion of provider history, logs or backups.
Keep each bridge's receipt database, vector store and history private.
The Mem0 sample uses a sibling directory named after the receipt database
with a `.mem0` suffix. Migrate existing SDK data explicitly before switching paths.

```sh
python -B examples/memory/test_bridge.py
vx cargo test -p cuemesh-server --lib memory_provider
vx cargo test -p cuemesh-server --lib context_recall
```

The Rust tests cover authenticated HTTP and MCP, a fake loopback upstream, namespace isolation, races, restart, rejected egress, stale replies, failed purge and redelivery after rebinding. The Python tests exercise the HTTP listener, bearer check and both adapter call shapes with SDK doubles. Live model credentials, downloads and vendor accounts are unnecessary. Verify SDK version compatibility and persistence separately in your deployment. PostgreSQL-only stores lack the local history embedding index used by retained-agent search and exact read.
