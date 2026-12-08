# Subscriptions, terminal caches and bot consumers

A subscription is a **named saved selection of the durable activity feed**. The definition lives in the CueMesh database, not in a browser tab. Two authorized devices pointed at the same service can list the same subscriptions. Give each device/bot a different `consumer` ID for independent delivery positions. Reuse an ID only when two processes intentionally represent one logical consumer. A consumer checkpoint is not a global read/unread preference.

| What persists | Where it lives | What it does not do |
|---|---|---|
| Feed entries and saved subscriptions | CueMesh SQLite/PostgreSQL | Reading a subscription doesn't fetch from Multica, send a bot message, or turn the item into a leader memory. |
| Version and confirmed delivery position | CueMesh, per subscription revision and consumer | An SSE frame or HTTP 200 from CueMesh is not proof the destination accepted it. |
| Hot memory pages | Bounded CueMesh RAM cache backed by the durable memory store, plus HTTP `ETag` | A server cache is not an offline copy on a phone or Desktop. |
| Optional offline terminal copy | Python SDK `TerminalCache`, in a caller-selected private local SQLite file | Not shared automatically across devices, not encrypted by CueMesh, not proof of current access, and not automatically enabled in Web Chat. |

## Define a view once and open it anywhere

All routes below are under `/api/v1`. Configure an owner token and authenticate; the subscriptions collection is **not anonymous** even on a tokenless development instance. The scope is one trusted owner domain per service, **not** a multi-user social network or a tenant ACL. Program using opaque service-assigned revisions, not a cached list of downstream accounts.

```http
PUT /api/v1/subscriptions/release-notes
Content-Type: application/json
Authorization: Bearer <owner-token>

{"label":"Release desk","active":true,"view":"timeline","filter":{"sources":["engineering"],"kinds":["release"],"styles":["brief","alert"],"since":"2026-12-01T00:00:00.000Z","until":"2027-01-01T00:00:00.000Z"}}
```

A matching call to `POST /api/v1/feed` could contain `{"source":"engineering","event_key":"3.2.0:published","kind":"release","style":"brief","title":"3.2.0 is available","body":"Offline bundles are ready."}`. Replaying the exact observation returns the same entry; changing its title/style for the same event key is not an edit. Publish a new observation with a new key.

- `sources`, `kinds`, `styles` and optional `agent_id` describe **what to select**. Values within a list are OR, dimensions combine with AND; an omitted/empty list doesn't restrict that dimension. An old entry without `style` remains readable but doesn't match a style allowlist. A style is a short publisher-chosen lowercase slug (`brief`, `alert`, `story`), not HTML, CSS or a learned classification.
- `since` is inclusive and `until` exclusive; use UTC in the form `YYYY-MM-DDTHH:MM:SS.sssZ`. These are **CueMesh observation/ingest times**, not upstream publication times. `observed_at_ms` is available directly to render or group by day in the viewer's timezone. Existing entries are backfilled from the stored timestamp; if a legacy timestamp cannot be parsed, its observation time is the schema-upgrade time. Order/replay by `seq`, never by timestamp: two items can share a millisecond. The example is a fixed December window, not a recurring or sliding window.
- `view` is a **rendering preference**: `timeline`, `compact`, or `digest`. `label` names the view. `digest` is not a scheduler, semantic ranking, or a promise to send one daily message. Entries keep their original type and text in all views. Render them as untrusted plain text.

| Route | Purpose |
|---|---|
| `GET /subscriptions` · `GET /subscriptions/{id}` | Discover saved views and read the current revision. |
| `PUT /subscriptions/{id}` | Create without `expected_revision`; to replace, submit the full definition with the current `expected_revision`. Change/pause/reactivate invalidates the old stream and checkpoints; stale writers must fetch the current definition before retrying. |
| `DELETE /subscriptions/{id}?revision=N` | Revision-checked deletion; reusing a name does not revive old relay grants. Removing a view does not delete the source feed. |
| `GET /subscriptions/{id}/history?revision=N&limit=20` | Owner's first screen, newest first. Follow `before=<cursor>` when `has_more` to scroll back. Not a delivery ACK. |
| `POST /subscriptions/{id}/consumers/{consumer}/bootstrap` | **Owner-only, explicit** initialization from now. `{ "revision": N, "limit": 20 }` saves the current high-water position for an unused consumer and returns a recent window from the same snapshot. Do not bootstrap a consumer that must deliver the entire archive. |
| `GET /subscriptions/{id}/consumers/{consumer}/events?revision=N&limit=20` | Ordered catch-up, oldest first. Omit `after` to start from the server's confirmed checkpoint. A read may offer items; it does **not** confirm them. |
| `GET /subscriptions/{id}/consumers/{consumer}/stream?revision=N` | SSE. `event: feed`, `id: REV:SEQ`, `data: <FeedEntry>`. Use event IDs for transport reconnection, not proof of delivery. On a version change stop using that cursor and reopen the current definition; a scoped relay needs a new grant. |
| `GET` / `PUT /subscriptions/{id}/consumers/{consumer}/checkpoint` | Read position or confirm `{"revision":N,"seq":S}` after durable success. Checkpoints move monotonically within a revision; no arbitrary jump to another consumer's position or unoffered content. |

Pages include `revision`, `items`, `cursor`, `has_more` and `high_water`. Treat `cursor` as opaque. Do not interchange history and delivery positions: high-water in the owner history/bootstrap is a **snapshot barrier**, not permission for a bot to ACK unseen entries. In consumer events it is the consumer's offered watermark. On conflicting versions discard old cursors, not just old titles. A paused/deleted subscription should not keep pushing cached data.

## Offline terminal example

```python
from cuemesh import CueMeshClient, TerminalCache

# The caller supplies the token from its secret manager.
client = CueMeshClient(base_url, token=owner_token)
with TerminalCache(client, private_cache_path, owner="studio-owner") as cache:
    # Fast initial screen: recent window only, no checkpoint or bot delivery.
    recent = cache.refresh_subscription_history("release-notes", limit=20)
    # Separately refresh the agent's explicit top notes using HTTP revalidation.
    notes = cache.refresh_hot_memories("lead", limit=8)
    # Only when the user explicitly opts to show their offline copy:
    offline = cache.offline_subscription_history("release-notes")
    saved_here = cache.offline_subscriptions()  # Only definitions already cached on this terminal.
```

Lists, definitions, history and ordered pages are private, revalidatable reads (`Cache-Control: private, no-cache`); sensitive responses such as stream/ACKs, mutations and authorization failures are `no-store`. A terminal's explicit offline working set is not a substitute for an authorized online response.

Use the same origin and a nonsecret, stable account scope on a terminal; never use the bearer token itself as a cache key. `sync_subscription` is the separate paged catch-up path; local commits do **not** ACK an external delivery. A second terminal learns the saved configuration from the CueMesh service, not from terminal A's cache. Page/history retention on disk is bounded: the authoritative long-term feed is the server. Render the cached timestamp and `stale` marker on offline views; don't silently serve a stale copy after access is denied. Purge on logout, owner change, or when restoring a service database to an earlier snapshot. Revoking a credential cannot erase data already exported to an offline device or received by a bot.

An offline terminal needs a private per-user directory (on Windows, protect it with the OS account ACL). This SDK cache is a local working set, not indefinite retention of every article: it keeps up to 64 views per owner/origin, with a configurable number of recent events per consumer. Use `cache.purge()` at logout. A second device must contact the service at least once before it can display an offline copy of its own.

## Remote and enterprise WeChat (WeCom)

Expose CueMesh via an operator-managed authenticated **HTTPS** endpoint, or a private tunnel to loopback. Disable reverse-proxy buffering for SSE. An authenticated same-origin browser may use its owner session; a native relay sends a scoped bearer in the `Authorization` header, never in a URL. Do **not** give a bot the CueMesh owner token. The relay may consume and ACK only its pre-authorized `(subscription, revision, consumer)`; it cannot read other subscriptions, enumerate the whole feed, move other checkpoints, or reconfigure CueMesh.

Configure `CUEMESH_SUBSCRIPTION_GRANTS_FILE` on the service host. Its JSON array stores the scoped credential's SHA-256, not its plaintext. A grant is pinned to the current revision; editing a view does not silently broaden the content a robot may receive. Use private file permissions, keep the actual bearer in the relay's secret manager and replace the grant file atomically to revoke/rotate. Tokens and webhook secrets belong neither in a subscription definition nor its events. A minimal binding looks like this (replace both placeholders; this is deliberately not a working credential):

```json
[{"subscription_id":"release-notes","revision":42,"consumer":"wecom-release","token_sha256":"<64 lowercase hex digits>"}]
```

Use a random `cm_sub_` bearer with at least 32 URL-safe random characters after the prefix, and hash the **whole bearer** including that prefix. The example revision `42` must be replaced with the server-issued current revision. A TLS reverse proxy should not log bearer headers and must not buffer the SSE response. A file change/permission withdrawal is checked as the stream is consumed; it cannot recall a frame already handed to the network. If an open stream ends unexpectedly, reauthenticate and check the durable checkpoint before any new external delivery.

**Database restore / clone:** revisions and sequence numbers are durable in one live database lineage, not a global identity across backups. Before serving a restored/cloned database, fence prior consumers and take its old grants offline; inspect its filter definitions and outstanding deliveries, then issue fresh scoped credentials. Purge or rebind terminal caches and reconcile the relay journal against actual destination receipts. Restoring yesterday's database does not unsend yesterday's messages.

A relay may use SSE as a wakeup (`client.subscription_stream(id, consumer, revision=rev, last_event_id=...)`) or poll ordered catch-up pages. The SDK stream opens one connection; it does not retry deliveries or ACK on behalf of your bot. Handle a 429 by respecting `Retry-After` rather than spinning new connections. On 401/403 or a stale revision, stop and check authorization, not just the transport. For each item: **durably stage `(subscription, revision, seq)` → send → verify the platform receipt → ACK**. A crash after the platform accepted a send but before a local receipt is an uncertain outcome; do not automatically send again to a platform without idempotency. Confirming in CueMesh does not unsend a message or make WeCom exactly-once. The [optional WeCom preview and sender example](../examples/subscriptions/README.md) uses this separation; no webhook is registered or invoked by starting CueMesh. Time-based pushes, background crawling and OS notifications are independent opt-in integrations.
