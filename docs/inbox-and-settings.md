# Inbox, settings and backups

All routes here use the `/api/v1` prefix. Use the instance bearer token on
remote CueMesh instances. The SQLite implementation shares state across
frontends and workers that use the same workspace database.

## Inbox

| Kind | Created or refreshed by | Target |
| --- | --- | --- |
| `conversation` | Inbound WeCom, Feishu or bridge turns and completed agent replies | Session with a message sequence and optional run ID |
| `approval` | An approval request or status change | Approval and its linked session or run |
| `run_outcome` | Background completion, failed prompt run, or terminal team result | Prompt run and session, or team run and its exact DCC instance |
| `delivery_issue` | A Feishu transport delivery failure | Run, session and channel |

Each conversation uses one item. Imported transcripts and earlier history
start as read. Stream deltas, heartbeats and provider probes stay out of the
inbox. The backend projects items and changes in the transaction that writes
the source record. All clients share one local workspace principal. A hosted
multi-user deployment will need identity-scoped inbox preferences.

| Route | Contract |
| --- | --- |
| `GET /inbox` | Filters are `view` (all, unread or archived), `kind`, `agent_id`, `limit` (1–100) and `cursor`. Returns `items`, `next_cursor`, `sync_cursor` and `counts`. |
| `GET /inbox/{id}` | Returns an item with its current `ETag`. Use returned IDs as opaque values. |
| `PUT /inbox/{id}/read` | Send `{"through":1842}` using the displayed `activity_revision`. Later activity stays unread. A revision ahead of current activity returns 409. |
| `PATCH /inbox/{id}` | Send explicit `pinned` and/or `archived` booleans and the item's `If-Match` header. |
| `GET /inbox/events` | SSE replay with `after` or `Last-Event-ID`. An `inbox.changed` frame contains the updated `item` and badge `counts`. |

List results sort pinned first, then newest activity. `counts.active_unread`
excludes archived items. `counts.pending_approvals` includes all pending
decisions and is independent of read status. New conversation activity reopens
an archived conversation. Use the approval and run APIs for decisions and
cancellation.

If an item has `target.team_run_id`, open
`GET /team-runs/{team_run_id}` on the CueMesh instance that supplied the
inbox item. The target also includes the bound DCC `instance_id`. Fetch the
run by ID even when it has fallen out of the recent-runs list.

DCC-MCP Desktop uses the inbox's approval projection together with the team
run list to render its personal work report. Routine chat messages stay in
their existing sessions. The report shows recent deliveries and items that
need a decision, and it opens the selected team's execution receipts.

```json
{
  "id": "conversation:ses_42",
  "kind": "conversation",
  "agent_id": "coordinator",
  "source": "bridge",
  "title": "Scene handoff",
  "preview": "The scene checklist is ready.",
  "updated_at": "2026-11-28T06:50:00Z",
  "activity_revision": 1842,
  "revision": 1843,
  "read_through": 1821,
  "unread": true,
  "pinned": true,
  "archived": false,
  "pending": false,
  "target": {"session_id": "ses_42", "message_seq": 12, "run_id": "run_42"}
}
```

Load the list and subscribe after its `sync_cursor`. Both come from the same
SQLite read snapshot. Merge subsequent events by item ID and sequence. Keep
page cursors independent of the event cursor. When filters or ordering change,
refresh from page one. On browser clients using bearer auth, stream with
`fetch` or use a trusted same-origin proxy. The change log is retained in the
current implementation.

## Settings

| Surface | Routes |
| --- | --- |
| Agent profile | `GET /agents/{id}` and `PATCH /agents/{id}` for name, avatar, description and instructions. Changes apply on subsequent prompts. |
| Appearance and language | `GET /settings/preferences` and `PATCH /settings/preferences` for `theme` (system, light or dark) and `locale`. |
| Providers | `GET /providers`, `GET /providers/{id}`, `POST /providers/{id}/checks`, and `GET /operations/{id}`. |
| Connected apps | `GET /connections`, `GET /connections/{id}`, `POST /connections` with `agent_id` and `plugin_id`, and `DELETE /connections/{id}`. |
| Devices | `GET /devices` and `GET /devices/local`. Use the returned `instance_id` with scheduler status. |
| Usage | `GET /usage` supports `agent_id`, `source`, inclusive `from`, exclusive `until` (RFC3339), and `group_by` (agent, provider or model). |
| History | `GET /sessions/{id}/export` returns the text transcript accepted by `POST /sessions/import` for sessions with messages. |

Profile and preference edits require the resource's quoted ETag in
`If-Match`. A missing ETag yields 428 and a stale one yields 412. Empty
profile strings clear the field. An empty locale follows the device language.

Provider discovery reports installation independently of configuration, last
authenticated probe and connectivity. A probe creates a durable operation,
returns 202, and may consume provider usage. Poll its `state` until succeeded
or failed. Provider and device APIs report the service host's configuration.

A connection enables a declared remote MCP plugin for a Claude agent.
Disconnect disables that binding and leaves the provider's account intact.
The collection also exposes existing channel status and keeps secret values in
the configured runtime environment. Provider OAuth, account revocation and
remote device pairing require separate provider integration.

## Backup and restore

| Route | Contract |
| --- | --- |
| `POST /backups` with `{}` | Creates a running-workspace snapshot and returns 201 with `id`, `created_at`, `format` and `bytes`. |
| `GET /backups` | Lists completed snapshots available on the service host. |
| `GET /backups/{id}` | Streams the SQLite backup as an attachment. |
| `POST /backups/{id}/restore` with `{}` | Validates and restores into a new home under `CUEMESH_HOME/backups/restores`. Returns 201, the restore ID and relative location. |

A snapshot includes the SQLite database and the loaded team manifests in one
portable file. It preserves conversations, inbox preferences, agent settings,
scheduled work, usage and plugin bindings. The snapshot reads committed WAL
state. Keep the file private. It contains workspace data from the database and
configuration from the loaded manifests. Supply environment credentials,
upstream CLI sign-ins and external workspace files on the destination host
through their original configuration mechanisms.

Download the file to restore it on another machine. Restore into a new
directory and start an instance against that home when ready. For a version
rollback, follow the [isolated recovery steps](postgresql.md#rollback-and-recovery)
before starting the restored service.

```sh
cuemesh backup restore --from snapshot.cuemesh.sqlite --home ./restored-home
CUEMESH_HOME=./restored-home cuemesh serve
```

The inbox and backup interfaces take inspiration from [Multica notifications](https://github.com/multica-ai/multica/blob/main/apps/docs/content/docs/cli.mdx), [Grok Bot's approval workflow](https://x.ai/news/introducing-grok-bot), and [OpenMausBot's Inbox and backups](https://github.com/milind-soni/OpenMausBot/releases).
