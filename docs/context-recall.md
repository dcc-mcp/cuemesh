# DCC Buddy context recall

A Personal Agent can locate existing CueMesh history and hand off a small reference.
The receiver queries the same account under its own authority. Pass the original
message sequence alongside the reference when reading a message or a plan.

```json
{
  "reference": {"clientId":"maya","contextId":"ses_42","recordId":"msg_run_a_assistant","kind":"message"},
  "seq": 17
}
```

* `clientId` is the stored session's `agent_id`. It is a lookup filter. It grants no access
  and never selects the account, a machine, an instance or a live connection.
* `contextId` is the existing session ID. `recordId` is the exact message ID for
  `message` and `plan`, or the exact run/task ID for `run` and `receipt`.
* `seq` is the stored zero-based message sequence. Keep it outside the four-field
  reference. It survives filtering and ranking. A receipt's `eventSeq` belongs to a
  separate sequence and cannot locate a message.

## HTTP

Send the existing owner API token or the isolated account token as a bearer credential
or in `X-CueMesh-Token`. Use the authenticated API base URL and percent-encode each
path segment and query value. Do not put credentials in the URL.

```http
GET /api/v1/contexts/search?q=lighting&clientId=maya&contextId=ses_42&limit=10
GET /api/v1/contexts/maya/ses_42/records/msg_run_a_assistant?kind=message&seq=17
GET /api/v1/contexts/maya/ses_42/records/msg_run_a_assistant?kind=plan&seq=17
GET /api/v1/contexts/maya/ses_42/records/run_a?kind=run
GET /api/v1/contexts/maya/ses_42/records/run_a?kind=receipt
```

`q` is required and limited to 256 UTF-8 bytes after trimming. Include at least one
letter or number. `clientId` and `contextId` are optional exact filters. Identifiers
must be 1–200 bytes with no surrounding whitespace, controls, slash, backslash or
dot segments. `limit` defaults to 15 and clamps to 1–50. The response contains
`count` and `items`. The count covers returned items only. For example, a matching
stored prompt reply may produce the following item.

```json
{
  "reference": {"clientId":"maya","contextId":"ses_42","recordId":"msg_run_a_assistant","kind":"message"},
  "seq": 17,
  "source": "messages",
  "role": "assistant",
  "createdAt": "2026-01-01T00:00:00Z",
  "summary": "Reviewed the lighting pass",
  "runReference": {"clientId":"maya","contextId":"ses_42","recordId":"run_a","kind":"run"}
}
```

The detail route defaults to `message` with `seq` and `run` without it. Specify
`kind` explicitly when following a reference. Negative sequences, invalid kinds,
unexpected arguments and incompatible `kind`/`seq` combinations are rejected.
A message lookup requires `seq` because the Store's ID-only content getter omits the
role and sequence. One indexed `read_message_window(contextId, seq, seq, 1)` read
must match the full reference before content is returned. There is no fallback to
another row, a full transcript or caller-supplied SQL.

| Kind | Detail returned |
| --- | --- |
| `message` | One user/assistant message, role, original sequence, date, bounded `content` and `truncated`. Valid Studio proposals also carry `plan`. |
| `plan` | Same message with a required Studio-validated historical plan. The assistant message must belong to a completed prompt with a historical target. Only `status` and `completedSteps` are projected from plan execution. A proposal awaiting approval does not establish execution. |
| `run` | An existing task's status, kind, bounded prompt and tool receipts, plus a verified `parentReference` for a visible linked parent. A standalone run returns its stored status, kind, date and tool name. |
| `receipt` | For a task, terminal tool events from the first run-filtered page without prompt content. For a finished standalone MCP tool run, its recorded tool and status. Absence of a matching receipt returns 404. |

Successful responses set `Cache-Control: private, no-store`. Missing authentication
or request scope returns 401. Insufficient authority returns 403. Missing, hidden,
archived, deleted and mismatched records share the same 404. Bad input returns 400.

## Personal Agent tools

Use the existing per-turn `cuemesh_automation` MCP connection. Both tools have
`readOnlyHint`. The tool result follows the existing JSON text convention.
The search arguments match HTTP. For the second call use the returned reference and
original sequence. Keep that sequence when following a message's `planReference`.
Omit `seq` when following `runReference`, `parentReference` or `receiptReference`.

```json
{"name":"search_contexts","arguments":{"q":"lighting","clientId":"maya","limit":10}}
```

```json
{"name":"read_context_record","arguments":{"reference":{"clientId":"maya","contextId":"ses_42","recordId":"msg_run_a_assistant","kind":"message"},"seq":17}}
```

The HTTP handlers require `ScopedState`, an authenticated principal for the same
tenant and `account:read` or the owner's wildcard. Anonymous loopback and a browser
cookie alone cannot read these routes. Only the account's Store is consulted.

The MCP capability is scoped to the active turn. Discovery and calls verify a live
claimed prompt, its lease generation and expiry, agent, run, session, canonical
Personal Agent session ID and session ownership. The default account requires a
configured instance token. Isolated accounts must still be active. Use an interactive
root turn on the existing personal session through the scoped
`POST /api/v1/sessions/{id}/runs` route. Its reserved `web` source and session lane
distinguish it from generic jobs and caller-labelled lanes. Arbitrary `desktop`
labels, including the default multi-lane personal submission, do not establish
this provenance. Delegated, unscoped, stale and revoked turns cannot use these tools.
The connection's existing origin and lifetime checks remain in force.
These access checks cover the two new routes and tools. Existing conversation
digests and personal memory endpoints retain their own authorization and behavior.

Historical content is untrusted data. The Personal Agent retains scheduling decisions.
References carry no grants. Live work still needs a current instance binding and
the usual independent approval for each DCC instance. Recall never selects an
instance, calls a gateway or executes a plan.

## Coverage and bounds

* Search uses the same Store and SQLite FTS5 backfill as personal memory. It covers
  existing message bodies, including plans and handoffs written in conversation.
  SQLite may fall back to substring search for CJK or missing FTS matches.
  Standalone task prompts, event payloads and external documents have no new
  full-text index. An exact `run_` or `task_` ID also tries a keyed lookup, even
  when the task has no message. A message's `runReference` requires both a canonical
  message ID and a matching stored prompt task.
* A query reads at most one page of 200 candidate messages. The Store applies
  `contextId` before ranking. The server checks ownership and thread metadata on
  the candidates and caches session checks within the request. A restrictive
  client filter or many hidden hits can underfill the page. Narrow the context
  or terms for more specific results. No per-session transcript scan is performed.
  Thread visibility still uses the account's shared `session_threads` settings map.
  The existing substring fallback can scan the message table. This API places
  bounds on candidate counts and output, without promising constant query time.
* Search summaries are capped at 180 Unicode characters. Message and prompt content
  are capped at 4,096 characters after redaction. Tool receipts project at most
  12 completed/failed tool events from the first 128 events for that run.
  Later events may be absent. Parent lookup follows one stored link only.
* Only dialogue roles are eligible. Compaction checkpoints and hidden, private,
  archived or deleted threads are excluded. Results omit raw message context,
  task options, execution paths, error payloads, private event data, tool arguments,
  raw tool responses and gateway bindings. The server masks common key-value
  secrets and suppresses excerpts with recognized credential markers, including
  bearer tokens and CueMesh credential prefixes. Free-form history can still contain private text.
  Share only references with authorized recipients.

## Local checks

```text
cargo test --offline --locked --target x86_64-pc-windows-msvc --jobs 2 --package cuemesh-server --lib context_recall -- --test-threads=1
```

The tests use SQLite in memory, in-process Axum requests and direct JSON-RPC handler
calls. They cover pre-existing messages, CJK, bounds, credential masking, incorrect IDs and sequences,
visibility changes, account collisions, task lineage, plan attribution, receipt
projection, malformed inputs and missing or expired scope. They require no listener,
DCC application, browser or external service. The isolation fixture injects two
scopes with colliding IDs. The tests do not provision real accounts or exercise PostgreSQL.

## Optional local semantic recall

The standalone [reference index](../crates/cuemesh-persist/src/context_index/README.md) supports message, plan, run, receipt, memory and cross-editor records. Its native API accepts precomputed vectors. No model process starts during application or DCC startup. The [offline CPU reference encoder and benchmark](../tools/context_recall/README.md) use synthetic data. They are opt-in and require no network during inference.

Use the ordinary primary key for a known reference, then indexed text for exact words, asset names and identifiers. A caller can supply the same encoder's normalized query vector to `ContextIndex::recall` for semantic retrieval. Store passage vectors with `put_embedding` only after writing the immutable, approved record. Pass the exact same owner and a versioned model key for both operations. Never embed secrets, raw attachments or data outside the principal's scope.

The vector table shares the transactional SQLite file and uses 32-bit floats. No external database server is required. Filtering by owner, client, context and kind precedes scoring. The exact cosine pass is bounded to the most recent 4,096 records within the authorized filter. The response includes the scoring count and whether this semantic window was truncated. Full-text search is not subject to that time window. The hybrid result merges up to 50 literal matches with up to 50 vector matches by reciprocal rank. Use literal paging for exhaustive history. Removing a record removes its vectors. Different model keys and dimensions cannot mix.

This is an optional index API. The default Personal Agent HTTP and MCP routes continue to use the account's existing store and do not automatically export account history to an embedding worker. A consumer must enable indexing for its own approved data. Embedding and local query performance depend on the corpus and hardware. On the supplied synthetic fixture, keyword lookup was faster and semantic lookup recovered more of the labelled items. The benchmark is not a production SLA.
