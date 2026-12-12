# DCC Buddy context recall

A Personal Agent can locate existing CueMesh history and hand off a small reference.
The receiver queries the same account under its own authority. The four-field
reference is sufficient to read a message, a plan, a task, an active memory or a receipt.

```json
{
  "reference": {"clientId":"maya","contextId":"ses_42","recordId":"msg_run_a_assistant","kind":"message"}
}
```

* `clientId` is the stored session's `agent_id`. It is a lookup filter. It grants no access
  and never selects the account, a machine, an instance or a live connection.
* `contextId` is the existing session ID. `recordId` is the exact message ID for
  `message` and `plan`, or the exact run/task ID for `run` and `receipt`.
* The optional `seq` is the stored zero-based message sequence. Keep it outside the
  reference. It survives filtering and ranking. A receipt's `eventSeq` belongs to a
  separate sequence and cannot locate a message.

## HTTP

Send the existing owner API token or the isolated account token as a bearer credential
or in `X-CueMesh-Token`. Use the authenticated API base URL and percent-encode each
path segment and query value. Do not put credentials in the URL.

```http
GET /api/v1/contexts/search?q=lighting&clientId=maya&contextId=ses_42&limit=10
GET /api/v1/contexts/search?q=texture%20repair&clientId=maya&retrieval=auto
GET /api/v1/contexts/search?q=palette&scope=memory&clientId=maya&retrieval=semantic
GET /api/v1/contexts/maya/memory/records/42?kind=memory
GET /api/v1/contexts/maya/ses_42/records/msg_run_a_assistant
GET /api/v1/contexts/maya/ses_42/records/msg_run_a_assistant?kind=plan
GET /api/v1/contexts/maya/ses_42/records/msg_run_a_assistant?kind=message&seq=17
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

Specify the reference's `kind` when available. Without `seq`, the server checks
the session's current ownership and visibility, then calls
`Store::get_message(contextId, recordId)` using the complete primary key and a
session predicate. It returns the stored sequence. For compatibility an HTTP
request with neither `kind` nor `seq` tries a run only when the message is absent.
Explicit message and plan requests never change kinds.

For messages and plans, a supplied `seq` selects exactly one row using
`read_message_window(contextId, seq, seq, 1)`. The row must match the complete
ID, session, role and sequence. A stale sequence returns 404 without retrying by
ID. Negative sequences, unknown fields and sequences on runs or receipts return
400. Neither route accepts SQL or loads a transcript.

| Kind | Detail returned |
| --- | --- |
| `memory` | One retained entry of this agent. Use the reserved `memory` context with the canonical decimal ID and omit `seq`. Forgotten keys stay retired. |
| `message` | One user/assistant message, role, original sequence, date, bounded `content` and `truncated`. Valid Studio proposals also carry `plan`. |
| `plan` | Same message with a required Studio-validated historical plan. The assistant message must belong to a completed prompt with a historical target. Only `status` and `completedSteps` are projected from plan execution. A proposal awaiting approval does not establish execution. |
| `run` | An existing task's status, kind, bounded prompt and tool receipts, plus a verified `parentReference` for a visible linked parent. A standalone run returns its stored status, kind, date and tool name. |
| `receipt` | For a task, up to 12 terminal tool events with no prompt content. For a finished standalone MCP tool run, its recorded tool and status. Absence of a matching receipt returns 404. |

Successful responses set `Cache-Control: private, no-store`. Missing authentication
or request scope returns 401. Insufficient authority returns 403. Missing, hidden,
archived, deleted and mismatched records share the same 404. Bad input returns 400.

## Personal Agent tools

Use the existing per-turn `cuemesh_automation` MCP connection. Both tools have
`readOnlyHint`. The tool result follows the existing JSON text convention.
The search arguments match HTTP. Pass the returned `reference` or `planReference`
to the read tool. Supply `seq` only when checking a known message position.
Omit `seq` when following `runReference`, `parentReference` or `receiptReference`.

```json
{"name":"search_contexts","arguments":{"q":"lighting","clientId":"maya","limit":10}}
```

```json
{"name":"read_context_record","arguments":{"reference":{"clientId":"maya","contextId":"ses_42","recordId":"msg_run_a_assistant","kind":"message"}}}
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

The existing account Store searches four sources. The same HTTP and MCP response
shape describes all of them.

| Source | Searchable text | Reference |
| --- | --- | --- |
| `messages` | User and assistant text, including plans and handoffs | Message ID plus optional verified `runReference` |
| `tasks` | Task prompt, including tasks without messages | Task ID, `kind=run` |
| `runs` | Finished MCP tool name and status | Run ID, `kind=receipt` |
| `events` | Terminal prompt tool name and status | Owning task ID, `kind=receipt` |

* `Store::search_context_history` joins the session, agent and current visibility
  rules before the final SQL limit. A match in another client or an archived
  session cannot consume a slot. Exact `run_` and `task_` ID lookups remain available.
  A canonical user message with the same prompt carries the task reference rather
  than consuming a second slot. Multiple matching tool events yield one hit per run.
* SQLite reuses `messages_fts`. Migration adds `context_text_fts`, a contentless
  FTS5 index, and `context_text_keys`, which maps stable integer keys to source IDs.
  Backfill and trigger installation are in one transaction. Inserts, updates and
  deletes maintain postings alongside their source write. The index holds no
  second copy of the source text. A scoped FTS miss falls back to literal substring
  matching, including CJK. SQLite uses the bundled FTS5 contentless-delete feature.
* PostgreSQL uses the existing worker and parameterized relational SQL for exact ID
  and sequence reads, visibility checks and receipt projection. Its search uses
  case-folded literal substrings with `strpos` across the same allowed fields.
  There is no PostgreSQL FTS5 index or BM25 ranking. Literal matching on either
  backend can scan source rows inside the database. Errors propagate to the caller.
* Search summaries are capped at 180 Unicode characters. Message and prompt content
  are capped at 4,096 characters after redaction. Tool receipts project at most
  12 completed/failed tool events in sequence order. `Store::context_tool_receipts`
  applies the terminal-event filter before limiting, so earlier streaming deltas
  cannot hide the receipt. A hit for a run with more than 12 terminal events may
  refer to a later tool outside the detail window. Parent lookup follows one link.
* Only dialogue roles are eligible. Compaction checkpoints and hidden, private,
  archived or deleted threads are excluded. Results omit raw message context,
  task options, execution paths, error payloads, private event data, tool arguments,
  raw tool responses and gateway bindings. Events with nested objects or arrays
  in place of tool names or status labels are excluded. The server masks common key-value
  secrets and suppresses excerpts with recognized credential markers, including
  bearer tokens and CueMesh credential prefixes. Free-form history can still contain private text.
  Share only references with authorized recipients.

## Local checks

```text
cargo test --offline --locked --jobs 2 --package cuemesh-persist --lib memory_fts::tests:: -- --test-threads=1
cargo test --offline --locked --jobs 2 --package cuemesh-server --lib context_recall -- --test-threads=1
```

The tests use in-memory and temporary SQLite databases, in-process Axum requests
and direct JSON-RPC calls. Fixtures cover backfill, re-migration, transaction
rollback, source updates and deletion, CJK, masking, optional and incorrect
sequences, task lineage, plans, late receipts and expired scope. They exercise
the account token middleware with colliding IDs and revocation, plus a one-item
page with more than 200 unrelated sessions. They require no listener, DCC
application, browser or external service. A live PostgreSQL server is outside
this offline suite.

## Optional local semantic recall

### Personal Agent and authenticated HTTP queries

Use the same arguments for `search_contexts` and the HTTP search route. The default
`scope=history` covers the caller's visible history. For an agent's retained
memories, use `scope=memory` and an explicit `clientId`. Omit `contextId` or supply
`memory`. The caller's authenticated account always selects the store. The
legacy memory APIs keep their existing contracts.

* `retrieval=text` is the default. Exact phrases, run and task lookups use the
  canonical store. When a local text query misses, the supplemental FTS5 index
  ranks whole identifiers, words and Chinese one- and two-character terms.
  `lexicalPending` indicates a partial index. A call advances up to 128 records
  and can schedule up to 32 further batches in the background.
* `retrieval=auto` first checks text and strong identifier or term matches.
  With an explicit `clientId`, a weak result can use one literal alternative
  from an [approved playbook](evolution.md) for that client and scope. A hit
  reports `retrieval.used=playbook` and `retrieval.revision`. If this path has
  no result, the original query can use semantic neighbors. The direct record
  route always bypasses the encoder. Use that route for a known reference.
* `retrieval=semantic` requests related messages or retained memories. An
  unavailable encoder, excluded query or empty semantic index falls back to
  text with `semanticFallback`. Run and task IDs stay on the text path.
  Search historical tool events and tasks with text. Semantic retrieval does
  not embed tool arguments, plans as executable objects or attachments.

Set the service process's `CUEMESH_RECALL_HOME` to an absolute, trusted directory
prepared using [the pinned offline setup](../tools/context_recall/README.md#reproduce-on-windows-x64).
It contains a private `venv` and a verified `model` directory. Omit the variable
to keep semantic inference off. The service reads the setting once on first use.
The interpreter is a local executable selected by the service operator. No
HTTP parameter or agent tool can supply its path or change the model.

One contained worker serves the process over private standard I/O. Its inputs
are a query and bounded passage prefixes of up to 1,024 characters. Recognized
secret-bearing passages are skipped. The worker runs only on demand, exits
after 90 seconds of inactivity and has a bounded queue and failure cooldown.
An enabled worker can process private text. Only enable it on a trusted local
installation. No client tokens or full process environment are passed to it.

Each account keeps the derived vectors in its own SQLite database. Live scope and
visibility checks apply before scoring, before saving a completed batch and when
reading details. The first request can return partial results. Inspect
`retrieval.pending`, `vectorsScored` and `semanticWindowTruncated` before treating a
miss as conclusive. Scoring covers at most 4,096 recent eligible rows. Background
work processes up to 16 rows per batch. Edits and forgetting invalidate the
corresponding index entries without waiting for a worker. The local memory
and vector paths require SQLite. PostgreSQL history keeps its text search.

See the [service benchmark](../tools/context_recall/SERVICE.md) for warm and
cold timings and measured limits of cross-language retrieval.

### Standalone context index

The standalone [reference index](../crates/cuemesh-persist/src/context_index/README.md) supports message, plan, run, receipt, memory and cross-editor records. Its native API accepts precomputed vectors. No model process starts during application or DCC startup. The [offline CPU reference encoder and benchmark](../tools/context_recall/README.md) use synthetic data. They are opt-in and require no network during inference.

Use the ordinary primary key for a known reference, then indexed text for exact words, asset names and identifiers. A caller can supply the same encoder's normalized query vector to `ContextIndex::recall` for semantic retrieval. Store passage vectors with `put_embedding` only after writing the immutable, approved record. Pass the exact same owner and a versioned model key for both operations. Never embed secrets, raw attachments or data outside the principal's scope.

The vector table shares the transactional SQLite file and uses 32-bit floats. No external database server is required. Filtering by owner, client, context and kind precedes scoring. The exact cosine pass is bounded to the most recent 4,096 records within the authorized filter. The response includes the scoring count and whether this semantic window was truncated. Full-text search is not subject to that time window. The hybrid result merges up to 50 literal matches with up to 50 vector matches by reciprocal rank. Use literal paging for exhaustive history. Removing a record removes its vectors. Different model keys and dimensions cannot mix.

This is an optional index API. The default Personal Agent HTTP and MCP routes continue to use the account's existing store and do not automatically export account history to an embedding worker. A consumer must enable indexing for its own approved data. Embedding and local query performance depend on the corpus and hardware. On the supplied synthetic fixture, keyword lookup was faster and semantic lookup recovered more of the labelled items. The benchmark is not a production SLA.
