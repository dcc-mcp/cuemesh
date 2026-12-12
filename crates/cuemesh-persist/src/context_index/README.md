# DCC Buddy context index

Import `cuemesh_persist::context_index::{ContextIndex, ContextRecord, ContextQuery}`.
`ContextIndex::open(&path)` opens a dedicated SQLite file. `open_memory()`
uses one private in-memory database. Clones share one connection. Await
`put`, `get`, `search` and `remove` on Tokio. Errors use `cuemesh_persist::PersistError`.

## Authority and references

Pass the authenticated native owner separately on every call. Keep the owner
and the database path out of untrusted requests. Only omit a client or context
filter when the caller can read across that scope. The service enforces
per-instance grants and personal-agent scheduling rights. A reference grants
no permission to read a record or operate a DCC instance.

Forward `(clientId, contextId, recordId)` and resolve it with
`get(owner, client_id, context_id, record_id)` after authorization.
Missing and out-of-partition records yield `None` from `get` and `false`
from `remove`. Supply a safe, searchable summary. Only `get` returns the
payload. The index performs no source database reads, backfill or dispatch.

## Wire limits

Both structures use camelCase and reject unknown fields. Text lengths count
UTF-8 bytes. Required text and supplied filters reject NUL and blank values.

| Field | Contract |
| --- | --- |
| `owner`, `clientId`, `contextId`, `recordId` | Each up to 256 bytes. Exact, case-sensitive, no trimming or Unicode normalization. |
| `kind` | Up to 64 bytes. Open vocabulary including `handoff`, `message`, `plan`, `task`, `run`, `receipt` and `memory`. |
| `summary` | Up to 4,096 bytes. Returned verbatim in search results. |
| `createdAt` | RFC 3339, up to 64 bytes. Stored as supplied. |
| `payload` | Any JSON value up to 65,536 bytes in compact JSON. |
| `q` | Up to 512 bytes. Trimmed literal substring of `summary`, with Unicode scalar lowercasing. |
| `before` | Exclusive signed 64-bit sequence cursor. Omit on the first page. |
| `limit` | Defaults to 25. Clamped to 1 through 100. |

`search(owner, &query)` returns `items` ordered by descending insertion
`seq`. Each item contains `seq`, `clientId`, `contextId`, `recordId`, `kind`,
`summary` and `createdAt`. Repeat the same query with `before = nextBefore`
until `nextBefore` is null. Sequences are global to this file and can have gaps.

## SQLite invariants

Use a distinct path from the account and business stores. Existing user tables
must use the `context_` prefix. File databases use WAL, FULL synchronous mode
and a five-second busy timeout. See [schema.sql](schema.sql) for the DDL.

* `context_records` uses an autoincrementing integer `seq` and a unique
  `(owner, client_id, context_id, record_id)`. Replaying identical content
  keeps its sequence. Changed content under a live key returns `Conflict`.
  Removing and inserting again issues a new sequence.
* The eight ordered indexes cover every subset of client, context and kind
  under an owner. The query binds only the filters that were supplied.
* `context_fts.rowid = context_records.seq`. The contentless FTS5 index
  contains scope tokens and one token per lowercased summary scalar. Phrase
  positions support short Chinese substrings throughout history. This uses
  more positions than word tokenization. FTS narrows candidates, and SQL
  checks the exact owner and filters again. The record and FTS insert commit
  together. A delete trigger removes the posting in the same transaction.
  Use the index API for all writes.
