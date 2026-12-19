# Issue storage and pagination

The issue API uses `issue_records` for independently serialized records and
indexed columns for status, project, kind, parent links and page ordering.
Comments and public binding fields stay inside their owning record; searchable
binding, label and text values are projected into `issue_terms` in the same
transaction. Mutations load only the target and any parent or external binding
needed for resolution, and commit only changed records with a revision check.
The existing 500-record retention policy remains in effect.

At startup, SQLite and PostgreSQL migrate `issues:v1:records` once, atomically,
preserving identifiers, sequence allocation and nested fields. A completed
migration never reimports the historical settings document. The old document
is retained for recovery, but is no longer authoritative or updated. Use a
database backup when downgrading; an older binary cannot read subsequent issue
changes from that historical document. Invalid legacy data aborts migration
instead of being replaced with an empty collection.

`GET /api/v1/issues` keeps its existing fields and adds `total` and
`next_cursor`. `counts_by_status` and `total` describe the full filtered result
before pagination. `projects` preserves the global project navigation facets.
Pass the opaque `next_cursor` string back
as the URL-encoded `cursor` parameter with the same filters to continue after
the last `(updated_at, key)` tuple. An absent cursor starts a new listing;
a null next cursor marks the last page. Each request has a consistent database
snapshot; edits between requests may move records across page boundaries.

Detail hydration reads the record, its children and pending approvals within
one read transaction. Approval membership uses indexed direct session bindings
and external binding links maintained when issues or approvals are written.
The response contains at most 100 pending approvals, ordered by creation time
and identifier descending. External summary matching preserves the original
case-sensitive literal substring semantics and performs no summary scan on
the detail read path.
