# PostgreSQL persistence

To give offline workstations their own local SQLite database while a PostgreSQL-backed hub aggregates and distributes data, see [hybrid local/hub sync](hybrid-sync.md). Point workstations at the hub's HTTPS API, never directly at this database.

CueMesh uses SQLite in its configured home by default. Set `CUEMESH_DATABASE_URL`
(or pass `--database`) to a `postgresql://` or `postgres://` URI to use a
separate PostgreSQL database. A PostgreSQL startup verifies the connection and
applies versioned migrations before binding the HTTP listener.

Set the URI through the deployment's secret environment, especially for
`daemon start` or `supervise`. Use a database and schema dedicated to CueMesh.
Set the role's database search path to the CueMesh schema and use the same
schema in every instance of the service.
The service's role needs to create and update schema objects for migrations and
read and write CueMesh tables afterwards. For example, configure
`postgresql://cuemesh:ENCODED_PASSWORD@db.example.com:5432/cuemesh?sslmode=verify-full`
and then launch the service with its normal command.

```sh
cuemesh serve --mode remote --bind 0.0.0.0:7474 --dir ./manifests
```

Use `CUEMESH_TOKEN` for remote access, as with SQLite. The normal CueMesh image
can connect to a separate container, an on-prem server, or a managed instance.
For Docker, inject the configured environment and keep your CueMesh files on
a separate volume.

```sh
docker run --rm -p 127.0.0.1:7474:7474 \
  -e CUEMESH_TOKEN -e CUEMESH_DATABASE_URL \
  -e CUEMESH_POSTGRES_POOL_SIZE=4 \
  -v cuemesh-runtime:/var/lib/cuemesh \
  "$CUEMESH_IMAGE"
```

## Direct upgrades from older releases

Stop all writers and back up the database and CueMesh home. Start the new
service on the same database. No intermediate binaries are needed. For the
primary store, SQLite uses `PRAGMA user_version` (zero for legacy files) and
PostgreSQL uses `cuemesh_schema_migrations`. Each backend locks the database
or schema, runs pending steps in order and commits them together. After a
failure, correct the cause and restart. A newer schema or a gap in PostgreSQL
history stops startup. Use a compatible binary or restore a consistent backup.
Older SQLite builds without this check cannot enforce downgrade protection.

SQLite completes its versioned steps before feature migrations run. On every
start it verifies that the subscription revision counter covers all active
subscriptions. If the counter is missing or behind after a partial restore,
recover a consistent snapshot instead of resetting the counter or editing
the schema version.

The CLI migrates before binding and publishes its endpoint only after sync
configuration succeeds. Embedded `serve` and `serve_until` use the same
startup sequence with a listener supplied by the host. An already pending
shutdown skips migration. If shutdown arrives during an upgrade, an embedded
host waits for the database operation to finish before returning without
starting workers. Hosts using the synchronous `router` alone must await
`store.migrate()` first. Isolated account databases upgrade on first open.
These steps leave manifests, personal files and external client databases in place.

### Rollback and recovery

A binary rollback does not reverse migrations. Never run different versions
against one writable database. Even if an old binary reads recent messages,
it can change data or omit newer records. Keep the upgraded home and database
intact and take a second snapshot before testing recovery.

1. Stop all services, supervisors and embedded writers. Keep credentials and
   outbound jobs isolated while checking a restored copy.
2. Restore the [pre-upgrade SQLite snapshot](inbox-and-settings.md#backup-and-restore)
   with `cuemesh backup restore --from before.cuemesh.sqlite --home ./recovery`.
   Use a new directory. For PostgreSQL, restore to a separate database.
3. Point the matching binary at the recovered home and check the database URL
   and manifest paths before starting. Verify sessions, pending work and
   external receipts before reconnecting. Post-snapshot writes remain in the
   upgraded database and must be reconciled separately. Restoring a snapshot
   cannot undo external actions. Check queued jobs for duplicate effects.

To exercise the SQLite boundary with synthetic data, run
`python tests/e2e/migration-roundtrip.py --legacy <v0.8.0-cli> --current <new-cli>`.
It tests session and message retention on separate restores, including a
legacy write on a disposable copy and byte-for-byte rejection of a future schema.
With a v0.12.0 legacy CLI, add `--with-issues` to verify the original issue ID
and comments after upgrade, separate restore and reopening with the new CLI.
Older clients reading the original settings document can miss later issue
edits once issue storage has moved to indexed tables.

## Connection budget

`CUEMESH_POSTGRES_POOL_SIZE` accepts an integer from 1 through 32 and defaults
to 4 per CueMesh service process. SQLite continues to use its local connection.
PostgreSQL opens the configured pool during startup and applies migrations
before listening. Each connection can run one operation at a time. A shared
queue holds up to 64 pending operations, and further callers wait for space.
Allocate enough database client slots for the pool size multiplied by the
number of CueMesh service processes, with capacity left for migrations and
administration. Start with the default and measure query and lock wait times
before raising it.

## TLS and failures

The default PostgreSQL mode requires TLS and checks the server certificate and
hostname using the platform trust store. Explicit `sslmode=require` and
`sslmode=verify-full` use the same checks. Add `sslrootcert=/mounted/ca.pem`
for a private CA. Explicit `sslmode=prefer` permits a plaintext connection
when the server does not offer TLS. Use `sslmode=disable` only for an
isolated development or test database.

CueMesh reports a redacted PostgreSQL failure and exits when the selected
backend cannot connect or migrate. The daemon state identifies the backend
without writing the connection URI. The supervisor passes it through the
service environment, and CueMesh removes it from spawned agent processes.
Workers reconnect closed database sessions for subsequent operations. An
operation interrupted by a disconnect can return an error and is never replayed
by the pool. Use the normal request idempotency key when retrying supported
operations after an uncertain outcome.

## Storage and recovery

The PostgreSQL schema stores sessions, messages, events, run/task history,
settings, Inbox, Bot schedules, Work and Work artifact versions. Write
transactions take one transaction-level CueMesh advisory lock per schema,
across every pool and service instance. That serializes migrations, single
statement writes, event and Inbox cursor allocation, revisioned updates,
deduplication, and queue and schedule admission. Claiming a task also recovers
expired leases, which can write events, and checks blockers across tasks sharing
a session or team instance. Row locking on the selected task alone would let
two claimers select different queued rows for the same session before either
running state is visible. Reads use independent connections. A burst of
writers can occupy the whole pool waiting on the schema lock, so larger pools
can improve read overlap while write throughput remains bounded by lock hold
time. An expired lease fences the old worker's database writes; it does not
prove a provider stopped. A prompt that expired before its dispatch marker
can still follow its retry policy. After `prompt.started`, an unconfirmed
outcome [requires reconciliation](activity-and-recall.md#desktop-restart-sequence)
instead of automatic re-dispatch. Other external side effects still need their
own idempotency. Keep service clocks synchronized for lease expiry and schedules.

Per-instance runtime files and Cuefiles stay on disk. Coordinate those files
and upstream integrations separately if you run several instances. The queue
and schedule checks cover database dispatch, while process-local resources
such as live ACP worker connections remain tied to their originating service.
Keep the same manifests and authorization configuration when restarting a
service against the same database.

The CueMesh snapshot/restore API uses the SQLite file format. For PostgreSQL,
use your database backup tooling, such as `pg_dump` or managed snapshots,
along with separate backups of the Cuefiles and any required local files.
Existing SQLite files retain their own data. Selecting a PostgreSQL URI starts
with the records in that database.

## Integration check

Build the normal CueMesh image, then run the same integration recipe used by CI.

```sh
docker build -f Containerfile -t cuemesh-pg-check .
CUEMESH_E2E_IMAGE=cuemesh-pg-check node tests/e2e/postgres.mjs
```

Set `CONTAINER_ENGINE=podman` to run the same recipe with Podman. It starts the
app image and a pinned PostgreSQL 16 image on an isolated network with disposable
storage and credentials. It verifies the configured and default connection
counts, overlapping reads, queue dispatch, and recovery.


### Upgrading task workers

Stop existing CueMesh processes for the database before enabling the lease
generation migration. Start the new version against the same database. Each
claim gets a new generation, including a deferred task reclaimed by the same
worker. Only the current claim can renew, checkpoint or finish the task. Existing
tasks keep their IDs. An old failed/cancelled terminal receipt is **not** proof that the provider took no action. Before re-enabling a legacy workspace, inspect historical failed/cancelled prompts that crossed `prompt.started` and compare them with actual upstream receipts. This migration does not retroactively reconcile historical operations. Do not run old and new scheduler versions against this database at the same time.
