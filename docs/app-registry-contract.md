# Installed application registration contract (initial candidate)

This is the first narrow contract slice for #297. It is distinct from installed
extensions, runtime manifests, gateway application keys and session-scoped MCP
Apps. An application is an independent interactive program, job or service.
Its capabilities can include operations offered by a verified provider; each
in-process algorithm or SDK function is not a separate application.

Use the existing account-local harness for resolver selection and lifecycle.
The scheduler remains agnostic to the provider's implementation. This module
does **not** introduce a second registry, provider loader or scheduler.

## Registration metadata

The candidate boundary parser in
`cuemesh_core::app_registry_contract::AppMutation::parse` accepts:

```json
{
  "contract": "cuemesh.app-registry.v1",
  "idempotency_key": "register-editor-1",
  "action": {
    "action": "register",
    "definition": {
      "name": "Private editor",
      "aliases": ["editor"],
      "tags": ["studio"],
      "kind": "interactive",
      "declared_capabilities": ["scene.inspect"],
      "resolver_provider": "studio.resolve"
    }
  }
}
```

The service derives the tenant, authenticated account, workspace, project and
resolved execution node. An alias is never the authority; resolve it to a stable
application ID in the authorized scope. Names/aliases match by trimming and
Unicode lowercase. Ambiguity reports sorted candidate IDs, not arbitrary
selection. The candidate alias-conflict guard compares scoped rows and ignores
only the same stable ID on replacement. Idempotency and alias conflicts across
records are storage concerns:
the service must check them in the same authorized transaction.

The candidate contract supports three distinct write actions:

- `register`: metadata; service supplies a fresh stable ID and starts revision 1.
- `replace`: complete replacement metadata, `app_id` and positive
  `expected_revision`. A successful replacement retains the ID and scope and
  increments the revision.
- `unregister`: `app_id` and positive `expected_revision`. The current-row guard
  is available. The internal store slice below removes metadata; AppGrant
  revocation is not implemented.

A mutation requires an idempotency key. The core fixture validates the envelope and
revision preconditions; the internal store slice below supplies atomic replay and
durable metadata. There are no HTTP routes, CLI, SDK binding or `sa_app` tool.
Writes reuse the existing service's persistence and conflict/receipt mechanism;
identical requests replay the receipt and conflicting payloads reject. IDs
must not be recycled after unregister. Unregister must not uninstall, launch,
or terminate user-owned processes.

The portable descriptor contains no executable or profile paths, credential
fields, environment values, grants, install operations or verified capability
claims. A node provider's separate trusted binding will hold an opaque
reference to local configuration and executable identity. An agent-visible
metadata record is not equivalent to an installed, trusted or ready app.
Declarations do not authorize or verify operations. Unknown fields and old
contract IDs reject; do not use legacy fallback or infer a path from the
controller's working directory.

## Provider selection

`AppResolverSelection` uses the existing
`HarnessKernel::bind_provider` / `verify_provider_binding` seam. The caller
supplies the already authenticated scope, its account/node-local harness,
current row and resolver seam. Selection requires the exact declared provider
ID; disabled, removed, replaced or changed providers invalidate old selections.
Changing registration revision invalidates them too. A selection is an
in-process lifecycle guard, **not** authorization, executable identity, an
installation plan or a receipt of capability execution.

This includes real harness tests, but does not advertise any live app capability.
Before exposing an executable action, the service must combine the existing
deployment policy/approvals with project/node-specific AppGrant, verified
provider contract and output evidence. The selected provider alone cannot mint
a grant, cause an install, or widen an authorized scope.

The next slice depends on the coordinated extension contract (#274) and host
surface migration (#273). The internal metadata slice below supplies scoped
CRUD/idempotency. Before
exposing routes, add authorized physical binding and grant records plus
admission/readback tests. Then exercise a real private program through a supervised
provider and verified readback without Desktop. Rez/VX and product UI are
optional providers/consumers, not prerequisites for the generic kernel.
The current candidate includes no provider wire execution, package discovery,
launch, installation, cross-node dispatch, or live native application test.

## Internal durable metadata slice

The existing account-private `cuemesh-persist::Store` now has internal methods
`app_registration`, `app_registrations` and `mutate_app_registration`. These are
not externally registered services or a new independent store. Both SQLite and
PostgreSQL use the same relational implementation. App records and mutation
receipts use two indexed relations in the existing database, installed through
append-only versioned migrations; the PostgreSQL tenant guard and SQLite
import manifest include both relations. Do not apply the candidate migration to
user databases before a compatible release and rollback plan; older binaries
can reject a newer database schema.

The authenticated service must derive the exact scope and its account-private
store. The existing quota subject's account fence refuses accidental
cross-account access; it does not confer project/node or app permissions.
The record key covers all five scope components. Pagination uses the stable ID
as cursor and accepts a page size of 1–100. App IDs are supplied by the service
for a new register and reserved by the metadata row even after unregister.
The metadata tombstone removes the live descriptor and receipt snapshots
remain available for retry.

The mutation receipt is keyed by scope, authenticated subject and idempotency
key. Under the existing store's write reservation (SQLite BEGIN IMMEDIATE,
PostgreSQL schema advisory lock), the implementation checks any existing
receipt fingerprint, performs the revision/alias-checked write and commits its
receipt together. An identical retry returns the first snapshot, even after
an app changes or is unregistered; it cannot allocate another app. A different
payload under the same key conflicts. A failed mutation/receipt transaction
commits neither. Registration and alias uniqueness are scoped; the shared
core contract defines alias normalization independent of database collation.

This is an internal persistence slice: grants, actual node-local physical
bindings, executable identity, provider verification, installation/launch,
event delivery and service admission are intentionally absent. Unregister
only removes active metadata; when grants are introduced their revocations
must be included in the same transaction. Do not connect an untrusted caller
to these methods or infer permission from the existence of a record. The
coordinated #274/#273 cutover and authenticated admission remain mandatory
before exposing the registry publicly.

The integration tests use independent temporary SQLite handles and reopen,
scope and subject isolation, stale revisions, alias conflicts, receipt replay
and rollback injection. The PostgreSQL contract test is ignored unless a
disposable non-bypass schema is provided; its migration and RLS/import behavior
must pass the real database gate before release.
