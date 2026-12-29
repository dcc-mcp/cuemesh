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
  is available; actual unregister and grant revocation are not implemented.

A mutation requires an idempotency key. This fixture validates the envelope and
revision preconditions only; it does not yet provide atomic replay, durable
store, HTTP routes, CLI, SDK binding or `sa_app` tool. Production writes must
reuse the existing service's persistence and conflict/receipt mechanism;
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
surface migration (#273). Build durable registration/binding records in the
existing store before exposing routes, including scoped CRUD, idempotency and
authorization tests. Then exercise a real private program through a supervised
provider and verified readback without Desktop. Rez/VX and product UI are
optional providers/consumers, not prerequisites for the generic kernel.
The current candidate includes no provider wire execution, package discovery,
launch, installation, cross-node dispatch, or live native application test.
