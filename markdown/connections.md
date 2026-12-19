# Three tracker connections

A studio has a ShotGrid production project and two issue systems. Keep the same business alias in client code when two workspaces use different deployments. Provision a distinct app key for each workspace.

| App context | Alias | Authorized target |
| --- | --- | --- |
| Studio | `production` | Autodesk Flow Production Tracking (ShotGrid), one project |
| Studio | `issues` | Multica, self-hosted workspace |
| Cloud | `issues` | Multica, hosted workspace |

See the [exact registry](./contracts.md) and [gateway configuration](./service-gateway.md) for the sample IDs and credential references. The two Multica bindings reuse one adapter. Each connection owns its origin, API version, target workspace and credential reference.

## Native reads

Keep the supplier path after `/native/{alias}`. Use the CueMesh app credential. These examples assume the studio grants both reads. Substitute an issue reference owned by that workspace.

```sh
curl --fail-with-body -sS "$CUE/native/issues/v1/issues/MUL-1" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY"
curl --fail-with-body -sS "$CUE/native/production/api/v1/entity/tasks" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY"
```

The server selects the upstream and applies the connection's scope. You cannot supply an arbitrary vendor method, URL or filter. Clients that require extra query parameters or custom headers must first check [compatibility](./compatibility.md).

## One operation, two systems

Use `work.get` for a Multica issue and `work.list` to find tasks in the ShotGrid project. Then call `work.get` on `production` with a returned task ID as a string, for example `{"id":"42"}`.

```sh
curl --fail-with-body -sS "$CUE/v1/services/issues/work.get" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY" \
  -H 'Content-Type: application/json' -d '{"id":"MUL-1"}'
curl --fail-with-body -sS "$CUE/v1/services/production/work.list" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY" \
  -H 'Content-Type: application/json' -d '{}'
```

Compare the normalized fields in the [service guide](./service-gateway.md) before porting a workflow. For example, a comment grant on one Multica binding gives no write access to ShotGrid.

## Verify rebinding locally

1. Start with two isolated test upstreams. Give both a test issue with the same reference and distinct titles. Make a read under each app key and confirm the two titles and connection IDs differ.
2. Send `X-CueMesh-Session: review-42` on a studio read. Keep sending that header for the same logical conversation.
3. Have the operator change the binding to another test target. The pinned request should fail with `409`. Re-discover the alias and confirm the new target before starting a new session.
4. Revoke the grant. The old session must lose access. Disconnect the self-hosted fixture and check that the hosted fixture receives no fallback traffic.

Scope any local cache, cursor and object reference to the app, workspace and resolved connection. Discard them when the target changes. Reconcile an uncertain write at the original target before attempting another change.

