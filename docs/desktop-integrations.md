# Desktop integration directory v1

Use [desktop.json](../examples/gateway/desktop.json) as a private `CUEMESH_GATEWAY_FILE` template. Follow [service gateway setup](service-gateway.md) to set a separate `cmgw_` app key and its digest. Keep the owner credential and upstream credentials out of Desktop. All requests use `Authorization: Bearer <app-key>`. For local testing substitute loopback fixtures before dispatch. This example illustrates a single app explicitly authorized for both issue deployments.

## Discover and select

Require `gateway_version: 1` at the top level and check the per-connection version independently. `writes` lists the granted operations requiring owner approval. `dependency_missing` indicates that GitHub CLI is missing. Core HTTP connections require no Python or Node runtime.

`GET /v1/services` or `GET /v1/services?q=monica` returns a filtered directory. Search is case-insensitive substring matching on display name, aliases, protocol, category, connection ID and granted capabilities. Maximum 128 bytes. No network probe, extra sign-in, or MCP registry search occurs. Merge this list as a separate source in the host. Keep existing plugin and MCP search.

```json
{"object":"list","gateway_version":1,"has_more":false,"data":[{"alias":"issues","connection":"multica-lan","name":"Multica Internal","aliases":["Multica","Monica"],"category":"work","protocol":"multica","version":"v1","capabilities":["work.get"],"writes":[],"status":"configured","available":null}]}
```

Bind locally to the **alias and connection ID** under the current app identity. Send both the app key and `X-CueMesh-Connection: multica-lan` to reject a changed binding with 409. Select one row explicitly. Never choose the first search result automatically. `configured` means the configuration exists, `authorization_required` means a required referenced secret is absent. Availability is unknown (`null`) until a read succeeds. Revalidate on each use. No cached success or endpoint URL appears in discovery. GitHub uses existing credentials on demand. An absent or revoked binding returns 404 or 403. Reload the list after 401, 403, 404, 409 or 503. Remove a binding or rotate the app key in the operator file to revoke it. There is no client-side administrative API.

## Read one connection

The Desktop-enabled gateway build exposes `GET /v1/services/{alias}/{capability}/usage`.
Send the application key and required `X-CueMesh-Connection`. The server resolves
the current grant again and returns only `connection` and `summary`, scoped to
the exact account, tenant, workspace, app, operation and service. This endpoint
accepts no query parameters. It excludes external reports and never returns
event bodies or broader account records. A usage lookup does not create a
billable attempt. Older standalone builds can return 404. Do not repeat the
original operation to recover a missing summary.

All examples use `POST /v1/services/{alias}/{capability}` and `Content-Type: application/json`.

| Alias | Grant | JSON input | Successful result |
| --- | --- | --- | --- |
| magpie | models.list | `{}` | `{"data":[{"id":"magpie","object":"model"}]}` after the bound model appears in upstream /v1/models |
| issues | work.get | `{"id":"ART-1"}` | connection, id, identifier, title and status from the internal plugin installation |
| cloud-issues | work.get | `{"id":"ART-1"}` | Same fields from the hosted installation |
| github | github.pulls.list | `{}` | `{"items":[{"number":1,"title":"Example","state":"open"}]}` |

For GitHub the operator pins one public GitHub host repository. The default account uses the existing authorization chain and local GitHub CLI. Read only. No OAuth initiation, remote mutation, arbitrary GraphQL or caller-provided repository. Other plugin capabilities can be published through the same directory using the [service plugin protocol](service-gateway.md).
