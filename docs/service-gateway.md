# Service gateway v1

An app key selects one account, tenant and workspace. Bind the names an app uses to concrete service connections. Both native routes and capability calls use the same authorization, session pins, audit and attempt accounting. This feature requires a build containing the gateway changes. The original 0.12.0 binary only has the earlier catalog and runtime paths.

[中文接入手册与回环测试](extension-cookbook.zh-CN.md)

## Configure once

Start from [routes.json](../examples/gateway/routes.json). Keep a private copy outside the checkout. Set `CUEMESH_GATEWAY_FILE` to its absolute path **before starting CueMesh**. Generate a different key for every app. A local client shell can prepare one with the following PowerShell 7 commands.

```powershell
$env:CUEMESH_APP_KEY = 'cmgw_' + [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
[Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($env:CUEMESH_APP_KEY))).ToLowerInvariant()
```

Copy only the digest into `key_sha256`. The repeated digits in the sample are inert. Provision upstream secrets separately on the service host, never in client code. Use a protected CueMesh listener with a separate owner token. Keep the registry private and replace it atomically. Each request reads at most 256 KiB plus an overflow byte. Deleting a binding or rotating a digest stops new requests. An in-flight call keeps its snapshot.

| App | Workspace | Alias | Instance | Access |
| --- | --- | --- | --- | --- |
| studio-bot | studio | production | fpt-studio | ShotGrid project 42, list and get |
| studio-bot | studio | issues | multica-lan | Self-hosted plugin v1, get and approved comment |
| cloud-bot | cloud | issues | multica-cloud | Hosted plugin v1, get only |

The origin is a canonical HTTPS origin without a path, query, fragment, credentials or trailing slash. HTTP requires literal loopback. Replace the example ShotGrid site and internal domain. `secret_ref` selects an account secret or environment reference through CueMesh's existing account policy. Use distinct credentials per trust domain. Scope the installation token to the configured workspace and the ShotGrid bearer access token to the configured project. Rotate expiring tokens outside this service.

## Use the app credential

```sh
CUE=http://127.0.0.1:7474
curl -fsS "$CUE/v1/services" -H "Authorization: Bearer $CUEMESH_APP_KEY"
curl -fsS "$CUE/v1/services/issues/work.get" -H "Authorization: Bearer $CUEMESH_APP_KEY" -H 'Content-Type: application/json' -H 'X-CueMesh-Session: task-17' -d '{"id":"ART-1"}'
curl -fsS "$CUE/v1/services/production/work.list" -H "Authorization: Bearer $CUEMESH_APP_KEY" -H 'Content-Type: application/json' -d '{}'
```

`GET /v1/services` lists the app's granted aliases, connections, versions and operations. `POST /v1/services/{alias}/{capability}` accepts a JSON object. Use the returned connection alongside any object ID. No shared object cache or vendor cursor is maintained. A session ID is opaque and scoped by account, tenant, workspace, app and alias. Send `X-CueMesh-Session` to pin the connection across calls and restarts. Changed destinations return 409. Start a new conversation after reviewing the new destination. Without a session, new reads use the current binding. Duplicate aliases, IDs and digests invalidate the file. Unsupported operations return 501, ungranted operations 403, unknown aliases 404. No failover, redirects or automatic upstream retries. Native and plugin requests use fixed routes, 5 s connect timeout, 20 s non-model HTTP deadline and 2 MiB non-model response limit. Models use a 120 s deadline.

## Native and common tracker operations

| Provider | Allowed native method and path after base URL | Common result |
| --- | --- | --- |
| [Multica Public API v1](https://github.com/multica-ai/multica/blob/main/server/pkg/publicapi/v1/openapi.yaml) | GET `/v1/issues/{issue_ref}` with base `$CUE/native/issues` | `work.get` accepts a UUID or identifier. Maps id, title, status and identifier after checking workspace and identity. |
| [Autodesk Flow Production Tracking REST](https://developers.shotgridsoftware.com/rest-api/) | GET `/api/v1/entity/tasks` with base `$CUE/native/production` | `work.list` accepts an empty object. `work.get` accepts a numeric task ID as a string. Maps content to title and sg_status_list to status. |

Native reads return the supplier JSON with CueMesh authentication and sanitized errors. Additional query parameters and methods are excluded. ShotGrid uses [project filtering](https://www.autodesk.com/support/technical/article/caas/sfdcarticles/REST-API-HTTP-Error-500.html), requests the project relationship and checks every returned project. The first page is limited to 50 tasks. Multica requires the installation API at the declared origin, including on self-hosted deployments. Its contract has no issue list route. Status codes remain vendor values. No vendor login or production calls were used to test these adapters.

### Write safely

For `POST /v1/services/issues/work.comment` send `Idempotency-Key` and a JSON object such as `{"connection":"multica-lan","id":"ART-1","content":"Ready for review"}`. CueMesh applies policy and returns HTTP 202 with an approval ID. An authorized reviewer checks the request and decides via the existing `POST /api/v1/approvals/{id}` with `{"decision":"allow","decided_by":"reviewer"}`. Retry the **same** request with `X-CueMesh-Approval` and the same key. The approval binds payload, operation, scope, session and exact connection. A durable single-use claim precedes the workspace check and comment POST by UUID. A timeout, failure or crash after admission requires manual reconciliation. Reusing the key returns 409. Do not automatically generate a replacement key. The app credential alone cannot decide an approval.

## Extend without a new CueMesh binary

1. Implement `POST /v1/invoke`. Try the [Python service](../examples/gateway/plugin.py) with an independent `SAMPLE_PLUGIN_KEY` in the plugin and CueMesh environments. Run `python examples/gateway/plugin.py` on the service machine.
2. Register a connection with protocol `plugin`, version `"1"`, an origin, an environment secret reference and namespaced read `operations`, for example `["echo.read"]`. Bind a subset under the app's alias. No special vendor registration is required.
3. Read `/v1/services`, then POST `{"text":"hello"}` to `/v1/services/sample/echo.read`. Expect `{"echo":"hello"}`. The [wire schema](../examples/gateway/plugin.schema.json) describes the two JSON envelopes. Use opaque scope and optional session together for partitioning. Validate the independent service bearer. Restrict downstream credentials to the operations the plugin actually needs.
4. Put mutating operations in `writes` only. Clients must also supply `X-CueMesh-Connection` with the selected instance ID. The same approval and admission mechanism applies. The plugin receives a scoped `idempotency_key` to persist before its side effect. Disconnect closes the HTTP exchange. The plugin must handle cancellation and reconcile incomplete operations. HTTP 404 and 429 survive; other upstream failures become sanitized gateway errors. Never return secrets or exception text. CueMesh cannot enforce honesty inside third-party code.
5. Run `vx cargo test -p cuemesh-server --lib gateway::tests`. The live registration test introduces a new capability after startup. Use `vx cargo run -p cuemesh-server --example gateway_client` with the sample app key for the Rust caller.

## Test a new plugin

To run a full loopback test from a checkout, build the service and Rust example first. The script starts a temporary server with an empty registry, stages and activates a [pinned package](plugin-packages.md) with a random capability while the server runs, verifies a granted read with doctor, calls it from both languages, revokes it and rolls back.

```sh
vx cargo build -p cuemesh-cli
vx cargo build -p cuemesh-server --example gateway_client
vx python -B examples/gateway/smoke.py
```

## Existing runtime paths

Protocol `local`, version `"1"` binds a default-account agent or registered tracker ID as `target`. It supports `agent.prompt` (session, request_id, prompt), `tools.list` (server_id for fixed DCC MCP endpoints), `external.providers` (metadata only) and `work.list` (bounded limit). Grant each explicitly. Local ACP including WorkBuddy uses the managed session and run path with local login. Keep runtime access restricted to trusted operators. Model access alone grants no shell, transcript or DCC execution. Set `internal_chat: true` only for an explicitly matched Super Agent app using an OpenAI chat binding.

For native model clients see [model protocols](model-gateway.md). For surface isolation see [Super Agent](super-agent.md). For external memory and usage see [memory](memory-providers.md) and [accounting](usage-analytics.md).
