# Local services through the CueMesh gateway

Follow [service gateway setup](./service-gateway.md) to create a private routes file
and an app key. Use a dedicated app for each trust boundary. Only the
`default` account can bind local services. The key grants **all** the operations
on that app, so keep it on a trusted host and authenticate end users separately.

## Bind an existing runtime

Install a [WorkBuddy Code manifest](https://github.com/dcc-mcp/cuemesh/blob/main/examples/integrations/workbuddy/cuemesh.yaml)
on the service host, set `CUEMESH_WORKSPACE` to an approved directory and sign in
locally. To use a model instead, set `target` to an enabled `model-api` agent ID.
CueMesh resolves both manifest agents and projected custom runtimes. A local
connection may call a cloud model or CLI. Review where each runtime sends data.

Add this entry to `connections` in the [example](../routes.json).

```json
{"id":"artist-runtime","protocol":"local","version":"1","target":"workbuddy"}
```

Add this grant to the intended app's `bindings`.

```json
{"alias":"assistant","connection":"artist-runtime","capabilities":["agent.prompt","external.providers"]}
```

Use a stable opaque session name for each authorized conversation. Generate a
new request ID per turn and keep it for retries. Use the same session name for
the header and JSON field. The header pins the gateway connection. The required
body field selects the local conversation within the app and alias.

```sh
curl -fsS "$CUE/v1/services/assistant/agent.prompt" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY" \
  -H 'Content-Type: application/json' -H 'X-CueMesh-Session: thread-42' \
  -d '{"session":"thread-42","request_id":"turn-1","prompt":"Explain the naming convention."}'
```

The synchronous result contains `session_id`, `run_id` and `output`. The service
owner can inspect the usual session events and approval queue. Session and run
IDs convey no authorization. The app cannot supply a native session ID to resume,
run options, approval decisions, permission modes, file paths or runtime URLs.

## Local v1 operations

All operations use `POST /v1/services/{alias}/{capability}` with a JSON object.
Declare each capability explicitly on its binding. Unknown fields are rejected.

| Capability | Configured target | Input and result |
| --- | --- | --- |
| `agent.prompt` | Managed stdio ACP or model agent | As above. Prompt must be nonblank and at most 256 KiB. Session and request IDs use 1–128 ASCII letters, digits, periods, hyphens or underscores, excluding `.` and `..`. |
| `external.providers` | Enabled agent | `{}` returns `providers` from the external session registry. Capabilities describe each provider. No home directory probes, paths, transcripts or resume rights. |
| `tools.list` | DCC Buddy agent with a declared, enabled MCP binding | `{"server_id":"scene"}` returns `agent_id`, `server_id` and the existing `tools` discovery result. Check `tools.complete` before assuming completeness. No tool execution. |
| `work.list` | Registered outbound or bidirectional work tracker | `{"limit":10}` returns `tracker_id`, `driver`, `count` and normalized `items`. Default 30, range 1–100. No user filters, private session joins, local folders, arbitrary URLs or writes. |

For a tracker use a separate connection and alias. An example runtime registry
entry for a controlled TAPD-compatible **fixture** is shown below. Register the
YAML under the configured runtime directory, then use `target` equal to
`story-board`. The server makes a GET to `/stories?workspace_id=123&limit=10`
for the request above. The fixture can return `{"data":[{"id":7,"title":"Rig"}]}`.
For a real deployment use its supported HTTPS authentication and response
format. The existing generic issue normalizer expects flat rows.

```yaml
id: story-board
name: Story board
kind: work-tracker
direction: outbound
config:
  driver: tapd
  base_url: http://127.0.0.1:9088
  workspace_id: "123"
```

The adapter allows the existing HTTP drivers for TAPD, Jira, GitHub,
Kitsu, AYON, ftrack and generic items. Configure a fixed base URL. Only loopback
IP literals may use HTTP without credentials. Credential references require HTTPS
and a resolvable environment variable. Restrict the upstream identity to the
intended workspace and project. HTTP list reads enforce a 2 MiB limit while
streaming. Oversized bodies, invalid JSON and unrecognized list shapes return
502 before normalization or session lookup. Empty arrays are valid.

Local `work.list` rejects Multica (501). Use the workspace-scoped
[Multica connection](./service-gateway.md) with `work.get` or native
`GET /native/{alias}/v1/issues/{issue_ref}`. The plugin API has no issue list
route. Use the versioned ShotGrid connection for native ShotGrid operations.
Dynamic first-instance FPT lookup, CLI execution and unknown drivers are excluded.

## Isolation, changes and failure

- The gateway supplies account, tenant, workspace, app and alias scope. Each
  local session has a distinct derived agent ID for CueMesh history, personal
  context and diary storage. The host account remains the owner. The CLI's OS
  user, files, login and provider-side state can still be shared. Only grant
  prompts to trusted applications and review the operator-defined CLI command.
- A revision-checked checkpoint pins the agent manifest and resolved destination
  per conversation. The scheduler checks the projection again during execution.
  Disabled, deleted or changed runtimes cannot resume the old session. A changed
  target returns 409 on a conflicting pin. Reauthorize and start a new session.
  Tracker pins apply to a scope and tool pins to a scope and server ID. Use a new
  alias for an intentional destination change. Pinning covers configuration,
  leaving executable integrity and credential rotation to the operator.
- The scheduler admits one attempt per run. Identical request IDs and inputs in
  the same session replay the original run. Changing the prompt for that key
  returns 409. The usual ACP approval flow remains active and implicit permission
  selection is disabled. The local gateway deadline is 120 seconds. If the
  admitting request disconnects, CueMesh asks the scheduler to cancel the run
  and clears pending approvals. Dropping a duplicate waiter does not cancel it.
  Already dispatched effects may require reconciliation. Check the original
  run before retrying. No alternate runtime is selected.
- Run `vx cargo test -p cuemesh-server --lib gateway::local::tests` for isolated
  loopback fixtures, SQLite restart, concurrent replay, projection and revocation.
  These tests do not start WorkBuddy or contact a real DCC host.
