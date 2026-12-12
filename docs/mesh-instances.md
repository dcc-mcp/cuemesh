# Local and remote CueMesh services

Run one shared service for a workstation user by default. DCC Buddy, the CLI
and DCC panels can share the listener. Separate accounts on that listener
have independent stores. A remote connection is another client connection,
so selecting a remote node does not start another local daemon.

| Identity | Lifetime and use |
| --- | --- |
| `CUEMESH_HOME` | Local service directory. The default is `~/.cuemesh`. Use distinct homes, workspaces and stores for deliberately separate services. |
| `tenant_id` | Routing namespace. A non-default account is bound to its account ID. |
| `node_id` | Logical workstation in a tenant. Keep its personal workspace across restarts. A tenant can have multiple nodes on one physical machine. |
| `instance_id` on a mesh node | One running CueMesh service. A restart changes the ID. It is absent for offline or older peers. |
| DCC `instance_id` | The application session registered with the DCC gateway. Obtain this separately from the selected service. |

Node IDs identify logical deployments. Hostnames and tags
can be shared. An instance ID provides a freshness check. Authentication and
authorization still come from the service credentials.

## Connect locally

Use `cuemesh daemon start` for a shared background service, or let an embedding
host own the listener. A publisher holds `run/cuemesh.service.lock` until shutdown
and publishes the [discovery record](desktop-integration.md#discovery-record).
Clients verify the PID and, when present, the service instance ID. An explicit
home without a verified record fails closed. The default port is only a
compatibility probe for the default home when no record exists.

Separate OS users retain their own default homes. For multiple OS users who
need a common service, run one managed deployment with account credentials
and connect to that explicit address. Keep private test or per-grant
listeners outside shared discovery.

## Select a remote node

Configure the workstation with `PUT /api/v1/relay/config` as its owner. Set
`relay_url` to the hub, provision the relay credential privately, and configure
`tenant_id`, `alias`, and `enabled`. By default CueMesh generates a node ID
in the personal workspace. To register a second deployment, give it its own
workspace and optionally set `node_id_override`. An empty override restores the
generated ID. Tenant and node names accept up to 80 ASCII letters, numbers,
hyphens and underscores. Use HTTPS for remote connections.

The first active registration for a (tenant, node) pair keeps its tunnel.
A competing registration must wait for disconnection or use another node ID.
Independent tenants can reuse the same ID. Relay links use
`/r/t/{tenant_id}/{node_id}` for named tenants and `/r/{node_id}` for the
default tenant. The destination still requires its own credentials.

The instance owner can choose a namespace using the HTTP header
`x-cuemesh-tenant-id` or the MCP argument `tenant_id`. A non-default account
always sees its own namespace. Managing the hub, changing relay configuration
and forcing reconnects are owner operations.

## Dispatch

| HTTP | MCP | Python |
| --- | --- | --- |
| `GET /api/v1/mesh/nodes` | `mesh_list_nodes` | `mesh_nodes()` |
| `POST /api/v1/mesh/dispatch` | `mesh_delegate` | `mesh_dispatch(task)` |
| `POST /api/v1/mesh/dispatch/batch` | `mesh_batch_delegate` | `mesh_batch(tasks)` |

Both Python clients support these methods. In this example the hub already
has a worker named `render` in the account's tenant.

```python
import os
from cuemesh import CueMeshClient

hub = CueMeshClient(os.environ["HUB_URL"], token=os.environ["HUB_ACCOUNT_TOKEN"])
nodes = hub.mesh_nodes()["nodes"]
worker = next(n for n in nodes if n["node_id"] == "render" and not n["is_local"])
result = hub.mesh_dispatch({
    "target_node": "node:" + worker["node_id"],
    "expected_instance_id": worker["instance_id"],
    "mode": "agent",
    "goal": "Summarize the current review notes",
})
```

`local` and `self` always mean the service receiving the request. Use
`node:<id>` for a case-sensitive ID with no alias fallback. An unprefixed exact
ID wins over a friendly name. Case-insensitive names, hostnames and tags must
identify one node. Ambiguity returns HTTP 409 with `ambiguous_target`.
An unknown target returns 404.

Send `expected_instance_id` when the task depends on a particular live service.
A missing or mismatched identity returns HTTP 409 with `instance_changed`.
Refresh the roster and check the intended scene before resubmitting. Omitting
the pin keeps compatibility with older workers. The optional
`resolved_instance_id` identifies the service that handled the request.
Queued jobs can outlive that service. For a batch, inspect each result in
input order. A rejected item does not cancel its siblings.

Run `python tests/e2e/mesh-instances.py --binary target/debug/cuemesh` after
building the CLI. The test uses temporary homes, authenticated loopback
services and real WebSocket tunnels. It covers duplicate registrations,
two tenants with the same node ID, restart and mixed batch results.
