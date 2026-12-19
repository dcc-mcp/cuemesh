# cuemesh-client

`cuemesh-client` is the dependency-free Python API for CueMesh. It talks to a
running CueMesh HTTP instance and keeps the Python application independent from
the Rust runtime and its localfs database.

## Install from a checkout

```powershell
vx uv pip install .\python
```

The repository pins the development line in `vx.toml`. Run the SDK tests with
`vx just test-python` from the repository root. `vx` supplies the selected Python and `uv` creates or
reuses the environment without depending on the system Python shim.

## One app, multiple services

Use the SDK from this checkout with a gateway v1 server. Configure an explicit
app key and approved connection IDs. Discovery lists grants without probing
the providers. A configured service may still be unreachable.

```python
import os
from cuemesh import ServiceGateway

gateway = ServiceGateway("http://127.0.0.1:7474", app_key=os.environ["CUEMESH_APP_KEY"])
for row in gateway.search("Multica"):
    print(row["alias"], row["connection"], row["status"])

issue = gateway.read("issues", "work.get", connection="multica-lan",
                     session="task-17", body={"id": "ART-1"})
models = gateway.read("magpie", "models.list", connection="magpie-primary")
usage = gateway.usage("issues", "work.get", connection="multica-lan")
```

These names match [the Desktop registry](../examples/gateway/desktop.json).
Each read checks the current directory and pins the connection on the actual
request. The optional session also pins the connection configuration on the
server. Treat a conflict as a reason to review the binding. The client never
retries against another connection. Use HTTPS outside loopback. The synchronous
JSON helper excludes declared writes, agent prompts and model generation.
For approvals or streaming use the [gateway protocols](../docs/service-gateway.md).

## Basic usage

Use `CueMeshClient.discover(home=..., token=...)` to verify the running service
for a particular home. Create a separate client with an explicit HTTPS URL
and credential for each remote connection. See [mesh routing](../docs/mesh-instances.md)
for node selection, instance checks and batch results.

```python
from cuemesh import CueMeshClient

client = CueMeshClient("http://127.0.0.1:7474", token="local-test-token")
runtime = client.runtime()
agents = client.agents()
session = client.create_session("claude-code")
run = client.create_run(session["id"], "检查当前任务状态", idempotency_key="status-check-1")
for event in client.run_events(run["id"]):
    print(event.event, event.data)
print(client.messages(session["id"]))

task = client.create_task(
    "claude-code",
    "运行一次可恢复的检查",
    source="python:api",
    thread_id=session["id"],
)
```

The client exposes session history, reconnectable SSE events, durable tasks,
channels, usage, MCP tool calls, ACP, A2A, and AG-UI streams. `AsyncCueMeshClient`
provides async wrappers for common calls without adding a third-party HTTP
dependency.

Both clients offer `evolution`, `evaluate_evolution`, `promote_evolution`,
`rollback_evolution` and `suggest_skill`. See [reviewed playbooks](../docs/evolution.md)
for the experiment format, verification rules and a local exercise.

Use the same base URL for local and remote CueMesh. Remote calls send the
provided token as both `Authorization: Bearer` and `x-cuemesh-token` so the
client matches the backend contract.

For a reopening Desktop or service client, `client.resume_snapshot(session_id)` reads the durable session checkpoint without starting another run. Use `client.feed(before=...)` to page through earlier observations and `client.hot_memories(agent_id, limit=8)` to read a bounded set of explicit notes. Adding a note via `client.remember(...)` and importing a feed observation via `client.append_feed(...)` are intentionally different operations. See the [backend contract](../docs/activity-and-recall.md).

`TerminalCache` adds an explicit private, per-origin/account SQLite cache for subscription views and hot notes. An offline read is labeled stale; the server, not the local file, owns subscriptions and bot checkpoints. See the [offline example and subscription API](../docs/subscriptions.md#offline-terminal-example). This feature does not enable a client or bot in the background.

The optional `wechat` extra adds QR pairing for the [personal WeChat bridge](../docs/wechat.md).

For a local DCC host, see [DCC Buddy Voice](../docs/buddy-voice.md) for
final transcripts, in-flight corrections and confirmed replies.
