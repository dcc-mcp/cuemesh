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

## Basic usage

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

Use the same base URL for local and remote CueMesh. Remote calls send the
provided token as both `Authorization: Bearer` and `x-cuemesh-token` so the
client matches the backend contract.

The optional `wechat` extra adds QR pairing for the [personal WeChat bridge](../docs/wechat.md).
