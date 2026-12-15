# WorkBuddy Code and real channels

This directory declares the real local WorkBuddy Code ACP entrypoint and channel
routes. It contains no credentials.

Set the environment values before starting CueMesh.

```powershell
$env:CUEMESH_WECOM_BOT_ID = "..."
$env:CUEMESH_WECOM_SECRET = "..."
$env:CUEMESH_FEISHU_VERIFICATION_TOKEN = "..."
$env:CUEMESH_FEISHU_ENCRYPT_KEY = "..."
$env:CUEMESH_FEISHU_APP_ID = "..."
$env:CUEMESH_FEISHU_APP_SECRET = "..."
$env:CUEMESH_WORKSPACE = "C:\\path\\to\\your\\workspace"
```

Run the same server in local or remote mode.

```powershell
cuemesh serve --mode local --bind 127.0.0.1:7474 --dir .\examples\workbuddy
```

The WeCom route uses the official long-connection transport. The Feishu route
expects the application event callback to reach
`/api/v1/channels/feishu/events`, verifies the callback signature, maps the
message to the WorkBuddy Code ACP session, and replies through the Feishu Open API
when app credentials are configured.

## Driving the Entire CueMesh Ecosystem from WorkBuddy Desktop (MCP)

Start CueMesh with the `superagent` profile so WorkBuddy receives compact
ecosystem meta-tools (Agents, Hot Topics/Feeds, Gear Evolution, Memory,
Multi-Machine Mesh, progressive DCC Gateway `cuemesh_dcc`, and Desktop UI
`cuemesh_surface`) without loading hundreds of raw DCC tools or duplicating
Magpie artifacts:

```powershell
cuemesh serve --mode local --profile superagent --bind 127.0.0.1:4318 --dir .\examples\workbuddy
```

Then add `cuemesh` to `~/.workbuddy/mcp.json`:

```json
{
  "mcpServers": {
    "cuemesh": {
      "type": "streamableHttp",
      "url": "http://127.0.0.1:4318/mcp"
    }
  }
}
```

Or use the stdio bridge (`cuemesh mcp --caller workbuddy`) to auto-discover the
active local CueMesh instance and automatically propagate anti-recursion call
lineage (`X-CueMesh-Caller: workbuddy`):

```json
{
  "mcpServers": {
    "cuemesh": {
      "type": "stdio",
      "command": "cuemesh",
      "args": ["mcp", "--caller", "workbuddy"]
    }
  }
}
```
