# CueMesh real environment checks

For WeCom, Feishu, and Monica, keep platform credentials in the process environment. Do not
put the values in a manifest, SQLite database, issue, or chat message.

## Claude Code through Web, Desktop, and WeCom

Run the example with a signed-in Claude Code installation available on PATH.
Run only one CueMesh process for each WeCom bot.
On Windows, set `entrypoints.acp.command` to the full path to `claude.exe`
if Claude is installed through a shim outside the standard npm layout.

```powershell
$env:CUEMESH_WORKSPACE = (Get-Location).Path
cuemesh serve --bind 127.0.0.1:7476 --dir .\examples\claude
```

Open `http://127.0.0.1:7476/` in a WebView or connect to that address from
**Agent 接入 → CueMesh** in DCC-MCP Desktop. Send a message asking for the
configured test code, and include a unique identifier for the agent to remember.
Expect `CUEMESH_CLAUDE_OK`. Send a second message in the same session asking
for the identifier, then reopen the session and check both turns.

To use the WeCom bot, supply the two WeCom environment variables before
starting the service. Check `GET /api/v1/channels` for `connected: true`.
Send the same two messages to the bot and confirm that both answers appear in
the client. Reopen the WeCom session from Desktop to inspect the shared history.
The manifest contains the agent's avatar, display name, and custom instructions.

### AuroraView on Windows

Open the same Web console with the native AuroraView launcher.

```powershell
auroraview-cli.exe run --url http://127.0.0.1:7476/ --title CueMesh-AuroraView
```

Bind DCC-CUA to the launched window's exact PID and HWND. The Python module
launcher owns its window through the Python interpreter, which DCC-CUA treats
as a restricted application. The native launcher gives AuroraView its own
executable identity. In the Web console, enter the test prompt and click
**发送**. Verify the assistant response in the window and the same two messages
in the CueMesh session history.

## WorkBuddy and WeCom

Set the workspace used by the local ACP process and the two WeCom variables.

```powershell
$env:CUEMESH_WORKSPACE = "C:\path\to\workspace"
$env:CUEMESH_WECOM_BOT_ID = "..."
$env:CUEMESH_WECOM_SECRET = "..."
```

Start CueMesh with `examples/workbuddy` and inspect the connection state.

```powershell
cuemesh serve --mode local --bind 127.0.0.1:7492 --dir .\examples\workbuddy
Invoke-RestMethod http://127.0.0.1:7492/api/v1/channels
```

The WeCom channel must report `configured: true`, `transport: "websocket"`,
and `connected: true`. Send one message to the bot from the enterprise WeChat
client and verify the same session receives the user and assistant messages.

## Personal WeChat

Use the [iLink bridge](wechat.md) and confirm pairing in the personal WeChat
client. Send a unique test phrase, check that CueMesh saved the user message and
Claude reply in the same session, and confirm the reply appears on the phone.
Open the conversation from the CueMesh inbox in Desktop to check shared history.

## Feishu

Set the callback verification and application credentials.

```powershell
$env:CUEMESH_FEISHU_VERIFICATION_TOKEN = "..."
$env:CUEMESH_FEISHU_ENCRYPT_KEY = "..."
$env:CUEMESH_FEISHU_APP_ID = "..."
$env:CUEMESH_FEISHU_APP_SECRET = "..."
```

Point the application event callback to
`/api/v1/channels/feishu/events`. The callback must pass URL verification and
signature verification. A real message should create one session message,
run the configured ACP agent, and send the final text through the Feishu Open
API.

## Monica

The Monica adapter uses the logged-in token supplied through
`CUEMESH_MONICA_TOKEN` and the workspace from `CUEMESH_MONICA_WORKSPACE`.
If the host security layer returns HTTP 403, confirm the `cuemesh.exe` network
access rule in the host security application, then retry the skills endpoint.
CueMesh maps this condition to HTTP 403 and does not retry around the host
security policy.

## DCC-MCP remote gateway

Set `CUEMESH_DCC_MCP_URL` to the DCC-MCP remote listener reachable from the
runtime host. For a Podman machine, use the machine's actual host gateway
address when `host.containers.internal` resolves to an unusable address.
The runtime and DCC checks are visible through `/api/v1/runtimes` and the
agent MCP tools route.
