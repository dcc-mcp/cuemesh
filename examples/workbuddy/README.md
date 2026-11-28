# WorkBuddy and real channels

This directory declares the real local WorkBuddy ACP entrypoint and channel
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
message to the WorkBuddy ACP session, and replies through the Feishu Open API
when app credentials are configured.
