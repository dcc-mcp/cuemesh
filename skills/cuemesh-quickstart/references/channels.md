# Channel overlays

Start with a working agent from the [first-run walkthrough](first-run.md). The three overlays under `examples/channels/` are opt-in. Each live platform requires its own credentials and network access.

Copy the chosen runtime directory to a writable directory. Copy one or more overlay YAML files into that same directory, and add the filenames to the top-level `includes` in its `cuemesh.yaml`.

```yaml
includes:
  - wecom.cuemesh.yaml
```

Set the overlay's `route.default_agent` to the chosen agent ID (such as `claude-code`, `codex`, `workbuddy`, `codebuddy`, `cursor`, `opencode`, `gemini-cli`, etc.). Validate with `.\cuemesh.exe check --dir .\my-team` and start the native service with `--dir .\my-team`. With Docker, copy the examples from the image if you are working without a native archive.

```sh
docker create --name cuemesh-example-files "$base_image"
docker cp cuemesh-example-files:/app/examples ./cuemesh-examples
docker cp cuemesh-example-files:/app/skills ./cuemesh-skills
docker cp cuemesh-example-files:/app/python ./cuemesh-python
docker rm cuemesh-example-files
```

Mount the edited directory at `/app/manifests` and start with `--dir /app/manifests`. Make the mounted files readable by container UID 10001. Inject channel credentials into the service or bridge at runtime. The externally reachable callback and the CueMesh API can use separate proxy routes.

## Enterprise WeChat (WeCom)

Enable the enterprise bot's long-connection mode and give the CueMesh service `CUEMESH_WECOM_BOT_ID` and `CUEMESH_WECOM_SECRET`. This overlay uses an outbound WebSocket to `wss://openws.work.weixin.qq.com`. Use the same variables in the terminal for the executable or in the runtime secret configuration for Docker. CueMesh routes eligible incoming bot messages to the selected agent and returns replies over the long connection.

## Personal WeChat (iLink)

Run the optional CueMesh Python bridge alongside the executable or from a separate host, VM, or container that can reach both iLink and CueMesh. It requires Python 3.10 or later. Install the packaged `cuemesh_client-*-py3-none-any.whl` in a virtual environment. Use the exact wheel filename from your package. The `wechat` extra installs third-party QR rendering dependencies, which can come from PyPI or your wheelhouse.

```powershell
python -m venv .venv
$wheel = (Get-Item .\python\cuemesh_client-*-py3-none-any.whl).FullName
.\.venv\Scripts\python.exe -m pip install "${wheel}[wechat]"
.\.venv\Scripts\cuemesh-wechat.exe pair
.\.venv\Scripts\cuemesh-wechat.exe run --url http://127.0.0.1:7474
```

```sh
python3 -m venv .venv
wheel=$(find ./cuemesh-python -name 'cuemesh_client-*-py3-none-any.whl' -print)
.venv/bin/python -m pip install "${wheel}[wechat]"
.venv/bin/cuemesh-wechat pair
.venv/bin/cuemesh-wechat run --url https://cuemesh.example.com
```

Scan the local QR code in personal WeChat and confirm on the phone. Use the `wechat` overlay unchanged for the default channel ID. For a different ID, provide `--channel <id>` before both commands. The bridge sends authorized owner-only text through `POST /api/v1/channels/wechat/ingress`. Set `CUEMESH_TOKEN` in the bridge environment when the service requires it. The bridge accepts HTTPS or loopback HTTP URLs. Keep its `CUEMESH_HOME` private and persistent for the pairing and pending replies, and run one bridge per bot. Bridge state is under `data/wechat/<id>.sqlite3`. [Tencent iLink channel](https://github.com/Tencent/openclaw-weixin)

## Feishu

Configure an application bot with the permissions to receive and reply to messages. Set its HTTPS event subscription to `POST /api/v1/channels/feishu/events` at your deployment origin. Provide `CUEMESH_FEISHU_VERIFICATION_TOKEN`, `CUEMESH_FEISHU_ENCRYPT_KEY` if encrypted callbacks are enabled, `CUEMESH_FEISHU_APP_ID`, and `CUEMESH_FEISHU_APP_SECRET` to CueMesh. Route this callback through the reverse proxy using the connector's own verification. CueMesh verifies the configured event credentials and uses the app credentials to send replies. [Feishu event subscriptions](https://open.feishu.cn/document/server-docs/event-subscription-guide/overview)

After a channel is configured and you are authorized to test it, send a unique phrase through that platform. Verify the reply on the platform and check that the same conversation is saved in CueMesh.
