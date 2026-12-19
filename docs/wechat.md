# Personal WeChat

CueMesh can connect a personal WeChat account through Tencent's [iLink channel](https://github.com/Tencent/openclaw-weixin). The optional Python bridge handles pairing, text messages, and replies. CueMesh owns the Agent, conversation history, runs, and inbox. The bridge accepts private text messages from the account owner who scanned the QR code.

Add this entry to the team's `channels` list. Set `default_agent` to an Agent with ACP support.

```yaml
- id: wechat
  type: bridge
  route:
    default_agent: claude-code
```

Run these commands from a CueMesh checkout after starting the backend.

```powershell
vx uv run --project python --extra wechat cuemesh-wechat pair
vx uv run --project python cuemesh-wechat run --url http://127.0.0.1:7474
```

Scan the QR code with personal WeChat and confirm the connection on the phone. If WeChat asks for a pairing code, enter it in the local terminal. Use `--channel <id>` before `pair` or `run` when using an ID other than `wechat`. For a remote CueMesh instance, pass its HTTPS URL and set `CUEMESH_TOKEN` in the bridge environment.

The pairing credential, iLink cursor, and pending replies live in `$CUEMESH_HOME/data/wechat/<id>.sqlite3`. The default root is `~/.cuemesh`. Run one bridge process per bot and keep that state directory private and persistent. A restart reuses the pairing and continues pending work. If iLink reports expired authorization, stop the bridge, pair the same bot, and start it again.

To verify delivery, send a unique phrase from the bound WeChat account and confirm that the reply appears in WeChat. The same conversation is available through the CueMesh inbox and session APIs. An iLink message ID confirms platform acceptance. A successful response without a message ID is logged as unconfirmed. The bridge keeps the same outbound client ID on retry. After an interrupted send, check the client if a reply appears twice.

## Offline verification

From the repository root, run `vx python tests/e2e/channel-isolation.py --binary <path-to-cuemesh>` against a binary built from the checkout. The test uses a temporary home, two disposable CueMesh identities, a local ACP worker and a loopback WeCom WebSocket. It checks bridge replay, per-account signed events, the request and stream IDs of replies, and rejection of mismatched sessions and revoked credentials.

Run `vx python -m unittest discover -s python/tests -p test_wechat_state.py -v` with `PYTHONPATH=python` to check the iLink bridge queue, authorization expiry and recovery after an interrupted send. Both checks run without platform login or external delivery.
