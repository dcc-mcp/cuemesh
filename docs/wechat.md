# Personal WeChat

## Native connector replies

The built-in personal WeChat and WeCom connectors only send pending replies
through the installation and connection that received the message. Disconnect,
replacement, removal or service shutdown ends that reply window. The service
keeps admitted runs in the conversation and does not replay their replies on a
new connection. Check the conversation before submitting work again.

For a new text message, the native connectors commit its inbox marker and
queued task together. If the connection closes before admission, a redelivery
can still create the task. Once committed, the same installation and event ID
cannot enqueue it again. WeChat keeps its cursor on a failed page.

WeChat counts a reply after iLink returns a valid message ID with no conflicting
receipt fields. WeCom counts a final frame written to its socket. Neither count
proves that the recipient read a message. A request already handed to the
network cannot be recalled.

## Optional Python bridge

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

## Account and queue ownership

On startup the bridge checks the configured channel and resolves the CueMesh account through `GET /api/v1/accounts/me`. It saves a fingerprint of the service base URL, channel ID and account ID. The CueMesh token stays out of the database. A local owner can still use a tokenless loopback service. After rotating a token, restart with the same account and service URL.

Changing the CueMesh account, channel or base URL stops the bridge before it contacts iLink or submits queued text. A different iLink bot or scanning user cannot replace the existing pairing. To change destinations, keep the old state for recovery and use a separate state directory or channel ID for the new pairing.

Older queues have no destination fingerprint. Before this change, bridge ingress used the default account. Resume any pending work under that account at the original service URL. An empty queue can bind to any verified account on first use.

To verify delivery, send a unique phrase from the bound WeChat account and confirm that the reply appears in WeChat. The same conversation is available through the CueMesh inbox and session APIs. An iLink message ID confirms platform acceptance. A successful response without a message ID is logged as unconfirmed. The bridge keeps the same outbound client ID on retry. After an interrupted send, check the client if a reply appears twice.

## Offline verification

From the repository root, use an existing CueMesh executable built from the checkout. For example, on Windows run

```powershell
vx just test-channel-isolation ./target/release/cuemesh.exe
```

The recipe runs the iLink queue tests and starts temporary loopback services with a local ACP worker and a simulated WeCom WebSocket. It covers duplicate events, token rotation and revocation, crossed accounts and conversations, signed callbacks, and a tokenless owner reconnecting to the same session. It checks the disposable service files for plaintext fixture credentials after shutdown. No platform login, external delivery or rebuild is needed.

Run `vx just test-wechat-state` for the Python bridge tests alone. These use a mocked iLink transport and need no CueMesh executable.
