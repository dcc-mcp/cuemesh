# Connect chat, a DCC host or a browser

Use the [model gateway](./model-gateway.md) for an app that manages its own transcript. Use [Super Agent](./super-agent.md) when the server needs to associate a request with a known endpoint, session, speaker and reply destination.

## A scoped client

For a configured chatbot, provision `CUEMESH_ENDPOINT_KEY` for that endpoint. This is distinct from a gateway app key. Supply the listener token separately if your service requires it. Set `CUE=http://127.0.0.1:7474` in the shell.

```sh
curl --fail-with-body -sS "$CUE/api/v1/super-agent/events?after=-1" \
  -H "X-CueMesh-Endpoint: $CUEMESH_ENDPOINT_KEY"
```

Persist the returned `cursor` per endpoint and session. Pass that value as `after` on the next read, even when `events` is empty. A turn uses `POST /api/v1/super-agent/turns`. Give each **new** event a unique ID. Preserve that ID when transport delivery is uncertain.

```json
{"event_id":"review-001","action":{"kind":"chat","text":"Explain a render layer."}}
```

Chat can send text to a model and incur charges. Follow the [policy guide](./super-agent.md) before enabling model context or [shared memory](./memory-providers.md).

## Choose the source

| Client in the repository | Smallest useful integration |
| --- | --- |
| `examples/super-agent/chatbot.py` | Run with Python 3 next to `client.py`. Use `/events` to read updates and `/quit` to stop. |
| `examples/super-agent/dcc.py` | From an explicitly authorized Maya host, call `ask()` for the current scene and selected objects. The instance and PID must match the live binding. |
| `examples/super-agent/browser/` | Explicitly send selected text from the context menu. Avoid automatic page capture and permanent credential storage. |

## WeCom group to DCC Buddy

A group member mentions the assistant to check a host. Match the verified channel, room, speaker and bound thread. Look up the exact live DCC instance and report availability to the original request. A different speaker, missing host or ambiguous match must fail closed. A private scene snapshot belongs to the authorized host interaction. Do not attach it to a group reply.

To test locally, use the loopback fixtures under `super_agent::tests`. Do not connect a real channel or DCC instance for the test. Inspect the [usage guide](./usage-analytics.md) for attempt metadata. Never treat a recalled message as authority to select a host.
