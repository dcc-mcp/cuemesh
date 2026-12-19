# Native model gateway

For a repeatable local check, build the CLI with `vx cargo build -p cuemesh-cli`.
Run the optional isolated SDK fixture from the repository root.

```sh
vx uv run --no-project --isolated --with openai==2.8.1 --with anthropic==0.75.0 python -B examples/gateway/sdk_smoke.py
```

It exercises the OpenAI model list, both OpenAI generation endpoints and
Anthropic Messages, including SSE. Both SDKs talk to the real local CueMesh
executable with a loopback provider fixture. Only the test uses these SDKs.

Point an existing SDK at CueMesh and use an **application key** and a **bound
alias**. CueMesh resolves the alias in that application's account, tenant and
workspace. The outbound [model runtime](https://github.com/dcc-mcp/cuemesh/blob/main/docs/runtime-adapters.md) and the legacy
`/api/v1/gateway` discovery endpoint remain separate.

| Endpoint | Connection protocol | Binding capability |
| --- | --- | --- |
| `GET /v1/models` | Both | Lists model aliases visible to the app |
| `POST /v1/chat/completions` | `openai` | `chat.completions` |
| `POST /v1/responses` | `openai` | `responses` |
| `POST /v1/messages` | `anthropic` | `messages` |

## Configure a server

Set `CUEMESH_GATEWAY_FILE` to a server-controlled JSON file. Replace the
digest with lowercase SHA-256 hex of a private application key (prefix
`cmgw_` followed by at least 32 random characters). Replace both model
placeholders with IDs available on those connections. Provision the two
secret references on the server under the bound account. Use separate
provider projects and credentials for distinct trust domains.

```json
{
  "version": 1,
  "apps": [{
    "id": "example", "account": "default", "tenant": "studio",
    "workspace": "demo", "key_sha256": "<application-key-sha256>",
    "bindings": [
      {"alias": "writer", "connection": "primary", "capabilities": ["chat.completions", "responses"]},
      {"alias": "reviewer", "connection": "review", "capabilities": ["messages"]}
    ]
  }],
  "connections": [
    {"id": "primary", "protocol": "openai", "version": "v1", "origin": "https://api.openai.com", "secret_ref": "env:EXAMPLE_OPENAI_KEY", "model": "<openai-model>"},
    {"id": "review", "protocol": "anthropic", "version": "v1", "origin": "https://api.anthropic.com", "secret_ref": "env:EXAMPLE_ANTHROPIC_KEY", "model": "<anthropic-model>"}
  ]
}
```

The origin contains no path. CueMesh appends the exact native endpoint.
Supply a single `Authorization: Bearer …` or `x-api-key` header. To pin a
multi-turn conversation, send the same `x-cuemesh-session` value on every
turn for an alias. A changed connection conflicts with the existing pin.
Use a fresh identifier for an intentional switch. The header carries no
conversation content. Keep history in the client and send authorized turns.

## Python clients

Install `openai` and `anthropic` in the calling application. Set
`CUEMESH_APP_KEY` there. These examples make billable calls if pointed at
live connections. Disable SDK retries when a duplicate call is unacceptable.

```python
import os
import uuid
from openai import OpenAI
from anthropic import Anthropic

root = "http://127.0.0.1:7474"
auth = dict(api_key=os.environ["CUEMESH_APP_KEY"], max_retries=0,
            default_headers={"x-cuemesh-session": uuid.uuid4().hex})
oa = OpenAI(base_url=root + "/v1", **auth)
claude = Anthropic(base_url=root, **auth)

print([model.id for model in oa.models.list().data])
turns = [{"role": "user", "content": "What is a render layer?"}]
answer = oa.chat.completions.create(model="writer", messages=turns)
print(answer.choices[0].message.content)

with oa.responses.create(model="writer", input=turns, stream=True) as events:
    for event in events:
        if event.type == "response.output_text.delta":
            print(event.delta, end="", flush=True)

with claude.messages.stream(model="reviewer", max_tokens=128, messages=turns) as events:
    for delta in events.text_stream:
        print(delta, end="", flush=True)
```

All three POST routes accept JSON or request streaming via `stream: true`.
Use native client-side tool definitions and return tool results in the same
protocol. For example, this requests a function call without executing it.

```python
tool = {"name": "scene_status", "description": "Read authorized scene status",
        "parameters": {"type": "object", "properties": {}}}
result = oa.chat.completions.create(
    model="writer", messages=[{"role": "user", "content": "Check my scene"}],
    tools=[{"type": "function", "function": tool}], tool_choice="required")
calls = result.choices[0].message.tool_calls
```

Validate each requested tool, its arguments, target and applicable approvals
before executing it. The relay never executes tool calls. It rejects hosted
tools, remote MCP declarations, explicit storage, background jobs and
provider conversation references. Responses requests use `store: false`.
This does not change the provider's retention policy. The selected provider
sees the request content. Never put private context or secrets into a
request without permission to disclose them.

## Wire behavior and boundaries

- The gateway changes the request model to the connection model and maps the
  reply's model field back to the alias. It forwards the Anthropic version
  header (default `2023-06-01`). It constructs upstream authorization from
  the connection. Cookies, beta flags, organization overrides, client
  authorization and arbitrary extra headers are excluded. There is no
  conversion between protocols, automatic fallback, or retry in the relay.
- Native JSON and SSE payloads preserve tool IDs, arguments, deltas and
  usage. SSE framing and JSON whitespace can change. The relay reads on
  downstream demand, holds at most one decoded event plus the current
  transport chunk, and caps a normalized event at 4 MiB and a non-streamed
  body at 8 MiB. Close the SDK stream or abort the HTTP request to stop
  reading and drop the upstream transport. There is no background-job
  cancellation endpoint or guarantee the provider stops billing.
- Upstream HTTP errors retain their status with a sanitized protocol error
  envelope. Transport and invalid response failures use 502, timeouts use
  504. After streaming begins, failure or premature EOF yields an error
  event instead of a successful terminator. The gateway discards upstream
  diagnostics and does not forward arbitrary response headers.
- The attempt records serialized upstream request bytes and response bytes
  read, excluding headers and discarded HTTP error bodies. Cumulative
  token snapshots replace earlier counts. Input includes Anthropic cache
  creation and reads. Chat streams request usage by default and respect
  explicit `stream_options.include_usage: false`. Missing usage remains
  unavailable. Compatible providers may attach an integer `usage.cost_micros`
  to token counts. No cost is inferred from model names. A disconnect before a
  terminal event can leave only partial usage.

See the upstream [Chat Completions API](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create/),
[Responses events](https://developers.openai.com/api/docs/guides/streaming-responses/)
and [Messages events](https://platform.claude.com/docs/en/build-with-claude/streaming)
for native formats. Run `vx cargo test -p cuemesh-server --lib gateway::model`
for loopback protocol checks. The tests require no vendor credentials.
