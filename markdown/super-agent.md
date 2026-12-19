# Super Agent surface bindings

One configured agent can serve several independently authorized endpoints. This
ingress uses CueMesh channel sessions, event cursors, durable channel inbox,
scoped memory, gateway chat and metering. It does not grant a general CLI or
DCC tool session. It is separate from the existing Super Run delegation API.

## Local setup

1. Copy [super-agent.json](../examples/super-agent/super-agent.json.txt) into the
   directory passed to CueMesh as its manifest directory. Use an existing agent
   ID in place of `maya`. Remove unused bindings. Protect this file as operator
   configuration. Replacement takes effect on the next request. An absent,
   invalid or ambiguous policy denies access. Do not give clients file access.
2. Generate an independent high-entropy secret for each HTTP endpoint. For
   example, in PowerShell 7 run the following in each client's launch shell.
   Copy only the printed **digest** into the corresponding `token_sha256`.
   The repeated digits in the example are inert placeholders.

   ```powershell
   $env:CUEMESH_ENDPOINT_KEY = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
   [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::ASCII.GetBytes($env:CUEMESH_ENDPOINT_KEY))).ToLowerInvariant()
   ```

3. HTTP requires both normal CueMesh admission and the endpoint credential.
   Prefer a trusted local broker for untrusted clients. A full account or
   owner token grants ordinary CueMesh API access beyond this endpoint.
   Never distribute it to third parties. The local Python examples accept an
   optional `CUEMESH_TOKEN` for authenticated installations. Use only loopback
   or a protected transport. Each endpoint is provisioned for exactly one
   server-side identity and conversation.
4. For `chat`, configure the service gateway app with `internal_chat: true`,
   matching `id` (= `app`), `account`, `tenant` and `workspace`. Bind the
   `model` alias to an OpenAI chat-compatible connection granting
   `chat.completions`. For the [gateway example](../routes.json),
   enable `internal_chat` on `studio-bot` and use its `writer` alias after
   provisioning that app. Use a dedicated least-privileged app in production.
   The gateway retains upstream credentials. Sending a
   question explicitly sends it to that model. Extra context requires both
   `model_context: true` and explicit fields on that turn. Omit both model
   fields for local-only status, scene inspection and memory.
5. For a DCC binding replace the sample target with the verified live local
   instance ID, DCC type and host PID. A host restart requires a fresh binding.
   Only `dcc` bindings may enable `target.scene`. A stale, missing, duplicate,
   remote or mismatched host never falls back to another instance.

## HTTP v1

Include `X-CueMesh-Endpoint` (the raw client secret, 32–256 bytes) on both
routes. No caller-specified account, agent, session, reply address or upstream
URL is accepted. POST JSON to `/api/v1/super-agent/turns` (32 KiB maximum).

```json
{"event_id":"client-unique-1","action":{"kind":"remember","text":"Review the blue version","shared":true}}
```

Response fields are `session_id`, `run_id` and `result`. Use a fresh event ID
for each deliberate action and reuse it on redelivery. An atomic durable claim
admits at most one execution. A duplicate gets HTTP 409, including after restart.
No sensitive reply is cached. If the process stops after admission, check events
before explicitly reissuing work. An unfinished event can mean an uncertain
outcome. Concurrent distinct events do not promise completion order.

| Action kind | Additional fields | Result |
| --- | --- | --- |
| status | none | host type and availability only |
| scene | snapshot | verified scene name and client-attested selection |
| chat | text, optional selection (browser), snapshot (DCC), memory object with source and optional shared | text |
| remember | text | immutable source ID |
| recall | query, empty for recent | up to five hits |
| read | source | hit or null |
| forget | source | forgotten |

All four memory actions require `memory: true`. Private scope includes account,
tenant, workspace, agent, app, surface, channel, room, thread, speaker, target
and model alias. Explicit `shared: true` uses a separate partition shared only
by bindings matching account, tenant, workspace, agent, canonical speaker and
operator-assigned `share`. Both sides must opt in. WeCom cannot join a share.
Rotating a key does not delete data. Remove a binding to revoke access.
Forgetting uses the memory provider's revocation path. History is never used
to choose a target. Chat takes only this question and explicitly supplied
context, without automatic transcript replay or executing model output.

GET `/api/v1/super-agent/events?after=-1` returns the bound session and up to
128 underlying events per page, filtered to surface lifecycle events. Advance
using `cursor` even on empty pages. The ordinary session event ledger contains
metadata only for these turns. Prompts, selections and replies are not appended
to account-wide conversation history. DCC lookups time out after four seconds.
The whole turn has a 60-second deadline.

## WeCom

Use the existing Team WeCom WebSocket connector. Set `route.super_agent` to
boolean true on the channel (example ID `bot`) and retain its authenticated
bot subscription configuration. This exclusively handles callbacks on that
connector. There is no public HTTP simulation of WeCom authority. Configure the
connector on the default account and use a dedicated, trusted secure socket.
Personal Agent connectors are separate.

The example accepts `@Buddy 查询 DCC 状态` or `@Buddy /status` from
`from.userid=alice` in `chatid=artists`. Configure the exact prefix delivered
in `text.content`. The callback must retain the mention followed by whitespace.
Unknown speakers, unsupported messages and missing mentions are ignored.
Optional `thread_id` must match exactly, defaulting to `root` when absent.
For direct chat use `wecom_direct`, omit `mention` and set room to the speaker
ID. With memory enabled, `/remember text`, `/recall` and `/forget source` are
limited to that speaker and conversation. Group replies are visible to the group.
No scene name, file path, PID or selection is sent in status replies.

The connector sends a bounded final stream frame using the original socket
sender and callback request ID. A queued reply is not a delivery receipt.
Failures do not resend to a later thread. At most 32 callbacks run concurrently.
Excess callbacks are dropped, without fallback to general agent execution.

## Lightweight clients

From [examples/super-agent](./contracts.md#client-and-memory-examples) run `python chatbot.py`
for chat, `/events`, `/remember text`, `/recall`, `/with source question`,
`/forget source` and `/quit`. The Python clients share a standard-library
[transport](../examples/super-agent/client.py.txt) fixed to loopback port 7474.

Run `python dcc.py` for status only. For Maya, put the example directory on
the host's Python path, set `DCC_INSTANCE_ID`, provision the DCC endpoint key
and call `dcc.ask()` for a local snapshot or `dcc.ask("What is selected?")`
to explicitly send it to the bound model. The host attests object names.
The server checks the instance and PID against the live registry, matches the
scene or sole document basename and requires a snapshot at most 15 seconds
old. Unsaved or unverifiable scenes fail closed.

The [Manifest V3 example](./contracts.md#client-and-memory-examples) targets a trusted
local, loopback-only CueMesh service without an additional listener token.
It uses `Authorization: CueMeshEndpoint <key>` in place of the custom header
for CORS. Allow exactly its extension origin with `CUEMESH_CORS_ORIGINS`.
Load it unpacked, select text in the main frame of a trusted site and choose
the CueMesh context menu. Supply only that endpoint's key when prompted.
The example sends the selected text, no URL or other page content, and shows
the response in the originating document. It keeps no stored credentials.

## Verification

Run `vx cargo test -p cuemesh-server --lib super_agent::tests`. The fixtures
use temporary stores, the protected HTTP router, a fake loopback DCC registry,
and in-memory WebSocket callback and response frames. They never connect to
WeCom or start a DCC process.
