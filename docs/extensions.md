# Team extensions

CueMesh uses team manifests to describe agents, custom instructions, channel
routes and MCP bindings. Applications can use the HTTP API or the Python client
to build their own controls. Start with [cuemesh-teams](../skills/cuemesh-teams/SKILL.md)
and [cuemesh-extensions](../skills/cuemesh-extensions/SKILL.md).

## Plugin catalog and agent bindings

`GET /api/v1/plugins/search?q=context7` searches the official MCP Registry
for active latest versions with HTTPS Streamable HTTP endpoints. The response
contains `plugins` and `next_cursor`. Forward the cursor with the same `q` to
request another page. A page can be empty after transport filtering and still
have a cursor. Each result includes its registry name, version, hosting domain,
and declared header names. Display those fields before a user selects a plugin.
An unavailable registry returns HTTP 502.

Add the chosen endpoint to `catalogs.mcpServers` and select it in the agent
manifest. Use a short local ID and store credentials under environment
variables. The following example uses a public read-only service.

```yaml
catalogs:
  mcpServers:
    - id: deepwiki
      name: DeepWiki
      transport: streamable-http
      endpoint: https://mcp.deepwiki.com/mcp
agents:
  - id: coordinator
    type: claude
    mcpServers:
      items:
        - ref: deepwiki
          enabled: true
```

A Claude agent with a Streamable HTTP binding uses an explicit MCP configuration
for each prompt. Other MCP configuration files do not supply servers to that
process. Change the binding to `enabled: false` and restart CueMesh to remove
the plugin from that agent if there is no saved API preference. A frontend can
set the preference with `POST /api/v1/agents/{id}/plugins/{plugin_id}` and
`{"enabled":false}`. This endpoint accepts bindings already declared for that
agent. SQLite persists the preference across service restarts, and the next
Claude prompt applies it. `GET /api/v1/agents/{id}/mcp` shows the effective
state. Remove the binding from the manifest to withdraw the capability.
Use `token_env` for an HTTPS bearer credential. Claude Code expands the
environment variable in its process. Agent tool permissions still apply.

The search API provides metadata. A selected team manifest supplies the actual
connection. Put organization-approved endpoints in an operator-managed manifest
and use the public registry for discovery. OpenMausBot uses a similar combination
of a featured catalog, registry results and per-bot tool selection.
[OpenMausBot plugin catalog](https://github.com/milind-soni/OpenMausBot/blob/main/docs/superpowers/specs/2026-09-30-mcp-sign-in-and-plugin-catalog-design.md) · [MCP Registry](https://github.com/modelcontextprotocol/registry/blob/main/docs/reference/api/official-registry-api.md) · [Claude Code MCP](https://code.claude.com/docs/en/mcp)

For DCC-specific packages, use the existing DCC-MCP Marketplace. Use Agent Skills
folders for portable instructions. An optional connected-account provider such as
Composio could supply the OAuth flow and user-scoped tools for Gmail, GitHub
and other apps. A native CueMesh OAuth flow and managed account bindings are
future work. [DCC-MCP Marketplace](https://github.com/dcc-mcp/marketplace) ·
[Agent Skills specification](https://agentskills.io/specification) ·
[Composio toolkits](https://docs.composio.dev/docs/toolkits)

## Channel adapters

The team template includes WeCom and Feishu configuration overlays. An
external adapter for another platform can use a `bridge` channel with an ACP
`route.default_agent`. The adapter handles the platform's authentication and
message delivery.

```http
POST /api/v1/channels/external-studio/ingress
Authorization: Bearer <CUEMESH_TOKEN>
Content-Type: application/json

{"conversation_id":"tenant/thread","event_id":"message-1","text":"Please summarize the plan."}
```

CueMesh returns HTTP 202 with the run `id` and `session_id`. Repeating the same
channel, conversation, event ID and text returns the same run. If the same key
is reused with changed text, CueMesh returns HTTP 409. Poll
`GET /api/v1/runs/{id}` for terminal status and completed `output`, or use
`GET /api/v1/runs/{id}/events` for resumable SSE. A bridge can resume polling
after either process restarts. Keep the adapter's own outbound delivery record
to reconcile platform retries.

## SuperAgent

The Python client's `run_team` runs a declared sequence of `TeamStep` values.
Each step selects a CueMesh agent and states its role for the task. The next step
receives the original task and the previous step's output. Each step has a
separate session and durable run, so existing usage, history, and event APIs
apply to the whole workflow.

Run the [example](../skills/cuemesh-teams/assets/superagent.py) against the studio
team.

```sh
vx uv run --project python --python 3.12 python skills/cuemesh-teams/assets/superagent.py brief-01 "Plan a Blender scene handoff"
```

Keep the same execution ID, prompt, and ordered steps to continue a plan;
use a new ID for a changed plan. The caller drives the handoff. If it exits,
the queued CueMesh run persists, and rerunning the caller resumes from the
existing sessions and runs. Channel routes target one agent. A client or
bridge can invoke the Python workflow when messages should trigger teamwork.
