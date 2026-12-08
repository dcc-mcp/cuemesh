# MCP Apps host contract

CueMesh brokers MCP traffic for a Desktop conversation. Desktop hosts the
iframe and owns the user approval prompt. Each App is scoped to the current
CueMesh session and to the MCP server that returned its tool definition.

## CueMesh API

All routes are under `/api/v1/sessions/{session_id}/mcp-apps` and use normal
CueMesh authentication. Deployments with a remotely reachable endpoint must
configure a CueMesh token.

| Method and suffix | Purpose |
| --- | --- |
| `GET /` | Return enabled, manifest-declared Streamable HTTP MCP servers for this session's Agent. |
| `GET /servers/{server_id}` | Return tools with model visibility and a declared `_meta.ui.resourceUri`. |
| `POST /` | Accept `{server_id, tool, arguments}`. Negotiate MCP Apps, read the exact resource, and run the selected tool. Return `{app_id, tool, tool_result}` on success. An MCP error result has `tool_result` only. |
| `GET /{app_id}/resource` | Return the bounded MCP `ReadResourceResult` for the exact resource declared by the launch tool. |
| `POST /{app_id}/tools/call` | Accept `{name, arguments}` and relay a tool with App visibility on the same upstream MCP connection. |

The upstream endpoint and optional bearer token are resolved from the installed
manifest. For a local test, the manifest can point to a localhost HTTP server.
Other endpoints require HTTPS. CueMesh uses the same negotiated upstream
MCP session for the resource, initial call, and follow-up calls. The Desktop
client never receives the upstream endpoint, credentials, or MCP session ID.
Disabling a connection invalidates its open Apps. Handles are process-local,
expire after 20 minutes, and cannot be used in a different CueMesh session.

## Desktop sandbox proxy

Desktop owns a loopback-only HTTP endpoint with a different origin from its
main WebView. It serves only the bundled proxy document with CSP and
Permissions Policy headers. The outer frame sends
`ui/notifications/sandbox-proxy-ready`. Desktop replies with
`ui/notifications/sandbox-resource-ready` containing the verified HTML.
The inner frame has an opaque origin and runs scripts with networking, forms,
nested frames, host IPC, privileged browser APIs, and navigation outside the
sandbox denied. The host and proxy pin both the expected window and origin
before relaying JSON-RPC. The proxy never receives CueMesh or MCP credentials.

This profile supports self-contained HTML resources. Resource declarations
cannot expand the sandbox's network or device permissions. App callbacks are
routed after explicit approval in the Desktop host. The backend independently
verifies session ownership, the active connection and App visibility. The
supported launch point is the Apps tab in a CueMesh conversation. Text-only
ACP transcripts contain no verifiable tool origin for attaching an App.

## References

- [MCP Apps specification](https://github.com/modelcontextprotocol/ext-apps/blob/main/specification/2026-01-26/apps.mdx)
- [Official AppBridge](https://apps.extensions.modelcontextprotocol.io/api/documents/Overview.html)

## Boundaries CueMesh enforces

- **Only manifest-declared servers exist.** `GET /api/v1/sessions/{id}/mcp-apps`
  lists the Streamable HTTP servers declared on the session's agent; there is no
  discovery against arbitrary URLs, so a prompt cannot introduce a new one.
- **Every reply is capped at 2 MiB**, including the resource that becomes the
  App document. A server that streams past the cap is refused before the body is
  parsed, so a client never receives a truncated HTML document it would render.
- **App lifetime is 20 minutes** and bound to a session. After that the App is
  gone and a client must reopen it from the tool result.
- **CueMesh does not render.** It returns the resource and relays App-visible
  tool calls; the host owns the iframe sandbox, the CSP and the approval prompt.
