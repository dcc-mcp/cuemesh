---
name: cuemesh-extensions
description: Finds CueMesh-compatible MCP plugins, binds selected plugins to an agent, and connects external messaging adapters. Use when extending a CueMesh team with connected apps, marketplace skills, MCP tools, or messaging channels.
---

# Connect extensions to CueMesh

## Connected apps and MCP plugins

Search `GET /api/v1/plugins/search?q=<term>` for remote Streamable HTTP MCP entries. Inspect the publisher, hosting domain, required headers, and tools before choosing an entry. For a private server, use its known endpoint directly.

Add the endpoint to `catalogs.mcpServers` and bind the ID in the selected Claude agent's `mcpServers.items`. Use `transport: streamable-http` and optional `token_env` for an HTTPS bearer credential. [See the manifest fragment](assets/mcp-plugin.yaml). A team can enable the same plugin for some agents and disable it for others. Restart CueMesh after editing manifests. Toggle an existing binding with `POST /api/v1/agents/{id}/plugins/{plugin_id}` and `{"enabled":true}`. Check `GET /api/v1/agents/{id}/mcp`, then verify the agent can actually call a read-only tool.

Use the author's authorization procedure for provider OAuth. CueMesh's current manifest binding accepts a public endpoint or an existing bearer credential. Connected accounts with a sign-in flow need a provider or separate OAuth service.

## DCC and agent Skills

For DCC packages, use the existing marketplace.

```sh
dcc-mcp-cli marketplace search blender
dcc-mcp-cli marketplace inspect <package-name>
```

Use the existing `marketplace install` flow for a selected package. Verify the package on the DCC host through the DCC-MCP gateway. For portable prompts, use the Agent Skills `SKILL.md` format and place the chosen Skill in the upstream runtime's skill directory.

## External channel adapters

Declare a channel with `type: bridge` and an ACP `route.default_agent`. The adapter validates the platform signature, maps platform event and conversation IDs, and calls `POST /api/v1/channels/{id}/ingress` with `event_id`, `conversation_id`, and `text`. Use a conversation key scoped to the external tenant and thread. Supply the CueMesh bearer token when the service requires it.

Save the returned run ID. Follow its event stream or poll the run for its final `output`, then deliver the reply through the platform. Reuse the upstream event ID on retry. Persist outbound delivery state in the bridge when the platform can retry or when the bridge may restart.
