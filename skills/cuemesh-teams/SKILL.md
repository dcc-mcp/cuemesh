---
name: cuemesh-teams
description: Builds and validates CueMesh agent teams with custom instructions, local or remote runtimes, durable conversations, and channel routing. Use when setting up a CueMesh team, connecting WeCom, personal WeChat, or Feishu, or assigning a workflow to multiple agents.
---

# Build a CueMesh team

1. Identify the team members, their runtimes, and the agent that should receive each channel. Reuse the caller's existing CueMesh manifest when one is present.
2. Start from [the team template](assets/team/studio.cuemesh.yaml). Give every member a stable ID, display name, workspace, and concise instructions. Use `type: claude` with `protocol: claude-cli` for Claude Code, or `type: workbuddy` with `command: [codebuddy, --acp]` for WorkBuddy. For another ACP runtime, use its documented command or HTTP endpoint.
3. Confirm the working directory and installed or reachable runtime. Use environment variable references for credentials and host-specific paths.
4. For WeCom or Feishu, copy only the relevant entries from [the channel overlay](assets/channels.cuemesh.yaml) into the manifest directory. Match `metadata.name` and set `route.default_agent` to the intended member's ID. Set the named environment variables before starting the service. WeCom uses a bot long connection. Feishu uses the app event callback at `/api/v1/channels/feishu/events`.
5. Run `cuemesh check --dir <team-directory>`, then run `cuemesh serve --dir <team-directory>` on loopback. Inspect `/api/v1/runtimes` and `/api/v1/channels`. Test a short two-turn chat through the intended agent and verify the same session contains both turns. For a real channel, verify the reply in the platform client.
6. For multi-agent work, use [the SuperAgent example](assets/superagent.py). Keep the same execution ID, prompt, and ordered steps when resuming. Use a fresh ID for a changed workflow.

## Coordinate an existing team

Use the CueMesh CLI to route requests to workers and keep the execution record.

1. Find the worker with `cuemesh agents list` and confirm its capabilities with `cuemesh agents get <agent-id>`. Look up the existing conversation with `cuemesh sessions list` and `cuemesh sessions get <id>`. Create a session only when the work starts a distinct conversation.
2. Dispatch with `cuemesh sessions run <id> --content-file <prompt-file> --idempotency-key <request-id>`. Reuse the request ID on retries of the same prompt. Use `--context-file <context.json>` when the caller has captured the source or DCC instance.
3. Follow the returned run with `cuemesh runs events <run-id>` and verify its terminal status and output through `cuemesh runs get <run-id>`. Use `cuemesh sessions messages <id>` to read the durable conversation. Carry the run ID and actual result into any handoff.
4. Apply the workflow's approval requirements before dispatching dependent actions. When a worker or tool requires operator confirmation, wait for the decision and verify the resulting state before continuing.
5. Use `cuemesh tasks list` and `cuemesh tasks get <id>` to inspect durable tasks. For an authorized cancellation, call `cuemesh tasks cancel <id>` and verify the new status.

For an authorized declaration change, use `cuemesh agents create`,
`update`, `disable`, or `delete` through the local service. Check the returned
Cuefile and `restart_required` field. After restarting that service, verify
its effective agent directory.

The user can configure agent avatars and instructions in the manifest. A CueMesh skill catalog entry describes a binding. Install the actual Skill in the directory used by the selected runtime and check that runtime can load it.

Use the companion `cuemesh-extensions` Skill for the plugin catalog, MCP bindings, and external channel adapters.

For personal WeChat, use the [iLink bridge](../../docs/wechat.md). Pair the owner account in a local terminal and route to an existing ACP member.
