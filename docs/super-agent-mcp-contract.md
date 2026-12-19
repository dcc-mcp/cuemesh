# CueMesh `super-agent` MCP Contract

This document is the normative contract for CueMesh's dedicated **`super-agent`** Model Context Protocol (MCP) surface (`/mcp/super-agent` and `cuemesh mcp --mode super-agent`).

It is designed for **headless external agent platforms** — Codex CLI, Claude Code, WorkBuddy, Cursor, DeepSeek, Kimi, or custom MCP hosts — operating with **no CueMesh frontend running**.

> **Backward compatibility**: The legacy `/mcp` endpoint (`serverInfo.name: "cuemesh-artifacts"` or `"cuemesh"`) and default `cuemesh mcp` (equivalent to `--mode legacy`) retain their existing calls and add the scoped `memory_records` tool. New integrations SHOULD connect to `/mcp/super-agent` (`--mode super-agent`).

---

## 1. Why `/mcp/super-agent` Exists (Context Budget & Headless Parity)

Exposing dozens of flat MCP tools inflates every LLM turn's system prompt and degrades tool selection accuracy. `/mcp/super-agent` consolidates CueMesh's entire platform into **6 core + 1 profile-gated (`sa_dcc`) = at most 7 action-dispatched meta-tools**, paired with **SEP-2640 (`io.modelcontextprotocol/skills`)** progressive disclosure.

Measured `tools/list` schema budgets (verified by `crates/cuemesh-server/tests/super_agent_mcp.rs`):

| Harness Profile | Legacy `/mcp` | `/mcp/super-agent` | Reduction | Headless Capability Coverage |
| --- | --- | --- | --- | --- |
| `default` | 26 tools (`20,318 B`) | **7 tools (`9,104 B`)** | **-73.1% tools / -55.2% bytes** | Full parity + Issues/Subtasks, PR Index, Library, Runtime probe/handshake |
| `superagent` | 18 tools (`16,211 B`) | **7 tools (`9,104 B`)** | **-61.1% tools / -43.8% bytes** | Full parity (legacy `superagent` omits Spaces, Issues, Library) |
| `headless` | 13 tools | **6 tools (`8,142 B`)** | Omits `sa_dcc` | Full headless orchestration without DCC/Desktop UI |

---

## 2. Transport, Discovery, and Handshake

### 2.1 Discovery

- **`GET /.well-known/agent-card.json`** advertises both endpoints:
  - `mcpEndpoint`: `http://<bind>/mcp` (legacy surface)
  - `superAgentMcpEndpoint`: `http://<bind>/mcp/super-agent` (lean `super-agent` surface)
  - `skillsExtension`: `"io.modelcontextprotocol/skills"`
- **`GET /mcp/super-agent`** returns capability metadata:
  ```json
  {
    "name": "super-agent",
    "version": "0.10.0",
    "mode": "super-agent",
    "transport": "streamable-http",
    "skillsExtension": "io.modelcontextprotocol/skills",
    "toolCount": 7,
    "tools": ["sa_discover", "sa_dispatch", "sa_run", "sa_issue", "sa_library", "sa_context", "sa_dcc"]
  }
  ```

### 2.2 Streamable HTTP & JSON-RPC 2.0

| Method & Route | Behaviour |
| --- | --- |
| `POST /mcp/super-agent` | Accepts a single JSON-RPC 2.0 object or a JSON-RPC batch array. Replies with `200 OK`, `Cache-Control: no-store`, and `mcp-session-id`. Pure notifications return `202 Accepted`. Returns `503 Service Unavailable` when the `mcp-server` harness plugin is disabled. |
| `DELETE /mcp/super-agent` | Returns `204 No Content`. |

Supported `initialize.protocolVersion` values: `2024-11-05`, `2025-03-26` (default), `2025-06-18`, `2025-11-25`.

On `initialize`, the server MUST return:
- `serverInfo.name`: `"super-agent"`
- `capabilities.tools.listChanged`: boolean from `mcp-server` plugin config
- `capabilities.resources`: `{}`
- `capabilities.extensions["io.modelcontextprotocol/skills"]`: `{ "directoryRead": <bool> }` (when `skills-provider` is enabled)
- `instructions`: Concise routing rules directing the host LLM to use progressive disclosure (`sa_discover` + `skills/list`), Issue-driven execution (`sa_issue` / `auto_create_issue`), Deliverable Library registration (`sa_library`), and `dry_run` + `PolicyGuard` discipline (`sa_run`).

### 2.3 Authentication & Account Isolation

`/mcp/super-agent` is mounted behind CueMesh's standard `authenticate` middleware (ADR 0008 `ScopedState`):
- Local loopback daemon without `CUEMESH_TOKEN`: local owner scope (`*`).
- Remote or protected daemon: `Authorization: Bearer <CUEMESH_TOKEN>` or scoped account token (`cm_acc_...`).
- Write actions (`sa_issue` mutations, `sa_library(register_output)`, etc.) require `*` or `account:write`.

### 2.4 Stdio Bridge (`cuemesh mcp --mode super-agent`)

External hosts that spawn local stdio MCP servers use:

```bash
cuemesh mcp --mode super-agent --caller codex
```

Environment variables:
- `CUEMESH_MCP_MODE`: `super-agent` or `legacy` (default `legacy`)
- `CUEMESH_MCP_URL`: explicit HTTP URL (overrides `--mode` and `CUEMESH_HOME/run/cuemesh.endpoint.json` discovery)
- `CUEMESH_TOKEN`: optional Bearer token
- `CUEMESH_CALLER`, `CUEMESH_CALL_DEPTH`, `CUEMESH_CALL_CHAIN`: forwarded as `X-CueMesh-Caller`, `X-CueMesh-Call-Depth`, `X-CueMesh-Call-Chain`

---

## 3. SEP-2640 Progressive Disclosure (`io.modelcontextprotocol/skills`)

External agents MUST NOT rely on giant static prompt dumps. Instead, load playbooks and domain schemas progressively:

| JSON-RPC Method | Purpose |
| --- | --- |
| `skills/list` | List compact skill summaries (local `SKILL.md` directories with SHA-256 digests + dynamic Harness, Evolution, Workflow, and live DCC-MCP skills). |
| `skills/get` | Fetch full `SKILL.md` body and referenced file URIs for one chosen skill. |
| `resources/list` | List addressable skill/feed resource URIs. |
| `resources/read` | Read a specific skill reference or feed resource on demand. |
| `resources/directory/read` | List files inside a skill bundle directory when `directoryRead: true`. |

---

## 4. Meta-Tool Reference (`<= 7` Tools)

All `tools/call` responses return both human-readable JSON text in `content[0].text` and typed JSON in `structuredContent`, with `isError: false | true`.

### 4.1 `sa_discover` *(read-only / preview)*

Discover live CueMesh state, local custom runtimes, projected agents, and Personal Agent Mesh nodes.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `overview` *(default)* | — | Full ecosystem snapshot (`agents`, `custom_runtimes`, `dcc`, `surface`, `skills`, `evolution`, `issues` counts, `super_agent_mcp` URL). |
| `runtimes` | — | List private local custom runtimes from `$CUEMESH_HOME/runtimes/*.yaml` with `auth_mode`, `subscription_label`, `chat_enabled`, `delegate_enabled`, and cached `health`. |
| `probe_runtime` | `runtime_id` | Run live protocol-aware health probe (`codex-app-server`, `acp-cli`, `model-api`, `mcp-remote`, `work-tracker`, `a2a-peer`). |
| `handshake_runtime` | `runtime_id`, `format?`, `mode?` (default `"super-agent"`), `cuemesh_url?` | Generate bidirectional config snippet (`codex_toml`, `mcp_json`, `stdio_cli`, `a2a_card`). **Always preview-only (`applied: false`) over MCP.** |
| `agents` | — | List all Cuefile and projected custom-runtime agents. |
| `mesh_nodes` | `tenant_id?` | List machines in the user's Personal Agent Mesh (`local`, aliases, OS, live DCC sessions). |

### 4.2 `sa_dispatch`

Delegate Super Runs, spawn/steer Codex-style named Subagents, or dispatch across Personal Agent Mesh nodes.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `delegate` *(default)* | `goal`, `mode?` (`auto\|fast\|fanout\|hyra`), `agent_id?`, `session_id?`, `capabilities?`, `skill_ids?`, `context_refs?`, `dcc_target?`, `workers?`, `use_evolution?`, `record_evidence?`, `intent_tag?`, `wait?`, `budget?`, `idempotency_key?`, `caller?`, `call_depth?`, `call_chain?` | Execute a Super Agent run honoring promoted Gear strategies and anti-recursion `CallLineage`. |
| `subagent_spawn` | `task`, `label?`, `role?`, `agent_id?`, `parent_session_id?`, `instructions?`, `model?`, `effort?`, `strict_model?`, `open_in_pane?`, `issue_id?`, `auto_create_issue?`, `skill_ids?`, `parent_run_id?`, `idempotency_key?` | Spawn a named worker subagent with independent model/effort overrides, live `model_verified` receipt tracking, and optional Issue binding or auto-creation (`CM-xxx`). |
| `subagent_list` | `parent_session_id` | List all named subagents attached to a coordinator session. |
| `subagent_inspect` | `child_session_id` | Inspect subagent status, `requested_model`, `effective_model`, `model_verified`, `strict_model`, and transcript summary. |
| `subagent_send` | `child_session_id`, `message`, `model?`, `effort?` | Send an interactive follow-up turn to a named subagent. |
| `subagent_cancel` | `child_session_id` | Cancel an active subagent run. |
| `mesh_delegate` | `target_node`, `goal`, `mode?` (`agent\|mcp_tool\|dcc_action`), `tool?`, `arguments?`, `expected_instance_id?`, `idempotency_key?`, `tenant_id?` | Dispatch to a specific machine in the Personal Agent Mesh. |
| `mesh_batch` | `tasks`, `tenant_id?` | Concurrently fan out tasks across multiple mesh nodes. |

### 4.3 `sa_run`

Monitor runs, cascade-cancel run trees (ADR 0006), and operate the Orca-style `Needs You` approval inbox.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `status` *(default)* | `id` (`super_...` or `run_...`), `wait_secs?` (`0..=120`) | Inspect or long-poll a Super Run or prompt run receipt and output. |
| `cancel` | `id` | Cascade-cancel a Super Run or prompt run and all `request_cancel` descendants. |
| `needs_you` | `limit?` (`1..=100`) | Unified inbox of pending PolicyGuard approvals, blocked runs, and worker input requests. |
| `approvals` | `run_id?`, `session_id?` | List durable approvals and live ACP pending run approvals. |
| `approve` | `approval_id`, `run_id?`, `option_id?`, `decided_by?` | Approve a pending PolicyGuard or ACP approval. |
| `deny` | `approval_id`, `run_id?`, `option_id?`, `decided_by?` | Deny a pending PolicyGuard or ACP approval. |

### 4.4 `sa_issue`

Unified Issue Spine (`CM-xxx`), first-class PR Index, 7-platform bidirectional bridge, and subagent dispatch. See [Issues, Library & Custom Runtimes Contract](issues-and-library-contract.md) for complete schemas.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `list` *(default)* | `source?`, `project?`, `kind?`, `parent_id?`, `status?`, `priority?`, `q?`, `session_id?`, `has_pr?`, `compact?`, `limit?` | Query issues. `q` supports Jira/Linear tokens (`is:pr`, `is:task`, `is:subtask`, `is:top_level`, `is:open`, `is:blocked`, `type:task`, `parent:CM-101`, `source:jira`, `priority:high`, `project:...`, `assignee:...`, `label:...`) + free text. Returns `counts_by_status`, `sources`, `projects`, and `items`. |
| `list_prs` | `pr_status?` / `status?`, `ci_status?`, `repo?`, `q?`, `limit?` | First-class PR index aggregating all linked PRs across issues (`is:pr`, `is:open`, `is:merged`, `is:closed`). |
| `create` | `title`, `description?`, `kind?` (`epic\|story\|task\|bug\|subtask\|dcc_task\|review_note\|issue`), `raw_type?`, `parent_id?`, `status?`, `priority?`, `assignee?`, `dcc_app?`, `task_type?`, `labels?`, `metadata?`, `source_surface?` | Create a native CueMesh Issue (`CM-xxx`); auto-infers `subtask` when `parent_id` is supplied; `source_surface` defaults to `"mcp-super-agent"`. |
| `get` | `id` (`iss_...` or `CM-xxx`) | Fetch full `IssueRecord`, direct `subtasks[]`, and related `pending_approvals`. |
| `patch` | `id`, `title?`, `description?`, `kind?`, `raw_type?`, `parent_id?`, `status?`, `priority?`, `assignee?`, `labels?`, `metadata?` | Update fields, hierarchy, or merge arbitrary extensible `metadata`. Marks outbound bindings `pending_push` on status change. |
| `import_external` | `tracker_id`, `external_id`, `project?`, `direction?` | Promote/bind an external tracker ticket into a deduplicated `CM-xxx` issue. |
| `sync` | `id`, `tracker_id?`, `direction?` (`pull\|push\|bidirectional`), `status?`, `dry_run?` (default `true`), `approval_id?` | Bidirectional sync with external tracker. Push defaults to `dry_run: true`; `dry_run: false` enforces PolicyGuard. |
| `link_pr` | `id`, `repo`, `number`, `title`, `url`, `branch?`, `pr_status?`, `ci_status?` | Link or update a Git PR/MR on an issue. |
| `unlink_pr` | `id`, `pr_id` | Remove a linked PR from an issue. |
| `bind_session` | `id`, `session_id`, `parent_session_id?`, `agent_id?`, `label?`, `role?`, `relation?` | Bind a main chat thread or subagent session to an issue. |
| `comment` | `id`, `body`, `author?`, `sync_external?`, `dry_run?` (default `true`), `approval_id?` | Add an issue comment and optionally push to the bound external tracker. |
| `dispatch` | `id`, `parent_session_id?`, `agent_id?`, `label?`, `role?`, `model?`, `effort?`, `strict_model?`, `open_in_pane?`, `prompt?` | Spawn a named subagent directly from an issue and bind its session. |
| `trackers` | — | List configured external WorkTracker bridges and their `bridge_capabilities`. |
| `tracker_items` | `tracker_id`, `project?`, `status?`, `assignee?`, `q?`, `limit?` | Query normalized `WorkItem`s directly from an external tracker. |
| `tracker_transition` | `tracker_id`, `external_id`, `status`, `project?`, `dry_run?` (default `true`), `approval_id?` | Direct external tracker status transition (PolicyGuard-gated). |
| `tracker_comment` | `tracker_id`, `external_id`, `body`, `project?`, `dry_run?` (default `true`), `approval_id?` | Direct external tracker comment (PolicyGuard-gated). |

### 4.5 `sa_library`

Muse-style Global Deliverable Library, thread output locator, and Magpie-compatible interactive HTML Spaces.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `search_outputs` *(default)* | `q?`, `kind?`, `session_id?`, `issue_id?`, `limit?` | Search all explicit and auto-scanned session deliverables with `facet_counts`. |
| `session_outputs` | `session_id`, `q?`, `kind?`, `include_subagents?` (default `true`), `limit?` | List outputs produced by a thread and its named subagents, with `message_id` and `turn_index` for exact jump-to-turn navigation. |
| `register_output` | `session_id`, `title`, `path`, `kind?`, `preview_url?`, `mime_type?`, `size_bytes?`, `duration_ms?`, `parent_session_id?`, `message_id?`, `turn_index?`, `agent_id?`, `issue_id?`, `snippet?`, `metadata?` | Register a generated deliverable; automatically resolves `CM-xxx` `issue_key` and attaches it to `issue.linked_artifacts`. |
| `publish_space` | `id?`, `version?`, `title?`, `label?`, `description?`, `html?`, `file_path?`, `files?`, `capabilities?`, `project_id?`, `job_id?`, `gateway_review_id?` | Publish or update a versioned sandboxed HTML Space (`/a/<id>/`). |
| `read_space` | `id`, `version?`, `include_html?` | Read manifest, files, and HTML of a Space. |
| `list_spaces` | `id?`, `project_id?`, `limit?` | List recent Spaces or version history of one Space. |
| `open_space` | `id`, `version?` | Broadcast an open request to connected Desktop/Mobile workbenches and return the URL. |
| `space_data` | `id`, `op?`, `collection?`, `doc_id?`, `data?` | Read or mutate a Space's external document store (`db` capability). |
| `space_comments` | `id`, `target_kind?`, `body?`, `version?`, `author?`, `status?`, `anchor?` | List or append review comments on a Space or Gateway review. |
| `delete_space` | `id` | Delete a published Space. |
| `space_guide` | `guide_capabilities?` | Fetch runtime SDK usage guide for `cuemesh.use(...)` / `claude.use(...)`. |

### 4.6 `sa_context` *(strictly read-only)*

Subscribed hot topics, feeds, inbox, watchers, historical memory FTS/SQL, and reviewed Gear evolution guidance.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `feed_overview` *(default)* | `agent_id?`, `sort?` (`latest\|highlight_first\|seq`), `include_runs?`, `limit?` | Combined view of UTC-sorted hot topics, feed items, subscriptions, unread inbox, and hot memory. |
| `hot_topics` | `agent_id?`, `sort?`, `include_runs?`, `limit?` | Deterministically UTC-sorted subscribed hot topics (run-completion noise excluded by default). |
| `feed` | `agent_id?`, `sort?`, `include_runs?`, `limit?` | Ordered activity feed. |
| `subscriptions` | — | List saved feed subscriptions. |
| `subscription_history` | `subscription_id`, `limit?` | Read historical items for one subscription. |
| `inbox` | `agent_id?`, `view?` (`all\|unread\|archived`), `kind?`, `before?`, `limit?` | Read inbox items. |
| `hot_memory` | `agent_id?`, `limit?` | Read pinned/hot agent memory. |
| `watchers` | `agent_id?`, `limit?` | Read script watchers and UTC-sorted recent events. |
| `memory_search` | `query`, `session_id?`, `limit?` | Full-text FTS5 search over persisted conversation messages. |
| `memory_read` | `session_id?`, `from_seq`, `to_seq`, `limit?` | Read a bounded message sequence window. |
| `memory_query` | `sql`, `limit?` | Execute a read-only SQL query against the memory store. |
| `evolution_summary` | — | Read-only Gear evolution status (promoted strategies, curriculum, OPRO). |
| `suggest_strategy` | `prompt` | Consult the promoted Gear `ExecutionPlaybook` for routing advice. |
| `suggest_skill` | `client_id`, `prompt` | Consult promoted skill recommendations for a client and prompt. |

### 4.7 `sa_dcc` *(exposed only when `dcc` + `dcc-capabilities` or `surface` is enabled)*

Progressive live DCC-MCP Gateway control (Maya, Blender, Houdini, 3ds Max, Unreal, SpeedTree, Godot, Photoshop, Nuke) and Desktop UI surface dispatch.

| `action` | Key Parameters | Effect |
| --- | --- | --- |
| `instances` *(default)* | — | List online DCC instances and declarative DCC capability profiles. |
| `inspect` | `app`, `instance_id` | Inspect instance health and live scene context. |
| `skills` | `instance_id` | List available/loaded skills on a DCC instance. |
| `search` | `query`, `app?`/`dcc_type?`, `limit?` | Progressive on-demand search for DCC tools without flooding prompt context. |
| `canvas` | `instance_id` | Inspect DCC canvas/viewport metadata. |
| `activate_skill` | `instance_id`, `skill` | Load a skill on a live DCC instance. |
| `call` | `capability`, `app?`/`dcc_type?`, `arguments?`, `approval_id?` | Invoke a discovered DCC capability (mutating tools enforce PolicyGuard). |
| `workflows` | — | List Cuefile team workflows. |
| `run_workflow` | `workflow_id`, `instance_id`, `input?`, `approval_id?`, `idempotency_key?` | Submit a multi-step team workflow (PolicyGuard-gated). |
| `surface_state` | — | Inspect connected Desktop/Dock UI surface state. |
| `surface_hotspots` | `query?`, `topic?`, `sort?`, `limit?` | Query UTC-sorted Desktop hotspots. |
| `surface_dispatch` | `ui_action`, `params?` | Dispatch an allowlisted UI command (`open_report`, `open_artifact`, `open_session_tab`, `navigate_view`, etc.). |

---

## 5. Normative Safety Invariants

Every client and server implementation MUST preserve these five invariants:

1. **Dry-Run-First External Writes**: Any external tracker mutation (`sa_issue(sync|comment)`, `sa_issue(tracker_transition|tracker_comment)`) MUST default to `dry_run: true`. Executing with `dry_run: false` MUST pass `PolicyEngine`; when `PolicyDecision::Ask` applies, the server returns `{ "status": "requires_approval", "approval_id": "apr_..." }`, records a pending approval in `sa_run(needs_you)`, and executes only when replayed with an approved `approval_id` whose `summary` matches the exact target action and resource.
2. **Read-Only Gear Evolution over MCP**: `sa_context` MUST NEVER promote, rollback, or alter live routing playbooks or security policies. Promotions happen exclusively over reviewed HTTP/CLI calls with `If-Match` CAS revisions and SHA-256 candidate digests.
3. **Preview-Only Handshake over MCP**: `sa_discover(handshake_runtime)` ALWAYS executes with `apply: false`. Writing to local host config files (`apply: true`) requires an explicit local REST/CLI request with `target_path` (no `..` segments) and creates a `.bak-cuemesh-<timestamp>` backup before writing.
4. **Anti-Recursion Lineage**: Callers SHOULD send `X-CueMesh-Caller`, `X-CueMesh-Call-Depth`, and `X-CueMesh-Call-Chain` (automatic in `cuemesh mcp`). Cyclic or over-depth delegation is rejected deterministically with HTTP `409 Conflict`.
5. **Account & Secret Isolation**: All MCP state is scoped by `ScopedState` (ADR 0008). Child agent processes never inherit `CUEMESH_TOKEN`, and custom runtime YAML configs reject inline plaintext credentials (`api_key`, `token`, `password`, `secret`).

---

## 6. Headless Client Quick-Connect Configurations

### Codex CLI (`~/.codex/config.toml` or `extensions.toml`)

```toml
[mcp_servers.super-agent]
enabled = true
url = "http://127.0.0.1:7474/mcp/super-agent"
http_headers = { "X-CueMesh-Caller" = "codex" }
```

### Claude Code / Cursor / WorkBuddy (`mcp.json` — Streamable HTTP)

```json
{
  "mcpServers": {
    "super-agent": {
      "url": "http://127.0.0.1:7474/mcp/super-agent",
      "headers": {
        "X-CueMesh-Caller": "claude-code"
      }
    }
  }
}
```

### Any Stdio MCP Host (`mcp.json` — Local CLI Bridge)

```json
{
  "mcpServers": {
    "super-agent": {
      "command": "cuemesh",
      "args": ["mcp", "--mode", "super-agent", "--caller", "workbuddy"]
    }
  }
}
```

You can also generate any of these snippets automatically for a registered runtime:

```bash
cuemesh runtimes handshake <runtime-id> --mode super-agent --format codex_toml
```
