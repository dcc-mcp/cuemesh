# CueMesh Issues, Deliverable Library & Custom Runtimes Contract

This document defines the HTTP/JSON contracts and architectural boundaries for three local-first CueMesh subsystems shared across Desktop, Web, Mobile, embedded DCC sidebars, and headless [`super-agent` MCP](super-agent-mcp-contract.md) clients:

1. **Unified Issue Spine & Bidirectional External Bridge** (`/api/v1/issues/*`)
2. **Global Deliverable Library & Thread Output Locator** (`/api/v1/library/outputs`, `/api/v1/sessions/{id}/outputs`)
3. **Private Local Custom Runtime Registry** (`/api/v1/custom-runtimes/*`)

All routes run behind CueMesh's standard `authenticate` middleware and ADR 0008 account scoping (`ScopedState`). Mutating routes require principal scope `*` or `account:write` and emit structured audit records.

---

## 1. Unified Issue Spine & Bidirectional Bridge (`/api/v1/issues/*`)

### 1.1 Architectural Boundary: `/api/v1/issues` vs `/api/v1/workspaces/{workspace}/work-items`

CueMesh deliberately maintains two complementary work models with clear ownership:

| Surface | Route Prefix | Purpose & Scope | Auth Model |
| --- | --- | --- | --- |
| **Unified Issue Spine** *(this contract)* | `/api/v1/issues/*`, `/api/v1/trackers/*`, `sa_issue` | Local-first personal & studio Issue hub (`CM-xxx`), 7-platform bidirectional bridge (Jira/TAPD/Multica/ftrack/FPT/Kitsu/AYON), PR Index, subagent bindings, deliverable auto-links, and arbitrary extensible `metadata`. | Owner / account token (`ScopedState`) |
| **Remote Workspace Ledger** *(see [frontend-contract.md](frontend-contract.md#workspaces-work-items-and-reviews))* | `/api/v1/workspaces/{workspace}/work-items/*` | Multi-tenant remote workspace triage ledger with versioned binary artifact uploads, reviewer device pairing (`cm_device_`), and signed HMAC webhook triggers. | Owner + scoped workspace/device grants |

### 1.2 Route Table

| Method & Route | Purpose |
| --- | --- |
| `GET /api/v1/issues` | Query issues with filters (`source`, `project`, `status`, `priority`, `q`, `session_id`, `has_pr`, `compact`, `limit`). Returns `count`, `compact`, `counts_by_status`, `sources`, `projects`, and `items`. |
| `GET /api/v1/issues/prs` | First-class PR index across all issues (`status`, `ci_status`, `repo`, `q`, `limit`) powering `PR \| Issues \| Projects` views. |
| `POST /api/v1/issues` | Create a native CueMesh Issue (`CM-xxx`, `201 Created`). Accepts optional initial `external_binding`, `session_binding`, `pr`, `metadata`, and `source_surface`. |
| `POST /api/v1/issues/import` | Promote/import an external tracker `WorkItem` (`{ tracker_id, external_id, project?, sync_direction? }`) into a deduplicated `CM-xxx` Issue (`reused: true \| false`). |
| `GET /api/v1/issues/{id}` | Read full `IssueRecord` (accepts either `iss_...` ID or human key `CM-101`) plus related `pending_approvals`. |
| `PATCH /api/v1/issues/{id}` | Update `title`, `description`, `status`, `priority`, `assignee`, `labels`, or merge arbitrary key/value `metadata`. Status changes mark non-pull external bindings `pending_push`. |
| `POST /api/v1/issues/{id}/sync` | Bidirectional sync (`direction: "pull" \| "push" \| "bidirectional"`, `dry_run` defaults to `true`, `status?`, `tracker_id?`, `approval_id?`). |
| `POST /api/v1/issues/{id}/sessions` | Bind a main chat thread or named subagent session to an issue (`relation: "primary" \| "subagent" \| "dispatched"`). |
| `POST /api/v1/issues/{id}/prs` | Link or update a Git PR/MR (`repo`, `number`, `title`, `url`, `branch?`, `status?`, `ci_status?`). Deduplicated by `(repo, number)`. |
| `DELETE /api/v1/issues/{id}/prs/{pr_id}` | Unlink a PR by its `pr_...` ID. |
| `POST /api/v1/issues/{id}/comments` | Append a comment; when `sync_external: true`, mirrors to the primary external binding with `dry_run` (default `true`) and PolicyGuard gating. |
| `POST /api/v1/issues/{id}/dispatch` | Spawn a Codex-style named subagent directly from the issue and automatically bind its `child_session_id`. |
| `GET /api/v1/trackers` | List configured external WorkTracker bridges with their `bridge_capabilities`. |
| `GET /api/v1/trackers/{id}/items[/{external_id}]` | Query or read normalized AYON-hierarchy `WorkItem`s directly from an external tracker. |
| `POST /api/v1/trackers/{id}/items/{external_id}/{transition\|comment\|dispatch}` | Direct `dry_run` + PolicyGuard transition/comment, or one-click WorkItem→SuperRun dispatch. |
| `GET /api/v1/inbox/needs-you` | Orca-style unified inbox aggregating pending PolicyGuard approvals, failed runs, and blocked items. |

### 1.3 Canonical `IssueRecord` Schema & Extensible Metadata

- **Normalized Lifecycle (`WorkStatusState`)**: `not_started`, `in_progress`, `review`, `blocked`, `done` (normalized from AYON, ShotGrid/FPT `wtg/ip/wfa/rev/rtk/fin`, Kitsu, ftrack, Jira, TAPD, Linear, Multica, GitHub, and Chinese status names, with optional per-tracker `status_map` override).
- **Item Kind (`WorkItemKind`) & `raw_type` (Jira / Linear / TAPD / CG Standard)**:
  - Normalized enum: `epic`, `story`, `task`, `bug`, `subtask`, `dcc_task`, `review_note`, `issue` (follows Atlassian Jira's unified-Issue model where `Task` and `Sub-task` are Issue types on the same `/api/v1/issues` spine rather than a separate resource table, keeping `/api/v1/tasks` exclusively for CueMesh's runtime execution queue).
  - `raw_type`: optional original type label preserved verbatim across bridges (e.g., Jira `"Sub-task"` / `"Task"` / `"Epic"` / `"Incident"`, TAPD `"需求"` / `"任务"` / `"缺陷"`, ShotGrid `"Task"`).
- **Parent / Subtask Hierarchy (`parent_id`, `parent_key`, `subtasks`)**:
  - `IssueRecord` and `WorkItem` carry optional `parent_id` and `parent_key` to represent Jira `Epic → Story/Task → Sub-task`, Linear `Issue → Sub-issue`, TAPD `Story → Task`, and Main Agent → Subagent subtask trees.
  - Importing an external child issue (`POST /api/v1/issues/import`) automatically resolves its external `parent_key` to the already-imported CueMesh `CM-xxx` parent when present.
  - `GET /api/v1/issues/{id}` returns a `subtasks[]` array of direct children alongside `issue` and `pending_approvals`; `GET /api/v1/issues?compact=true` includes `raw_type`, `parent_id`, `parent_key`, and `subtask_count`.
- **Atlassian Jira REST API v3 Compatibility**:
  - The `jira` driver natively parses Jira v3 nested payloads (`key` + `fields.summary`, `fields.description` including Atlassian Document Format (ADF), `fields.issuetype.name` + `.subtask`, `fields.parent.id`/`.key`, `fields.status.name`, `fields.priority.name`, `fields.assignee.displayName`, `fields.project.key`, `fields.labels`) and executes transitions via `GET/POST /rest/api/3/issue/{key}/transitions` and comments via `POST /rest/api/3/issue/{key}/comment` (falling back seamlessly to flat `/items/{key}` proxies when 404/405).
- **Hierarchy (`WorkFolder`)**: AYON-style `{ project, folder_type, path, external_id?, parent_id? }`.
- **Bindings**:
  - `external_bindings`: `ExternalIssueBinding[]` (`tracker_id`, `driver`, `external_id`, `external_key?`, `url?`, `sync_direction`, `sync_state: local_only | synced | pending_push | pending_pull | conflict`, `last_synced_at?`, `remote_status?`, `raw_metadata`)
  - `bound_sessions`: `IssueSessionBinding[]` (`session_id`, `parent_session_id?`, `agent_id`, `label?`, `role?`, `relation`, `state: working | needs_input | completed | failed`, `bound_at`)
  - `linked_prs`: `IssuePrLink[]` (`id`, `repo`, `number`, `title`, `url`, `branch?`, `status: draft|open|merged|closed`, `ci_status: passing|failing|pending|unknown`, `linked_at`)
  - `linked_artifacts`: `IssueArtifactLink[]` (`output_id`, `kind`, `title`, `path`, `preview_url?`, `session_id?`, `message_id?`, `created_at`)
  - `metadata`: `BTreeMap<String, Value>` — arbitrary custom attributes (e.g., `sprint`, `story_points`, `project`, `cut_in`, `cut_out`, `source_surface`) preserved round-trip without schema migrations.

> **Client deserialization note**: Empty `Vec` and `BTreeMap` fields use `skip_serializing_if` on the wire. Frontend clients MUST normalize optional arrays (`external_bindings ?? []`, `bound_sessions ?? []`, `linked_prs ?? []`, `linked_artifacts ?? []`, `comments ?? []`, `labels ?? []`).

### 1.4 Bridge Capability Matrix (`IssueBridgeCapabilities::for_driver`)

Every source returned in `GET /api/v1/issues` (`sources[]`) and `GET /api/v1/trackers` declares its capability contract:

| Driver Family | `read` | `create` | `transition` | `comment` | `pr_link` | `artifact_attach` | `bidirectional_sync` | `custom_metadata` | `dry_run_gate` |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `local` / `native` | Yes | Yes | Yes | Yes | Yes | Yes | No | Yes | No |
| `jira`, `tapd`, `multica`, `linear`, `github` | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| `dcc-mcp-fpt`, `fpt-cli`, `shotgrid`, `ftrack`, `kitsu`, `ayon` | Yes | Yes | Yes | Yes | No | Yes | Yes | Yes | Yes |
| `generic`, `mcp-bridge`, custom plugins | Yes | No | Yes | Yes | No | No | Yes | Yes | Yes |

### 1.5 Structured Query Syntax (`?q=...`) & Multi-Surface Projections

Both `GET /api/v1/issues?q=...` and `sa_issue(action="list", q=...)` parse Orca/Linear-style filter tokens alongside free text (space-separated, AND semantics):

- **State & Type Flags**: `is:pr`, `is:issue`, `is:task`, `is:subtask`, `is:top_level`, `is:open`, `is:closed`, `is:done`, `is:blocked`, `is:review`, `is:in_progress`, `is:active`, `is:local`, `is:synced`
- **Scoped Facets**: `type:<kind|raw_type>`, `kind:<kind>`, `parent:<id_or_key>`, `source:<tracker_id|driver|local>`, `status:<raw_or_normalized>`, `priority:<val>`, `project:<name>`, `assignee:<substr>`, `label:<name>`
- **PR Index (`GET /api/v1/issues/prs?q=...`)**: Supports `is:pr`, `is:open`, `is:merged`, `is:closed` plus free-text match against PR title, repo, branch, issue key, and issue title.
- **Compact Multi-Surface Projection (`?compact=true`)**: Designed for Mobile viewports and narrow embedded DCC sidebars (Maya/Blender/Houdini/Unreal AuroraView docks). Returns lightweight summary objects with `id`, `key`, `kind`, `raw_type`, `parent_id`, `parent_key`, `subtask_count`, `title`, `status_state`, `raw_status`, `priority`, `assignee`, `dcc_app`, `sources[]`, `session_count`, `pr_count`, `artifact_count`, and `updated_at`.

### 1.6 Automatic Subagent Issue Binding

`POST /api/v1/sessions/{id}/subagents/assign`, `cuemesh_subagent(spawn)`, and `sa_dispatch(subagent_spawn)` accept:
- `issue_id`: bind the child subagent to an existing `iss_...` or `CM-xxx` issue (and automatically move a `not_started` issue to `in_progress`).
- `auto_create_issue: true`: if neither `issue_id` nor a parent-session issue exists, automatically create a `CM-xxx` issue (`labels: ["auto-subagent"]`) bound to the worker.

---

## 2. Global Deliverable Library & Thread Output Locator

### 2.1 Routes

| Method & Route | Purpose |
| --- | --- |
| `GET /api/v1/library/outputs` | Search all deliverables globally (`q`, `kind`, `session_id`, `issue_id`, `limit`). Combines explicitly registered outputs with automatic media/file extraction from the 40 most recent persisted sessions. Returns `count`, `facet_counts`, and `items`. |
| `GET /api/v1/sessions/{id}/outputs` | Locate outputs produced inside one conversation thread (`q`, `kind`, `include_subagents` default `true`, `limit`). Includes `message_id` and `turn_index` for exact jump-to-turn anchoring. |
| `POST /api/v1/sessions/{id}/outputs` | Explicitly register an output (`201 Created`). Automatically resolves `issue_id`/`CM-xxx` (or inherits the session's bound issue) and appends an `IssueArtifactLink` onto `issue.linked_artifacts`. |

### 2.2 `OutputAssetKind` Classification

When `kind` is omitted on registration or during message scanning, CueMesh classifies deliverables deterministically from `mime_type` or file extension:

| `kind` | Recognized Extensions / MIME Prefixes |
| --- | --- |
| `video` | `video/*`, `.mp4`, `.webm`, `.mov`, `.m4v`, `.mkv`, `.avi` |
| `image` | `image/*`, `.png`, `.jpg`, `.jpeg`, `.webp`, `.gif`, `.svg`, `.exr`, `.bmp` |
| `audio` | `audio/*`, `.mp3`, `.wav`, `.ogg`, `.m4a`, `.flac`, `.aac` |
| `space` | `text/html`, `.html`, `.htm` |
| `model3d` | `model/*`, `.glb`, `.gltf`, `.usd`, `.usda`, `.usdc`, `.usdz`, `.fbx`, `.obj`, `.blend`, `.ma`, `.mb`, `.hip`, `.hiplc`, `.max` |
| `document` | `.md`, `.markdown`, `.pdf`, `.txt`, `.csv`, `.docx`, `.pptx`, `.xlsx`, `.srt` (default fallback) |
| `code` | `.rs`, `.ts`, `.tsx`, `.js`, `.jsx`, `.py`, `.json`, `.yaml`, `.yml`, `.toml`, `.css`, `.sh`, `.ps1` |
| `archive` | `.zip`, `.tar`, `.gz`, `.7z`, `.otiod` |

Deduplication key per persisted store is `(session_id, path)`; persisted capacity is bounded at 800 explicit records.

---

## 3. Private Local Custom Runtime Registry (`/api/v1/custom-runtimes/*`)

### 3.1 Open-Source Isolation Guarantee

Private studio clients, internal model proxies, and custom issue trackers are persisted strictly outside source control at **`$CUEMESH_HOME/runtimes/<id>.yaml`** (never hardcoded into public repositories).

Supported open protocol connectors (`CustomRuntimeKind`):
- `codex-app-server`: Local Codex engine exposing `codex app-server` + dynamic `config.toml` (auto-detects ephemeral proxy ports and active models on live probe).
- `acp-cli`: Local stdio CLI / Agent Client Protocol runtime.
- `model-api`: OpenAI Chat/Responses, Anthropic, or Gemini-compatible HTTP gateway.
- `mcp-remote`: External Streamable HTTP or stdio MCP server.
- `work-tracker`: External production/issue tracker (`local`, `multica`, `kitsu`, `ayon`, `dcc-mcp-fpt`, `fpt-cli`, `ftrack`, `linear`, `jira`, `tapd`, `github`, `mcp-bridge`, `generic`).
- `a2a-peer`: External Agent-to-Agent JSON-RPC peer.

### 3.2 Subscription Reuse & Dual-Mode Chat Projection

Each `CustomRuntimeSpec` declares:
- `auth_mode`: `inherit_session` *(default — reuses the local CLI/desktop app's existing login/subscription)*, `oauth_local`, `secret_ref`, or `none`.
- `subscription_label`: optional human label shown in chat switchers (e.g., `"Local Pro Subscription"`).
- `chat_enabled` *(default `true`)* & `delegate_enabled` *(default `true`)*.

Enabled `outbound` or `bidirectional` agent runtimes (`codex-app-server`, `acp-cli`, `model-api`) with `chat_enabled || delegate_enabled` are **hot-projected into `/api/v1/agents`, `/api/v1/runtimes`, and `/api/v1/super/discover` with zero restart**, carrying normalized capability tags:
`custom-runtime`, `auth:<mode>`, `chat-enabled`, `delegate-enabled`, and `sub:<subscription_label>`.

### 3.3 Route Table & Security Guarantees

| Method & Route | Purpose |
| --- | --- |
| `GET /api/v1/custom-runtimes` | List all specs with cached `health` and `projected_agent` flag. |
| `POST /api/v1/custom-runtimes` | Validate and atomically write `$CUEMESH_HOME/runtimes/<id>.yaml` (`201 Created`). |
| `GET /api/v1/custom-runtimes/{id}` | Fetch one runtime spec and health snapshot. |
| `PATCH /api/v1/custom-runtimes/{id}` | Update metadata, `enabled`, `auth_mode`, `subscription_label`, `chat_enabled`, `delegate_enabled`, or merge `config` keys (`null` deletes a key). |
| `DELETE /api/v1/custom-runtimes/{id}` | Remove runtime and delete its YAML file. |
| `GET /api/v1/custom-runtimes/{id}/export` | Return a team-shareable redacted spec & YAML (`C:\Users\<user>`, `/Users/<user>`, `/home/<user>` replaced with `<USER_HOME>`, timestamps stripped). |
| `POST /api/v1/custom-runtimes/{id}/probe` | Run live protocol-aware health probe and cache latency/models/endpoint. |
| `POST /api/v1/custom-runtimes/{id}/handshake` | Preview or apply bidirectional config (`format: codex_toml | mcp_json | stdio_cli | a2a_card`, `mode: super-agent | legacy`). |

Security guarantees enforced by `CustomRuntimeSpec::validate()` and `apply_handshake_to_file()`:
1. **Zero Plaintext Credentials**: Fields named `api_key`, `apikey`, `token`, `access_token`, `bearer_token`, `password`, `secret`, `script_key`, or `private_key` anywhere inside `config` return `400 Bad Request`. Only indirect references (`secret_ref` / `token_env` with `env:VAR`, `secret:NAME`, `keychain:NAME`, `dpapi:NAME`, or `UPPER_SNAKE_ENV`) are accepted.
2. **Safe Runtime IDs**: `2..=64` lowercase ASCII alphanumeric / `-` / `_` characters (prevents path traversal).
3. **Non-Destructive Handshake Apply**: `apply: true` rejects `..` path segments, requires `.toml` for `codex_toml` or `.json` for `mcp_json`, creates `<target>.bak-cuemesh-<YYYYMMDDHHMMSS>` before modifying an existing file, and merges only the target server section without clobbering existing entries.
