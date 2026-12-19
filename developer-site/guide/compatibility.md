# Compatibility matrix

Use one app credential per request. Send `Authorization: Bearer …` **or** `x-api-key`. The application has a fixed account, workspace and set of aliases. Never add tenant, URL or credential overrides to a request.

## App endpoints

| Request | Required grant or scope | Boundaries |
| --- | --- | --- |
| `GET /v1/services` | App key | Describes this app's service aliases and operations |
| `GET /v1/models` | App key | Model aliases, without upstream credential or endpoint discovery |
| `POST /v1/chat/completions` | OpenAI · `chat.completions` | Chat JSON or SSE, client tools |
| `POST /v1/responses` | OpenAI · `responses` | JSON or SSE, self-contained input, storage off |
| `POST /v1/messages` | Anthropic · `messages` | Messages JSON or SSE, client tools, `anthropic-version` |
| `POST /v1/services/{alias}/{capability}` | Named operation on this alias | JSON object, operation-specific result |
| `GET /native/{alias}/v1/issues/{issue_ref}` | Multica · `work.get` | Single issue read, scoped to the connection |
| `GET /native/{alias}/api/v1/entity/tasks` | ShotGrid · `work.list` | Project-scoped task list |

Only the directory accepts a query. Use `GET /v1/services?q=work` to search granted names, aliases, categories and operations. Check `gateway_version: 1` and the connection version. `configured` leaves availability unknown until a successful read. Resolve `dependency_missing` or `authorization_required` on the server. Send the selected `X-CueMesh-Connection` to reject changed destinations. [Download OpenAPI](./contracts.md) for the shared HTTP envelope. The [model guide](./model-gateway.md) documents the tested request bodies and streaming limits. A tools array asks a model to propose a call. The app must decide whether the call is authorized before executing it.

## Operation support

| Adapter | Declared capabilities |
| --- | --- |
| Multica v1 | `work.get`, `work.comment` |
| ShotGrid v1 | `work.get`, `work.list` |
| OpenAI-compatible v1 including Magpie | `models.list` checks the bound model with the supplier, `chat.completions` and `responses` require separate grants |
| GitHub 1 | `github.pulls.list` for one pinned repository through the local GitHub CLI |
| Local v1 | `agent.prompt`, `external.providers`, `tools.list`, `work.list` |
| Plugin v1 | Explicit read `operations` and separately approved `writes`, narrowed per binding |

Each binding can expose a subset. [Native requests](./connections.md) preserve the selected vendor's supported path and payload conventions. A shared operation can cover fewer fields. A local WorkBuddy session does not imply OpenAI compatibility. A model grant does not grant MCP tool execution, memory export or DCC access.

## Other authorization domains

The service-owner catalog under `/api/v1/integrations` has separate owner checks. Local task receipts use session and run IDs. [Super Agent](./super-agent.md) verifies the source binding and controls reply delivery. [Memory providers](./memory-providers.md) have their own policy. Never give a browser extension a server-owner token to make an app route work.
