# DCC Buddy Desktop actions

## Harness availability

The account-local harness selects the transport for the `surface-bridge` seam.
Use the existing profile patch to disable it independently of the MCP server:

```yaml
- id: surface-bridge
  disabled: true
```

The default, local, desktop and superagent profiles enable the seam; headless
and cloud disable it. Disabling does not grant or revoke an existing OS-level
permission, disconnect clients or undo actions already dispatched. The
automation tool and the surface MCP group are not available while disabled.
A targeted receipt is accepted only if its selected harness binding is still
current, including after a disable/re-enable or configuration change.
Clients must still satisfy the existing account, project, agent, session and
action checks. The built-in transport is currently the only executable
surface provider; declaring another entry alone does not install its runtime.
This is lifecycle wiring, not the new surface action schema or a Desktop plugin
package.

Call the automation MCP tool `control_desktop_ui` with flat arguments. For example, use
`{"action":"query_library","threadId":"thread-1","kind":"image","limit":10}`.
The following names are **action values**. The independent provider tool named
`list_collaboration_items` requires a provider handle and does not query Desktop.

| Action | Arguments |
| --- | --- |
| `get_collaboration_state` | Optional `source` and `project`. |
| `list_collaboration_items` | Optional `source`, `project`, `kind` (task, review, inbox), `limit`, `offset`. |
| `open_collaboration_item` | Current result `id`, optional `source` and `project`. |
| `query_library` | Optional `project`, `threadId`, `kind`, `query`, inclusive `from`, exclusive `to`, `limit`, `offset`. Use ISO dates or zoned times. |
| `open_library_item` | Current result `id` and optional `target` (preview or origin). |
| `manage_sidebar` | `operation` and the fields specified below. |
| `inspect_diagram` | `surface` (chat or report). |
| `inspect_conversation` | No parameters. Returns a display preference, mounted counts and local review status. |
| `set_conversation_display` | `display` and the previously observed `expected_display`. |
| `compose_home_art` | Use `operation` as described below to inspect or compose today's decorative New Chat illustration. |

For `compose_home_art`, first send `{"action":"compose_home_art","operation":"inspect"}`.
On request, use `operation: "compose"` with the exact returned `date` and `scene`,
a `palette`, a `layout` and one to three distinct `accents` in display order.
Desktop owns the local day. The design expires at local midnight or when the window's
connection changes. This action cannot change facts or start a provider.

Check `get_workspace_environment` for `availableUiActions` and
`desktopState.actionCatalogVersion` / `desktopState.actionCatalog`.
Optional `collaborationState` comes from a fresh targeted read. The server binds
the window to the current account, running turn, agent and session. Never supply
routing identities, credentials, grants or approval decisions. Pages default to
20 entries with a limit of 1–100 and a nonnegative offset.

For `navigate_view`, use `collaboration`, `work` or `trackers` for Collaboration,
`inbox` for attention, and `library` or `files` for Library.

For `manage_sidebar`, `list` takes no other fields. Other operations accept
`scope` (profile by default, or project). Use a version 1 `manifest` for
`validate`, `preview` or `install`, an `id` and `order` for `reorder`, an `id`
for `disable` or `remove`, and no additional fields for `rollback`. Changes require
a local user decision. On `approval_required` or `review_pending`, wait for review
and check `{"action":"manage_sidebar","operation":"list"}`. Never retry a proposal automatically.

A targeted response reports the correlated Desktop result. On
`panel_verification_failed`, inspect `partialFailure`, `leftOk`, `rightOk`,
`tabsPreserved` and `liveCallPreserved`. Opening a report confirms only the open
action. Check `inspect_diagram` for the actual rendering status. A timeout leaves
the outcome unknown. Legacy core dispatches return `verified: false`.

## Conversation display

Use an active scoped desktop connection. Read the current state with
`{"action":"inspect_conversation"}`. To change the profile preference on
request, pass the value returned in `display` as the expectation. For example,
`{"action":"set_conversation_display","display":"expanded","expected_display":"minimal"}`
requires the current display to be `minimal`. Both fields accept `hidden`,
`minimal`, `steps_only` and `expanded`. A conflict requires a fresh inspection.

The client counts the mounted transcript only, excluding settings examples.
A write requires a confirmed preference in storage and an applied render.
An inspection can also report `pending`, `unavailable`, `not_mounted` or
`mismatch`. Inspect after a missing receipt. Do not infer that a failed
operation left the preference unchanged.

The receipt includes only aggregate counters and closed status codes. It
never includes conversation content, command lines or provider reasoning.
`fullAccess.agentCanGrant` must be false. A local review state confers no
authority to configure, approve or submit a request.

With matching desktop sources, run `vx just test-agent-conversation-live ../cuemesh`
from the desktop checkout. This verifies the production dispatch path against
temporary SQLite history and a mounted conversation without a model request.

## Window registration and delivery

1. A desktop window opens the authenticated event stream at
   `GET /api/v1/client/actions/stream?after=0&clientId=<public-window-id>`.
   Use a distinct ID for each window. It is not a credential.
2. A compatible service returns an opaque `x-cuemesh-surface` response header.
   Keep it in memory for this stream only. Send it with the normal account
   authentication on `POST /api/v1/client/state` and
   `POST /api/v1/client/actions/result`. Never put it in a URL, snapshot,
   action, result, log or persistent store. Discard it on disconnect.
3. Advertise only operations the window can handle. A targeted action requires
   exactly one connected window for the calling turn's agent and conversation.
   Verify `targetClientId`, `agentId` and `sessionId` before handling a request.
   Return the original `actionId`, `seq` and `action` with the result.
4. A receipt goes to the requesting turn only. Targeted events do not replay
   after reconnect, and the public result lookup cannot retrieve them. A
   session change, cancellation, disconnect or six-second timeout invalidates
   the pending request. Recheck state before considering another mutation.

An older service omits the response header. Do not advertise scoped actions
on that connection. The public action POST cannot initiate a private request.
