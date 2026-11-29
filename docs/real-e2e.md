# CueMesh real environment checks

For WeCom, Feishu, and Monica, keep platform credentials in the process environment. Do not
put the values in a manifest, SQLite database, issue, or chat message.

## Local discovery and Desktop-managed DCC gateway

Start with the DCC MCP Desktop gateway on `127.0.0.1:9765` and the repository
fixture. An ephemeral port demonstrates discovery without relying on a known
listener address. Use a separate `CUEMESH_HOME` for this test.

```powershell
cuemesh check --dir .\examples\cuemesh
cuemesh daemon start --dir .\examples\cuemesh --bind 127.0.0.1:0
$state = cuemesh daemon status | ConvertFrom-Json
$base = "http://$($state.endpoint.bind)"
Invoke-RestMethod "$base/api/v1/runtime"
Invoke-RestMethod "$base/api/v1/agents"
```

Launch Desktop with the same `CUEMESH_HOME`. Its CueMesh workbench should connect
without address entry. A credential-protected listener fills in the address and
prompts for the token. The Python SDK can resolve the same listener with
`CueMeshClient.discover()`. Web Chat's Vite server and preview proxy discover it
when `CUEMESH_API_URL` is unset. AuroraView can open that local Web Chat URL.

In Desktop, open **CueMesh 实例设置** to save named CueMesh service addresses for
other machines. Give each test service its own database and create a distinct
session in each. Connect to each address from Settings or the workbench header,
then compare the visible history with `GET /api/v1/sessions` on that service.
Check that switching clears the open conversation and DCC selection. Restart
Desktop and confirm that it connects to the local service automatically and
still lists the saved addresses. Access tokens are held for the current Desktop
process. After restart, enter the token for a protected remote instance in
Settings before reconnecting.

For the viewport check, select a GUI application from **场景实例** and click
**获取 DCC 视口画面**. Verify that the preview shows the selected application's
view and that switching to another instance clears the previous image.

On 2026-11-29, Desktop switched among three live CueMesh services with
separate SQLite databases on the same Windows machine. The visible session
history matched the service on each switch. After restarting Desktop, both
saved addresses remained available and the workbench connected to the local
service again. Editing the active address disconnected the old service and
cleared its session list. Reconnecting loaded the new service's history.
The right pane displayed a captured frame from Blender 5.1.1 GUI. The same
viewport endpoint returned a PNG in about three seconds.

List tools through each agent's MCP tools endpoint. Use the full tool slug to
call a read-only Blender or Unreal tool, compare the returned gateway
`request_id` with `GET /v1/debug/calls`, and check the persisted CueMesh run via
`GET /api/v1/runs/{id}`. Required results are the expected DCC instance ID and a
successful receipt from both systems. Load and retry a declared skill if the
gateway reports it as unloaded.

For the entry protection check, remote mode and non-loopback bind both require
a token. With a token configured, confirm HTTP 401 for missing or incorrect
credentials and HTTP 200 with the correct token. Keep one SQLite volume per
CueMesh deployment.

For the avatar check, use `examples/blender-studio` and open the Agent profile
in Desktop settings. Select a bundled avatar and save it. Read the profile
back through `GET /api/v1/agents/{id}` and open the same profile in Web Chat.

### Local results on 2026-11-28

| Check | Evidence |
| --- | --- |
| A and C | `examples/cuemesh` loaded four manifests and three agents. Blender frame range and Unreal actor listing went through the same gateway. Both initial calls matched gateway request IDs and persisted CueMesh tool runs. Unreal returned a job, which reached `completed` through `jobs_get_status` on the same instance. The Blender agent rejected a fully qualified Unreal slug. |
| B | DCC-CUA reopened the Desktop call view after rebuilding. The list contained the live Blender frame range, Unreal actor listing, and Unreal job status tool rows. |
| K | Daemon discovery worked on a system-assigned port. Desktop and Python discovered the listener, and the Web Chat proxy used it from an AuroraView window. A stopped test worker restarted and republished its PID. Both Windows state files had one owner-only access rule. |
| L | Remote and non-loopback processes rejected startup without a token. A protected listener returned 401 for missing and incorrect credentials and 200 for the correct credential. |
| Avatars | Desktop saved an Open Bot Avatar preset through the profile API. A bundled avatar rendered locally in AuroraView Web Chat. |

The Desktop checkout used its existing 0.20.53 core pin during this check.

### Verify supervision and staged upgrades

Run the supervisor in a separate `CUEMESH_HOME` with a loopback listener and
`CUEMESH_AUTO_UPGRADE=apply`. Use a local release manifest pointing to a
built CueMesh binary. Confirm that `update check` leaves the staging directory
untouched and that `update apply` rejects a wrong SHA-256. Schedule a future
Claude Code turn, stage the verified binary, and terminate only the supervised
worker. Use `daemon status` to find the new listener and check the task and
session there.

The 2026-11-29 check verified that staging kept the live worker in place.
The supervisor restarted the worker from the staged binary, republished its
new PID and listener, and completed the scheduled turn from the same SQLite
database. The session contained one assistant reply. A separate run also
reclaimed a task that had already started before termination and completed it
after the old worker's lease expired. Modifying a staged binary caused the
supervisor to launch the current binary on the next worker start.

### Verify the management CLI

Start CueMesh with an isolated manifest directory and database. Let the CLI
discover the assigned loopback port from `CUEMESH_HOME`. With a local test
token configured, check that HTTP rejects requests without authorization and
that the CLI can list the agents and sessions.

The 2026-11-29 run used `sessions send` to record an identifier and
`sessions run` to ask live Claude Code to recall it from the same session.
`runs events` returned the completion event, and `runs get` and
`sessions messages` returned the expected output and source context.
`tasks list` and `tasks get` showed a scheduled task, and
`tasks cancel` persisted its cancelled state.

The same run created an agent, updated its name, disabled an agent declared
in two files, and deleted a single declaration from Cuefile. An invalid
entrypoint left the file hash intact. Ambiguous deletion returned HTTP 409.
After a real daemon restart, the updated agent appeared, the disabled and
deleted agents were absent, and the conversation history remained.

### Select a running DCC from chat

Open a shared CueMesh conversation in an AuroraView host panel. Open the
composer's `@` menu and search by application, version, or scene basename.
Select an instance, send a message, and verify that the persisted user and
assistant messages use the same `context.attrs.gateway_session`. Check
`dcc.context.resolved` in the run stream for the selected instance's diagnostic
receipt.

Verified with Blender 5.1.1 and Claude Code. While several Blender instances
were registered, a basename search selected a separate headless instance.
The diagnostic receipt and both persisted messages identified that instance,
and the reply appeared in the original Blender panel. The source Blender
adapter reported the basename. Installed adapter 0.1.43 omitted the filename
from its gateway registration.

Desktop opened the same session, found the same instance with an application,
version, and basename query, and sent a new turn. Claude Code recalled the
exact identifier from the first turn. Desktop displayed the reply, and the
stored message retained the selected instance and file.

The instance list and captured context distinguished `gui` from `standalone`
for real Blender 5.1.1 and Maya 2026 processes. The AuroraView picker showed the
mode next to each instance. The Desktop query `@maya standalone` returned
the Maya 2026 standalone process. Existing standalone workers that inherited the
gateway's GUI default need to re-register with the corrected bootstrap or the
DCC-specific `DCC_MCP_<DCC>_INSTANCE_TYPE=standalone` setting.

### Confirm and continue a scene plan across clients

Use `examples/blender-studio` with a disposable Blender scene. In a Maya
AuroraView dock, select the Blender instance with `@` and ask the Claude Code
agent to create a mesh and key its location. Check the scene through the
gateway while the plan is waiting for confirmation. Click **确认并执行** in
the dock. Read the execution via `GET /api/v1/sessions/{id}/dcc-plan` and
verify the resulting object and keys separately through DCC-MCP.

Open that conversation in Desktop, target the same instance, and request a
modifier and one more key. Confirm the second plan and verify that the original
keys are still present. Both clients use the same CueMesh plan API and show the
completed steps persisted in that conversation.

The 2026-11-29 local run used Maya 2026 and Blender 5.1.1 Standalone.
The object was absent before approval. The sidebar completed six steps,
placed the object at `(2, 3, 0)`, and added location keys at frames 1 and 24.
Desktop completed four more steps on the same mesh. Blender reported a
three-segment bevel with width 0.1 and location keys at frames 1, 24, and 48 on
all three axes. The object was at `(4, 3, 0)` on frame 48.

3ds Max 2024 opened the same conversation in its native Qt dock. The dock used
an AuroraView wheel built for the host's Python 3.10 and a process-specific
WebView2 data directory. After a manual Send click, Claude Code recalled the
mesh name from the shared history. The turn completed once and its
`dcc.context.resolved` event carried a scene query receipt for the 3ds Max GUI
instance.

### Refresh an open conversation across clients

Open the same CueMesh conversation in two native AuroraView docks and in
Desktop. Submit a new prompt to that session from a separate client. Leave the
receiver windows on the same conversation while the user message and the final
assistant reply arrive. Create a second session to check that it appears in
the index while the original conversation stays selected.

The 2026-11-29 test used the Maya 2026 and 3ds Max 2024 docks and a local
DCC-MCP Desktop build with live Claude Code. Both docks rendered the first
reply without reloading. Desktop displayed the next turn while already on the
original conversation and added the new session to its history. A reconnection
with `Last-Event-ID` replayed the reply event. Each turn persisted one user
message and one assistant reply. A subsequent Send click in Desktop
produced a turn attributed to `dcc-mcp-desktop`. Its final reply appeared in
both already-open DCC docks without a reload.

The native Blender 5.1.1 GUI panel then joined the same session and displayed
the Desktop turn from history. With all four clients left on that conversation,
a CLI run bound to the Blender GUI produced `CUE_SYNC_FOUR_CLIENTS_6142`.
Exact-window DCC-CUA captures confirmed that Desktop and the Maya, Blender,
and 3ds Max panels all rendered the same reply without a reload. The run
retained the Blender GUI instance and the read-only gateway receipt.

The Maya 2026 native dock reopened the Desktop turn in the shared session and
sent a new message to a standalone Maya instance. The run's diagnostic receipt
and persisted reply retained that instance, and Claude Code returned the exact
identifier from the opening turn.

### Resolve file references in native panels

The Maya and Blender panels opened the same SQLite-backed conversation. DCC-CUA
clicked Send with `看看这个文件` in each host, both using the current-host target.
The Blender panel rendered the Maya turn and its source label automatically.
The two turns emitted `dcc.context.resolved` with separate request IDs and
the exact Maya GUI and Blender GUI instance IDs. Both user messages and both
replies preserved the captured context. Maya's scene query provided the saved
`.ma` basename when the registration omitted the document. Blender reported
the unsaved `Scene`, and the agent used that state for the second request.

The final check used a local SQLite copy and a fresh CueMesh build. After the
Studio instructions were updated, a second Maya Send click produced a reply
with the captured basename and version. No tool-call markup or absolute
file path appeared in that reply. All four clients rendered it in the open
conversation without reloading, and the database gained one user/reply pair.

The Unreal gateway tool run passed separately. The optional native panel
check was skipped because the registered editor process did not expose a
native window handle for the AuroraView dock test.

### Confirm a native Maya plan once

The previous build returned HTTP 404 for approval of a ten-step plan bound
to Maya because approval looked up Blender instances. The new build opened the
same plan from a SQLite copy and rejected a Blender instance ID for it.

In a separate Maya standalone test scene, Claude Code proposed ten spheres in
one plan. One approval completed all ten steps. Replaying the approval returned
the same execution record. The scene gained exactly the ten expected nodes.
The Blender test scene had the same object inventory until its own approved
cube plan ran. Claude Code also read back the ten exact Maya names through the
automatically connected, instance-scoped MCP tool. The trace recorded the Maya
instance for that tool invocation.

The AuroraView docks showed different native target defaults. The Blender
MCP menu displayed Skills returned for that instance. Desktop started in global
context, and a global request to create objects asked for an `@` target before
producing an executable plan. A DCC-CUA click selected Blender in Desktop's
`@` menu and the MCP panel displayed that instance's Skills and tool counts.

## Claude Code through Web, Desktop, and WeCom

Run the example with a signed-in Claude Code installation available on PATH.
Run only one CueMesh process for each WeCom bot.
On Windows, set `entrypoints.acp.command` to the full path to `claude.exe`
if Claude is installed through a shim outside the standard npm layout.

```powershell
$env:CUEMESH_WORKSPACE = (Get-Location).Path
cuemesh serve --bind 127.0.0.1:7476 --dir .\examples\claude
```

Open `http://127.0.0.1:7476/` in a WebView or connect to that address from
**Agent 接入 → CueMesh** in DCC-MCP Desktop. Send a message asking for the
configured test code, and include a unique identifier for the agent to remember.
Expect `CUEMESH_CLAUDE_OK`. Send a second message in the same session asking
for the identifier, then reopen the session and check both turns.

To use the WeCom bot, supply the two WeCom environment variables before
starting the service. Check `GET /api/v1/channels` for `connected: true`.
Send the same two messages to the bot and confirm that both answers appear in
the client. Reopen the WeCom session from Desktop to inspect the shared history.
The manifest contains the agent's avatar, display name, and custom instructions.

### Agent workspace, MCP Apps, and DCC viewport

- Install the AuroraView Agent Workspace registry item in a clean React
  project with shadcn. The CLI copies the editable components, stylesheet,
  and MIT license. Type-check the installed files.
- In the standalone AuroraView window, use DCC-CUA to move each separator
  and reload the workspace. Open an existing conversation and keep the
  history in the same CueMesh database.
- Choose a Blender Standalone instance using the composer picker and click
  Send. The real Claude Code turn returned the acceptance marker. CueMesh
  recorded a successful `list_scene_objects` tool call for the selected
  instance.
- Open a proposal for a cube in a disposable Blender scene. The MCP Apps
  view rendered the proposed primitive inline. Click the host confirmation
  button once and verify the execution reports one completed step. The
  scene inspection found exactly one object with the proposal's name.
- On the updated endpoint, request a frame from real Maya and Blender GUI
  instances. Both returned binary PNG with the source aspect ratio and
  `Cache-Control: no-store`. The Blender JSON response also returned a
  usable PNG data URL for Desktop. The test sampled about 2.3 seconds for
  Maya and 3.3 seconds for Blender through CueMesh and the gateway. The
  previous Blender viewport-render path took about 9.3 seconds in the
  same local environment.
- In AuroraView, select the Blender GUI instance with `@` and click to
  capture its viewport in the right pane. Switch to the Maya GUI instance
  in the same conversation. The Blender frame clears and the next capture
  displays Maya's viewport. The Standalone target showed a GUI-only hint.

### AuroraView on Windows

Check out the [standalone Agent UI](https://github.com/try-auroraview/auroraview-agent-ui)
in a sibling `auroraview-agent-ui` directory. The `install-web` recipe builds
the component and installs the Web Chat dependencies.
The local workspace uses the same chat and avatar components as Desktop.

Cross-host check with the local DCC-MCP Desktop gateway and a real Claude Code
agent:

- Three prompts in one CueMesh session used live Maya, Blender, and 3ds Max
  context. All three produced a `dcc.context.resolved` event with the expected
  instance ID and gateway request ID. The second and third responses recalled
  the identifier from the first prompt. Message history retained each prompt's
  original host context.
- A context with Maya as the app and Blender's instance ID failed before agent
  dispatch. Reusing its idempotency key with a different context returned
  HTTP 409.
- The standalone AuroraView window displayed that shared transcript in the
  compact workspace. This checks the WebView layout and persisted history.
- Blender 5.1.1 displayed the same session in a native editor split.
  DCC-CUA entered a one-character probe and clicked Send. CueMesh persisted
  the user message and live Claude Code reply under the existing session,
  recorded the matching Blender gateway receipt, and displayed the reply in
  the split. The earlier three-host API run verifies identifier recall.

Maya and 3ds Max use the Qt dock entry points in AuroraView's
`examples/cuemesh_sidebar.py` after the host main window becomes visible.
Blender uses the `show_blender` entry point with the registered AuroraView
Blender extension. On Windows with Python 3.12+, this mounts CueMesh Chat in a
native Blender editor split. Build the extension with the `auroraview-offscreen`
wheel and configure the verified renderer bundle first. The page sends its
turns through the CueMesh HTTP API and receives DCC results through the same
gateway as Desktop.

The verified renderer bundle and extension package establish build readiness.
The in-host acceptance check must still click Send and observe the durable
reply on the shared CueMesh session from each host.

Open the same Web console with the native AuroraView launcher.

```powershell
auroraview-cli.exe run --url http://127.0.0.1:7476/ --title CueMesh-AuroraView
```

Bind DCC-CUA to the launched window's exact PID and HWND. The Python module
launcher owns its window through the Python interpreter, which DCC-CUA treats
as a restricted application. The native launcher gives AuroraView its own
executable identity. In the Web console, enter the test prompt and click
**发送**. Verify the assistant response in the window and the same two messages
in the CueMesh session history.

## WorkBuddy and WeCom

Set the workspace used by the local ACP process and the two WeCom variables.

```powershell
$env:CUEMESH_WORKSPACE = "C:\path\to\workspace"
$env:CUEMESH_WECOM_BOT_ID = "..."
$env:CUEMESH_WECOM_SECRET = "..."
```

Start CueMesh with `examples/workbuddy` and inspect the connection state.

```powershell
cuemesh serve --mode local --bind 127.0.0.1:7492 --dir .\examples\workbuddy
Invoke-RestMethod http://127.0.0.1:7492/api/v1/channels
```

The WeCom channel must report `configured: true`, `transport: "websocket"`,
and `connected: true`. Send one message to the bot from the enterprise WeChat
client and verify the same session receives the user and assistant messages.

## Personal WeChat

Use the [iLink bridge](wechat.md) and confirm pairing in the personal WeChat
client. Send a unique test phrase, check that CueMesh saved the user message and
Claude reply in the same session, and confirm the reply appears on the phone.
Open the conversation from the CueMesh inbox in Desktop to check shared history.

## Feishu

Set the callback verification and application credentials.

```powershell
$env:CUEMESH_FEISHU_VERIFICATION_TOKEN = "..."
$env:CUEMESH_FEISHU_ENCRYPT_KEY = "..."
$env:CUEMESH_FEISHU_APP_ID = "..."
$env:CUEMESH_FEISHU_APP_SECRET = "..."
```

Point the application event callback to
`/api/v1/channels/feishu/events`. The callback must pass URL verification and
signature verification. A real message should create one session message,
run the configured ACP agent, and send the final text through the Feishu Open
API.

## Monica

The Monica adapter uses the logged-in token supplied through
`CUEMESH_MONICA_TOKEN` and the workspace from `CUEMESH_MONICA_WORKSPACE`.
If the host security layer returns HTTP 403, confirm the `cuemesh.exe` network
access rule in the host security application, then retry the skills endpoint.
CueMesh maps this condition to HTTP 403 and does not retry around the host
security policy.

## DCC-MCP remote gateway

Set `CUEMESH_DCC_MCP_URL` to the DCC-MCP remote listener reachable from the
runtime host. For a Podman machine, use the machine's actual host gateway
address when `host.containers.internal` resolves to an unusable address.
The runtime and DCC checks are visible through `/api/v1/runtimes` and the
agent MCP tools route.

### Podman simulated remote worker

Run CueMesh and a DCC-MCP gateway with headless Blender in separate containers
on one Podman network. Give the DCC container the `dcc` network alias and set
`CUEMESH_DCC_MCP_URL=http://dcc:9765` on CueMesh. Publish the CueMesh HTTP port
on the Windows loopback interface, set a test `CUEMESH_TOKEN`, and use a named
volume for `CUEMESH_HOME`. Compare a request without a token to one with the
token before running the scoped DCC calls.

On 2026-11-29, Windows CueMesh returned six objects from a local Blender GUI.
The Podman instance returned HTTP 401 without a token and HTTP 200 with it.
Desktop connected to the authenticated Podman instance and displayed its
persisted session using the saved instance address.
Through CueMesh, the separate Linux Blender 5.1.1 process created a cube,
recorded location keys at frames 1 and 24 on all three axes, and evaluated the
positions `(0, 0, 0)` and `(2, 3, 1)` at those frames. All ten calls returned
the Linux instance ID and a gateway request ID and persisted as successful
CueMesh runs. Restarting the CueMesh container preserved the session and all
ten runs, and CueMesh rediscovered the same Blender instance. Blender used
adapter 0.1.43 with the workspace action-slot and explicit-frame keying fixes.
The Podman instance returned HTTP 404 for the Windows GUI instance ID. The
direct Podman VM request to the Windows gateway timed out.

### Team handoff across DCC roles

Load `examples/cuemesh` and choose a disposable Blender instance. In
Desktop, open **团队执行**, select the Blender workflow and the exact target,
then run it using a unique `object_name`. The [team API](frontend-contract.md#team-workflows)
can run the same Cuefile definition. Verify that the animation role used the
name returned by the modeling tool, and that the checking role received six
location keys and the expected evaluated positions at frames 1 and 24.

On 2026-11-29, Windows and Podman both completed all nine DCC steps and
returned a gateway request ID for each step. Repeating the same idempotency
key returned the original run in both environments. Podman returned 401 for
an unauthenticated request and 404 for a Windows-only Blender instance ID.
An additional Windows workflow handed the actual model name to local Claude
Code in its own ACP child session. Claude returned that exact name and the
team completed ten steps across four roles.

Desktop selected the disposable Windows instance and triggered a fresh
nine-step run. The app selected that run in its history, and the backend
returned the expected instance ID and six keys. After restarting the Podman
CueMesh container, its completed run still returned all nine gateway receipts.

### Bot dispatch and reference-image modeling

On 2026-11-29, a saved Bot ran the Blender workflow both manually and from a
due schedule on Windows and on Podman. Both modes returned nine successful
DCC receipts and six location keys per run. A paused Bot prevented automatic
dispatch while manual runs accepted an idempotency key. Both Podman instances
shared one database and created one run for the due occurrence. The Bot,
schedule cursor, run and inbox link survived a container restart.

An image uploaded to a Windows CueMesh session reached local Claude Code as
an image block. The model identified the lettering and the hard-shell
backpack, and Blender executed a 21-step proposal that created seven
editable parts. A second turn reused the reference without uploading it
again. Blender applied one change to the original front cover and its
receipt verified the requested scale. The seven original objects remained
in the scene. A separate Blender file contains the verified blockout with
preview materials, camera and lighting.

### Desktop startup and workspace navigation

A Windows launch with a fresh WebView2 profile exposed the main Desktop
window after 5.36 seconds. This is the window discovery time. An exact-window
DCC-CUA capture then showed the dark CueMesh workspace connected to the
local service. A duplicate launch exited and retained the original window.

The Desktop report opened the actual scheduled Blender run. Two round trips
through the DCC inventory preserved the selected run. Workspace settings
opened the connector controls, and the DCC inventory opened a live Blender
Standalone instance as the exact CueMesh conversation target.

## Three-container MCP Apps CI

The [workflow](../.github/workflows/container-e2e.yml) starts CueMesh, an
MCP Apps fixture, and a counted DCC simulator on a per-run network. The
[fixture lock](../tests/e2e/fixture-lock.json) pins the catalog version and
content. The headless test host uses the shared AuroraView renderer and the
Web Chat sandbox. It follows the catalog entry, reads the tool's
`_meta.ui.resourceUri`, fetches `resources/read`, and clicks the rendered
app. The host calls the declared tool and records its result in the same
CueMesh conversation. The fixture uses a generated test token and a
deterministic agent process.

The public API then submits a sidebar-style run and approves it from a
separate Desktop-style API call. The run rejects a wrong instance and
deduplicates submission and concurrent approval against the selected
instance. After disconnecting, the runner uses `Last-Event-ID` and checks
the replay against the durable event page before sending a follow-up in
the original conversation. These API callers exercise the two client
roles. Native client windows are outside this CI job.

Check out the pinned sibling Agent UI revision shown in the workflow.
On PC8, use the same `justfile` recipes as GitHub Actions with Podman:

```powershell
vx just install-web install-e2e install-chromium
$env:CONTAINER_ENGINE = 'podman'
$env:CUEMESH_E2E_EVIDENCE = Join-Path $env:TEMP 'cuemesh-phase2-container-receipt.json'
vx just test-container
vx just audit-web
```

The PC8 run recorded one resource read, one sandbox tool call, one approval
receipt, one simulated DCC write, and six ordered replayed events. The
follow-up found the persisted tool result and plan history. The standalone
production dependency audit returned exit 1 with five low and three high
package entries. The same audit is a required workflow step.

## PC8 disposable Blender GUI save and reopen

On 2026-11-29, Lightbox launched a task-owned Blender 5.1.1 GUI with adapter
0.2.4, temporary profile directories, and a separate loopback DCC-MCP
gateway (0.20.22). DCC-CUA 1.22.0 obtained a read-only exact-window grant
and captured the window on the same PID and HWND before and after opening
the saved file. Scene changes ran through typed DCC-MCP calls scoped to the
disposable instance.

Load `blender-objects`, `blender-animation`, and `blender-scene` on the
disposable instance. Use `/v1/call` with its exact qualified tool slug and
`response_format: json`. Create a unique cube, set the current frame to 1,
and key its location. Set the current frame to 24, move the same cube to
`(3, 2, 1)`, and key its location there. Save to a temporary `.blend`
file, move the object without saving, then open the saved file in the same
instance and query its keys and transforms independently.

The reopened scene contained six location keys, two per axis. Separate
frame evaluations returned `(0, 0, 0)` at frame 1 and `(3, 2, 1)` at
frame 24. The unsaved `(8, 8, 8)` change was discarded. The scene hash
was unchanged after reopen and readback. The local receipt contains the
gateway request IDs and saved-file digest.

## Workspace and artifact review

The three-container suite also checks signed work intake, manual dispatch,
workspace-scoped grants, revocation, saved artifact bytes, approval isolation
by version, and an IANA-timezone calendar occurrence. It restarts CueMesh
and checks the same work item, credential, review, and delivery receipt
against the persisted database. The DCC service in this suite is a counter
fixture. Run it with the existing `vx just test-container` recipe.

On PC8, a signed event dispatched an animation Bot to a disposable Blender
5.1.1 GUI via the real local DCC-MCP gateway. Two identical signed deliveries
returned the same run. All ten workflow steps completed. After writing
frames 1 and 24 and saving the scene, a temporary unsaved position was
replaced by reopening the saved file. Separate DCC reads confirmed six
location keys and frame 24 at `[2, 3, 1]`. The two saved scene files were
uploaded as successive versions and their downloads matched their original
bytes. A paired reviewer requested changes to version 1. CueMesh rejected
the reviewer's credential after revocation.
A separate Asia/Shanghai calendar occurrence dispatched the same ten-step workflow in the real Blender GUI and stored the next local-day occurrence.
