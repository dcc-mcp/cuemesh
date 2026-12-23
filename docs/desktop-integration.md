# DCC Buddy integration

This contract describes how DCC Buddy, or another host application,
starts, finds, supervises and stops CueMesh. It covers the `cuemesh` executable
and the discovery files it writes. The HTTP API is described in the
[frontend contract](frontend-contract.md).

Fields are only ever added to the JSON documents below. Clients must ignore
fields they do not know. A breaking change to the HTTP API or these documents
changes `api_version`.

## Choose an integration mode

| Mode | Command | When to use |
| --- | --- | --- |
| Owned service | `cuemesh serve --bind 127.0.0.1:0 --owner-pid <host-pid>` | The host starts a private CueMesh with its own home and token, and the service must not outlive the host. The Windows portable preview uses this mode. |
| Owned and supervised | `cuemesh supervise --bind 127.0.0.1:0 --owner-pid <host-pid>` | As above, and CueMesh should restart the service after a crash. |
| Shared background service | `cuemesh daemon start` | One service per user serves Desktop, DCC panels, Web Chat and the CLI, and survives the host. |
| Existing local service | none | The host discovers a service through the endpoint record. |
| Remote service | `cuemesh serve --mode remote --bind 0.0.0.0:7474` | A container or another machine. Connect over HTTPS with a token. |

Each mode uses the same HTTP API. See [local and remote services](mesh-instances.md)
for shared homes, tenant boundaries and dispatch to a specific service instance.

## Start an owned service

1. Choose a private home, for example `<app data>/CueMesh`, and pass it as
   `CUEMESH_HOME`. Every home has at most one service.
2. Generate a random token of at least 32 bytes and pass it as
   `CUEMESH_TOKEN` in the child environment. Do not pass it as an argument.
3. Start `cuemesh serve --mode local --bind 127.0.0.1:0 --owner-pid <host-pid>`.
   Port 0 lets the system choose a free port.
4. Wait for `CUEMESH_HOME/run/cuemesh.endpoint.json` with `pid` equal to the
   child PID and `owner_pid` equal to the host PID.
5. Confirm `GET /api/v1/runtime` returns `product: "CueMesh"` and
   `api_version: "v1"`, and `GET /api/v1/daemon/status` returns the same `pid`.
6. When the host quits, let CueMesh observe the owner exit, or stop the child.
   On Windows, also place the child in a kill-on-close job object.

If the child exits with code 75, another service already owns the home. Read
the endpoint record and connect to that service instead.

```powershell
$env:CUEMESH_HOME = Join-Path $env:LOCALAPPDATA 'DccBuddy\CueMesh'
$env:CUEMESH_TOKEN = $token
$service = Start-Process .\cuemesh.exe -WindowStyle Hidden -PassThru -ArgumentList @(
  'serve', '--mode', 'local', '--bind', '127.0.0.1:0', '--owner-pid', $PID)
Remove-Item Env:CUEMESH_TOKEN
```

## Discovery record

A service publishes `CUEMESH_HOME/run/cuemesh.endpoint.json` after it starts
listening and removes it when it stops. The file is readable only by its
owner and never contains a credential.

| Field | Meaning |
| --- | --- |
| `product` | Always `CueMesh`. |
| `pid` | The service process. |
| `instance_id` | ID for this service lifetime. Older publishers omit it. |
| `mode` | `local` or `remote`. |
| `bind` | The listening socket address, including the actual port. |
| `token_required` | Whether requests need `CUEMESH_TOKEN`. |
| `api_version` | The HTTP API version, currently `v1`. |
| `version` | The CueMesh release. |
| `started_at` | RFC 3339 start time of the service. |
| `owner_pid` | Present when the service follows an owner process. |
| `supervisor_pid` | Present when a supervisor started the service. |
| `takeover_api_version` | Present as `v1` when the daemon supports version-aware graceful takeover. |

A record can outlive a crashed service. Treat it as a candidate: require a
loopback `bind` for automatic connection, then compare `pid` with
`GET /api/v1/daemon/status`. Match the record's `instance_id` against the
status and any ID supplied by the runtime. The CLI and Python SDK try
`http://127.0.0.1:7474` only without a record or an explicit home.

`GET /api/v1/runtime` returns `product`, `version`, `api_version`, `mode`,
`bind` and `instance_id`. `GET /api/v1/daemon/status` adds `pid`, `started_at`,
`owner_pid` and `supervisor_pid`. Both require the token when one is set.

## Lifecycle guarantees

- One service per `CUEMESH_HOME`. A second `serve` exits with code 75 and
  leaves the running service and its record untouched.
- Locks are released by the operating system when their holder exits, so a
  crash never leaves a stale lock. Records left by a crash are replaced on the
  next start and removed by `daemon stop`.
- `--owner-pid` or `CUEMESH_OWNER_PID` binds the service to a running process
  that started first. When the owner exits or crashes, the service shuts down.
- `SIGTERM`, `SIGINT` and `SIGHUP` on Unix, and Ctrl+C, Ctrl+Break and console
  close on Windows, start a graceful shutdown. The listener stops accepting,
  in-flight requests get 3 seconds, agent processes are stopped and the record
  is removed. The process exits within 10 seconds even if cleanup stalls.
- Each agent runtime starts in its own process tree: a kill-on-close job object
  on Windows and a process group on Unix. Cancelling a run, closing a session
  or stopping the service stops the agent and every process it started. On
  Windows the tree also ends if the service is killed.
- CueMesh withholds its own token, database URL, channel secrets and owner
  bindings from agent processes.
- Durable runs interrupted by a stop return to the queue when the service
  starts again.

### Supervisor and daemon

`cuemesh supervise` runs the service as a child and restarts it after an exit.
The first delay is `--restart-delay-ms` (1500), doubling up to
`--max-restart-delay-ms` (30000). A service that ran for 60 seconds resets the
delay. The service follows its supervisor and stops if the supervisor dies.
If the service exits with code 75 or 78, restarting cannot help, so the
supervisor exits with the same code and keeps its state file for inspection.

`cuemesh daemon start` starts a supervisor in the background, writes its output
to `CUEMESH_HOME/logs/cuemesh.daemon.log` and waits up to 20 seconds for the
listener. It does not keep the caller's output pipes open.

Concurrent starts serialize per home. A matching local daemon with
`takeover_api_version: "v1"` must answer an owner-authorized status probe
with the published worker, supervisor, instance and version. Keep the same
home, state file, file-backed SQLite database, owner, profile, manifest
directory, permissions and launch settings. The loopback port can change
on upgrade. Legacy peers, direct services, remote listeners, PostgreSQL
and opt-in staged upgrades require a controlled stop/start for replacement.

A same-version start reuses the healthy listener. An older candidate yields
with exit code 75. For a newer candidate the worker pauses scheduler claims
and reports `draining`. Active runs have 10 seconds to finish. If they need
longer the original service resumes scheduling and the upgrade fails.
Otherwise the worker shuts down and exits with Sidecar Kit code 42. Only
after both locks are released can the replacement start.

The original supervisor waits without a worker during readiness checks.
It retires on success. On launch or readiness failure, the caller requests
one recovery with the original in-memory settings only when both locks are
free. The original worker checks the SQLite schema under the service lock
before publishing. An incompatible schema leaves the daemon stopped.
Even a successful recovery returns a nonzero upgrade result. Inspect
`daemon status` before retrying.

`daemon status` prints the state file with
`running`, `status`, `endpoint` and `log`. `restarts`, `worker_pid` and
`last_exit` describe the service. `daemon stop` asks the supervisor to stop,
forces it after 15 seconds and removes stale records when no supervisor runs.

The supervisor lock is `<state file>.lock`. `daemon stop` signals the recorded
PID only while that lock is held, so it does not signal a PID left behind by a
stopped supervisor.

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Normal exit, including shutdown on request or owner exit. |
| 42 | A supervised worker drained for a newer local daemon. No crash restart. |
| 1 | Runtime failure, for example a database or port error. |
| 2 | Invalid command-line usage. |
| 75 | Another process already owns this home or state file. |
| 78 | Invalid configuration: bind, token, owner, database URL, gateway URL or manifests. |

## Configuration

| Setting | Default | Purpose |
| --- | --- | --- |
| `CUEMESH_HOME` | `~/.cuemesh` | Runtime root for manifests, data, locks, records, logs and upgrades. `cuemesh paths` prints each location. |
| `--bind` | `127.0.0.1:7474` | Listener. Use port 0 for a free port. |
| `--mode` | `local` | `remote` requires a token. A non-loopback bind in `local` mode also requires one. |
| `CUEMESH_DIR` / `--dir` | `CUEMESH_HOME/manifests` | Manifest directory. |
| `CUEMESH_DATABASE_URL` / `--database` | `CUEMESH_HOME/data/cuemesh.db` | SQLite path, `sqlite://` or `postgresql://` URL. |
| `CUEMESH_TOKEN` | none | Bearer token for the API. |
| `CUEMESH_OWNER_PID` / `--owner-pid` | none | Process whose exit stops the service. |
| `CUEMESH_WORKSPACE` | none | Working directory that manifests reference as `env:CUEMESH_WORKSPACE`. Automatic first-run agents use `CUEMESH_HOME/workspace`. |
| `CUEMESH_CORS_ORIGINS` | none | Comma-separated browser origins allowed to call the API across origins. `*` allows any. |
| `CUEMESH_ALLOWED_HOSTS` | none | Comma-separated `Host` names or `name:port` values the listener accepts in addition to loopback names. |
| `CUEMESH_DCC_MCP_URL` | `http://127.0.0.1:9765` | DCC-MCP gateway. |
| `CUEMESH_AUTO_UPGRADE` | `off` | `apply` lets a loopback supervisor start a verified staged upgrade. |

## Security defaults

- The default listener is loopback only. A remote mode or non-loopback
  listener refuses to start without a token.
- A loopback listener without a token answers only to `localhost`, `*.localhost`
  and loopback addresses, returning HTTP 421 for any other `Host`. This blocks
  DNS rebinding. Set `CUEMESH_ALLOWED_HOSTS` for a reverse proxy on the same
  machine that preserves `Host`; it also restricts a token-protected listener.
- A browser request is accepted from the same origin, from a loopback origin
  such as a Tauri webview or a local dev server, or from an origin in
  `CUEMESH_CORS_ORIGINS`. Other origins receive HTTP 403. Native clients send
  no `Origin` header. Cross-origin reads still need `CUEMESH_CORS_ORIGINS`.
- Tokens are compared in constant time and accepted as
  `Authorization: Bearer` or `x-cuemesh-token`. They are never written to
  arguments, help output, state files or the endpoint record.
- Cloud Relay never extends loopback trust. A workstation without a token
  treats every request a relay hub forwards as a remote caller, which needs a
  paired phone session or the token. Only the hub's authenticated mesh dispatch
  runs work directly, as a typed relay frame, and a hub drops caller copies of
  the headers it sets itself. Upgrade a hub before the workstations it
  dispatches to.
- Records, state files and the daemon log are readable only by their owner.
  On Unix, lock files are private to the owner as well.

## Packaging

Every distribution run and release provides `cuemesh-v<VERSION>-windows-x86_64.zip`,
`cuemesh-v<VERSION>-linux-x86_64.tar.gz` and
`cuemesh-v<VERSION>-macos-aarch64.tar.gz`, each with a `.sha256` sidecar. The
executable embeds Web Chat and needs no other file. The Windows build has no
Visual C++ runtime dependency, and the Linux build targets Ubuntu 22.04 with
OpenSSL 3. Each archive contains `release.json` with the SHA-256 of its
executable. A host can verify the archive, extract `cuemesh` or `cuemesh.exe`,
and pin that executable digest the same way it pins its other sidecars. There
is no Intel macOS build yet.

## Desktop readiness

| Requirement | Status |
| --- | --- |
| Discover a local service and confirm it is CueMesh API v1 | Supported. |
| Start a private service on a free port with its own home and token | Supported. |
| Version handshake | `version` in the record, `/runtime` and `/daemon/status`. |
| One service per home, clear failure for a second one | Exit code 75. |
| Stop with the host, including a host crash | `--owner-pid`, plus a job object on Windows. |
| No orphaned agent processes on cancel, stop or service crash | Windows job objects. Unix process groups cover cancel and stop. |
| Restart after a crash without a restart storm | `supervise` with exponential backoff. |
| Stable exit codes and readable status | Documented above. |
| Reject other websites and DNS rebinding | Origin and Host admission. |
| Keep CueMesh credentials out of agent processes | Withheld from the agent environment. |
| Native archives for Windows x86-64, Linux x86-64 and Apple Silicon | Supported. Intel macOS is not built. |

### Changes in Desktop

- Pass `--owner-pid` from the Windows preview launcher and any future sidecar
  launcher, and treat exit code 75 as "connect to the existing service".
- To call CueMesh directly from the webview instead of through the native
  request command, add the webview origin (`http://tauri.localhost` on Windows,
  `tauri://localhost` on macOS and Linux) to `CUEMESH_CORS_ORIGINS`.
- Bundle CueMesh from a release archive with the archive and executable
  digests pinned in the sidecar manifest.
- Desktop main calls optional WorkBuddy-specific connector routes that are
  omitted unless a WorkBuddy connector is installed:
  `sessions/{id}/workbuddy-local/messages`,
  `agents/{id}/workbuddy-cloud/connection`,
  `agents/{id}/workbuddy-enterprise/connection`,
  `agents/{id}/workbuddy-http/auth`, `agents/{id}/workbuddy-http/runtime` and
  `connectors/workbuddy-local/*`. Hide those features unless the connected
  service provides them. Core vendor-neutral Desktop routes
  (`plugins/installed`, `connections`, `sessions/{id}/fork`,
  `sessions/{id}/subagents`, `sessions/{id}/subagents/assign` and
  `runs/{id}/approvals/{id}`) are served directly by CueMesh.

### Known limits

- On Unix, killing the service with `SIGKILL` does not stop agent process
  groups. Agents lose their stdio connection and normally exit on their own.
  Owner exit, signals and `daemon stop` stop them.
- On Windows, the supervisor stops the service by terminating its job, so
  in-flight requests are cut off. Interrupted runs are recovered on restart.
- `daemon start` rotates its log only at start, once it exceeds 10 MB.
