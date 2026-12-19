# Offline Desktop gateway smoke test

Run from the CueMesh repository root on 64-bit Windows with PowerShell 7.2+ and a current local debug build at `target/debug/cuemesh.exe`.

```powershell
pwsh -NoProfile -File .\examples\gateway\desktop-smoke.ps1
```

The [script](../examples/gateway/desktop-smoke.ps1) starts the actual `cuemesh.exe serve` and exercises the [Desktop v1 HTTP contract](desktop-integrations.md). It requires the Windows .NET Framework 4.x compiler at `%SystemRoot%\Microsoft.NET\Framework64\v4.0.30319\csc.exe` to build a disposable GitHub CLI fixture. No installed GitHub CLI, login, Python, Node, SDK packages or administrator privileges are needed. The script does not build CueMesh.

## Isolation

Each invocation creates a temporary working directory, empty team manifest, fresh `CUEMESH_HOME`, disposable credentials and a private copy of [desktop.json](../examples/gateway/desktop.json). The server receives an explicit environment with a one-directory `PATH` containing only the test `gh.exe`. The client disables redirects and proxies. Three separate loopback listeners check each upstream GET path and bearer credential. The GitHub fixture accepts only the expected local credential lookup and the pinned open-pulls GET for `fixture/offline`. It performs no network requests.

## Expected results

All four stages print `PASS` and the command exits with code 0. An assertion failure or timeout stops the run. The script stops its child service and removes the temporary directory on normal completion or a test failure.

| Stage | Checks |
| --- | --- |
| Directory | Version 1, four configured entries, case-insensitive Monica alias, both Multica deployments, capability and category search, unknown plugin, wrong app key (401). |
| Selected reads | Send the discovered alias and `X-CueMesh-Connection`. Return only the bound Magpie model, resolve `ART-1` independently in both workspaces and project a synthetic open pull request. |
| Access changes | Wrong connection (409), ungranted comment (403), unsupported capability (501), missing credential (`authorization_required`, 503), live binding removal (404). The other Multica binding stays visible. |
| Missing CLI | Move the temporary shim off the running service's PATH. Expect `dependency_missing` and 503 for the GitHub read. |

If the executable is missing or the directory version is wrong, check that the debug build includes the current gateway changes. A shim compilation failure can indicate a missing Framework compiler or a local policy blocking executables under the temporary directory. Use a permitted test environment. The test covers the service boundary only. Desktop rendering, live provider authentication, network availability and real writes remain untested.
