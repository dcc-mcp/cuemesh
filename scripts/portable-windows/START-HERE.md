# CueMesh Windows x64 portable preview

This local evaluation build reports 0.12.0. See BUILD.txt for the exact revision. It is not a signed public release. Extract the ZIP to a **new private writable folder**. Do not copy an existing service's data there. Compare the ZIP SHA-256 with the separately supplied value before extracting.

## Offline check

Open Windows PowerShell 5.1 or PowerShell 7 in this folder. No Python, Node, GitHub login, installer or administrator rights are required.

```powershell
.\cuemesh.exe --version
.\cuemesh.exe update check --manifest .\release.json
.\Start-CueMesh.ps1 -Check
```

The check verifies the executable digest, starts a private loopback listener on a free port, checks runtime health and the four service aliases, then stops it. An unconfigured provider is expected. The check does not contact upstream services.

## Run locally

```powershell
$env:CUEMESH_APP_KEY = 'cmgw_' + [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
.\Start-CueMesh.ps1 -Port 7474
```

Provide that app key securely to your client. Keep it for future launches. Stop with Ctrl+C. The launcher stores a digest in `data\gateway.json`, creates an isolated home under `data`, disables web access and automatic upgrades and uses a private management token. Do not distribute the data directory. Only the first launch reads the example directory. To rotate the key, replace the app digest in your private registry while stopped.

Send `GET /v1/services` to `http://127.0.0.1:7474` with `Authorization: Bearer <app-key>`. Expect Magpie, two separate Multica connections and GitHub. The sample grants reads only. Configure your own origins, workspace IDs and model before using dedicated PREVIEW_MAGPIE, PREVIEW_MULTICA_LAN or PREVIEW_MULTICA_CLOUD process variables. Missing credentials never cause a change of destination. GitHub stays disabled unless you explicitly launch with -AllowGh and provide PREVIEW_GH plus an installed gh.exe.

## Optional plugin example

The example is a remote-service descriptor. It installs no runtime and runs no downloaded code. These commands use an independent test registry. Use a fresh test folder each time.

```powershell
$lab = Join-Path $PWD ('lab-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $lab | Out-Null
Copy-Item .\examples\gateway.json $lab
$env:CUEMESH_GATEWAY_FILE = Join-Path $lab 'gateway.json'
$env:CUEMESH_PACKAGE_TRUST = (Resolve-Path .\examples\trust.json).Path
.\cuemesh.exe service-package doctor
.\cuemesh.exe service-package install example-echo 1.0.0 --file .\examples\echo.json
.\cuemesh.exe service-package enable example-echo 1.0.0
.\cuemesh.exe service-package doctor
.\cuemesh.exe service-package rollback example-echo
```

Activation gives apps no automatic grants. A working read also requires a separate trusted service, secret and app binding. Trust pins in this example apply only to this test. See https://dcc-mcp.github.io/cuemesh/plugin-packages.html for deployment and rollback.
