# Windows x64 portable preview

Use the release job inputs in `.github/workflows/distribution.yml` on a Windows x64 build host. Keep the shared UI checkout at the revision pinned in that workflow. Run the commands from a clean checkout. Only the build machine needs Python and Node.

```powershell
vx just install-web build-web build-python-wheel
vx python scripts/build_distribution.py
vx python scripts/package_distribution.py windows-x86_64
$revision = git rev-parse HEAD
$version = (Get-Content version.txt -Raw).Trim()
vx python -B scripts/package_portable.py "dist/cuemesh-v$version-windows-x86_64.zip" --revision $revision
$name = "dist/cuemesh-v$version-preview.$($revision.Substring(0,10))-windows-x86_64.zip"
vx python -B scripts/verify_portable.py $name
vx python -B scripts/verify_metering.py $name
Get-FileHash $name -Algorithm SHA256
```

If the shell cannot find tsc or vite through npm shims, run the installed entry files with `vx node node_modules/typescript/bin/tsc --noEmit` followed by `vx node node_modules/vite/bin/vite.js build` from `web/chat`. Keep the release binary and the ordinary development binary in separate target directories. The distribution recipe uses static MSVC CRT, remapped build roots, the checked-in lock and embedded Web Chat.

The official archive and checksum must pass before creating a preview. The preview takes the checked binary, LICENSE and release manifest from that archive, then adds a minimal manifest, isolated launcher, instructions and read-only sample directory plus an inert service-package demo. It excludes the optional wheel, live channel overlays, databases, caches and local settings. Deliver only the preview ZIP and its matching sidecar. The digest detects changed bytes when received through a trusted channel. It does not provide publisher authentication.

The verification script extracts into a fresh directory containing spaces. The service receives an isolated home, private app and management keys, and an empty PATH. The test checks Windows PowerShell startup, authenticated runtime health, four default bindings, absence of gh, offline activation, a separate mock read, one usage entry, live rollback and cleanup. It never needs a GitHub account, model login, DCC host or chat channel. Provider readiness is verified separately with `examples/gateway/desktop-smoke.ps1` and `examples/service-package/smoke.ps1`. The shipped launcher limits the service to loopback and disables the Web UI. Stop a running preview before moving the directory. Keep its data private.

The optional metering check needs local socket headroom for 1,024 simultaneous
streams and their loopback upstream connections. It checks 32 overload responses,
aborts 1,008 clients and stops the service through its owner process with the last
16 bodies still open. It compares the set of returned attempt IDs with persisted
SQLite IDs, cancellation outcomes and partial token counters after shutdown.
The test runs only against its own temporary service and upstream.
