# Remote service packages v1

Use a build with `cuemesh service-package --help`. The package manager is an operator CLI. Desktop clients consume [the scoped directory](./compatibility.md#app-endpoints) through `GET /v1/services` and check `gateway_version: 1`. They never need package installation access. Built-in OpenAI-compatible models (including Magpie), Multica, ShotGrid and GitHub use the [normal gateway registry](./service-gateway.md). GitHub requires the existing authenticated `gh` integration. No Python or Node runtime is required on the CueMesh host.

## Isolated quick start

Use the same gateway-enabled host build for installation and serving. The CLI validates the current registry and the proposed registry using the server's validation rules. An ambiguous alias, unknown grant or invalid origin stops activation. Keep a separate owner token for management. Enabling the gateway disables anonymous loopback owner access. Never give an application the owner token.

Run from the checkout root with a newly created directory. The example trust file pins the exact checked-in bytes and a loopback service. Its distribution hostname is deliberately inert.

```powershell
$work = [IO.Directory]::CreateTempSubdirectory('cue-demo-').FullName
$env:CUEMESH_GATEWAY_FILE = Join-Path $work 'gateway.json'
$env:CUEMESH_PACKAGE_TRUST = Join-Path $work 'trust.json'
Copy-Item examples/service-package/gateway.json $env:CUEMESH_GATEWAY_FILE
Copy-Item examples/service-package/trust.json $env:CUEMESH_PACKAGE_TRUST
cuemesh service-package doctor
cuemesh service-package install example-echo 1.0.0 --file examples/service-package/echo.json
cuemesh service-package enable example-echo 1.0.0
cuemesh service-package doctor
cuemesh service-package rollback example-echo
```

Both paths are required. Alternatively pass `--gateway FILE --trust FILE` immediately after `service-package`. Use `{"version":1,"pins":[]}` for a built-in-only installation. The example has no app keys or bindings. For a complete loopback run with a real CueMesh executable and temporary service fixtures, use PowerShell 7.3+ and the [smoke script](../examples/service-package/smoke.ps1.txt).

```powershell
vx cargo build -p cuemesh-cli
./examples/service-package/smoke.ps1 -Binary ./target/debug/cuemesh.exe
# Optional extended smoke run. Requires vx and a local Rust toolchain for the test fixture.
./examples/service-package/smoke.ps1 -Binary ./target/debug/cuemesh.exe -TestGitHub
vx cargo test -p cuemesh-cli --bin cuemesh service_package
vx cargo test -p cuemesh-server --lib gateway::tests
```

The harness clears child environments and points PATH to a fresh temporary directory. It exercises an offline install and checks the GitHub dependency diagnostic without contacting GitHub. It probes Echo, Magpie, Multica and ShotGrid through the real gateway against loopback HTTP fixtures. With `-TestGitHub` it also compiles the [local gh fixture](../examples/service-package/gh_fixture.rs.txt) in that directory and verifies the GitHub read with a throwaway credential. The fixture checks the exact read command and has no network implementation. Rust tests cover package download, tampering, redirects, size limits, incompatibility, concurrent activation and rollback.

## Publish and approve a descriptor

1. Deploy an independent service implementing [plugin v1](../plugin.schema.json) at `POST /v1/invoke`. Provision its runtime and dependencies on that service. Declare every mutating operation in `writes` and enforce approvals and idempotency as described in [the gateway contract](./service-gateway.md).
2. Adapt [echo.json](../examples/service-package/echo.json.txt). Schema 1 accepts only `launch: remote`, protocol `plugin`, wire version `"1"`, explicit namespaced `operations` (reads) and `writes` with no overlap. Use a unique connection ID per installation. Specify stable three-component SemVer releases, an inclusive `host_min`, exclusive `host_before`, and explicit Rust OS-architecture pairs. Check the CLI host and platform in doctor. Run the same CueMesh build on the serving host. Unknown descriptor fields, executable hooks and embedded credentials are rejected.
3. Publish the exact UTF-8 JSON bytes at the declared immutable `source` or transfer them offline. Compute SHA-256, for example `(Get-FileHash ./echo.json -Algorithm SHA256).Hash.ToLowerInvariant()`. Even line-ending changes require a new digest. Distribute the approved digest independently. Never replace the operator policy with a downloaded trust file.
4. The operator reviews permissions and destination, then adds a [trust pin](../examples/service-package/trust.json.txt) containing ID, version, source, digest, exact invocation origin and a dedicated local `env:` secret reference. No actual keys belong in either file. Trust pins authenticate descriptor bytes. They cannot attest a remote server's behavior. Restrict its credentials and verify its service deployment separately.
5. Run `cuemesh service-package install ID VERSION` to GET only the pinned URL, or supply `--file PATH` to avoid the network. Canonical HTTPS and literal loopback HTTP are accepted. No userinfo, query, fragment, proxies, redirects or automatic retries. The CLI caps downloads and probe results at 64 KiB, connects within 4 seconds and times out at 15 seconds. The registry and trust document are each limited to 256 KiB.
6. Review `doctor`, then `enable ID VERSION`. Installation only stages the package. Enable adds or replaces one managed connection. It never creates an app, a key or a grant. Configure a binding separately, for example `{"alias":"echo","connection":"example-echo","capabilities":["echo.read"]}` under the authorized app. Keep the service credential on the server. The server reads the selected registry on each request.

## Verify a read

Offline doctor lists the host, package schema, gateway format, `gh_on_path`, built-ins and approved releases. `declared` means a pin exists, `installed` means the staged bytes passed verification, and `enabled` indicates the matching registry receipt. A digest failure or incompatible host/platform is reported instead of installed. A conflicting or unmanaged connection cannot be overwritten. `bound` means at least one app has a binding. `authorization_required` indicates no binding. Neither state verifies credentials. GitHub reports `dependency_missing` when the CLI finds no gh executable file on an absolute PATH entry. Service and CLI environments may differ. Check live authorization through the app directory.

Review `unverified_connections` before enabling any upgrade. An active plugin with no matching receipt is `unmanaged`. An active receipt without its operator pin is `untrusted`. Neither can be probed by doctor. Keep each release pin immutable, including its secret reference. Publish a new release and unbind before changing that reference.

Set `CUEMESH_APP_KEY` securely in the client environment. Use only a trusted local CueMesh listener and explicitly opt into one read. Supply a JSON object via `--input FILE`, defaulting to `{}`. The CLI checks the local app digest, alias, capability and connection, sends the app key and `X-CueMesh-Connection`, and reports `verified_read` only on HTTP 200 with JSON. Failures return nonzero. No response body is printed. A successful probe is a point-in-time observation.

```sh
cuemesh service-package doctor --probe http://127.0.0.1:7474 --alias magpie --read models.list
cuemesh service-package doctor --probe http://127.0.0.1:7474 --alias issues --read work.get --input issue.json
```

| Protocol | Allowed doctor reads | Example input |
| --- | --- | --- |
| openai v1 | models.list | `{}` |
| multica v1 | work.get | `{"id":"ART-1"}` |
| github 1 | github.pulls.list | `{}` |
| shotgrid v1 | work.list, work.get | `{}`, `{"id":"7"}` |
| plugin 1 | approved active package reads only | `{"text":"hello"}` for echo.read |

## Upgrade, rollback and revoke

Keep both approved releases and their staged files. Install the new version, then use `enable ID VERSION --allow-bound` for a bound connection. Changing destination, credential, or removing or reclassifying an existing grant requires unbinding first. Use `rollback ID --allow-bound` to restore the previous trusted descriptor. An unbound first installation can be removed with `rollback ID`. A revoked rollback target fails verification. To revoke live access remove the binding from the gateway file. Removing a trust pin alone prevents future installs and probes, and leaves active gateway configuration unchanged.

Keep the registry, adjacent `<gateway>.packages` directory and policy private on a local filesystem. The CLI serializes cooperating writers with a process lock and may report busy after a short wait. Coordinate manual edits separately. It syncs a receipt keyed by the new connection before atomically replacing the gateway file in its own directory. After interruption the current connection selects the applicable receipt. Back up both together. Rollback switches connection metadata only. Remote service binaries, external effects and in-flight calls are outside its scope.
