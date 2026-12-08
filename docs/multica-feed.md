# Import a Multica issue into the CueMesh feed

This opt-in connector reads one **known issue** from a configured Multica installation and records a summary in the CueMesh owner feed. It does not run a background sync, send work, execute plugins, create accounts, assign issues, read comments/transcripts, or write back to Multica. Imported text is operator data, not agent instructions or hot memory.

## Configure the service host

1. In an existing Multica workspace, have its administrator provision an enabled plugin installation with only `issues:read`. This is an installation identity, **not** the requesting person's Multica session. Treat its workspace read access as delegated to CueMesh instance owners and the retained title/status as data in the owner feed. Use that installation's `mpi_…` token, not a PAT, callback token, signing secret, or CueMesh owner token. Provision and rotate it in Multica; CueMesh never registers installations.
2. In the **CueMesh service process** environment, set `CUEMESH_MULTICA_INSTANCES` to an allowlist, for example:

   ```json
   [{"id":"multica-studio","origin":"https://multica.example.org","workspace_id":"f7fbd644-9793-4337-a8bc-785aaa4765ce"}]
   ```

   `id` must start with `multica-`, followed by 1–50 lowercase ASCII letters/digits and optional inter-word hyphens. IDs are unique, and this prefix is reserved: a colliding local agent ID is not callable as either integration. Use a **new ID** if moving the binding to another server/workspace. Replace the example `workspace_id` with the expected upstream workspace UUID: the issue's returned workspace must match this binding before CueMesh writes anything. `origin` is an HTTPS origin without userinfo, path prefix, query, or fragment. HTTP is supported only for literal loopback IPs (e.g. `http://127.0.0.1:8080`). No redirects are followed.
3. Supply the token in `CUEMESH_MULTICA_TOKEN_STUDIO` using your service secret manager. The name is determined by the ID: strip `multica-`, uppercase, and replace `-` with `_`. Configure a separate strong `CUEMESH_TOKEN` for the CueMesh service. The import is disabled in tokenless local mode. Keep secrets out of manifests, `.env` files accessible to agents, command-line arguments, prompts, logs, and source control. The service excludes `CUEMESH_MULTICA_*` and the owner token from its spawned agent/runtime environments. Restart the service when changing its environment.

## Import one issue

`POST /api/v1/integrations/{id}/issues/{issue_id}/import` uses the usual CueMesh owner authentication; it accepts **no body or query string**. Use a canonical UUID or workspace issue identifier (e.g. `STU-42`). Unlike the upstream GET this is a POST because it may append local feed history. The catalog lists `issues.import`; listing it does not fetch the issue or verify upstream availability.

Example from a trusted PowerShell session with its CueMesh owner token already supplied as an environment secret (no Multica credential is passed by the client):

```powershell
Invoke-RestMethod -Method Post `
  -Uri 'http://127.0.0.1:7474/api/v1/integrations/multica-studio/issues/STU-42/import' `
  -Headers @{ Authorization = "Bearer $env:CUEMESH_TOKEN" }
```

A successful import returns the stored feed entry (200). Its source is `multica.multica-studio`, kind is `issue.summary`, and `agent_id` is null. Only the title (max 256 UTF-8 bytes), issue identifier, status and revision are displayed; the key also identifies the upstream workspace and issue UUIDs. The same summary at the same revision returns the same feed sequence, including when fetched by UUID instead of identifier. A new revision or a changed visible summary produces a distinct entry. No descriptions, raw responses, metadata, assignees, or credentials are copied. Inspect history via `GET /api/v1/feed`.

Unknown instances, local ID collisions, and missing upstream issues return 404. Invalid references or query parameters return 400; a nonempty request body is rejected. Missing owner authorization returns 401. Invalid host configuration, absent installation credentials, redirects, invalid/oversize responses, denied reads, or transport errors fail without writing a feed item. The upstream response is limited to 256 KiB with an 8-second timeout; failures do not forward upstream response bodies or URLs. Retry explicitly after checking the installation's grant/configuration.

## Versioned contract

Tested against a loopback fixture implementing the [Multica v0.14.1 OpenAPI issue read](https://github.com/multica-ai/multica/blob/v0.14.1/server/pkg/publicapi/v1/openapi.yaml), based on the tagged source at `49e38a0be816eccb2da9fe466aeda74e791cc410`. The [router](https://github.com/multica-ai/multica/blob/v0.14.1/server/cmd/server/router.go#L1876-L1884) mounts the plugin bearer surface at `/v1`; the [capability ledger](https://github.com/multica-ai/multica/blob/v0.14.1/server/pkg/publicapi/v1/routes.go) defines `GET /issues/{issue_ref}` and `issues:read`. This is **not** an internal `/api` endpoint or a promise of compatibility with other Multica releases. No live hosted account or token is required for the tests.
