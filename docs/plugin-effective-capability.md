# Plugin effective capability and revocation

A plugin binding that is merely **visible** or **enabled** is not callable. A
management list, a projected runtime config, and an adapter "not implemented"
response each describe a different surface; none proves that a provider call
reached its destination. This document defines a reusable conformance fixture
that records the actual capability state per host and proves revocation.

## Effective capability states

| State | Meaning | Surface that establishes it |
| --- | --- | --- |
| `declared` | The binding is declared and enabled but this host cannot form a connection (invalid endpoint or unresolved credential). | Manifest binding plus a failed `Server::configured` projection; the binding is absent from the session MCP surface. |
| `unsupported` | The host or transport refuses MCP (capability `unsupported`, or the catalog entry is not Streamable HTTP). | Agent `capabilities.mcp` + catalog transport; such a host exposes no usable MCP Apps server. |
| `authorized` | Enabled and connectable; a connection can be attempted, but no provider call has been observed from this host. | Effective preference + valid endpoint/credential, before any `tools/call`. |
| `callable` | A real `tools/call` reached the provider and was observed from this host. | A recorded successful MCP Apps call plus the provider call counter. |
| `disabled` | Effective preference is off; a fresh call cannot reach the provider. | Stored override `false` + fresh-call failures after disable. |

Revocation dominates observation: a disabled binding reports `disabled` even
when a call succeeded earlier, so a stale success can never be read as live
access. `unsupported` dominates every other gate.

## Production wiring

The classifier lives in `crates/cuemesh-server/src/plugin_capability.rs`. Its
`effective_capability_for` derives every gate from live surfaces — the manifest
and catalog, the stored plugin override, the same `Server::configured` MCP
projection used by the session surface, and the recorded successful-call
registry on `mcp_apps::Apps`. Callers never pass literal booleans to classify a
state. The result is exposed additively on `GET /api/v1/connections` as
`effective_capability` (and a coarse `health_status` of `callable` only when a
real call was observed). No new transport or standalone API is introduced; the
existing manifest, credentials and HTTP/MCP surfaces are reused.

## Reusable conformance fixture

`plugin_capability::conformance::plugin_effective_capability_conformance`
drives the real router and one deterministic, read-only Streamable HTTP MCP
fixture server. It reads the production-derived `effective_capability` from the
live connections endpoint rather than classifying states in the test. The
fixture provider increments a counter on every `tools/call`, so the counter —
not a declaration — is the proof of callability. The fixture asserts, in order:

1. An unauthenticated management request returns `401`.
2. A declared-but-unconnectable binding (invalid URL) is reported `declared`
   and is absent from the session MCP server list.
3. Supported, enabled, connectable bindings that have not been called are
   reported `authorized`.
4. A host declaring MCP `unsupported` reports `unsupported` on
   `GET /api/v1/agents/{id}/mcp` and exposes no MCP Apps server; a non-Streamable
   (stdio) transport binding likewise exposes no MCP Apps server.
5. One `tools/call` reaches the provider (counter increments) and the endpoint
   transitions that binding to `callable`; a sibling agent binding is
   unaffected.
6. After disabling via `DELETE /api/v1/connections/{id}`, the binding is
   reported `disabled` despite the earlier observed call. Three fresh-call
   probes all fail without reaching the provider: the old app handle, a new
   `POST` on the existing session, and a new `POST` on a fresh session. This is
   the revocation proof.
7. Reopening the same store with a fresh router (simulated restart/reconnect)
   preserves the `disabled` state; the disabled reader still cannot call the
   provider while the peer binding stays enabled and callable.

Memory-provider fixtures (issue #151) reuse the same state matrix: declared /
unsupported / authorized / callable / disabled, with a provider-side receipt
standing in for the call counter.

## Recorded support matrix

The fixture is host-independent. The matrix below records what was actually
observed in this repository's automated run; update it only from a run that
produced the evidence, never from a declaration. "Not verified" is not
"supported".

| Surface tested | Auth | Declared / unsupported | Read-only call | Revocation | Persistence | Status |
| --- | --- | --- | --- | --- | --- | --- |
| In-process router HTTP/MCP surfaces (`/api/v1/connections`, `/api/v1/agents/{id}/mcp`, `/api/v1/sessions/{id}/mcp-apps`) with a deterministic fixture provider | verified (401) | verified | verified (counter) | verified (fresh POST, old handle, fresh session) | verified (store reopen) | verified by conformance fixture |
| CLI host (spawned `cuemesh` binary) | not verified here | not verified here | not verified here | not verified here | not verified here | unrecorded |
| Desktop (CueMesh Desktop) | not verified here | not verified here | not verified here | not verified here | not verified here | unrecorded |
| External MCP hosts (Claude-style, Codex, generic ACP) | not verified here | not verified here | not verified here | not verified here | not verified here | unrecorded |
| Motik | not verified here | not verified here | not verified here | not verified here | not verified here | unrecorded |

The conformance fixture exercises the session-bound MCP Apps surface with a
projected config and a real upstream provider inside one process; it does not
drive a spawned CLI, a UI host, or a non-UI generic MCP tool path. Host-specific
verification requires that host's real runtime and is recorded separately; a
green fixture run here does not upgrade any unrecorded host row.
