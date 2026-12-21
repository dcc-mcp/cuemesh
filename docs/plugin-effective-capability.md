# Plugin effective capability and revocation

A plugin binding that is merely **visible** or **enabled** is not callable. A
management list, a projected runtime config, and an adapter "not implemented"
response each describe a different surface; none proves that a provider call
reached its destination. This document defines a reusable conformance fixture
that records the actual capability state per MCP host and proves revocation.

## Effective capability states

| State | Meaning | Surface that establishes it |
| --- | --- | --- |
| `declared` | The binding is declared and enabled but this host cannot form a connection (invalid endpoint or unresolved credential). | Manifest binding + a failed `Server::configured` projection. |
| `unsupported` | The host or transport refuses MCP (capability `unsupported`, or the catalog entry is not Streamable HTTP). | Agent capability + catalog transport. |
| `authorized` | Enabled and connectable; a connection can be attempted, but no provider call has been observed from this host. | Effective preference + valid endpoint/credential. |
| `callable` | A real `tools/call` reached the provider and was observed from this host. | Observed provider call counter, not a projected config. |
| `disabled` | Effective preference is off; a fresh call cannot reach the provider. | Stored override `false` + a fresh call that fails to reach the provider. |

Revocation dominates observation: a disabled binding reports `disabled` even
when a call succeeded earlier, so a stale success can never be read as live
access. `unsupported` dominates every other gate.

The classifier lives in `crates/cuemesh-server/src/plugin_capability.rs` and is
pure: it takes four booleans derived from the live surfaces and returns one
state. It has no transport and does not add a new API.

## Reusable conformance fixture

`plugin_capability::conformance::plugin_effective_capability_conformance`
drives the real router and one deterministic, read-only Streamable HTTP MCP
fixture server. The fixture provider increments a counter on every
`tools/call`, so the counter — not a declaration — is the proof of callability.
The fixture asserts, in order:

1. An unauthenticated management request returns `401`.
2. Declared but unconnectable bindings are `declared`, never callable on sight.
3. Supported, enabled, connectable bindings that have not been called are
   `authorized`.
4. A host declaring MCP unsupported exposes no usable connection and is
   `unsupported`.
5. One `tools/call` reaches the provider (counter increments) and the tool
   result is returned — an adapter "not implemented" response could not do
   this.
6. A sibling agent binding is unaffected by the first agent's call.
7. After disabling via `DELETE /api/v1/connections/{id}`, the previously
   opened app handle cannot reach the provider (`404`) and a fresh connection
   cannot be opened — the counter is unchanged. This is the revocation proof.
8. Reopening the same store with a fresh router (simulated restart/reconnect)
   preserves the disabled preference, leaves the sibling binding enabled, and
   the sibling remains callable.

Memory-provider fixtures (issue #151) reuse the same state matrix: declared /
unsupported / authorized / callable / disabled, with a provider-side receipt
standing in for the call counter.

## Recorded support matrix

The fixture is host-independent. The matrix below records what each host was
actually observed to support; update it only from a run that produced the
evidence, never from a declaration. "Not verified" is not "supported".

| Host | Init + tool list | Read-only call | Revocation | Persistence | Status |
| --- | --- | --- | --- | --- | --- |
| CLI / fixture router (this repository) | verified | verified (counter) | verified (no post-disable reach) | verified (store reopen) | supported |
| Desktop (CueMesh Desktop) | not verified here | not verified here | not verified here | not verified here | unrecorded |
| External MCP hosts (Claude-style, Codex, generic ACP) | projected config verified in unit tests | not verified here | not verified here | not verified here | unrecorded |
| Motik | not verified here | not verified here | not verified here | not verified here | unrecorded |

Host-specific verification requires that host's real runtime and is recorded
separately; a green fixture run in this repository does not upgrade any
external host row.
