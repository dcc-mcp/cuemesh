# Connector Provider Contract (`cuemesh.connector-provider.v1`)

This document specifies the transport-neutral wire contract for optional cloud
application connector providers. A third-party provider written in any language
(Rust, TypeScript/Node, Python, Go) can implement this contract out-of-process
over loopback HTTP or the existing extension transport without modifying
CueMesh core or using native ABI/N-API bindings.

A minimal Rust-only CueMesh installation **does not require Node.js** or any
external broker.

## Architectural Boundaries

- **Rust contract boundary**: `cuemesh_core::connector_contract` owns validation,
  lifecycle state transitions, opaque credential-reference rules, receipt
  fingerprinting, and event signature/deduplication helpers.
- **Distinct from local app registry**: Cloud account authorizations are kept
  separate from node-scoped executable/package registrations
  (`cuemesh.app-registry.v1`).
- **No new scheduler, event bus, or token store**: Providers reuse CueMesh's
  existing `HarnessKernel` seam bindings (`bind_provider` /
  `verify_provider_binding`), `DeploymentContract` admission, scoped idempotent
  receipts, and signed webhook deduplication (`docs/external-wakes.md`).
- **Metadata is never authority**: Installing or staging a provider does not
  enable it or grant account consent. Every call and event checks exact scope,
  `ProviderLifecycle::Enabled`, `ConsentState::Granted`, the current harness
  binding revision, capability grants, and deployment permissions.
- **No raw secrets on the wire**: Wire envelopes accept only opaque
  `credentialRef` strings (`vault:...`, `env:...`, or `ref:...`). Forbidden
  credential field names (`token`, `accessToken`, `refreshToken`, `apiKey`,
  `clientSecret`, `authorization`, `password`, `secret`) and credential-like
  prefixes are rejected fail-closed.

## Wire Endpoints (Loopback HTTP Fixture Convention)

An out-of-process provider exposes four small JSON endpoints:

| Method & Path | Purpose |
| --- | --- |
| `GET /v1/catalog` | Returns a `ConnectorCatalog` descriptor. |
| `POST /v1/invoke` | Accepts an `InvocationRequest`, returns an `InvocationReceipt`. |
| `POST /v1/events` | Accepts a signed `ConnectorEventEnvelope`, returns admission status (`accepted` or `duplicate`). |
| `POST /v1/revoke` | Revokes a `connectionId` so subsequent calls and events fail closed. |

## Strict Versioning & Unknown Fields

Every envelope requires `"contract": "cuemesh.connector-provider.v1"` and
disallows unknown fields (`deny_unknown_fields`). Any missing, old, or unknown
contract version is rejected immediately with no legacy fallback.

## Idempotency, Signatures, and Sanitized Errors

- **Invocation receipts**: Scoped by `(tenant_id, account_id, connection_id,
  capability, idempotency_key)` and persisted in
  `cuemesh-persist::connector_receipts`. `ReceiptStatus` separates `accepted`
  (platform accepted the request), `delivered` (independently verified delivery),
  `read` (independently verified read), `failed`, `unsupported`, and `uncertain`
  (outcome cannot be proven, e.g. dropped response after send or expired dedupe
  window). `uncertain` and accepted/delivered/read receipts forbid automatic
  resend; status transitions are strictly monotonic (`uncertain` -> `accepted`
  -> `delivered` -> `read`). Replaying the same request inside the provider's
  dedupe window (e.g. Feishu's 3600-second `uuid` window,
  `FEISHU_SEND_DEDUPE_WINDOW_SECS`) returns the original receipt with
  `"replayed": true`; replaying outside the window returns
  `ReplayDecision::UncertainWindowExpired` unless the receipt is already
  confirmed as `delivered` or `read` (which still return `ReplayDecision::Replay`).
  Reusing the same key with a different `payloadFingerprint` fails with
  `idempotency_conflict`.
- **Single-conversation authorization**: `AuthorizedConversationGrant` binds
  outbound sending strictly to immutable `account_id` and `conversation_id`
  values (separate from display names) for explicitly authorized official app
  bot conversations, rejecting personal accounts, broadcasts, and wildcards.
- **Signed events**: Signed with HMAC-SHA256 (`v1,<hex>`) over the compact JSON
  array `[provider,connectionId,eventId,eventType,timestamp,sha256(payload)]` to
  prevent delimiter ambiguity and bind `eventType`. Exact redelivery returns
  `duplicate`; reusing an `eventId` with a different payload digest fails with
  `idempotency_conflict`.
- **Event authorization composition**: `ConnectorCatalog::capability_for_event`
  maps each `eventType` to its declaring available capability, and
  `EventDedupeLedger::admit` verifies exact scope, `ProviderLifecycle::Enabled`,
  `ConsentState::Granted`, the current `HarnessKernel` binding revision,
  capability grant, deployment permission, and HMAC signature before admitting
  the event.
- **Sanitized errors**: Failures return `{ code, message, retryable }`. Messages
  are bounded to 256 bytes and redacted whenever credential-like material
  appears. Raw tokens never appear in receipts, errors, logs, or model context.
- **Revocation**: Revoking a connection blocks subsequent invocations, rejects
  in-flight/stale receipts whose `bindingRevision` no longer matches, and
  blocks further event ingress without falling back to another account or local
  CLI credential.

## Machine-Readable Schema & Fixtures

- Wire JSON Schema: [`examples/connectors/connector-provider.schema.json`](../examples/connectors/connector-provider.schema.json)
- Shared catalog fixture: [`examples/connectors/catalog-fixture.json`](../examples/connectors/catalog-fixture.json)
- Optional out-of-process TypeScript/Node fixture (zero npm dependencies,
  requires Node 24+): [`examples/connectors/mock-provider.ts`](../examples/connectors/mock-provider.ts)

## Adding a Third-Party Provider

1. Implement the four wire endpoints above against
   `cuemesh.connector-provider.v1` and publish a unique namespaced provider ID
   (for example `studio.tracker`).
2. Keep provider credentials inside the host's existing vault or `env:`
   references; pass only opaque `credentialRef` values across the wire.
3. Validate the catalog and invocation/receipt/event round-trips against the
   same contract conformance test suite (`crates/cuemesh-core/tests/connector_mock_proof.rs`).
4. Mount and enable the provider in the operator's harness profile; grant
   explicit account consent before invoking any capability.
