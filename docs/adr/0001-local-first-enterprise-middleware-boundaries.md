# ADR 0001: Local-First Core and Enterprise Middleware Boundaries

- **Status**: Accepted
- **Date**: 2026-12-06
- **Scope**: `cuemesh-core`, `cuemesh-persist`, `cuemesh-server`, `distribution.yml`

## Context

CueMesh serves two deployment profiles from one codebase:

1. **Local-First DCC & Personal Agent Runtime** (default): Embedded or managed by
   DCC-MCP Desktop, DCC Buddy, AuroraView panels, or local CLI users. It must stay
   a single zero-dependency binary with SQLite, local filesystem storage, zero-login
   loopback operation, and no external cloud infrastructure required.
2. **Enterprise & Multi-Platform Agent Middleware** (opt-in): Deployed in containers
   or cloud clusters serving shared teams, multiple frontends, arbitrary DCC hosts,
   and external orchestrators (such as Multica, OpenMausBot-style catalogs, or
   OAuth-connected SaaS tools).

Without explicit trait boundaries in `cuemesh-core`, binary attachments tend to
accumulate inside relational database rows or direct `std::fs` calls, authentication
splits across ad-hoc token checks, and DCC studio workflows hardcode individual host
apps.

## Decision

CueMesh defines four provider-neutral platform seams in `cuemesh_core::platform`
that carry zero external runtime dependencies in the default local profile:

1. **Object / Blob Storage (`BlobStore`)**:
   - Relational stores (SQLite and PostgreSQL) store metadata only (`blob_key`,
     `sha256`, `size_bytes`, `content_type`, `backend`).
   - The default local implementation (`LocalFsBlobStore`) stores content-addressed
     blobs under `CUEMESH_HOME/blobs/` with strict key validation.
   - Cloud deployments can implement `BlobStore` against S3, Aliyun OSS, Tencent COS,
     or MinIO via feature-gated adapters without changing HTTP or domain logic.
2. **Unified Identity & Multi-Tenancy (`AuthProvider` + `Principal`)**:
   - Every authenticated or loopback request resolves to a `Principal` carrying
     `subject_id`, `tenant_id`, `workspace_id`, `roles`, `scopes`, and `auth_method`.
   - Local DCC mode defaults to `LoopbackOwnerAuth` (`tenant_id = "default"`,
     `subject_id = "local-owner"`), preserving zero-login local UX.
   - Remote/enterprise deployments plug in static tokens, device grants, or
     OIDC/JWT/SSO providers through the same `AuthProvider` trait.
3. **Structured Audit & Observability (`AuditSink`)**:
   - Security- and state-changing operations (agent runs, DCC plan approvals, grants,
     plugin changes) emit typed `AuditEvent` records with secret-redacted metadata.
   - Local mode defaults to `NoopAuditSink` (or local JSONL/SQLite sink); enterprise
     deployments can forward events to SIEM, SLS/CLS, Kafka, or OpenTelemetry.
4. **Declarative DCC Capabilities (`DccCapabilityProfile`)**:
   - Studio features (scene listing, viewport frame capture, plan execution) move
     from hardcoded host enums (`Maya`, `Blender`) to declarative tool bindings
     supplied by manifests or DCC-MCP Gateway capability discovery, enabling any
     DCC application to integrate without server code changes.
5. **User-Configurable Policy & Approval Engine (`PolicyEngine`, `cuemesh.policy.v1`)**:
   - Sensitive operations (browser publishing, DCC scene writes, external tool calls)
     evaluate against a declarative, user-owned policy schema reusable across
     CueMesh, `dcc-cua`, `dcc-mcp-core`, and `dcc-mcp-desktop`.
   - Each rule matches by `app`, `origin`, `title_contains`, `categories`, and
     `actions`, supports optional `expires_at` TTLs, and resolves to `allow`, `ask`
     (suspend and wait for user approval rather than hard-failing), or `deny`.
   - Enforcement is **enabled (`enforce`) by default**, and can be switched to
     `audit_only` or `disabled` via global config or environment variables
     (`CUEMESH_POLICY_ENFORCEMENT` / `DCC_MCP_POLICY_ENFORCEMENT`) without code
     changes for enterprise deployments managed by an external gateway.

## Consequences

- **Positive**: Local DCC builds keep minimal binary size, zero external services,
  and full backward compatibility with DCC-MCP Desktop.
- **Positive**: Enterprise features (OSS/S3, OIDC/SSO, multi-tenant RBAC, centralized
  audit/telemetry, external task federation) can be added incrementally behind Cargo
  feature flags without rewriting core domain handlers.
- **Trade-off**: Existing inline blob routes (`images`, `work` artifacts, `backups`)
  and `studio.rs` host dispatch will migrate incrementally onto these traits in
  follow-up slices while preserving existing wire contracts.
