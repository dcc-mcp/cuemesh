# ADR 0009: Unified Super Agent Harness, SEP-2640 Skills over MCP, and Complete Gear Evolution Suite

- **Status**: Accepted
- **Date**: 2026-12-14
- **Supersedes / Extends**: Extends ADR 0001 (Local-First Boundaries), ADR 0002 (Memory & Personal Agent Mesh), ADR 0006 (Event Fanout & Run Lineage), ADR 0007 (Goals Bound a Run Tree), ADR 0008 (Local Multi-Account Isolation), and PR #85 (`cuemesh-evolution`).

## Context

CueMesh v0.9.0 already ships local-first durable sessions, native subagents and session forks (`subagents.rs`), multi-account isolation (`accounts.rs`), a permanent `/mcp` Magpie artifact & mesh server (`artifacts/mcp_provider.rs`), read-only DCC scene inventories (`studio/inventory.rs`), and the first stage of Gear-inspired continuous improvement (`cuemesh-evolution`: ACE `Playbook` + GEPA Pareto frontier `refine` for recall and skill recommendations).

To operate as a true **Super Agent Orchestration Kernel** that external coding agents (**Codex**, **WorkBuddy/CodeBuddy**, **Claude Code**) and **DCC-MCP Desktop** can invoke with minimal token overhead and continuous self-improvement, four complementary gaps remained:

1. **Layered, Auditable Harness Composition**: No DSH-style layered plugin profiles (`cuemesh.patch.yaml` full-block config override semantics), no Three-Role Seam topology (`HarnessKernel`), and no declarative `DccCapabilityRegistry` unifying DCC host capabilities.
2. **Progressive Skill Disclosure over MCP**: `/mcp` exposed tools eagerly without SEP-2640 (`io.modelcontextprotocol/skills`) 3-tier progressive skill loading (`skills/list` → `skills/get` → `resources/read` / `resources/directory/read`) or compact Super Agent delegation meta-tools with anti-recursion protection.
3. **Complete Gear Evolution Algorithms**: Beyond ACE/GEPA vocabulary playbooks, continuous Super Agent optimization needs structured execution evidence & failure attribution (`diagnosis`), rapid candidate screening with small-suite exact fallback (`rrsi`), score-ordered instruction optimization (`opro`), fresh-sample anti-overfitting verification (`darwinx`), failure-driven regression synthesis (`curriculum`), and reviewed execution/routing strategies (`ExecutionPlaybook`).
4. **Closed-Loop Super Agent Orchestration**: High-leverage delegation (`POST /api/v1/super/runs`, `cuemesh delegate`, `/a2a` auto-route) needed to unify native `subagents` / ADR 0006 lineage / ADR 0007 goals with **reviewed** `cuemesh-evolution` strategies — strictly preserving PR #85's invariant that unreviewed outputs never silently rewrite live routing, prompts, or security policy.

## Decisions

### 1. Complete Gear Algorithm Suite in `cuemesh-evolution` (Zero I/O, Bounded, Deterministic)
`crates/cuemesh-evolution` remains a pure offline policy-search crate (zero storage, network, tool, or model access) and adds:
- `diagnosis`: secret-free `ExecutionEvidence`, `FailureClass` attribution, contrastive `StrategyEdit` synthesis (explicitly refusing to alter policy on `ApprovalDenied` / `RecursionBlocked`).
- `strategy`: `ExecutionPlaybook` + `StrategyRule` + GEPA `refine_strategy` (typed allowlisted agent/mode/skill/iteration caps; rejects unsafe/policy-bypass directives).
- `rrsi`: `screen_candidates` with multi-stage early pruning, regression veto, and exact full-suite fallback for small suites (`<= 48` samples, encoding offline replay findings).
- `opro`: `OproTrajectory` maintaining ascending score-ordered instruction candidates with safety & zero-regression guards.
- `darwinx`: `verify_fresh` re-verifying candidates on strictly disjoint fresh sample splits with leakage detection and generalization-gap gating.
- `curriculum`: `CurriculumSuite` synthesizing deduplicated failure-driven regression cases and deterministic disjoint `training` / `holdout` / `fresh` splits.

Server-side runtime endpoints live in `crates/cuemesh-server/src/evolution_engine.rs` under `/api/v1/evolution/*`, behind `ScopedState` (ADR 0008), `account:write`, `If-Match` CAS revisions, SHA-256 digest verification, and structured audit logging.

### 2. DSH Layered Plugin Profiles & `HarnessKernel`
- `crates/cuemesh-manifest/src/profile.rs` resolves ordered layers (`default`/`desktop`/`superagent`/`headless` bundles → manifest `plugins` → `cuemesh.patch.{yaml,yml,json}` → CLI `--patch`) using **full-block config replacement** (DSH invariant) auditable via `cuemesh config dump`.
- `crates/cuemesh-core/src/harness.rs` provides `HarnessKernel` (Three-Role Seams, reversible mount/toggle/replace/unmount, BGPD `BehaviorSpec` topology).
- `crates/cuemesh-core/src/platform.rs` adds `MemoryAuditSink` (ring buffer + optional JSONL tee) and `DccCapabilityRegistry` aligned with `studio/inventory.rs` tool names across Maya, Blender, Houdini, 3ds Max, Unreal, Photoshop, and Nuke.

### 3. Unified `/mcp` with SEP-2640 (`io.modelcontextprotocol/skills`) & Super Agent Meta-Tools
- Extends `artifacts/mcp_provider.rs` and `cuemesh mcp` (`mcp_stdio.rs`) without removing any existing Magpie artifact, memory, or mesh tools.
- Advertises `capabilities.extensions["io.modelcontextprotocol/skills"] = { "directoryRead": true }` and serves `skills/list`, `skills/get`, `resources/list`, `resources/read`, and `resources/directory/read` via `mcp_skills.rs` (local `SKILL.md` SHA-256 manifests + dynamic Harness/Evolution/Workflow/live DCC-MCP skills).
- Adds 6 compact Super Agent & Gear Evolution meta-tools: `cuemesh_discover`, `cuemesh_delegate`, `cuemesh_status`, `cuemesh_cancel`, `cuemesh_approve`, and `cuemesh_evolution` (read-only/preview).

### 4. Unified `SuperRun` Orchestration (`auto` / `fast` / `fanout` / `hyra`) + Anti-Recursion
- `crates/cuemesh-server/src/superagent.rs` builds directly on `conversations::enqueue_admitted_turn`, ADR 0006 (`parent_run_id` cascade cancel), ADR 0007 (`goal`), and ADR 0008 (`ScopedState`), without duplicating `subagents.rs` routes.
- Enforces `CallLineage` (`X-CueMesh-Call-Depth`, `X-CueMesh-Call-Chain`, `X-CueMesh-Caller` → HTTP 409) and propagates `CUEMESH_CALL_DEPTH`/`CHAIN` to child processes via `agent_env::apply_call_lineage` while keeping `CUEMESH_TOKEN` and secrets withheld.
- Reads **only promoted** `ExecutionPlaybook` and `skills` playbooks before dispatch; records verified secret-free `ExecutionEvidence` and feeds verified failures into Gear `CurriculumSuite` during `hyra` iterative refinement.
- Upgrades `/a2a` (`a2a_send`) with optional promoted-strategy auto-routing when `agent_id` is omitted or `"auto"`.

## Consequences

- **Strict Separation of Concerns**: User Memory, Reviewed Execution Experience (`Playbook` / `ExecutionPlaybook` / `Curriculum` / `OPRO`), and Security Policy (`PolicyEngine` / `run_approvals`) remain strictly separated with independent lifecycles.
- **Zero External Infrastructure Required**: All new state persists via `Store::settings` / `merge_settings`, preserving full SQLite + PostgreSQL parity and single-binary local-first operation.
- **Backward Compatibility**: All existing `/api/v1/*`, `/mcp` Magpie/Mesh/Memory tools, `/a2a`, `cuemesh evolution`, and `cuemesh mcp` contracts remain intact.
