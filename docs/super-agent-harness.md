# CueMesh Super Agent Harness, SEP-2640 Skills over MCP & Gear Evolution

CueMesh combines four complementary architectural pillars into a single local-first binary:

1. **DSH-Style Layered Profiles & Harness Kernel (`cuemesh-manifest` + `cuemesh-core`)**:
   - Built-in bundles: `default` (`local`), `desktop`, `superagent`, `headless`.
   - Declarative YAML/JSON patches (`cuemesh.patch.yaml`, `--patch`) with **full-block config replacement** semantics auditable via `cuemesh config dump`.
   - Reversible runtime plugin toggles (`GET/PATCH /api/v1/harness/plugins/{id}`), live Three-Role Seam & BGPD topology (`GET /api/v1/harness/topology`), ring-buffer/JSONL audit stream (`GET /api/v1/harness/audit`), and declarative DCC capability profiles (`GET /api/v1/harness/dcc-profiles`).

2. **Lean `super-agent` MCP (`/mcp/super-agent`) + Unified `/mcp` with SEP-2640 (`io.modelcontextprotocol/skills`)**:
   - Exposes a dedicated context-efficient **`/mcp/super-agent`** endpoint (`serverInfo.name: "super-agent"`, bridged via `cuemesh mcp --mode super-agent`) consolidating the entire CueMesh platform into **6 core + 1 optional (`sa_dcc`) = at most 7 action-dispatched meta-tools** (`sa_discover`, `sa_dispatch`, `sa_run`, `sa_issue`, `sa_library`, `sa_context`, `sa_dcc`) — cutting tool-schema context size by **53.7% vs default `/mcp`** (25 → 7 tools) while adding full headless parity for Issues/Subtasks, PR Index, Deliverable Library, and Custom Runtime probing/handshakes. See [Super Agent MCP Contract](super-agent-mcp-contract.md).
   - Preserves CueMesh's permanent Streamable HTTP `/mcp` and `cuemesh mcp` (`--mode legacy`) for 100% backward compatibility.
   - Advertises `capabilities.extensions["io.modelcontextprotocol/skills"]` with 3-tier progressive skill loading (`skills/list` → `skills/get` → `resources/read` & `resources/directory/read`) over local `SKILL.md` directories (SHA-256 digests), dynamic Harness/Evolution/Workflow skills, and live DCC-MCP `/v1/skills`.

3. **Complete Gear Continuous Evolution Suite (`cuemesh-evolution` + `/api/v1/evolution/*`)**:
   - **ACE**: Incremental, bounded, reviewed `Playbook` & `ExecutionPlaybook` rules.
   - **GEPA**: Failure-first Pareto-frontier search (`refine`, `refine_strategy`) with zero-regression veto and independent holdout gating.
   - **RRSI**: Multi-stage early-pruning screening (`screen_candidates`) with exact full-suite fallback for small suites (`<= 48`).
   - **OPRO**: Ascending score-ordered instruction trajectory (`OproTrajectory`) with safety & anti-injection guardrails.
   - **DarwinX**: Fresh-sample re-verification (`verify_fresh`) with data-leakage detection and generalization-gap gating.
   - **Curriculum**: Failure-driven regression suite (`CurriculumSuite`) with deterministic disjoint `training` / `holdout` / `fresh` splits.
   - Strict separation between **User Memory**, **Reviewed Execution Experience**, and **Security Policy** — evolution never widens permissions or mutates live behavior without explicit review (`evaluate` → CAS `If-Match` + digest `promote` → `rollback`).

4. **Unified Super Agent Orchestration, Issue Spine, Deliverable Library & Custom Runtimes**:
   - `POST /api/v1/super/runs`, `cuemesh delegate`, and `/a2a` auto-route support `auto`, `fast`, `fanout`, and `hyra` modes built natively on `conversations::enqueue_admitted_turn`, ADR 0006 (`parent_run_id` cascade cancel), ADR 0007 (`goal`), and ADR 0008 (`ScopedState`).
   - Enforces anti-recursion `CallLineage` (`X-CueMesh-Call-Depth`, `X-CueMesh-Call-Chain`, `X-CueMesh-Caller` → HTTP 409) and propagates `CUEMESH_CALL_DEPTH`/`CHAIN` to child processes while keeping secrets withheld.
   - Unifies Codex-style named subagents (`/api/v1/sessions/{id}/subagents/*`), local-first Issues & 7-platform bidirectional tracker bridges (`/api/v1/issues/*`), Global Deliverable Library (`/api/v1/library/outputs`), and private local Custom Runtimes (`$CUEMESH_HOME/runtimes/*.yaml`). See [Issues, Library & Custom Runtimes Contract](issues-and-library-contract.md).

## Quick Commands

```bash
# Audit effective layered profile configuration
cuemesh config dump --profile superagent --patch examples/profiles/superagent/cuemesh.patch.yaml

# Start daemon with Super Agent profile and local skills directory (add --web-enabled true for Web UI)
cuemesh serve --profile superagent --patch examples/profiles/superagent/cuemesh.patch.yaml --skills-dir ./skills

# Delegate via CLI (honoring promoted Gear evolution strategies)
cuemesh delegate "Export hero rig to FBX with scale verification" --mode auto --caller codex

# Connect Codex / WorkBuddy / Claude Code over lean stdio `super-agent` MCP (<= 7 meta-tools)
cuemesh mcp --mode super-agent --caller codex

# Preview super-agent bidirectional handshake snippet for a custom local runtime
cuemesh runtimes handshake <runtime-id> --mode super-agent --format codex_toml

# Review Gear evolution state, diagnosis, strategies, curriculum, OPRO
cuemesh evolution strategies
cuemesh evolution diagnose
cuemesh evolution curriculum
cuemesh evolution opro
```
