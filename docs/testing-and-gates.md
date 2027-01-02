# Testing and quality gates

CueMesh uses real binaries, real HTTP routes and isolated fixtures for its
important contracts. Mocks belong at the expensive or nondeterministic edge
(model, network, clock), not in place of the shipping adapter, store or process
boundary. A gate is useful only when it can observe the external result and can
fail for the regression it claims to prevent.

## PR gates

- **Rust contracts** run workspace tests and offline process, gateway,
  subscription and sync scenarios in two independent Linux jobs. The E2E
  job builds the exact checked-out dev executable once, reuses it for every
  scenario, and reports build time separately from the real leader lease
  recovery. The stable `rust-contracts` aggregate requires both jobs to
  succeed; cancelled or skipped jobs do not pass. Both build-backed jobs
  retain the 20-minute budget, while scenario groups have bounded step
  timeouts. Windows daemon contracts remain a separate gate.
  PostgreSQL-backed `#[ignore]` tests are not part of a normal `cargo test` run.
- **Container E2E** builds the image, runs the three-container fixture, keeps
  its evidence receipt, then checks PostgreSQL persistence and delivery.
- **Distribution** builds and runs the packaged binary on Windows, Linux and
  macOS before publishing release artifacts.
- **Quality gate** classifies the changed paths. Static checks always run:
  changed Rust files must be rustfmt-clean, the gate planner has tests, the
  lockfile is verified and protocol-neutral crates must keep their declared
  dependency direction (the CLI is the executable composition root). Adding a
  new library crate or dependency edge requires an explicit boundary decision.
  Rust-affecting changes also compile all workspace targets with the default
  feature set; the packaged distribution job builds the embedded Web Chat
  feature. Persistence or server changes additionally start an isolated
  PostgreSQL 16 cluster and run the ignored persistence, recovery,
  subscription, sync and approval contracts. The `quality gate` aggregate only
  accepts a skipped database job when the change plan did not require it.

The planner must fail closed: an unusable git range is an error, not an empty
change set. Adding a new gate means adding it to the aggregate and testing both
its required and not-required outcomes. Keep the stable aggregate check in
branch protection if this workflow becomes required.

## Test boundaries that must remain true

- A persistence contract test must prove the caller can observe the committed
  state through a fresh read. Read-only inbox and work queries must not wait for
  the single SQLite writer.
- Capability tests prove that a call reached a provider, not merely that a
  binding is visible or enabled. Revocation is checked with fresh calls through
  old and new handles.
- Process tests own their child tree and teardown, including on assertion
  failure. A test that only passes alone is a test defect, not a flaky runner.
- Golden outputs and evidence are compared read-only in CI. Update them only
  with an explicit local command and review the resulting diff.
- Never put provider keys into pull-request jobs reachable by untrusted code.
  Live provider, installed-upgrade and recovery qualification belong in a
  trusted scheduled, main-branch or release lane and record the exact artifact
  and environment used.
- Do not add a blanket retry to hide a race. Prefer a barrier, deferred
  dependency or controlled clock that deterministically overlaps the two
  operations. A new guard should be observed failing on a deliberately bad
  input before it is accepted.

## Local checks

```sh
vx lock --check
vx python -m unittest tests.test_ci_plan -v
vx python -m unittest tests.test_crate_boundaries -v
vx python scripts/check_crate_boundaries.py
vx python -m unittest tests.test_capability_coverage -v
vx cargo check --locked --workspace --all-targets
rustfmt --edition 2021 --config skip_children=true --check <changed-rust-files>
```

## Public capability conformance gate

`GET /api/v1/capabilities` derives a machine-readable inventory directly from
the registered `cuemesh_automation` tool catalog (`description`, `input_schema`,
`domain`, `required_scope`, annotations, and scope-aware `availability` /
`availability_reason`). No parallel static list is maintained.

Run the coverage checker and dual-client conformance suite locally (or in Linux
and Windows CI) against a disposable loopback `cuemesh` binary:

```sh
vx cargo build --locked --bin cuemesh
vx python -I -B tests/e2e/capability-conformance.py \
  --binary target/debug/cuemesh \
  --json-out capability-conformance-report.json
```

`tests/e2e/capability-conformance-manifest.json` maps every discovered domain to
its contract-level positive and negative/denial tests and declares expected
restrictions for isolated accounts. Per-operation overrides under `tools` name
the executed conformance case for a registered tool; domain inheritance is
reported separately and is never counted as named execution evidence. The
runner exercises raw Bearer-only HTTP and the official Python SDK
(`cuemesh.CueMeshClient`) against the same authorized resources, asserts denial
cases (`400`, `401`, `404`, `422`), and tags its JSON output with
`"evidence_tier": "fixture_loopback"` so fixture checks are never conflated with
native-provider or packaged-product evidence. Its `--json-out` report includes
`coverage.executed_tools`, `coverage.by_inheritance`, and a per-operation
`coverage.operations` map with observed case names and outcomes; skipped or
failed cases never count as executed coverage.

To verify the same evidence from the standalone checker, pass the live
inventory and the conformance report:

```sh
vx python -I -B scripts/check_capability_coverage.py \
  --inventory capability-inventory.json \
  --execution-report capability-conformance-report.json
```

For affected-crate Rust coverage, `cargo llvm-cov` with `--branch` requires a
nightly compiler; stable toolchains emit line coverage only. Run the workspace
unit suite under the instrumented toolchain and aggregate line and branch
coverage separately for the crates touched by a change.

With PostgreSQL 16 server binaries installed, the same database suite used by
CI can be run directly:

```sh
pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -PgBin /usr/lib/postgresql/16/bin
pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -PgBin /usr/lib/postgresql/16/bin -EvolutionOnly
```

The harness creates a private loopback cluster, passes its disposable DSN only
to the owned test children, and removes the cluster in `finally`.
