# Reviewed playbooks

An agent can learn that “漏光” is a useful way to find “light leaking”, or that
an artist usually selects the `uv-check` Skill for a seam inspection. Each
account, agent and scope has its own versioned playbook. Revision zero is empty.
An experiment replays searches or compares past Skill choices. Only an explicit
promotion or rollback changes the active playbook.

## Try it locally

From the repository root, use Python 3.11+ and the pinned Rust toolchain.

```sh
cargo build --locked --bin cuemesh
python tests/e2e/evolution.py --binary target/debug/cuemesh
```

On Windows, pass `target/debug/cuemesh.exe`. The example creates a temporary
home, a loopback listener with a random token and a local CLI fixture. It uses
the Python SDK and the real executable to check recommendation, non-execution,
memory correction, forgetting, rollback and restart. It needs no external
accounts, model downloads or DCC process.

## Prepare a review

Use an API token for a service and account you control. The CLI reads
`CUEMESH_TOKEN` and optionally `CUEMESH_API_URL`. Keep the experiment file
private. Send only short, approved queries and the exact [record references](context-recall.md)
that a successful search should find.

Save an experiment as UTF-8 JSON. Replace the example IDs with real visible
references for the selected agent. The optional outer `contextId` filters the
search. Without it the search can examine all visible history of that agent.
The target's `contextId` always identifies the expected record.

```json
{
  "training": [
    {
      "q": "请查漏光",
      "correction": "light leaking",
      "target": {"clientId":"maya","contextId":"ses_a","recordId":"m1","kind":"message"}
    },
    {
      "q": "漏光问题",
      "correction": "light leaking",
      "target": {"clientId":"maya","contextId":"ses_a","recordId":"m1","kind":"message"}
    }
  ],
  "holdout": [
    {
      "q": "上次漏光的原因",
      "target": {"clientId":"maya","contextId":"ses_b","recordId":"m2","kind":"message"}
    }
  ],
  "budget": {"rounds":4,"width":3,"maxEvaluations":256}
}
```

Provide at least one training case and one independent holdout case. Separate
the target records across splits. Use distinct queries after trimming and
lowercasing. Include successful controls, ambiguous cases and examples where a
rule would be inappropriate. Use fresh holdouts after inspecting results.

A repeated training correction proposes the longest unambiguous phrase shared
by its wordings. In the example the proposed trigger is `漏光`. You can also
supply explicit changes in an `edits` array. Alternatives for one stable ID
compete for a single slot. Use `add` for a new ID, `replace` to
change an existing entry and `remove` to test dropping an entry. To use an
explicit rule for the example, omit both corrections and add this field to the
experiment object.

```json
{"edits":[{"op":"add","id":"light-leak","trigger":"漏光","alternative":"light leaking"}]}
```

## Evaluate, inspect and activate

```sh
cuemesh evolution show maya
cuemesh evolution evaluate maya --file experiment.json
```

Check `report.candidate`, the selected edit IDs in `report.rounds` and the
before/after results. `report.proposals` distinguishes selected edits from
viable alternatives that lost the ranking, regressions and edits with no gain.
`report.evidence` lists training cases in input order and
then the holdout cases if evaluated. Grades are `first`, `top5` (positions
2–5) and `miss`. The aggregate `top5` count includes first place. Only
`decision=improved` can be promoted.

After reviewing the exact changes, pass the returned revision and digest along
with the same file. For example, if the preview was at revision zero, use the
following command with the digest in place of `DIGEST`.

```sh
cuemesh evolution promote maya --file experiment.json --revision 0 --digest DIGEST
cuemesh evolution show maya
```

Check the new behavior through `search_contexts` or
`GET /api/v1/contexts/search?q=...&clientId=maya&retrieval=auto`. Restore a
retained revision with `cuemesh evolution rollback maya --revision 1 --to 0`.
The current revision must match. A rollback creates a new revision. The most
recent eight snapshots are retained. Revision zero is always available.

## Scopes

| Scope | Evidence | Effect after promotion |
| --- | --- | --- |
| `history` (default) | Visible message, run or receipt references | One additional literal lookup after a weak text match in automatic retrieval |
| `memory` | Active memory references with `contextId=memory` for the exact client | Same routing on retained memories in local SQLite |
| `skills` | Completed prompt runs with matching text and zero or one selected guidance Skill | An advisory ID from the enabled guidance catalog or null |

Use the same `--scope` on every command for that playbook. History and memory
rules apply only to `retrieval=auto` with an explicit client. Exact references,
IDs, strong text hits, `retrieval=text` and explicit semantic requests keep their
existing behavior. The longest matching trigger wins. A miss on the alternative
continues with the original query. Candidate terms never go to an encoder.
An incomplete index or unavailable configured encoder can block replay. Let
indexing finish or repair the local encoder before repeating the evaluation.

For Skill experiments set `target.kind=run` and supply the original short prompt
as `q`. Omit `correction` and the outer `contextId`. CueMesh verifies the
completed task, session, agent and recorded `options.skill_ids`. Repeated
selections can generate a proposal. An explicit edit uses the enabled Skill ID
as its alternative. The Skill matcher ignores identifiers such as
`list_scene_objects`, paths and numbered asset names. It can learn “盘点场景”
from requests that also name a tool. Two prompts differing only in these
identifiers cannot serve as independent examples. The original prompt is
still checked against the completed run and included in the review digest.
Include prompts with no selected Skill as negative controls.
The grade measures agreement with the recorded choice. Task completion alone
does not establish that the Skill caused a good outcome.

Use `cuemesh evolution suggest maya --prompt "inspect seams"` or the read-only
Personal Agent MCP tool `suggest_skill` with `{"q":"inspect seams"}`. MCP takes
the agent from the live turn. The result contains only `revision` and
`skillId`. The normal run options and authorization checks still apply.
No experiment changes instructions, starts a task, calls a gateway, modifies
a scene, grants permissions or trains a model.

## HTTP and Python

All routes use `/api/v1/contexts/{clientId}/evolution` with an optional
`?scope=history|memory|skills`. Use the authenticated owner or account API
token and the existing context read scope. Evaluation, promotion and rollback
also require write scope. Anonymous loopback and a browser cookie alone cannot
access the routes. Responses carry a quoted revision ETag and
`Cache-Control: private, no-store`.

| Method and suffix | Body | Python client method |
| --- | --- | --- |
| GET | None | `evolution(client_id, scope=...)` |
| POST /evaluate | Experiment | `evaluate_evolution(client_id, experiment, scope=...)` |
| POST /promote | `{"digest":"…","experiment":{…}}` | `promote_evolution(client_id, experiment, revision=..., digest=..., scope=...)` |
| POST /rollback | `{"revision":0}` | `rollback_evolution(client_id, revision=..., to=0, scope=...)` |
| POST /suggest?scope=skills | `{"q":"inspect seams"}` | `suggest_skill(client_id, prompt)` |

Supply `If-Match: "0"` with the current revision on promotion and rollback.
Missing and stale preconditions return 428 and 412. Promotion replays the
experiment. Its SHA-256 digest binds the account, client, scope, revision,
playbook, experiment, bounded evidence and report. A changed digest, a failed
comparison or a concurrent experiment returns 409. Invisible records return
404. PostgreSQL and SQLite use the existing settings revision transaction.
Replay reads the current store and checks target views again before finishing.
It does not lock history during inference. A separate writer can still change
the corpus after evaluation.

## Algorithm and limits

The Rust implementation adapts [Gear's incremental playbook and staged search
ideas](https://github.com/rsi-gear/gear/blob/f3304c0a624d7b7c23f13f8ecca50417ec0a0bae/docs/guide/zh-CN/algorithms.md)
and [GEPA's complementary candidates](https://arxiv.org/abs/2507.19457).
It uses deterministic search over bounded edits. Gear, Hitch and a generative
model are unnecessary.

1. Score the current version. Probe each edit on affected training misses and
   partial hits. Check successful controls for edits with a gain. Reuse the score
   of each identical query/alternative pair within this replay.
2. Reject any edit that loses a grade. Rank by Top-5 count, then Top-1 count
   and stable edit IDs. Keep the leader and candidates that outperform the
   retained set on at least one case, up to the width limit.
3. Compare the training winner with the original on the holdout once. Both
   splits must strictly improve without any per-case grade loss. An unchanged
   training score ends as `noImprovement`. A failed holdout ends as
   `holdoutRejected`. The verifier protects the submitted cases only.

The default budget is four rounds, width three and 256 evaluations. Maximums
are 32 rounds, width four, 384 evaluations, 96 cases in total, 32 proposed
edits, 32 active rules, 128 KiB per request and 25 seconds per replay. Only one
experiment per account can run at a time in each service process. Incomplete
comparisons cannot be promoted. Queries are limited to 256 UTF-8 bytes.
Keep triggers and recall alternatives to short words or phrases of up to 96
bytes and eight words. IDs use up to 48 ASCII letters, digits, hyphens or
underscores.

Only approved rules and version metadata persist. They can contain sensitive
terms, including shared phrases from user-provided queries. Review them before
promotion. Forgetting a record removes it from live results. It does not remove
an independently approved vocabulary rule or previous snapshots.

See the [measured offline service experiment](../tools/context_recall/SERVICE.md)
and run `pwsh -File tests/e2e/feed-postgres.ps1 -EvolutionOnly` with PostgreSQL
16+ to check competing writers on a disposable local database.
