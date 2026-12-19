# Steering active runs

## Personal dispatcher

Use `POST /api/v1/personal/{agent_id}/runs/{run_id}/steer` for an owner message about a run in that personal session. The run in the URL supplies context for a normal message. It becomes the execution target only for explicit actions.

| Request body | Effect |
| --- | --- |
| `{"note":"What is still running?"}` | Default `dispatch`. Send the dispatcher the message and up to 64 active run previews. Reuse a running dispatcher or frontdesk turn, otherwise enqueue on the separate dispatcher lane. |
| `{"mode":"forward","note":"Use the smaller sample","idempotency_key":"adjust-1"}` | Deliver to the selected run via the run input contract. |
| `{"mode":"stop"}` | Request cancellation of the selected run and its `request_cancel` descendants. |
| `{"mode":"preempt","note":"Restart with the smaller sample"}` | Explicit compatibility operation. Request cancellation and enqueue a replacement turn. |

The response and `personal.run.steered` trace report `dispatcher_turn`, `steered_dispatcher`, `forwarded_to_run`, `queued`, `refused`, `stopped_run` or `preempt`. A stop is a request. Check the run status for final confirmation. The standard `POST /api/v1/runs/{id}/cancel` remains available.

To create an independent worker use `POST /api/v1/personal/{agent_id}/runs` with `{"lane":"worker","content":"Check the sample","parent_run_id":"<dispatcher-run-id>"}`. Personal parent links use `abandon` and are committed with admission.

Managed subagents assigned with a personal dispatcher or frontdesk turn as `parent_run_id` also use `abandon`. Stopping that turn leaves the children running and preserves their result routing. To stop one child, cancel its run or use `POST /api/v1/sessions/{id}/subagents/{child_id}/cancel`. Other managed parent links and team workflow steps keep `request_cancel`. An ordinary message grants no permission to perform a stop, forward, or approval. Clients select those actions explicitly.

## Run input

`GET /api/v1/runs/{id}` reports `steer` as `native` for Codex app-server, `next_step` for Claude CLI and `none` for ACP v1 and model-api. Live admission ignores capability hints in the message. Hypothetical admission with a state override remains a simulation.

`POST /api/v1/runs/{id}/inputs` accepts text only.

```json
{"content":"Use the smaller sample","idempotency_key":"adjust-1"}
```

Read `outcome` and `reason`. A successful HTTP response may report `refused` for an inactive run or a reconciliation fence. A `queued` response means delivery is pending. Repeat the same request on the same run to refresh the receipt, including `input_id` and, after promotion, `next_run_id`. Reusing a key for different content returns 409. This guarantee applies to run inputs and targeted forwarding. Ordinary dispatcher turns and preemption are separate submissions.

Tools finish before native delivery. Approval requests stay on their own decision route. Claude receives a UUID and priority `next`. Codex receives the exact current `expectedTurnId`. On a refusal or an ended turn the scheduler admits the pending input on the original CueMesh lane. Warm Codex thread reuse requires a matching account, lane and runtime contract. Cold starts may reconstruct history on a fresh upstream thread.

The account database retains FIFO order and delivery state across restarts. An explicit stop discards unsent inputs. An interrupted provider write with no confirmed outcome stays reserved to avoid blind replay. Inspect the original run and follow normal reconciliation before deciding whether to resubmit. No external provider can guarantee exactly-once execution across an unacknowledged write.

## Offline verification

With `vx`, the repository Rust toolchain and Node.js on PATH, run the following in PowerShell. The tests use temporary SQLite databases and local stdio peers. They need no provider credentials.

```powershell
$env:CARGO_TARGET_DIR = Join-Path (Get-Location) 'target-steer'
$env:CARGO_BUILD_JOBS = '3'
$env:CARGO_PROFILE_TEST_DEBUG = '0'
$env:CARGO_PROFILE_DEV_DEBUG = '0'
vx cargo test --locked -p cuemesh-server --lib steer_tests -- --test-threads=2
```
