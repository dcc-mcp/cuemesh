# Troubleshooting

Start with the status code, endpoint family, operation and approximate time. Record the alias and resolved connection ID inside the authorized workspace. Keep headers, keys, prompts, issue content and scene details out of logs.

## A gateway request fails

| Symptom | Check first |
| --- | --- |
| 400 | Remove query parameters. Send one JSON object. Check the operation-specific fields. |
| 401 | Supply exactly one app credential. Check the `cmgw_` prefix, at least 32 following random characters and matching lowercase SHA-256 hex in the server registry. |
| 403 | Confirm the grant, account and operation policy. For Super Agent, check the endpoint binding separately. |
| 404 | Verify the binary includes the gateway, `CUEMESH_GATEWAY_FILE` is set, and the correct app can see the alias. A missing upstream object may also return 404. |
| 409 | Inspect the session pin, event ID or write admission record. Do not automatically switch targets. |
| 501 | Compare `GET /v1/services` with the [compatibility matrix](./compatibility.md). A different adapter might not implement the operation. |
| 503 | Check the registry, credential references and [metering capacity](./usage-analytics.md#capacity-and-shutdown). Reduce concurrent calls. Reconcile a write before retrying it. |
| 502 or 504 | Check upstream availability, response bounds and deadlines. Keep the original connection. |
| 202 for a comment | Wait for the authorized approval decision. Preserve input, target, session and idempotency key. |

## A stream stops early

Check the native terminal event or error event as described in the [model guide](./model-gateway.md). Close the connection when the caller cancels. Do not interpret a partial answer as permission to execute a proposed tool. Missing final usage may mean the provider never supplied a total.

## A host or memory is unavailable

Confirm the live host binding, PID and snapshot freshness. Recheck the source, speaker, room and memory partition before retrying a read. A revoked provider or tombstone must not be bypassed by redirecting private content to another backend. See [memory policy](./memory-providers.md) and [Super Agent](./super-agent.md).

Forgetting prevents retrieval through CueMesh. Both tested memory SDKs retained original text in native history. Check provider retention settings separately. For a missing service, use the [installation guide](./plugin-packages.md) to distinguish a staged package, enabled connection, app grant and verified read.

## A count looks wrong

Compare the same time window, app, source and connection in [usage analytics](./usage-analytics.md). A single logical operation can make multiple upstream attempts. Keep reports and estimates separate from observed traffic. Before retrying a write, reconcile its outcome with the original service.
