# DCC Buddy assistant media

This change extends the authenticated `GET /api/v1/sessions/{id}/messages` response. The original fields and message order are preserved. Clients that only read `content` can continue doing so. Use `Cache-Control: private, no-store` for history.

## What can appear

* Completed turns can return explicitly selected PNG, JPEG or WebP uploads via `reference_image_id` or the ordered `reference_image_ids` array. Each image remains limited to 1 MiB decoded. Inherited groups grant no publication authority. See [the input contract](frontend-contract.md#reference-images).
* Each top-level Claude assistant image or ACP assistant image notification on the active stdio session must match the approved MIME and Base64 bytes. Only confirmed rasters appear in `images: [{name, mimeType, data}]`, in selection order with generic names. An image-only answer has empty `content`. Upload, input delivery, history restoration and provider success alone never imply inspection.
* A separately confirmed inspection goes in `blocks` as `viewed` followed by the answer's `text`. Only the internal adapter contract and its tests currently support this case. None of the present providers supplies a verified inspection binding. Never label a prompt image, an arbitrary tool result or a path as viewed. When both uses concern the same raster, the output wins.
* Missing, stale, over-budget or invalid media falls back to legacy text. No source file, data URI, remote URL, tool name, tool argument, thought or unstructured message is a publication source.

## Stream and terminal semantics

A matching frame is provisional. ACP appends `agent_message_chunk` data but a complete `agent_message` supersedes the previous provisional message. Only a matching successful JSON-RPC result with `stopReason=end_turn` confirms media. Claude uses the native top-level result with explicit `is_error=false`, a successful subtype and stop reason when present, and no error report. The adapter's synthesized ACP stop never grants publication. Reject all mixed path, URL or URI image sources. The upload gate is unchanged. For publication the engine also checks container signatures and endings or declared length. These checks do not decode pixels.

The producer keeps separate bounded suffixes for reply and thought streams within one attempt. It removes the current service token, scoped gateway capability and recognized whitespace-separated credential assignments before storing deltas. No reader or replay cursor owns mutable filtering state. Unresolved prefixes expire on withdrawal or teardown. Markers over 256 bytes suppress streaming for that attempt. Committed history supplies the complete sanitized answer. This is a filter for known markers, not a general secret scanner.

A promotion emits the run and attempt without repeating withdrawn text. An empty final result can fall back only to text still belonging to the current subturn. Non-streamed tool-use narration is excluded. Earlier public deltas may already have been delivered before the provider reclassified them. Clients must process the withdrawal marker and resync authoritative history on gaps. The engine does not retroactively remove past events.

## Scope and storage

The existing scoped store holds the image bytes. Each immutable receipt binds the upload ID, digest, use, attempt and lease generation. A single receipt keeps its original representation. A batch stores an ordered `receipts` list. History rejects duplicate, out-of-order or unselected entries. The v2 namespace excludes experimental receipts that lacked terminal confirmation and binds the use to the digest. It is staged before task completion so the first terminal history read can resolve it. The read checks the committed assistant row, session, task, attempt, generation, explicit reference and digest. A failed completion can leave an unreachable metadata record. The bridge never retries a provider to repair presentation.

One batched metadata lookup covers the newest 64 assistant rows. History examines at most 12 published candidates, newest first, and adds at most 3 MiB of serialized fields. If one does not fit, older smaller items can still be included. The downstream Desktop broker still enforces its own complete-envelope budget. No media bytes or receipts are added to `MessageRecord`, history search, embeddings, event deltas, or the sync outbox. Secondary clients without the account-local store see text only.

## Remaining producer contract

A path-only image viewer and a freshly generated work lack an approved result handle. A future trusted adapter needs an explicit completed inspection or result receipt bound to the current account, session, run, attempt and authorized raster. For the current reference, pass the verified raster to `Turn::confirm(Use::Viewed, mime, data)` only after an actual inspection acknowledgement. A new work requires a separate authorized result binding before any extension of this check. Never accept a model-supplied image ID as that authorization. There is no new RPC, credential or file reader.

## Offline verification

```sh
cargo test --locked --offline -p cuemesh-server --lib -- images::publication:: stream_privacy:: context_recall:: tool_activity:: codex_app_server::image_tests tests::exposes_manifest_and_persists_session_messages model_api::tests::responses_protocol_streams --include-ignored --skip actual_e5_http_search_preserves_authority --test-threads=1
cargo test --locked --offline -p cuemesh-persist --test context_index --test context_semantic --test history_embeddings --test history_terms
```

The first command runs local Node.js stdio fixtures through the Claude and ACP adapters, upload and run routes, worker, SQLite store and message history. It skips the separate test requiring an installed E5 encoder. No test here calls a real model or DCC.
