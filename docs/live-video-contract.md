# Live Video Negotiation v1 (`liveVideoV1`)

Versioned contract and fixtures for negotiating optional provider video input
during authorized window sharing on CueMesh live calls.

## Capability discovery

`GET /api/v1/live/config` exposes an optional read-only `liveVideoV1` object
keyed by `(provider, voiceModel, transport)`:

- `webrtc_video`: active WebRTC video receive track negotiated in SDP with a
  verified codec (`recvonly` or `sendrecv`).
- `image_frames`: explicit frame-input mode distinct from WebRTC video and
  distinct from one-shot chat JPEG uploads.
- `none`: audio-only; live video is unavailable.
- Omission of `liveVideoV1` (legacy server) means live video is unsupported.

The stock CueMesh server reports `mode: "none"` and `verified: false` for all
built-in providers until a live provider is jointly verified. An accepted audio
call, a catalog vision flag, or a one-shot JPEG upload never implies live video
support.

## Session creation and rejection

Both `POST /api/v1/live/sessions` and `POST /api/v1/live/dcc-sessions` accept an
optional `liveVideo` object:

```json
{
  "version": 1,
  "mode": "webrtc_video",
  "codec": "H264",
  "shareId": "share_win_01",
  "generation": 1
}
```

- `shareId` is an opaque, call-scoped correlation identifier (`[A-Za-z0-9._-]`)
  and grants no capture or window authority.
- Window handles, grant secrets, local media handles, credentials, and raw SDP
  fields inside `liveVideo` are rejected with `400 live_video_forbidden_field`
  and never echoed or forwarded.
- Implicit provider switching (`provider: "auto"` with active video mode) is
  refused with `409 live_video_provider_required`.
- Codec mismatches, inactive or rejected SDP video sections, wrong directions
  (`sendonly`/`inactive`), expired or reused bindings, and provider mismatches
  fail closed with typed errors without falsely reporting video-ready.

## Share control, stop, and reconnect

`PATCH /api/v1/live/sessions/{call_id}` accepts an optional `liveVideo` control
object with `action` in `pause | stop | revoke | expire | disconnect`.

- `pause` pauses video without invalidating the generation or stopping audio.
- `stop`, `revoke`, `expire`, and `disconnect` invalidate `(shareId, generation)`
  locally and stop the upstream share with a bounded 500 ms peer-ack timeout so
  congestion never stalls local fencing (`ackMode: "local_fenced"` vs
  `"peer_ack"`).
- Duplicate stop on an already closed binding returns `200 OK` with
  `duplicate: true, ignored: true` without re-emitting `live.video.stopped` or
  re-invoking upstream stop.
- Wrong `shareId` or generation returns `409 live_video_binding_mismatch`.
- Reconnecting requires a fresh `shareId` or strictly higher `generation`.
- Share stop, run cancellation (`POST /interrupt`), and call hang-up
  (`DELETE /sessions/{call_id}`) remain strictly distinct.

## Live model vs delegated planner context

- The **live realtime model** receives negotiated audio (and, when verified and
  active on a permitted adapter, the negotiated video track or frame stream).
- The **delegated CueMesh planner** receives committed text transcripts,
  execution model/effort options, and any explicitly uploaded session reference
  images (`POST /api/v1/sessions/{id}/images`) — never raw SDP, window handles,
  or unverified live video frames.

## Slice 1 verification boundary

Verified in this repository using controlled-peer tests and the versioned JSON
fixtures in `tests/fixtures/live_video_v1/`:

- Capability declaration and legacy omission semantics
- Negotiation, echo, typed rejection, forbidden-field redaction, no silent
  provider switch
- Pause, stop, revoke, expire, disconnect, duplicate stop, congested stop ack,
  late-event filtering, reconnect fresh-binding fencing
- Non-regression for JPEG reference image upload, transcript handoff, SSE
  replay, `interrupt`, and `DELETE` hang-up

Not yet verified in Slice 1 (deferred to joint live-provider integration):

- Paid/external live provider real model vision response (e.g., unpredictable
  visual change confined to a test window with Skydive)
- Cross-repository timing/clock mapping and source frame age benchmarks
