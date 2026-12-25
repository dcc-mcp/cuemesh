# `live_video_v1` Fixtures

Shared versioned fixtures for CueMesh and client integration tests covering
the `liveVideoV1` negotiation contract (see `docs/live-video-contract.md`):

- `capabilities.json` — `GET /api/v1/live/config` profiles (`stock_unverified`,
  `legacy_omitted`, `webrtc_h264_verified`, `image_frames_only_verified`).
- `request.json` — Valid session creation requests (legacy omitted, explicit
  `none`, `webrtc_video`, `image_frames`, and DCC-bound `webrtc_video`).
- `answer.json` — Provider SDP answer fixtures (accepted `recvonly`/`sendrecv`,
  `image_frames`, `inactive`, `port 0`, `sendonly`, codec mismatch `VP8`,
  omitted video m-section, and switched provider).
- `rejection.json` — Typed rejection matrix including legacy server omission,
  unsupported version, forbidden handle/secret/SDP fields, expired bindings,
  implicit provider switch refusal, mode/codec mismatches, and redaction assertions.
- `stop.json` — Pause, stop, duplicate stop, revoke, expire, disconnect, and
  wrong-binding control cases for `PATCH /api/v1/live/sessions/{call_id}`.
