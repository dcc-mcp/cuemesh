"""Fail-closed ledger check for the joint Skydive/provider live-video run."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path

def require_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SystemExit(f"missing evidence field {name}")
    return value

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    if os.environ.get("CUE_LIVE_VIDEO_REAL_E2E") != "1":
        print("SKIP live-video qualification requires CUE_LIVE_VIDEO_REAL_E2E=1")
        return 0
    raw_path = args.evidence or Path(os.environ.get("CUE_LIVE_VIDEO_EVIDENCE", ""))
    if not raw_path or not raw_path.is_absolute():
        raise SystemExit("provide an absolute --evidence path or CUE_LIVE_VIDEO_EVIDENCE")
    evidence = json.loads(raw_path.read_text(encoding="utf-8"))
    for field in ("run_id", "call_id", "share_id", "provider", "mode", "clock_mapping"):
        require_text(evidence.get(field), field)
    if evidence["mode"] != "webrtc_video":
        raise SystemExit("evidence mode must be webrtc_video")
    if evidence.get("track_negotiated") is not True:
        raise SystemExit("provider did not record a negotiated video track")
    if any(type(evidence.get(field)) is not int or evidence[field] <= 0
           for field in ("frames_sent", "frames_received")):
        raise SystemExit("media counters do not prove bidirectional video")
    if not evidence.get("model_response"):
        raise SystemExit("model response evidence is missing")
    if evidence.get("stop_confirmed") is not True:
        raise SystemExit("video stop was not confirmed")
    if any(key in evidence for key in ("raw_sdp", "frames", "credentials")):
        raise SystemExit("raw media or credentials must not be stored in qualification evidence")
    print(json.dumps({"status":"live_video_ledger_schema_validated",
                      "native_media_verified":False,
                      "run_id":evidence["run_id"], "call_id":evidence["call_id"],
                      "share_id":evidence["share_id"], "provider":evidence["provider"],
                      "frames_sent":evidence["frames_sent"],
                      "frames_received":evidence["frames_received"],
                      "stop_confirmed":True}, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
