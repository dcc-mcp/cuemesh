"""Synthetic ledger contract tests; no provider or media is executed."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("live-video-qualification.py")


class LiveVideoQualificationTests(unittest.TestCase):
    def invoke(self, overrides=None, *, enabled=True):
        ledger = {
            "run_id": "synthetic-run", "call_id": "synthetic-call",
            "share_id": "synthetic-share", "generation": 1,
            "provider": "synthetic-none", "mode": "webrtc_video",
            "clock_mapping": "synthetic-clock",
            "track_negotiated": True, "frames_sent": 1,
            "frames_received": 2, "model_response": "synthetic-evidence",
            "stop_confirmed": True,
        }
        ledger.update(overrides or {})
        env = dict(os.environ)
        env.pop("CUE_LIVE_VIDEO_REAL_E2E", None)
        if enabled:
            env["CUE_LIVE_VIDEO_REAL_E2E"] = "1"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ledger.json"
            path.write_text(json.dumps(ledger), encoding="utf-8")
            return subprocess.run(
                [sys.executable, "-I", "-B", str(SCRIPT), "--evidence", str(path)],
                env=env, capture_output=True, text=True, check=False,
            )

    def test_default_skip(self):
        result = self.invoke(enabled=False)
        self.assertEqual(result.returncode, 0)
        self.assertIn("SKIP", result.stdout)

    def test_valid_ledger_is_schema_only(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        self.assertEqual(data["status"], "live_video_ledger_schema_validated")
        self.assertIs(data["native_media_verified"], False)
        self.assertEqual((data["frames_sent"], data["frames_received"]), (1, 2))
        self.assertIs(data["stop_confirmed"], True)

    def test_track_and_stop_are_true_booleans(self):
        for field in ("track_negotiated", "stop_confirmed"):
            for value in (False, "false", "true", 1, None):
                with self.subTest(field=field, value=value):
                    result = self.invoke({field: value})
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")

    def test_frame_counts_are_positive_integers(self):
        for field in ("frames_sent", "frames_received"):
            for value in (0, -1, "1", 1.0, True, None):
                with self.subTest(field=field, value=value):
                    result = self.invoke({field: value})
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")

    def test_original_negative_fixture_refused(self):
        result = self.invoke({"track_negotiated": "false", "stop_confirmed": "false",
                              "frames_sent": "1", "frames_received": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")

    def test_existing_mode_response_and_sensitive_field_guards(self):
        for invalid in ({"mode": "screenshots"}, {"model_response": ""},
                        {"raw_sdp": "synthetic"}, {"frames": []}, {"credentials": "synthetic"}):
            with self.subTest(invalid=invalid):
                result = self.invoke(invalid)
                self.assertNotEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
