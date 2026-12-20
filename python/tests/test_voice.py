import unittest
from unittest.mock import Mock

from cuemesh import CueMeshClient, CueMeshError
from cuemesh.voice import DccVoiceSession


def target(instance="blender-a", pid=1234):
    return {"kind": "dcc", "app": "blender", "attrs": {
        "dcc_lock": instance, "gateway_session": instance, "pid": pid, "file": "not-for-transmission.blend",
    }}


def receipt(status="running", **changes):
    return {"id": "run_a", "session_id": "room", "context": target(), "status": status,
            "options": {"permission_mode": "read-only"}, **changes}


class VoiceTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock(spec=CueMeshClient)
        self.client.base_url = "http://127.0.0.1:7474/"
        self.voice = DccVoiceSession(self.client, "room", "blender", 1234, "blender-a")

    def start(self, text="count"):
        return self.voice.start(text, utterance_id="one", provider="local-stt", locale="zh-CN")

    def test_minimal_voice_metadata_and_stable_retry(self):
        self.client.request.side_effect = [target(), receipt(), target(), receipt()]
        self.assertEqual(self.start().run_id, self.start().run_id)
        capture, run, _, redelivery = self.client.request.call_args_list
        self.assertEqual(capture.args, ("GET", "/api/v1/dcc/context"))
        self.assertEqual(capture.kwargs["query"], {"app": "blender", "pid": 1234})
        self.assertEqual(run, redelivery)
        self.assertEqual(run.args, ("POST", "/api/v1/sessions/room/runs"))
        self.assertEqual(run.kwargs["idempotency_key"], "voice:one")
        self.assertEqual(run.kwargs["body"]["options"], {"permission_mode": "read-only"})
        attrs = run.kwargs["body"]["context"]["attrs"]
        self.assertNotIn("file", attrs)
        self.assertEqual(attrs["pid"], 1234)
        self.assertEqual(attrs["input_modality"], "voice_dictation")
        self.assertEqual(attrs["speech"], {"source": "stt", "provider": "local-stt",
                                          "locale": "zh-CN", "utterance_id": "one"})

    def test_changed_or_unverified_process_never_submits(self):
        legacy = target()
        del legacy["attrs"]["pid"]
        for context in (legacy, target(pid=1235)):
            self.client.request.reset_mock()
            self.client.request.return_value = context
            with self.assertRaises(CueMeshError):
                self.start()
            self.assertEqual(self.client.request.call_count, 1)

    def test_invalid_or_missing_process_in_run_receipt_is_not_a_confirmed_answer(self):
        for pid in (None, 4567, 1234.0, "1234", True):
            with self.subTest(pid=pid):
                context = target(pid=pid)
                if pid is None:
                    del context["attrs"]["pid"]
                self.client.request.side_effect = [target(), receipt(context=context)]
                with self.assertRaises(CueMeshError):
                    self.start()

    def test_bad_input_is_local_and_changed_target_never_submits(self):
        for bad in ("", "  ", "测" * 6000):
            with self.assertRaises(ValueError):
                self.start(bad)
        for bad in ("../room", "room?extra", "room\r\n"):
            with self.assertRaises(ValueError):
                DccVoiceSession(self.client, bad, "blender", 1234, "blender-a")
        self.client.request.assert_not_called()
        self.client.request.return_value = target("other")
        with self.assertRaises(CueMeshError):
            self.start()
        self.assertEqual(self.client.request.call_count, 1)
        self.client.base_url = "https://remote.invalid/"
        with self.assertRaises(ValueError):
            DccVoiceSession(self.client, "room", "blender", 1234, "blender-a")

    def test_steered_reads_exact_run_only(self):
        self.client.request.side_effect = [
            target(), receipt(), receipt(), target(),
            {"run_id": "run_a", "outcome": "steered", "input_id": "input"},
            receipt("completed", output="one selected mesh"),
        ]
        update = self.start().correct("selected only", utterance_id="two")
        self.assertEqual(update.outcome, "steered")
        self.assertNotIn("selected only", repr(update))
        reply = update.poll()
        self.assertEqual(reply.text, "one selected mesh")
        self.assertNotIn(reply.text, repr(reply))
        self.assertEqual(self.client.request.call_args.args, ("GET", "/api/v1/runs/run_a"))

    def test_stale_target_during_correction_never_sends_input(self):
        self.client.request.side_effect = [target(), receipt(), receipt(), target("other")]
        with self.assertRaises(CueMeshError):
            self.start().correct("selected only", utterance_id="two")
        self.assertEqual(self.client.request.call_count, 4)

    def test_refusal_never_cancels_restarts_or_answers_approval(self):
        self.client.request.side_effect = [
            target(), receipt(), receipt(), target(),
            {"run_id": "run_a", "outcome": "refused", "reason": "inactive_run_or_session"},
        ]
        update = self.start().correct("yes", utterance_id="two")
        self.assertEqual(update.poll().status, "refused")
        self.assertIsNone(update.poll().text)
        self.assertEqual(self.client.request.call_args.args, ("POST", "/api/v1/runs/run_a/inputs"))

    def test_queued_hides_old_reply_and_verifies_child_lineage(self):
        queued = {"run_id": "run_a", "outcome": "queued", "input_id": "input",
                  "reason": "pending_approval"}
        child = target()
        child["attrs"].update(parent_run_id="different", steer_input_id="input")
        self.client.request.side_effect = [
            target(), receipt(), receipt(), target(), queued, receipt(),
            receipt("completed", output="old"), {**queued, "next_run_id": "run_b"},
            receipt("completed", id="run_b", output="unrelated", context=child),
        ]
        update = self.start().correct("selected only", utterance_id="two")
        self.assertEqual(update.poll().reason, "pending_approval")
        with self.assertRaises(CueMeshError):
            update.poll()
        calls = self.client.request.call_args_list
        self.assertEqual(calls[4], calls[7])

    def test_failed_unconfirmed_and_empty_results_are_silent(self):
        for run in [receipt("cancelled"), receipt("failed"), receipt("completed", output=None),
                    receipt("completed", output="uncertain", needs_reconciliation=True)]:
            self.client.request.side_effect = [target(), receipt(), run]
            self.assertIsNone(self.start().poll().text)

    def test_invalid_receipt_cannot_cross_sessions_or_change_access(self):
        for run in [receipt(id="wrong"), receipt(session_id="other"), receipt(context=target("other")),
                    receipt(options={"permission_mode": "auto"})]:
            self.client.request.side_effect = [target(), receipt(), run]
            with self.assertRaises(CueMeshError):
                self.start().poll()
