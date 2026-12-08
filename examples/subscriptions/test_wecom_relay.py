"""All network I/O is injected. These strings are fixtures, not credentials."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

from wecom_relay import Stopped, http_json, run_once


class RelayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "relay.sqlite"
        self.origin = "https://cuemesh.invalid"
        self.token = "cm_sub_" + "a" * 32
        self.key = "synthetic-robot-key"
        self.item = {"seq": 7, "kind": "release", "title": "Private", "body": "Never sent", "url": "https://evil.invalid"}
        self.rev, self.ack, self.put_count = 1, 0, 0
        self.calls, self.posts = [], []
        self.receipt = {"errcode": 0}
        self.lose_ack = False
        self.during_post = None

    def wire(self, method, url, token=None, payload=None):
        self.calls.append((method, url))
        if url.startswith("https://qyapi.weixin.qq.com/"):
            self.assertEqual((method, url, token), ("POST", "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=" + self.key, None))
            self.posts.append(payload)
            if self.during_post:
                self.during_post()
            if isinstance(self.receipt, BaseException):
                raise self.receipt
            return self.receipt
        self.assertEqual(token, self.token)
        base = self.origin + "/api/v1/subscriptions/releases/consumers/studio/"
        if (method, url) == ("GET", base + "events?revision=1&limit=1"):
            items = [self.item] if self.item["seq"] > self.ack else []
            return {"revision": self.rev, "items": items}
        if (method, url) == ("PUT", base + "checkpoint"):
            self.assertEqual(payload, {"revision": 1, "seq": self.item["seq"]})
            self.ack = payload["seq"]
            self.put_count += 1
            if self.lose_ack:
                raise Stopped("lost ACK response")
        else:
            self.assertEqual((method, url), ("GET", base + "checkpoint?revision=1"))
        return {"revision": self.rev, "seq": self.ack}

    def relay(self, mode="preview", seq=None, **kwargs):
        args = dict(origin=self.origin, subscription="releases", revision=1, consumer="studio", token=self.token,
                    mode=mode, seq=seq, key=self.key, journal=self.path, request=self.wire)
        return run_once(**(args | kwargs))

    def test_preview_only_reads_one_event(self):
        self.assertEqual(self.relay(key=None), "Preview only: CueMesh: Release (feed #7, revision 1)")
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.ack, 0)
        self.assertFalse(self.path.exists())

    def test_sends_only_selected_sequence_and_acks_once(self):
        self.relay("init")
        with self.assertRaisesRegex(Stopped, "first pending"):
            self.relay("send", 99)
        self.assertEqual(self.posts, [])
        self.item.update(title="Release 准备完成", kind="run.completed")
        self.relay("send", 7, include_title=True)
        self.relay("send", 7)
        self.assertEqual((self.ack, self.put_count), (7, 1))
        self.assertEqual(self.posts, [{"msgtype": "text", "text": {"content": "CueMesh: Run completed (feed #7, revision 1)\nRelease 准备完成"}}])
        self.assertEqual(self.relay(), "No pending match.")

    def test_uncertain_side_effect_requires_evidence_not_retry(self):
        self.relay("init")
        self.receipt = TimeoutError("simulated lost receipt")
        with self.assertRaisesRegex(Stopped, "unconfirmed"):
            self.relay("send", 7)
        with self.assertRaisesRegex(Stopped, "not resending"):
            self.relay("send", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 0))
        self.relay("confirm-delivered", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 7))

    def test_crash_during_send_leaves_intent(self):
        self.relay("init")
        self.receipt = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.relay("send", 7)
        with self.assertRaisesRegex(Stopped, "not resending"):
            self.relay("send", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 0))

    def test_nonpositive_receipts_never_ack(self):
        self.relay("init")
        for bad in ({"errcode": False}, {"errcode": "0"}, {"errcode": 0.0}, {}, {"errcode": 93000}):
            with self.subTest(receipt=bad):
                self.receipt = bad
                with self.assertRaisesRegex(Stopped, "unconfirmed"):
                    self.relay("send", 7)
                before = len(self.posts)
                self.relay("confirm-absent", 7)
                self.assertEqual((len(self.posts), self.ack), (before, 0))
        self.receipt = {"errcode": 0}
        self.relay("send", 7)
        self.assertEqual(self.ack, 7)

    def test_lost_ack_response_does_not_resend(self):
        self.relay("init")
        self.lose_ack = True
        with self.assertRaisesRegex(Stopped, "lost ACK"):
            self.relay("send", 7)
        self.relay("send", 7)
        self.assertEqual((len(self.posts), self.ack, self.put_count), (1, 7, 1))

    def test_failed_ack_can_be_completed_without_another_post(self):
        self.relay("init")

        def interrupt_ack(method, *args, **kwargs):
            if method == "PUT":
                raise Stopped("unavailable before ACK")
            return self.wire(method, *args, **kwargs)

        with self.assertRaisesRegex(Stopped, "unavailable"):
            self.relay("send", 7, request=interrupt_ack)
        self.assertEqual((len(self.posts), self.ack), (1, 0))
        self.relay("send", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 7))

    def test_reconciled_send_never_skips_an_earlier_pending_match(self):
        self.relay("init")
        self.receipt = TimeoutError()
        with self.assertRaisesRegex(Stopped, "unconfirmed"):
            self.relay("send", 7)
        self.item["seq"] = 3  # an older server restore is not the original position
        with self.assertRaisesRegex(Stopped, "checkpoint gap"):
            self.relay("confirm-delivered", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 0))

    def test_new_journal_not_implicitly_created_or_redirected(self):
        with self.assertRaises(sqlite3.Error):
            self.relay("send", 7)
        self.assertFalse(self.path.exists())
        self.relay("init")
        with self.assertRaises(FileExistsError):
            self.relay("init")
        for field in ({"key": "different-secret-key"}, {"consumer": "other"}, {"revision": 2}, {"origin": "https://other.invalid"}):
            with self.assertRaisesRegex(Stopped, "binding"):
                self.relay("send", 7, **field)
        self.assertFalse(self.calls)

    def test_concurrent_process_cannot_send_or_clear_intent(self):
        self.relay("init")

        def another_connection():
            for mode in ("confirm-absent", "confirm-delivered", "send"):
                with self.assertRaises(sqlite3.OperationalError):
                    self.relay(mode, 7)
        self.during_post = another_connection
        self.relay("send", 7)
        self.assertEqual((len(self.posts), self.ack), (1, 7))

    def test_revision_mismatch_stops_before_webhook(self):
        self.relay("init")
        self.rev = 2
        with self.assertRaisesRegex(Stopped, "revision"):
            self.relay("send", 7)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.ack, 0)

    def test_untrusted_content_is_not_serialized(self):
        for title in ("docs.example", "@all", "<@everyone>", "OK\nforged", "https://bad", "a\u202eb", "字" * 54):
            self.item.update(title=title, kind="@all")
            self.assertEqual(self.relay(include_title=True), "Preview only: CueMesh: Feed update (feed #7, revision 1)")

    def test_untrusted_origin_or_secrets_never_make_a_request(self):
        for origin in ("http://localhost", "http://10.0.0.1", "https://evil.invalid@trusted.invalid", "https://host/path",
                       "https://host/?access_token=x", "https://host#fragment", "https://host\\other", "http://127.1"):
            with self.subTest(origin=origin), self.assertRaises(Stopped):
                self.relay(origin=origin)
        for field in ({"token": "owner-token"}, {"consumer": ".."}, {"subscription": "abc/xyz"}, {"revision": True},
                      {"mode": "init", "key": "https://somewhere.invalid/?key=secret"}):
            with self.assertRaises(Stopped):
                self.relay(**field)
        self.assertFalse(self.calls)
        for origin in ("http://127.0.0.1:7474", "http://[::1]:7474"):
            self.origin = origin
            self.assertIn("Preview only", self.relay())

    def test_transport_never_follows_redirect_or_prints_location(self):
        with patch("wecom_relay.http.client.HTTPSConnection") as connect:
            conn = connect.return_value
            conn.getresponse.return_value = Mock(status=302)
            with self.assertRaisesRegex(Stopped, "^request returned HTTP 302$"):
                http_json("GET", "https://host.invalid/events", self.token)
            connect.assert_called_once()
            conn.request.assert_called_once()
            conn.getresponse.return_value.read.assert_not_called()
