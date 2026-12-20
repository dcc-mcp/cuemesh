"""Offline delivery checks for an existing run. No pairing, submission or sockets."""

import io
import json
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from cuemesh._ilink import ILink, ILinkError
from cuemesh.wechat import BridgeError, connect, deliver, open_state


def response(body):
    return io.BytesIO(json.dumps(body).encode())


class WeChatDeliveryTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        self.db = stack.enter_context(open_state(Path(directory) / "synthetic.sqlite3"))
        self.db.executescript("""
            INSERT INTO account(singleton, bot_id, owner_id, base_url, token, cursor)
            VALUES (1, 'bot', 'owner', 'https://fixture.weixin.qq.com', 'fixture', '');
            INSERT INTO messages(event_id, conversation_id, sender, context_token, content, run_id)
            VALUES ('event', 'room', 'owner', 'context', '', 'existing');
        """)
        self.client = Mock(spec_set=["channels", "wait_for_run", "request", "base_url"])
        self.client.base_url = "https://fixture.invalid/"
        self.client.channels.return_value = {"channels": [
            {"id": "wechat", "type": "bridge", "status": {"configured": True}}
        ]}
        self.client.request.return_value = {"account_id": "default"}
        self.client.wait_for_run.return_value = {"id": "existing", "status": "completed", "output": "result"}
        self.opener = Mock(spec_set=["open"])
        stack.enter_context(patch("cuemesh._ilink.build_opener", return_value=self.opener))
        stack.enter_context(patch("builtins.print"))
        stack.enter_context(patch("cuemesh.wechat.time.sleep"))

    def message(self):
        return self.db.execute("SELECT * FROM messages").fetchone()

    def check_receipt(self, receipt, expected):
        self.opener.open.return_value = response(receipt)
        delivery = ILink("https://fixture.weixin.qq.com", token="fixture")
        deliver(self.db, delivery, self.client, "wechat", self.message())
        self.assertEqual(self.message()["state"], expected)
        self.assertEqual(self.opener.open.call_count, 1)
        self.client.wait_for_run.assert_called_once_with("existing", timeout=180)

    def test_wrong_client_receipt_does_not_acknowledge_this_turn(self):
        self.check_receipt({"message_id": "old", "client_id": "another-event"}, "unconfirmed")

    def test_wrong_recipient_receipt_does_not_acknowledge_this_turn(self):
        self.check_receipt({"message_id": "old", "to_user_id": "another-owner"}, "unconfirmed")

    def test_invalid_message_id_does_not_acknowledge_this_turn(self):
        for invalid in [True, -1, "  ", {"id": "old"}, ["old"], 3.5]:
            with self.subTest(kind=type(invalid).__name__):
                self.db.execute("UPDATE messages SET state='pending', sender='owner'")
                self.opener.reset_mock()
                self.client.reset_mock()
                self.check_receipt({"message_id": invalid}, "unconfirmed")

    def test_matching_receipt(self):
        self.check_receipt({"message_id": 42, "client_id": "cuemesh-event", "to_user_id": "owner"}, "accepted")

    def test_message_id_without_optional_echoes_remains_valid(self):
        self.check_receipt({"message_id": "receipt"}, "accepted")

    def test_missing_message_id_is_not_retried(self):
        self.check_receipt({"ret": 0}, "unconfirmed")

    def check_revocation(self, status):
        # A second attempt would get a positive response. Revocation must stop before it.
        self.opener.open.side_effect = [
            response({}), HTTPError("https://fixture.invalid", status, "denied", {}, io.BytesIO()),
            response({"message_id": "late"}), response({"ret": -14}),
        ]
        with self.assertRaisesRegex(BridgeError, "authorization expired"):
            connect(self.db, self.client, "wechat")
        attempts = sum(call.args[0].full_url.endswith("/sendmessage") for call in self.opener.open.call_args_list)
        self.assertEqual(attempts, 1, "a rejected reply must not be replayed")
        self.assertEqual(self.message()["state"], "pending")
        self.assertEqual(self.message()["run_id"], "existing")
        self.assertEqual(self.message()["context_token"], "context")
        self.client.wait_for_run.assert_called_once_with("existing", timeout=180)

    def test_unauthorized_does_not_resend_pending_reply(self):
        self.check_revocation(401)

    def test_forbidden_does_not_resend_pending_reply(self):
        self.check_revocation(403)

    def test_rejected_start_leaves_existing_reply_untouched(self):
        self.opener.open.side_effect = [
            HTTPError("https://fixture.invalid", 403, "denied", {}, io.BytesIO()),
            response({"ret": -14}),
        ]
        with self.assertRaises(BridgeError):
            connect(self.db, self.client, "wechat")
        self.assertEqual(self.opener.open.call_count, 1)
        self.client.wait_for_run.assert_not_called()
        self.assertEqual(self.message()["state"], "pending")
        self.assertEqual(self.message()["run_id"], "existing")

    def test_transient_http_failure_is_not_authorization_expiry(self):
        self.opener.open.side_effect = HTTPError("https://fixture.invalid", 503, "busy", {}, io.BytesIO())
        with self.assertRaises(ILinkError) as raised:
            ILink("https://fixture.weixin.qq.com", token="fixture").post("getupdates", {})
        self.assertFalse(raised.exception.expired)

    def test_rejected_poll_stops_the_authorized_transport(self):
        self.opener.open.side_effect = HTTPError("https://fixture.invalid", 401, "denied", {}, io.BytesIO())
        with self.assertRaises(ILinkError) as raised:
            ILink("https://fixture.weixin.qq.com", token="fixture").post("getupdates", {})
        self.assertTrue(raised.exception.expired)
