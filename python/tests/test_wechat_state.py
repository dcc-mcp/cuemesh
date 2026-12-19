import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from cuemesh._ilink import Account, ILink, ILinkError, trusted_base
from cuemesh.client import CueMeshClient, CueMeshError
from cuemesh.wechat import BridgeError, accept_updates, connect, deliver, open_state, save_account


def bridge_client(account_id="default", *, channel="wechat", url="http://127.0.0.1:7474/"):
    client = Mock(spec=CueMeshClient)
    client.base_url = url
    client.request.return_value = {"account_id": account_id}
    client.channels.return_value = {"channels": [
        {"id": channel, "type": "bridge", "status": {"configured": True}}
    ]}
    return client


class WeChatStateTests(unittest.TestCase):
    def test_checkpoint_and_message_are_persisted_and_replay_is_idempotent(self):
        account = Account("owner-bot", "owner-user", "https://ilinkai.weixin.qq.com", "local-test")
        message = {
            "message_id": "18446744073709551615",
            "message_type": 1,
            "from_user_id": account.owner_id,
            "context_token": "local-test",
            "item_list": [{"type": 1, "text_item": {"text": "Ticket 842"}}],
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "channel.sqlite3"
            with open_state(path) as db:
                save_account(db, account)
                accept_updates(db, account, {
                    "get_updates_buf": "checkpoint",
                    "msgs": [
                        message,
                        {**message, "message_id": "2", "from_user_id": "another-user"},
                        {**message, "message_id": "3", "group_id": "group"},
                        {**message, "message_id": "4", "message_type": 2},
                    ],
                })
            with open_state(path) as db:
                accept_updates(db, account, {"msgs": [message]})
                self.assertEqual(db.execute("SELECT cursor FROM account").fetchone()[0], "checkpoint")
                self.assertEqual([row[0] for row in db.execute("SELECT content FROM messages")], ["Ticket 842"])
                with self.assertRaises(BridgeError):
                    save_account(db, Account("another-bot", account.owner_id, account.base_url, "new-token"))
                with self.assertRaises(BridgeError):
                    save_account(db, Account(account.bot_id, "another-owner", account.base_url, "new-token"))
                save_account(db, Account(account.bot_id, account.owner_id, account.base_url, "renewed"))
                self.assertEqual(db.execute("SELECT cursor FROM account").fetchone()[0], "checkpoint")

    @patch("cuemesh.wechat.ILink", autospec=True)
    def test_expired_authorization_stops_before_dispatching_pending_work(self, transport):
        account = Account("bot", "owner", "https://ilinkai.weixin.qq.com", "fixture")
        client = bridge_client()
        transport.return_value.post.side_effect = ILinkError("expired", expired=True)
        with tempfile.TemporaryDirectory() as directory, open_state(Path(directory) / "channel.sqlite3") as db:
            save_account(db, account)
            accept_updates(db, account, {"msgs": [{
                "message_id": "queued",
                "message_type": 1,
                "from_user_id": account.owner_id,
                "item_list": [{"type": 1, "text_item": {"text": "pending prompt"}}],
            }]})
            with self.assertRaisesRegex(BridgeError, "legacy queue"):
                connect(db, bridge_client("guest"), "wechat")
            transport.assert_not_called()
            with self.assertRaisesRegex(BridgeError, "authorization expired"):
                connect(db, client, "wechat")
            pending, = db.execute("SELECT state, run_id FROM messages").fetchall()
            self.assertEqual(tuple(pending), ("pending", None))
        transport.return_value.post.assert_called_once_with("msg/notifystart", {})
        client.submit_channel_event.assert_not_called()
        client.wait_for_run.assert_not_called()

    @patch("cuemesh.wechat.ILink", autospec=True)
    def test_unverified_identity_cannot_bind_or_poll(self, transport):
        with tempfile.TemporaryDirectory() as directory, open_state(Path(directory) / "channel.sqlite3") as db:
            save_account(db, Account("bot", "owner", "https://ilinkai.weixin.qq.com", "fixture"))
            client = bridge_client()
            for identity in (None, {}, {"account_id": " "}, {"account_id": 1}):
                client.request.return_value = identity
                with self.assertRaisesRegex(BridgeError, "verify"):
                    connect(db, client, "wechat")
            client.request.side_effect = CueMeshError("revoked", status=401)
            with self.assertRaises(CueMeshError) as revoked:
                connect(db, client, "wechat")
            self.assertEqual(revoked.exception.status, 401)
            self.assertIsNone(db.execute("SELECT 1 FROM bridge_target").fetchone())
            transport.assert_not_called()

    @patch("builtins.print")
    @patch("cuemesh.wechat.ILink", autospec=True)
    def test_pending_prompt_cannot_move_to_another_target_after_restart(self, transport, _print):
        page = {"get_updates_buf": "checkpoint", "msgs": [{
            "message_id": "queued", "message_type": 1, "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "pending prompt"}}],
        }]}
        transport.return_value.post.side_effect = [{}, page]
        original = bridge_client("studio")
        original.token = "initial"
        original.submit_channel_event.side_effect = CueMeshError("revoked", status=401)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "channel.sqlite3"
            with open_state(path) as db:
                save_account(db, Account("bot", "owner", "https://ilinkai.weixin.qq.com", "fixture"))
                with self.assertRaisesRegex(BridgeError, "HTTP 401"):
                    connect(db, original, "wechat")
                original.request.assert_called_once_with("GET", "/api/v1/accounts/me")
                original.submit_channel_event.assert_called_once()

            transport.reset_mock()
            with open_state(path) as db:
                for client, channel in (
                    (bridge_client("default"), "wechat"),
                    (bridge_client("studio", channel="another"), "another"),
                    (bridge_client("studio", url="http://127.0.0.1:7475/"), "wechat"),
                ):
                    with self.assertRaisesRegex(BridgeError, "another CueMesh"):
                        connect(db, client, channel)
                    client.submit_channel_event.assert_not_called()
                    client.wait_for_run.assert_not_called()
                transport.assert_not_called()
                pending, = db.execute("SELECT state, run_id FROM messages").fetchall()
                self.assertEqual(tuple(pending), ("pending", None))

                renewed = bridge_client("studio")
                renewed.token = "renewed"
                renewed.submit_channel_event.return_value = {"id": "run"}
                renewed.wait_for_run.return_value = {"status": "completed", "output": "reply"}
                transport.return_value.post.side_effect = [{}, {"message_id": "sent"}, ILinkError("stop", expired=True)]
                with self.assertRaisesRegex(BridgeError, "authorization expired"):
                    connect(db, renewed, "wechat")
                renewed.submit_channel_event.assert_called_once_with(*original.submit_channel_event.call_args.args)
                self.assertEqual(db.execute("SELECT state FROM messages").fetchone()[0], "accepted")
                transport.return_value.post.assert_called_with("getupdates", {"get_updates_buf": "checkpoint"}, timeout=45)

    def test_retry_after_restart_keeps_the_original_run_recipient_and_context(self):
        account = Account("bot", "owner", "https://ilinkai.weixin.qq.com", "fixture")
        message = {
            "message_id": "first",
            "message_type": 1,
            "from_user_id": account.owner_id,
            "context_token": "first-context",
            "item_list": [{"type": 1, "text_item": {"text": "first prompt"}}],
        }
        client = Mock(spec=CueMeshClient)
        client.submit_channel_event.return_value = {"id": "first-run"}
        client.wait_for_run.return_value = {"status": "completed", "output": "first reply"}
        ilink = Mock(spec=ILink)
        ilink.post.side_effect = [ILinkError("interrupted", retryable=True), {"message_id": "sent"}]
        pending = "SELECT * FROM messages WHERE state = 'pending' ORDER BY rowid"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "channel.sqlite3"
            with open_state(path) as db:
                save_account(db, account)
                accept_updates(db, account, {"msgs": [message]})
                first = db.execute(pending).fetchone()
                with self.assertRaises(ILinkError):
                    deliver(db, ilink, client, "wechat", first)

            with open_state(path) as db:
                accept_updates(db, account, {"msgs": [
                    {**message, "context_token": "replayed"},
                    {**message, "message_id": "second", "context_token": "second-context"},
                ]})
                retry, second = db.execute(pending).fetchall()
                self.assertEqual(retry["run_id"], "first-run")
                self.assertIsNone(second["run_id"])
                with patch("builtins.print"):
                    deliver(db, ilink, client, "wechat", retry)
                remaining, = db.execute(pending).fetchall()
                self.assertEqual(remaining["context_token"], "second-context")

        client.submit_channel_event.assert_called_once_with(
            "wechat", first["conversation_id"], first["event_id"], "first prompt"
        )
        self.assertEqual([call.args[0] for call in client.wait_for_run.call_args_list], ["first-run"] * 2)
        self.assertEqual(ilink.post.call_args_list[0], ilink.post.call_args_list[1])
        endpoint, payload = ilink.post.call_args.args
        self.assertEqual(endpoint, "sendmessage")
        self.assertEqual(payload["msg"]["to_user_id"], account.owner_id)
        self.assertEqual(payload["msg"]["context_token"], "first-context")
        self.assertEqual(payload["msg"]["client_id"], "cuemesh-" + first["event_id"])
        self.assertEqual(payload["msg"]["item_list"][0]["text_item"]["text"], "first reply")

    def test_untrusted_endpoint_cannot_receive_token(self):
        self.assertEqual(trusted_base("https://ilinkai.weixin.qq.com/"), "https://ilinkai.weixin.qq.com")
        for endpoint in (
            "http://ilinkai.weixin.qq.com",
            "https://ilinkai.weixin.qq.com.example.org",
            "https://example.org@ilinkai.weixin.qq.com",
            "https://ilinkai.weixin.qq.com:8200",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ILinkError):
                trusted_base(endpoint)
