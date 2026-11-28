import tempfile
import unittest
from pathlib import Path

from cuemesh._ilink import Account, ILinkError, trusted_base
from cuemesh.wechat import BridgeError, accept_updates, open_state, save_account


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
