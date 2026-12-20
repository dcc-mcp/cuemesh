"""Personal WeChat text channel for CueMesh. Pair locally, then run one bridge per bot."""

from __future__ import annotations

import argparse
import getpass
import hashlib
import os
import re
import sqlite3
import sys
import time
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from ._ilink import Account, ILink, ILinkError, authorize
from .client import CueMeshClient, CueMeshError


class BridgeError(RuntimeError):
    pass


def state_path(channel: str) -> Path:
    return Path(os.environ.get("CUEMESH_HOME") or Path.home() / ".cuemesh") / "data" / "wechat" / f"{channel}.sqlite3"


@contextmanager
def open_state(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
    # A separate SQLite write lock leaves the queue free to commit while
    # preventing two bridge processes from consuming the same account cursor.
    with closing(sqlite3.connect(path.with_suffix(".lock"), timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError:
            raise BridgeError("The WeChat bridge is already using this state directory or the lock is unavailable") from None
        with closing(sqlite3.connect(path)) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE IF NOT EXISTS account (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    bot_id TEXT NOT NULL, owner_id TEXT NOT NULL,
                    base_url TEXT NOT NULL, token TEXT NOT NULL, cursor TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS bridge_target (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    fingerprint TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS messages (
                    event_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL,
                    sender TEXT NOT NULL, context_token TEXT, content TEXT NOT NULL,
                    run_id TEXT, state TEXT NOT NULL DEFAULT 'pending'
                );
            """)
            yield db


def save_account(db: sqlite3.Connection, account: Account) -> None:
    with db:
        previous = db.execute("SELECT bot_id, owner_id FROM account").fetchone()
        if previous and (previous["bot_id"], previous["owner_id"]) != (account.bot_id, account.owner_id):
            raise BridgeError("This channel state belongs to another bot. Pair under a new channel ID.")
        db.execute("""
            INSERT INTO account VALUES (1, ?, ?, ?, ?, '')
            ON CONFLICT(singleton) DO UPDATE SET base_url=excluded.base_url, token=excluded.token
        """, (account.bot_id, account.owner_id, account.base_url, account.token))


def scoped_id(*fields: str) -> str:
    return hashlib.sha256("\0".join(fields).encode()).hexdigest()


def bind_target(db: sqlite3.Connection, client: CueMeshClient, channel: str) -> None:
    """A restarted bridge may rotate credentials, but must not move its queue."""
    identity = client.request("GET", "/api/v1/accounts/me")
    account_id = identity.get("account_id") if isinstance(identity, dict) else None
    if not isinstance(account_id, str) or not account_id.strip():
        raise BridgeError("Cannot verify the CueMesh account for this bridge")
    fingerprint = scoped_id(client.base_url, channel, account_id)
    with db:
        previous = db.execute("SELECT fingerprint FROM bridge_target").fetchone()
        if previous:
            if previous["fingerprint"] != fingerprint:
                raise BridgeError("This bridge belongs to another CueMesh service, channel or account")
            return
        # Before account-scoped ingress, the server always used the default account.
        if account_id != "default" and db.execute(
            "SELECT 1 FROM messages WHERE state = 'pending' LIMIT 1"
        ).fetchone():
            raise BridgeError("An unbound legacy queue can only resume under the default CueMesh account")
        db.execute("INSERT INTO bridge_target VALUES (1, ?)", (fingerprint,))


def accept_updates(db: sqlite3.Connection, account: Account, page: dict) -> None:
    # An intentionally private bridge. Group and non-owner messages have no
    # authority to start an agent on this machine.
    incoming = page.get("msgs") or []
    cursor = page.get("get_updates_buf")
    with db:
        for message in incoming:
            if (
                message.get("message_type") != 1
                or message.get("group_id")
                or message.get("from_user_id") != account.owner_id
            ):
                continue
            message_id = message.get("message_id") or message.get("client_id") or message.get("seq")
            if not message_id:
                continue
            text_parts = []
            for item in message.get("item_list") or []:
                if item.get("type") == 1:
                    value = (item.get("text_item") or {}).get("text")
                    if isinstance(value, str) and value.strip():
                        text_parts.append(value)
            content = "\n".join(text_parts)
            if not content or len(content.encode()) > 256 * 1024:
                continue
            db.execute("""
                INSERT OR IGNORE INTO messages (event_id, conversation_id, sender, context_token, content)
                VALUES (?, ?, ?, ?, ?)
            """, (
                scoped_id(account.bot_id, str(message_id)),
                scoped_id(account.bot_id, account.owner_id),
                account.owner_id,
                message.get("context_token"),
                content,
            ))
        if isinstance(cursor, str) and cursor:
            db.execute("UPDATE account SET cursor = ?", (cursor,))


def deliver(db: sqlite3.Connection, ilink: ILink, client: CueMeshClient, channel: str, message: sqlite3.Row) -> None:
    event_id = message["event_id"]
    run_id = message["run_id"]
    if not run_id:
        run = client.submit_channel_event(channel, message["conversation_id"], event_id, message["content"])
        run_id = run["id"]
        with db:
            db.execute("UPDATE messages SET run_id = ? WHERE event_id = ?", (run_id, event_id))
    run = client.wait_for_run(run_id, timeout=180)
    if run["status"] == "completed":
        if not isinstance(run.get("output"), str) or not run["output"].strip():
            raise BridgeError("The completed CueMesh run has no text result")
        text = run["output"]
    else:
        text = "CueMesh did not complete this request. Check the run in CueMesh."
    payload = {
        "from_user_id": "",
        "to_user_id": message["sender"],
        "client_id": f"cuemesh-{event_id}",
        "message_type": 2,
        "message_state": 2,
        "item_list": [{"type": 1, "text_item": {"text": text}}],
    }
    if message["context_token"]:
        payload["context_token"] = message["context_token"]
    response = ilink.post("sendmessage", {"msg": payload})
    state = "accepted" if response.get("message_id") else "unconfirmed"
    with db:
        db.execute("""
            UPDATE messages SET state = ?, content = '', context_token = NULL, sender = ''
            WHERE event_id = ?
        """, (state, event_id))
    print(f"WeChat reply {state} by iLink (run {run_id})", flush=True)


def connect(db: sqlite3.Connection, client: CueMeshClient, channel: str) -> None:
    row = db.execute("SELECT * FROM account").fetchone()
    if row is None:
        raise BridgeError("Pair the WeChat account before starting the bridge")
    routes = client.channels()["channels"]
    if not any(
        route["id"] == channel and route["type"] == "bridge" and route["status"]["configured"]
        for route in routes
    ):
        raise BridgeError("CueMesh has no configured bridge channel with this ID")

    bind_target(db, client, channel)
    account = Account(row["bot_id"], row["owner_id"], row["base_url"], row["token"])
    ilink = ILink(account.base_url, token=account.token)
    backoff = 1
    ready = False
    while True:
        try:
            if not ready:
                ilink.post("msg/notifystart", {})
                ready = True
                print("WeChat bridge connected to iLink and CueMesh", flush=True)
            pending = db.execute("SELECT * FROM messages WHERE state = 'pending' ORDER BY rowid LIMIT 1").fetchone()
            if pending:
                deliver(db, ilink, client, channel, pending)
            else:
                cursor = db.execute("SELECT cursor FROM account").fetchone()["cursor"]
                page = ilink.post("getupdates", {"get_updates_buf": cursor}, timeout=45)
                accept_updates(db, account, page)
            backoff = 1
        except ILinkError as error:
            if error.expired:
                raise BridgeError("WeChat authorization expired. Pair this channel again.") from None
            print(str(error), file=sys.stderr, flush=True)
            time.sleep(backoff)
            backoff = min(30, backoff * 2)
        except (CueMeshError, TimeoutError) as error:
            if isinstance(error, CueMeshError) and error.status in {400, 401, 403, 404, 409, 422}:
                raise BridgeError(f"CueMesh rejected the bridge request (HTTP {error.status})") from None
            print("Temporary CueMesh error. The queued message will be retried.", file=sys.stderr, flush=True)
            time.sleep(backoff)
            backoff = min(30, backoff * 2)


def show_qr(content: str, path: Path | None) -> None:
    import qrcode

    qr = qrcode.QRCode(box_size=8)
    qr.add_data(content)
    if path is None:
        print("Scan this code with personal WeChat and confirm the connection:", flush=True)
        qr.print_ascii(tty=False, invert=True)
        sys.stdout.flush()
    else:
        # Exclusive creation keeps the pairing code local and avoids overwriting
        # another file supplied by the operator.
        with path.open("xb") as image:
            qr.make_image().save(image, format="PNG")
        print("Pairing QR image ready. Scan it with personal WeChat and confirm.", flush=True)


def read_pin() -> str:
    if not sys.stdin.isatty():
        raise BridgeError("WeChat requires a pairing code. Restart pairing in an interactive terminal.")
    return getpass.getpass("Enter the pairing code displayed in WeChat: ")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channel", default="wechat")
    commands = parser.add_subparsers(dest="command", required=True)
    pair = commands.add_parser("pair", help="Authorize an owner account by scanning the WeChat QR code")
    pair.add_argument("--qr-file", type=Path, help="Save the QR code to a new local PNG")
    run = commands.add_parser("run", help="Connect the paired bot to the configured CueMesh bridge channel")
    run.add_argument("--url", default=os.environ.get("CUEMESH_URL", "http://127.0.0.1:7474"))
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", args.channel):
        parser.error("channel must consist of lowercase letters, digits, underscores or hyphens")

    qr_file = None
    try:
        with open_state(state_path(args.channel)) as db:
            if args.command == "pair":
                def display(content: str) -> None:
                    nonlocal qr_file
                    show_qr(content, args.qr_file)
                    qr_file = args.qr_file

                account = authorize(display, read_pin)
                save_account(db, account)
                print("WeChat pairing complete.", flush=True)
            else:
                endpoint = urlsplit(args.url)
                if not endpoint.hostname or not (
                    endpoint.scheme == "https"
                    or (endpoint.scheme == "http" and endpoint.hostname in {"127.0.0.1", "::1", "localhost"})
                ):
                    raise BridgeError("CueMesh URL must use HTTPS or a loopback HTTP address")
                client = CueMeshClient(args.url, token=os.environ.get("CUEMESH_TOKEN"))
                connect(db, client, args.channel)
    except KeyboardInterrupt:
        return 130
    except (ILinkError, BridgeError) as error:
        print(str(error), file=sys.stderr, flush=True)
        return 1
    except CueMeshError as error:
        print(f"Cannot initialize CueMesh bridge (HTTP {error.status or 'unavailable'})", file=sys.stderr, flush=True)
        return 1
    except ImportError:
        print("Install cuemesh-client[wechat] to render pairing QR codes.", file=sys.stderr, flush=True)
        return 1
    except (OSError, sqlite3.Error, ValueError):
        print("Could not access WeChat bridge state or pairing file.", file=sys.stderr, flush=True)
        return 1
    finally:
        if qr_file is not None:
            qr_file.unlink(missing_ok=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
