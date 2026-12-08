"""Operator-run, single-event subscription relay. No dependencies beyond Python 3.10+."""
import argparse
from contextlib import closing
import hashlib
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from urllib.parse import urlsplit
import uuid


class Stopped(Exception):
    """Operator-readable error without credentials, URLs, or untrusted response text."""


def check(ok, reason):
    if not ok:
        raise Stopped(reason)


def number(value, minimum=1):
    return type(value) is int and minimum <= value < 2**63


def api_origin(value):
    check(re.fullmatch(r"https?://[A-Za-z0-9.\[\]:-]+/?", value), "expected an HTTPS origin or literal HTTP loopback IP")
    try:
        parts = urlsplit(value)
        host = parts.hostname
        port = parts.port
        check(host and port != 0, "invalid origin")
        if parts.scheme != "https":
            check(ipaddress.ip_address(host).is_loopback, "HTTP requires a literal loopback IP")
    except ValueError:
        raise Stopped("invalid origin or non-loopback HTTP host") from None
    return value.rstrip("/")


def http_json(method, url, token=None, payload=None):
    """One direct TLS-verified request (or HTTP loopback). No redirects, proxies or retries."""
    parts = urlsplit(url)
    connection = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json; charset=utf-8"
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    try:
        with closing(connection(parts.hostname, parts.port, timeout=8)) as conn:
            conn.request(method, parts.path + ("?" + parts.query if parts.query else ""), body, headers)
            response = conn.getresponse()
            check(response.status == 200, f"request returned HTTP {response.status}")
            raw = response.read(32769)
        check(len(raw) <= 32768, "response exceeded limit")
        data = json.loads(raw.decode("utf-8"))
        check(isinstance(data, dict), "invalid response object")
        return data
    except (OSError, http.client.HTTPException, ValueError, RecursionError):
        raise Stopped("request or response failed; no automatic retry") from None


LABELS = {"issue.summary": "Issue update", "release": "Release", "run.failed": "Run failed",
          "run.completed": "Run completed", "run.cancelled": "Run cancelled"}


def notification(item, revision, include_title):
    kind = item.get("kind")
    label = LABELS.get(kind, "Feed update") if isinstance(kind, str) else "Feed update"
    text = f"CueMesh: {label} (feed #{item['seq']}, revision {revision})"
    title = item.get("title")
    # Fail closed: no URLs, punctuation markup, @mentions, controls or bidi escapes.
    if include_title and isinstance(title, str) and re.fullmatch(r"[A-Za-z0-9 \u3400-\u4dbf\u4e00-\u9fff-]+", title):
        if title.strip() and len(title.encode("utf-8")) <= 160:
            text += "\n" + title.strip()
    return text


def run_once(origin, subscription, revision, consumer, token, *, mode="preview", seq=None,
             include_title=False, key=None, journal=None, request=http_json):
    origin = api_origin(origin)
    for segment in (subscription, consumer):
        check(re.fullmatch(r"[A-Za-z0-9._-]{1,64}", segment) and segment not in (".", ".."), "invalid subscription or consumer")
    check(number(revision), "revision must be a positive integer")
    check(re.fullmatch(r"cm_sub_[a-zA-Z0-9_-]{32,128}", token or ""), "supply a scoped token in CUEMESH_SUBSCRIPTION_RELAY_TOKEN, not the owner token")
    base = f"{origin}/api/v1/subscriptions/{subscription}/consumers/{consumer}"

    def first():
        page = request("GET", f"{base}/events?revision={revision}&limit=1", token)
        check(number(page.get("revision")) and page["revision"] == revision, "subscription revision mismatch")
        items = page.get("items")
        check(isinstance(items, list) and len(items) <= 1, "invalid events page")
        if not items:
            return None
        check(isinstance(items[0], dict) and number(items[0].get("seq")), "invalid event sequence")
        return items[0]

    if mode == "preview":
        item = first()
        return ("Preview only: " + notification(item, revision, include_title)) if item else "No pending match."

    check(mode in ("init", "send", "confirm-delivered", "confirm-absent"), "unknown operation")
    check(mode == "init" or number(seq), "name the positive sequence from preview")
    check(isinstance(journal, (Path, str)) and str(journal) not in ("", ":memory:"), "a private, durable --journal path is required")
    check(re.fullmatch(r"[A-Za-z0-9_-]{16,128}", key or ""), "supply only the robot key in WECOM_GROUP_ROBOT_KEY")
    binding = hashlib.sha256(json.dumps([base, revision, key]).encode()).hexdigest()
    path = Path(journal).resolve()
    if mode == "init":
        # A typo on a later send must never silently create a fresh empty journal.
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)) as db:
        db.execute("PRAGMA synchronous=FULL")
        with db:
            db.execute("BEGIN IMMEDIATE")
            if mode == "init":
                db.execute("CREATE TABLE scope(binding TEXT NOT NULL)")
                db.execute("INSERT INTO scope VALUES(?)", (binding,))
                db.execute("CREATE TABLE receipts(seq INTEGER PRIMARY KEY, attempt TEXT NOT NULL, accepted INTEGER NOT NULL)")
                return "Initialized journal. Nothing sent or acknowledged."
            check(db.execute("SELECT binding FROM scope").fetchall() == [(binding,)], "wrong journal binding; stop and reconcile before switching destinations")
            row = db.execute("SELECT accepted FROM receipts WHERE seq=?", (seq,)).fetchone()
            fresh = row is None
            if mode == "confirm-absent":
                check(row == (0,), "no uncertain send for this sequence")
                db.execute("DELETE FROM receipts WHERE seq=?", (seq,))
                return "Cleared the uncertain intent. Nothing sent or acknowledged."
            if mode == "confirm-delivered":
                check(not fresh, "no recorded intent to reconcile")
                db.execute("UPDATE receipts SET accepted=1 WHERE seq=?", (seq,))
            elif fresh:
                item = first()
                check(item and item["seq"] == seq, "sequence is not the first pending match; preview again")
                text = notification(item, revision, include_title)
                attempt = uuid.uuid4().hex
                db.execute("INSERT INTO receipts VALUES(?,?,0)", (seq, attempt))
            else:
                check(row == (1,), "uncertain send: inspect the group before reconciling; not resending")

        if fresh:  # Only the process that just durably claimed this attempt may send.
            with db:
                db.execute("BEGIN IMMEDIATE")  # Fence reconciliation during the external request.
                record = db.execute("SELECT attempt,accepted FROM receipts WHERE seq=?", (seq,)).fetchone()
                check(record == (attempt, 0), "intent changed; not sending")
                try:
                    receipt = request("POST", "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=" + key,
                                      payload={"msgtype": "text", "text": {"content": text}})
                    check(type(receipt.get("errcode")) is int and receipt["errcode"] == 0, "no positive receipt")
                except (Stopped, OSError, http.client.HTTPException):
                    raise Stopped("WeCom acceptance unconfirmed; inspect the group before reconciling; not acknowledged") from None
                db.execute("UPDATE receipts SET accepted=1 WHERE seq=?", (seq,))

        # A lost ACK reply or process restart retries only CueMesh, never the webhook.
        def checkpoint(method, url, payload=None):
            reply = request(method, url, token, payload)
            check(number(reply.get("revision")) and reply["revision"] == revision and number(reply.get("seq"), 0), "invalid checkpoint response")
            return reply["seq"]

        url = base + "/checkpoint"
        if checkpoint("GET", f"{url}?revision={revision}") < seq:
            current = first()
            check(current and current["seq"] == seq, "checkpoint gap or service rollback; not advancing past another event")
            check(checkpoint("PUT", url, {"revision": revision, "seq": seq}) == seq, "checkpoint not confirmed")
        return f"WeCom acceptance recorded; CueMesh checkpoint covers feed #{seq}."


def main():
    parser = argparse.ArgumentParser(description="Preview the next subscription event, or explicitly relay one sequence to WeCom.")
    parser.add_argument("--origin", required=True, help="trusted CueMesh HTTPS origin (HTTP only for loopback IPs)")
    parser.add_argument("--subscription", required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument("--consumer", required=True)
    parser.add_argument("--journal", help="private durable SQLite path (required except in preview)")
    parser.add_argument("--include-title", action="store_true", help="also display/send a strictly sanitized title")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--init-journal", action="store_true", help="create a new journal; never overwrite")
    for flag in ("send-seq", "confirm-delivered", "confirm-absent"):
        actions.add_argument("--" + flag, type=int, metavar="SEQ")
    args = parser.parse_args()
    mode, seq = "init" if args.init_journal else "preview", None
    for mode_name, value in (("send", args.send_seq), ("confirm-delivered", args.confirm_delivered), ("confirm-absent", args.confirm_absent)):
        if value is not None:
            mode, seq = mode_name, value
    try:
        print(run_once(args.origin, args.subscription, args.revision, args.consumer, os.getenv("CUEMESH_SUBSCRIPTION_RELAY_TOKEN"),
                       mode=mode, seq=seq, include_title=args.include_title, journal=args.journal,
                       key=os.getenv("WECOM_GROUP_ROBOT_KEY") if mode != "preview" else None))
    except Stopped as error:
        print(error, file=sys.stderr)
        return 1
    except (OSError, sqlite3.Error):
        print("Local journal unavailable, busy, or not initialized; fence the writer and inspect before retrying.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
