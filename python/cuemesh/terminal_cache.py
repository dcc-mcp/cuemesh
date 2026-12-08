"""Opt-in, plaintext terminal working set. Never a server authorization decision.

Supply an OS-private cache path and a trusted, stable account/instance identity,
not a username entered by an untrusted caller or a credential. Use a new scope
or purge after restoring the server database, changing accounts, or logging out.
A disconnected terminal cannot observe a remote revocation or forget. Local
reads are therefore always explicit and always labelled stale.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import sqlite3
import stat
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import urlsplit

from .client import CueMeshClient, CueMeshError, _NoStore

_SCHEMA = """
CREATE TABLE IF NOT EXISTS cache_view (
    id INTEGER PRIMARY KEY, scope TEXT NOT NULL, kind TEXT NOT NULL,
    name TEXT NOT NULL, consumer TEXT NOT NULL, revision INTEGER NOT NULL,
    last_sync TEXT NOT NULL, meta TEXT NOT NULL,
    UNIQUE(scope, kind, name, consumer)
);
CREATE TABLE IF NOT EXISTS cache_event (
    view_id INTEGER REFERENCES cache_view(id) ON DELETE CASCADE NOT NULL,
    seq INTEGER NOT NULL, item TEXT NOT NULL, PRIMARY KEY(view_id, seq)
);
"""


def _number(n: Any, lo: int, hi: int) -> bool:
    return type(n) is int and lo <= n <= hi


def _check(value: Any, why: str) -> None:
    if not value:
        raise CueMeshError(f"Invalid CueMesh cache response: {why}")


def _page(page: Any, revision: int, limit: int, after: int | None) -> tuple[list, int | None]:
    """Only a validated last *matching* row may advance a local delivery cursor."""
    _check(isinstance(page, dict) and type(page.get("revision")) is int
           and page["revision"] == revision, "page revision mismatch")
    items = page.get("items")
    _check(isinstance(items, list) and len(items) <= limit, "invalid items")
    _check(type(page.get("has_more")) is bool and (not page["has_more"] or items), "invalid has_more")
    _check(_number(page.get("high_water"), 0, 2**63 - 1), "invalid high_water")
    seq = after
    for item in items:
        _check(isinstance(item, dict) and _number(item.get("seq"), 1, 2**63 - 1), "invalid event")
        n = item["seq"]
        _check(seq is None or (n < seq if after is None else n > seq), "out-of-order event")
        seq = n
    wire = page.get("cursor")
    valid_cursor = wire == f"{revision}:{seq}" if seq is not None else wire is None
    _check(valid_cursor or (not items and wire is None), "cursor does not match delivered rows")
    return items, seq


class TerminalCache:
    """Small synchronous, account-scoped SQLite cache; close it or use a `with` block.

    One connection per thread. Refreshes and purges serialize per database,
    including the network request for a single page (never an entire catch-up).
    Up to 64 views per scope; `max_items` is the catch-up history per consumer.
    This does not authenticate local readers, encrypt data or erase backups.
    """

    def __init__(self, client: CueMeshClient, path: str | Path, *, owner: str, max_items: int = 500) -> None:
        if not isinstance(owner, str) or not owner.strip() or owner == client.token or len(owner) > 512:
            raise ValueError("provide a non-secret stable owner/account identifier, not a token")
        if not _number(max_items, 1, 10000):
            raise ValueError("max_items must be 1..10000")
        self._client, self._base, self._token = client, client.base_url, client.token
        self.max_items = max_items
        u = urlsplit(self._base)
        if u.scheme != 'https':
            try:
                local = ipaddress.ip_address(u.hostname).is_loopback
            except ValueError:
                local = u.hostname == 'localhost'
            if not local:
                raise ValueError("terminal caching requires HTTPS except on loopback")
        service = (u.scheme, u.hostname, u.port if u.port is not None else (443 if u.scheme == 'https' else 80), u.path)
        self._scope = hashlib.sha256(json.dumps([service, owner]).encode()).hexdigest()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Specify the mode at creation, before SQLite ever sees private bytes.
        fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            mode = os.fstat(fd).st_mode
            if not stat.S_ISREG(mode) or (os.name == "posix" and mode & 0o077):
                raise ValueError("use a private regular cache file (POSIX mode 0600)")
        finally:
            os.close(fd)
        self._db = sqlite3.connect(path, timeout=max(5.0, client.timeout + 1))
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute("PRAGMA foreign_keys=ON")
            self._db.execute("PRAGMA secure_delete=ON")
            self._db.executescript(_SCHEMA)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> TerminalCache:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        self._db.close()

    def purge(self) -> None:
        """Clear every view for this origin and owner only (e.g. at logout)."""
        with self._db:
            self._db.execute("DELETE FROM cache_view WHERE scope=?", (self._scope,))

    def _bind(self) -> None:
        if self._client.base_url != self._base or self._client.token != self._token:
            raise ValueError("client origin/credentials changed; open the cache with an explicit account binding")

    def _discard(self, name: str, hot: bool, except_revision: int | None = None) -> None:
        sql = "DELETE FROM cache_view WHERE scope=? AND name=? AND (kind='hot')=?"
        args = (self._scope, name, hot)
        if except_revision is not None:
            self._db.execute(sql + " AND revision<>?", (*args, except_revision))
        else:
            self._db.execute(sql, args)

    @contextmanager
    def _refresh(self, name: str, *, hot: bool = False) -> Iterator[None]:
        self._bind()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield
            except CueMeshError as error:
                if error.status in (401, 403, 404, 409) or isinstance(error, _NoStore):
                    # Commit invalidation while still holding the lock.
                    # No fallback to cached data on an error, even when the device has an older copy.
                    if error.status in (401, 403):
                        self._db.execute("DELETE FROM cache_view WHERE scope=?", (self._scope,))
                    else:
                        self._discard(name, hot)
                    self._db.commit()
                raise

    def _row(self, kind: str, name: str, consumer: str = "") -> sqlite3.Row | None:
        return self._db.execute("SELECT * FROM cache_view WHERE scope=? AND kind=? AND name=? AND consumer=?",
                                (self._scope, kind, name, consumer)).fetchone()

    def _save(self, kind: str, name: str, consumer: str, revision: int, meta: dict) -> int:
        now = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        self._db.execute("""INSERT INTO cache_view(scope,kind,name,consumer,revision,last_sync,meta)
            VALUES (?,?,?,?,?,?,?) ON CONFLICT(scope,kind,name,consumer) DO UPDATE SET
            revision=excluded.revision,last_sync=excluded.last_sync,meta=excluded.meta""",
            (self._scope, kind, name, consumer, revision, now, json.dumps(meta, ensure_ascii=False)))
        row_id = self._row(kind, name, consumer)["id"]
        self._db.execute("""DELETE FROM cache_view WHERE id IN (SELECT id FROM cache_view
            WHERE scope=? AND id<>? ORDER BY last_sync DESC,id DESC LIMIT -1 OFFSET 63)""", (self._scope, row_id))
        return row_id

    def _read(self, kind: str, name: str, consumer: str = "", *, stale: bool, limit: int | None = None) -> dict | None:
        self._bind()
        row = self._row(kind, name, consumer)
        if row is None:
            return None
        meta = json.loads(row["meta"])
        if limit is not None and meta["limit"] != limit:
            return None
        if kind == "events":
            records = self._db.execute("SELECT item FROM cache_event WHERE view_id=? ORDER BY seq DESC LIMIT ?",
                                       (row["id"], self.max_items))
            meta["items"] = [json.loads(r[0]) for r in records]
        return dict(meta, stale=stale, revision=row["revision"], last_sync=row["last_sync"])

    def _definition(self, name: str) -> dict:
        with self._refresh(name):
            info = self._client.subscription(name, for_cache=True)
            _check(isinstance(info, dict) and info.get("id") == name
                   and _number(info.get("revision"), 1, 2**63 - 1) and type(info.get("active")) is bool,
                   "subscription definition mismatch")
            if not info["active"]:
                raise CueMeshError("Subscription is inactive", status=409)
            self._discard(name, False, except_revision=info["revision"])
            return info

    def sync_subscription(self, subscription_id: str, *, consumer: str = "terminal", page_size: int = 50,
                          max_pages: int = 16) -> dict:
        """Commit ascending pages and their local cursor atomically. Never ACK remotely.

        A first read or changed revision starts at zero; a mid-read edit returns 409
        and discards the old view. Repeat until `has_more` is false. Use a dedicated
        terminal consumer name, not an agent's upstream checkpoint.
        """
        if not _number(page_size, 1, 100) or not _number(max_pages, 1, 1000):
            raise ValueError("page_size must be 1..100; max_pages must be 1..1000")
        name = subscription_id
        info = self._definition(name)
        revision = info["revision"]
        for page_number in range(1, max_pages + 1):
            with self._refresh(name):
                prior = self._row("events", name, consumer)
                after = json.loads(prior["meta"])["seq"] if prior and prior["revision"] == revision else 0
                page = self._client.subscription_events(name, consumer, after=f"{revision}:{after}",
                                                        limit=page_size, for_cache=True)
                items, seq = _page(page, revision, page_size, after)
                meta = {"definition": info, "seq": seq, "cursor": f"{revision}:{seq}",
                        "high_water": page["high_water"], "has_more": page["has_more"]}
                view = self._save("events", name, consumer, revision, meta)
                self._db.executemany("INSERT INTO cache_event VALUES(?, ?, ?)",
                                     ((view, i["seq"], json.dumps(i, ensure_ascii=False)) for i in items))
                self._db.execute("""DELETE FROM cache_event WHERE view_id=? AND seq IN (SELECT seq FROM cache_event
                    WHERE view_id=? ORDER BY seq DESC LIMIT -1 OFFSET ?)""", (view, view, self.max_items))
                if not page["has_more"] or page_number == max_pages:
                    return self._read("events", name, consumer, stale=False)
        raise AssertionError("unreachable: max_pages validated")

    def offline_subscriptions(self) -> list[dict]:
        """List definitions represented in local views, not the complete remote catalog."""
        self._bind()
        result = {}
        rows = self._db.execute("""SELECT name,last_sync,meta FROM cache_view
            WHERE scope=? AND kind IN ('history','events') ORDER BY last_sync DESC,id DESC""", (self._scope,))
        for row in rows:
            if row["name"] not in result:
                result[row["name"]] = {"definition": json.loads(row["meta"])["definition"],
                                       "last_sync": row["last_sync"], "stale": True}
        return list(result.values())

    def offline_subscription(self, subscription_id: str, *, consumer: str = "terminal") -> dict | None:
        """Read the newest retained catch-up items, or None. No network I/O."""
        # Take one read snapshot for metadata + event rows when other processes refresh.
        with self._db:
            self._db.execute("BEGIN")
            return self._read("events", subscription_id, consumer, stale=True)

    def refresh_subscription_history(self, subscription_id: str, *, limit: int = 50) -> dict:
        """Replace a separate latest-first preview. No consumer, scan or delivery checkpoint."""
        if not _number(limit, 1, 100):
            raise ValueError("limit must be 1..100")
        info = self._definition(subscription_id)
        revision = info["revision"]
        with self._refresh(subscription_id):
            page = self._client.subscription_history(subscription_id, revision=revision, limit=limit, for_cache=True)
            _page(page, revision, limit, None)
            meta = {k: page[k] for k in ("items", "has_more", "high_water", "cursor")}
            self._save("history", subscription_id, "", revision, dict(meta, definition=info))
            return self._read("history", subscription_id, stale=False)

    def offline_subscription_history(self, subscription_id: str) -> dict | None:
        return self._read("history", subscription_id, stale=True)

    def refresh_hot_memories(self, agent_id: str, *, limit: int = 16) -> dict:
        """Conditional GET. Store at most one exact-limit page per agent; replace, never merge."""
        if not _number(limit, 1, 32):
            raise ValueError("limit must be 1..32")
        with self._refresh(agent_id, hot=True):
            prior = self._row("hot", agent_id)
            meta = json.loads(prior["meta"]) if prior else {}
            tag = meta.get("etag") if meta.get("limit") == limit else None
            page, status, etag = self._client._conditional_hot_memories(agent_id, limit, tag)
            if status == 304:
                _check(tag is not None and etag == tag, "304 without matching validator")
                revision = prior["revision"]
            else:
                _check(status == 200 and isinstance(page, dict) and _number(page.get("revision"), 0, 2**63 - 1),
                       "invalid hot memory revision")
                items = page.get("items")
                _check(isinstance(items, list) and len(items) <= limit and all(
                    isinstance(i, dict) and i.get("agent_id") == agent_id for i in items), "invalid hot memory items")
                _check(isinstance(etag, str) and 2 <= len(etag) <= 256 and etag[0] == etag[-1] == '"'
                       and all(33 <= ord(c) <= 126 and c != '"' for c in etag[1:-1]), "invalid hot memory ETag")
                revision = page["revision"]
                meta = {"items": items, "etag": etag, "limit": limit}
            self._save("hot", agent_id, "", revision, meta)
            return self._read("hot", agent_id, stale=False)

    def offline_hot_memories(self, agent_id: str, *, limit: int = 16) -> dict | None:
        return self._read("hot", agent_id, stale=True, limit=limit)

    def forget_memory(self, agent_id: str, memory_id: int) -> None:
        """Evict the entire local agent page first, even if the remote DELETE later fails."""
        with self._refresh(agent_id, hot=True):
            self._discard(agent_id, True)
        with self._refresh(agent_id, hot=True):
            self._client.forget_memory(agent_id, memory_id)
            self._discard(agent_id, True)
