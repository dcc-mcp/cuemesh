"""Reference host watcher: turn a local event into a signed CueMesh ingress call.

Two sources, one contract:

    python watch_and_post.py --dir C:/exports --event-type dcc.file.exported \
        --url http://127.0.0.1:7474/api/v1/work/ingress/trg_123 --secret-env CUEMESH_TRIGGER_SECRET
    python watch_and_post.py --windows-event 4663 --event-type windows.event.4663 ...

This process owns the privilege, not CueMesh. It only ever POSTs a small summary;
large payloads stay on disk and are referenced by path.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

MAX_DESCRIPTION = 4000
MAX_EVENT_ID = 180
# A file must look identical across two scans before it is reported, and an
# unchanged file is never reported twice.
SETTLE_SECONDS = 1.0


def sign(secret: str, timestamp: int, body: bytes) -> str:
    """What `crates/cuemesh-server/src/work.rs` verifies: the HMAC covers the
    timestamp header, a period, and the raw body, so a captured body cannot be
    replayed under another timestamp."""
    message = str(timestamp).encode("utf-8") + b"." + body
    return f"sha256={hmac.new(secret.encode('utf-8'), message, hashlib.sha256).hexdigest()}"


def event_id_for(event_type: str, external_id: str, revision: str | None) -> str:
    """A bounded, stable id. `revision` distinguishes a rewritten source (a second
    export of the same path is a new event); without it the id is the source."""
    if revision is None:
        candidate = f"{event_type}:{external_id}"
    else:
        digest = hashlib.sha256(f"{external_id}|{revision}".encode("utf-8")).hexdigest()
        candidate = f"{event_type}:{digest[:48]}"
    if len(candidate) <= MAX_EVENT_ID:
        return candidate
    # The ingress accepts at most 180 characters; keep the type readable.
    digest = hashlib.sha256(candidate.encode("utf-8")).hexdigest()
    return f"{event_type[:60]}:{digest[:48]}"


def envelope(event_type: str, external_id: str, title: str, description: str = "",
             event_id: str | None = None, revision: str | None = None) -> dict:
    return {
        "event_id": event_id or event_id_for(event_type, external_id, revision),
        "event_type": event_type,
        "external_id": external_id[:240],
        "title": title[:180],
        "description": description[:MAX_DESCRIPTION],
    }


def post(url: str, secret: str, event: dict, *, timeout: float = 10.0) -> dict:
    body = json.dumps(event, separators=(",", ":")).encode("utf-8")
    if len(body) > 32768:
        raise ValueError("event body exceeds the 32 KiB ingress limit")
    timestamp = int(time.time())
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "x-cuemesh-timestamp": str(timestamp),
            "x-cuemesh-signature": sign(secret, timestamp, body),
        },
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read(65536) or b"{}")


def revision_of(path: Path) -> str | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return f"{stat.st_mtime_ns}:{stat.st_size}"


def settled_files(
    root: Path,
    pending: dict[str, str],
    reported: dict[str, str],
) -> list[tuple[Path, str]]:
    """Files whose revision is unchanged since the previous scan and has not been
    delivered yet.

    `pending` remembers the revision seen last scan, so a writer still streaming
    an export is only reported once it stops changing. `reported` is updated by
    the caller **after** a successful post, so a failed delivery is retried with
    the same event id instead of being lost.
    """
    now = time.time()
    settled: list[tuple[Path, str]] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        revision = revision_of(path)
        if revision is None:
            continue
        key = str(path)
        previous = pending.get(key)
        pending[key] = revision
        if previous != revision:
            continue  # still changing, or seen for the first time
        try:
            if now - path.stat().st_mtime < SETTLE_SECONDS:
                continue
        except OSError:
            continue
        if reported.get(key) == revision:
            continue
        settled.append((path, revision))
    return settled


def _parse_time(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        # PowerShell's ConvertTo-Json renders dates as "/Date(ms)/" in some hosts.
        text = str(value)
        if text.startswith("/Date("):
            millis = int(text[6:].split(")")[0].split("+")[0].split("-")[0])
            return datetime.fromtimestamp(millis / 1000, timezone.utc)
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def windows_events(code: int, since: datetime | None = None, limit: int = 200) -> list[dict]:
    """Windows events with this id, oldest first, read through the shipped PowerShell.

    `since` bounds the query so a watcher that was offline catches up instead of
    only seeing the newest handful. An unreadable log yields an empty list rather
    than pretending there was nothing to see.
    """
    start = ""
    if since is not None:
        start = f";StartTime=[datetime]::Parse('{since.astimezone(timezone.utc).isoformat()}')"
    query = (
        f"Get-WinEvent -FilterHashtable @{{LogName='Security';Id={code}{start}}} "
        f"-MaxEvents {limit} -ErrorAction Stop | Sort-Object TimeCreated | Select-Object "
        "TimeCreated,Id,ProviderName,"
        "@{n='Message';e={$_.Message.Substring(0,[Math]::Min(400,$_.Message.Length))}} | "
        "ConvertTo-Json -Compress"
    )
    try:
        result = subprocess.run(
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", query],
            capture_output=True, text=True, timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if result.returncode != 0 or not result.stdout.strip():
        return []
    parsed = json.loads(result.stdout)
    records = parsed if isinstance(parsed, list) else [parsed]
    return [record for record in records if _parse_time(record.get("TimeCreated")) is not None]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Post local file or Windows events to a CueMesh trigger")
    parser.add_argument("--url", required=True, help="ingress URL for one trigger")
    parser.add_argument("--secret-env", default="CUEMESH_TRIGGER_SECRET")
    parser.add_argument("--event-type", required=True)
    parser.add_argument("--dir", type=Path)
    parser.add_argument("--windows-event", type=int)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--once", action="store_true", help="scan once, then exit")
    args = parser.parse_args(argv)

    secret = os.environ.get(args.secret_env)
    if not secret:
        print(f"missing secret in ${args.secret_env}", file=sys.stderr)
        return 2
    if not args.dir and args.windows_event is None:
        print("choose --dir or --windows-event", file=sys.stderr)
        return 2

    pending: dict[str, str] = {}
    reported: dict[str, str] = {}
    watermark: datetime | None = None
    delivered_windows: set[str] = set()
    while True:
        try:
            if args.dir:
                for path, revision in settled_files(args.dir, pending, reported):
                    stat = path.stat()
                    event = envelope(
                        args.event_type,
                        str(path),
                        f"{path.name} changed",
                        f"size={stat.st_size} mtime="
                        f"{datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()}",
                        revision=revision,
                    )
                    print(json.dumps(post(args.url, secret, event)))
                    # Only now is the revision delivered; a failure keeps it pending
                    # and the same event id is retried on the next scan.
                    reported[str(path)] = revision
            if args.windows_event is not None:
                for record in windows_events(args.windows_event, watermark):
                    created = _parse_time(record.get("TimeCreated"))
                    marker = f"{created.isoformat()}:{record.get('Id')}"
                    if marker in delivered_windows:
                        continue
                    event = envelope(
                        args.event_type, marker,
                        f"Windows event {record.get('Id')} from "
                        f"{record.get('ProviderName', 'unknown')}",
                        record.get("Message", ""),
                    )
                    print(json.dumps(post(args.url, secret, event)))
                    delivered_windows.add(marker)
                    watermark = created if watermark is None or created > watermark else watermark
        except (urllib.error.URLError, ValueError, OSError) as error:
            print(f"post failed: {error}", file=sys.stderr)
        if args.once:
            return 0
        time.sleep(max(args.interval, 1.0))


if __name__ == "__main__":
    raise SystemExit(main())
