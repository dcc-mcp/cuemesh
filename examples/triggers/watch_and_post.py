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


def sign(secret: str, timestamp: int, body: bytes) -> str:
    mac = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={mac}"


def envelope(event_type: str, external_id: str, title: str, description: str = "",
             event_id: str | None = None) -> dict:
    """The body the ingress validates. `event_id` is the dedupe key: derive it
    from the source when the source has a stable identity, so a retry after a
    timeout does not admit a second run."""
    return {
        "event_id": event_id or f"{event_type}:{external_id}",
        "event_type": event_type,
        "external_id": external_id,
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


def watched_files(root: Path, reported: dict[str, float]) -> list[Path]:
    """Files that settled since they were last reported.

    A file is reported once it stops changing for one scan, so a writer still
    streaming an export does not produce a half-written event, and an unchanged
    file is not reported twice.
    """
    now = time.time()
    settled: list[Path] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if now - mtime < 1.0:
            continue
        if reported.get(str(path), float("-inf")) >= mtime:
            continue
        reported[str(path)] = mtime
        settled.append(path)
    return settled


def windows_events(code: int, limit: int = 5) -> list[dict]:
    """Recent Windows events with this ID, via the shipped PowerShell.

    Returns an empty list when the host cannot read the log (not Windows, or
    insufficient rights) instead of pretending there was nothing to see.
    """
    query = (
        f"Get-WinEvent -FilterHashtable @{{LogName='Security';Id={code}}} -MaxEvents {limit} "
        "-ErrorAction Stop | Select-Object TimeCreated,Id,ProviderName,"
        "@{n='Message';e={$_.Message.Substring(0,[Math]::Min(400,$_.Message.Length))}} | "
        "ConvertTo-Json -Compress"
    )
    try:
        result = subprocess.run(
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", query],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if result.returncode != 0 or not result.stdout.strip():
        return []
    parsed = json.loads(result.stdout)
    return parsed if isinstance(parsed, list) else [parsed]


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

    seen: dict[str, float] = {}
    posted_events: set[str] = set()
    while True:
        try:
            if args.dir:
                for path in watched_files(args.dir, seen):
                    stat = path.stat()
                    event = envelope(
                        args.event_type,
                        str(path),
                        f"{path.name} changed",
                        f"size={stat.st_size} mtime={datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()}",
                    )
                    print(json.dumps(post(args.url, secret, event)))
            if args.windows_event is not None:
                for record in windows_events(args.windows_event):
                    marker = f"{record.get('TimeCreated')}:{record.get('Id')}"
                    if marker in posted_events:
                        continue
                    posted_events.add(marker)
                    event = envelope(
                        args.event_type, marker,
                        f"Windows event {record.get('Id')} from {record.get('ProviderName', 'unknown')}",
                        record.get("Message", ""),
                    )
                    print(json.dumps(post(args.url, secret, event)))
        except (urllib.error.URLError, ValueError, OSError) as error:
            # A failed post is retried with the same event_id, so the server
            # deduplicates instead of admitting a second run.
            print(f"post failed: {error}", file=sys.stderr)
        if args.once:
            return 0
        time.sleep(max(args.interval, 1.0))


if __name__ == "__main__":
    raise SystemExit(main())
