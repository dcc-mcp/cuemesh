"""App-scoped service discovery and pinned JSON reads over gateway v1."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from .client import CueMeshClient, CueMeshError, JsonObject, _is_loopback


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", value) or value in (".", ".."):
        raise ValueError("invalid gateway identifier")
    return value


class ServiceGateway:
    """Use an explicit app key. Never discover or inherit an owner credential."""

    def __init__(self, base_url: str, *, app_key: str, timeout: float = 30.0) -> None:
        if not isinstance(app_key, str) or not re.fullmatch(r"cmgw_[!-~]{32,}", app_key):
            raise ValueError("a CueMesh gateway app key is required")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        self._client = CueMeshClient(base_url, timeout=timeout)
        parsed = urlsplit(base_url)
        if parsed.scheme != "https" and not _is_loopback(parsed.hostname or ""):
            raise ValueError("remote gateway requires HTTPS")
        self._key = app_key

    def _request(self, path: str, *, connection: str | None = None, session: str | None = None,
                 query: str | None = None, body: Mapping[str, Any] | None = None) -> Any:
        headers = {"Authorization": "Bearer " + self._key}
        if connection is not None:
            headers["X-CueMesh-Connection"] = _identifier(connection)
        if session is not None:
            headers["X-CueMesh-Session"] = _identifier(session)
        try:
            value, status, _ = self._client._exchange(
                "GET" if body is None else "POST", "/v1/services" + path,
                query={"q": query} if query else None, body=body, extra_headers=headers,
                max_bytes=2 * 1024 * 1024,
            )
        except CueMeshError as exc:
            # Do not pass provider error bodies or reflected headers to the caller.
            status = exc.status
        except UnicodeDecodeError:
            status = None
        else:
            if status == 200:
                return value
        message = "gateway request failed" if status is None else f"gateway request failed (HTTP {status})"
        raise CueMeshError(message, status=status)

    def search(self, query: str = "") -> list[JsonObject]:
        """Return the complete app-visible directory or fail on an unknown contract."""
        if not isinstance(query, str) or len(query.encode()) > 128:
            raise ValueError("invalid service query")
        page = self._request("", query=query)
        if (not isinstance(page, dict) or page.get("object") != "list"
                or type(page.get("gateway_version")) is not int or page["gateway_version"] != 1
                or page.get("has_more") is not False or not isinstance(page.get("data"), list)
                or not all(isinstance(row, dict) for row in page["data"])):
            raise CueMeshError("unsupported service directory")
        return page["data"]

    def read(self, alias: str, capability: str, *, connection: str,
             body: Mapping[str, Any] | None = None, session: str | None = None) -> Any:
        """Recheck the grant, then send one pinned read. No approvals, fallbacks or retries."""
        for value in (alias, capability, connection):
            _identifier(value)
        if session is not None:
            _identifier(session)
        if body is not None and not isinstance(body, Mapping):
            raise ValueError("expected a JSON object")
        rows = [row for row in self.search(alias) if row.get("alias") == alias]
        if len(rows) != 1 or rows[0].get("connection") != connection:
            raise CueMeshError("service binding missing or changed")
        row = rows[0]
        grants, writes = row.get("capabilities"), row.get("writes")
        if (row.get("status") != "configured" or not isinstance(grants, list)
                or capability not in grants or not isinstance(writes, list) or capability in writes
                or not all(isinstance(op, str) for op in writes)
                or capability in {"chat.completions", "responses", "messages", "agent.prompt", "work.comment"}):
            raise CueMeshError("service read unavailable")
        return self._request(f"/{alias}/{capability}", connection=connection,
                             session=session, body={} if body is None else body)

    def usage(self, alias: str, capability: str, *, connection: str) -> JsonObject:
        """Read only the selected binding's summary without invoking the upstream."""
        path = f"/{_identifier(alias)}/{_identifier(capability)}/usage"
        result = self._request(path, connection=_identifier(connection))
        if (not isinstance(result, dict) or result.get("connection") != connection
                or not isinstance(result.get("summary"), dict)):
            raise CueMeshError("unexpected usage scope")
        return result["summary"]
