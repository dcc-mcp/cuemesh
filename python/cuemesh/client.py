"""Small, dependency-free CueMesh client.

The client talks to the stable HTTP contract. It does not start a Rust
runtime, store credentials, or require a database. A Python web application
can use it as its backend integration layer and keep its own presentation
state separate from CueMesh runtime state.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import math
import os
import time
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urljoin
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener, urlopen


JsonObject = dict[str, Any]


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _discovery_records(home: Path) -> Iterator[tuple[str, int | None]]:
    try:
        with (home / "run" / "cuemesh.endpoint.json").open("rb") as stream:
            record = json.loads(stream.read(8192))
        bind = record["bind"]
        host, port = bind.rsplit(":", 1)
        ip = ipaddress.ip_address(host.strip("[]"))
        pid = record["pid"]
        if record["product"] == "CueMesh" and type(pid) is int and pid > 0 and ip.is_loopback and 0 < int(port) <= 65535:
            authority = f"[{ip}]:{int(port)}" if ip.version == 6 else f"{ip}:{int(port)}"
            yield f"http://{authority}", pid
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    yield "http://127.0.0.1:7474", None


class CueMeshError(RuntimeError):
    """An HTTP or protocol error returned by CueMesh."""

    def __init__(self, message: str, *, status: int | None = None, payload: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.payload = payload


@dataclass(frozen=True)
class SseEvent:
    """One server-sent event from a CueMesh session or AG-UI stream."""

    event: str | None
    data: Any
    event_id: str | None = None


class CueMeshClient:
    """Synchronous client for one CueMesh instance."""

    def __init__(self, base_url: str = "http://127.0.0.1:7474", *, token: str | None = None, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/") + "/"
        self.token = token
        self.timeout = timeout

    @classmethod
    def discover(cls, *, home: Path | None = None, token: str | None = None, timeout: float = 30.0) -> CueMeshClient:
        """Verify the local listener recorded by CueMesh, then probe the default port."""
        root = home or Path(os.environ.get("CUEMESH_HOME") or (Path.home() / ".cuemesh"))
        opener = build_opener(ProxyHandler({}), _NoRedirect())
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        def probe(base: str, route: str) -> JsonObject:
            request = Request(f"{base}/api/v1/{route}", headers=headers)
            with opener.open(request, timeout=min(timeout, 2.0)) as response:
                result = json.loads(response.read(16384))
                return result if isinstance(result, dict) else {}

        auth_error = False
        for base, pid in _discovery_records(root):
            try:
                runtime = probe(base, "runtime")
                if runtime.get("product") != "CueMesh" or runtime.get("api_version") != "v1":
                    continue
                if pid is not None and probe(base, "daemon/status").get("pid") != pid:
                    continue
                return cls(base, token=token, timeout=timeout)
            except HTTPError as error:
                auth_error = auth_error or error.code == 401
                error.close()
            except (OSError, ValueError):
                continue
        if auth_error:
            raise CueMeshError("Local CueMesh endpoint requires a valid token", status=401)
        raise CueMeshError("No local CueMesh endpoint passed discovery")

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | list[Any] | None = None,
        query: Mapping[str, Any] | None = None,
        accept: str = "application/json",
        if_match: int | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        """Call an arbitrary CueMesh JSON endpoint."""

        url = urljoin(self.base_url, path.lstrip("/"))
        if query:
            encoded = urlencode(
                [(key, value) for key, value in query.items() if value is not None]
            )
            if encoded:
                url = f"{url}?{encoded}"
        payload = None
        headers = {"Accept": accept}
        if if_match is not None:
            headers["If-Match"] = f'"{if_match}"'
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
            headers["x-cuemesh-token"] = self.token
        if body is not None:
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = Request(url, data=payload, headers=headers, method=method.upper())
        try:
            with urlopen(request, timeout=self.timeout) as response:
                return self._decode(response.read(), response.headers.get("Content-Type"))
        except HTTPError as error:
            raw = error.read()
            payload = self._decode(raw, error.headers.get("Content-Type"))
            message = payload.get("error", error.reason) if isinstance(payload, dict) else error.reason
            raise CueMeshError(str(message), status=error.code, payload=payload) from error
        except URLError as error:
            raise CueMeshError(f"CueMesh request failed: {error.reason}") from error
        except OSError as error:
            raise CueMeshError(f"CueMesh request failed: {error}") from error

    @staticmethod
    def _decode(raw: bytes, content_type: str | None) -> Any:
        if not raw:
            return None
        text = raw.decode("utf-8")
        if content_type and "json" not in content_type and not text.lstrip().startswith(("{", "[")):
            return text
        try:
            return json.loads(text)
        except json.JSONDecodeError as error:
            raise CueMeshError("CueMesh returned invalid JSON", payload=text) from error

    def runtime(self) -> Any:
        return self.request("GET", "/api/v1/runtime")

    def gateway(self) -> Any:
        return self.request("GET", "/api/v1/gateway")

    def agents(self) -> Any:
        return self.request("GET", "/api/v1/agents")

    def agent(self, agent_id: str) -> Any:
        return self.request("GET", f"/api/v1/agents/{agent_id}")

    def skills(self, agent_id: str) -> Any:
        return self.request("GET", f"/api/v1/agents/{agent_id}/skills")

    def mcp_servers(self, agent_id: str) -> Any:
        return self.request("GET", f"/api/v1/agents/{agent_id}/mcp")

    def search_plugins(self, query: str, *, cursor: str | None = None) -> Any:
        return self.request("GET", "/api/v1/plugins/search", query={"q": query, "cursor": cursor})

    def set_agent_plugin(self, agent_id: str, plugin_id: str, *, enabled: bool) -> Any:
        agent_id, plugin_id = quote(agent_id, safe=""), quote(plugin_id, safe="")
        return self.request(
            "POST", f"/api/v1/agents/{agent_id}/plugins/{plugin_id}", body={"enabled": enabled},
        )

    def mcp_tools(self, agent_id: str, server_id: str) -> Any:
        return self.request("GET", f"/api/v1/agents/{agent_id}/mcp/{server_id}/tools")

    def call_mcp_tool(
        self,
        agent_id: str,
        server_id: str,
        tool: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        session_id: str | None = None,
    ) -> Any:
        return self.request(
            "POST",
            f"/api/v1/agents/{agent_id}/mcp/{server_id}/tools/{tool}/call",
            body={"arguments": dict(arguments or {}), "session_id": session_id},
        )

    def create_session(self, agent_id: str) -> Any:
        return self.request("POST", "/api/v1/sessions", body={"agent_id": agent_id})

    def session(self, session_id: str) -> Any:
        return self.request("GET", f"/api/v1/sessions/{session_id}")

    def messages(self, session_id: str) -> Any:
        return self.request("GET", f"/api/v1/sessions/{session_id}/messages")

    def post_message(self, session_id: str, content: str, *, role: str = "user") -> Any:
        return self.request(
            "POST",
            f"/api/v1/sessions/{session_id}/messages",
            body={"content": content, "role": role},
        )

    def import_session(
        self, agent_id: str, messages: list[Mapping[str, Any]], *,
        source: str | None = None, external_id: str | None = None,
    ) -> Any:
        return self.request(
            "POST", "/api/v1/sessions/import",
            body={"agent_id": agent_id, "messages": messages, "source": source, "external_id": external_id},
        )

    def create_run(self, session_id: str, content: str, *, idempotency_key: str | None = None) -> Any:
        return self.request(
            "POST", f"/api/v1/sessions/{session_id}/runs",
            body={"content": content}, idempotency_key=idempotency_key,
        )

    def run(self, run_id: str) -> Any:
        return self.request("GET", f"/api/v1/runs/{run_id}")

    def wait_for_run(self, run_id: str, *, timeout: float = 600.0) -> Any:
        """Wait for a terminal prompt run. A timeout leaves the run queued or running."""
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and non-negative")
        deadline = time.monotonic() + timeout
        while True:
            run = self.run(run_id)
            if run["status"] in {"completed", "failed", "cancelled"}:
                return run
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"CueMesh run {run_id} did not finish")
            time.sleep(min(0.25, remaining))

    def cancel_run(self, run_id: str) -> Any:
        return self.request("POST", f"/api/v1/runs/{run_id}/cancel")

    def run_events(self, run_id: str, *, after: int = -1) -> Iterator[SseEvent]:
        yield from self._sse_request("GET", f"/api/v1/runs/{run_id}/events", query={"after": after})

    def create_task(
        self,
        agent_id: str,
        prompt: str,
        *,
        session_id: str | None = None,
        source: str | None = None,
        thread_id: str | None = None,
        max_attempts: int = 3,
        run_after: str | None = None,
    ) -> Any:
        body = {
            "agent_id": agent_id,
            "session_id": session_id,
            "source": source,
            "thread_id": thread_id,
            "prompt": prompt,
            "max_attempts": max_attempts,
            "run_after": run_after,
        }
        return self.request("POST", "/api/v1/tasks", body=body)

    def tasks(self) -> Any:
        return self.request("GET", "/api/v1/tasks")

    def task(self, task_id: str) -> Any:
        return self.request("GET", f"/api/v1/tasks/{task_id}")

    def cancel_task(self, task_id: str) -> Any:
        return self.request("POST", f"/api/v1/tasks/{task_id}/cancel")

    def scheduler(self) -> Any:
        return self.request("GET", "/api/v1/scheduler")

    def inbox(
        self, *, view: str | None = None, kind: str | None = None,
        agent_id: str | None = None, limit: int | None = None, cursor: str | None = None,
    ) -> Any:
        return self.request(
            "GET", "/api/v1/inbox",
            query={"view": view, "kind": kind, "agent_id": agent_id, "limit": limit, "cursor": cursor},
        )

    def inbox_events(self, *, after: int = -1) -> Iterator[SseEvent]:
        yield from self._sse_request("GET", "/api/v1/inbox/events", query={"after": after})

    def mark_inbox_read(self, item_id: str, through: int) -> Any:
        return self.request(
            "PUT", f"/api/v1/inbox/{quote(item_id, safe='')}/read", body={"through": through},
        )

    def update_inbox(
        self, item_id: str, revision: int, *, pinned: bool | None = None,
        archived: bool | None = None,
    ) -> Any:
        body = {key: value for key, value in {"pinned": pinned, "archived": archived}.items()
                if value is not None}
        return self.request(
            "PATCH", f"/api/v1/inbox/{quote(item_id, safe='')}", body=body, if_match=revision,
        )

    def export_session(self, session_id: str) -> Any:
        return self.request("GET", f"/api/v1/sessions/{quote(session_id, safe='')}/export")

    def providers(self) -> Any:
        return self.request("GET", "/api/v1/providers")

    def create_backup(self) -> Any:
        return self.request("POST", "/api/v1/backups", body={})

    def list_backups(self) -> Any:
        return self.request("GET", "/api/v1/backups")

    def restore_backup(self, backup_id: str) -> Any:
        return self.request("POST", f"/api/v1/backups/{quote(backup_id, safe='')}/restore", body={})

    def channels(self) -> Any:
        return self.request("GET", "/api/v1/channels")

    def submit_channel_event(
        self, channel_id: str, conversation_id: str, event_id: str, text: str,
    ) -> Any:
        """Submit an event normalized by a trusted external channel adapter."""
        return self.request(
            "POST",
            f"/api/v1/channels/{quote(channel_id, safe='')}/ingress",
            body={"conversation_id": conversation_id, "event_id": event_id, "text": text},
        )

    def send_channel_message(self, channel_id: str, text: str, *, session_id: str | None = None) -> Any:
        return self.request(
            "POST",
            f"/api/v1/channels/{channel_id}/messages",
            body={"text": text, "session_id": session_id},
        )

    def usage(self, *, agent_id: str | None = None, source: str | None = None) -> Any:
        return self.request(
            "GET",
            "/api/v1/usage",
            query={"agent_id": agent_id, "source": source},
        )

    def approval(self, approval_id: str, decision: Mapping[str, Any]) -> Any:
        return self.request("POST", f"/api/v1/approvals/{approval_id}", body=decision)

    def acp(self, agent_id: str, payload: Mapping[str, Any]) -> Any:
        return self.request("POST", f"/api/v1/agents/{agent_id}/acp", body=payload)

    def a2a(self, payload: Mapping[str, Any]) -> Any:
        return self.request("POST", "/a2a", body=payload)

    def agui_stream(
        self,
        agent_id: str,
        messages: Iterable[Mapping[str, Any]],
        *,
        thread_id: str | None = None,
        run_id: str | None = None,
    ) -> Iterator[SseEvent]:
        body = {
            "agent_id": agent_id,
            "messages": list(messages),
            "thread_id": thread_id,
            "run_id": run_id,
        }
        yield from self._sse_request("POST", "/agui", body=body)

    def session_events(self, session_id: str, *, after: int = -1) -> Iterator[SseEvent]:
        yield from self._sse_request(
            "GET",
            f"/api/v1/sessions/{session_id}/events",
            query={"after": after},
        )

    def _sse_request(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | None = None,
        query: Mapping[str, Any] | None = None,
    ) -> Iterator[SseEvent]:
        url = urljoin(self.base_url, path.lstrip("/"))
        if query:
            encoded = urlencode([(key, value) for key, value in query.items() if value is not None])
            if encoded:
                url = f"{url}?{encoded}"
        headers = {"Accept": "text/event-stream"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
            headers["x-cuemesh-token"] = self.token
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        try:
            with urlopen(Request(url, data=data, headers=headers, method=method), timeout=self.timeout) as response:
                yield from _parse_sse(response)
        except HTTPError as error:
            raw = error.read()
            payload = self._decode(raw, error.headers.get("Content-Type"))
            raise CueMeshError(str(payload), status=error.code, payload=payload) from error
        except URLError as error:
            raise CueMeshError(f"CueMesh stream failed: {error.reason}") from error
        except OSError as error:
            raise CueMeshError(f"CueMesh stream failed: {error}") from error


def _parse_sse(response: Any) -> Iterator[SseEvent]:
    event_name: str | None = None
    event_id: str | None = None
    data_lines: list[str] = []
    for raw_line in response:
        line = raw_line.decode("utf-8").rstrip("\r\n")
        if not line:
            if data_lines:
                data = "\n".join(data_lines)
                try:
                    value: Any = json.loads(data)
                except json.JSONDecodeError:
                    value = data
                yield SseEvent(event_name, value, event_id)
            event_name = None
            event_id = None
            data_lines = []
            continue
        if line.startswith("event:"):
            event_name = line[6:].lstrip()
        elif line.startswith("id:"):
            event_id = line[3:].lstrip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip())


class AsyncCueMeshClient:
    """Async facade for Python web frameworks without extra dependencies.

    Calls run in a worker thread because the core client uses the Python
    standard library transport. This keeps the package dependency-free while
    preserving the async application event loop.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._sync = CueMeshClient(*args, **kwargs)

    async def request(self, method: str, path: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.request, method, path, **kwargs)

    async def runtime(self) -> Any:
        return await asyncio.to_thread(self._sync.runtime)

    async def gateway(self) -> Any:
        return await asyncio.to_thread(self._sync.gateway)

    async def agents(self) -> Any:
        return await asyncio.to_thread(self._sync.agents)

    async def create_session(self, agent_id: str) -> Any:
        return await asyncio.to_thread(self._sync.create_session, agent_id)

    async def import_session(self, agent_id: str, messages: list[Mapping[str, Any]], **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.import_session, agent_id, messages, **kwargs)

    async def create_run(self, session_id: str, content: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.create_run, session_id, content, **kwargs)

    async def run(self, run_id: str) -> Any:
        return await asyncio.to_thread(self._sync.run, run_id)

    async def wait_for_run(self, run_id: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.wait_for_run, run_id, **kwargs)

    async def cancel_run(self, run_id: str) -> Any:
        return await asyncio.to_thread(self._sync.cancel_run, run_id)

    async def create_task(self, agent_id: str, prompt: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.create_task, agent_id, prompt, **kwargs)

    async def tasks(self) -> Any:
        return await asyncio.to_thread(self._sync.tasks)

    async def channels(self) -> Any:
        return await asyncio.to_thread(self._sync.channels)

    async def submit_channel_event(
        self, channel_id: str, conversation_id: str, event_id: str, text: str,
    ) -> Any:
        return await asyncio.to_thread(
            self._sync.submit_channel_event, channel_id, conversation_id, event_id, text
        )

    async def usage(self, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.usage, **kwargs)
