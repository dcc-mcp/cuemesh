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
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


JsonObject = dict[str, Any]


def _jsonable(value: Any) -> Any:
    """Recursively convert arbitrary mappings to plain JSON objects.

    The declared SDK signatures accept ``Mapping``, which includes read-only
    implementations such as ``MappingProxyType`` that ``json.dumps`` cannot
    encode. Normalising at the encoding boundary keeps the sync and async entry
    points consistent for evidence, diagnosis, strategies, curriculum, OPRO,
    RRSI and DarwinX payloads.
    """
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _discovery_records(home: Path, *, allow_default: bool) -> Iterator[tuple[str, int | None, str | None]]:
    try:
        with (home / "run" / "cuemesh.endpoint.json").open("rb") as stream:
            record = json.loads(stream.read(8192))
        bind = record["bind"]
        host, port = bind.rsplit(":", 1)
        ip = ipaddress.ip_address(host.strip("[]"))
        pid = record["pid"]
        if record["product"] == "CueMesh" and type(pid) is int and pid > 0 and ip.is_loopback and 0 < int(port) <= 65535:
            authority = f"[{ip}]:{int(port)}" if ip.version == 6 else f"{ip}:{int(port)}"
            instance = record.get("instance_id")
            if instance is None or (isinstance(instance, str) and instance):
                yield f"http://{authority}", pid, instance
    except FileNotFoundError:
        if allow_default:
            yield "http://127.0.0.1:7474", None, None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return


def _is_loopback(hostname: str) -> bool:
    if hostname.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname.strip("[]")).is_loopback
    except ValueError:
        return False


class CueMeshError(RuntimeError):
    """An HTTP or protocol error returned by CueMesh."""

    def __init__(self, message: str, *, status: int | None = None, payload: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.payload = payload


class _NoStore(CueMeshError):
    """This representation must not be persisted, including by TerminalCache."""


def _check_cache_policy(headers: Any) -> None:
    for field in headers.get_all("Cache-Control", []):
        if any(directive.strip().lower() == "no-store" for directive in field.split(",")):
            raise _NoStore("CueMesh forbids storing this response")


@dataclass(frozen=True)
class SseEvent:
    """One server-sent event from a CueMesh session or AG-UI stream."""

    event: str | None
    data: Any
    event_id: str | None = None


class CueMeshClient:
    """Synchronous client for one CueMesh instance."""

    def __init__(self, base_url: str = "http://127.0.0.1:7474", *, token: str | None = None, timeout: float = 30.0) -> None:
        parsed = urlsplit(base_url)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment):
            raise ValueError("base_url must be an HTTP(S) service URL without credentials, query, or fragment")
        self.base_url = base_url.rstrip("/") + "/"
        self.token = token
        self.timeout = timeout
        # urllib normally forwards custom headers on redirects. Never forward an owner token.
        # Loopback is contacted directly: build_opener drops an empty ProxyHandler, so the
        # opener has no proxy support and an environment proxy never sees the owner token.
        self._opener = build_opener(*(ProxyHandler({}), _NoRedirect()) if _is_loopback(parsed.hostname)
                                    else (_NoRedirect(),))

    @classmethod
    def discover(cls, *, home: Path | None = None, token: str | None = None, timeout: float = 30.0) -> CueMeshClient:
        """Verify the selected home. Only an unconfigured client with no record probes port 7474."""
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
        allow_default = home is None and not os.environ.get("CUEMESH_HOME")
        for base, pid, instance in _discovery_records(root, allow_default=allow_default):
            try:
                runtime = probe(base, "runtime")
                if runtime.get("product") != "CueMesh" or runtime.get("api_version") != "v1":
                    continue
                if pid is not None:
                    status = probe(base, "daemon/status")
                    if status.get("pid") != pid:
                        continue
                    if instance and (status.get("instance_id") != instance or runtime.get("instance_id", instance) != instance):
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
        max_bytes: int | None = None,
        for_cache: bool = False,
    ) -> Any:
        """Call a JSON endpoint. `for_cache` rejects an explicit no-store response."""

        result, _, _ = self._exchange(method, path, body=body, query=query, accept=accept,
                                      if_match=if_match, idempotency_key=idempotency_key, max_bytes=max_bytes, for_cache=for_cache)
        return result

    def _url(self, path: str, query: Mapping[str, Any] | None) -> str:
        if path.startswith("//") or urlsplit(path.lstrip("/")).scheme or "\\" in path:
            raise ValueError("path must be service-relative")
        url = self.base_url + path.lstrip("/")
        if query:
            encoded = urlencode([(key, value) for key, value in query.items() if value is not None])
            if encoded:
                url += "?" + encoded
        return url

    def _exchange(
        self, method: str, path: str, *, body: Mapping[str, Any] | list[Any] | None = None,
        query: Mapping[str, Any] | None = None, accept: str = "application/json",
        if_match: int | None = None, if_none_match: str | None = None, idempotency_key: str | None = None,
        max_bytes: int | None = None, for_cache: bool = False,
        extra_headers: Mapping[str, str] | None = None,
    ) -> tuple[Any, int, str | None]:
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
            raise ValueError("max_bytes must be non-negative")
        url = self._url(path, query)
        payload = None
        headers = {"Accept": accept, **(extra_headers or {})}
        if if_match is not None:
            headers["If-Match"] = f'"{if_match}"'
        if if_none_match is not None:
            headers["If-None-Match"] = if_none_match
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
            headers["x-cuemesh-token"] = self.token
        if body is not None:
            payload = json.dumps(_jsonable(body), ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = Request(url, data=payload, headers=headers, method=method.upper())
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                if for_cache:
                    _check_cache_policy(response.headers)
                raw = response.read() if max_bytes is None else response.read(max_bytes + 1)
                if max_bytes is not None and len(raw) > max_bytes:
                    raise CueMeshError("CueMesh response exceeds size limit", status=response.status)
                return self._decode(raw, response.headers.get("Content-Type")), response.status, response.headers.get("ETag")
        except HTTPError as error:
            with error:
                if error.code == 304 and if_none_match is not None:
                    if for_cache:
                        _check_cache_policy(error.headers)
                    return None, 304, error.headers.get("ETag")
                # Preserve the status even when the error body is empty, HTML, or malformed.
                try:
                    payload = self._decode(error.read(65536), error.headers.get("Content-Type"))
                except (CueMeshError, UnicodeError, OSError):
                    payload = None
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

    def capabilities(self) -> Any:
        """Read the live machine-readable public capability inventory."""
        return self.request("GET", "/api/v1/capabilities")

    def mesh_nodes(self) -> Any:
        """List the local service and peers visible to this account."""
        return self.request("GET", "/api/v1/mesh/nodes")

    def mesh_dispatch(self, task: Mapping[str, Any]) -> Any:
        """Use expected_instance_id from mesh_nodes to reject a replaced service."""
        return self.request("POST", "/api/v1/mesh/dispatch", body=task)

    def mesh_batch(self, tasks: Iterable[Mapping[str, Any]]) -> Any:
        """Dispatch independent tasks and return their results in input order."""
        return self.request("POST", "/api/v1/mesh/dispatch/batch", body={"tasks": list(tasks)})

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

    def create_run(self, session_id: str, content: str, *, idempotency_key: str | None = None,
                   run_after: str | None = None) -> Any:
        body: dict[str, Any] = {"content": content}
        if run_after is not None:
            body["run_after"] = run_after
        return self.request(
            "POST", f"/api/v1/sessions/{session_id}/runs",
            body=body, idempotency_key=idempotency_key,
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

    # Zero-token script watchers: mount, run and trace deterministic local
    # scripts without occupying an agent lane or spending tokens.
    def watchers(self, agent_id: str) -> Any:
        return self.request("GET", f"/api/v1/personal/{quote(agent_id, safe='')}/watchers")

    def save_watcher(self, agent_id: str, *, name: str, command: str,
                     args: list[str] | None = None, schedule: str | None = None,
                     interval_seconds: int = 60, working_dir: str | None = None,
                     env: dict[str, str] | None = None, timeout_seconds: int = 30,
                     single_flight: bool = True, max_backoff_seconds: int = 600,
                     wake_agent: bool = False, enabled: bool = True,
                     watcher_id: str | None = None) -> Any:
        body: JsonObject = {
            "name": name, "command": command, "args": args or [], "schedule": schedule,
            "interval_seconds": interval_seconds, "working_dir": working_dir,
            "env": env or {}, "timeout_seconds": timeout_seconds,
            "single_flight": single_flight, "max_backoff_seconds": max_backoff_seconds,
            "wake_agent": wake_agent, "enabled": enabled,
        }
        if watcher_id:
            body["id"] = watcher_id
        return self.request("POST", f"/api/v1/personal/{quote(agent_id, safe='')}/watchers", body=body)

    def set_watcher_enabled(self, agent_id: str, watcher_id: str, enabled: bool) -> Any:
        return self.request(
            "PATCH",
            f"/api/v1/personal/{quote(agent_id, safe='')}/watchers/{quote(watcher_id, safe='')}",
            body={"enabled": enabled},
        )

    def delete_watcher(self, agent_id: str, watcher_id: str) -> Any:
        return self.request("DELETE", f"/api/v1/personal/{quote(agent_id, safe='')}/watchers/{quote(watcher_id, safe='')}")

    def run_watcher(self, agent_id: str, watcher_id: str) -> Any:
        return self.request("POST", f"/api/v1/personal/{quote(agent_id, safe='')}/watchers/{quote(watcher_id, safe='')}/run")

    def watcher_events(self, agent_id: str, watcher_id: str) -> Any:
        return self.request("GET", f"/api/v1/personal/{quote(agent_id, safe='')}/watchers/{quote(watcher_id, safe='')}/events")

    def validate_watcher_result(self, stdout: str) -> Any:
        return self.request("POST", "/api/v1/personal/watchers/validate", body={"stdout": stdout})

    def resume_snapshot(self, session_id: str) -> Any:
        """Read the last committed session checkpoint. This never starts or retries a run."""
        return self.request("GET", f"/api/v1/sessions/{quote(session_id, safe='')}/resume")

    def feed(self, *, agent_id: str | None = None, before: int | None = None, limit: int = 50) -> Any:
        """Read one newest-first page from the durable feed, without contacting its sources."""
        return self.request("GET", "/api/v1/feed", query={"agent_id": agent_id, "before": before, "limit": limit})

    def append_feed(self, *, source: str, event_key: str, kind: str, title: str,
                    body: str = "", agent_id: str | None = None, style: str | None = None) -> Any:
        payload = {"source": source, "event_key": event_key, "kind": kind, "title": title,
                   "body": body, "agent_id": agent_id}
        if style is not None:
            payload["style"] = style
        return self.request("POST", "/api/v1/feed", body=payload)

    def sync_status(self) -> Any:
        """Read this instance's hybrid-sync role, queue depth and last error. Never triggers a sync."""
        return self.request("GET", "/api/v1/sync/status")

    def sync_conflicts(self, *, open: bool | None = True) -> Any:
        return self.request("GET", "/api/v1/sync/conflicts",
                            query={"open": None if open is None else str(open).lower()})

    def resolve_sync_conflict(self, conflict_id: int | str, resolution: str) -> Any:
        if resolution not in ("keep_server", "keep_local", "acknowledge"):
            raise ValueError("resolution must be keep_server, keep_local or acknowledge")
        return self.request("POST", f"/api/v1/sync/conflicts/{quote(str(conflict_id), safe='')}",
                            body={"resolution": resolution})

    def subscriptions(self) -> Any:
        return self.request("GET", "/api/v1/subscriptions")

    def subscription(self, subscription_id: str, *, for_cache: bool = False) -> Any:
        return self.request("GET", f"/api/v1/subscriptions/{quote(subscription_id, safe='')}",
                            max_bytes=64 * 1024, for_cache=for_cache)

    def save_subscription(self, subscription_id: str, *, filter: Mapping[str, Any], view: str = "timeline",
                          label: str | None = None, active: bool = True, expected_revision: int | None = None) -> Any:
        body = {"filter": dict(filter), "view": view, "label": label, "active": active}
        if expected_revision is not None:
            body["expected_revision"] = expected_revision
        return self.request("PUT", f"/api/v1/subscriptions/{quote(subscription_id, safe='')}", body=body)

    def delete_subscription(self, subscription_id: str, *, revision: int) -> None:
        self.request("DELETE", f"/api/v1/subscriptions/{quote(subscription_id, safe='')}", query={"revision": revision})

    def subscription_history(self, subscription_id: str, *, before: str | None = None,
                             revision: int | None = None, limit: int = 50, for_cache: bool = False) -> Any:
        return self.request("GET", f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/history",
                            query={"before": before, "revision": revision, "limit": limit},
                            max_bytes=4 * 1024 * 1024, for_cache=for_cache)

    def subscription_events(self, subscription_id: str, consumer: str, *, after: str | None = None,
                            revision: int | None = None, limit: int = 50, for_cache: bool = False) -> Any:
        """Read one ascending page. A read offers events; it does not acknowledge them."""
        path = f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/consumers/{quote(consumer, safe='')}/events"
        return self.request("GET", path, query={"after": after, "revision": revision, "limit": limit},
                            max_bytes=4 * 1024 * 1024, for_cache=for_cache)

    def subscription_stream(self, subscription_id: str, consumer: str, *, revision: int,
                            after: str | None = None, last_event_id: str | None = None) -> Iterator[SseEvent]:
        """One SSE connection; never automatically reconnect or acknowledge received events."""
        path = f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/consumers/{quote(consumer, safe='')}/stream"
        yield from self._sse_request("GET", path, query={"revision": revision, "after": after},
                                     last_event_id=last_event_id)

    def bootstrap_subscription(self, subscription_id: str, consumer: str, *, revision: int, limit: int = 50) -> Any:
        """Owner only: deliberately seed an unused consumer at the current snapshot, skipping its backlog."""
        path = f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/consumers/{quote(consumer, safe='')}/bootstrap"
        return self.request("POST", path, body={"revision": revision, "limit": limit}, max_bytes=4 * 1024 * 1024)

    def subscription_checkpoint(self, subscription_id: str, consumer: str, *, revision: int | None = None) -> Any:
        path = f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/consumers/{quote(consumer, safe='')}/checkpoint"
        return self.request("GET", path, query={"revision": revision})

    def acknowledge_subscription(self, subscription_id: str, consumer: str, *, revision: int, seq: int) -> Any:
        path = f"/api/v1/subscriptions/{quote(subscription_id, safe='')}/consumers/{quote(consumer, safe='')}/checkpoint"
        return self.request("PUT", path, body={"revision": revision, "seq": seq})

    def remember(self, agent_id: str, content: str, *, source: str, event_key: str, priority: int = 0) -> Any:
        return self.request("POST", f"/api/v1/agents/{quote(agent_id, safe='')}/memory",
                            body={"source": source, "event_key": event_key, "content": content, "priority": priority})

    def hot_memories(self, agent_id: str, *, limit: int = 16) -> Any:
        return self.request("GET", f"/api/v1/agents/{quote(agent_id, safe='')}/memory/hot", query={"limit": limit})

    def _conditional_hot_memories(self, agent_id: str, limit: int, tag: str | None) -> tuple[Any, int, str | None]:
        return self._exchange("GET", f"/api/v1/agents/{quote(agent_id, safe='')}/memory/hot",
                              query={"limit": limit}, if_none_match=tag, max_bytes=1024 * 1024, for_cache=True)

    def forget_memory(self, agent_id: str, memory_id: int) -> None:
        self.request("DELETE", f"/api/v1/agents/{quote(agent_id, safe='')}/memory/{int(memory_id)}")

    def evolution(self, client_id: str, *, scope: str = "history") -> Any:
        """Read the active playbook and its retained versions."""
        return self.request("GET", f"/api/v1/contexts/{quote(client_id, safe='')}/evolution", query={"scope": scope})

    def evaluate_evolution(self, client_id: str, experiment: Mapping[str, Any], *, scope: str = "history") -> Any:
        """Evaluate a labelled experiment without changing the active policy."""
        return self.request("POST", f"/api/v1/contexts/{quote(client_id, safe='')}/evolution/evaluate",
                            query={"scope": scope}, body=experiment)

    def promote_evolution(
        self, client_id: str, experiment: Mapping[str, Any], *, revision: int, digest: str, scope: str = "history",
    ) -> Any:
        """Recheck the reviewed proposal and atomically install the matching result."""
        return self.request("POST", f"/api/v1/contexts/{quote(client_id, safe='')}/evolution/promote",
                            query={"scope": scope}, body={"experiment": experiment, "digest": digest}, if_match=revision)

    def rollback_evolution(self, client_id: str, *, revision: int, to: int, scope: str = "history") -> Any:
        return self.request("POST", f"/api/v1/contexts/{quote(client_id, safe='')}/evolution/rollback",
                            query={"scope": scope}, body={"revision": to}, if_match=revision)

    def suggest_skill(self, client_id: str, prompt: str) -> Any:
        """Return a reviewed guidance skill ID or null. Does not execute a run."""
        return self.request("POST", f"/api/v1/contexts/{quote(client_id, safe='')}/evolution/suggest",
                            query={"scope": "skills"}, body={"q": prompt})

    def evolution_evidence(
        self,
        *,
        agent_id: str | None = None,
        intent_tag: str | None = None,
        verified_only: bool | None = None,
    ) -> Any:
        """List stored secret-free execution evidence for this account."""
        return self.request(
            "GET",
            "/api/v1/evolution/evidence",
            query={
                "agentId": agent_id,
                "intentTag": intent_tag,
                "verifiedOnly": None if verified_only is None else str(verified_only).lower(),
            },
        )

    def record_evolution_evidence(
        self, evidence: Mapping[str, Any], *, ingest_curriculum: bool = False
    ) -> Any:
        """Record structured execution evidence (optionally ingesting failures into Curriculum)."""
        return self.request(
            "POST",
            "/api/v1/evolution/evidence",
            body={"evidence": evidence, "ingestCurriculum": ingest_curriculum},
        )

    def diagnose_evolution(self, evidence: list[Mapping[str, Any]] | None = None) -> Any:
        """Run Gear failure attribution and synthesize candidate StrategyEdits."""
        body: dict[str, Any] = {} if evidence is None else {"evidence": evidence}
        return self.request("POST", "/api/v1/evolution/diagnose", body=body)

    def evolution_strategies(self) -> Any:
        """Read the active promoted ExecutionPlaybook and its revision history."""
        return self.request("GET", "/api/v1/evolution/strategies")

    def evaluate_evolution_strategies(self, experiment: Mapping[str, Any]) -> Any:
        """Evaluate a strategy playbook experiment (GEPA + optional DarwinX fresh check)."""
        return self.request("POST", "/api/v1/evolution/strategies/evaluate", body=experiment)

    def promote_evolution_strategies(
        self, experiment: Mapping[str, Any], *, revision: int, digest: str
    ) -> Any:
        """Re-evaluate and atomically promote a reviewed ExecutionPlaybook revision."""
        return self.request(
            "POST",
            "/api/v1/evolution/strategies/promote",
            body={"experiment": experiment, "digest": digest},
            if_match=revision,
        )

    def rollback_evolution_strategies(self, *, revision: int, to: int) -> Any:
        """Roll back the active ExecutionPlaybook to a retained revision (0 = empty)."""
        return self.request(
            "POST",
            "/api/v1/evolution/strategies/rollback",
            body={"revision": to},
            if_match=revision,
        )

    def suggest_strategy(self, prompt: str) -> Any:
        """Match a prompt against the promoted ExecutionPlaybook without starting a run."""
        return self.request("POST", "/api/v1/evolution/strategies/suggest", body={"q": prompt})

    def evolution_curriculum(self) -> Any:
        """Inspect the failure-driven Curriculum regression suite and disjoint splits."""
        return self.request("GET", "/api/v1/evolution/curriculum")

    def ingest_evolution_curriculum(self, evidence: list[Mapping[str, Any]] | None = None) -> Any:
        """Ingest verified execution failures into the Curriculum suite."""
        body: dict[str, Any] = {} if evidence is None else {"evidence": evidence}
        return self.request("POST", "/api/v1/evolution/curriculum/ingest", body=body)

    def pass_evolution_curriculum(self, case_id: str) -> Any:
        """Record a verified regression pass for a Curriculum case."""
        return self.request("POST", f"/api/v1/evolution/curriculum/{quote(case_id, safe='')}/pass")

    def evolution_opro(self, *, top_k: int = 8) -> Any:
        """Read the score-ordered OPRO instruction optimization trajectory."""
        return self.request("GET", "/api/v1/evolution/opro", query={"topK": top_k})

    def record_evolution_opro(
        self,
        candidate: Mapping[str, Any],
        training: Mapping[str, Any],
        *,
        holdout: Mapping[str, Any] | None = None,
        failure_summary: str | None = None,
        config: Mapping[str, Any] | None = None,
    ) -> Any:
        """Record an evaluated instruction candidate into the OPRO trajectory."""
        body: dict[str, Any] = {"candidate": candidate, "training": training}
        if holdout is not None:
            body["holdout"] = holdout
        if failure_summary is not None:
            body["failureSummary"] = failure_summary
        if config is not None:
            body["config"] = config
        return self.request("POST", "/api/v1/evolution/opro/record", body=body)

    def screen_evolution_rrsi(
        self,
        baseline_ranks: list[str],
        candidate_ranks: Mapping[str, list[str]],
        *,
        config: Mapping[str, Any] | None = None,
    ) -> Any:
        """Screen candidate rank matrices via Gear RRSI (exact fallback for small suites)."""
        body: dict[str, Any] = {
            "baselineRanks": baseline_ranks,
            "candidateRanks": dict(candidate_ranks),
        }
        if config is not None:
            body["config"] = config
        return self.request("POST", "/api/v1/evolution/rrsi/screen", body=body)

    def verify_evolution_darwinx(self, payload: Mapping[str, Any]) -> Any:
        """Verify a candidate playbook on a disjoint fresh split via Gear DarwinX."""
        return self.request("POST", "/api/v1/evolution/darwinx/verify", body=payload)

    def harness_topology(self) -> Any:
        """Return the live Three-Role Seam and BGPD Harness topology."""
        return self.request("GET", "/api/v1/harness/topology")

    def harness_config(self) -> Any:
        """Return the resolved DSH layered plugin configuration dump."""
        return self.request("GET", "/api/v1/harness/config")

    def harness_plugins(self) -> Any:
        """List mounted Harness plugins and their active revision."""
        return self.request("GET", "/api/v1/harness/plugins")

    def toggle_harness_plugin(
        self, plugin_id: str, *, enabled: bool | None = None, config: Mapping[str, Any] | None = None
    ) -> Any:
        """Reversibly toggle or replace config (full-block) for a mounted Harness plugin."""
        body: dict[str, Any] = {}
        if enabled is not None:
            body["enabled"] = enabled
        if config is not None:
            body["config"] = dict(config)
        return self.request("PATCH", f"/api/v1/harness/plugins/{quote(plugin_id, safe='')}", body=body)

    def dcc_profiles(self) -> Any:
        """List declarative DCC capability profiles registered on this service."""
        return self.request("GET", "/api/v1/harness/dcc-profiles")

    def super_discover(self) -> Any:
        """Discover live agents, DCC instances, profiles, SEP-2640 skills, seams, and evolution status."""
        return self.request("GET", "/api/v1/super/discover")

    def delegate(
        self,
        goal: str,
        *,
        mode: str = "auto",
        agent_id: str | None = None,
        capabilities: list[str] | None = None,
        skill_ids: list[str] | None = None,
        context_refs: list[str] | None = None,
        dcc_target: Mapping[str, Any] | None = None,
        workers: list[Mapping[str, Any]] | None = None,
        session_id: str | None = None,
        use_evolution: bool | None = None,
        record_evidence: bool | None = None,
        intent_tag: str | None = None,
        budget: Mapping[str, Any] | None = None,
        wait: bool = True,
        caller: str | None = None,
        call_depth: int | None = None,
        call_chain: list[str] | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        """Delegate a goal to the CueMesh Super Agent (auto/fast/fanout/hyra + Gear evolution)."""
        body: dict[str, Any] = {"goal": goal, "mode": mode, "wait": wait, "source": "python-sdk"}
        if agent_id is not None:
            body["agent_id"] = agent_id
        if capabilities:
            body["capabilities"] = list(capabilities)
        if skill_ids:
            body["skill_ids"] = list(skill_ids)
        if context_refs:
            body["context_refs"] = list(context_refs)
        if dcc_target is not None:
            body["dcc_target"] = dict(dcc_target)
        if workers:
            body["workers"] = [dict(w) for w in workers]
        if session_id is not None:
            body["session_id"] = session_id
        if use_evolution is not None:
            body["use_evolution"] = use_evolution
        if record_evidence is not None:
            body["record_evidence"] = record_evidence
        if intent_tag is not None:
            body["intent_tag"] = intent_tag
        if budget is not None:
            body["budget"] = dict(budget)
        lineage: dict[str, Any] = {}
        if caller is not None:
            lineage["caller"] = caller
        if call_depth is not None:
            lineage["depth"] = call_depth
        if call_chain is not None:
            lineage["chain"] = list(call_chain)
        if lineage:
            body["call_lineage"] = lineage
        return self.request("POST", "/api/v1/super/runs", body=body, idempotency_key=idempotency_key)

    def super_run(self, super_run_id: str) -> Any:
        """Fetch the latest reconciled receipt for a SuperRun."""
        return self.request("GET", f"/api/v1/super/runs/{quote(super_run_id, safe='')}")

    def cancel_super_run(self, super_run_id: str) -> Any:
        """Cascade-cancel a SuperRun and its child runs."""
        return self.request("POST", f"/api/v1/super/runs/{quote(super_run_id, safe='')}/cancel")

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
        """WeCom WebSocket replies require the session of the latest inbound callback."""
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
        last_event_id: str | None = None,
    ) -> Iterator[SseEvent]:
        url = self._url(path, query)
        headers = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            headers["Last-Event-ID"] = last_event_id
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
            headers["x-cuemesh-token"] = self.token
        data = None
        if body is not None:
            data = json.dumps(_jsonable(body), ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        try:
            with self._opener.open(Request(url, data=data, headers=headers, method=method), timeout=self.timeout) as response:
                yield from _parse_sse(response)
        except HTTPError as error:
            with error:
                try:
                    payload = self._decode(error.read(65536), error.headers.get("Content-Type"))
                except (CueMeshError, UnicodeError, OSError):
                    payload = None
                raise CueMeshError(str(payload or error.reason), status=error.code, payload=payload) from error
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

    async def capabilities(self) -> Any:
        return await asyncio.to_thread(self._sync.capabilities)

    async def mesh_nodes(self) -> Any:
        return await asyncio.to_thread(self._sync.mesh_nodes)

    async def mesh_dispatch(self, task: Mapping[str, Any]) -> Any:
        return await asyncio.to_thread(self._sync.mesh_dispatch, task)

    async def mesh_batch(self, tasks: Iterable[Mapping[str, Any]]) -> Any:
        return await asyncio.to_thread(self._sync.mesh_batch, tasks)

    async def gateway(self) -> Any:
        return await asyncio.to_thread(self._sync.gateway)

    async def agents(self) -> Any:
        return await asyncio.to_thread(self._sync.agents)

    async def evolution(self, client_id: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.evolution, client_id, **kwargs)

    async def evaluate_evolution(self, client_id: str, experiment: Mapping[str, Any], **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.evaluate_evolution, client_id, experiment, **kwargs)

    async def promote_evolution(self, client_id: str, experiment: Mapping[str, Any], **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.promote_evolution, client_id, experiment, **kwargs)

    async def rollback_evolution(self, client_id: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.rollback_evolution, client_id, **kwargs)

    async def suggest_skill(self, client_id: str, prompt: str) -> Any:
        return await asyncio.to_thread(self._sync.suggest_skill, client_id, prompt)

    async def evolution_strategies(self) -> Any:
        return await asyncio.to_thread(self._sync.evolution_strategies)

    async def evaluate_evolution_strategies(self, experiment: Mapping[str, Any]) -> Any:
        return await asyncio.to_thread(self._sync.evaluate_evolution_strategies, experiment)

    async def promote_evolution_strategies(
        self, experiment: Mapping[str, Any], *, revision: int, digest: str
    ) -> Any:
        return await asyncio.to_thread(
            self._sync.promote_evolution_strategies, experiment, revision=revision, digest=digest
        )

    async def rollback_evolution_strategies(self, *, revision: int, to: int) -> Any:
        return await asyncio.to_thread(
            self._sync.rollback_evolution_strategies, revision=revision, to=to
        )

    async def suggest_strategy(self, prompt: str) -> Any:
        return await asyncio.to_thread(self._sync.suggest_strategy, prompt)

    async def diagnose_evolution(self, evidence: list[Mapping[str, Any]] | None = None) -> Any:
        return await asyncio.to_thread(self._sync.diagnose_evolution, evidence)

    async def evolution_curriculum(self) -> Any:
        return await asyncio.to_thread(self._sync.evolution_curriculum)

    async def evolution_opro(self, *, top_k: int = 8) -> Any:
        return await asyncio.to_thread(self._sync.evolution_opro, top_k=top_k)

    async def screen_evolution_rrsi(
        self, baseline_ranks: list[str], candidate_ranks: Mapping[str, list[str]], **kwargs: Any
    ) -> Any:
        return await asyncio.to_thread(
            self._sync.screen_evolution_rrsi, baseline_ranks, candidate_ranks, **kwargs
        )

    async def verify_evolution_darwinx(self, payload: Mapping[str, Any]) -> Any:
        return await asyncio.to_thread(self._sync.verify_evolution_darwinx, payload)

    async def harness_topology(self) -> Any:
        return await asyncio.to_thread(self._sync.harness_topology)

    async def super_discover(self) -> Any:
        return await asyncio.to_thread(self._sync.super_discover)

    async def delegate(self, goal: str, **kwargs: Any) -> Any:
        return await asyncio.to_thread(self._sync.delegate, goal, **kwargs)

    async def super_run(self, super_run_id: str) -> Any:
        return await asyncio.to_thread(self._sync.super_run, super_run_id)

    async def cancel_super_run(self, super_run_id: str) -> Any:
        return await asyncio.to_thread(self._sync.cancel_super_run, super_run_id)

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
