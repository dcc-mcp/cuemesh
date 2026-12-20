"""DCC Buddy Voice bridge for a trusted host's final transcripts.

The host owns dictation, playback and the explicit choice of a live DCC.
This module never opens a microphone, grants an approval or injects input.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from .client import CueMeshClient, CueMeshError, _is_loopback


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}", value):
        raise ValueError("Expected a bounded identifier")
    return value


def _transcript(text: str) -> str:
    if not isinstance(text, str) or not text.strip() or len(text.encode("utf-8")) > 16384:
        raise ValueError("Expected a nonempty final transcript of at most 16 KiB")
    return text


def _object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise CueMeshError("Invalid voice receipt")
    return value


@dataclass(frozen=True)
class VoiceReply:
    """Only a confirmed terminal reply has text for the host to read aloud."""

    status: str
    run_id: str
    text: str | None = field(default=None, repr=False)
    reason: str | None = None


@dataclass(frozen=True)
class DccVoiceSession:
    """One conversation bound to a host-selected DCC process and instance."""

    client: CueMeshClient = field(repr=False)
    session_id: str
    app: str
    pid: int
    instance_id: str

    def __post_init__(self) -> None:
        _identifier(self.session_id)
        _identifier(self.instance_id)
        if self.app not in {"blender", "maya", "3dsmax", "unreal"}:
            raise ValueError("Unsupported DCC host")
        if type(self.pid) is not int or not 0 < self.pid < 2**32:
            raise ValueError("Expected a native host PID")
        url = urlsplit(self.client.base_url)
        if not _is_loopback(url.hostname or ""):
            raise ValueError("Voice sessions require the local CueMesh service")

    def _check_target(self, context: Any) -> None:
        ctx = _object(context)
        attrs = _object(ctx.get("attrs"))
        if (ctx.get("kind") != "dcc" or ctx.get("app") != self.app
                or attrs.get("gateway_session") != self.instance_id
                or attrs.get("dcc_lock") != self.instance_id
                or type(attrs.get("pid")) is not int or attrs["pid"] != self.pid):
            raise CueMeshError("DCC target changed. Select the live instance again.")

    def _refresh(self) -> None:
        self._check_target(self.client.request(
            "GET", "/api/v1/dcc/context", query={"app": self.app, "pid": self.pid}, max_bytes=65536,
        ))

    def start(self, text: str, *, utterance_id: str, provider: str, locale: str) -> VoiceTask:
        """Submit one final utterance. Reuse its ID only for identical redelivery."""
        speech = {"source": "stt", "utterance_id": _identifier(utterance_id),
                  "provider": _identifier(provider), "locale": _identifier(locale)}
        content = _transcript(text)
        self._refresh()
        # Keep capture timestamps, file paths and changing labels out of both
        # the payload and its idempotency fingerprint.
        context = {"kind": "dcc", "app": self.app, "attrs": {
            "gateway_session": self.instance_id, "dcc_lock": self.instance_id, "pid": self.pid,
            "input_modality": "voice_dictation", "speech": speech,
        }}
        run = _object(self.client.request(
            "POST", f"/api/v1/sessions/{self.session_id}/runs",
            body={"content": content, "context": context, "options": {"permission_mode": "read-only"}},
            idempotency_key=f"voice:{utterance_id}", max_bytes=65536,
        ))
        task = VoiceTask(self, _identifier(run.get("id")))
        task._verify(run)
        return task


@dataclass(frozen=True)
class VoiceTask:
    """An immutable handle. A queued correction supersedes the original answer."""

    session: DccVoiceSession
    run_id: str

    def __post_init__(self) -> None:
        _identifier(self.run_id)

    def _verify(self, run: dict[str, Any]) -> None:
        if run.get("id") != self.run_id or run.get("session_id") != self.session.session_id:
            raise CueMeshError("Unexpected voice run or session")
        self.session._check_target(run.get("context"))
        if _object(run.get("options")).get("permission_mode") != "read-only":
            raise CueMeshError("The run did not confirm read-only mode")

    def _run(self) -> dict[str, Any]:
        run = _object(self.session.client.request("GET", f"/api/v1/runs/{self.run_id}", max_bytes=1048576))
        self._verify(run)
        return run

    def correct(self, text: str, *, utterance_id: str) -> VoiceCorrection:
        """Address only this run. Never cancel or create a replacement on refusal."""
        correction = VoiceCorrection(self, _identifier(utterance_id), _transcript(text))
        self._run()
        self.session._refresh()
        correction._refresh()
        return correction

    def poll(self) -> VoiceReply:
        return self._reply(self._run())

    def _reply(self, run: dict[str, Any]) -> VoiceReply:
        if run.get("needs_reconciliation") or run.get("original_outcome_unconfirmed"):
            return VoiceReply("unconfirmed", self.run_id)
        status = run.get("status")
        if status not in {"queued", "running", "retry_wait", "cancel_requested", "failed", "cancelled", "completed"}:
            raise CueMeshError("Unexpected voice run status")
        if status != "completed":
            return VoiceReply(status, self.run_id)
        text = run.get("output")
        if not isinstance(text, str) or not text.strip():
            return VoiceReply("no_reply", self.run_id)
        return VoiceReply(status, self.run_id, text)


@dataclass
class VoiceCorrection:
    """Resolve live delivery or its durable next turn without reading unrelated chat."""

    task: VoiceTask
    utterance_id: str
    _text: str = field(repr=False)
    outcome: str = field(init=False, default="queued")
    _reason: str | None = field(init=False, default=None)
    _input_id: str | None = field(init=False, default=None)
    _next: VoiceTask | None = field(init=False, default=None)

    def _refresh(self) -> None:
        client = self.task.session.client
        data = _object(client.request(
            "POST", f"/api/v1/runs/{self.task.run_id}/inputs",
            body={"content": self._text, "idempotency_key": f"voice:{self.utterance_id}"},
            max_bytes=65536,
        ))
        outcome = data.get("outcome")
        if data.get("run_id") != self.task.run_id or outcome not in {"steered", "queued", "refused"}:
            raise CueMeshError("Unexpected correction receipt")
        if outcome != "refused":
            incoming = _identifier(data.get("input_id"))
            if self._input_id and incoming != self._input_id:
                raise CueMeshError("Correction identity changed")
            self._input_id = incoming
            if data.get("next_run_id") is not None:
                if outcome != "queued":
                    raise CueMeshError("Ambiguous correction receipt")
                self._next = VoiceTask(self.task.session, _identifier(data["next_run_id"]))
        self.outcome = outcome
        self._reason = data.get("reason")

    def poll(self) -> VoiceReply:
        if self.outcome == "queued" and self._next is None:
            run = self.task._run()
            if run.get("needs_reconciliation") or run["status"] == "cancelled":
                return self.task._reply(run)
            if run["status"] in {"completed", "failed"}:
                # The same input key retrieves its durable receipt even after completion.
                self._refresh()
        if self._next is not None:
            run = self._next._run()
            attrs = run["context"]["attrs"]
            if attrs.get("parent_run_id") != self.task.run_id or attrs.get("steer_input_id") != self._input_id:
                raise CueMeshError("Correction belongs to a different turn")
            return self._next._reply(run)
        if self.outcome == "steered":
            return self.task.poll()
        return VoiceReply(self.outcome, self.task.run_id, reason=self._reason)
