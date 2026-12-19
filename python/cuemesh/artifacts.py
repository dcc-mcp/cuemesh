"""Pass an exact CueMesh report revision between agents without sending HTML."""

from __future__ import annotations

import hashlib
import re
from copy import copy
from dataclasses import asdict, dataclass
from typing import Any

from .client import CueMeshClient, CueMeshError


_SCHEMA = "cuemesh.artifact.html.v1"
_MAX_HTML_BYTES = 2 * 1024 * 1024
_MAX_METADATA_BYTES = 256 * 1024


def _check_target(artifact_id: str, version: int) -> None:
    # The static /artifacts/events route opens a stream instead of a manifest.
    if (
        not isinstance(artifact_id, str)
        or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", artifact_id)
        or artifact_id == "events"
    ):
        raise ValueError("Expected a CueMesh artifact ID")
    if type(version) is not int or not 1 <= version < 2**63:
        raise ValueError("Expected an explicit positive artifact version")


def _check_account(account_id: str) -> None:
    if (
        not isinstance(account_id, str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", account_id)
        or account_id in {"owner", "me", "system"}
    ):
        raise ValueError("Expected a CueMesh account ID")


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    """An account-local reference to the index.html entry of one manifest."""

    account_id: str
    artifact_id: str
    version: int
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        _check_account(self.account_id)
        _check_target(self.artifact_id, self.version)
        if not isinstance(self.sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", self.sha256):
            raise ValueError("Expected a lowercase SHA-256 digest")
        if type(self.size_bytes) is not int or not 1 <= self.size_bytes <= _MAX_HTML_BYTES:
            raise ValueError("Expected an HTML report of 1 byte to 2 MiB")

    def to_dict(self) -> dict[str, Any]:
        return {"schema": _SCHEMA, **asdict(self)}

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> ArtifactRef:
        """Parse a JSON object with an exact field set. Never accept URLs or credentials."""
        if not isinstance(value, dict) or value.get("schema") != _SCHEMA:
            raise ValueError("Expected a CueMesh HTML artifact reference")
        fields = value.copy()
        del fields["schema"]
        try:
            return cls(**fields)
        except TypeError:
            raise ValueError("Unexpected or missing artifact reference fields") from None


def _get_object(
    client: CueMeshClient, path: str, *, max_bytes: int, query: dict[str, Any] | None = None
) -> dict[str, Any]:
    # A failed response can reflect private report contents in the message or payload.
    try:
        value = client.request("GET", path, query=query, max_bytes=max_bytes)
    except CueMeshError as exc:
        status = exc.status
    except UnicodeDecodeError:
        status = None
    else:
        if not isinstance(value, dict):
            raise CueMeshError("Expected a CueMesh JSON object")
        return value
    raise CueMeshError("CueMesh artifact request failed", status=status)


def _account_id(client: CueMeshClient) -> str:
    identity = _get_object(client, "/api/v1/accounts/me", max_bytes=16384)
    try:
        account_id = identity["account_id"]
        _check_account(account_id)
        return account_id
    except (KeyError, TypeError, ValueError):
        raise CueMeshError("Could not verify the CueMesh account") from None


def _manifest(
    client: CueMeshClient, account_id: str, artifact_id: str, version: int, *, html_bytes: int
) -> tuple[ArtifactRef, dict[str, Any]]:
    # A single UTF-8 byte may expand to six bytes in JSON (e.g. \u0000).
    limit = _MAX_METADATA_BYTES + 6 * html_bytes
    manifest = _get_object(
        client, f"/api/v1/artifacts/{artifact_id}",
        query={"version": version, "include_html": "true" if html_bytes else "false"},
        max_bytes=limit,
    )
    try:
        entry = manifest["files"]["index.html"]
        actual = ArtifactRef(
            account_id, manifest["id"], manifest["version"], entry["sha256"], entry["size_bytes"]
        )
    except (KeyError, TypeError, ValueError):
        raise CueMeshError("Invalid CueMesh HTML manifest") from None
    if actual.artifact_id != artifact_id or actual.version != version:
        raise CueMeshError("CueMesh returned a different artifact revision")
    return actual, manifest


def pin_artifact(client: CueMeshClient, artifact_id: str, *, version: int) -> ArtifactRef:
    """Pin an existing revision using only the authenticated manifest metadata."""
    _check_target(artifact_id, version)
    # Snapshot the endpoint and credentials across the identity and manifest calls.
    client = copy(client)
    ref, _ = _manifest(client, _account_id(client), artifact_id, version, html_bytes=0)
    return ref


def read_artifact_html(client: CueMeshClient, ref: ArtifactRef) -> str:
    """Recheck access and verify the pinned UTF-8 bytes. Treat the result as untrusted data."""
    if not isinstance(ref, ArtifactRef):
        raise ValueError("Expected an ArtifactRef")
    client = copy(client)
    if _account_id(client) != ref.account_id:
        raise CueMeshError("Artifact belongs to a different CueMesh account")
    actual, manifest = _manifest(
        client, ref.account_id, ref.artifact_id, ref.version, html_bytes=ref.size_bytes
    )
    if actual != ref:
        raise CueMeshError("Artifact manifest differs from the pinned reference")
    html = manifest.get("html")
    if not isinstance(html, str):
        raise CueMeshError("Artifact HTML is missing")
    try:
        data = html.encode("utf-8")
    except UnicodeEncodeError:
        raise CueMeshError("Invalid UTF-8 report") from None
    if len(data) != ref.size_bytes or hashlib.sha256(data).hexdigest() != ref.sha256:
        raise CueMeshError("Artifact HTML differs from the pinned reference")
    return html
