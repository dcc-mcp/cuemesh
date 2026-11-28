"""Tencent iLink transport for the optional CueMesh personal WeChat bridge."""

from __future__ import annotations

import base64
import json
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

QR_BASE = "https://ilinkai.weixin.qq.com"
CHANNEL_VERSION = "3.0.0"
CLIENT_VERSION = str(3 << 16)


class ILinkError(RuntimeError):
    def __init__(self, message: str, *, expired: bool = False, retryable: bool = False) -> None:
        super().__init__(message)
        self.expired = expired
        self.retryable = retryable


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Account:
    bot_id: str
    owner_id: str
    base_url: str
    token: str = field(repr=False)


def trusted_base(url: str) -> str:
    try:
        parsed = urlsplit(url)
        host = parsed.hostname or ""
        port = parsed.port
    except ValueError:
        raise ILinkError("Invalid iLink service endpoint") from None
    if (
        parsed.scheme != "https"
        or not host.endswith(".weixin.qq.com")
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ILinkError("Untrusted iLink service endpoint")
    return f"https://{host}"


class ILink:
    def __init__(self, base_url: str = QR_BASE, *, token: str = "") -> None:
        self.base_url = trusted_base(base_url)
        self.token = token
        self.opener = build_opener(_NoRedirect())

    def request(
        self,
        endpoint: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, str] | None = None,
        timeout: float = 15,
    ) -> dict[str, Any]:
        headers = {
            "iLink-App-Id": "bot",
            "iLink-App-ClientVersion": CLIENT_VERSION,
        }
        if body is not None:
            headers.update({
                "Content-Type": "application/json",
                "AuthorizationType": "ilink_bot_token",
                "X-WECHAT-UIN": base64.b64encode(str(secrets.randbits(32)).encode()).decode(),
            })
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        url = f"{self.base_url}/ilink/bot/{endpoint}"
        if query:
            url += "?" + urlencode(query)
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        try:
            with self.opener.open(Request(url, data=data, headers=headers), timeout=timeout) as response:
                result = json.load(response)
        except HTTPError as error:
            status = error.code
            error.close()
            raise ILinkError(f"iLink {endpoint} returned HTTP {status}") from None
        except (URLError, OSError):
            raise ILinkError(f"iLink {endpoint} request failed", retryable=True) from None
        except (UnicodeError, ValueError):
            raise ILinkError(f"iLink {endpoint} returned an invalid response") from None
        if not isinstance(result, dict):
            raise ILinkError(f"iLink {endpoint} returned an invalid response")
        for key in ("ret", "errcode"):
            code = result.get(key)
            if code not in (None, 0):
                safe_code = code if isinstance(code, int) else "unknown"
                raise ILinkError(f"iLink {endpoint} returned error {safe_code}", expired=code == -14)
        return result

    def post(self, endpoint: str, payload: dict[str, Any], *, timeout: float = 15) -> dict[str, Any]:
        return self.request(
            endpoint,
            body={**payload, "base_info": {"channel_version": CHANNEL_VERSION}},
            timeout=timeout,
        )


def authorize(
    show_qr: Callable[[str], None],
    read_pin: Callable[[], str],
    *,
    timeout: float = 300,
) -> Account:
    ilink = ILink()
    qr = ilink.request("get_bot_qrcode", body={"local_token_list": []}, query={"bot_type": "3"})
    qr_id, qr_content = qr.get("qrcode"), qr.get("qrcode_img_content")
    if not isinstance(qr_id, str) or not qr_id or not isinstance(qr_content, str) or not qr_content:
        raise ILinkError("iLink did not return a pairing QR code")
    show_qr(qr_content)

    deadline = time.monotonic() + timeout
    verify_code = ""
    while (remaining := deadline - time.monotonic()) > 0:
        query = {"qrcode": qr_id}
        if verify_code:
            query["verify_code"] = verify_code
        try:
            status = ilink.request("get_qrcode_status", query=query, timeout=min(35, remaining))
        except ILinkError as error:
            if not error.retryable:
                raise
            time.sleep(min(1, max(0, deadline - time.monotonic())))
            continue
        phase = status.get("status")
        if phase == "confirmed":
            bot_id, owner_id, token = (status.get(key) for key in ("ilink_bot_id", "ilink_user_id", "bot_token"))
            if not all(isinstance(value, str) and value for value in (bot_id, owner_id, token)):
                raise ILinkError("iLink authorization did not return account credentials")
            return Account(bot_id, owner_id, trusted_base(status.get("baseurl") or ilink.base_url), token)
        if phase == "scaned_but_redirect":
            host = status.get("redirect_host")
            if not isinstance(host, str) or not host:
                raise ILinkError("iLink did not return a pairing redirect host")
            ilink = ILink(f"https://{host}")
        elif phase in {"need_verifycode", "confirmed_but_need_verifycode"}:
            verify_code = read_pin().strip()
            if not verify_code.isascii() or not verify_code.isdecimal():
                raise ILinkError("Enter the digits shown in WeChat to verify pairing")
        elif phase in {"wait", "scaned"}:
            verify_code = ""
            time.sleep(0.5)
        else:
            reasons = {
                "expired": "The WeChat pairing QR code expired",
                "verify_code_blocked": "WeChat blocked further verification attempts",
                "binded_redirect": "WeChat reported an existing binding",
            }
            raise ILinkError(reasons.get(phase, "iLink returned an unknown pairing state"))
    raise ILinkError("WeChat pairing timed out")
