"""Zero-sidecar Python SDK for CueMesh backed by `cuemesh_sdk.dll`."""

from __future__ import annotations

import ctypes
import json
import os
import sys
import threading
from pathlib import Path
from typing import Any, Optional, Tuple


class _CuemeshAbiVersion(ctypes.Structure):
    _fields_ = [
        ("struct_size", ctypes.c_uint32),
        ("major", ctypes.c_uint16),
        ("minor", ctypes.c_uint16),
        ("patch", ctypes.c_uint16),
        ("reserved", ctypes.c_uint16),
    ]


def _default_lib_name() -> str:
    if sys.platform.startswith("win"):
        return "cuemesh_sdk.dll"
    if sys.platform == "darwin":
        return "libcuemesh_sdk.dylib"
    return "libcuemesh_sdk.so"


def load_library(path: Optional[str | os.PathLike[str]] = None) -> ctypes.CDLL:
    lib_path = str(path) if path else os.environ.get("CUEMESH_SDK_LIB", _default_lib_name())
    lib = ctypes.CDLL(lib_path)
    lib.cuemesh_abi_version_v1.argtypes = [ctypes.POINTER(_CuemeshAbiVersion)]
    lib.cuemesh_abi_version_v1.restype = ctypes.c_int32
    lib.cuemesh_free_string_v1.argtypes = [ctypes.c_void_p]
    lib.cuemesh_free_string_v1.restype = None
    lib.cuemesh_start_or_attach_v1.argtypes = [
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.cuemesh_start_or_attach_v1.restype = ctypes.c_void_p
    lib.cuemesh_endpoint_json_v1.argtypes = [ctypes.c_void_p]
    lib.cuemesh_endpoint_json_v1.restype = ctypes.c_void_p
    lib.cuemesh_http_request_v1.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.cuemesh_http_request_v1.restype = ctypes.c_int32
    lib.cuemesh_stop_v1.argtypes = [ctypes.c_void_p]
    lib.cuemesh_stop_v1.restype = None
    return lib


def _take_c_str(lib: ctypes.CDLL, ptr_val: ctypes.c_void_p) -> str:
    if not ptr_val or not ptr_val.value:
        return ""
    try:
        return ctypes.cast(ptr_val, ctypes.c_char_p).value.decode("utf-8", errors="replace")
    finally:
        lib.cuemesh_free_string_v1(ptr_val)


class CuemeshClient:
    """Embedded or warm-daemon CueMesh client loaded directly from `cuemesh_sdk.dll`."""

    def __init__(
        self,
        config: Optional[dict[str, Any]] = None,
        *,
        lib_path: Optional[str | os.PathLike[str]] = None,
    ) -> None:
        self._lib = load_library(lib_path)
        cfg_bytes = json.dumps(config or {}).encode("utf-8")
        ep_ptr = ctypes.c_void_p()
        err_ptr = ctypes.c_void_p()
        self._handle = self._lib.cuemesh_start_or_attach_v1(
            cfg_bytes, ctypes.byref(ep_ptr), ctypes.byref(err_ptr)
        )
        err = _take_c_str(self._lib, err_ptr)
        ep_raw = _take_c_str(self._lib, ep_ptr)
        if not self._handle:
            raise RuntimeError(err or "failed to start embedded cuemesh")
        self._lock = threading.Condition()
        self._closing = False
        self._active_requests = 0
        self.endpoint: dict[str, Any] = json.loads(ep_raw) if ep_raw else {}

    def abi_version(self) -> Tuple[int, int, int]:
        ver = _CuemeshAbiVersion()
        if self._lib.cuemesh_abi_version_v1(ctypes.byref(ver)) != 0:
            raise RuntimeError("failed to read cuemesh ABI version")
        return (ver.major, ver.minor, ver.patch)

    def request(
        self, method: str, path: str, body: Optional[dict[str, Any]] = None
    ) -> Tuple[int, str]:
        with self._lock:
            if self._closing or not self._handle:
                raise RuntimeError("cuemesh client is closed")
            handle = self._handle
            self._active_requests += 1
        try:
            body_bytes = json.dumps(body).encode("utf-8") if body is not None else None
            resp_ptr = ctypes.c_void_p()
            err_ptr = ctypes.c_void_p()
            status = self._lib.cuemesh_http_request_v1(
                handle,
                method.encode("utf-8"),
                path.encode("utf-8"),
                body_bytes,
                ctypes.byref(resp_ptr),
                ctypes.byref(err_ptr),
            )
            err = _take_c_str(self._lib, err_ptr)
            resp = _take_c_str(self._lib, resp_ptr)
            if status < 0:
                raise RuntimeError(err or f"cuemesh request failed (rc={status})")
            return status, resp
        finally:
            with self._lock:
                self._active_requests -= 1
                if self._active_requests == 0:
                    self._lock.notify_all()

    def close(self) -> None:
        with self._lock:
            if getattr(self, "_closing", False) or not getattr(self, "_handle", None):
                return
            self._closing = True
            try:
                while self._active_requests > 0:
                    self._lock.wait()
            except BaseException:
                self._closing = False
                raise
            handle = self._handle
            self._handle = None
        self._lib.cuemesh_stop_v1(handle)

    def __enter__(self) -> "CuemeshClient":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
