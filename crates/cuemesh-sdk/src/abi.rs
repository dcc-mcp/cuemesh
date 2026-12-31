//! C ABI shared-library surface for `cuemesh_sdk.dll` (`libcuemesh_sdk.dylib` / `.so`).
//!
//! Enables C, C++, Python (`ctypes`), Node.js (`koffi`), and C# hosts to embed
//! CueMesh directly in-process (or auto-attach to a warm resident daemon) with
//! zero `cuemesh.exe` sidecar dependency.

use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

use crate::{CuemeshEmbedded, EmbeddedConfig, ABI_MAJOR, ABI_MINOR, ABI_PATCH};

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct CuemeshAbiVersion {
    pub struct_size: u32,
    pub major: u16,
    pub minor: u16,
    pub patch: u16,
    pub reserved: u16,
}

/// Opaque handle owning a dedicated Tokio runtime + embedded/attached CueMesh handle.
pub struct CuemeshHandle {
    rt: tokio::runtime::Runtime,
    embedded: Option<CuemeshEmbedded>,
    http: reqwest::Client,
}

fn cstr_to_str<'a>(ptr: *const c_char) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Ok("");
    }
    // SAFETY: caller passes a valid NUL-terminated UTF-8 string.
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| format!("invalid UTF-8: {e}"))
}

fn into_c_string(text: String) -> *mut c_char {
    match CString::new(text) {
        Ok(c) => c.into_raw(),
        Err(_) => CString::new(r#"{"error":"interior nul byte"}"#)
            .expect("static JSON")
            .into_raw(),
    }
}

fn write_out(slot: *mut *mut c_char, text: String) {
    if !slot.is_null() {
        // SAFETY: caller supplied a writable out pointer.
        unsafe {
            *slot = into_c_string(text);
        }
    }
}

fn clear_out(slot: *mut *mut c_char) {
    if !slot.is_null() {
        // SAFETY: caller supplied a writable out pointer.
        unsafe {
            *slot = ptr::null_mut();
        }
    }
}

/// Query the runtime C ABI version of `cuemesh_sdk`.
///
/// # Safety
/// `out_version` must point to a writable `CuemeshAbiVersion`.
#[no_mangle]
pub unsafe extern "C" fn cuemesh_abi_version_v1(out_version: *mut CuemeshAbiVersion) -> i32 {
    if out_version.is_null() {
        return -1;
    }
    *out_version = CuemeshAbiVersion {
        struct_size: std::mem::size_of::<CuemeshAbiVersion>() as u32,
        major: ABI_MAJOR,
        minor: ABI_MINOR,
        patch: ABI_PATCH,
        reserved: 0,
    };
    0
}

/// Free a string returned by any `cuemesh_*` C ABI function.
///
/// # Safety
/// `ptr` must be null or previously returned by this library.
#[no_mangle]
pub unsafe extern "C" fn cuemesh_free_string_v1(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(CString::from_raw(ptr));
    }
}

/// Attach to a live resident `cuemesh` warm daemon or start an in-process
/// embedded `cuemesh-server`. Returns an opaque handle (free via `cuemesh_stop_v1`).
///
/// # Safety
/// `config_json` may be null/empty or a valid NUL-terminated UTF-8 JSON string.
#[no_mangle]
pub unsafe extern "C" fn cuemesh_start_or_attach_v1(
    config_json: *const c_char,
    out_endpoint_json: *mut *mut c_char,
    out_error_json: *mut *mut c_char,
) -> *mut CuemeshHandle {
    clear_out(out_endpoint_json);
    clear_out(out_error_json);

    let res = catch_unwind(AssertUnwindSafe(|| -> Result<CuemeshHandle, String> {
        let raw = cstr_to_str(config_json)?;
        let cfg: EmbeddedConfig = if raw.trim().is_empty() {
            EmbeddedConfig::default()
        } else {
            serde_json::from_str(raw).map_err(|e| format!("invalid EmbeddedConfig JSON: {e}"))?
        };
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("create tokio runtime: {e}"))?;
        let timeout_secs = cfg.http_timeout_secs.unwrap_or(300).max(1);
        let embedded = rt.block_on(CuemeshEmbedded::attach_or_start(cfg))?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(timeout_secs))
            .build()
            .map_err(|e| format!("create loopback http client: {e}"))?;
        Ok(CuemeshHandle {
            rt,
            embedded: Some(embedded),
            http,
        })
    }));

    match res {
        Ok(Ok(handle)) => {
            if let Some(ep) = handle.embedded.as_ref().map(CuemeshEmbedded::endpoint) {
                let json = serde_json::to_string(ep).unwrap_or_else(|_| "{}".into());
                write_out(out_endpoint_json, json);
            }
            Box::into_raw(Box::new(handle))
        }
        Ok(Err(err)) => {
            write_out(
                out_error_json,
                serde_json::json!({ "error": err }).to_string(),
            );
            ptr::null_mut()
        }
        Err(_) => {
            write_out(
                out_error_json,
                serde_json::json!({ "error": "panic inside cuemesh_start_or_attach_v1" })
                    .to_string(),
            );
            ptr::null_mut()
        }
    }
}

/// Return the active endpoint metadata JSON (`url`, `bind`, `token`, `mode`, `instance_id`).
///
/// # Safety
/// `handle` must be a live handle returned by `cuemesh_start_or_attach_v1`.
#[no_mangle]
pub unsafe extern "C" fn cuemesh_endpoint_json_v1(handle: *const CuemeshHandle) -> *mut c_char {
    if handle.is_null() {
        return ptr::null_mut();
    }
    let Some(ep) = (*handle).embedded.as_ref().map(CuemeshEmbedded::endpoint) else {
        return ptr::null_mut();
    };
    into_c_string(serde_json::to_string(ep).unwrap_or_else(|_| "{}".into()))
}

/// Execute an authenticated loopback HTTP API request (`GET`/`POST`/`PUT`/`DELETE`)
/// against the embedded or attached CueMesh instance without requiring an external
/// HTTP client in C/C++/Python/Node callers.
///
/// Returns HTTP status code (e.g. `200`) on completion, or a negative error code.
///
/// # Safety
/// `handle` must be live; strings must be valid NUL-terminated UTF-8 (`body_json` may be null).
#[no_mangle]
pub unsafe extern "C" fn cuemesh_http_request_v1(
    handle: *const CuemeshHandle,
    method: *const c_char,
    path: *const c_char,
    body_json: *const c_char,
    out_response_body: *mut *mut c_char,
    out_error_json: *mut *mut c_char,
) -> i32 {
    clear_out(out_response_body);
    clear_out(out_error_json);
    if handle.is_null() {
        write_out(out_error_json, r#"{"error":"null handle"}"#.into());
        return -1;
    }

    let res = catch_unwind(AssertUnwindSafe(|| -> Result<(i32, String), String> {
        let h = &*handle;
        let ep = h
            .embedded
            .as_ref()
            .ok_or_else(|| "cuemesh handle already stopped".to_owned())?
            .endpoint();
        let method_s = cstr_to_str(method)?.trim().to_ascii_uppercase();
        let path_s = cstr_to_str(path)?.trim();
        if !path_s.starts_with('/') {
            return Err("path must start with '/'".into());
        }
        let body_s = cstr_to_str(body_json)?;
        let req_method = reqwest::Method::from_bytes(method_s.as_bytes())
            .map_err(|e| format!("invalid HTTP method `{method_s}`: {e}"))?;
        let url = format!("{}{}", ep.url, path_s);
        let token = ep.token.clone();
        let body_opt = (!body_s.is_empty()).then(|| body_s.to_owned());

        h.rt.block_on(async move {
            let mut req = h.http.request(req_method, &url);
            if !token.is_empty() {
                req = req.bearer_auth(&token);
            }
            if let Some(body) = body_opt {
                req = req
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| format!("http request failed: {e}"))?;
            let status = i32::from(resp.status().as_u16());
            let text = resp
                .text()
                .await
                .map_err(|e| format!("read response body: {e}"))?;
            Ok((status, text))
        })
    }));

    match res {
        Ok(Ok((status, body))) => {
            write_out(out_response_body, body);
            status
        }
        Ok(Err(err)) => {
            write_out(
                out_error_json,
                serde_json::json!({ "error": err }).to_string(),
            );
            -2
        }
        Err(_) => {
            write_out(
                out_error_json,
                serde_json::json!({ "error": "panic inside cuemesh_http_request_v1" }).to_string(),
            );
            -3
        }
    }
}

/// Gracefully shut down the embedded CueMesh server (or detach from warm daemon)
/// and release `handle`.
///
/// # Safety
/// `handle` must be null or a live pointer from `cuemesh_start_or_attach_v1`.
#[no_mangle]
pub unsafe extern "C" fn cuemesh_stop_v1(handle: *mut CuemeshHandle) {
    if handle.is_null() {
        return;
    }
    let mut boxed = Box::from_raw(handle);
    if let Some(embedded) = boxed.embedded.take() {
        boxed.rt.block_on(embedded.shutdown());
    }
}
