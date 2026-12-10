//! Sandboxed Magpie-compatible page capability runtime (`window.cuemesh.use` &
//! `window.claude.use` drop-in compatibility) with opaque-origin iframe isolation
//! and HMAC-SHA256 scoped capability tokens.

use super::types::ArtifactCapabilities;
use chrono::Utc;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use uuid::Uuid;

const CAP_TOKEN_TTL_SECS: i64 = 6 * 60 * 60;

fn cap_token_payload(account_id: &str, artifact_id: &str, version: i64, expiry: i64) -> String {
    format!("{account_id}:{artifact_id}:{version}:{expiry}")
}

fn cap_token_mac(secret: Uuid, payload: &str) -> Vec<u8> {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("UUID is valid HMAC key");
    mac.update(b"cuemesh-artifact-cap-v2:");
    mac.update(payload.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Sign a capability token strictly scoped to `(account_id, artifact_id, version)`
/// so an untrusted `<iframe sandbox="allow-scripts">` page running in an opaque
/// `null` origin can invoke ONLY its declared capabilities, never touch
/// `/api/v1/*` management endpoints or read `HttpOnly` host cookies, and never
/// be replayed against a different account.
///
/// The HMAC key must be the account's derived key
/// (`accounts::derive_capability_key`), never the process master key.
pub fn mint_capability_token(
    secret: Uuid,
    account_id: &str,
    artifact_id: &str,
    version: i64,
) -> String {
    let expiry = Utc::now().timestamp() + CAP_TOKEN_TTL_SECS;
    let payload = cap_token_payload(account_id, artifact_id, version, expiry);
    let sig = hex::encode(cap_token_mac(secret, &payload));
    format!("{account_id}.{artifact_id}.{version}.{expiry}.{sig}")
}

/// Verify a scoped capability token and return `(artifact_id, version)` on match.
///
/// The token must name `expected_account` and `expected_id`, and its signature
/// must verify under that account's derived key.
pub fn verify_capability_token(
    secret: Uuid,
    token: &str,
    expected_account: &str,
    expected_id: &str,
) -> Option<(String, i64)> {
    let mut parts = token.trim().splitn(5, '.');
    let account = parts.next()?;
    let id = parts.next()?;
    let ver_str = parts.next()?;
    let exp_str = parts.next()?;
    let sig_hex = parts.next()?;

    if account != expected_account || id != expected_id {
        return None;
    }
    let version = ver_str.parse::<i64>().ok()?;
    let expiry = exp_str.parse::<i64>().ok()?;
    if expiry <= Utc::now().timestamp() {
        return None;
    }

    let provided = hex::decode(sig_hex).ok()?;
    let expected = cap_token_mac(secret, &cap_token_payload(account, id, version, expiry));
    if provided.len() == expected.len() && bool::from(provided.ct_eq(&expected)) {
        Some((id.to_string(), version))
    } else {
        None
    }
}

/// Read the account segment of a presented capability token without verifying
/// it. Only used to route a sandboxed artifact request to the right account
/// scope; the handler still verifies the HMAC with that account's key.
pub fn peek_capability_token_account(token: &str) -> Option<&str> {
    token.trim().split('.').next().filter(|s| !s.is_empty())
}

/// Inject the bootstrap `<base>` and Magpie-compatible `cuemesh.use` / `claude.use`
/// runtime script into an artifact HTML document before placing it inside an
/// origin-isolated `sandbox="allow-scripts allow-forms allow-downloads"` iframe.
pub fn inject_runtime_into_html(
    raw_html: &str,
    host_origin: &str,
    artifact_id: &str,
    version: i64,
    capabilities: &ArtifactCapabilities,
    cap_token: &str,
) -> String {
    let caps_json = serde_json::to_string(capabilities).unwrap_or_else(|_| "{}".to_string());
    let origin = host_origin.trim_end_matches('/');
    let base_href = format!("{origin}/a/{artifact_id}/v/{version}/");
    let config_json = serde_json::json!({
        "origin": origin,
        "artifactId": artifact_id,
        "version": version,
        "capabilities": serde_json::from_str::<serde_json::Value>(&caps_json).unwrap_or_default(),
        "token": cap_token,
    })
    .to_string()
    .replace("</", "<\\/");

    let bootstrap = format!(
        r#"<base href="{base_href}">
<script>window.__CUEMESH_ARTIFACT_BOOT__ = {config_json};</script>
<script src="{origin}/_cuemesh/runtime.js"></script>"#
    );

    let lower = raw_html.to_ascii_lowercase();
    if let Some(head_idx) = lower.find("<head>") {
        let insert_at = head_idx + "<head>".len();
        format!(
            "{}{bootstrap}{}",
            &raw_html[..insert_at],
            &raw_html[insert_at..]
        )
    } else if let Some(html_idx) = lower.find("<html") {
        if let Some(rel_close) = raw_html[html_idx..].find('>') {
            let insert_at = html_idx + rel_close + 1;
            format!(
                "{}<head>{bootstrap}</head>{}",
                &raw_html[..insert_at],
                &raw_html[insert_at..]
            )
        } else {
            format!("{bootstrap}\n{raw_html}")
        }
    } else {
        format!("<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">{bootstrap}</head><body>{raw_html}</body></html>")
    }
}

/// Render the outer CueMesh host shell that isolates the untrusted artifact JS inside
/// `<iframe sandbox="allow-scripts allow-forms allow-downloads">` (without
/// `allow-same-origin`!) while providing responsive mobile/desktop framing and
/// viewer comment coordination.
pub fn render_outer_host_shell(
    title: &str,
    artifact_id: &str,
    version: i64,
    head_version: i64,
    sandboxed_srcdoc: &str,
) -> String {
    let escaped_title = escape_html(title);
    let escaped_srcdoc = escape_attr(sandboxed_srcdoc);
    let version_badge = if version == head_version {
        format!("v{version} · Latest")
    } else {
        format!("v{version} (Head v{head_version})")
    };

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>{escaped_title}</title>
<style>
  :root {{
    color-scheme: dark light;
    --bg: #141413;
    --bar: #1c1c1a;
    --border: rgba(255,255,255,0.09);
    --fg: #ecebe6;
    --muted: #9b9a94;
    --accent: #d97757;
  }}
  @media (prefers-color-scheme: light) {{
    :root {{
      --bg: #f7f6f2;
      --bar: #efeee9;
      --border: rgba(0,0,0,0.09);
      --fg: #1d1d1b;
      --muted: #6c6b66;
    }}
  }}
  * {{ box-sizing: border-box; }}
  html, body {{
    margin: 0; padding: 0; width: 100%; height: 100%;
    background: var(--bg); color: var(--fg);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, sans-serif;
    overflow: hidden;
  }}
  .shell {{ display: flex; flex-direction: column; width: 100%; height: 100%; }}
  .topbar {{
    display: flex; align-items: center; justify-content: space-between;
    gap: 10px; height: 38px; padding: 0 12px;
    background: var(--bar); border-bottom: 1px solid var(--border);
    font-size: 12px; flex-shrink: 0;
  }}
  .topbar.embedded {{ display: none; }}
  .title-wrap {{ display: flex; align-items: center; gap: 8px; min-width: 0; }}
  .title {{ font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
  .badge {{
    padding: 2px 7px; border-radius: 999px; font-size: 11px;
    border: 1px solid var(--border); color: var(--muted); flex-shrink: 0;
  }}
  .stage {{ flex: 1; width: 100%; border: 0; background: transparent; }}
</style>
</head>
<body>
<div class="shell">
  <header class="topbar" id="topbar">
    <div class="title-wrap">
      <span class="title">{escaped_title}</span>
      <span class="badge">{version_badge}</span>
    </div>
    <span class="badge">CueMesh Artifact · {artifact_id}</span>
  </header>
  <iframe
    id="artifact-frame"
    class="stage"
    sandbox="allow-scripts allow-forms allow-downloads"
    referrerpolicy="no-referrer"
    srcdoc="{escaped_srcdoc}"
  ></iframe>
</div>
<script>
  if (new URLSearchParams(location.search).get("embed") === "1" || window.parent !== window) {{
    document.getElementById("topbar").classList.add("embedded");
  }}
  window.addEventListener("message", function(ev) {{
    if (ev.data && ev.data.type === "cuemesh:artifact:event" && window.parent !== window) {{
      window.parent.postMessage(ev.data, "*");
    }}
  }});
</script>
</body>
</html>"#
    )
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn escape_attr(s: &str) -> String {
    s.replace('&', "&amp;").replace('"', "&quot;")
}

/// Static JavaScript SDK served at `/_cuemesh/runtime.js`.
/// Provides `window.cuemesh.use(...)` AND drop-in `window.claude.use(...)`
/// compatibility for Magpie skills & artifacts.
pub const RUNTIME_JS: &str = r#"(function () {
  "use strict";
  const boot = window.__CUEMESH_ARTIFACT_BOOT__ || {};
  const origin = boot.origin || "";
  const artifactId = boot.artifactId || "";
  const capabilities = boot.capabilities || {};
  const token = boot.token || "";
  const baseApi = origin + "/api/v1/artifact-runtime/" + encodeURIComponent(artifactId);

  function hasCap(name) {
    return Object.prototype.hasOwnProperty.call(capabilities, name) && capabilities[name] !== false && capabilities[name] !== null;
  }

  async function apiCall(path, method, body) {
    const headers = {
      "Accept": "application/json",
      "Authorization": "Bearer " + token
    };
    const init = { method: method || "GET", headers: headers, mode: "cors" };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    const resp = await fetch(baseApi + path, init);
    if (!resp.ok) {
      const errText = await resp.text().catch(function () { return resp.statusText; });
      const err = new Error("CueMesh artifact runtime error (" + resp.status + "): " + errText);
      err.status = resp.status;
      throw err;
    }
    if (resp.status === 204) return null;
    return resp.json();
  }

  let sharedSse = null;
  const sseListeners = new Set();
  function ensureEventStream() {
    if (sharedSse || typeof EventSource === "undefined" || !token) return;
    sharedSse = new EventSource(baseApi + "/events?token=" + encodeURIComponent(token));
    sharedSse.onmessage = function (ev) {
      try {
        const parsed = JSON.parse(ev.data);
        sseListeners.forEach(function (fn) { fn(parsed); });
      } catch (_) {}
    };
  }

  function buildDbCapability() {
    function docHandle(collection, docId) {
      return {
        id: docId,
        get: async function () {
          const res = await apiCall("/db", "POST", { op: "get", collection: collection, doc_id: docId });
          return { id: docId, exists: res.data !== null, data: function () { return res.data; }, value: res.data };
        },
        set: async function (val) {
          return apiCall("/db", "POST", { op: "set", collection: collection, doc_id: docId, data: val });
        },
        update: async function (patch) {
          return apiCall("/db", "POST", { op: "update", collection: collection, doc_id: docId, data: patch });
        },
        delete: async function () {
          return apiCall("/db", "POST", { op: "delete", collection: collection, doc_id: docId });
        },
        onSnapshot: function (cb) {
          ensureEventStream();
          let active = true;
          apiCall("/db", "POST", { op: "get", collection: collection, doc_id: docId })
            .then(function (res) { if (active) cb({ id: docId, exists: res.data !== null, data: function () { return res.data; }, value: res.data }); })
            .catch(function () {});
          const listener = function (evt) {
            if (evt.kind === "db" && evt.collection === collection && (!evt.doc_id || evt.doc_id === docId)) {
              apiCall("/db", "POST", { op: "get", collection: collection, doc_id: docId })
                .then(function (res) { if (active) cb({ id: docId, exists: res.data !== null, data: function () { return res.data; }, value: res.data }); })
                .catch(function () {});
            }
          };
          sseListeners.add(listener);
          return function () { active = false; sseListeners.delete(listener); };
        }
      };
    }

    function collectionHandle(name) {
      return {
        doc: function (id) { return docHandle(name, id || ("doc_" + Math.random().toString(36).slice(2, 10))); },
        get: async function () {
          const res = await apiCall("/db", "POST", { op: "list", collection: name });
          const docs = (res.documents || []).map(function (d) {
            return { id: d.id, data: function () { return d.data; }, value: d.data, updated_at: d.updated_at };
          });
          return { docs: docs, size: docs.length, empty: docs.length === 0 };
        },
        add: async function (val) {
          return apiCall("/db", "POST", { op: "set", collection: name, data: val });
        },
        onSnapshot: function (cb) {
          ensureEventStream();
          let active = true;
          const refresh = function () {
            apiCall("/db", "POST", { op: "list", collection: name })
              .then(function (res) {
                if (!active) return;
                const docs = (res.documents || []).map(function (d) {
                  return { id: d.id, data: function () { return d.data; }, value: d.data };
                });
                cb({ docs: docs, size: docs.length });
              })
              .catch(function () {});
          };
          refresh();
          const listener = function (evt) {
            if (evt.kind === "db" && evt.collection === name) refresh();
          };
          sseListeners.add(listener);
          return function () { active = false; sseListeners.delete(listener); };
        }
      };
    }

    return {
      doc: function (path) {
        const parts = String(path || "default/root").split("/").filter(Boolean);
        if (parts.length === 1) return docHandle("default", parts[0]);
        return docHandle(parts[0], parts.slice(1).join("_"));
      },
      collection: function (name) { return collectionHandle(name || "default"); }
    };
  }

  function buildCapabilities() {
    return {
      use: async function (name) {
        if (!hasCap(name)) return null;
        switch (name) {
          case "db":
            return buildDbCapability();
          case "user":
            return apiCall("/user", "GET");
          case "artifact":
            return {
              publish: async function (payload) {
                const body = typeof payload === "string" ? { html: payload } : { files: payload };
                const res = await apiCall("/self-publish", "POST", body);
                if (window.parent && window.parent !== window) {
                  window.parent.postMessage({ type: "cuemesh:artifact:event", event: "published", artifactId: artifactId, version: res.version }, "*");
                }
                return res;
              }
            };
          case "assets":
            return {
              upload: async function (blob) {
                const buf = await blob.arrayBuffer();
                const bytes = new Uint8Array(buf);
                let binary = "";
                for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
                const res = await apiCall("/assets", "POST", { base64: btoa(binary), mime: blob.type || "application/octet-stream" });
                // The opaque-origin iframe cannot send host cookies, so the
                // content-addressed blob URL carries the scoped capability token.
                return { id: res.sha256, url: origin + "/_blob/" + res.sha256 + "?token=" + encodeURIComponent(token) };
              }
            };
          case "comments":
            return {
              list: async function () { return apiCall("/comments", "GET"); },
              create: async function (input) {
                const res = await apiCall("/comments", "POST", typeof input === "string" ? { body: input } : input);
                if (window.parent && window.parent !== window) {
                  window.parent.postMessage({ type: "cuemesh:artifact:event", event: "comment_created", artifactId: artifactId, comment: res }, "*");
                }
                return res;
              },
              openComposer: function (opts) {
                if (window.parent && window.parent !== window) {
                  window.parent.postMessage({ type: "cuemesh:artifact:event", event: "open_comment_composer", artifactId: artifactId, anchor: opts && opts.anchor }, "*");
                }
              }
            };
          case "downloads":
            return {
              save: async function (opts) {
                const blob = opts.data instanceof Blob ? opts.data : new Blob([opts.data], { type: opts.mime || "application/octet-stream" });
                const url = URL.createObjectURL(blob);
                const a = document.createElement("a");
                a.href = url;
                a.download = opts.filename || "download.bin";
                document.body.appendChild(a);
                a.click();
                a.remove();
                setTimeout(function () { URL.revokeObjectURL(url); }, 1000);
                return { saved: true };
              }
            };
          case "mcp":
            return {
              callTool: async function (server, tool, input) {
                return apiCall("/mcp-call", "POST", { server: server, tool: tool, arguments: input || {} });
              },
              watchTool: function (server, tool, input, handler) {
                let stopped = false;
                apiCall("/mcp-call", "POST", { server: server, tool: tool, arguments: input || {} })
                  .then(function (res) { if (!stopped && handler) handler(res); })
                  .catch(function (err) { if (!stopped && handler) handler({ error: String(err) }); });
                return function () { stopped = true; };
              }
            };
          case "room":
            ensureEventStream();
            return {
              emit: async function (topic, data) {
                return apiCall("/room", "POST", { topic: topic, data: data });
              },
              on: function (topic, fn) {
                const listener = function (evt) {
                  if (evt.kind === "room" && evt.topic === topic) fn(evt.data, evt);
                };
                sseListeners.add(listener);
                return function () { sseListeners.delete(listener); };
              },
              presence: async function (patch) {
                return apiCall("/room", "POST", { topic: "__presence__", data: patch });
              }
            };
          default:
            return null;
        }
      }
    };
  }

  const runtime = buildCapabilities();
  window.cuemesh = runtime;
  if (!window.claude) {
    window.claude = runtime;
  }
})();
"#;
