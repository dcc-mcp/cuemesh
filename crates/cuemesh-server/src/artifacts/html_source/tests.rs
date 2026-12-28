use crate::{router, AppState};
use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tower::ServiceExt;

const ROUTE: &str = "/api/v1/files/html-source";
const LIMIT: usize = 2 * 1024 * 1024;
const REPORT: &[u8] = b"\xef\xbb\xbf<html>\r\n<script>neverRun()</script>\r\n</html>";

struct Fixture {
    state: AppState,
    workspace: PathBuf,
    _home: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().join("workspace");
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let set = ManifestSet {
            team: serde_json::from_value(serde_json::json!({
                "apiVersion":"cuemesh.dev/v1","kind":"Team",
                "metadata":{"name":"test"},"agents":[]
            }))
            .unwrap(),
            files: Vec::new(),
        };
        let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_owner_pid(Some(std::process::id()))
            .with_personal_directory(home.path().join("personal"));
        state.accounts.set_base_dir(home.path().join("accounts"));
        Self {
            state,
            workspace,
            _home: home,
        }
    }

    fn registered(&self) -> AppState {
        self.state
            .clone()
            .with_desktop_html_previews(self.workspace.clone())
    }
}

fn url(route: &str, path: &Path) -> String {
    let mut url = reqwest::Url::parse("http://127.0.0.1:7474/").unwrap();
    url.query_pairs_mut()
        .append_pair("path", path.to_str().unwrap());
    format!("{route}?{}", url.query().unwrap())
}

async fn send(
    state: &AppState,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:7474");
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    let response = router(state.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, LIMIT + 1024).await.unwrap();
    (parts.status, parts.headers, bytes.to_vec())
}

#[cfg(windows)]
#[tokio::test]
async fn opt_in_reads_exact_inert_bytes_and_never_changes_the_streamer() {
    let f = Fixture::new().await;
    let state = f.registered();
    assert!(!f.workspace.exists());
    let dir = f.workspace.join("report folder");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("报告 + & #.HTML");
    fs::write(&file, REPORT).unwrap();
    let uri = url(ROUTE, &file);
    let (status, headers, bytes) = send(&state, Method::GET, &uri, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, REPORT);
    assert_eq!(headers[header::CONTENT_TYPE], "text/plain; charset=utf-8");
    assert_eq!(headers[header::CONTENT_LENGTH], REPORT.len().to_string());
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(headers[header::CONTENT_DISPOSITION], "attachment");
    assert_eq!(
        headers[header::CONTENT_SECURITY_POLICY],
        "default-src 'none'; sandbox"
    );
    assert!(!headers.contains_key(header::SET_COOKIE));
    assert!(!headers.contains_key(header::ACCEPT_RANGES));
    assert_eq!(
        send(
            &state,
            Method::GET,
            &url("/api/v1/files/stream", &file),
            &[]
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
}

fn denied(response: (StatusCode, HeaderMap, Vec<u8>)) {
    let (status, headers, body) = response;
    assert!(
        matches!(
            status,
            StatusCode::BAD_REQUEST
                | StatusCode::FORBIDDEN
                | StatusCode::UNAUTHORIZED
                | StatusCode::NOT_FOUND
        ),
        "{status}"
    );
    let wire = format!("{headers:?} {}", String::from_utf8_lossy(&body));
    for private in [
        "workspace",
        "neverRun",
        "fixture-owner",
        "private-name",
        "fixture-value",
    ] {
        assert!(!wire.contains(private), "rejection exposed request data");
    }
}

#[tokio::test]
async fn only_the_current_single_user_listener_may_serve_an_opted_in_workspace() {
    let f = Fixture::new().await;
    let state = f.registered();
    let file = f.workspace.join("private-name.htm");
    fs::create_dir(&f.workspace).unwrap();
    fs::write(&file, REPORT).unwrap();
    let uri = url(ROUTE, &file);
    for other in [
        f.state.clone(),
        state.clone().with_owner_pid(None),
        state.clone().with_owner_pid(Some(0)),
        state.clone().with_owner_pid(Some(std::process::id() + 1)),
        state.relay_ingress(),
        AppState {
            mode: "remote".into(),
            ..state.clone()
        },
        AppState {
            bind: "0.0.0.0:7474".into(),
            ..state.clone()
        },
        AppState {
            bind: "192.0.2.1:7474".into(),
            ..state.clone()
        },
        AppState {
            isolation: Some(
                crate::isolation::Isolation::new(f._home.path().join("isolated")).unwrap(),
            ),
            ..state.clone()
        },
    ] {
        denied(send(&other, Method::GET, &uri, &[]).await);
    }
    for header in [
        ("authorization", "Bearer fixture-owner"),
        ("x-cuemesh-token", "fixture-owner"),
        ("x-api-key", "fixture-owner"),
        ("cookie", "session=fixture-owner"),
        ("origin", "http://127.0.0.1:7474"),
        ("sec-fetch-site", "same-origin"),
        ("forwarded", "for=192.0.2.1"),
        ("x-forwarded-for", "192.0.2.1"),
        ("x-cuemesh-relay-origin", "fixture"),
    ] {
        denied(send(&state, Method::GET, &uri, &[header]).await);
    }
    for method in [Method::HEAD, Method::POST] {
        assert_eq!(
            send(&state, method, &uri, &[]).await.0,
            StatusCode::METHOD_NOT_ALLOWED
        );
    }
    let token = AppState {
        token: Some("fixture-owner".into()),
        ..state.clone()
    };
    for headers in [vec![], vec![("authorization", "Bearer wrong")]] {
        assert_eq!(
            send(&token, Method::GET, &uri, &headers).await.0,
            StatusCode::UNAUTHORIZED
        );
    }
    let bearer = ("authorization", "Bearer fixture-owner");
    denied(
        send(
            &token,
            Method::GET,
            &uri,
            &[bearer, ("x-cuemesh-token", "other")],
        )
        .await,
    );
    denied(
        send(
            &token,
            Method::GET,
            &uri,
            &[bearer, ("host", "example.invalid")],
        )
        .await,
    );
    #[cfg(windows)]
    assert_eq!(
        send(&token, Method::GET, &uri, &[bearer]).await.0,
        StatusCode::OK
    );
    let (_, other_token) = f
        .state
        .accounts
        .create_account("synthetic", None, Default::default(), false)
        .unwrap();
    denied(send(&token, Method::GET, &uri, &[bearer]).await);
    denied(
        send(
            &state,
            Method::GET,
            &uri,
            &[("x-cuemesh-token", &other_token)],
        )
        .await,
    );
}

#[tokio::test]
async fn invalid_queries_and_live_permission_changes_fail_without_echoing_input() {
    let f = Fixture::new().await;
    let policy = f._home.path().join("policy.json");
    fs::write(&policy, r#"{"allowed_execution_nodes":["local"]}"#).unwrap();
    let state = f.registered().with_resource_policy(policy.clone()).unwrap();
    let file = f.workspace.join("private-name.htm");
    fs::create_dir(&f.workspace).unwrap();
    fs::write(&file, REPORT).unwrap();
    let uri = url(ROUTE, &file);
    for invalid in [
        ROUTE.to_owned(),
        format!("{ROUTE}?path="),
        format!("{uri}&path=private-name"),
        format!("{uri}&access_token=fixture-owner"),
        format!("{uri}&private-name=fixture-value"),
        format!("{ROUTE}?path=private-name%FF.htm"),
        format!("{ROUTE}?path=private-name%XX.htm"),
        format!("{ROUTE}?path=%252e%252e%252fprivate-name.htm"),
    ] {
        let result = send(&state, Method::GET, &invalid, &[]).await;
        assert_eq!(result.0, StatusCode::BAD_REQUEST);
        denied(result);
    }
    #[cfg(windows)]
    assert_eq!(send(&state, Method::GET, &uri, &[]).await.0, StatusCode::OK);
    for invalid in [r#"{"allowed_execution_nodes":[]}"#, "invalid fixture-value"] {
        fs::write(&policy, invalid).unwrap();
        let result = send(&state, Method::GET, &uri, &[]).await;
        assert_eq!(result.0, StatusCode::FORBIDDEN);
        denied(result);
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn a_platform_without_pinned_reads_stays_closed() {
    let f = Fixture::new().await;
    let file = f.workspace.join("private-name.htm");
    fs::create_dir(&f.workspace).unwrap();
    fs::write(&file, REPORT).unwrap();
    denied(send(&f.registered(), Method::GET, &url(ROUTE, &file), &[]).await);
}

#[cfg(windows)]
#[tokio::test]
async fn only_nonempty_utf8_reports_within_the_byte_limit_are_returned() {
    let f = Fixture::new().await;
    let state = f.registered();
    let file = f.workspace.join("private-name.htm");
    fs::create_dir(&f.workspace).unwrap();
    let uri = url(ROUTE, &file);
    let exact = "é".repeat(LIMIT / 2);
    fs::write(&file, &exact).unwrap();
    let (status, headers, content) =
        send(&state, Method::GET, &uri, &[("range", "bytes=0-9")]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], LIMIT.to_string());
    assert!(content == exact.as_bytes());
    for sample in [
        &[][..],
        &[0xff],
        b"ab\0cd",
        b"<p>Bearer fixture-value</p>",
        br#"{"api_key":"fixture-value"}"#,
        b"<b>password=fixture-value</b>",
        b"https://user:fixture-value@example.invalid/",
        b"-----BEGIN TEST DATA-----",
        b"<b>sk-synthetic-fixture-only</b>",
        b"<div>access_key = fixture-value</div>",
        b"<b>cm_acct_fixture-value</b>",
        &vec![b'x'; LIMIT + 1],
    ] {
        fs::write(&file, sample).unwrap();
        denied(send(&state, Method::GET, &uri, &[]).await);
    }
    fs::write(&file, b"<i>fixture-owner</i>").unwrap();
    let token = AppState {
        token: Some("fixture-owner".into()),
        ..state
    };
    denied(
        send(
            &token,
            Method::GET,
            &uri,
            &[("x-cuemesh-token", "fixture-owner")],
        )
        .await,
    );
}

#[cfg(windows)]
#[tokio::test]
async fn no_alternate_roots_or_windows_path_aliases_grant_access() {
    let f = Fixture::new().await;
    let state = f.registered();
    let outside = f._home.path().join("workspace-sibling");
    let root = &f.workspace;
    for dir in [
        root.clone(),
        outside.clone(),
        root.join(".cache"),
        root.join("private"),
        root.join("nested"),
    ] {
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("private-name.html"), REPORT).unwrap();
    }
    for name in [
        "private-name.txt",
        ".hidden.htm",
        "credentials.html",
        "private-name.html.js",
    ] {
        fs::write(root.join(name), REPORT).unwrap();
    }
    for path in [
        outside.join("private-name.html"),
        root.join("missing.html"),
        root.join("private-name.txt"),
        root.join("private-name.html.js"),
        root.join(".hidden.htm"),
        root.join("credentials.html"),
        root.join(".cache/private-name.html"),
        root.join("private/private-name.html"),
        root.join("nested/../private-name.html"),
        root.join("./private-name.html"),
        root.join("private-name.html."),
        root.join("private-name.html "),
        root.join("private-name.txt:side.html"),
        root.join("NUL.html"),
        root.join("COM1.htm"),
        root.join("PRIVATE~1.HTM"),
        PathBuf::from("private-name.html"),
        PathBuf::from(r"\\example.invalid\share\private-name.html"),
        PathBuf::from(r"\\.\GLOBALROOT\Device\HarddiskVolume1\private-name.html"),
        root.canonicalize().unwrap().join("private-name.html"),
    ] {
        denied(send(&state, Method::GET, &url(ROUTE, &path), &[]).await);
    }
    let good = url(ROUTE, &root.join("private-name.html"));
    for broad in [
        std::env::temp_dir(),
        std::env::current_dir().unwrap(),
        root.ancestors().last().unwrap().to_path_buf(),
        PathBuf::from("workspace"),
        root.join("nested/.."),
    ] {
        let untrusted = f.state.clone().with_desktop_html_previews(broad);
        denied(send(&untrusted, Method::GET, &good, &[]).await);
    }
    let canonical = f
        .state
        .clone()
        .with_desktop_html_previews(root.canonicalize().unwrap());
    assert_eq!(
        send(&canonical, Method::GET, &good, &[]).await.0,
        StatusCode::OK
    );
}

#[cfg(windows)]
#[tokio::test]
async fn hard_links_redirected_parents_and_competing_writers_are_refused() {
    use std::io::Write;
    use std::os::windows::fs::{symlink_dir, symlink_file};
    let f = Fixture::new().await;
    let state = f.registered();
    let root = &f.workspace;
    fs::create_dir(root).unwrap();
    let outside = f._home.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let file = outside.join("private-name.html");
    fs::write(&file, REPORT).unwrap();
    let linked = root.join("linked.html");
    fs::hard_link(&file, &linked).unwrap();
    denied(send(&state, Method::GET, &url(ROUTE, &linked), &[]).await);
    let active = root.join("active.htm");
    let writer = fs::File::create(&active).unwrap();
    (&writer).write_all(REPORT).unwrap();
    let url_active = url(ROUTE, &active);
    denied(send(&state, Method::GET, &url_active, &[]).await);
    drop(writer);
    assert_eq!(
        send(&state, Method::GET, &url_active, &[]).await.0,
        StatusCode::OK
    );

    let redirect = root.join("redirect");
    if let Err(error) = symlink_dir(&outside, &redirect) {
        assert!(matches!(error.raw_os_error(), Some(5 | 1314)), "{error}");
        eprintln!("Synthetic symlink checks unavailable without local link privileges");
        return;
    }
    fs::write(outside.join("ordinary.html"), REPORT).unwrap();
    let child = redirect.join("ordinary.html");
    denied(send(&state, Method::GET, &url(ROUTE, &child), &[]).await);
    let through_root = f.state.clone().with_desktop_html_previews(redirect);
    denied(send(&through_root, Method::GET, &url(ROUTE, &child), &[]).await);
    let alias = root.join("alias.htm");
    symlink_file(&active, &alias).unwrap();
    denied(send(&state, Method::GET, &url(ROUTE, &alias), &[]).await);
    eprintln!("Synthetic directory, workspace-root and file symlinks rejected");
}
