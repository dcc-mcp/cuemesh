use super::*;
use std::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PACKAGE: &[u8] = include_bytes!("../../../../examples/service-package/echo.json");
const TRUST: &[u8] = include_bytes!("../../../../examples/service-package/trust.json");
const REGISTRY: &[u8] = include_bytes!("../../../../examples/service-package/gateway.json");
const ID: &str = "example-echo";

fn compatible_host_range() -> (String, String) {
    let host = env!("CARGO_PKG_VERSION");
    let major: u64 = host.split('.').next().unwrap().parse().unwrap();
    (host.to_string(), format!("{}.0.0", major + 1))
}

fn pin_for(base_trust: &[u8], bytes: &[u8], package: &Value) -> Value {
    let trust: Value = serde_json::from_slice(base_trust).unwrap();
    let mut p = trust["pins"][0].clone();
    p["version"] = package["version"].clone();
    p["id"] = package["connection"]["id"].clone();
    p["source"] = package["source"].clone();
    p["sha256"] = json!(hash(bytes));
    p
}

fn compatible_package() -> (Vec<u8>, Vec<u8>) {
    let (host_min, host_before) = compatible_host_range();
    let mut package: Value = serde_json::from_slice(PACKAGE).unwrap();
    package["host_min"] = json!(host_min);
    package["host_before"] = json!(host_before);
    let bytes = serde_json::to_vec(&package).unwrap();
    let mut trust: Value = serde_json::from_slice(TRUST).unwrap();
    trust["pins"] = json!([pin_for(TRUST, &bytes, &package)]);
    (bytes, serde_json::to_vec(&trust).unwrap())
}

fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("routes.json");
    let policy = dir.path().join("trust.json");
    fs::write(&path, REGISTRY).unwrap();
    fs::write(&policy, TRUST).unwrap();
    (dir, path, policy)
}

fn compatible_fixture() -> (tempfile::TempDir, PathBuf, PathBuf, Vec<u8>, Vec<u8>) {
    let (package, trust) = compatible_package();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("routes.json");
    let policy = dir.path().join("trust.json");
    fs::write(&path, REGISTRY).unwrap();
    fs::write(&policy, &trust).unwrap();
    (dir, path, policy, package, trust)
}

fn modified_from(
    base_package: &[u8],
    base_trust: &[u8],
    policy: &Path,
    update: impl FnOnce(&mut Value),
) -> Vec<u8> {
    let mut package: Value = serde_json::from_slice(base_package).unwrap();
    update(&mut package);
    let bytes = serde_json::to_vec(&package).unwrap();
    let mut trust: Value = serde_json::from_slice(base_trust).unwrap();
    let p = pin_for(base_trust, &bytes, &package);
    if p["version"] == "1.0.0" && p["id"] == ID {
        trust["pins"] = json!([p])
    } else {
        trust["pins"].as_array_mut().unwrap().push(p)
    }
    fs::write(policy, trust.to_string()).unwrap();
    bytes
}

fn modified(policy: &Path, update: impl FnOnce(&mut Value)) -> Vec<u8> {
    modified_from(PACKAGE, TRUST, policy, update)
}

#[test]
fn rejects_incompatible_unsafe_or_ambiguous_packages() {
    let (_dir, path, policy) = fixture();
    let store = Store::open(&path).unwrap();
    for (key, val) in [
        ("host_min", json!("99.0.0")),
        ("host_before", json!(env!("CARGO_PKG_VERSION"))),
        ("host_before", json!("0.12.0")),
        ("platforms", json!(["unknown"])),
        ("launch", json!("shell")),
        ("command", json!("execute")),
    ] {
        let bytes = modified(&policy, |p| p[key] = val);
        assert!(store
            .stage(&Trust::load(&policy).unwrap().pins[0], &bytes)
            .is_err());
    }
    for (key, val) in [
        ("protocol", "github"),
        ("origin", "https://example.invalid"),
        ("secret_ref", "env:OTHER"),
    ] {
        let bytes = modified(&policy, |p| p["connection"][key] = json!(val));
        assert!(store
            .stage(&Trust::load(&policy).unwrap().pins[0], &bytes)
            .is_err());
    }
    let bytes = modified(&policy, |p| {
        p["connection"]["writes"] = json!(["echo.read"])
    });
    assert!(store
        .stage(&Trust::load(&policy).unwrap().pins[0], &bytes)
        .is_err());
    for url in [
        "http://example.org/plugin",
        "https://host/x?token=secret",
        "https://user@host/x",
        "http://localhost/x",
        "file:///a",
        "http://127.1/a",
    ] {
        assert!(descriptor::url(url).is_err())
    }
    assert_eq!(fs::read(path).unwrap(), REGISTRY);
}

#[test]
fn host_version_bounds_are_half_open_including_1_0_0() {
    let (_dir, _path, policy) = fixture();
    let raw_trust = Trust::load(&policy).unwrap();
    let raw_pin = &raw_trust.pins[0];
    assert!(raw_pin.verify_for_host(PACKAGE, "0.12.0").is_ok());
    assert!(raw_pin.verify_for_host(PACKAGE, "0.17.0").is_ok());
    assert_eq!(
        raw_pin.verify_for_host(PACKAGE, "0.11.9"),
        Err("incompatible host version")
    );
    assert_eq!(
        raw_pin.verify_for_host(PACKAGE, "1.0.0"),
        Err("incompatible host version")
    );
    assert_eq!(
        raw_pin.verify_for_host(PACKAGE, "1.0.1"),
        Err("incompatible host version")
    );

    let bytes = modified(&policy, |p| {
        p["host_min"] = json!("1.0.0");
        p["host_before"] = json!("2.0.0");
    });
    let next_trust = Trust::load(&policy).unwrap();
    let next_pin = &next_trust.pins[0];
    assert_eq!(
        next_pin.verify_for_host(&bytes, "0.17.0"),
        Err("incompatible host version")
    );
    assert!(next_pin.verify_for_host(&bytes, "1.0.0").is_ok());
    assert_eq!(
        next_pin.verify_for_host(&bytes, "2.0.0"),
        Err("incompatible host version")
    );
}

#[test]
fn staged_tampering_and_builtin_collision_fail_closed() {
    let (_dir, path, policy, package, _base_trust) = compatible_fixture();
    let trust = Trust::load(&policy).unwrap();
    let p = &trust.pins[0];
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.inspect(&trust).unwrap()["packages"][0]["state"],
        "declared"
    );
    assert!(store.stage(p, b"{}").is_err());
    store.stage(p, &package).unwrap();
    assert_eq!(fs::read(&path).unwrap(), REGISTRY);
    let staged = path
        .with_file_name("routes.json.packages")
        .join(format!("{}.json", p.sha256));
    fs::write(staged, b"{}").unwrap();
    assert_eq!(
        store.change(&trust, ID, Some(p), false),
        Err("descriptor digest mismatch")
    );
    store.stage(p, &package).unwrap();
    let builtin = json!({"version":1,"connections":[{"id":ID,"protocol":"github","version":"1","target":"org/project"}],"apps":[]});
    fs::write(&path, builtin.to_string()).unwrap();
    assert!(store.change(&trust, ID, Some(p), true).is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), builtin.to_string());
}

#[test]
fn restart_upgrade_and_rollback_preserve_grants() {
    let (_dir, path, policy, package, base_trust) = compatible_fixture();
    let upgrade = modified_from(&package, &base_trust, &policy, |p| {
        p["version"] = json!("2.0.0");
        p["connection"]["name"] = json!("Echo 2")
    });
    let trust = Trust::load(&policy).unwrap();
    let first = &trust.pins[0];
    let second = &trust.pins[1];
    let store = Store::open(&path).unwrap();
    store.stage(first, &package).unwrap();
    store.stage(second, &upgrade).unwrap();
    store.change(&trust, ID, Some(first), false).unwrap();
    let mut r: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    r["apps"] = json!([{"id":"demo","account":"default","tenant":"a","workspace":"b","key_sha256":hash("local-test"),"bindings":[{"alias":"echo","connection":ID,"capabilities":["echo.read"]}]}]);
    fs::write(&path, r.to_string()).unwrap();
    assert!(store
        .authorize_read(&trust, &hash("other"), "echo", "echo.read")
        .is_err());
    assert_eq!(
        store
            .authorize_read(&trust, &hash("local-test"), "echo", "echo.read")
            .unwrap(),
        ID
    );
    assert!(store.change(&trust, ID, Some(second), false).is_err());
    assert!(store.change(&trust, ID, None, true).is_err());
    store.change(&trust, ID, Some(second), true).unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.inspect(&trust).unwrap()["packages"][1]["enabled"],
        true
    );
    fs::write(&policy, &base_trust).unwrap();
    let revoked = Trust::load(&policy).unwrap();
    assert_eq!(
        store.inspect(&revoked).unwrap()["unverified_connections"][0]["state"],
        "untrusted"
    );
    assert!(store
        .authorize_read(&revoked, &hash("local-test"), "echo", "echo.read")
        .is_err());
    store.change(&revoked, ID, None, true).unwrap();
    let incompatible = modified_from(&package, &base_trust, &policy, |p| {
        p["version"] = json!("3.0.0");
        p["connection"]["operations"] = json!([]);
        p["connection"]["writes"] = json!(["echo.read"]);
    });
    let new_trust = Trust::load(&policy).unwrap();
    let new_pin = &new_trust.pins[1];
    store.stage(new_pin, &incompatible).unwrap();
    assert_eq!(
        store.change(&new_trust, ID, Some(new_pin), true),
        Err("incompatible grant")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap(),
        r
    );
}

#[test]
fn concurrent_enables_keep_both_connections() {
    let (_dir, path, policy, package, base_trust) = compatible_fixture();
    let other = modified_from(&package, &base_trust, &policy, |p| {
        p["connection"]["id"] = json!("other")
    });
    let trust = Trust::load(&policy).unwrap();
    let store = Store::open(&path).unwrap();
    store.stage(&trust.pins[0], &package).unwrap();
    store.stage(&trust.pins[1], &other).unwrap();
    drop(store);
    std::thread::scope(|s| {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        for p in &trust.pins {
            let barrier = barrier.clone();
            let path = &path;
            let trust = &trust;
            s.spawn(move || {
                barrier.wait();
                Store::open(path)
                    .unwrap()
                    .change(trust, &p.id, Some(p), false)
                    .unwrap();
            });
        }
    });
    let store = Store::open(&path).unwrap();
    let report = store.inspect(&trust).unwrap();
    assert!(report["packages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|p| p["enabled"] == true));
    store.change(&trust, ID, None, false).unwrap();
    assert_eq!(
        store.inspect(&trust).unwrap()["packages"][1]["enabled"],
        true
    );
}

#[test]
fn doctor_and_activation_reject_ambiguous_grants_without_modification() {
    let (_dir, path, policy, package, _base_trust) = compatible_fixture();
    let trust = Trust::load(&policy).unwrap();
    let store = Store::open(&path).unwrap();
    let release = &trust.pins[0];
    store.stage(release, &package).unwrap();
    let mut r: Value =
        serde_json::from_slice(include_bytes!("../../../../examples/gateway/desktop.json"))
            .unwrap();
    r["apps"][0]["bindings"][1]["alias"] = json!("magpie");
    let before = serde_json::to_vec(&r).unwrap();
    fs::write(&path, &before).unwrap();
    assert!(store.inspect(&trust).is_err());
    assert!(store.change(&trust, ID, Some(release), false).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn builtin_reads_require_exact_grant_and_protocol() {
    let (_dir, path, policy) = fixture();
    let trust = Trust::load(&policy).unwrap();
    let mut r: Value =
        serde_json::from_slice(include_bytes!("../../../../examples/gateway/desktop.json"))
            .unwrap();
    r["connections"].as_array_mut().unwrap().push(json!({"id":"fpt","protocol":"shotgrid","version":"v1","origin":"https://example.invalid","target":"1","secret_ref":"env:SHOTGRID"}));
    r["apps"][0]["bindings"]
        .as_array_mut()
        .unwrap()
        .push(json!({"alias":"fpt","connection":"fpt","capabilities":["work.list","work.get"]}));
    fs::write(&path, r.to_string()).unwrap();
    let store = Store::open(&path).unwrap();
    let key = r["apps"][0]["key_sha256"].as_str().unwrap();
    for (alias, op) in [
        ("magpie", "models.list"),
        ("issues", "work.get"),
        ("github", "github.pulls.list"),
        ("fpt", "work.get"),
        ("fpt", "work.list"),
    ] {
        assert!(store.authorize_read(&trust, key, alias, op).is_ok());
        assert!(store.authorize_read(&trust, "wrong", alias, op).is_err());
    }
    assert!(store
        .authorize_read(&trust, key, "magpie", "chat.completions")
        .is_err());
    assert!(store
        .authorize_read(&trust, key, "issues", "work.comment")
        .is_err());
    let report = store.inspect(&trust).unwrap().to_string();
    assert!(!report.contains("https://") && !report.contains(key) && !report.contains("env:"));
}

#[tokio::test]
async fn network_install_is_pinned_bounded_and_never_redirects() {
    for status in ["200 OK", "302 Found", "200 oversized"] {
        let (_dir, path, policy, package, base_trust) = compatible_fixture();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source = format!("http://{}/descriptor", listener.local_addr().unwrap());
        let bytes = modified_from(&package, &base_trust, &policy, |p| {
            p["source"] = json!(source)
        });
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            assert!(buf[..n].starts_with(b"GET /descriptor HTTP/1.1"));
            let body = if status == "200 oversized" {
                vec![0; PACKAGE_LIMIT + 1]
            } else {
                bytes
            };
            socket.write_all(format!("HTTP/1.1 {status}\r\nLocation: /other\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
            let _ = socket.write_all(&body).await;
        });
        let result = execute(Args {
            gateway: path,
            trust: policy,
            action: Action::Install {
                id: ID.into(),
                version: "1.0.0".into(),
                file: None,
            },
        })
        .await;
        task.await.unwrap();
        match status {
            "200 OK" => assert_eq!(result.unwrap()["state"], "installed"),
            "302 Found" => assert_eq!(result, Err("redirect refused")),
            _ => assert_eq!(result, Err("response exceeds size limit")),
        }
    }
}
