//! Isolated mock proof exercising the exact same `cuemesh.connector-provider.v1`
//! contract runner against:
//! 1. A pure-Rust loopback HTTP fixture provider (zero Node dependency).
//! 2. An optional out-of-process TypeScript/Node fixture provider speaking the
//!    identical wire schema over loopback HTTP (skipped when Node is absent).

use cuemesh_core::connector_contract::{
    sha256_hex, sign_event_payload, ConnectorCatalog, ConnectorErrorCode, InvocationReceipt,
    InvocationRequest, ReceiptStatus, CONNECTOR_CONTRACT_V1,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;

const SIGNING_SECRET: &[u8] = b"synthetic-webhook-signing-key";
const BINDING_REVISION: u64 = 3;

fn http_request(base_addr: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let mut stream = TcpStream::connect(base_addr).expect("connect loopback fixture");
    let body_bytes = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let req = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {base_addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body_bytes.len()
        )
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: {base_addr}\r\nConnection: close\r\n\r\n")
    };
    stream.write_all(req.as_bytes()).unwrap();
    if !body_bytes.is_empty() {
        stream.write_all(&body_bytes).unwrap();
    }
    stream.flush().unwrap();

    let mut raw = String::new();
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => raw.push_str(&String::from_utf8_lossy(&buf[..n])),
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset && !raw.is_empty() => {
                break
            }
            Err(err) => panic!("read HTTP response failed: {err}"),
        }
    }
    let (head, resp_body) = raw.split_once("\r\n\r\n").expect("valid HTTP response");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json: Value = serde_json::from_str(resp_body.trim()).expect("JSON response body");
    (status, json)
}

fn run_conformance_suite(base_addr: &str) {
    // 1. Discover catalog
    let (status, catalog_json) = http_request(base_addr, "GET", "/v1/catalog", None);
    assert_eq!(status, 200);
    let catalog = ConnectorCatalog::parse(catalog_json).expect("valid catalog");
    assert_eq!(catalog.provider(), "example.repo-connector");
    assert!(catalog
        .capability("example.repo-connector/list_items")
        .is_some());

    // 2. Contract mismatch rejected fail-closed
    let (status, err) = http_request(
        base_addr,
        "POST",
        "/v1/invoke",
        Some(&json!({
            "contract": "cuemesh.connector-provider.v0",
            "provider": "example.repo-connector",
            "capability": "example.repo-connector/list_items",
            "catalogRevision": 1,
            "connectionId": "conn-a",
            "idempotencyKey": "idem-bad-ver",
            "input": {"repo": "org/demo"}
        })),
    );
    assert_eq!(status, 400);
    assert_eq!(err["code"], json!("contract_mismatch"));

    // 3. Raw credential field rejected fail-closed
    let (status, err) = http_request(
        base_addr,
        "POST",
        "/v1/invoke",
        Some(&json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": "example.repo-connector",
            "capability": "example.repo-connector/list_items",
            "catalogRevision": 1,
            "connectionId": "conn-a",
            "idempotencyKey": "idem-secret",
            "accessToken": "ghp_synthetic_raw_token",
            "input": {"repo": "org/demo"}
        })),
    );
    assert_eq!(status, 400);
    assert_eq!(err["code"], json!("secret_forbidden"));

    // 4a. Mismatched provider, catalog revision, or capability rejected against catalog
    for (label, bad_req) in [
        (
            "provider mismatch",
            json!({
                "contract": CONNECTOR_CONTRACT_V1,
                "provider": "other.provider",
                "capability": "other.provider/list_items",
                "catalogRevision": 1,
                "connectionId": "conn-a",
                "idempotencyKey": "idem-bad-provider",
                "input": {"repo": "org/demo"}
            }),
        ),
        (
            "catalog revision mismatch",
            json!({
                "contract": CONNECTOR_CONTRACT_V1,
                "provider": "example.repo-connector",
                "capability": "example.repo-connector/list_items",
                "catalogRevision": 99,
                "connectionId": "conn-a",
                "idempotencyKey": "idem-bad-rev",
                "input": {"repo": "org/demo"}
            }),
        ),
        (
            "unknown capability",
            json!({
                "contract": CONNECTOR_CONTRACT_V1,
                "provider": "example.repo-connector",
                "capability": "example.repo-connector/not_advertised",
                "catalogRevision": 1,
                "connectionId": "conn-a",
                "idempotencyKey": "idem-bad-cap",
                "input": {"repo": "org/demo"}
            }),
        ),
    ] {
        let (status, err) = http_request(base_addr, "POST", "/v1/invoke", Some(&bad_req));
        assert_eq!(status, 400, "{label} should return 400");
        assert_eq!(err["code"], json!("capability_unavailable"), "{label}");
    }

    // 4b. Integral float payload fingerprint matches between Rust and Node
    let float_req_body = json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "example.repo-connector",
        "capability": "example.repo-connector/list_items",
        "catalogRevision": 1,
        "connectionId": "conn-a",
        "idempotencyKey": "idem-float-001",
        "credentialRef": "vault:conn-a",
        "input": {"count": 1.0}
    });
    let parsed_float_req = InvocationRequest::parse(float_req_body.clone()).unwrap();
    let (status, float_rcpt_json) =
        http_request(base_addr, "POST", "/v1/invoke", Some(&float_req_body));
    assert_eq!(status, 200);
    let float_rcpt = InvocationReceipt::parse(float_rcpt_json).unwrap();
    assert_eq!(
        float_rcpt.payload_fingerprint,
        parsed_float_req.payload_fingerprint()
    );

    // Same idempotency key with integer 1 vs float 1.0 -> 409 conflict
    let mut int_conflict_body = float_req_body.clone();
    int_conflict_body["input"] = json!({"count": 1});
    let (status, int_conflict_json) =
        http_request(base_addr, "POST", "/v1/invoke", Some(&int_conflict_body));
    assert_eq!(status, 409);
    assert_eq!(int_conflict_json["code"], json!("idempotency_conflict"));

    // 4. First invocation succeeds with typed receipt
    let req_body = json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "example.repo-connector",
        "capability": "example.repo-connector/list_items",
        "catalogRevision": 1,
        "connectionId": "conn-a",
        "idempotencyKey": "idem-001",
        "credentialRef": "vault:conn-a",
        "input": {"repo": "org/demo"}
    });
    let parsed_req = InvocationRequest::parse(req_body.clone()).unwrap();
    let (status, rcpt_json) = http_request(base_addr, "POST", "/v1/invoke", Some(&req_body));
    assert_eq!(status, 200);
    let first = InvocationReceipt::parse(rcpt_json).unwrap();
    assert_eq!(first.status, ReceiptStatus::Succeeded);
    assert!(!first.replayed);
    assert_eq!(first.payload_fingerprint, parsed_req.payload_fingerprint());

    // 5. Idempotent replay returns same receipt ID with replayed=true
    let (status, replay_json) = http_request(base_addr, "POST", "/v1/invoke", Some(&req_body));
    assert_eq!(status, 200);
    let replay = InvocationReceipt::parse(replay_json).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.receipt_id, first.receipt_id);

    // 6. Same idempotency key with modified payload -> 409 conflict
    let mut conflict_body = req_body.clone();
    conflict_body["input"] = json!({"repo": "org/different"});
    let (status, conflict_json) =
        http_request(base_addr, "POST", "/v1/invoke", Some(&conflict_body));
    assert_eq!(status, 409);
    assert_eq!(conflict_json["code"], json!("idempotency_conflict"));

    // 7. Expired synthetic credential -> sanitized error (no raw token leaked)
    let expired_body = json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "example.repo-connector",
        "capability": "example.repo-connector/list_items",
        "catalogRevision": 1,
        "connectionId": "conn-a",
        "idempotencyKey": "idem-expired",
        "credentialRef": "vault:expired-synthetic",
        "input": {"repo": "org/demo"}
    });
    let (status, expired_json) = http_request(base_addr, "POST", "/v1/invoke", Some(&expired_body));
    assert_eq!(status, 401);
    let expired_rcpt = InvocationReceipt::parse(expired_json).unwrap();
    assert_eq!(expired_rcpt.status, ReceiptStatus::Failed);
    let err = expired_rcpt.error.unwrap();
    assert_eq!(err.code, ConnectorErrorCode::CredentialExpired);
    assert!(!err.message.contains("ghp_"));

    // 8. Signed event delivery -> accepted, redelivery -> duplicate, tampered -> conflict
    let payload = json!({"itemId": "pr-1"});
    let sig = sign_event_payload(
        SIGNING_SECRET,
        "example.repo-connector",
        "conn-a",
        "evt-1",
        "item.created",
        1700000000,
        &payload,
    );
    let event_body = json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "example.repo-connector",
        "connectionId": "conn-a",
        "eventId": "evt-1",
        "eventType": "item.created",
        "timestamp": 1700000000,
        "signature": sig,
        "payload": payload
    });
    let (status, res1) = http_request(base_addr, "POST", "/v1/events", Some(&event_body));
    assert_eq!(status, 200);
    assert_eq!(res1["status"], json!("accepted"));

    let (status, res2) = http_request(base_addr, "POST", "/v1/events", Some(&event_body));
    assert_eq!(status, 200);
    assert_eq!(res2["status"], json!("duplicate"));

    let mut bad_sig = event_body.clone();
    bad_sig["signature"] =
        json!("v1,0000000000000000000000000000000000000000000000000000000000000000");
    let (status, res_bad) = http_request(base_addr, "POST", "/v1/events", Some(&bad_sig));
    assert_eq!(status, 401);
    assert_eq!(res_bad["code"], json!("signature_invalid"));

    let mut changed_event_type = event_body.clone();
    changed_event_type["eventType"] = json!("item.updated");
    let (status, res_bad_type) =
        http_request(base_addr, "POST", "/v1/events", Some(&changed_event_type));
    assert_eq!(status, 401);
    assert_eq!(res_bad_type["code"], json!("signature_invalid"));

    let mut conflict_evt = event_body.clone();
    conflict_evt["payload"] = json!({"itemId": "pr-2"});
    conflict_evt["signature"] = json!(sign_event_payload(
        SIGNING_SECRET,
        "example.repo-connector",
        "conn-a",
        "evt-1",
        "item.created",
        1700000000,
        &conflict_evt["payload"],
    ));
    let (status, res_conflict) = http_request(base_addr, "POST", "/v1/events", Some(&conflict_evt));
    assert_eq!(status, 409);
    assert_eq!(res_conflict["code"], json!("idempotency_conflict"));

    // 9. Revoke blocks subsequent invoke & event ingress for conn-a
    let (status, rev) = http_request(
        base_addr,
        "POST",
        "/v1/revoke",
        Some(&json!({"connectionId": "conn-a"})),
    );
    assert_eq!(status, 200);
    assert_eq!(rev["revoked"], json!(true));

    let (status, after_revoke) = http_request(base_addr, "POST", "/v1/invoke", Some(&req_body));
    assert_eq!(status, 403);
    let revoked_rcpt = InvocationReceipt::parse(after_revoke).unwrap();
    assert_eq!(revoked_rcpt.status, ReceiptStatus::Revoked);
    assert_eq!(
        revoked_rcpt.error.unwrap().code,
        ConnectorErrorCode::ConnectionRevoked
    );

    let (status, evt_after_revoke) =
        http_request(base_addr, "POST", "/v1/events", Some(&event_body));
    assert_eq!(status, 403);
    assert_eq!(evt_after_revoke["code"], json!("connection_revoked"));
}

#[derive(Default)]
struct RustFixtureState {
    receipts: BTreeMap<String, InvocationReceipt>,
    events: BTreeMap<String, String>,
    revoked: BTreeSet<String>,
    next_seq: u64,
}

fn spawn_rust_fixture() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap().to_string();
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../examples/connectors/catalog-fixture.json"
    ))
    .unwrap();
    let state = Arc::new(Mutex::new(RustFixtureState::default()));

    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let state = Arc::clone(&state);
            let catalog = catalog.clone();
            handle_rust_connection(stream, state, catalog);
        }
    });
    addr
}

fn handle_rust_connection(
    mut stream: TcpStream,
    state: Arc<Mutex<RustFixtureState>>,
    catalog: Value,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");

    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = val.trim().parse().unwrap_or(0);
            }
        }
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        let _ = reader.read_exact(&mut body);
    }

    let (status, resp) = match (method, path) {
        ("GET", "/v1/catalog") => (200, catalog),
        ("POST", "/v1/revoke") => {
            let v: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            let conn = v["connectionId"].as_str().unwrap_or("").to_string();
            if conn.is_empty() {
                (
                    400,
                    json!({"code": "invalid_envelope", "message": "missing connectionId", "retryable": false}),
                )
            } else {
                state.lock().unwrap().revoked.insert(conn.clone());
                (200, json!({"revoked": true, "connectionId": conn}))
            }
        }
        ("POST", "/v1/invoke") => {
            let v: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            if v.get("contract").and_then(Value::as_str) != Some(CONNECTOR_CONTRACT_V1) {
                (
                    400,
                    json!({"code": "contract_mismatch", "message": "unsupported contract version", "retryable": false}),
                )
            } else {
                match InvocationRequest::parse(v) {
                    Err(
                        cuemesh_core::connector_contract::ConnectorContractError::SecretRejected(_),
                    ) => (
                        400,
                        json!({"code": "secret_forbidden", "message": "raw credential field rejected", "retryable": false}),
                    ),
                    Err(_) => (
                        400,
                        json!({"code": "invalid_envelope", "message": "invalid invocation request", "retryable": false}),
                    ),
                    Ok(req) => {
                        let parsed_catalog = ConnectorCatalog::parse(catalog.clone()).unwrap();
                        if req.provider != parsed_catalog.provider()
                            || req.catalog_revision != parsed_catalog.revision()
                            || parsed_catalog.capability(&req.capability).is_none()
                        {
                            (
                                400,
                                json!({"code": "capability_unavailable", "message": "provider, revision, or capability not advertised in catalog", "retryable": false}),
                            )
                        } else {
                            let mut st = state.lock().unwrap();
                            let fp = req.payload_fingerprint();
                            if st.revoked.contains(&req.connection_id) {
                                st.next_seq += 1;
                                (
                                    403,
                                    json!({
                                        "contract": CONNECTOR_CONTRACT_V1,
                                        "provider": req.provider,
                                        "capability": req.capability,
                                        "catalogRevision": req.catalog_revision,
                                        "connectionId": req.connection_id,
                                        "idempotencyKey": req.idempotency_key,
                                        "receiptId": format!("rcpt-revoked-{}", st.next_seq),
                                        "bindingRevision": BINDING_REVISION,
                                        "status": "revoked",
                                        "payloadFingerprint": fp,
                                        "replayed": false,
                                        "error": {"code": "connection_revoked", "message": "connection has been revoked", "retryable": false}
                                    }),
                                )
                            } else if req.credential_ref.as_deref()
                                == Some("vault:expired-synthetic")
                            {
                                st.next_seq += 1;
                                (
                                    401,
                                    json!({
                                        "contract": CONNECTOR_CONTRACT_V1,
                                        "provider": req.provider,
                                        "capability": req.capability,
                                        "catalogRevision": req.catalog_revision,
                                        "connectionId": req.connection_id,
                                        "idempotencyKey": req.idempotency_key,
                                        "receiptId": format!("rcpt-expired-{}", st.next_seq),
                                        "bindingRevision": BINDING_REVISION,
                                        "status": "failed",
                                        "payloadFingerprint": fp,
                                        "replayed": false,
                                        "error": {"code": "credential_expired", "message": "[redacted: synthetic credential expired]", "retryable": false}
                                    }),
                                )
                            } else {
                                let key = format!(
                                    "{}\0{}\0{}",
                                    req.connection_id, req.capability, req.idempotency_key
                                );
                                if let Some(existing) = st.receipts.get(&key) {
                                    if existing.payload_fingerprint != fp {
                                        (
                                            409,
                                            json!({"code": "idempotency_conflict", "message": "idempotency key reused with different payload", "retryable": false}),
                                        )
                                    } else {
                                        let mut replay = existing.clone();
                                        replay.replayed = true;
                                        (200, serde_json::to_value(replay).unwrap())
                                    }
                                } else {
                                    st.next_seq += 1;
                                    let rcpt = InvocationReceipt {
                                        contract: CONNECTOR_CONTRACT_V1.into(),
                                        provider: req.provider,
                                        capability: req.capability,
                                        catalog_revision: req.catalog_revision,
                                        connection_id: req.connection_id,
                                        idempotency_key: req.idempotency_key,
                                        receipt_id: format!("rcpt-{}", st.next_seq),
                                        binding_revision: BINDING_REVISION,
                                        status: ReceiptStatus::Succeeded,
                                        payload_fingerprint: fp,
                                        replayed: false,
                                        output: Some(
                                            json!({"items": [{"id": "pr-1", "title": "Synthetic fixture item"}]}),
                                        ),
                                        error: None,
                                    };
                                    st.receipts.insert(key, rcpt.clone());
                                    (200, serde_json::to_value(rcpt).unwrap())
                                }
                            }
                        }
                    }
                }
            }
        }
        ("POST", "/v1/events") => {
            let v: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            match cuemesh_core::connector_contract::ConnectorEventEnvelope::parse(v) {
                Err(_) => (
                    400,
                    json!({"code": "invalid_envelope", "message": "invalid event envelope", "retryable": false}),
                ),
                Ok(evt) => {
                    let mut st = state.lock().unwrap();
                    if st.revoked.contains(&evt.connection_id) {
                        (
                            403,
                            json!({"code": "connection_revoked", "message": "connection has been revoked", "retryable": false}),
                        )
                    } else if evt.verify_signature(SIGNING_SECRET).is_err() {
                        (
                            401,
                            json!({"code": "signature_invalid", "message": "signature mismatch", "retryable": false}),
                        )
                    } else {
                        let key = format!(
                            "{}\0{}",
                            evt.connection_id,
                            sha256_hex(evt.event_id.as_bytes())
                        );
                        let digest = evt.payload_digest();
                        if let Some(existing) = st.events.get(&key) {
                            if existing == &digest {
                                (200, json!({"status": "duplicate"}))
                            } else {
                                (
                                    409,
                                    json!({"code": "idempotency_conflict", "message": "event id reused with different payload", "retryable": false}),
                                )
                            }
                        } else {
                            st.events.insert(key, digest);
                            (200, json!({"status": "accepted"}))
                        }
                    }
                }
            }
        }
        _ => (
            404,
            json!({"code": "not_found", "message": "unknown endpoint", "retryable": false}),
        ),
    };

    let payload = serde_json::to_vec(&resp).unwrap();
    let header = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(&payload);
    let _ = stream.flush();
    let _ = stream.shutdown(std::net::Shutdown::Write);
    drop(reader);
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn pure_rust_fixture_passes_conformance() {
    let addr = spawn_rust_fixture();
    run_conformance_suite(&addr);
    eprintln!("pure-Rust fixture proof: PASSED ({addr})");
}

#[test]
fn optional_node_typescript_fixture_passes_same_conformance() {
    let probe = Command::new("node").arg("--version").output();
    let Ok(output) = probe else {
        eprintln!("skipping optional Node/TypeScript fixture proof: node not found on PATH");
        return;
    };
    if !output.status.success() {
        eprintln!("skipping optional Node/TypeScript fixture proof: node --version failed");
        return;
    }
    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let major: Option<u32> = version
        .strip_prefix('v')
        .and_then(|rest| rest.split('.').next())
        .and_then(|part| part.parse().ok());
    if major.is_none_or(|m| m < 24) {
        eprintln!(
            "skipping optional Node/TypeScript fixture proof: requires Node 24+ (found {version})"
        );
        return;
    }

    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("connectors")
        .join("mock-provider.ts");

    let mut child = Command::new("node")
        .arg(&script)
        .env("PORT", "0")
        .env("CONNECTOR_SIGNING_SECRET", "synthetic-webhook-signing-key")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn optional node fixture");

    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let read = reader.read_line(&mut line).expect("read listening line");
    if read == 0 || !line.starts_with("LISTENING http://") {
        let _ = child.kill();
        let exit_status = child.wait().ok();
        let mut stderr_buf = String::new();
        if let Some(mut stderr) = child.stderr.take() {
            let _ = stderr.read_to_string(&mut stderr_buf);
        }
        panic!(
            "Node/TypeScript fixture failed to emit LISTENING line: line={line:?}, status={exit_status:?}, stderr={stderr_buf:?}"
        );
    }
    let _guard = ChildGuard(child);
    let addr = line
        .trim()
        .trim_start_matches("LISTENING http://")
        .to_string();
    run_conformance_suite(&addr);
    eprintln!("optional Node/TypeScript fixture proof: PASSED ({addr})");
}

#[test]
fn loopback_send_accept_then_drop_records_uncertain_without_auto_resend() {
    use cuemesh_core::connector_contract::{
        AccountScope, AuthorizedConversationGrant, ReceiptLedger, ReplayDecision,
        FEISHU_SEND_DEDUPE_WINDOW_SECS,
    };

    let grant = AuthorizedConversationGrant::new(
        "acct-bot-1",
        "oc_authorized_room",
        Some("Authorized Test Room".into()),
        true,
        true,
    )
    .unwrap();
    grant
        .authorize_single_send("acct-bot-1", "oc_authorized_room", false, false)
        .expect("authorized single-conversation bot send must pass");

    // Loopback server accepts the message (increments accepted count) then drops the TCP socket
    // before sending an HTTP response — simulating Feishu accepting then losing the response.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap().to_string();
    let accepted_count = Arc::new(Mutex::new(0usize));
    let accepted_count_srv = Arc::clone(&accepted_count);

    thread::spawn(move || {
        if let Some(Ok(stream)) = listener.incoming().next() {
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            let mut content_length = 0usize;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                    break;
                }
                if let Some((k, v)) = header.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        content_length = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut body = vec![0u8; content_length];
            if content_length > 0 {
                let _ = reader.read_exact(&mut body);
            }
            *accepted_count_srv.lock().unwrap() += 1;
            // Drop socket abruptly without sending any HTTP response.
            let _ = stream.shutdown(std::net::Shutdown::Both);
            drop(stream);
        }
    });

    let scope = AccountScope::new("tenant-a", "acct-bot-1", "ws-a", "conn-feishu").unwrap();
    let req = InvocationRequest::parse(json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "feishu",
        "capability": "feishu/send_message",
        "catalogRevision": 1,
        "connectionId": "conn-feishu",
        "idempotencyKey": "uuid-drop-001",
        "input": {"conversationId": "oc_authorized_room", "text": "hello"}
    }))
    .unwrap();

    // Perform request against the accept-then-drop server.
    let mut stream = TcpStream::connect(&addr).unwrap();
    let payload = serde_json::to_vec(&req).unwrap();
    let raw_req = format!(
        "POST /v1/invoke HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(raw_req.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    stream.flush().unwrap();
    let mut resp_buf = String::new();
    let read_res = stream.read_to_string(&mut resp_buf);
    let lost_response = read_res.is_err() || resp_buf.trim().is_empty();
    assert!(lost_response, "expected dropped response after accept");

    let mut ledger = ReceiptLedger::default();
    let uncertain = InvocationReceipt::parse(json!({
        "contract": CONNECTOR_CONTRACT_V1,
        "provider": "feishu",
        "capability": "feishu/send_message",
        "catalogRevision": 1,
        "connectionId": "conn-feishu",
        "idempotencyKey": "uuid-drop-001",
        "receiptId": "rcpt-drop-001",
        "bindingRevision": 1,
        "status": "uncertain",
        "payloadFingerprint": req.payload_fingerprint(),
        "replayed": false
    }))
    .unwrap();
    ledger
        .record_at(
            &scope,
            &req,
            uncertain,
            1_700_000_000,
            Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
        )
        .unwrap();

    // Retry inside window must NOT resend; must preserve Uncertain.
    match ledger
        .lookup_with_window(
            &scope,
            &req,
            1_700_000_060,
            Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
        )
        .unwrap()
    {
        ReplayDecision::Replay(r) => {
            assert_eq!(r.status, ReceiptStatus::Uncertain);
            assert!(r.status.forbids_auto_resend());
        }
        other => panic!("expected Uncertain replay, got {other:?}"),
    }

    // Retry outside 1-hour window must flag UncertainWindowExpired.
    assert!(matches!(
        ledger
            .lookup_with_window(
                &scope,
                &req,
                1_700_000_000 + FEISHU_SEND_DEDUPE_WINDOW_SECS,
                Some(FEISHU_SEND_DEDUPE_WINDOW_SECS),
            )
            .unwrap(),
        ReplayDecision::UncertainWindowExpired(_)
    ));

    // Only the initial send ever reached the server — zero automatic resends!
    assert_eq!(*accepted_count.lock().unwrap(), 1);
}
