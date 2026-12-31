use aes::Aes256;
use base64::{engine::general_purpose::STANDARD, Engine};
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, KeyIvInit};
use cuemesh_core::connector_contract::ReceiptStatus;
use http::HeaderMap;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Max length allowed by Feishu `im/v1/messages` `uuid` deduplication field (1-hour window).
pub(super) const FEISHU_MAX_UUID_LEN: usize = 50;

/// Normalize a deterministic request identifier into Feishu's `uuid` format (<= 50 bytes).
/// If longer than 50 bytes, hashes with SHA-256 and takes the first 50 hex chars.
pub(super) fn feishu_idempotency_uuid(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= FEISHU_MAX_UUID_LEN {
        trimmed.to_string()
    } else {
        let digest = hex::encode(Sha256::digest(trimmed.as_bytes()));
        digest[..FEISHU_MAX_UUID_LEN].to_string()
    }
}

/// Build the JSON payload for Feishu `im/v1/messages` including optional `uuid`
/// so retries inside Feishu's 1-hour deduplication window reuse the same operation ID.
pub(super) fn build_send_message_body(
    receive_id: &str,
    content: &str,
    idempotency_uuid: Option<&str>,
) -> Value {
    let mut body = json!({
        "receive_id": receive_id,
        "msg_type": "text",
        "content": content
    });
    if let Some(uuid) = idempotency_uuid.filter(|u| !u.trim().is_empty()) {
        body["uuid"] = json!(feishu_idempotency_uuid(uuid));
    }
    body
}

/// Classify a Feishu send HTTP result into `ReceiptStatus`.
/// - Transport error, 5xx, or HTTP 2xx with malformed JSON or missing/non-integer `code`
///   -> `Uncertain` (no auto-resend).
/// - HTTP 2xx with `code == 0` -> `Accepted` (NOT `Delivered` or `Read`).
/// - Explicit HTTP 4xx or non-zero integer `code` -> `Failed`.
pub(super) fn classify_send_response(
    result: Result<(reqwest::StatusCode, Result<Value, String>), String>,
) -> ReceiptStatus {
    match result {
        Err(_) => ReceiptStatus::Uncertain,
        Ok((status, Err(_))) => {
            if status.is_server_error() || status.is_success() {
                ReceiptStatus::Uncertain
            } else {
                ReceiptStatus::Failed
            }
        }
        Ok((status, Ok(payload))) => {
            if status.is_success() {
                match payload.get("code").and_then(Value::as_i64) {
                    Some(0) => ReceiptStatus::Accepted,
                    Some(_) => ReceiptStatus::Failed,
                    None => ReceiptStatus::Uncertain,
                }
            } else if status.is_server_error() {
                ReceiptStatus::Uncertain
            } else {
                ReceiptStatus::Failed
            }
        }
    }
}

pub(super) fn verify_event(
    headers: &HeaderMap,
    body: &[u8],
    encrypt_key: Option<&str>,
    verification_token: Option<&str>,
) -> Result<Value, &'static str> {
    let signed = headers.contains_key("x-lark-signature");
    if signed {
        let key = encrypt_key.ok_or("Feishu encrypt key is not configured")?;
        verify_signature(headers, body, key)?;
    }
    let mut payload: Value = serde_json::from_slice(body).map_err(|_| "Invalid Feishu JSON")?;
    if let Some(envelope) = payload.get("encrypt") {
        let key = encrypt_key.ok_or("Feishu encrypt key is not configured")?;
        let ciphertext = envelope
            .as_str()
            .ok_or("Invalid Feishu encrypted envelope")?;
        payload = decrypt_event(ciphertext, key)?;
    }
    if payload.get("type").and_then(Value::as_str) == Some("url_verification") {
        verify_token(payload.get("token"), verification_token)?;
    } else if !signed {
        if encrypt_key.is_some() {
            return Err("Feishu event signature is required");
        }
        verify_token(
            payload
                .pointer("/header/token")
                .or_else(|| payload.get("token")),
            verification_token,
        )?;
    }
    Ok(payload)
}

fn verify_token(token: Option<&Value>, expected: Option<&str>) -> Result<(), &'static str> {
    let expected = expected.ok_or("Feishu verification token is not configured")?;
    let actual = token
        .and_then(Value::as_str)
        .ok_or("Feishu verification token is required")?;
    if bool::from(expected.as_bytes().ct_eq(actual.as_bytes())) {
        Ok(())
    } else {
        Err("Feishu verification token is invalid")
    }
}

fn verify_signature(headers: &HeaderMap, body: &[u8], key: &str) -> Result<(), &'static str> {
    let field = |name| headers.get(name).and_then(|value| value.to_str().ok());
    let timestamp = field("x-lark-request-timestamp").ok_or("Feishu timestamp is required")?;
    let nonce = field("x-lark-request-nonce").ok_or("Feishu nonce is required")?;
    let signature = field("x-lark-signature").ok_or("Feishu signature is required")?;
    let mut mac = Sha256::new();
    mac.update(timestamp.as_bytes());
    mac.update(nonce.as_bytes());
    mac.update(key.as_bytes());
    mac.update(body);
    if bool::from(
        hex::encode(mac.finalize())
            .as_bytes()
            .ct_eq(signature.as_bytes()),
    ) {
        Ok(())
    } else {
        Err("Feishu signature verification failed")
    }
}

fn decrypt_event(ciphertext: &str, key: &str) -> Result<Value, &'static str> {
    let mut bytes = STANDARD
        .decode(ciphertext)
        .map_err(|_| "Invalid Feishu encrypted event")?;
    if bytes.len() < 32 {
        return Err("Invalid Feishu encrypted event");
    }
    let (iv, ciphertext) = bytes.split_at_mut(16);
    let key = Sha256::digest(key.as_bytes());
    let plaintext = cbc::Decryptor::<Aes256>::new_from_slices(&key, iv)
        .map_err(|_| "Invalid Feishu encryption parameters")?
        .decrypt_padded_mut::<Pkcs7>(ciphertext)
        .map_err(|_| "Invalid Feishu encrypted event")?;
    serde_json::from_slice(plaintext).map_err(|_| "Invalid Feishu event JSON")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cbc::cipher::BlockEncryptMut;
    use serde_json::json;

    const KEY: &str = "test-key";
    const TOKEN: &str = "test-token";

    fn envelope(payload: Value) -> Vec<u8> {
        let mut ciphertext = vec![9; 16];
        let key = Sha256::digest(KEY.as_bytes());
        let plaintext = serde_json::to_vec(&payload).unwrap();
        let mut buffer = vec![0; plaintext.len() + 16];
        buffer[..plaintext.len()].copy_from_slice(&plaintext);
        let encrypted = cbc::Encryptor::<Aes256>::new_from_slices(&key, &ciphertext)
            .unwrap()
            .encrypt_padded_mut::<Pkcs7>(&mut buffer, plaintext.len())
            .unwrap();
        ciphertext.extend_from_slice(encrypted);
        serde_json::to_vec(&json!({"encrypt": STANDARD.encode(ciphertext)})).unwrap()
    }

    #[test]
    fn verifies_encrypted_url_challenge_with_token() {
        let payload = json!({
            "type": "url_verification",
            "token": TOKEN,
            "challenge": "verify-me"
        });
        let body = envelope(payload.clone());
        let headers = HeaderMap::new();
        assert_eq!(
            verify_event(&headers, &body, Some(KEY), Some(TOKEN)).unwrap(),
            payload
        );
        assert!(verify_event(&headers, &body, Some(KEY), Some("invalid")).is_err());
    }

    #[test]
    fn verifies_signature_over_original_envelope() {
        let payload = json!({"schema": "2.0", "header": {"event_id": "test-event"}});
        let body = envelope(payload.clone());
        let mut headers = HeaderMap::new();
        let mut hash = Sha256::new();
        hash.update(format!("1710000000test-nonce{KEY}").as_bytes());
        hash.update(&body);
        let signature = hex::encode(hash.finalize());
        assert!(verify_event(&headers, &body, Some(KEY), Some(TOKEN)).is_err());
        headers.insert("x-lark-request-timestamp", "1710000000".parse().unwrap());
        headers.insert("x-lark-request-nonce", "test-nonce".parse().unwrap());
        headers.insert("x-lark-signature", signature.parse().unwrap());
        assert_eq!(
            verify_event(&headers, &body, Some(KEY), Some(TOKEN)).unwrap(),
            payload
        );
        let mut tampered = body;
        tampered.push(b' ');
        assert!(verify_event(&headers, &tampered, Some(KEY), Some(TOKEN)).is_err());
    }

    #[test]
    fn plaintext_events_require_matching_token() {
        let payload = json!({"schema": "2.0", "header": {"token": TOKEN}});
        let body = serde_json::to_vec(&payload).unwrap();
        let headers = HeaderMap::new();
        assert_eq!(
            verify_event(&headers, &body, None, Some(TOKEN)),
            Ok(payload)
        );
        assert!(verify_event(&headers, &body, None, None).is_err());
        assert!(verify_event(&headers, &body, Some(KEY), Some(TOKEN)).is_err());
    }

    #[test]
    fn feishu_send_body_attaches_bounded_uuid_and_classifies_outcomes() {
        let short = build_send_message_body("oc_test_1", "{\"text\":\"hi\"}", Some("req-001"));
        assert_eq!(short["uuid"], json!("req-001"));

        let long_id = "x".repeat(80);
        let hashed = feishu_idempotency_uuid(&long_id);
        assert_eq!(hashed.len(), FEISHU_MAX_UUID_LEN);
        assert_eq!(hashed, feishu_idempotency_uuid(&long_id));

        // 2xx + code 0 => Accepted (never conflated with Delivered/Read)
        assert_eq!(
            classify_send_response(Ok((
                reqwest::StatusCode::OK,
                Ok(json!({"code": 0, "data": {"message_id": "om_1"}}))
            ))),
            ReceiptStatus::Accepted
        );
        // Lost response / transport error after dispatch => Uncertain (forbids auto-resend)
        assert_eq!(
            classify_send_response(Err("connection reset".into())),
            ReceiptStatus::Uncertain
        );
        assert!(classify_send_response(Err("timeout".into())).forbids_auto_resend());
        // HTTP 200 with invalid JSON after accept => Uncertain
        assert_eq!(
            classify_send_response(Ok((reqwest::StatusCode::OK, Err("eof".into())))),
            ReceiptStatus::Uncertain
        );
        // HTTP 200 with missing or non-integer `code` cannot prove rejection => Uncertain
        for payload in [json!({}), json!(null), json!({"code": "0"})] {
            assert_eq!(
                classify_send_response(Ok((reqwest::StatusCode::OK, Ok(payload)))),
                ReceiptStatus::Uncertain
            );
        }
        // Distinct outbound notification IDs produce distinct bounded Feishu UUIDs
        let approval_uuid = feishu_idempotency_uuid("feishu_notify:ch-1:run-1:evt-approval");
        let done_uuid = feishu_idempotency_uuid("feishu_notify:ch-1:run-1:evt-completed");
        assert_ne!(approval_uuid, done_uuid);
        assert!(approval_uuid.len() <= FEISHU_MAX_UUID_LEN);
        assert!(done_uuid.len() <= FEISHU_MAX_UUID_LEN);
        // Explicit 4xx / non-zero code => Failed
        assert_eq!(
            classify_send_response(Ok((
                reqwest::StatusCode::BAD_REQUEST,
                Ok(json!({"code": 230001, "msg": "invalid receive_id"}))
            ))),
            ReceiptStatus::Failed
        );
        assert_eq!(
            classify_send_response(Ok((
                reqwest::StatusCode::OK,
                Ok(json!({"code": 99991663, "msg": "token invalid"}))
            ))),
            ReceiptStatus::Failed
        );
    }
}
