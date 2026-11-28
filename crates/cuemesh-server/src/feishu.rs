use aes::Aes256;
use base64::{engine::general_purpose::STANDARD, Engine};
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, KeyIvInit};
use http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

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
}
