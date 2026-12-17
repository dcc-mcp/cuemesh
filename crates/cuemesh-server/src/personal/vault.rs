//! Local authenticated encryption vault for Personal Agent channel & integration credentials
//! (WeCom Bot Secret, Personal WeChat iLink Token, GitHub OAuth/PAT Token).
//!
//! Format: `enc_v1:<base64(iv[16] || ciphertext || hmac_sha256[32])>`
//! - Cipher: AES-256-CBC with PKCS7 padding
//! - MAC: Encrypt-then-MAC HMAC-SHA256 over `"enc_v1" || iv || ciphertext`, verified in
//!   constant time via `subtle::ConstantTimeEq` prior to decryption.
//! - Key source: `CUEMESH_SECRET_VAULT_KEY` (or `CUEMESH_WECOM_SECRET_KEY`), falling back to a
//!   randomly generated 32-byte key persisted at `<personal_base>/_vault.key`.

use aes::cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use subtle::ConstantTimeEq;
use uuid::Uuid;

type Aes256CbcEnc = cbc::Encryptor<aes::Aes256>;
type Aes256CbcDec = cbc::Decryptor<aes::Aes256>;
type HmacSha256 = Hmac<Sha256>;

const VAULT_PREFIX: &str = "enc_v1:";

fn vault_key_path(base_dir: &Path) -> PathBuf {
    base_dir.join("_vault.key")
}

fn env_master_key() -> Option<[u8; 32]> {
    let env_key = std::env::var("CUEMESH_SECRET_VAULT_KEY")
        .or_else(|_| std::env::var("CUEMESH_WECOM_SECRET_KEY"))
        .ok()?;
    let trimmed = env_key.trim();
    if trimmed.is_empty() {
        return None;
    }
    let digest = Sha256::digest(trimmed.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Some(out)
}

fn read_master_key_file(base_dir: &Path) -> Option<[u8; 32]> {
    let raw = fs::read_to_string(vault_key_path(base_dir)).ok()?;
    let decoded = hex::decode(raw.trim()).ok()?;
    if decoded.len() != 32 {
        return None;
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&decoded);
    Some(out)
}

#[cfg(unix)]
fn make_key_file_private(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn make_key_file_private(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Publish a brand-new key file atomically, so concurrent creators cannot each
/// persist a different key. The file is created owner-only before any key bytes
/// are written, avoiding a window where the key is readable by other local users.
fn publish_new_key(key_file: &Path, hex_key: &str) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = key_file.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(key_file)?;
    file.write_all(hex_key.as_bytes())
}

/// Load the existing master key without creating or replacing one. Used by
/// decryption so a missing/corrupt key never produces a fresh key silently.
fn load_master_key(base_dir: &Path) -> Option<[u8; 32]> {
    env_master_key().or_else(|| read_master_key_file(base_dir))
}

/// Load the existing master key, or publish a single new key shared by all
/// concurrent callers. Errors are propagated so ciphertext is never written
/// with a key that could not be persisted.
fn load_or_create_master_key(base_dir: &Path) -> Result<[u8; 32], String> {
    if let Some(key) = env_master_key() {
        return Ok(key);
    }
    let key_file = vault_key_path(base_dir);
    if key_file.exists() {
        // An existing key must be made private before it is reused for writes,
        // and the operation fails if private permissions cannot be established.
        make_key_file_private(&key_file)
            .map_err(|e| format!("vault key permissions error: {e}"))?;
        return read_master_key_file(base_dir)
            .ok_or_else(|| "vault key file is corrupt".to_string());
    }

    // Generate 32 random bytes from two UUIDv4 values (CSPRNG-backed via getrandom).
    let mut seed = [0u8; 32];
    seed[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    let hex_key = hex::encode(seed);

    match publish_new_key(&key_file, &hex_key) {
        Ok(()) => Ok(seed),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            // Another caller published its key first; use that key so both
            // callers encrypt with the same master key.
            read_master_key_file(base_dir)
                .ok_or_else(|| "vault key file is not yet readable".to_string())
        }
        Err(e) => Err(format!("vault key persistence error: {e}")),
    }
}

fn derive_subkeys(master: &[u8; 32]) -> ([u8; 32], [u8; 32]) {
    let mut enc_hash = Sha256::new();
    enc_hash.update(b"cuemesh-vault-enc-v1:");
    enc_hash.update(master);
    let enc_digest = enc_hash.finalize();

    let mut mac_hash = Sha256::new();
    mac_hash.update(b"cuemesh-vault-mac-v1:");
    mac_hash.update(master);
    let mac_digest = mac_hash.finalize();

    let mut enc_key = [0u8; 32];
    let mut mac_key = [0u8; 32];
    enc_key.copy_from_slice(&enc_digest);
    mac_key.copy_from_slice(&mac_digest);
    (enc_key, mac_key)
}

/// Encrypts a plaintext credential for local at-rest storage.
/// Returns an empty string when `plaintext` is empty/whitespace.
pub(crate) fn encrypt_secret(base_dir: &Path, plaintext: &str) -> Result<String, String> {
    let trimmed = plaintext.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let master = load_or_create_master_key(base_dir)?;
    let (enc_key, mac_key) = derive_subkeys(&master);
    let iv = *Uuid::new_v4().as_bytes();

    let pt = trimmed.as_bytes();
    let mut buf = vec![0u8; pt.len() + 16];
    buf[..pt.len()].copy_from_slice(pt);
    let ct = Aes256CbcEnc::new(&enc_key.into(), &iv.into())
        .encrypt_padded_mut::<Pkcs7>(&mut buf, pt.len())
        .map_err(|_| "vault encryption padding error".to_string())?;

    let mut mac =
        <HmacSha256 as Mac>::new_from_slice(&mac_key).map_err(|_| "vault mac init error")?;
    mac.update(b"enc_v1");
    mac.update(&iv);
    mac.update(ct);
    let tag = mac.finalize().into_bytes();

    let mut payload = Vec::with_capacity(16 + ct.len() + 32);
    payload.extend_from_slice(&iv);
    payload.extend_from_slice(ct);
    payload.extend_from_slice(&tag);
    Ok(format!("{VAULT_PREFIX}{}", B64.encode(payload)))
}

/// Decrypts a vault-encrypted credential. Returns `None` for legacy one-way SHA-256 placeholders
/// (`sealed_sha256:...`), empty strings, or corrupted/tampered ciphertexts.
pub(crate) fn decrypt_secret(base_dir: &Path, encoded: &str) -> Option<String> {
    let rest = encoded.trim().strip_prefix(VAULT_PREFIX)?;
    let raw = B64.decode(rest).ok()?;
    if raw.len() < 16 + 16 + 32 {
        return None;
    }
    let iv = &raw[..16];
    let ct = &raw[16..raw.len() - 32];
    let tag = &raw[raw.len() - 32..];

    let master = load_master_key(base_dir)?;
    let (enc_key, mac_key) = derive_subkeys(&master);

    let mut mac = <HmacSha256 as Mac>::new_from_slice(&mac_key).ok()?;
    mac.update(b"enc_v1");
    mac.update(iv);
    mac.update(ct);
    let expected = mac.finalize().into_bytes();
    if expected.as_slice().ct_eq(tag).unwrap_u8() != 1 {
        return None;
    }

    let mut buf = ct.to_vec();
    let pt = Aes256CbcDec::new_from_slices(&enc_key, iv)
        .ok()?
        .decrypt_padded_mut::<Pkcs7>(&mut buf)
        .ok()?;
    String::from_utf8(pt.to_vec()).ok()
}

/// Returns a safe masked representation of a secret for UI display (never exposes full token).
pub(crate) fn mask_secret(plaintext: &str) -> String {
    let t = plaintext.trim();
    if t.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = t.chars().collect();
    if chars.len() <= 8 {
        return "••••".to_string();
    }
    let prefix: String = chars.iter().take(4).collect();
    let suffix: String = chars.iter().skip(chars.len() - 4).collect();
    format!("{prefix}••••{suffix}")
}

/// Percent-encodes a single URL query parameter value safely (RFC 3986 unreserved set).
pub(crate) fn url_encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push_str(&format!("%{byte:02X}"));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_round_trips_and_rejects_tampering() {
        let tmp = tempfile::tempdir().unwrap();
        let secret = "ghp_super_secret_token_987654321";
        let enc = encrypt_secret(tmp.path(), secret).unwrap();
        assert!(enc.starts_with(VAULT_PREFIX));
        assert!(!enc.contains(secret));
        assert_eq!(decrypt_secret(tmp.path(), &enc).as_deref(), Some(secret));

        // Legacy one-way SHA-256 placeholders cannot be decrypted.
        assert_eq!(
            decrypt_secret(tmp.path(), "sealed_sha256:abcdef0123456789"),
            None
        );

        // Tampering with a single byte must fail constant-time HMAC verification.
        let mut raw = B64.decode(enc.strip_prefix(VAULT_PREFIX).unwrap()).unwrap();
        raw[20] ^= 0xFF;
        let tampered = format!("{VAULT_PREFIX}{}", B64.encode(raw));
        assert_eq!(decrypt_secret(tmp.path(), &tampered), None);
    }

    #[test]
    fn decryption_never_creates_or_replaces_a_key_file() {
        // This test exercises the file-backed key path; skip it when an
        // environment override is in effect (that path never writes a key file).
        if env_master_key().is_some() {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let key_path = vault_key_path(tmp.path());

        // Decrypting a vault payload with no key present must return None and
        // must not create a brand-new key file.
        let enc = encrypt_secret(tmp.path(), "first-secret").unwrap();
        let saved = fs::read_to_string(&key_path).unwrap();
        fs::remove_file(&key_path).unwrap();
        assert_eq!(decrypt_secret(tmp.path(), &enc), None);
        assert!(!key_path.exists(), "decrypt must not create a key file");

        // Restoring the original key makes the ciphertext readable again.
        fs::write(&key_path, &saved).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(
            decrypt_secret(tmp.path(), &enc).as_deref(),
            Some("first-secret")
        );
    }

    #[test]
    fn mask_secret_hides_middle_characters() {
        assert_eq!(mask_secret(""), "");
        assert_eq!(mask_secret("short"), "••••");
        assert_eq!(mask_secret("ghp_1234567890abcd"), "ghp_••••abcd");
    }
}
