use super::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Trust {
    version: u32,
    pub pins: Vec<Pin>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pin {
    pub id: String,
    pub version: String,
    pub source: String,
    pub sha256: String,
    // Only the local operator can select a secret. Publishers cannot request one.
    secret_ref: String,
    origin: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Package {
    schema: u32,
    version: String,
    source: String,
    host_min: String,
    host_before: String,
    platforms: Vec<String>,
    launch: String,
    connection: Plugin,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Plugin {
    id: String,
    name: String,
    aliases: Vec<String>,
    protocol: String,
    version: String,
    origin: String,
    operations: Vec<String>,
    writes: Vec<String>,
}

pub(super) fn valid(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && !matches!(s, "." | "..")
}

// Package v1 supports stable SemVer releases only, with a half-open host range.
fn release(s: &str) -> Result<[u64; 3]> {
    let mut parts = s.split('.');
    let mut result = [0; 3];
    for n in &mut result {
        let part = parts.next().ok_or("invalid stable semver")?;
        *n = part.parse().map_err(|_| "invalid stable semver")?;
        if part != n.to_string() {
            return Err("invalid stable semver");
        }
    }
    if parts.next().is_some() {
        return Err("invalid stable semver");
    }
    Ok(result)
}

pub(super) fn url(s: &str) -> Result<reqwest::Url> {
    let u = reqwest::Url::parse(s).map_err(|_| "invalid URL")?;
    if u.as_str() != s
        || u.host_str().is_none()
        || !u.username().is_empty()
        || u.password().is_some()
        || u.query().is_some()
        || u.fragment().is_some()
        || !(u.scheme() == "https"
            || (u.scheme() == "http" && matches!(u.host_str(), Some("127.0.0.1" | "[::1]"))))
    {
        return Err("expected canonical HTTPS or literal loopback HTTP URL without credentials, query or fragment");
    }
    Ok(u)
}

impl Trust {
    pub fn load(path: &Path) -> Result<Self> {
        let trust: Self = serde_json::from_slice(&read(path, REGISTRY_LIMIT)?)
            .map_err(|_| "invalid trust document")?;
        let mut ids = HashSet::new();
        let mut hashes = HashSet::new();
        if trust.version != 1 {
            return Err("unsupported trust version");
        }
        for p in &trust.pins {
            url(&p.source)?;
            release(&p.version)?;
            if !valid(&p.id)
                || !ids.insert((&p.id, &p.version))
                || !hashes.insert(&p.sha256)
                || p.sha256.len() != 64
                || !p
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || !p.secret_ref.strip_prefix("env:").is_some_and(valid)
                || url(&format!("{}/", p.origin))?
                    .origin()
                    .ascii_serialization()
                    != p.origin
            {
                return Err("invalid or ambiguous trust pin");
            }
        }
        Ok(trust)
    }

    pub fn find(&self, id: &str, version: &str) -> Result<&Pin> {
        self.pins
            .iter()
            .find(|p| p.id == id && p.version == version)
            .ok_or("release is not trusted")
    }
}

impl Pin {
    pub fn verify(&self, bytes: &[u8]) -> Result<Value> {
        self.verify_with_host(bytes, env!("CARGO_PKG_VERSION"))
    }

    #[cfg(test)]
    pub(super) fn verify_for_host(&self, bytes: &[u8], host_version: &str) -> Result<Value> {
        self.verify_with_host(bytes, host_version)
    }

    fn verify_with_host(&self, bytes: &[u8], host_version: &str) -> Result<Value> {
        if hash(bytes) != self.sha256 {
            return Err("descriptor digest mismatch");
        }
        let p: Package = serde_json::from_slice(bytes).map_err(|_| "invalid descriptor")?;
        let c = p.connection;
        if p.schema != 1 || p.launch != "remote" || c.protocol != "plugin" || c.version != "1" {
            return Err("incompatible protocol or launch mode");
        }
        if p.version != self.version
            || p.source != self.source
            || c.id != self.id
            || c.origin != self.origin
        {
            return Err("descriptor differs from operator pin");
        }
        let host = release(host_version)?;
        if host < release(&p.host_min)? || host >= release(&p.host_before)? {
            return Err("incompatible host version");
        }
        if !p.platforms.contains(&platform()) {
            return Err("incompatible platform or architecture");
        }
        if std::iter::once(&c.name)
            .chain(&c.aliases)
            .any(|s| s.trim().is_empty() || s.len() > 128 || s.chars().any(char::is_control))
        {
            return Err("invalid plugin label");
        }
        let mut seen = HashSet::new();
        for op in c.operations.iter().chain(&c.writes) {
            if !valid(op)
                || !op.contains('.')
                || op.split('.').any(str::is_empty)
                || !seen.insert(op)
            {
                return Err("invalid or ambiguous permission");
            }
        }
        if seen.is_empty() {
            return Err("missing permissions");
        }
        let mut connection = json!(c);
        connection["secret_ref"] = json!(self.secret_ref);
        Ok(connection)
    }
}
