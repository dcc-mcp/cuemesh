use super::*;
use cuemesh_lifecycle::InstanceLock;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, io::Write};

fn builtin_reads(c: &Value) -> &'static [&'static str] {
    match (c["protocol"].as_str(), c["version"].as_str()) {
        (Some("openai"), Some("v1")) => &["models.list"],
        (Some("multica"), Some("v1")) => &["work.get"],
        (Some("shotgrid"), Some("v1")) => &["work.get", "work.list"],
        (Some("github"), Some("1")) => &["github.pulls.list"],
        _ => &[],
    }
}

fn gh_available() -> bool {
    std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .filter(|p| p.is_absolute())
        .any(|p| {
            p.join(if cfg!(windows) { "gh.exe" } else { "gh" })
                .is_file()
        })
}

fn access(r: &Value, id: &Value) -> &'static str {
    if r["apps"].as_array().is_some_and(|apps| {
        apps.iter().any(|a| {
            a["bindings"]
                .as_array()
                .is_some_and(|bs| bs.iter().any(|b| b["connection"] == *id))
        })
    }) {
        "bound"
    } else {
        "authorization_required"
    }
}

// The registry itself is the commit point. A receipt for the *new* connection
// is durable before replacement. A crash leaves the prior receipt selectable.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    active: String,
    previous: Option<String>,
}

pub(super) struct Store {
    path: PathBuf,
    root: PathBuf,
    _lock: InstanceLock,
}

fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().ok_or("missing parent")?;
    let mut f = tempfile::NamedTempFile::new_in(dir).map_err(|_| "cannot stage file")?;
    f.write_all(bytes)
        .and_then(|_| f.as_file().sync_all())
        .map_err(|_| "cannot sync file")?;
    f.persist(path).map_err(|_| "cannot replace file")?;
    #[cfg(unix)]
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot sync directory")?;
    Ok(())
}

fn array<'a>(v: &'a Value, name: &str) -> Result<&'a [Value]> {
    v[name]
        .as_array()
        .map(Vec::as_slice)
        .ok_or("invalid gateway array")
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let path = path
            .canonicalize()
            .map_err(|_| "gateway file unavailable")?;
        let mut name = path.as_os_str().to_owned();
        name.push(".packages");
        let root = PathBuf::from(name);
        let lock = InstanceLock::acquire(&root.join("lock"))
            .map_err(|_| "package registry busy or inaccessible")?;
        Ok(Self {
            path,
            root,
            _lock: lock,
        })
    }

    fn registry(&self) -> Result<Value> {
        let bytes = read(&self.path, REGISTRY_LIMIT)?;
        if !cuemesh_server::validate_gateway_registry(&bytes) {
            return Err("invalid gateway registry");
        }
        let r: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid gateway JSON")?;
        if r["version"] != 1 {
            return Err("unsupported gateway version");
        }
        let mut ids = HashSet::new();
        for c in array(&r, "connections")? {
            if !ids.insert(c["id"].as_str().ok_or("missing connection ID")?) {
                return Err("duplicate connection");
            }
        }
        for a in array(&r, "apps")? {
            for b in array(a, "bindings")? {
                if !ids.contains(b["connection"].as_str().ok_or("missing connection")?)
                    || array(b, "capabilities")?.is_empty()
                {
                    return Err("invalid or dangling binding");
                }
            }
        }
        Ok(r)
    }

    fn staged(&self, pin: &Pin) -> PathBuf {
        self.root.join(format!("{}.json", pin.sha256))
    }

    pub fn stage(&self, pin: &Pin, bytes: &[u8]) -> Result<()> {
        pin.verify(bytes)?;
        replace(&self.staged(pin), bytes)
    }

    fn load(&self, pin: &Pin) -> Result<Value> {
        pin.verify(&read(&self.staged(pin), PACKAGE_LIMIT)?)
    }

    fn receipt_path(&self, c: &Value) -> PathBuf {
        self.root
            .join(format!("active-{}.json", hash(c.to_string())))
    }

    fn receipt(&self, c: &Value) -> Result<Receipt> {
        if c["protocol"] != "plugin" {
            return Err("cannot replace built-in connection");
        }
        let bytes = read(&self.receipt_path(c), PACKAGE_LIMIT)
            .map_err(|_| "unmanaged or modified connection")?;
        serde_json::from_slice(&bytes).map_err(|_| "invalid activation receipt")
    }

    pub fn change(
        &self,
        trust: &Trust,
        id: &str,
        enable: Option<&Pin>,
        allow_bound: bool,
    ) -> Result<Value> {
        let mut r = self.registry()?;
        let current = array(&r, "connections")?.iter().find(|c| c["id"] == id);
        let receipt = current.map(|c| self.receipt(c)).transpose()?;
        let pin = match enable {
            Some(p) => Some(p),
            None => {
                let previous = &receipt.as_ref().ok_or("no active package")?.previous;
                previous
                    .as_ref()
                    .map(|sha| {
                        trust
                            .pins
                            .iter()
                            .find(|p| p.id == id && p.sha256 == *sha)
                            .ok_or("previous release no longer trusted")
                    })
                    .transpose()?
            }
        };
        let next = pin.map(|p| self.load(p)).transpose()?;
        for a in array(&r, "apps")? {
            for b in array(a, "bindings")?
                .iter()
                .filter(|b| b["connection"] == id)
            {
                if !allow_bound {
                    return Err("bound connection requires --allow-bound");
                }
                let old = current.ok_or("missing connection")?;
                let new = next
                    .as_ref()
                    .ok_or("remove bindings before removing connection")?;
                if old["origin"] != new["origin"] || old["secret_ref"] != new["secret_ref"] {
                    return Err("unbind before changing destination or credential");
                }
                for cap in array(b, "capabilities")? {
                    let kind = if array(old, "writes")?.contains(cap) {
                        "writes"
                    } else {
                        "operations"
                    };
                    if !array(new, kind)?.contains(cap) {
                        return Err("incompatible grant");
                    }
                }
            }
        }
        let previous = receipt.map(|s| s.active);
        let identical = current == next.as_ref();
        let connections = r["connections"]
            .as_array_mut()
            .ok_or("invalid connections")?;
        connections.retain(|c| c["id"] != id);
        if let Some(c) = next.as_ref() {
            connections.push(c.clone())
        }
        let output = serde_json::to_vec(&r).map_err(|_| "invalid registry")?;
        if !cuemesh_server::validate_gateway_registry(&output) {
            return Err("activation would invalidate gateway registry");
        }
        if let (Some(c), Some(p)) = (next.as_ref(), pin) {
            if !identical && previous.as_ref() == Some(&p.sha256) {
                return Err("changed secret reference requires a new release");
            }
            if previous.as_ref() != Some(&p.sha256) {
                let state = Receipt {
                    active: p.sha256.clone(),
                    previous,
                };
                let bytes = serde_json::to_vec(&state).map_err(|_| "invalid receipt")?;
                replace(&self.receipt_path(c), &bytes)?;
            }
        }
        if !identical {
            replace(&self.path, &output)?
        }
        Ok(json!({"id":id,"active_version":pin.map(|p|&p.version)}))
    }

    pub fn inspect(&self, trust: &Trust) -> Result<Value> {
        let r = self.registry()?;
        let mut rows = Vec::new();
        for pin in &trust.pins {
            let mut row =
                json!({"id":pin.id,"version":pin.version,"state":"declared","enabled":false});
            let active = array(&r, "connections")?.iter().find(|c| c["id"] == pin.id);
            if let Some(c) = active {
                match self.receipt(c) {
                    Ok(rec) => row["enabled"] = json!(rec.active == pin.sha256),
                    Err(e) => row["conflict"] = json!(e),
                }
            }
            if self
                .staged(pin)
                .try_exists()
                .map_err(|_| "inaccessible package store")?
            {
                match self.load(pin) {
                    Err(e) => row["state"] = json!(e),
                    Ok(c) => {
                        row["state"] = json!("installed");
                        row["operations"] = c["operations"].clone();
                        row["writes"] = c["writes"].clone();
                        if row["enabled"] == true {
                            if active != Some(&c) {
                                return Err("receipt mismatch");
                            }
                            row["access"] = json!(access(&r, &c["id"]));
                        }
                    }
                }
            }
            rows.push(row)
        }
        let gh = gh_available();
        let mut builtins = Vec::new();
        let mut unverified = Vec::new();
        for c in array(&r, "connections")? {
            if c["protocol"] == "plugin" {
                let state = match self.receipt(c) {
                    Err(_) => "unmanaged",
                    Ok(receipt)
                        if !trust
                            .pins
                            .iter()
                            .any(|p| p.id == c["id"] && p.sha256 == receipt.active) =>
                    {
                        "untrusted"
                    }
                    Ok(_) => continue,
                };
                unverified.push(json!({"id":c["id"],"state":state}));
                continue;
            }
            let missing = c["protocol"] == "github" && !gh;
            let state = if missing {
                "dependency_missing"
            } else if builtin_reads(c).is_empty() {
                "probe_unsupported"
            } else {
                "configured"
            };
            builtins.push(json!({"id":c["id"],"protocol":c["protocol"],"version":c["version"],"state":state,"access":access(&r,&c["id"]),"reads":builtin_reads(c)}));
        }
        Ok(json!({
            "gateway_version":1, "package_schema":1, "host":env!("CARGO_PKG_VERSION"),
            "platform":platform(), "gh_on_path":gh, "builtins":builtins,
            "packages":rows, "unverified_connections":unverified, "verified_read":null
        }))
    }

    pub fn authorize_read(
        &self,
        trust: &Trust,
        key_hash: &str,
        alias: &str,
        op: &str,
    ) -> Result<String> {
        let r = self.registry()?;
        let denied = "read not authorized";
        let a = array(&r, "apps")?
            .iter()
            .find(|a| a["key_sha256"] == key_hash)
            .ok_or(denied)?;
        let b = array(a, "bindings")?
            .iter()
            .find(|b| b["alias"] == alias)
            .ok_or(denied)?;
        if !descriptor::valid(alias) || !array(b, "capabilities")?.contains(&json!(op)) {
            return Err(denied);
        }
        let c = array(&r, "connections")?
            .iter()
            .find(|c| c["id"] == b["connection"])
            .ok_or(denied)?;
        if c["protocol"] != "plugin" {
            if !builtin_reads(c).contains(&op) {
                return Err(denied);
            }
            return Ok(c["id"].as_str().ok_or(denied)?.to_owned());
        }
        let active = self.receipt(c)?.active;
        let p = trust
            .pins
            .iter()
            .find(|p| p.sha256 == active)
            .ok_or(denied)?;
        if self.load(p)? != *c || !array(c, "operations")?.contains(&json!(op)) {
            return Err(denied);
        }
        Ok(p.id.clone())
    }
}
