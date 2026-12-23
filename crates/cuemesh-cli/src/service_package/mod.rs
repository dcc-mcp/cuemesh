//! Operator-managed remote service packages. No executable payload or install hooks.
mod descriptor;
mod registry;
#[cfg(test)]
mod tests;

use crate::failure::Failure;
use descriptor::{Pin, Trust};
use registry::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

type Result<T> = std::result::Result<T, &'static str>;
const REGISTRY_LIMIT: usize = 256 * 1024;
const PACKAGE_LIMIT: usize = 64 * 1024;

#[derive(clap::Args)]
pub struct Args {
    /// Operator-maintained allowlist. Never take this from a package server.
    #[arg(long, env = "CUEMESH_PACKAGE_TRUST")]
    trust: PathBuf,
    #[arg(long, env = "CUEMESH_GATEWAY_FILE")]
    gateway: PathBuf,
    #[command(subcommand)]
    action: Action,
}

#[derive(clap::Subcommand)]
enum Action {
    /// Import an offline descriptor or fetch from its exact pinned URL. No activation.
    Install {
        id: String,
        version: String,
        #[arg(long)]
        file: Option<PathBuf>,
    },
    /// Install a staged connection in the registry without creating any app grants.
    Enable {
        id: String,
        version: String,
        #[arg(long)]
        allow_bound: bool,
    },
    /// Restore the previous trusted connection or remove an unbound first install.
    Rollback {
        id: String,
        #[arg(long)]
        allow_bound: bool,
    },
    /// Inspect pins offline. Optionally exercise one granted read through a local gateway.
    Doctor {
        #[arg(long,requires_all=["alias","read"])]
        probe: Option<String>,
        #[arg(long, requires = "probe")]
        alias: Option<String>,
        #[arg(long, requires = "probe")]
        read: Option<String>,
        #[arg(long, requires = "probe")]
        input: Option<PathBuf>,
    },
}

pub async fn run(args: Args) -> std::result::Result<(), Failure> {
    let result = execute(args).await.map_err(Failure::configuration)?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

fn platform() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}
fn hash(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn read(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let f = File::open(path).map_err(|_| "file unavailable")?;
    if !f.metadata().is_ok_and(|m| m.is_file()) {
        return Err("expected regular file");
    }
    f.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "read failed")?;
    if bytes.len() > limit {
        return Err("file exceeds size limit");
    }
    Ok(bytes)
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .connect_timeout(Duration::from_secs(4))
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|_| "HTTP unavailable")
}

async fn transfer(request: reqwest::RequestBuilder) -> Result<Vec<u8>> {
    let mut response = request.send().await.map_err(|_| "request failed")?;
    match response.status().as_u16() {
        200 => (),
        401 | 403 => return Err("authorization required"),
        300..=399 => return Err("redirect refused"),
        _ => return Err("unexpected HTTP status"),
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "incomplete response")? {
        if chunk.len() > PACKAGE_LIMIT - bytes.len() {
            return Err("response exceeds size limit");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn execute(args: Args) -> Result<Value> {
    // Never hold the registry lock during network I/O. Re-read trust before staging.
    let download = if let Action::Install { id, version, file } = &args.action {
        let policy = Trust::load(&args.trust)?;
        let pin = policy.find(id, version)?;
        Some(match file {
            Some(path) => read(path, PACKAGE_LIMIT)?,
            None => transfer(client()?.get(descriptor::url(&pin.source)?)).await?,
        })
    } else {
        None
    };
    let store = Store::open(&args.gateway)?;
    let trust = Trust::load(&args.trust)?;
    match args.action {
        Action::Install { id, version, .. } => {
            let pin = trust.find(&id, &version)?;
            store.stage(pin, &download.ok_or("missing descriptor")?)?;
            Ok(json!({"id":id,"version":version,"state":"installed"}))
        }
        Action::Enable {
            id,
            version,
            allow_bound,
        } => store.change(&trust, &id, Some(trust.find(&id, &version)?), allow_bound),
        Action::Rollback { id, allow_bound } => store.change(&trust, &id, None, allow_bound),
        Action::Doctor {
            probe,
            alias,
            read: operation,
            input,
        } => {
            let mut report = store.inspect(&trust)?;
            if let Some(origin) = probe {
                let op = operation.ok_or("expected read operation")?;
                let alias = alias.ok_or("expected alias")?;
                let key = std::env::var("CUEMESH_APP_KEY").map_err(|_| "authorization required")?;
                let id = store.authorize_read(&trust, &hash(&key), &alias, &op)?;
                drop(store);
                let body = match input {
                    Some(path) => serde_json::from_slice::<Value>(&read(&path, PACKAGE_LIMIT)?)
                        .map_err(|_| "invalid input")?,
                    None => json!({}),
                };
                probe_read(&origin, &alias, &op, &id, &key, body).await?;
                report["verified_read"] = json!({"connection":id,"operation":op});
            }
            Ok(report)
        }
    }
}

async fn probe_read(
    origin: &str,
    alias: &str,
    op: &str,
    id: &str,
    key: &str,
    body: Value,
) -> Result<()> {
    let url = descriptor::url(&format!("{origin}/"))?;
    if url.origin().ascii_serialization() != origin
        || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
        || !body.is_object()
    {
        return Err("expected loopback gateway origin and object input");
    }
    let request = client()?
        .post(format!("{origin}/v1/services/{alias}/{op}"))
        .bearer_auth(key)
        .header("X-CueMesh-Connection", id)
        .json(&body);
    serde_json::from_slice::<Value>(&transfer(request).await?)
        .map_err(|_| "invalid gateway response")?;
    Ok(())
}
