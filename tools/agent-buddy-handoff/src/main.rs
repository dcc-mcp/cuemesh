mod follow;
mod job;
use cuemesh_shay::Buddy;
use chrono::{DateTime, Utc};
use job::Job;
use serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};
use tokio::{
    net::windows::named_pipe::ServerOptions,
    time::{sleep, timeout, Instant},
};

type Result<T> = std::result::Result<T, &'static str>;
fn valid(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

struct Api {
    client: reqwest::Client,
    port: u16,
}
impl Api {
    async fn get(&self, path: &str) -> Result<Value> {
        self.lookup(path)
            .await?
            .ok_or("access denied or resource unavailable")
    }

    async fn lookup(&self, path: &str) -> Result<Option<Value>> {
        let mut res = self
            .client
            .get(format!("http://127.0.0.1:{}/api/v1/{path}", self.port))
            .send()
            .await
            .map_err(|_| "CueMesh unavailable")?;
        if res.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !res.status().is_success() {
            return Err("access denied or resource unavailable");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| "incomplete response")? {
            if bytes.len() + chunk.len() > 2 * 1024 * 1024 {
                return Err("response limit exceeded");
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "invalid response")
    }
}

fn timestamp(value: &Value) -> Result<DateTime<Utc>> {
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or("missing timestamp")
}
fn children(data: &Value) -> Result<&Vec<Value>> {
    data["children"].as_array().ok_or("invalid children list")
}
fn active(data: &Value) -> bool {
    data["kind"] == "prompt"
        && data["status"] == "running"
        && timestamp(&data["updated_at"])
            .is_ok_and(|t| (0..120).contains(&(Utc::now() - t).num_seconds()))
}

async fn watch() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (port, target, worker, tool, following) = match args.as_slice() {
        [port, run, worker, tool] => (port, run, worker, tool, false),
        [mode, port, session, worker, tool] if mode == "follow" => {
            (port, session, worker, tool, true)
        }
        _ => return Err("usage: cuemesh-shay PORT PARENT_RUN WORKER_AGENT EXACT_TOOL or cuemesh-shay follow PORT SESSION_ID WORKER_AGENT EXACT_TOOL"),
    };
    let port = port
        .parse::<u16>()
        .ok()
        .filter(|p| *p > 0)
        .ok_or("invalid port")?;
    if !valid(target)
        || !valid(worker)
        || !valid(tool)
        || tool.to_ascii_lowercase().contains("search")
    {
        return Err("invalid scope or tool");
    }
    let key = std::env::var("CUEMESH_TOKEN")
        .ok()
        .filter(|k| !k.trim().is_empty())
        .ok_or("provide CUEMESH_TOKEN to this process")?;
    let mut headers = reqwest::header::HeaderMap::new();
    let mut auth = reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))
        .map_err(|_| "invalid credential")?;
    auth.set_sensitive(true);
    headers.insert(reqwest::header::AUTHORIZATION, auth);
    let api = Api {
        port,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .default_headers(headers)
            .build()
            .map_err(|_| "HTTP configuration error")?,
    };
    follow::observe(&api, target, worker, tool, following).await
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let result = tokio::select! {r=watch()=>r,_=tokio::signal::ctrl_c()=>Ok(())};
    if let Err(reason) = result {
        eprintln!("CueMesh Shay: {reason}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}
