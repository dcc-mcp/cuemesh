//! Stdio-to-HTTP JSON-RPC MCP bridge (`cuemesh mcp`) so local Agents that launch
//! MCP servers over `stdio` (`command: "cuemesh", args: ["mcp"]`) connect
//! transparently to the running CueMesh Artifact MCP endpoint (`/mcp`).

use crate::endpoint;
use crate::failure::Failure;
use crate::home::Home;
use clap::Args;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Args, Clone, Debug)]
pub struct McpArgs {
    #[arg(
        long,
        env = "CUEMESH_MCP_URL",
        help = "Explicit CueMesh /mcp HTTP endpoint (auto-discovered from CUEMESH_HOME when omitted)"
    )]
    pub endpoint: Option<String>,
    #[arg(long, env = "CUEMESH_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
}

pub async fn run(args: McpArgs) -> Result<(), Failure> {
    let mcp_url = args.endpoint.unwrap_or_else(|| {
        let home = Home::current();
        if let Some(ep) = endpoint::read(&home.endpoint()).filter(endpoint::Endpoint::is_live) {
            let bind = if ep.bind.ip().is_unspecified() {
                format!("127.0.0.1:{}", ep.bind.port())
            } else {
                ep.bind.to_string()
            };
            format!("http://{bind}/mcp")
        } else {
            "http://127.0.0.1:7474/mcp".to_string()
        }
    });

    let client = reqwest::Client::new();
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut stdout = tokio::io::stdout();

    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|err| Failure::runtime(format!("stdin read error: {err}")))?
    {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<Value>(trimmed) else {
            let err_reply = json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": "Parse error" }
            });
            write_line(&mut stdout, &err_reply).await?;
            continue;
        };

        let is_notification = parsed.get("id").is_none();
        let req_id = parsed.get("id").cloned().unwrap_or(Value::Null);

        let mut req = client
            .post(&mcp_url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .json(&parsed);
        if let Some(ref tok) = args.token {
            if !tok.trim().is_empty() {
                req = req.bearer_auth(tok.trim());
            }
        }

        match req.send().await {
            Ok(resp) => {
                if is_notification || resp.status() == reqwest::StatusCode::ACCEPTED {
                    continue;
                }
                match resp.json::<Value>().await {
                    Ok(reply) => write_line(&mut stdout, &reply).await?,
                    Err(err) => {
                        let err_reply = json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": { "code": -32603, "message": format!("Invalid upstream MCP JSON: {err}") }
                        });
                        write_line(&mut stdout, &err_reply).await?;
                    }
                }
            }
            Err(err) => {
                if !is_notification {
                    let err_reply = json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": { "code": -32000, "message": format!("CueMesh service unreachable at {mcp_url}: {err}") }
                    });
                    write_line(&mut stdout, &err_reply).await?;
                }
            }
        }
    }

    Ok(())
}

async fn write_line(out: &mut tokio::io::Stdout, payload: &Value) -> Result<(), Failure> {
    let mut bytes = serde_json::to_vec(payload)
        .map_err(|err| Failure::runtime(format!("serialize error: {err}")))?;
    bytes.push(b'\n');
    out.write_all(&bytes)
        .await
        .map_err(|err| Failure::runtime(format!("stdout write error: {err}")))?;
    out.flush()
        .await
        .map_err(|err| Failure::runtime(format!("stdout flush error: {err}")))?;
    Ok(())
}
