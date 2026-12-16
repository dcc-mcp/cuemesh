//! Stdio-to-HTTP JSON-RPC MCP bridge (`cuemesh mcp` / `cuemesh mcp --mode super-agent`) so
//! local Agents (Codex, WorkBuddy, Claude Code, Cursor) launching MCP servers over `stdio`
//! connect transparently to CueMesh's `/mcp/super-agent` (lean 7-tool Super Agent surface)
//! or legacy `/mcp` endpoint while forwarding anti-recursion call lineage.

use crate::endpoint;
use crate::failure::Failure;
use crate::home::Home;
use clap::{Args, Subcommand, ValueEnum};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(ValueEnum, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum McpMode {
    /// Lean `super-agent` MCP surface (`/mcp/super-agent`, <= 7 meta-tools + SEP-2640 skills).
    #[value(name = "super-agent", alias = "superagent", alias = "super_agent")]
    SuperAgent,
    /// Full backward-compatible legacy `/mcp` surface.
    #[default]
    #[value(name = "legacy", alias = "full")]
    Legacy,
}

impl McpMode {
    fn path_suffix(self) -> &'static str {
        match self {
            Self::SuperAgent => "/mcp/super-agent",
            Self::Legacy => "/mcp",
        }
    }
}

#[derive(Args, Clone, Debug)]
pub struct McpArgs {
    #[command(subcommand)]
    pub command: Option<McpSubcommand>,
    #[arg(
        long,
        global = true,
        value_enum,
        default_value_t = McpMode::Legacy,
        env = "CUEMESH_MCP_MODE",
        help = "MCP surface mode: 'super-agent' (lean <=7 meta-tools at /mcp/super-agent) or 'legacy' (/mcp)"
    )]
    pub mode: McpMode,
    #[arg(
        long,
        global = true,
        env = "CUEMESH_MCP_URL",
        help = "Explicit CueMesh MCP HTTP endpoint (overrides --mode and CUEMESH_HOME auto-discovery)"
    )]
    pub endpoint: Option<String>,
    #[arg(long, global = true, env = "CUEMESH_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    #[arg(
        long,
        global = true,
        env = "CUEMESH_CALLER",
        help = "Calling agent identity (e.g. codex, workbuddy, claude) for anti-recursion lineage"
    )]
    pub caller: Option<String>,
}

#[derive(Subcommand, Clone, Debug)]
pub enum McpSubcommand {
    /// Serve MCP over stdio bridging to CueMesh's Streamable HTTP MCP endpoint.
    Serve,
}

pub async fn run(args: McpArgs, base_url: Option<String>) -> Result<(), Failure> {
    let suffix = args.mode.path_suffix();
    let mcp_url = args
        .endpoint
        .or_else(|| {
            base_url.map(|u| {
                let trimmed = u.trim().trim_end_matches('/');
                if trimmed.ends_with("/mcp/super-agent") || trimmed.ends_with("/mcp") {
                    trimmed.to_string()
                } else {
                    format!("{trimmed}{suffix}")
                }
            })
        })
        .unwrap_or_else(|| {
            let home = Home::current();
            if let Some(ep) = endpoint::read(&home.endpoint()).filter(endpoint::Endpoint::is_live) {
                let bind = if ep.bind.ip().is_unspecified() {
                    format!("127.0.0.1:{}", ep.bind.port())
                } else {
                    ep.bind.to_string()
                };
                format!("http://{bind}{suffix}")
            } else {
                format!("http://127.0.0.1:7474{suffix}")
            }
        });

    let call_depth = std::env::var("CUEMESH_CALL_DEPTH")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let call_chain = std::env::var("CUEMESH_CALL_CHAIN")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let caller = args
        .caller
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let client = reqwest::Client::new();
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut stdout = tokio::io::stdout();
    let mut session_id: Option<String> = None;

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
        if let Some(ref sid) = session_id {
            req = req.header("mcp-session-id", sid);
        }
        if let Some(ref c) = caller {
            req = req.header("x-cuemesh-caller", c);
        }
        if let Some(ref d) = call_depth {
            req = req.header("x-cuemesh-call-depth", d);
        }
        if let Some(ref ch) = call_chain {
            req = req.header("x-cuemesh-call-chain", ch);
        }

        match req.send().await {
            Ok(resp) => {
                if let Some(sid) = resp
                    .headers()
                    .get("mcp-session-id")
                    .and_then(|v| v.to_str().ok())
                {
                    session_id = Some(sid.to_owned());
                }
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
