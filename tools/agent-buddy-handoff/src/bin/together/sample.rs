//! A minimal offline app-server and a real stdio tool. No network, DCC or model login.
use super::*;
use std::io::{BufRead, BufReader, Write};

fn reply(value: Value) {
    println!("{value}");
    let _ = std::io::stdout().flush();
}

pub fn tool() -> Result<()> {
    for line in std::io::stdin().lock().lines().map_while(ResultLine::ok) {
        let v: Value = serde_json::from_str(&line).map_err(|_| "invalid tool request")?;
        let id = &v["id"];
        let result = match v["method"].as_str() {
            Some("initialize") => {
                json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"offline-inspector","version":"1"}})
            }
            Some("notifications/initialized") => continue,
            Some("tools/call") if v["params"]["name"] == "inspect_scene" => {
                let mode = v["params"]["arguments"]["mode"]
                    .as_str()
                    .unwrap_or("success");
                // Deliberately paced batches let the user see the handoff.
                let mut names = std::collections::HashSet::new();
                let mut triangles = 0;
                let mut valid = true;
                for (name, faces) in [
                    ("camera", 0),
                    ("ground", 2),
                    ("cube", 12),
                    ("light", 0),
                    ("sphere", 960),
                    ("cone", 64),
                ] {
                    let name = if mode == "failure" && name == "cone" {
                        "cube"
                    } else {
                        name
                    };
                    valid &= names.insert(name);
                    triangles += faces;
                    std::thread::sleep(Duration::from_millis(
                        if mode == "cancel" || mode == "stop" {
                            3500
                        } else {
                            800
                        },
                    ));
                }
                json!({"content":[{"type":"text","text":format!("Offline sample: {} unique objects, {triangles} triangles, duplicate={}",names.len(),!valid)}],"isError":!valid})
            }
            _ => return Err("unsupported local operation"),
        };
        reply(json!({"jsonrpc":"2.0","id":id,"result":result}));
    }
    Ok(())
}

type ResultLine = std::io::Result<String>;
fn inspect(mode: &str) -> Result<bool> {
    let exe = std::env::current_exe().map_err(|_| "missing local runner")?;
    let mut child = Command::new(exe)
        .creation_flags(NO_WINDOW)
        .env_clear()
        .arg("--sample-tool")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "local tool start failed")?;
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut answer = false;
    for request in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"CueMesh sample","version":"1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"inspect_scene","arguments":{"mode":mode}}}),
    ] {
        writeln!(input, "{request}").map_err(|_| "local tool write failed")?;
        if request["id"].is_null() {
            continue;
        }
        let mut line = String::new();
        output
            .read_line(&mut line)
            .map_err(|_| "local tool read failed")?;
        let response: Value = serde_json::from_str(&line).map_err(|_| "invalid tool receipt")?;
        if response["id"] != request["id"] {
            return Err("wrong tool receipt");
        }
        if response["id"] == 2 {
            answer = response["result"]["isError"] == false
                && response["result"]["content"][0]["text"]
                    .as_str()
                    .is_some_and(|s| s.contains("6 unique objects, 1038 triangles"));
        }
    }
    drop(input);
    if !child.wait().is_ok_and(|s| s.success()) {
        return Err("local tool failed");
    }
    Ok(answer)
}

pub fn model(leader: bool) -> Result<()> {
    for line in std::io::stdin().lock().lines().map_while(ResultLine::ok) {
        let req: Value = serde_json::from_str(&line).map_err(|_| "invalid sample request")?;
        if req["id"].is_null() {
            continue;
        }
        let method = req["method"].as_str().unwrap_or_default();
        let result = match method {
            "thread/start" | "thread/resume" => {
                json!({"thread":{"id":"thread"},"model":"local-simulation"})
            }
            "turn/start" => json!({"turn":{"id":"turn"}}),
            "model/list" => json!({"data":[]}),
            _ => json!({}),
        };
        reply(json!({"id":req["id"],"result":result}));
        if method != "turn/start" {
            continue;
        }
        let event = |method: &str, mut params: Value| {
            params["threadId"] = json!("thread");
            reply(json!({"method":method,"params":params}));
        };
        if leader {
            // The leader stays active until the coordinator has checked the worker result.
            for _ in 0..300 {
                if Path::new("worker-finished").exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            if !Path::new("worker-finished").exists() {
                return Err("leader deadline");
            }
            event(
                "turn/completed",
                json!({"turn":{"id":"turn","status":"completed"}}),
            );
            continue;
        }
        let input = req["params"]["input"].to_string();
        let mode = ["failure", "cancel", "stop"]
            .into_iter()
            .find(|m| input.contains(&format!("sample-{m}")))
            .unwrap_or("success");
        let mut item = json!({"type":"mcpToolCall","tool":"inspect_scene","server":"local-sample","id":"check","status":"inProgress"});
        event("item/started", json!({"turnId":"turn","item":item}));
        let ok = inspect(mode)?;
        let status = if ok { "completed" } else { "failed" };
        item["status"] = json!(status);
        event("item/completed", json!({"turnId":"turn","item":item}));
        event(
            "item/agentMessage/delta",
            json!({"turnId":"turn","delta":if ok{"Scene check passed."}else{"Duplicate object name."}}),
        );
        event(
            "turn/completed",
            json!({"turn":{"id":"turn","status":status}}),
        );
    }
    Ok(())
}
