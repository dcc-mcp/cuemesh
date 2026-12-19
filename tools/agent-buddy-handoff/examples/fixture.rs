//! Isolated test doubles. Never distributed with the bridge.
use serde_json::{json, Value};
use std::io::Write;
use std::{io::BufRead, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("receiver") {
        receiver().await;
    } else {
        codex()
    }
}

async fn receiver() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::windows::named_pipe::ServerOptions;
    let pipe = std::env::var("CUEMESH_SHAY_TEST_PIPE").unwrap();
    assert!(
        pipe.starts_with("cuemesh-test-")
            && pipe.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    let server = ServerOptions::new()
        .first_pipe_instance(true)
        .reject_remote_clients(true)
        .create(format!(r"\\.\pipe\{pipe}"))
        .unwrap();
    println!("LISTEN");
    server.connect().await.unwrap();
    let (reader, mut writer) = tokio::io::split(server);
    let mut lines = BufReader::new(reader).lines();
    let mut live = std::collections::HashSet::new();
    while let Ok(Some(line)) = lines.next_line().await {
        let frame: Value = serde_json::from_str(&line).unwrap();
        if frame["cmd"] == "ping" {
            let ack = json!({"pong":frame["token"],"protocol_version":2,"capabilities":["connection_owned"]});
            writer
                .write_all(format!("{ack}\n").as_bytes())
                .await
                .unwrap();
            continue;
        }
        assert_eq!(frame["protocol_version"], 2);
        assert_eq!(frame["connection_owned"], true);
        assert_eq!(frame["cmd"], "emit");
        let ev = &frame["event"];
        let id = ev["session"].as_str().unwrap();
        assert!(id.starts_with("cm-") && id.len() == 35);
        let status = ev["status"]
            .as_str()
            .or_else(|| ev["type"].as_str())
            .unwrap();
        match status {
            "session_start" => assert!(live.insert(id.to_string())),
            "session_end" => assert!(live.remove(id)),
            "busy" => {
                assert!(live.contains(id));
                assert_eq!(frame["companion_handoff"], true);
                assert_eq!(frame["tool_kind"], "mcp");
            }
            "done" | "failed" => assert!(live.contains(id)),
            _ => panic!("unexpected IPC"),
        }
        assert!(!line.contains("PRIVATE") && !line.contains("inspect_scene"));
        println!("{line}");
    }
    println!("EOF {}", live.len());
}

fn codex() {
    for line in std::io::stdin().lock().lines().map_while(Result::ok) {
        let req: Value = serde_json::from_str(&line).unwrap();
        if req["id"].is_null() {
            continue;
        }
        let method = req["method"].as_str().unwrap();
        let response = match method {
            "thread/start" | "thread/resume" => {
                json!({"thread":{"id":"thread"},"model":"local-test"})
            }
            "turn/start" => json!({"turn":{"id":"turn"}}),
            "model/list" => json!({"data":[]}),
            _ => json!({}),
        };
        println!("{}", json!({"id":req["id"],"result":response}));
        std::io::stdout().flush().unwrap();
        if method != "turn/start" {
            continue;
        }
        let raw = req["params"]["input"].to_string();
        let job = &raw[raw.rfind("PRIVATE-").unwrap_or(0)..];
        let emit = |method: &str, mut params: Value| {
            params["threadId"] = json!("thread");
            println!("{}", json!({"method":method,"params":params}));
            std::io::stdout().flush().unwrap();
        };
        let pause = |ms| std::thread::sleep(Duration::from_millis(ms));
        if std::env::args().any(|s| s == "lead") {
            pause(90000);
            continue;
        }
        pause(230);
        if !job.contains("PRIVATE-chat") {
            let mut item = json!({"type":"mcpToolCall","tool":"inspect_scene","server":"lab","id":"tool","status":"inProgress"});
            if job.contains("PRIVATE-search") {
                item["type"] = json!("webSearch")
            }
            emit("item/started", json!({"turnId":"turn","item":item}));
            emit("item/started", json!({"turnId":"turn","item":item}));
            pause(if job.contains("PRIVATE-hold") {
                45000
            } else if job.contains("PRIVATE-long") {
                7400
            } else {
                2400
            });
            item["status"] = json!(if job.contains("PRIVATE-fail") {
                "failed"
            } else {
                "completed"
            });
            emit("item/completed", json!({"turnId":"turn","item":item}));
        } else {
            pause(1200)
        }
        emit(
            "item/agentMessage/delta",
            json!({"turnId":"turn","delta":"PRIVATE-output"}),
        );
        let status = if job.contains("PRIVATE-fail") {
            "failed"
        } else {
            "completed"
        };
        emit(
            "turn/completed",
            json!({"turn":{"id":"turn","status":status}}),
        );
    }
}
