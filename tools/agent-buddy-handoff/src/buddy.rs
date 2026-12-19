//! One owned stream. EOF releases all sessions even after a forced exit.
use super::*;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient};

pub struct Buddy(NamedPipeClient);
impl Buddy {
    pub async fn connect() -> Result<Self> {
        let name = match std::env::var("CUEMESH_SHAY_TEST_PIPE") {
            Ok(name) if name.starts_with("cuemesh-test-") && valid(&name) => name,
            Ok(name)
                if name.starts_with("agent-buddy-local-cuemesh-")
                    && valid(&name)
                    && std::env::var_os("CUEMESH_SHAY_RECEIVER_PID").is_some() =>
            {
                name
            }
            Err(std::env::VarError::NotPresent) => "agent-buddy-local-shay-belle-long".into(),
            _ => return Err("invalid test pipe"),
        };
        let pid = std::env::var("CUEMESH_SHAY_RECEIVER_PID")
            .ok()
            .map(|raw| raw.parse::<u32>().map_err(|_| "invalid receiver PID"))
            .transpose()?;
        Self::connect_to(&name, pid).await
    }

    /// Embedded hosts supply the exact owned endpoint and PID directly.
    pub async fn private(name: &str, pid: u32) -> Result<Self> {
        if !name.starts_with("agent-buddy-local-cuemesh-") || !valid(name) || pid == 0 {
            return Err("invalid private receiver");
        }
        Self::connect_to(name, Some(pid)).await
    }

    async fn connect_to(name: &str, pid: Option<u32>) -> Result<Self> {
        let mut ipc = Self(
            ClientOptions::new()
                .open(format!(r"\\.\pipe\{name}"))
                .map_err(|_| "start the dedicated Shay receiver first")?,
        );
        let token = uuid::Uuid::new_v4().as_u128() as u64;
        ipc.send(json!({"cmd":"ping","token":token})).await?;
        let mut ack = Vec::new();
        BufReader::new((&mut ipc.0).take(4096))
            .read_until(b'\n', &mut ack)
            .await
            .map_err(|_| "no IPC handshake")?;
        let pong: Value = serde_json::from_slice(&ack).map_err(|_| "invalid IPC handshake")?;
        if let Some(expected) = pid {
            if expected == 0 || pong["pid"] != expected {
                return Err("receiver PID mismatch");
            }
        }
        if pong["pong"] != token
            || pong["protocol_version"] != 2
            || !pong["capabilities"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v == "connection_owned"))
        {
            return Err("requires Agent Buddy v2 with connection_owned");
        }
        Ok(ipc)
    }

    /// Verify the reducer's state, not just pipe write success.
    pub async fn confirmed(&mut self, key: &str, expected: Option<&str>) -> Result<bool> {
        let token = uuid::Uuid::new_v4().as_u128() as u64;
        self.send(json!({"cmd":"query","protocol_version":2,"token":token,"session":key}))
            .await?;
        let mut ack = Vec::new();
        BufReader::new((&mut self.0).take(131072))
            .read_until(b'\n', &mut ack)
            .await
            .map_err(|_| "receiver unavailable")?;
        let reply: Value = serde_json::from_slice(&ack).map_err(|_| "invalid receiver snapshot")?;
        if reply["token"] != token {
            return Err("query nonce mismatch");
        }
        let rows = reply["snapshot"]["sessions"]
            .as_array()
            .ok_or("missing session state")?;
        let current = rows.iter().find(|row| row["session"] == key);
        Ok(match expected {
            Some(status) => current.is_some_and(|row| row["status"] == status),
            None => current.is_none(),
        })
    }

    async fn send(&mut self, frame: Value) -> Result<()> {
        self.0
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .map_err(|_| "IPC lost")
    }

    pub async fn emit(&mut self, key: &str, status: &str, kind: &str) -> Result<()> {
        self.emit_on_window(key, status, kind, None).await
    }

    /// A native host can attach presentation to its own workbench. This
    /// station does not convey an input target, tool result or permission.
    pub async fn emit_on_window(
        &mut self,
        key: &str,
        status: &str,
        kind: &str,
        hwnd: Option<u64>,
    ) -> Result<()> {
        let event = match status {
            "start" => {
                json!({"type":"session_start","session":key,"label":"CueMesh","role":"lead"})
            }
            "end" => json!({"type":"session_end","session":key}),
            _ => json!({"type":"status","session":key,"status":status}),
        };
        let mut frame =
            json!({"cmd":"emit","protocol_version":2,"connection_owned":true,"event":event});
        if let Some(hwnd) = hwnd.filter(|h| *h != 0 && status != "end") {
            let mut target = json!({"pid":std::process::id(),"hwnd":hwnd,"app":"DCC Buddy"});
            if status == "busy" {
                target["coord_space"] = json!("window_normalized");
                target["rect"] = json!({"x":0.61,"y":0.38,"width":0.04,"height":0.04});
            }
            frame["event"]["target"] = target;
        }
        if status == "busy" {
            frame["companion_handoff"] = json!(true);
            frame["tool_kind"] = json!(kind);
        }
        self.send(frame).await
    }
}
