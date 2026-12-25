//! Presentation metadata for prompt tool events. This never authorizes or routes a call.

use serde::Serialize;
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum ToolKind {
    CommandExecution,
    FileChange,
    WebSearch,
    Mcp,
    Cua,
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ToolTransport {
    Native,
    Mcp,
}

impl ToolKind {
    pub(super) fn transport(self) -> ToolTransport {
        match self {
            Self::Mcp | Self::Cua => ToolTransport::Mcp,
            Self::CommandExecution | Self::FileChange | Self::WebSearch => ToolTransport::Native,
        }
    }

    // Codex v2 ThreadItem is tagged. In particular, a shell command is never a
    // tool identifier, even if the entire command looks like an MCP name.
    pub(super) fn codex(item: &Value) -> Option<Self> {
        match item.get("type")?.as_str()? {
            "commandExecution" => Some(Self::CommandExecution),
            "fileChange" => Some(Self::FileChange),
            "webSearch" => Some(Self::WebSearch),
            "mcpToolCall" => Some(Self::mcp(
                item["server"].as_str().unwrap_or_default(),
                item["tool"].as_str().unwrap_or_default(),
                item.get("arguments"),
            )),
            _ => None,
        }
    }

    // Claude exposes the MCP namespace on tool_use.name, not on tool_result.
    pub(super) fn claude(name: &str, input: Option<&Value>) -> Option<Self> {
        let (server, tool) = name.strip_prefix("mcp__")?.split_once("__")?;
        if server.is_empty() || tool.is_empty() || !name.bytes().all(identifier_byte) {
            return None;
        }
        Some(Self::mcp(server, tool, input))
    }

    fn mcp(server: &str, tool: &str, args: Option<&Value>) -> Self {
        match (server, tool) {
            ("dccCuaTaskAuthorization" | "dcc-cua", "dcc_cua_task_call") => Self::Cua,
            ("dcc-mcp-gateway", "call" | "call_tool" | "call_tools")
                if args.is_some_and(|args| ui_control_call(tool, args)) =>
            {
                Self::Cua
            }
            _ => Self::Mcp,
        }
    }
}

fn identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

// Only the gateway's structured dispatch address identifies a UI operation.
// Searches, mixed batches and nested user arguments carry no such guarantee.
fn ui_control_call(tool: &str, args: &Value) -> bool {
    fn is_ui_slug(call: &Value) -> bool {
        let Some(slug) = call.get("tool_slug").and_then(Value::as_str) else {
            return false;
        };
        let mut parts = slug.split('.');
        let (Some(app), Some(instance), Some(action), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return false;
        };
        !app.is_empty()
            && !instance.is_empty()
            && slug.bytes().all(identifier_byte)
            && action
                .strip_prefix("ui_control__")
                .is_some_and(|suffix| !suffix.is_empty())
    }

    match (args.get("tool_slug"), args.get("calls")) {
        (Some(_), None) if tool != "call_tools" => is_ui_slug(args),
        (None, Some(Value::Array(calls))) if tool != "call_tool" => {
            !calls.is_empty() && calls.iter().all(is_ui_slug)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::ToolKind;
    use crate::{
        conversations, emit_tool_event, new_session, now, run_approvals, timestamp_after_seconds,
        DeltaSink, TaskRecord,
    };
    use cuemesh_persist::{SqliteStore, Store};
    use serde_json::{json, Value};

    fn mcp(server: &str, tool: &str, arguments: Value) -> Value {
        json!({
            "type": "mcpToolCall", "id": "call-1", "status": "inProgress",
            "server": server, "tool": tool, "arguments": arguments,
        })
    }

    #[test]
    fn codex_discriminator_overrides_all_command_and_display_text() {
        for (tag, expected) in [
            ("commandExecution", Some(ToolKind::CommandExecution)),
            ("webSearch", Some(ToolKind::WebSearch)),
            ("fileChange", Some(ToolKind::FileChange)),
            ("dynamicToolCall", None),
            ("agentMessage", None),
            ("reasoning", None),
            ("contextCompaction", None),
        ] {
            let item = json!({
                "type": tag, "id": "same", "command": "mcp__dcc-cua__dcc_cua_task_call",
                "title": "dcc-cua · ui_control__act", "server": "dccCuaTaskAuthorization",
                "tool": "dcc_cua_task_call", "arguments": {"tool_slug": "app.1.ui_control__act"}
            });
            assert_eq!(ToolKind::codex(&item), expected);
        }
        let bare = mcp("studio", "inspect", json!({"command": "dcc-cua"}));
        assert_eq!(ToolKind::codex(&bare), Some(ToolKind::Mcp));
        assert_eq!(ToolKind::codex(&Value::Null), None);
    }

    #[test]
    fn cua_requires_an_exact_mcp_route_and_an_unambiguous_dispatch() {
        let ui = json!({"tool_slug": "blender.abc-01.ui_control__snapshot"});
        let normal = json!({"tool_slug": "blender.abc-01.inspect"});
        let gateway = "dcc-mcp-gateway";
        for call in [
            mcp("dccCuaTaskAuthorization", "dcc_cua_task_call", json!({})),
            mcp("dcc-cua", "dcc_cua_task_call", json!({})),
            mcp(gateway, "call", ui.clone()),
            mcp(gateway, "call_tool", ui.clone()),
            mcp(gateway, "call_tools", json!({"calls": [ui, ui]})),
            mcp(gateway, "call", json!({"calls": [ui]})),
        ] {
            assert_eq!(ToolKind::codex(&call), Some(ToolKind::Cua));
        }
        for call in [
            mcp("other", "dcc_cua_task_call", json!({})),
            mcp("dccCuaTaskAuthorization", "task_status", json!({})),
            mcp("dccCuaTaskAuthorization", "start_task", json!({})),
            mcp("other", "call", ui.clone()),
            mcp(gateway, "search", ui.clone()),
            mcp(gateway, "call", json!({"calls": []})),
            mcp(gateway, "call", json!({"calls": [ui, normal]})),
            mcp(gateway, "call", json!({"arguments": ui})),
            mcp(gateway, "call", json!({"tool_slug": "app.1.ui_control__"})),
            mcp(
                gateway,
                "call",
                json!({"tool_slug": "notes about app.1.ui_control__act"}),
            ),
        ] {
            assert_eq!(ToolKind::codex(&call), Some(ToolKind::Mcp));
        }
    }

    #[test]
    fn claude_only_classifies_qualified_tool_use_identifiers() {
        for name in [
            "Bash",
            "Read",
            "dcc-cua",
            "mcp____call",
            "mcp__dcc__",
            "echo mcp__dcc__call",
            "mcp__dcc__call --option",
        ] {
            assert_eq!(ToolKind::claude(name, None), None);
        }
        let name = "mcp__dcc-mcp-gateway__call";
        assert_eq!(ToolKind::claude(name, None), Some(ToolKind::Mcp));
        let input = json!({"tool_slug": "app.1.ui_control__act"});
        assert_eq!(ToolKind::claude(name, Some(&input)), Some(ToolKind::Cua));
        assert_eq!(
            ToolKind::claude("mcp__dccCuaTaskAuthorization__dcc_cua_task_call", None),
            Some(ToolKind::Cua)
        );
    }

    #[tokio::test]
    async fn session_and_run_pages_keep_legacy_fields_and_only_add_typed_metadata() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let session = new_session("test-agent");
        store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id":"metadata", "agent_id":"test-agent", "session_id":session.id,
            "source":"fixture", "kind":"prompt", "prompt":"test", "status":"queued", "attempts":0,
            "max_attempts":2, "run_after":at, "created_at":at, "updated_at":at
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        let claim = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = conversations::message_record(&session.id, "user", "test");
        assert!(store.prepare_prompt_attempt(&claim, &user).await.unwrap());
        let approvals = run_approvals::PendingRunApprovals::default();
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &crate::stream_privacy::Stream::default(),
            receipts: None,
        };
        sink.mark_dispatch(&user).await.unwrap();
        let item = mcp(
            "dcc-mcp-gateway",
            "call",
            json!({
                "tool_slug": "app.1.ui_control__act", "arguments": {"text": "private-input"},
            }),
        );
        for (id, name, kind) in [
            ("a", "call", ToolKind::codex(&item)),
            (
                "b",
                "mcp__dcc__call",
                ToolKind::codex(&json!({"type":"commandExecution"})),
            ),
            (
                "c",
                "inspect",
                ToolKind::codex(&mcp("studio", "inspect", json!({}))),
            ),
            ("d", "Bash", None),
        ] {
            emit_tool_event(
                Some(sink),
                "prompt.tool.started",
                id,
                name,
                "display",
                "running",
                kind,
            )
            .await
            .unwrap();
        }
        emit_tool_event(
            Some(sink),
            "prompt.tool.completed",
            "a",
            "mcpToolCall",
            "",
            "failed",
            ToolKind::codex(&item),
        )
        .await
        .unwrap();
        for run in [None, Some(claim.id.as_str())] {
            let records = store.event_page(&session.id, run, -1).await.unwrap();
            let tools: Vec<_> = records
                .iter()
                .filter(|e| e.event_type.starts_with("prompt.tool."))
                .collect();
            assert_eq!(tools.len(), 5);
            assert_eq!(
                tools[0].data,
                json!({
                    "run_id": claim.id, "attempt": claim.attempts, "tool_id":"a", "tool_name":"call",
                    "title":"display", "status":"running", "tool_transport":"mcp", "kind":"cua",
                })
            );
            assert_eq!(tools[1].data["tool_transport"], "native");
            assert_eq!(tools[1].data["kind"], "commandExecution");
            assert_eq!(tools[2].data["tool_transport"], "mcp");
            assert_eq!(tools[2].data["kind"], "mcp");
            assert!(tools[3].data.get("tool_transport").is_none());
            assert!(tools[3].data.get("kind").is_none());
            assert_eq!(tools[4].data["tool_id"], "a");
            assert_eq!(tools[4].data["tool_name"], "mcpToolCall");
            assert_eq!(tools[4].data["status"], "failed");
            assert_eq!(tools[4].data["kind"], "cua");
            assert!(!serde_json::to_string(&tools)
                .unwrap()
                .contains("private-input"));
        }
    }
}
