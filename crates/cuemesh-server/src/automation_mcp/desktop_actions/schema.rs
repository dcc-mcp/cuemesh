use super::{contract::*, json, sidebar, Value};

pub(in crate::automation_mcp) fn tool() -> Value {
    let mut views = vec![
        "home",
        "feed",
        "memory",
        "automations",
        "files",
        "plugins",
        "settings",
    ];
    views.extend(NAVIGATION_ALIASES);
    // Keep a flat object at the tool boundary. The required discriminator
    // selects the closed parameter sets without a union at the schema root.
    let branches = ACTIONS
        .iter()
        .map(|action| {
            let mut branch = action.branch("action");
            match action.id {
                "list_collaboration_items" => {
                    branch["properties"]["kind"] = json!({"enum":COLLABORATION_KINDS})
                }
                "query_library" => branch["properties"]["kind"] = json!({"enum":LIBRARY_KINDS}),
                "manage_sidebar" => {
                    branch["properties"]["id"] = sidebar::id_schema();
                    branch["oneOf"] = Value::Array(
                        sidebar::OPERATIONS
                            .iter()
                            .map(|op| op.branch("operation"))
                            .collect(),
                    );
                }
                _ => {}
            }
            branch
        })
        .collect::<Vec<_>>();
    let names = |specs: &[Fields]| specs.iter().map(|spec| spec.id).collect::<Vec<_>>();
    let properties = json!({
        "action":{"type":"string","enum":names(ACTIONS)},
        "url":{"type":"string","description":"HTTP(S) URL to open."},
        "file_path":{"type":"string","description":"Local path for open_file."},
        "title":{"type":"string","description":"Optional tab title."},
        "markdown":{"type":"string","description":"Markdown for open_report. Inspect the report separately to verify a diagram."},
        "artifact_id":{"type":"string"},
        "session_id":{"type":"string","description":"Destination tab for open_session_tab only. Never identifies the caller."},
        "pane":{"type":"string","enum":["right","main"],"description":"Open alongside in the right pane by default."},
        "activate":{"type":"boolean","description":"Switch the active conversation."},
        "preserve_call":{"type":"boolean","description":"Keep the current call active by default."},
        "view":{"type":"string","enum":views,"description":"Collaboration uses work, inbox selects attention, Library uses files."},
        "mode":{"type":"string","enum":["muse","grok-bots","codex-dots"]},
        "open":{"type":"boolean"},
        "left":{"type":"boolean","description":"Collapse left panel, default true."},
        "right":{"type":"boolean","description":"Collapse right panel, default true."},
        "theme":{"type":"string","enum":["light","dark","system"]},
        "query":{"type":"string","description":"Library search or feed topic."},
        "id":{"type":"string","minLength":1,"maxLength":256,"description":"Current authorized item reference, hotspot ID, or personal tab ID."},
        "read":{"type":"boolean"},
        "liked":{"type":"boolean"},
        "source":{"type":"string","minLength":1,"maxLength":256,"description":"Current Desktop collaboration source."},
        "project":{"type":"string","minLength":1,"maxLength":4096},
        "threadId":{"type":"string","minLength":1,"maxLength":256,"description":"Library thread filter."},
        "kind":{"type":"string","enum":COLLABORATION_KINDS.iter().chain(LIBRARY_KINDS).collect::<Vec<_>>()},
        "from":{"type":"string","description":"Inclusive ISO date or time with zone."},
        "to":{"type":"string","description":"Exclusive ISO date or time with zone, after from."},
        "limit":{"type":"integer","minimum":1,"maximum":100,"description":"Page size, default 20."},
        "offset":{"type":"integer","minimum":0,"maximum":MAX_OFFSET,"description":"Page offset, default 0."},
        "target":{"type":"string","enum":TARGETS,"description":"Preview the output or open its origin conversation."},
        "surface":{"type":"string","enum":SURFACES,"description":"Inspect the latest chat turn or current report."},
        "operation":{"type":"string","enum":names(sidebar::OPERATIONS),"description":"Sidebar changes require local review."},
        "scope":{"type":"string","enum":sidebar::SCOPES,"description":"Defaults to profile. Omit for list."},
        "manifest":sidebar::manifest_schema(),
        "order":sidebar::order_schema()
    });
    json!({
        "name":"control_desktop_ui",
        "description":"Call one DCC Buddy action using flat arguments. Check get_workspace_environment for availableUiActions. List or open current Collaboration and Library items, request a personal sidebar change for local approval, inspect a diagram, navigate, open tabs, adjust appearance and panels, or control the feed. The Desktop list_collaboration_items action is independent of the provider tool. A legacy dispatch is unverified.",
        "inputSchema":{
            "type":"object", "properties":properties, "required":["action"],
            "additionalProperties":false, "dependentSchemas":{"action":{"oneOf":branches}}
        }
    })
}
