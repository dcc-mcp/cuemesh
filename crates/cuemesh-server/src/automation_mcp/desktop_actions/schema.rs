use super::{contract::*, conversation, home_art, json, sidebar, Value};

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
                "manage_sidebar" | home_art::ACTION => {
                    let operations = if action.id == home_art::ACTION {
                        home_art::OPERATIONS
                    } else {
                        branch["properties"]["id"] = sidebar::id_schema();
                        sidebar::OPERATIONS
                    };
                    branch["oneOf"] =
                        Value::Array(operations.iter().map(|op| op.branch("operation")).collect());
                }
                _ => {}
            }
            branch
        })
        .collect::<Vec<_>>();
    let names = |specs: &[Fields]| specs.iter().map(|spec| spec.id).collect::<Vec<_>>();
    let mut operations = names(sidebar::OPERATIONS);
    operations.extend(names(home_art::OPERATIONS));
    let mut properties = json!({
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
        "display":{"type":"string","enum":conversation::DISPLAYS,"description":"Public execution activity only. Never changes permissions."},
        "expected_display":{"type":"string","enum":conversation::DISPLAYS,"description":"The display returned by inspect_conversation."},
        "operation":{"type":"string","enum":operations,"description":"Sidebar changes require local review. For compose_home_art use inspect alone, then compose with all five design fields."},
        "scope":{"type":"string","enum":sidebar::SCOPES,"description":"Defaults to profile. Omit for list."},
        "manifest":sidebar::manifest_schema(),
        "order":sidebar::order_schema()
    });
    properties["date"] = json!({
        "type":"string", "format":"date", "pattern":"^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
        "description":"Exact Desktop local YYYY-MM-DD from inspect."
    });
    properties["scene"] = json!({
        "type":"string", "enum":home_art::SCENES, "description":"Exact scene returned by inspect."
    });
    properties["palette"] = json!({"type":"string", "enum":home_art::PALETTES});
    properties["layout"] = json!({"type":"string", "enum":home_art::LAYOUTS});
    properties["accents"] = json!({
        "type":"array", "items":{"type":"string","enum":home_art::ACCENTS},
        "minItems":1, "maxItems":home_art::MAX_ACCENTS, "uniqueItems":true,
        "description":"One to three distinct accents in display order."
    });
    json!({
        "name":"control_desktop_ui",
        "description":"Call one DCC Buddy action using flat arguments. Check get_workspace_environment for availableUiActions. List or open current Collaboration and Library items, request a personal sidebar change for local approval, inspect a diagram, inspect_conversation or set_conversation_display on request, navigate, open tabs, adjust appearance and panels, or control the feed. When requested, use compose_home_art to inspect then compose today's decorative New Chat illustration without changing facts. The Desktop list_collaboration_items action is independent of the provider tool. A legacy dispatch is unverified.",
        "inputSchema":{
            "type":"object", "properties":properties, "required":["action"],
            "additionalProperties":false, "dependentSchemas":{"action":{"oneOf":branches}}
        }
    })
}
