use super::*;
use crate::automation_mcp::{append_instructions, tools, ToolAccess};

fn params(input: Value) -> Result<Value, ServerError> {
    Request::parse(input)?.normalized()
}

fn manifest() -> Value {
    json!({
        "version":1, "id":"personal.review", "title":"Review", "view":"review",
        "placement":{"modes":["muse","studio","grok-bots"],"order":10},
        "dataSources":["approvals","runs"], "triggers":["approval_requested","run_finished"]
    })
}

#[test]
fn one_desktop_tool_keeps_the_provider_contract_separate() {
    let listing = tools(ToolAccess {
        can_recall: false,
        can_read_external_sessions: false,
        can_connect: true,
        can_bind_external: false,
        can_tasks: false,
    });
    let tools = listing["tools"].as_array().unwrap();
    let find = |name: &str| tools.iter().find(|tool| tool["name"] == name).unwrap();
    let schema = &find(CONTROL)["inputSchema"];
    assert_eq!(schema["additionalProperties"], false);
    let properties = &schema["properties"];
    let actions = properties["action"]["enum"].as_array().unwrap();
    let branches = schema["dependentSchemas"]["action"]["oneOf"]
        .as_array()
        .unwrap();
    assert_eq!(branches.len(), actions.len());
    let sidebar = branches
        .iter()
        .find(|branch| branch["properties"]["action"]["const"] == "manage_sidebar")
        .unwrap();
    let operations = sidebar["oneOf"].as_array().unwrap();
    assert_eq!(operations.len(), 8);
    let list = operations
        .iter()
        .find(|op| op["properties"]["operation"]["const"] == "list")
        .unwrap();
    assert_eq!(
        list["propertyNames"]["enum"],
        json!(["action", "operation"])
    );
    let reorder = operations
        .iter()
        .find(|op| op["properties"]["operation"]["const"] == "reorder")
        .unwrap();
    assert_eq!(reorder["required"], json!(["operation", "id", "order"]));
    let instructions = append_instructions(None, true);
    for id in SCOPED {
        assert!(actions.iter().any(|action| action == *id));
        assert!(instructions.contains(id));
        let separate = tools.iter().filter(|tool| tool["name"] == *id).count();
        assert_eq!(separate, usize::from(*id == "list_collaboration_items"));
        assert!(surface_bridge::validate_surface_action(id, json!({})).is_err());
    }
    assert!(
        find("list_collaboration_items")["inputSchema"]["properties"]
            .get("project")
            .is_none()
    );
    assert!(properties["threadId"].is_object());
    assert_eq!(
        properties["manifest"]["properties"]["placement"]["additionalProperties"],
        false
    );
    let names = properties["operation"]["enum"].as_array().unwrap();
    assert_eq!(names.len(), 10);
    assert!(names.contains(&json!("inspect")) && names.contains(&json!("compose")));
    for key in [
        "clientId",
        "targetClientId",
        "agentId",
        "run",
        "sessionId",
        "proposal",
        "approval",
        "credentials",
    ] {
        assert!(properties.get(key).is_none());
    }
    for action in contract::ACTIONS {
        assert!(actions.iter().any(|id| id == action.id));
        for key in action.required.iter().chain(action.optional) {
            assert!(properties.get(*key).is_some(), "{key}");
        }
    }
    assert!(append_instructions(None, false).contains("If control_desktop_ui is listed"));
}

#[test]
fn desktop_filters_are_closed_bounded_and_preserved() {
    for (action, fields) in [
        (
            "get_collaboration_state",
            json!({"source":"alpha","project":"Film"}),
        ),
        (
            "list_collaboration_items",
            json!({"kind":"review","limit":100,"offset":0}),
        ),
        (
            "open_collaboration_item",
            json!({"id":"item","source":"alpha","project":"Film"}),
        ),
        (
            "query_library",
            json!({"threadId":"thread","kind":"model3d","query":"mesh","project":"Film",
            "from":"2024-02-29T12:30+08:00","to":"2024-02-29T04:30:00.001Z","limit":1,"offset":3}),
        ),
        (
            "open_library_item",
            json!({"id":"output","target":"origin"}),
        ),
        ("inspect_diagram", json!({"surface":"chat"})),
        ("inspect_conversation", json!({})),
        (
            "set_conversation_display",
            json!({"display":"steps_only","expected_display":"hidden"}),
        ),
    ] {
        let mut input = fields.clone();
        input["action"] = json!(action);
        assert_eq!(params(input.clone()).unwrap(), fields);
        for key in [
            "targetClientId",
            "clientId",
            "run",
            "runId",
            "agentId",
            "agent_id",
            "sessionId",
            "session_id",
            "token",
            "approval",
            "proposal",
            "credentials",
            "url",
            "params",
        ] {
            let mut bad = input.clone();
            bad[key] = json!("extra");
            assert!(params(bad).is_err(), "{action} {key}");
        }
    }
    for bad in [
        json!({"action":"get_collaboration_state","source":null}),
        json!({"action":"get_collaboration_state","project":" Film"}),
        json!({"action":"get_collaboration_state","source":"token=example"}),
        json!({"action":"list_collaboration_items","kind":"image"}),
        json!({"action":"list_collaboration_items","limit":101}),
        json!({"action":"list_collaboration_items","handle":"provider"}),
        json!({"action":"open_collaboration_item","id":""}),
        json!({"action":"open_library_item","target":"origin"}),
        json!({"action":"open_library_item","id":"x","target":"other"}),
        json!({"action":"query_library","thread_id":"thread"}),
        json!({"action":"query_library","source":"alpha"}),
        json!({"action":"query_library","kind":"review"}),
        json!({"action":"query_library","query":"🎬".repeat(129)}),
        json!({"action":"query_library","limit":0}),
        json!({"action":"query_library","offset":-1}),
        json!({"action":"query_library","offset":1.5}),
        json!({"action":"query_library","offset":9007199254740992_u64}),
        json!({"action":"query_library","from":"2023-02-29"}),
        json!({"action":"query_library","from":"2026-10-01T10:22:00"}),
        json!({"action":"query_library","from":"2026-10-01","to":"2026-10-01T08:00+08:00"}),
        json!({"action":"inspect_diagram"}),
        json!({"action":"inspect_conversation","session_id":"other"}),
        json!({"action":"set_conversation_display","display":"expanded"}),
        json!({"action":"set_conversation_display","display":"other","expected_display":"hidden"}),
        json!({"action":"set_conversation_display","display":"hidden","expected_display":null}),
        json!({"action":"set_conversation_display","display":"minimal","expected_display":"expanded","grant":true}),
        json!({"action":"inspect_diagram","surface":"file"}),
        json!({"action":"inspect_diagram","surface":"report","markdown":"extra"}),
    ] {
        assert!(params(bad).is_err());
    }
}

#[test]
fn sidebar_operations_require_exact_fields_and_local_decisions() {
    let input = |operation: &str| json!({"action":"manage_sidebar","operation":operation});
    for op in ["validate", "preview", "install"] {
        let mut args = input(op);
        assert!(params(args.clone()).is_err());
        args["manifest"] = manifest();
        args["scope"] = json!("project");
        assert_eq!(params(args.clone()).unwrap()["manifest"], manifest());
        for key in [
            "approved",
            "approval",
            "proposalId",
            "decision",
            "project",
            "profileId",
            "id",
            "order",
            "grant",
            "token",
            "credentials",
        ] {
            let mut bad = args.clone();
            bad[key] = json!(true);
            assert!(params(bad).is_err(), "{key}");
        }
    }
    for op in ["disable", "remove", "reorder"] {
        let mut args = input(op);
        assert!(params(args.clone()).is_err());
        args["id"] = json!("personal.review");
        assert_eq!(params(args.clone()).is_ok(), op != "reorder");
        args["order"] = json!(9999);
        assert_eq!(params(args.clone()).is_ok(), op == "reorder");
        args["order"] = json!(10000);
        assert!(params(args).is_err());
    }
    assert!(params(input("list")).is_ok());
    assert!(params(input("rollback")).is_ok());
    assert!(params(input("approve")).is_err());
    assert!(
        params(json!({"action":"manage_sidebar","operation":"list","scope":"profile"})).is_err()
    );
    assert!(
        params(json!({"action":"manage_sidebar","operation":"rollback","scope":"other"})).is_err()
    );
    assert!(
        params(json!({"action":"manage_sidebar","operation":"remove","id":"system.review"}))
            .is_err()
    );
}

#[test]
fn sidebar_rejects_nested_grants_and_malformed_manifests_at_runtime() {
    for (path, replacement) in [
        ("/version", json!(2)),
        ("/id", json!("personal.Bad")),
        ("/title", json!(" Review")),
        ("/title", json!("a\u{202e}b")),
        ("/title", json!("<script>")),
        ("/title", json!("x".repeat(49))),
        ("/view", json!("exec")),
        (
            "/placement",
            json!({"modes":["muse"],"order":0,"approval":true}),
        ),
        ("/placement/modes", json!(["muse", "muse"])),
        ("/placement/modes", json!(["codex-dots"])),
        ("/placement/order", json!(-1)),
        ("/placement/order", json!(1.5)),
        ("/dataSources", json!([])),
        ("/dataSources", json!(["runs"])),
        ("/dataSources", json!(["approvals"])),
        ("/dataSources", json!(["approvals", "files"])),
        ("/triggers", json!(null)),
        ("/triggers", json!(["read_file"])),
        ("/triggers", json!(["run_finished", "run_finished"])),
    ] {
        let mut tab = manifest();
        *tab.pointer_mut(path).unwrap() = replacement;
        assert!(
            params(json!({"action":"manage_sidebar","operation":"install","manifest":tab}))
                .is_err(),
            "{path}"
        );
    }
    let mut tab = manifest();
    tab["grants"] = json!(["read:approvals"]);
    assert!(
        params(json!({"action":"manage_sidebar","operation":"preview","manifest":tab})).is_err()
    );
}

#[test]
fn targeted_core_uses_the_bridge_validator_and_preserves_navigation() {
    let schema = tool();
    for view in contract::NAVIGATION_ALIASES {
        assert!(schema["inputSchema"]["properties"]["view"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == *view));
        assert_eq!(
            params(json!({"action":"navigate_view","view":view})).unwrap(),
            json!({"view":view})
        );
    }
    assert_eq!(
        params(json!({"action":"open_file","file_path":" clip.png "})).unwrap()["filePath"],
        "clip.png"
    );
    assert_eq!(
        params(json!({"action":"collapse_side_panels","left":false})).unwrap(),
        json!({"left":false,"right":true})
    );
    assert_eq!(
        params(json!({"action":"set_appearance","theme":" dark "})).unwrap(),
        json!({"theme":"dark"})
    );
    for input in [
        json!({"action":"get_appearance","session_id":"other"}),
        json!({"action":"open_report","markdown":" "}),
        json!({"action":"open_url","url":"file://example"}),
        json!({"action":"set_appearance","theme":"invalid"}),
        json!({"action":"collapse_side_panels","right":"false"}),
        json!({"action":"navigate_view","view":"provider"}),
        json!({"action":"schedules_updated"}),
    ] {
        assert!(params(input).is_err());
    }
}

#[test]
fn home_art_requests_are_closed_and_preserve_the_ordered_design() {
    let inspect = json!({"action":"compose_home_art","operation":"inspect"});
    let compose = json!({
        "action":"compose_home_art", "operation":"compose",
        "date":"2024-02-29", "scene":"winter", "palette":"jade", "layout":"arc",
        "accents":["star","crystal","cloud"]
    });
    assert_eq!(
        params(inspect.clone()).unwrap(),
        json!({"operation":"inspect"})
    );
    let mut expected = compose.clone();
    expected.as_object_mut().unwrap().remove("action");
    assert_eq!(params(compose.clone()).unwrap(), expected);
    for field in ["operation", "date", "scene", "palette", "layout", "accents"] {
        let mut missing = compose.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(params(missing).is_err(), "{field}");
        let mut extra = inspect.clone();
        extra[field] = compose[field].clone();
        assert!(params(extra).is_err(), "{field}");
    }
    for field in [
        "facts",
        "url",
        "text",
        "image",
        "script",
        "provider",
        "sessionId",
        "agentId",
        "targetClientId",
        "authored",
    ] {
        let mut extra = compose.clone();
        extra[field] = json!("unexpected");
        assert!(params(extra).is_err(), "{field}");
    }
    for (field, value) in [
        ("operation", json!("list")),
        ("date", json!("0000-01-01")),
        ("date", json!("1900-02-29")),
        ("date", json!("2024-04-31")),
        ("date", json!("2024-2-29")),
        ("date", json!("2024-02-29T00:00:00Z")),
        ("scene", json!("winter ")),
        ("palette", json!("gold")),
        ("layout", json!("grid")),
        ("accents", json!([])),
        ("accents", json!(["leaf", "star", "leaf"])),
        ("accents", json!(["leaf", "cloud", "frame", "star"])),
        ("accents", json!(["text"])),
        ("accents", json!(["orbit", false])),
        ("accents", json!("star")),
    ] {
        let mut invalid = compose.clone();
        invalid[field] = value;
        assert!(params(invalid).is_err(), "{field}");
    }
    assert!(params(json!({"action":"manage_sidebar","operation":"inspect"})).is_err());
}

#[test]
fn home_art_schema_exposes_two_operations_and_only_design_choices() {
    let spec = tool();
    let schema = &spec["inputSchema"];
    let props = &schema["properties"];
    assert!(spec["description"]
        .as_str()
        .unwrap()
        .contains("compose_home_art"));
    let art = schema["dependentSchemas"]["action"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|branch| branch["properties"]["action"]["const"] == "compose_home_art")
        .unwrap();
    let ops = art["oneOf"].as_array().unwrap();
    assert_eq!(ops.len(), 2);
    let branch = |id: &str| {
        ops.iter()
            .find(|op| op["properties"]["operation"]["const"] == id)
            .unwrap()
    };
    assert_eq!(
        branch("inspect")["propertyNames"]["enum"],
        json!(["action", "operation"])
    );
    assert_eq!(
        branch("compose")["required"],
        json!(["operation", "date", "scene", "palette", "layout", "accents"])
    );
    assert_eq!(props["date"]["format"], "date");
    assert_eq!(
        props["scene"]["enum"],
        json!([
            "winter",
            "lunar",
            "cinema",
            "sky",
            "design",
            "sound",
            "computing",
            "studio"
        ])
    );
    assert_eq!(
        props["palette"]["enum"],
        json!(["ice", "jade", "ochre", "vermilion"])
    );
    assert_eq!(props["layout"]["enum"], json!(["arc", "pair", "cascade"]));
    assert_eq!(
        props["accents"]["items"]["enum"],
        json!([
            "crystal", "lantern", "blossom", "star", "leaf", "cloud", "orbit", "ribbon", "frame"
        ])
    );
    assert_eq!(props["accents"]["minItems"], 1);
    assert_eq!(props["accents"]["maxItems"], 3);
    assert_eq!(props["accents"]["uniqueItems"], true);
}
