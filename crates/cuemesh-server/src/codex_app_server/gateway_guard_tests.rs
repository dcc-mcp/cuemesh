//! Exercise the provider's fieldless approval path without a running provider.
use super::*;

const METHOD: &str = "mcpServer/elicitation/request";
const TARGET: &str = "142aeb98-1111-4111-8111-111111111111";
const OTHER: &str = "142aeb98-2222-4222-8222-222222222222";

fn active() -> ActiveMcpCalls {
    ActiveMcpCalls::for_turn(
        "thread",
        "turn",
        Some(&json!({
            "kind":"dcc","app":"maya","attrs":{"gateway_session":TARGET,"dcc_lock":TARGET,"pid":123}
        })),
    )
}

fn invocation(id: &str, target: &str, action: &str) -> Value {
    json!({
        "type":"mcpToolCall", "id":id, "status":"inProgress",
        "server":GATEWAY_SERVER, "tool":"call",
        "arguments":{
            "tool_slug":format!("maya.{target}.maya_scene__{action}"),
            "arguments":{"object_type":"mesh"}
        }
    })
}

fn request() -> Value {
    json!({
        "mode":"form","serverName":GATEWAY_SERVER,"threadId":"thread","turnId":"turn",
        "requestedSchema":{"type":"object","properties":{}},
        "message":"private-message maya_scene__delete_objects",
        "_meta":{"codex_approval_kind":"mcp_tool_call","tool_name":"call"}
    })
}

fn card(active: &mut ActiveMcpCalls, params: &Value) -> Value {
    build_codex_approval_request_with_calls(METHOD, params, Some(active)).unwrap()
}

fn unidentified(card: Value) {
    let text = card.to_string();
    for value in [
        "private-message",
        "maya_scene__",
        TARGET,
        OTHER,
        "object_type",
    ] {
        assert!(!text.contains(value), "unexpected gateway data");
    }
    assert_eq!(card["title"], "Unidentified DCC operation");
    assert_eq!(
        card["detail"],
        "Unidentified inner operation · permissions: dcc-mcp-gateway"
    );
    assert_eq!(
        crate::live_call::classify_approval_risk(
            card["title"].as_str().unwrap(),
            card["detail"].as_str().unwrap(),
            &[]
        ),
        crate::live_call::ApprovalRisk::AlwaysUi
    );
    assert_eq!(card["options"][0]["kind"], "allow_once");
    assert_eq!(card["options"][1]["kind"], "reject_once");
}

#[test]
fn unverified_cards_never_interpolate_the_prompt_or_guess_a_tool_from_it() {
    let mut params = request();
    params["message"] = json!("Allow gateway to run tool \"search\"? private-message");
    unidentified(card(&mut active(), &params));
    params["title"] = json!("private-message");
    unidentified(build_codex_approval_request(METHOD, &params).unwrap());
}

#[test]
fn no_item_id_does_not_authorize_a_join_to_the_only_open_item() {
    let mut calls = active();
    let read = invocation("read", TARGET, "list_objects");
    calls.observe(&read, true);
    let mut params = request();
    params["_meta"]["tool_params"] = read["arguments"].clone();
    unidentified(card(&mut calls, &params));
    params["_meta"]["itemId"] = json!("read");
    unidentified(card(&mut calls, &params));
}

#[test]
fn exact_interleaved_items_are_consumed_only_once() {
    let mut calls = active();
    calls.observe(&invocation("read", TARGET, "list_objects"), true);
    calls.observe(&invocation("edit", TARGET, "delete_objects"), true);
    let mut params = request();
    params["itemId"] = json!("read");
    let requested = card(&mut calls, &params);
    assert!(requested["title"]
        .as_str()
        .unwrap()
        .contains("maya_scene__list_objects"));
    assert!(!requested.to_string().contains("delete_objects"));
    unidentified(card(&mut calls, &params));
    params["itemId"] = json!("edit");
    assert!(card(&mut calls, &params)["title"]
        .as_str()
        .unwrap()
        .contains("maya_scene__delete_objects"));
}

#[test]
fn duplicate_foreign_or_completed_items_cannot_rebind_an_approval() {
    let read = invocation("same", TARGET, "list_objects");
    for fault in [
        "duplicate",
        "foreign",
        "completed",
        "completed-reused",
        "already-failed",
    ] {
        let mut calls = active();
        let mut item = read.clone();
        if fault == "foreign" {
            item["server"] = json!("other");
        }
        if fault == "already-failed" {
            item["status"] = json!("failed");
        }
        calls.observe(&item, true);
        match fault {
            "duplicate" => calls.observe(&invocation("same", TARGET, "delete_objects"), true),
            "completed" => calls.observe(&item, false),
            "completed-reused" => {
                calls.observe(&item, false);
                calls.observe(&item, true);
            }
            _ => {}
        }
        let mut params = request();
        params["itemId"] = json!("same");
        unidentified(card(&mut calls, &params));
    }
}

#[test]
fn conflicting_call_scope_or_arguments_fail_closed() {
    for (key, value) in [
        ("turnId", Value::Null),
        ("turnId", json!("another-turn")),
        ("threadId", json!("foreign")),
        ("environmentId", json!("remote")),
        ("toolCallId", json!("edit")),
        ("tool", json!("call_tools")),
        (
            "arguments",
            invocation("edit", TARGET, "delete_objects")["arguments"].clone(),
        ),
    ] {
        let mut calls = active();
        calls.observe(&invocation("read", TARGET, "list_objects"), true);
        let mut params = request();
        params["itemId"] = json!("read");
        params[key] = value;
        unidentified(card(&mut calls, &params));
    }
}

#[test]
fn self_contained_calls_and_batches_must_match_the_whole_target() {
    let mut calls = active();
    let read = invocation("read", TARGET, "list_objects")["arguments"].clone();
    let edit = invocation("edit", TARGET, "rename_object")["arguments"].clone();
    let mut params = request();
    params["tool"] = json!("call");
    params["arguments"] = read.clone();
    let verified = card(&mut calls, &params);
    assert!(verified["detail"]
        .as_str()
        .unwrap()
        .contains("object_type=mesh"));
    params["arguments"] = json!({"calls":[read,edit]});
    assert!(card(&mut calls, &params)["title"]
        .as_str()
        .unwrap()
        .contains("2 calls"));
    for id in [OTHER, "142aeb98", ""] {
        params["arguments"]["calls"][1] =
            invocation("edit", id, "rename_object")["arguments"].clone();
        unidentified(card(&mut calls, &params));
    }
}

#[test]
fn unknown_keys_values_and_nested_inputs_are_never_in_the_review() {
    let mut params = request();
    params["tool"] = json!("call");
    params["arguments"] = json!({
        "tool_slug":format!("maya.{TARGET}.maya_scene__list_objects"),
        "arguments":{"object_type":"mesh", "script":"private-script", "odd-private-key":"private-value",
        "environment":{"session":"private-session"},"path":"private-location","token":"private-token"}
    });
    let review = card(&mut active(), &params);
    let detail = review["detail"].as_str().unwrap();
    assert!(detail.contains("object_type=mesh"));
    assert!(!detail.contains("private"));
    assert!(detail.contains("token=[REDACTED]"));
}

#[test]
fn item_and_request_disagreeing_about_the_bound_target_cannot_be_shown() {
    for id in [OTHER, "142aeb98", "wrong"] {
        let mut calls = active();
        calls.observe(&invocation("read", id, "list_objects"), true);
        let mut params = request();
        params["itemId"] = json!("read");
        unidentified(card(&mut calls, &params));
    }
    let mut params = request();
    params["tool"] = json!("call");
    let mut payload = invocation("read", TARGET, "list_objects")["arguments"].clone();
    payload["arguments"]["instance_id"] = json!(OTHER);
    params["arguments"] = payload;
    unidentified(card(&mut active(), &params));
}

#[test]
fn an_invalid_reference_never_falls_back_to_embedded_arguments() {
    for id in [json!("not-open"), json!(" "), Value::Null, json!(7)] {
        let mut params = request();
        params["itemId"] = id;
        params["tool"] = json!("call");
        params["arguments"] = invocation("read", TARGET, "list_objects")["arguments"].clone();
        unidentified(card(&mut active(), &params));
    }
}

#[test]
fn other_tools_and_fieldful_forms_keep_their_original_contract() {
    let mut params = request();
    params["serverName"] = json!("other");
    assert_eq!(card(&mut active(), &params)["detail"], params["message"]);
    let mut search = request();
    search["_meta"]["tool_name"] = json!("search");
    assert_eq!(
        card(&mut active(), &search)["title"],
        "Approve MCP action (dcc-mcp-gateway)"
    );
    let mut form = request();
    form["requestedSchema"]["properties"] = json!({"answer":{"type":"boolean"}});
    assert!(build_codex_approval_request(METHOD, &form).is_none());
    let mut url = request();
    url["mode"] = json!("url");
    url["url"] = json!("https://example.invalid/review");
    assert_eq!(
        card(&mut active(), &url)["title"],
        "Confirm external URL (dcc-mcp-gateway)"
    );
}

#[test]
fn partial_selection_or_a_second_host_selector_never_identifies_an_operation() {
    let mut params = request();
    params["tool"] = json!("call");
    params["arguments"] = invocation("read", TARGET, "list_objects")["arguments"].clone();
    for attrs in [
        json!({"gateway_session":TARGET,"dcc_lock":TARGET}),
        json!({"gateway_session":TARGET,"pid":123}),
        json!({"gateway_session":TARGET,"dcc_lock":OTHER,"pid":123}),
        json!({"gateway_session":TARGET,"dcc_lock":TARGET,"pid":0}),
    ] {
        let ctx = json!({"kind":"dcc","app":"maya","attrs":attrs});
        let mut calls = ActiveMcpCalls::for_turn("thread", "turn", Some(&ctx));
        unidentified(card(&mut calls, &params));
    }
    for key in [
        "dcc_pid",
        "instance_short",
        "host_pid",
        "dcc_type",
        "instance_id",
    ] {
        let mut conflicting = params.clone();
        conflicting["arguments"]["arguments"][key] = json!("another");
        unidentified(card(&mut active(), &conflicting));
    }
}

#[test]
fn allowlisted_names_are_specific_to_the_operation() {
    let mut params = request();
    params["tool"] = json!("call");
    params["arguments"] = json!({
        "tool_slug":format!("maya.{TARGET}.maya_scene__list_objects"),
        "arguments":{"object_type":"mesh","names":["unrelatedValue"],"old":"anotherValue","new":"replacementValue"}
    });
    let review = card(&mut active(), &params);
    assert!(review["detail"]
        .as_str()
        .unwrap()
        .contains("object_type=mesh"));
    assert!(!review.to_string().contains("Value"));
}

#[test]
fn typed_wrapper_variants_keep_direct_arguments_and_same_target_batches() {
    let mut params = request();
    params["_meta"] = Value::Null;
    params["toolName"] = json!("call_tool");
    params["arguments"] = json!({"tool_slug":format!("maya.{TARGET}.maya_scene__list_objects"),"args":{"object_type":"mesh"}});
    let read = card(&mut active(), &params);
    assert_eq!(
        read["title"],
        format!("Approve DCC action: maya_scene__list_objects (maya.{TARGET})")
    );
    assert_eq!(
        read["detail"],
        format!("target: maya.{TARGET} · args: object_type=mesh · via: dcc-mcp-gateway.call_tool")
    );
    assert!(read["detail"]
        .as_str()
        .unwrap()
        .contains("object_type=mesh"));
    let edit = json!({"tool_slug":format!("maya.{TARGET}.maya_scene__rename_object"),"arguments":{"old":"pCube1","new":"hero_mesh"}});
    params["toolName"] = json!("call_tools");
    params["arguments"] = json!({"calls":[params["arguments"].clone(),edit]});
    let batch = card(&mut active(), &params);
    assert!(batch["title"].as_str().unwrap().contains("2 calls"));
    assert_eq!(
        batch["title"],
        "Approve DCC batch (2 calls): maya_scene__list_objects, maya_scene__rename_object"
    );
    let expected=format!("targets: maya.{TARGET} · args: maya_scene__list_objects: object_type=mesh; maya_scene__rename_object: old=pCube1, new=hero_mesh · via: dcc-mcp-gateway.call_tools");
    assert_eq!(batch["detail"], expected);
    assert_eq!(batch["options"][0]["kind"], "allow_once");
    params["arguments"]["calls"][0]["arguments"] = json!({"object_type":"camera"});
    unidentified(card(&mut active(), &params));
}
