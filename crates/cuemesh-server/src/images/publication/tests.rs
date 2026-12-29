use super::*;
use crate::{
    context_recall::tests::{session, state},
    now, router, timestamp_after_seconds,
};
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use tower::ServiceExt;

mod multi;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aRuoAAAAASUVORK5CYII=";
const TOKEN: &str = "owner-fixture";
// Minimal fixture for the existing JPEG signature and end-marker checks.
const JPEG: &str = "/9j/4AAC/9k=";

async fn request(app: &Router, path: &str, auth: &str, post: Option<Value>) -> (StatusCode, Value) {
    let method = if post.is_some() { "POST" } else { "GET" };
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {auth}"))
        .header("content-type", "application/json")
        .body(post.map_or_else(Body::empty, |v| Body::from(v.to_string())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    if status.is_success() && path.ends_with("/messages") {
        assert_eq!(response.headers()["cache-control"], "private, no-store");
    }
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

async fn admitted() -> (AppState, Router, TaskRecord, Turn) {
    admitted_images(false).await
}

async fn admitted_images(multiple: bool) -> (AppState, Router, TaskRecord, Turn) {
    let state = state().await;
    session(&state, "s1", "maya").await;
    session(&state, "s2", "maya").await;
    let app = router(state.clone());
    let (status, uploaded) = request(
        &app,
        "/api/v1/sessions/s1/images",
        TOKEN,
        Some(json!({"name":"private.png","mime_type":"image/png","data":PNG})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = uploaded["id"].as_str().unwrap();
    let attrs = if multiple {
        let second = multi::upload(&app, "s1", "image/jpeg", JPEG).await;
        json!({"reference_image_ids":[id,second]})
    } else {
        json!({"reference_image_id":id})
    };
    let at = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id":"run_1","session_id":"s1","agent_id":"maya","source":"fixture",
        "kind":"prompt","status":"queued","prompt":"inspect","attempts":0,
        "max_attempts":2,"run_after":at,"created_at":at,"updated_at":at,
        "context":{"attrs":attrs}
    }))
    .unwrap();
    super::super::validate_reference(&state, "s1", task.context.as_ref())
        .await
        .unwrap();
    assert!(
        super::super::validate_reference(&state, "s2", task.context.as_ref())
            .await
            .is_err()
    );
    state.store.enqueue_task(&task, None).await.unwrap();
    let task = state
        .store
        .claim_next_task(&at, &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    let mut user = conversations::message_record("s1", "user", "inspect");
    user.id = "msg_run_1_user".into();
    user.context = task.context.clone();
    assert!(state
        .store
        .start_prompt_attempt(&task, &user)
        .await
        .unwrap());
    let mut media = Turn::default();
    let blocks = super::super::for_prompt(&state, &task, "s1", &user.id, &mut media)
        .await
        .unwrap();
    assert_eq!(blocks.len(), if multiple { 2 } else { 1 });
    assert_eq!(blocks[0]["data"], PNG);
    if multiple {
        assert_eq!(blocks[1]["data"], JPEG);
    }
    (state, app, task, media)
}

fn answer() -> MessageRecord {
    let mut row = conversations::message_record("s1", "assistant", "lighting proof");
    row.id = "msg_run_1_assistant".into();
    row
}

async fn finish(state: &AppState, mut task: TaskRecord, row: &MessageRecord) {
    task.status = "completed".into();
    task.updated_at = now();
    task.completed_at = Some(task.updated_at.clone());
    assert!(state
        .store
        .finish_claimed_task(&task, Some(row), None)
        .await
        .unwrap());
}

fn claude() -> Value {
    json!({"type":"assistant","message":{"role":"assistant","content":[
        {"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}}
    ]}})
}

#[tokio::test]
async fn admitted_return_survives_history_without_becoming_searchable_media() {
    let (state, app, task, media) = admitted().await;
    let row = answer();
    media.claude(&claude());
    assert!(!media.has_output());
    media.finish_claude(&json!({"type":"result","is_error":false,"subtype":"success"}));
    assert!(media.has_output());
    media.stage(&state, &task, &row).await;
    let (_, staged) = state.store.settings(&key(&row)).await.unwrap();
    assert!(!staged.to_string().contains(PNG));
    assert!(resolve(&state, &row, staged.clone()).await.is_none());
    finish(&state, task, &row).await;
    let path = "/api/v1/sessions/s1/messages";
    assert_eq!(
        request(&app, path, "bad", None).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, response) = request(&app, path, TOKEN, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(response["messages"][0].get("images").is_none());
    let public = &response["messages"][1];
    assert_eq!(public["id"], row.id);
    assert_eq!(public["content"], row.content);
    assert_eq!(
        public["images"],
        json!([{"name":"image.png","mimeType":"image/png","data":PNG}])
    );
    assert!(public.get("blocks").is_none());
    assert!(!response.to_string().contains("private.png"));
    assert_eq!(request(&app, path, TOKEN, None).await.1, response);
    assert!(!request(&app, "/api/v1/sessions/s2/messages", TOKEN, None)
        .await
        .1
        .to_string()
        .contains(PNG));
    for path in [
        "/api/v1/contexts/search?q=lighting&clientId=maya&contextId=s1",
        "/api/v1/contexts/maya/s1/records/msg_run_1_assistant",
        "/api/v1/sessions/s1/events.json?after=-1",
    ] {
        let (status, result) = request(&app, path, TOKEN, None).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(!result.to_string().contains(PNG), "{path}");
        assert!(!result.to_string().contains("assistant-media:"), "{path}");
    }
    let mut relabelled = staged.clone();
    relabelled["usage"] = json!("viewed");
    assert!(resolve(&state, &row, relabelled).await.is_none());
    for field in ["attempt", "generation", "image_id", "digest"] {
        let mut invalid = staged.clone();
        invalid[field] = if field == "attempt" || field == "generation" {
            json!(99)
        } else {
            json!("wrong")
        };
        assert!(resolve(&state, &row, invalid).await.is_none());
    }
}

#[tokio::test]
async fn inspection_requires_a_separate_trusted_confirmation() {
    let (state, app, task, media) = admitted().await;
    let row = answer();
    media.stage(&state, &task, &row).await;
    assert_eq!(state.store.settings(&key(&row)).await.unwrap().0, 0);
    media.confirm(Use::Viewed, "image/png", PNG);
    media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
    media.stage(&state, &task, &row).await;
    finish(&state, task, &row).await;
    let (_, response) = request(&app, "/api/v1/sessions/s1/messages", TOKEN, None).await;
    let result = &response["messages"][1];
    assert!(result.get("images").is_none());
    assert_eq!(
        result["blocks"],
        json!([
            {"kind":"viewed","images":[{"name":"image.png","mimeType":"image/png","data":PNG}]},
            {"kind":"text","text":row.content}
        ])
    );
}

#[tokio::test]
async fn forged_metadata_and_inherited_inputs_cannot_grant_publication() {
    let (state, app, mut task, media) = admitted().await;
    let mut row = answer();
    row.context =
        Some(json!({"attrs":{"viewed":true,"images":[PNG],"blocks":[{"kind":"images"}]}}));
    let mut inherited = Turn::default();
    task.context = None;
    let auto = super::super::for_prompt(&state, &task, "s1", "later", &mut inherited)
        .await
        .unwrap();
    assert_eq!(auto.len(), 1);
    inherited.claude(&claude());
    inherited.finish_claude(&json!({"type":"result","is_error":false}));
    assert!(!inherited.has_output());
    media.acp(&json!({"sessionUpdate":"tool_call","content":{"type":"image","mimeType":"image/png","data":PNG}}));
    media.claude(&json!({"type":"user","message":{"role":"user","content":[{"type":"tool_result","content":claude()["message"]["content"]}]}}));
    assert!(!media.has_output());
    media.stage(&state, &task, &row).await;
    finish(&state, task, &row).await;
    let (_, response) = request(&app, "/api/v1/sessions/s1/messages", TOKEN, None).await;
    assert_eq!(
        response["messages"],
        json!(state.store.list_messages("s1").await.unwrap())
    );
}

// Only the provider wire is synthetic. The test runs no DCC or model.
#[tokio::test]
#[ignore = "offline stdio fixture requires Node.js"]
async fn stream_json_return_reaches_the_scoped_session_rpc() {
    let script = r#"
        const input = require('node:readline').createInterface({ input: process.stdin });
        input.once('line', line => {
            const returned = JSON.parse(line).message.content.find(item => item.type === 'image');
            if (!returned) process.exit(2);
            console.log(JSON.stringify({type:'assistant',message:{role:'assistant',content:[returned]}}));
            process.stdout.write(JSON.stringify({type:'result',is_error:false,result:''})+'\n', () => process.exit(0));
        });
    "#;
    let (reply, _, status) = stdio("claude-cli", script).await;
    assert_eq!(status, "completed");
    assert_eq!(reply["role"], "assistant");
    assert_eq!(reply["content"], "");
    assert_eq!(reply["images"][0]["data"], PNG);
    assert!(reply.get("blocks").is_none());
}

#[tokio::test]
#[ignore = "offline stdio fixture requires Node.js"]
async fn acp_terminal_and_replacement_gate_the_actual_history_rpc() {
    let script = r#"
        const stdin = require("node:readline").createInterface({input:process.stdin});
        stdin.on("line", line => {
          const {id,method,params}=JSON.parse(line);
          const send=obj=>console.log(JSON.stringify({jsonrpc:"2.0",...obj}));
          if (method==="session/new") return send({id,result:{sessionId:"local-session"}});
          if (method!=="session/prompt") return send({id,result:{protocolVersion:1}});
          const update=(content,sessionUpdate="agent_message_chunk",sessionId=params.sessionId)=>
            send({method:"session/update",params:{sessionId,update:{sessionUpdate,content}}});
          const image=params.prompt.find(block=>block.type==="image");
          if (!image) process.exit(2);
          const mode="SCENARIO";
          update(image,"agent_message_chunk","wrong-session");
          if (mode!=="foreign") update(image);
          update({type:"text",text:mode==="split"?"owner-":"first "});
          update({type:"text",text:mode==="split"?"fixture!":"part"});
          if(mode==="split")update({type:"thought",text:"nonpublic"});
          if (mode==="replace") update({type:"text",text:"replacement"},"agent_message");
          if (mode==="error") return send({id,error:{code:-1,message:"stopped"}});
          const stopReason=["cancelled","refusal"].includes(mode)?mode:"end_turn";
          send({id,result:mode==="missing"?{}:{stopReason}});
        });
    "#;
    for mode in [
        "success",
        "cancelled",
        "refusal",
        "missing",
        "replace",
        "error",
        "foreign",
        "split",
    ] {
        let (reply, events, status) = stdio("acp", &script.replace("SCENARIO", mode)).await;
        if mode == "error" {
            assert_ne!(status, "completed");
        } else {
            assert_eq!(status, "completed", "{mode}");
        }
        assert_eq!(
            reply.get("images").is_some(),
            matches!(mode, "success" | "split"),
            "{mode}"
        );
        if mode == "split" {
            let public: String = events["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["event_type"] == "prompt.delta")
                .filter_map(|e| e["data"]["delta"].as_str())
                .collect();
            assert_eq!(public, "[redacted]!");
            assert_eq!(reply["content"], public);
        }
        if mode == "success" {
            assert_eq!(reply["content"], "first part");
        }
        if mode == "replace" {
            assert_eq!(reply["content"], "replacement");
        }
    }
}

#[tokio::test]
#[ignore = "offline stdio fixture requires Node.js"]
async fn claude_terminal_and_tool_subturns_are_not_image_captions() {
    let script = r#"
        const input = require('node:readline').createInterface({input:process.stdin});
        input.once('line', line => {
            const image=JSON.parse(line).message.content.find(it=>it.type==="image");
            const send=obj=>console.log(JSON.stringify(obj));
            const frame=(...content)=>send({type:'assistant',message:{role:'assistant',content}});
            const mode="SCENARIO";
            if (mode==="stream") {
              send({type:"stream_event",event:{type:"content_block_delta",delta:{type:"text_delta",text:"withdrawn"}}});
              send({type:"stream_event",event:{type:"content_block_start",content_block:{type:"tool_use",id:"a",name:"test"}}});
            }
            if (mode==="tool") frame({type:"text",text:"withdrawn"},{type:"tool_use",id:"a",name:"test"});
            if(mode==="split") {
              for (const text of ["owner-","fixture"," token=si","mulated "]) {
                send({type:"stream_event",event:{type:"content_block_delta",delta:{type:"text_delta",text}}});
              }
            }
            frame(image);
            if (mode==="error-frame") send({type:"assistant",error:"error",message:{role:"assistant",content:[]}});
            const result={type:"result",is_error:false,subtype:"success",result:""};
            if (mode==="missing") delete result.is_error;
            if (mode==="refusal") result.stop_reason="refusal";
            if (mode==="failed") result.subtype="error_during_execution";
            if (mode==="error") result.is_error=true;
            process.stdout.write(JSON.stringify(result)+'\n',()=>process.exit(0));
        });
    "#;
    for mode in [
        "stream",
        "tool",
        "split",
        "missing",
        "refusal",
        "failed",
        "error-frame",
        "error",
    ] {
        let (reply, events, status) = stdio("claude-cli", &script.replace("SCENARIO", mode)).await;
        if mode == "error" {
            assert_ne!(status, "completed");
        } else {
            assert_eq!(status, "completed", "{mode}");
        }
        assert_eq!(
            reply.get("images").is_some(),
            matches!(mode, "stream" | "tool" | "split"),
            "{mode}"
        );
        let public: String = events["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["event_type"] == "prompt.delta")
            .filter_map(|e| e["data"]["delta"].as_str())
            .collect();
        assert!(!reply.to_string().contains("withdrawn"), "{mode}");
        assert!(
            !public.contains(TOKEN) && !public.contains("simulated"),
            "{mode}"
        );
        assert!(!reply.to_string().contains(TOKEN) && !reply.to_string().contains("simulated"));
        if mode == "tool" {
            assert!(!public.contains("withdrawn"));
        }
        if mode == "stream" {
            assert!(events["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["event_type"] == "prompt.reply.promote_to_thought"
                    && e["data"].get("delta").is_none()));
        }
    }
}

async fn stdio(protocol: &str, script: &str) -> (Value, Value, String) {
    stdio_turn(protocol, script, false).await
}

async fn stdio_turn(protocol: &str, script: &str, multiple: bool) -> (Value, Value, String) {
    let dir = tempfile::tempdir().unwrap();
    let team = json!({"apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"local"},
    "agents":[{"id":"studio","type":"generic","entrypoints":{"acp":{
        "command":["node","-e",script,"--"],"protocol":protocol
    }}}]});
    std::fs::write(dir.path().join("team.cuemesh.yaml"), team.to_string()).unwrap();
    let directory =
        cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
    let state = AppState::new(
        directory,
        state().await.store.clone(),
        "local",
        "127.0.0.1:0",
        Some(TOKEN.into()),
    )
    .unwrap();
    session(&state, "s1", "studio").await;
    let app = router(state.clone());
    let (status, upload) = request(
        &app,
        "/api/v1/sessions/s1/images",
        TOKEN,
        Some(json!({"name":"user.png","mime_type":"image/png","data":PNG})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let attrs = if multiple {
        let second = multi::upload(&app, "s1", "image/jpeg", JPEG).await;
        json!({"reference_image_ids":[second, upload["id"]]})
    } else {
        json!({"reference_image_id":upload["id"]})
    };
    let body = json!({"content":"test","context":{
        "kind":"dcc", "app":"maya", "attrs":attrs
    }});
    let (status, run) = request(&app, "/api/v1/sessions/s1/runs", TOKEN, Some(body)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{run}");
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "local")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, run["id"]);
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        conversations::execute_task(&state, task),
    )
    .await
    .expect("stdio fixture timed out");
    let done = state
        .store
        .get_task(run["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let (status, response) = request(&app, "/api/v1/sessions/s1/messages", TOKEN, None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, events) = request(
        &app,
        "/api/v1/sessions/s1/events.json?after=-1",
        TOKEN,
        None,
    )
    .await;
    (response["messages"][1].clone(), events, done.status)
}

#[test]
fn incomplete_containers_never_grant_publication() {
    for (mime, data) in [
        ("image/png", "iVBORw0KGgo="),
        ("image/jpeg", "/9j/"),
        ("image/webp", "UklGRgQAAABXRUJQ"),
    ] {
        let mut media = Turn::default();
        media.bind("id", &json!({"id":"id","mime_type":mime,"data":data}));
        media.confirm(Use::Output, mime, data);
        media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
        assert!(!media.has_output());
    }
}

#[tokio::test]
async fn legacy_history_cannot_echo_a_service_capability() {
    let state = state()
        .await
        .with_dcc_mcp_url("http://127.0.0.1:9/test-private-suffix")
        .unwrap();
    let mut row = answer();
    row.content = format!("{TOKEN} test-private-suffix password=dummy");
    row.context = Some(json!({"attrs":{"composer_text":row.content}}));
    let mut foreign = row.clone();
    foreign.session_id = "s2".into();
    let public = history(&state, "s1", &[foreign, row]).await;
    assert_eq!(public.as_array().unwrap().len(), 1);
    let serialized = public.to_string();
    assert!(!serialized.contains(TOKEN));
    assert!(!serialized.contains("test-private-suffix"));
    assert!(!serialized.contains("dummy"));
}

#[test]
fn mixed_sources_cannot_promote_or_replace_a_bound_raster() {
    let mut media = Turn::default();
    media.bind("id", &json!({"id":"id","mime_type":"image/png","data":PNG}));
    for key in ["url", "uri", "path", "source", "_meta"] {
        let mut invalid = claude();
        invalid["message"]["content"][0]["source"][key] = json!("untrusted");
        media.claude(&claude());
        media.claude(&invalid);
        media.finish_claude(&json!({"type":"result","is_error":false}));
        assert!(!media.has_output(), "{key}");
        let mut acp = json!({"sessionUpdate":"agent_message","content":{"type":"image","mimeType":"image/png","data":PNG}});
        acp["content"][key] = json!("untrusted");
        media.acp(&acp);
        media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
        assert!(!media.has_output(), "{key}");
    }
}

#[tokio::test]
async fn rejection_or_revocation_never_stages_a_view_or_output() {
    let (state, _, task, media) = admitted().await;
    let row = answer();
    for result in [
        json!({"result":{"stopReason":"cancelled"}}),
        json!({"result":{"stopReason":"refusal"}}),
        json!({"result":{"stopReason":"end_turn","isError":true}}),
        json!({"error":{"message":"failed"}}),
        json!({"result":{}}),
    ] {
        media.confirm(Use::Viewed, "image/png", PNG);
        media.confirm(Use::Output, "image/png", PNG);
        media.stage(&state, &task, &row).await;
        assert_eq!(state.store.settings(&key(&row)).await.unwrap().0, 0);
        media.finish_acp(&result);
        media.stage(&state, &task, &row).await;
        assert_eq!(state.store.settings(&key(&row)).await.unwrap().0, 0);
    }
    media.claude(&claude());
    media.finish_claude(&json!({"type":"result","is_error":false}));
    media.stage(&state, &task, &row).await;
    let (_, receipt) = state.store.settings(&key(&row)).await.unwrap();
    assert!(receipt.get("image_id").is_some());
    state.store.cancel_task(&task.id, &now()).await.unwrap();
    assert!(resolve(&state, &row, receipt).await.is_none());
}

#[tokio::test]
async fn rejected_attempts_and_replaced_uploads_do_not_restore_media() {
    let (state, app, task, media) = admitted().await;
    let row = answer();
    media.claude(&claude());
    media.finish_claude(&json!({"type":"result","is_error":false,"subtype":"success"}));
    let mut wrong_attempt = task.clone();
    wrong_attempt.attempts += 1;
    media.stage(&state, &wrong_attempt, &row).await;
    finish(&state, task, &row).await;
    let path = "/api/v1/sessions/s1/messages";
    let (_, reply) = request(&app, path, TOKEN, None).await;
    assert!(reply["messages"][1].get("images").is_none());

    let (state, app, task, media) = admitted().await;
    let id = super::super::reference_ids(task.context.as_ref().unwrap()).unwrap()[0].to_string();
    media.claude(&claude());
    media.finish_claude(&json!({"type":"result","is_error":false}));
    media.stage(&state, &task, &row).await;
    finish(&state, task, &row).await;
    let image_key = super::super::key("s1", &id);
    let (revision, _) = state.store.settings(&image_key).await.unwrap();
    state
        .store
        .merge_settings(&image_key, revision, json!({"data":"iVBORw0KGgo="}))
        .await
        .unwrap();
    let (_, reply) = request(&app, path, TOKEN, None).await;
    assert_eq!(reply["messages"][1]["content"], row.content);
    assert!(reply["messages"][1].get("images").is_none());
}

#[test]
fn oversized_records_leave_room_for_an_older_small_one() {
    let mut room = MAX_ADDED_BYTES;
    let mut rows = [json!({}), json!({}), json!({}), json!({})];
    for (row, size) in rows.iter_mut().zip([1398104, 1398104, 1398104, 96]) {
        add_media(
            row,
            Use::Output,
            json!({"data":"a".repeat(size)}),
            &mut room,
        );
    }
    assert!(rows[0]["images"].is_array() && rows[1]["images"].is_array());
    assert!(rows[2].get("images").is_none());
    assert!(rows[3]["images"].is_array());
    assert!(serde_json::to_vec(&rows).unwrap().len() <= MAX_ADDED_BYTES);
}

#[test]
fn explicit_output_only_accepts_the_exact_authorized_raster() {
    let mut media = Turn::default();
    media.bind("id", &json!({"id":"id","mime_type":"image/png","data":PNG}));
    let mut update = json!({"sessionUpdate":"agent_message_chunk","content":{"type":"image","mimeType":"image/png","data":PNG}});
    for (field, value) in [
        ("type", "text"),
        ("data", "iVBORw0KGgo="),
        ("mimeType", "image/jpeg"),
        ("uri", "https://example.invalid/a"),
        ("uri", "file:///private.png"),
    ] {
        let mut bad = update.clone();
        bad["content"][field] = json!(value);
        media.acp(&bad);
        media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
        assert!(!media.has_output());
    }
    media.acp(&update);
    media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
    assert!(media.has_output());
    media.claude(
        &json!({"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use"}]}}),
    );
    assert!(!media.has_output());
    update["sessionUpdate"] = json!("agent_thought_chunk");
    media.acp(&update);
    assert!(!media.has_output());
}
