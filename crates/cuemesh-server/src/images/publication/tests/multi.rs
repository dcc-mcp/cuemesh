use super::*;
use crate::images::{self, DCC_MAX_REFERENCE_IMAGES, DCC_MAX_REFERENCE_IMAGE_BYTES};
use base64::{engine::general_purpose::STANDARD, Engine};
use uuid::Uuid;

pub(super) async fn upload(app: &Router, session: &str, mime: &str, data: &str) -> String {
    let (status, result) = request(
        app,
        &format!("/api/v1/sessions/{session}/images"),
        TOKEN,
        Some(json!({"name":"fixture","mime_type":mime,"data":data})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    result["id"].as_str().unwrap().to_owned()
}

async fn api() -> (AppState, Router) {
    // Discovery checks a real executable. None of these admission-only
    // sessions launches a child or contacts a provider.
    let exe = std::env::current_exe().unwrap();
    let mut agents: Vec<_> = ["claude-cli", "codex-app-server", "pi-rpc", "acp"]
        .into_iter()
        .map(|protocol| {
            json!({
                "id":protocol, "type":"generic",
                "entrypoints":{"acp":{"command":[exe],"protocol":protocol}}
            })
        })
        .collect();
    agents.push(json!({
        "id":"text-only", "type":"model-api",
        "entrypoints":{"model":{"protocol":"responses","base_url":"http://127.0.0.1:9","model":"offline"}}
    }));
    agents.push(json!({
        "id":"unavailable", "type":"generic",
        "entrypoints":{"acp":{"command":["missing-cuemesh-image-test-engine"],"protocol":"claude-cli"}}
    }));
    let team = json!({"apiVersion":"cuemesh.dev/v1","kind":"Team",
        "metadata":{"name":"local"},"agents":agents});
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("team.cuemesh.yaml"), team.to_string()).unwrap();
    let state = AppState::new(
        cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap()),
        state().await.store.clone(),
        "local",
        "127.0.0.1:0",
        Some(TOKEN.into()),
    )
    .unwrap();
    for id in ["s1", "s2"] {
        session(&state, id, "claude-cli").await;
    }
    let app = router(state.clone());
    (state, app)
}

fn run(attrs: Value) -> Value {
    json!({"content":"compare","context":{"kind":"dcc","app":"maya","attrs":attrs}})
}

#[tokio::test]
async fn runtimes_advertise_the_same_limits_as_the_upload_and_prompt_gates() {
    let (_state, app) = api().await;
    let (status, response) = request(&app, "/api/v1/runtimes", TOKEN, None).await;
    assert_eq!(status, StatusCode::OK);
    let rows = response["runtimes"].as_array().unwrap();
    for name in ["claude-cli", "codex-app-server", "pi-rpc", "acp"] {
        let row = rows.iter().find(|row| row["agent_id"] == name).unwrap();
        let native = name != "acp";
        assert_eq!(row["capabilities"]["reference_images"], native, "{row}");
        assert_eq!(
            row["capabilities"]["max_reference_images"],
            if native { 12 } else { 0 }
        );
        assert_eq!(
            row["capabilities"]["max_reference_image_bytes"],
            if native { 1_048_576 } else { 0 }
        );
        assert_eq!(
            row["entrypoints"]["acp"]["image_input"],
            if native { "supported" } else { "unknown" }
        );
    }
    assert_eq!(DCC_MAX_REFERENCE_IMAGES, 12);
    assert_eq!(DCC_MAX_REFERENCE_IMAGE_BYTES, 1_048_576);
    for id in ["text-only", "unavailable"] {
        let row = rows.iter().find(|row| row["agent_id"] == id).unwrap();
        assert_eq!(
            row["capabilities"],
            json!({
                "reference_images":false,"max_reference_images":0,"max_reference_image_bytes":0
            })
        );
    }
}

#[tokio::test]
async fn text_only_adapter_rejects_before_enqueue_and_capabilities_never_cross_sessions() {
    let (state, app) = api().await;
    session(&state, "text", "text-only").await;
    let id = upload(&app, "text", "image/png", PNG).await;
    for attrs in [
        json!({"reference_image_id":id}),
        json!({"reference_image_ids":[id]}),
    ] {
        let (status, error) =
            request(&app, "/api/v1/sessions/text/runs", TOKEN, Some(run(attrs))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert!(
            error
                .to_string()
                .contains("does not support reference images"),
            "{error}"
        );
    }
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    let entry = cuemesh_manifest::Entrypoint::default();
    let allowed = |session, upstream, count| {
        images::check_prompt_support(&state, "acp", &entry, session, Some(upstream), count).is_ok()
    };
    assert!(allowed("s1", "a", 1));
    assert!(!allowed("s1", "a", 2));
    for (upstream, image) in [("a", true), ("b", false)] {
        state.acp_agent_capabilities.write().unwrap().insert(
            crate::acp_session_key("acp", upstream, Some("s1")),
            json!({"promptCapabilities":{"image":image}}),
        );
    }
    assert!(allowed("s1", "a", 2));
    assert!(!allowed("s2", "a", 2));
    assert!(!allowed("s1", "b", 1));
    assert!(!allowed("s1", "b", 2));
}

#[tokio::test]
async fn session_display_attachments_do_not_select_provider_input() {
    let (state, app) = api().await;
    let id = upload(&app, "s1", "image/png", PNG).await;
    let mut task = crate::context_recall::tests::task("display", "s1", "claude-cli");
    task.context = Some(json!({"kind":"other","app":"desktop","attrs":{"desktop_image_ids":[id]}}));
    let mut media = Turn::default();
    assert!(images::for_prompt(&state, &task, "s1", "new", &mut media)
        .await
        .unwrap()
        .is_empty());
    assert!(media.references.is_empty());
}

#[tokio::test]
async fn run_admission_rejects_mixed_invalid_duplicate_oversized_and_foreign_sets_atomically() {
    let (state, app) = api().await;
    let url = "/api/v1/sessions/s1/runs";
    let first = upload(&app, "s1", "image/png", PNG).await;
    let foreign = upload(&app, "s2", "image/jpeg", JPEG).await;
    let alias = Uuid::parse_str(&first).unwrap().hyphenated().to_string();
    let too_many: Vec<_> = (0..=DCC_MAX_REFERENCE_IMAGES)
        .map(|_| Uuid::new_v4().simple().to_string())
        .collect();
    for attrs in [
        json!({"reference_image_ids":[]}),
        json!({"reference_image_ids":null}),
        json!({"reference_image_ids":first}),
        json!({"reference_image_ids":[first, ""]}),
        json!({"reference_image_ids":[first, "not-an-id"]}),
        json!({"reference_image_ids":[first, true]}),
        json!({"reference_image_ids":[first, null]}),
        json!({"reference_image_ids":[first, {}]}),
        json!({"reference_image_ids":[first, first]}),
        json!({"reference_image_ids":[first, alias]}),
        json!({"reference_image_ids":too_many}),
        json!({"reference_image_id":first, "reference_image_ids":[first]}),
        json!({"reference_image_id":null, "reference_image_ids":[first]}),
        json!({"reference_image_id":first, "reference_image_ids":null}),
        json!({"reference_image_id":""}),
    ] {
        let (status, _) = request(&app, url, TOKEN, Some(run(attrs.clone()))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{attrs}");
    }
    for id in [foreign, Uuid::new_v4().simple().to_string()] {
        let (status, _) = request(
            &app,
            url,
            TOKEN,
            Some(run(json!({"reference_image_ids":[first,id]}))),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(state.store.list_messages("s1").await.unwrap().is_empty());
    let mut ids = vec![first];
    while ids.len() < DCC_MAX_REFERENCE_IMAGES {
        ids.push(upload(&app, "s1", "image/jpeg", JPEG).await);
    }
    let (status, body) = request(
        &app,
        url,
        TOKEN,
        Some(run(json!({"reference_image_ids":ids}))),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let task = state
        .store
        .get_task(body["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut media = Turn::default();
    let blocks = images::for_prompt(&state, &task, "s1", "new", &mut media)
        .await
        .unwrap();
    assert_eq!(blocks.len(), DCC_MAX_REFERENCE_IMAGES);
    assert_eq!(blocks[0]["data"], PNG);
    assert_eq!(blocks.last().unwrap()["data"], JPEG);
}

#[tokio::test]
async fn each_member_is_byte_checked_on_upload_and_again_before_dispatch() {
    let (state, app) = api().await;
    let mut bytes = vec![0; DCC_MAX_REFERENCE_IMAGE_BYTES];
    bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    let first = upload(&app, "s1", "image/png", &STANDARD.encode(&bytes)).await;
    let second = upload(&app, "s1", "image/jpeg", JPEG).await;
    let (status, body) = request(
        &app,
        "/api/v1/sessions/s1/runs",
        TOKEN,
        Some(run(json!({"reference_image_ids":[first,second]}))),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let task = state
        .store
        .get_task(body["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    bytes.push(1);
    let oversized = STANDARD.encode(bytes);
    let (status, _) = request(
        &app,
        "/api/v1/sessions/s1/images",
        TOKEN,
        Some(json!({"name":"large","mime_type":"image/png","data":oversized})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let key = images::key("s1", &second);
    let mut media = Turn::default();
    for patch in [
        json!({"mime_type":"image/png","data":oversized}),
        json!({"mime_type":"image/jpeg","data":PNG}),
        json!({"mime_type":"image/png","data":"!!!"}),
        json!({"id":first,"mime_type":"image/png","data":PNG}),
    ] {
        let rev = state.store.settings(&key).await.unwrap().0;
        state.store.merge_settings(&key, rev, patch).await.unwrap();
        assert!(images::for_prompt(&state, &task, "s1", "new", &mut media)
            .await
            .is_err());
        assert!(media.references.is_empty());
    }
}

fn target(app: &str, instance: &str, pid: u32) -> Value {
    json!({"kind":"dcc","app":app,"host":"office","attrs":{"gateway_session":instance,"pid":pid}})
}

#[tokio::test]
async fn inherited_groups_are_ordered_target_scoped_and_never_publishable() {
    let (state, app) = api().await;
    let mut task = crate::context_recall::tests::task("follow-up", "s1", "claude-cli");
    let first = upload(&app, "s1", "image/png", PNG).await;
    let second = upload(&app, "s1", "image/jpeg", JPEG).await;
    let mut a = target("maya", "A", 111);
    a["attrs"]["reference_image_ids"] = json!([second, first]);
    let mut b = target("maya", "B", 222);
    b["attrs"]["reference_image_id"] = json!(first);
    let mut stale = a.clone();
    stale["attrs"]["reference_image_ids"] = json!([first, Uuid::new_v4().simple().to_string()]);
    for (id, ctx, role) in [
        ("a", a.clone(), "user"),
        ("b", b, "user"),
        ("noise", stale.clone(), "assistant"),
        ("cutoff", target("maya", "A", 111), "user"),
        ("stale", stale, "user"),
    ] {
        let mut message = conversations::message_record("s1", role, "context");
        message.id = id.into();
        message.context = Some(ctx);
        state.store.append_message(&message).await.unwrap();
    }
    let mut inherited = Turn::default();
    task.context = Some(target("maya", "A", 111));
    let blocks = images::for_prompt(&state, &task, "s1", "cutoff", &mut inherited)
        .await
        .unwrap();
    assert_eq!(
        blocks
            .iter()
            .map(|v| v["data"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [JPEG, PNG]
    );
    inherited.claude(&claude());
    inherited.finish_claude(&json!({"type":"result","is_error":false}));
    assert!(!inherited.has_output());
    // The newer broken selection blocks partial reuse and falling back to A.
    assert!(
        images::for_prompt(&state, &task, "s1", "next", &mut inherited)
            .await
            .unwrap()
            .is_empty()
    );
    let mut other_host = target("maya", "A", 111);
    other_host["host"] = json!("another");
    for current in [
        target("maya", "A", 222),
        target("maya", "B", 111),
        target("unreal", "A", 111),
        json!({"kind":"dcc","app":"maya"}),
        other_host,
    ] {
        task.context = Some(current);
        assert!(
            images::for_prompt(&state, &task, "s1", "cutoff", &mut inherited)
                .await
                .unwrap()
                .is_empty()
        );
    }
    task.context = Some(target("maya", "B", 222));
    let blocks = images::for_prompt(&state, &task, "s1", "cutoff", &mut inherited)
        .await
        .unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["data"], PNG);
}

#[tokio::test]
async fn selection_and_success_do_not_claim_a_view_or_an_output() {
    let (state, app, task, media) = admitted_images(true).await;
    let mut row = answer();
    row.context = task.context.clone();
    media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
    media.stage(&state, &task, &row).await;
    assert_eq!(state.store.settings(&key(&row)).await.unwrap().0, 0);
    finish(&state, task, &row).await;
    let (_, response) = request(&app, "/api/v1/sessions/s1/messages", TOKEN, None).await;
    for message in response["messages"].as_array().unwrap() {
        assert!(message.get("images").is_none());
        assert!(message.get("blocks").is_none());
    }
    assert!(!response.to_string().contains(PNG));
    assert!(!response.to_string().contains(JPEG));
}

#[tokio::test]
async fn history_checks_each_receipt_and_keeps_outputs_separate_from_verified_inspections() {
    let (state, app, task, media) = admitted_images(true).await;
    let mut row = answer();
    row.context = task.context.clone();
    media.confirm(Use::Viewed, "image/png", PNG);
    media.confirm(Use::Viewed, "image/jpeg", JPEG);
    media.confirm(Use::Output, "image/jpeg", JPEG);
    media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
    media.stage(&state, &task, &row).await;
    let (_, saved) = state.store.settings(&key(&row)).await.unwrap();
    assert_eq!(saved["receipts"].as_array().unwrap().len(), 2);
    assert!(!saved.to_string().contains(PNG) && !saved.to_string().contains(JPEG));
    finish(&state, task, &row).await;
    let path = "/api/v1/sessions/s1/messages";
    let (_, response) = request(&app, path, TOKEN, None).await;
    let message = &response["messages"][1];
    assert_eq!(
        message["images"],
        json!([{"name":"image.jpg","mimeType":"image/jpeg","data":JPEG}])
    );
    assert_eq!(message["blocks"][0]["kind"], "viewed");
    assert_eq!(message["blocks"][0]["images"].as_array().unwrap().len(), 1);
    assert_eq!(message["blocks"][0]["images"][0]["data"], PNG);
    assert_eq!(request(&app, path, TOKEN, None).await.1, response);
    for field in ["usage", "digest", "attempt", "generation", "image_id"] {
        let mut tampered = saved.clone();
        tampered["receipts"][1][field] = saved["receipts"][0][field].clone();
        if field == "attempt" || field == "generation" {
            tampered["receipts"][1][field] = json!(666);
        }
        assert!(resolve(&state, &row, tampered).await.is_none(), "{field}");
    }
    let mut reversed = saved.clone();
    reversed["receipts"].as_array_mut().unwrap().reverse();
    assert!(resolve(&state, &row, reversed).await.is_none());
    let mut foreign = row.clone();
    foreign.context = Some(target("maya", "B", 222));
    assert!(resolve(&state, &foreign, saved.clone()).await.is_none());
    let id = saved["receipts"][1]["image_id"].as_str().unwrap();
    let store_key = images::key("s1", id);
    let rev = state.store.settings(&store_key).await.unwrap().0;
    state
        .store
        .merge_settings(&store_key, rev, json!({"mime_type":"image/png","data":PNG}))
        .await
        .unwrap();
    assert!(resolve(&state, &row, saved).await.is_none());
}

#[tokio::test]
async fn superseded_or_failed_subturns_withdraw_the_whole_provisional_group() {
    let (state, _, task, media) = admitted_images(true).await;
    for (mime, data) in [("image/jpeg", JPEG), ("image/png", PNG)] {
        media.acp(&json!({"sessionUpdate":"agent_message_chunk",
            "content":{"type":"image","mimeType":mime,"data":data}}));
    }
    media.acp(
        &json!({"sessionUpdate":"agent_message","content":{"type":"text","text":"superseded"}}),
    );
    media.finish_acp(&json!({"result":{"stopReason":"end_turn"}}));
    assert!(!media.has_output());
    media.confirm(Use::Output, "image/jpeg", JPEG);
    media.confirm(Use::Output, "image/png", PNG);
    media.finish_claude(&json!({"type":"result","is_error":true}));
    let row = answer();
    media.stage(&state, &task, &row).await;
    assert_eq!(state.store.settings(&key(&row)).await.unwrap().0, 0);
}

#[test]
fn claude_cli_all_twelve_blocks_remain_in_upload_order() {
    let mut items = Vec::new();
    for i in 0..DCC_MAX_REFERENCE_IMAGES {
        let data = STANDARD.encode([0xff, 0xd8, 0xff, i as u8, 0xff, 0xd9]);
        items.push(json!({"type":"image","mimeType":"image/jpeg","data":data}));
    }
    items.push(json!({"type":"text","text":"compare"}));
    let input = crate::claude_cli_blocks(&json!({"prompt":items})).unwrap();
    assert_eq!(input.len(), DCC_MAX_REFERENCE_IMAGES + 1);
    for i in 0..DCC_MAX_REFERENCE_IMAGES {
        assert_eq!(input[i]["source"]["data"], items[i]["data"]);
        assert_eq!(input[i]["source"]["media_type"], "image/jpeg");
    }
    assert_eq!(input.last().unwrap()["text"], "compare");
}

#[tokio::test]
#[ignore = "offline stdio fixture requires Node.js"]
async fn claude_stream_json_receives_both_in_order_and_can_return_only_the_second() {
    let script = r#"
        const input=require('node:readline').createInterface({input:process.stdin});
        input.once('line',line=>{
            const blocks=JSON.parse(line).message.content;
            const images=blocks.filter(x=>x.type==='image');
            if (images.length!==2 || images[0].source.media_type!=='image/jpeg'
                || images[1].source.media_type!=='image/png' || blocks.at(-1).text!=='test') process.exit(2);
            console.log(JSON.stringify({type:'assistant',message:{role:'assistant',content:[images[1]]}}));
            process.stdout.write(JSON.stringify({type:'result',is_error:false,result:''})+'\n',()=>process.exit(0));
        });
    "#;
    let (reply, events, status) = stdio_turn("claude-cli", script, true).await;
    assert_eq!(status, "completed");
    assert_eq!(
        reply["images"],
        json!([{"name":"image.png","mimeType":"image/png","data":PNG}])
    );
    assert!(reply.get("blocks").is_none());
    assert!(!events.to_string().contains(PNG) && !events.to_string().contains(JPEG));
}

#[tokio::test]
#[ignore = "offline stdio fixture requires Node.js"]
async fn acp_checks_image_capability_and_restores_both_confirmed_images_in_selection_order() {
    let script = r#"
        const input=require('node:readline').createInterface({input:process.stdin});
        input.on('line',line=>{
            const {id,method,params}=JSON.parse(line);
            const send=x=>console.log(JSON.stringify({jsonrpc:'2.0',...x}));
            if(method==='initialize')return send({id,result:{protocolVersion:1,
                agentCapabilities:{promptCapabilities:{image:IMAGE_SUPPORT}}}});
            if(method==='session/new')return send({id,result:{sessionId:'local-session'}});
            if(method!=='session/prompt')return send({id,result:{}});
            const images=params.prompt.filter(x=>x.type==='image');
            if(images.length!==2||images[0].mimeType!=='image/jpeg'||images[1].mimeType!=='image/png'
                ||params.prompt.at(-1).type!=='text'||!params.prompt.at(-1).text.endsWith('test'))process.exit(2);
            for(const content of images.reverse())send({method:'session/update',
                params:{sessionId:params.sessionId,update:{sessionUpdate:'agent_message_chunk',content}}});
            send({id,result:{stopReason:'end_turn'}});
        });
    "#;
    let (reply, _, status) =
        stdio_turn("acp", &script.replace("IMAGE_SUPPORT", "true"), true).await;
    assert_eq!(status, "completed");
    assert_eq!(reply["images"].as_array().unwrap().len(), 2);
    assert_eq!(reply["images"][0]["data"], JPEG);
    assert_eq!(reply["images"][1]["data"], PNG);
    assert!(reply.get("blocks").is_none());
    let (reply, events, status) =
        stdio_turn("acp", &script.replace("IMAGE_SUPPORT", "false"), true).await;
    assert_ne!(status, "completed");
    assert!(reply.get("images").is_none());
    assert!(!events["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["event_type"] == "prompt.started"));
}
