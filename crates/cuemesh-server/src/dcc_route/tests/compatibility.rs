//! Exercise the bounded Desktop branch through the session and scoped MCP routers.
use super::*;

pub(super) async fn skills(
    State(registry): State<Shared>,
    Json(request): Json<Value>,
) -> Json<Value> {
    let mut data = registry.lock().unwrap();
    data.catalogs.push(request.clone());
    let id = &request["instance_id"];
    let loaded = id == A;
    Json(json!({
        "instances":[{"instance_id":id,"dcc_type":"blender","total":2}],
        "skills":[
            {"name":"blender-camera","loaded":loaded,"status":if loaded {"loaded"}else{"discovered"},"tool_count":1},
            {"name":"blender-materials","loaded":false,"status":"discovered","tool_count":2}
        ],
        "total":2,"offset":0,"truncated":false,"next_offset":null
    }))
}

fn bound_turn(f: &Fixture, app: &'static str) -> Value {
    let mut data = f.registry.lock().unwrap();
    data.app = Some(app);
    data.b_active = true;
    let mut body = submission();
    body["source"] = json!(app);
    body["context"]["app"] = json!(app);
    body["context"]["origin_source"] = json!(app);
    body["context"]["host"] = json!("editor");
    body
}

#[tokio::test]
async fn bound_scene_inventory_preserves_each_hosts_arguments_and_objects() {
    for (app, tool, args, payload) in [
        (
            "maya",
            "maya_scene__list_objects",
            json!({"object_type":"transform","dag":false}),
            json!({"context":{"objects":["Cube"]}}),
        ),
        (
            "blender",
            "blender_scene__list_objects",
            json!({}),
            json!({"context":{"objects":[{"name":"Cube","type":"MESH"}]}}),
        ),
        (
            "houdini",
            "houdini_scene__list_obj_nodes",
            json!({}),
            json!({"context":{"nodes":[{"name":"Cube","path":"/obj/Cube"}]}}),
        ),
        (
            "3dsmax",
            "3dsmax_scene__list_scene_nodes",
            json!({}),
            json!({"data":{"nodes":[{"node_name":"Cube","object_id":42}]}}),
        ),
        (
            "unreal",
            "unreal_actors__list_actors",
            json!({}),
            json!({"result":{"structuredContent":{"data":{"actors":["Cube"]}}}}),
        ),
    ] {
        let f = Fixture::new("claude-cli").await;
        let body = bound_turn(&f, app);
        f.registry.lock().unwrap().output = Some(payload);
        let task = f.claim_body(false, body).await;
        let state = deployment::for_attempt(&f.state, &task).await.unwrap();
        let conn = studio_mcp::Connection::open(&state, Some(&task))
            .await
            .unwrap()
            .unwrap();
        let result = call(&conn, "list_scene_objects", json!({})).await;
        assert_eq!(result["isError"], false, "{app}: {result}");
        let view = &result["structuredContent"];
        assert_eq!(view["objects"][0]["name"], "Cube", "{app}");
        assert_eq!(view["request_id"], "actual-1", "{app}");
        let data = f.registry.lock().unwrap();
        assert_eq!(data.calls.len(), 1);
        assert_eq!(data.calls[0]["tool_slug"], format!("{app}.{A}.{tool}"));
        assert_eq!(data.calls[0]["arguments"], args, "{app}");
    }
}

#[tokio::test]
async fn selected_skill_and_catalog_are_checked_on_a_without_loading_or_borrowing_from_b() {
    let f = Fixture::new("codex-app-server").await;
    let mut body = bound_turn(&f, "blender");
    body["context"]["attrs"]["requested_dcc_skill"] = json!("blender-materials");
    assert!(f.submit(false, body.clone()).await.0.is_client_error());
    body["context"]["attrs"]["requested_dcc_skill"] = json!("blender-camera");
    let task = f.claim_body(false, body).await;
    let state = deployment::for_attempt(&f.state, &task).await.unwrap();
    let conn = studio_mcp::Connection::open(&state, Some(&task))
        .await
        .unwrap()
        .unwrap();
    let listed = call(&conn, "list_skills", json!({})).await;
    assert_eq!(listed["isError"], false);
    let skills: Value =
        serde_json::from_str(listed["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(skills[0]["name"], "blender-camera");
    assert_eq!(skills[1]["loaded"], false);
    assert_eq!(
        call(&conn, "list_skills", json!({"instance_id": B})).await["isError"],
        true
    );
    assert_eq!(
        call(
            &conn,
            "load_skill",
            json!({"skill_name":"blender-materials"})
        )
        .await["isError"],
        true
    );
    let response = call(
        &conn,
        "call",
        json!({"tool_slug":"blender_camera__list_cameras"}),
    )
    .await;
    assert_eq!(response["isError"], false);
    let data = f.registry.lock().unwrap();
    assert!(data.catalogs.len() >= 3);
    assert!(data
        .catalogs
        .iter()
        .all(|row| row["instance_id"] == A && row["dcc_type"] == "blender"));
    assert_eq!(data.calls.len(), 1);
    assert_eq!(
        data.calls[0]["tool_slug"],
        format!("blender.{A}.blender_camera__list_cameras")
    );
}
