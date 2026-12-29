//! Read-only scene inventories. Planning and execution still use StudioHost.
use super::*;

const LIMIT: usize = 200;
const INVENTORY_BYTES: usize = 24 * 1024;

struct Query {
    skill: &'static str,
    tool: &'static str,
    rows: &'static str,
}

fn query(app: &str) -> Option<Query> {
    let (skill, tool, rows) = match app {
        "houdini" => ("houdini-scene", "houdini_scene__list_obj_nodes", "nodes"),
        "3dsmax" => ("3dsmax-scene", "3dsmax_scene__list_scene_nodes", "nodes"),
        "unreal" => ("unreal-actors", "unreal_actors__list_actors", "actors"),
        _ => return None,
    };
    Some(Query { skill, tool, rows })
}

pub(super) fn supports(app: &str) -> bool {
    StudioHost::from_app(app).is_some() || query(app).is_some()
}

fn label(value: &Value) -> Option<&str> {
    value.as_str().filter(|name| {
        !name.trim().is_empty() && name.len() <= 512 && !name.chars().any(char::is_control)
    })
}

fn project(app: &str, query: &Query, reply: &Value) -> Result<Value, ServerError> {
    if reply["isError"] == true || reply["result"]["isError"] == true {
        return Err(ServerError::BadGateway(
            "DCC returned an error instead of a scene inventory".into(),
        ));
    }
    // Core may wrap a legacy 3ds Max data result, a Python skill context,
    // or a native UE4 MCP receipt. UE4.18 sends the actor list below
    // `result.structuredContent.data`, while newer adapters may expose the
    // structured content directly. Keep the accepted envelopes explicit so
    // arbitrary nested payloads are never treated as a scene inventory.
    let (data, rows) = [
        &reply["result"]["structuredContent"]["data"],
        &reply["result"]["structuredContent"],
        &reply["structuredContent"]["data"],
        &reply["structuredContent"],
        &reply["context"]["data"],
        &reply["context"],
        &reply["data"],
        reply,
    ]
    .into_iter()
    .find_map(|row| row[query.rows].as_array().map(|rows| (row, rows)))
    .ok_or_else(|| ServerError::BadGateway("Missing scene inventory".into()))?;
    let mut objects = Vec::with_capacity(rows.len().min(LIMIT));
    let mut remaining = INVENTORY_BYTES;
    for row in rows.iter().take(LIMIT) {
        let (name, kind) = match app {
            "3dsmax" => (label(&row["node_name"]), label(&row["class_name"])),
            "unreal" => (
                label(row).or_else(|| label(&row["name"])),
                label(&row["class"]),
            ),
            _ => (label(&row["name"]), label(&row["type"])),
        };
        let name =
            name.ok_or_else(|| ServerError::BadGateway("Invalid scene object name".into()))?;
        let mut object = json!({"name":name});
        if let Some(kind) = kind {
            object["type"] = json!(kind);
        }
        if app == "houdini" {
            if let Some(path) =
                label(&row["path"]).filter(|v| v.starts_with("/obj/") && !v.contains(".."))
            {
                object["path"] = json!(path);
            }
        }
        if app == "3dsmax" {
            if let Some(id) = row["object_id"].as_u64() {
                object["object_id"] = json!(id);
            }
        }
        // Escaping can expand user-supplied names. Bound the serialized size
        // as well as the row count, without splitting a Unicode name or a row.
        let Some(left) = remaining.checked_sub(object.to_string().len() + 1) else {
            break;
        };
        remaining = left;
        objects.push(object);
    }
    let truncated = data["truncated"] == true
        || rows.len() > objects.len()
        || data["count"]
            .as_u64()
            .is_some_and(|n| n > rows.len() as u64);
    Ok(json!({
        "count":objects.len(), "truncated":truncated, "objects":objects,
        "request_id":reply["request_id"]
    }))
}

pub(super) fn project_for_host(app: &str, reply: &Value) -> Result<Value, ServerError> {
    let query = query(app)
        .ok_or_else(|| ServerError::InvalidRequest("Scene inventory is unavailable".into()))?;
    project(app, &query, reply)
}

pub(super) async fn list(gateway: &Gateway, target: &Instance) -> Result<Value, ServerError> {
    let app = target.dcc_type.as_str();
    let query = query(app)
        .ok_or_else(|| ServerError::InvalidRequest("Scene inventory is unavailable".into()))?;
    gateway.load(target, query.skill).await?;
    let output = gateway.call(target, query.tool, json!({})).await?;
    project(app, &query, &output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(app: &str, data: Value) -> Value {
        project(app, &query(app).unwrap(), &data).unwrap()
    }

    #[test]
    fn read_only_hosts_never_acquire_plan_capabilities() {
        for app in ["houdini", "3dsmax", "unreal"] {
            assert!(supports(app));
            assert!(StudioHost::from_app(app).is_none());
        }
        assert!(!supports("other"));
        assert!(query("blender").is_none());
    }

    #[tokio::test]
    async fn each_scoped_inventory_loads_and_calls_only_its_own_read_tool() {
        use axum::{
            routing::{get, post},
            Router,
        };
        use std::sync::{Arc, Mutex};
        let id = "23456789-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        for (app, skill, suffix, fields) in [
            (
                "houdini",
                "houdini-scene",
                "houdini_scene__list_obj_nodes",
                json!({"context":{"nodes":[{"name":"Block","path":"/obj/Block"}]}}),
            ),
            (
                "3dsmax",
                "3dsmax-scene",
                "3dsmax_scene__list_scene_nodes",
                json!({"data":{"nodes":[{"node_name":"Block","class_name":"Mesh"}]}}),
            ),
            (
                "unreal",
                "unreal-actors",
                "unreal_actors__list_actors",
                json!({"actors":[{"name":"Block","class":"Actor"}]}),
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = Gateway {
                policy: Default::default(),
                base: format!("http://{}/", listener.local_addr().unwrap())
                    .parse()
                    .unwrap(),
                client: reqwest::Client::builder().no_proxy().build().unwrap(),
            };
            let row = json!({"instance_id":id,"instance_short":"23456789","display_id":app,
                "dcc_type":app,"host":"127.0.0.1","status":"available","stale":false});
            let loaded = Arc::new(Mutex::new(Vec::new()));
            let calls = Arc::clone(&loaded);
            let router = Router::new()
                .route("/v1/instances",get(move || async move {Json(json!({"instances":[row]}))}))
                .route("/v1/load_skill",post(move |Json(body):Json<Value>| {
                    let trace=Arc::clone(&calls);
                    async move {
                        assert_eq!(body["instance_id"],id);
                        assert_eq!(body["dcc_type"],app);
                        trace.lock().unwrap().push(body["skill_name"].clone());
                        Json(json!({"loaded":true,"instance_id":id}))
                    }
                }))
                .route("/v1/call",post(move |Json(body):Json<Value>| {
                    let mut output=fields.clone();
                    async move {
                        assert_eq!(body["tool_slug"],format!("{app}.23456789.{suffix}"));
                        assert_eq!(body["arguments"],json!({}));
                        output["success"]=json!(true);
                        Json(json!({"request_id":"receipt","_meta":{"dcc":{"instance_id":id}},"output":output}))
                    }
                }));
            let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let target = gateway.target(id).await.unwrap();
            let result = scene_objects(&gateway, &target).await.unwrap();
            assert_eq!(*loaded.lock().unwrap(), vec![json!(skill)]);
            assert_eq!(result["objects"][0]["name"], "Block");
            assert_eq!(result["request_id"], "receipt");
            assert_eq!(result["count"], 1);
            let text = instructions(
                None,
                Some(&json!({"kind":"dcc","app":app,"attrs":{"gateway_session":id}})),
            );
            assert!(text.contains("list_scene_objects"));
            assert!(!text.contains("dcc-plan"));
            task.abort();
        }
    }

    #[test]
    fn long_names_are_never_partially_returned_or_mistaken_for_a_complete_inventory() {
        let name = "物体".repeat(80);
        let result = read("unreal", json!({"actors":vec![name.clone();80]}));
        let objects = result["objects"].as_array().unwrap();
        assert!(!objects.is_empty() && objects.len() < 80);
        assert!(objects.iter().all(|v| v["name"] == name));
        assert!(result["objects"].to_string().len() <= INVENTORY_BYTES + 2);
        assert_eq!(result["truncated"], true);
    }

    #[test]
    fn inventories_are_typed_bounded_and_preserve_the_receipt() {
        let result = read(
            "houdini",
            json!({
                "request_id":"local-read",
                "context":{"nodes":[{"name":"Chair","type":"geo","path":"/obj/Chair","metadata":"private"}]}
            }),
        );
        assert_eq!(result["request_id"], "local-read");
        assert_eq!(
            result["objects"],
            json!([{"name":"Chair","type":"geo","path":"/obj/Chair"}])
        );
        let max = read(
            "3dsmax",
            json!({"data":{"nodes":[{"node_name":"Sofa","object_id":42,
            "class_name":"Mesh","workspace":"private"}],"truncated":true}}),
        );
        assert_eq!(
            max["objects"],
            json!([{"name":"Sofa","object_id":42,"type":"Mesh"}])
        );
        assert_eq!(max["truncated"], true);
        assert_eq!(
            read(
                "unreal",
                json!({"actors":[{"name":"Chair","class":"StaticMeshActor"}]})
            )["objects"],
            json!([{"name":"Chair","type":"StaticMeshActor"}])
        );
        let unreal = read(
            "unreal",
            json!({"context":{"actors":vec!["Chair";LIMIT+2]}}),
        );
        assert_eq!(unreal["count"], LIMIT);
        assert_eq!(unreal["truncated"], true);
        assert_eq!(unreal["objects"][0], json!({"name":"Chair"}));
        assert!(project(
            "houdini",
            &query("houdini").unwrap(),
            &json!({"nodes":[{"name":null}]})
        )
        .is_err());
        assert!(project("unreal", &query("unreal").unwrap(), &json!({"nodes":[]})).is_err());
    }

    #[test]
    fn unreal_418_mcp_structured_content_envelope_is_projected() {
        let result = read(
            "unreal",
            json!({
                "request_id":"ue418-read",
                "result": {
                    "structuredContent": {
                        "data": {
                            "count": 2,
                            "actors": [
                                {"name":"Block","class":"StaticMeshActor"},
                                {"name":"Camera","class":"CameraActor"}
                            ]
                        }
                    }
                }
            }),
        );
        assert_eq!(result["request_id"], "ue418-read");
        assert_eq!(result["count"], 2);
        assert_eq!(
            result["objects"],
            json!([
                {"name":"Block","type":"StaticMeshActor"},
                {"name":"Camera","type":"CameraActor"}
            ])
        );
        assert_eq!(result["truncated"], false);
    }

    #[test]
    fn structured_content_data_keeps_truncation_metadata() {
        let result = read(
            "unreal",
            json!({
                "structuredContent": {
                    "data": {
                        "count": 201,
                        "truncated": true,
                        "actors": [{"name":"Block","class":"Actor"}]
                    }
                }
            }),
        );
        assert_eq!(result["count"], 1);
        assert_eq!(result["truncated"], true);
        assert_eq!(result["objects"][0]["name"], "Block");
    }

    #[test]
    fn structured_content_direct_actors_are_supported_without_legacy_fallback() {
        let result = read(
            "unreal",
            json!({
                "context": {"actors": []},
                "result": {
                    "structuredContent": {
                        "actors": ["Block", "Camera"],
                        "count": 2
                    }
                }
            }),
        );
        assert_eq!(result["count"], 2);
        assert_eq!(result["objects"][0]["name"], "Block");
        assert_eq!(result["objects"][1]["name"], "Camera");
    }

    #[test]
    fn structured_content_error_receipt_cannot_become_a_scene_inventory() {
        let result = project(
            "unreal",
            &query("unreal").unwrap(),
            &json!({
                "result": {
                    "isError": true,
                    "structuredContent": {"data": {"actors": [{"name":"forged"}]}}
                }
            }),
        );
        assert!(result.is_err());
    }
}
