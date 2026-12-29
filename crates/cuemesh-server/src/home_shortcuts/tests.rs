use super::*;
use crate::{context_recall::tests::state, router, AppState};
use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use cuemesh_core::{Adapter, AdapterError, InvokeResult, ToolCallResult, ToolView};
use cuemesh_manifest::{AgentType, ManifestSet};
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "shortcut-fixture";

async fn service(yaml: &str) -> AppState {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("team.cuemesh.yaml"), yaml).unwrap();
    let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
    AppState::new(
        directory,
        state().await.store.clone(),
        "local",
        "127.0.0.1:0",
        Some(TOKEN.into()),
    )
    .unwrap()
}

async fn list(app: &Router, agent: &str, token: &str, expected: StatusCode) -> Value {
    let request = Request::get(format!("/api/v1/agents/{agent}/skills"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), expected);
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

const MANIFEST: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  skills:
    - id: maya-scene
      prompt_guidance: private-guidance-marker
      source: "file:///private-source-marker"
      workspace: private-workspace-marker
      buddy:
        shortcuts:
          - {host: maya, phase: modeling, group: gallery}
          - {host: maya, phase: modeling, group: gallery}
          - {host: maya, phase: modeling, group: shortcuts}
    - id: mesh-review
      prompt_guidance: private-review-marker
      buddy:
        shortcuts:
          - {host: desktop, phase: review, group: gallery}
    - id: disabled
      prompt_guidance: private-disabled-marker
      buddy: {shortcuts: [{host: maya, phase: general, group: shortcuts}]}
    - id: no-guidance
      prompt_guidance: "    "
      buddy: {shortcuts: [{host: maya, phase: general, group: shortcuts}]}
    - id: unbound
      prompt_guidance: private-unbound-marker
      buddy: {shortcuts: [{host: maya, phase: fx, group: gallery}]}
    - id: classic
      prompt_guidance: private-classic-marker
agents:
  - id: lead
    type: claude
    skills:
      items: [{ref: mesh-review}, {ref: maya-scene}, {ref: disabled, enabled: false}, {ref: no-guidance}]
    capabilities: {skills: supported}
  - id: secondary
    type: generic
    skills:
      items: [{ref: unbound}]
    capabilities: {skills: supported}
  - id: legacy
    type: generic
    skills:
      items: [{ref: classic}]
    capabilities: {skills: supported}
  - id: offline
    type: generic
    enabled: false
    skills:
      items: [{ref: mesh-review}]
    capabilities: {skills: supported}
"#;

#[tokio::test]
async fn documented_manifest_matches_the_route_and_legacy_payload_is_unchanged() {
    let section = include_str!("../../../../docs/frontend-contract.md")
        .split_once("### Agent home shortcuts")
        .unwrap()
        .1;
    let sample = |marker: &str| {
        section
            .split_once(marker)
            .unwrap()
            .1
            .split_once("```")
            .unwrap()
            .0
    };
    let manifest = sample("```yaml");
    let expected: Value = serde_json::from_str(sample("```json")).unwrap();
    let mut actual = list(
        &router(service(manifest).await),
        "voxy-lead",
        TOKEN,
        StatusCode::OK,
    )
    .await;
    assert_eq!(actual["home_shortcuts"], expected["home_shortcuts"]);
    assert!(!actual
        .to_string()
        .contains("Report selection and scene units."));
    actual.as_object_mut().unwrap().remove("home_shortcuts");

    let mut legacy: Value = serde_yaml::from_str(manifest).unwrap();
    legacy["catalogs"]["skills"][0]
        .as_object_mut()
        .unwrap()
        .remove("buddy");
    let legacy = service(&serde_yaml::to_string(&legacy).unwrap()).await;
    assert_eq!(
        list(&router(legacy), "voxy-lead", TOKEN, StatusCode::OK).await,
        actual
    );
}

#[tokio::test]
async fn route_joins_only_this_agents_prompt_guidance_and_never_writes_preferences() {
    let state = service(MANIFEST).await;
    let app = router(state.clone());
    list(&app, "lead", "invalid-token", StatusCode::UNAUTHORIZED).await;
    list(&app, "missing", TOKEN, StatusCode::NOT_FOUND).await;
    let lead = list(&app, "lead", TOKEN, StatusCode::OK).await;
    assert_eq!(
        lead["prompt_guidance"],
        json!(["mesh-review", "maya-scene"])
    );
    assert_eq!(
        lead["home_shortcuts"],
        json!([
            {"skillId":"mesh-review","host":"desktop","phase":"review","group":"gallery"},
            {"skillId":"maya-scene","host":"maya","phase":"modeling","group":"gallery"},
            {"skillId":"maya-scene","host":"maya","phase":"modeling","group":"shortcuts"}
        ])
    );
    assert!(!lead.to_string().contains("private-"));
    assert_eq!(lead, list(&app, "lead", TOKEN, StatusCode::OK).await);
    let other = list(&app, "secondary", TOKEN, StatusCode::OK).await;
    assert_eq!(
        other["home_shortcuts"],
        json!([
            {"skillId":"unbound","host":"maya","phase":"fx","group":"gallery"}
        ])
    );
    let legacy = list(&app, "legacy", TOKEN, StatusCode::OK).await;
    assert_eq!(legacy.as_object().unwrap().len(), 3);
    assert_eq!(legacy["prompt_guidance"], json!(["classic"]));
    assert!(legacy.get("home_shortcuts").is_none());
    // Manifest composition removes disabled agents from the directory.
    assert!(list(&app, "offline", TOKEN, StatusCode::NOT_FOUND)
        .await
        .get("home_shortcuts")
        .is_none());
    assert_eq!(
        state.store.settings("preferences").await.unwrap(),
        (0, json!({}))
    );
    assert!(state.store.list_tasks().await.unwrap().is_empty());
}

// The only simulated edge is a provider refreshing the declared inventory.
struct Inventory;
#[async_trait::async_trait]
impl Adapter for Inventory {
    fn agent_type(&self) -> AgentType {
        AgentType::Generic
    }

    async fn list_skills(
        &self,
        _agent: &AgentManifest,
        mut declared: ResourceList<SkillView>,
    ) -> Result<ResourceList<SkillView>, AdapterError> {
        let items = declared.items.as_mut().unwrap();
        let mut injected = items[0].clone();
        injected.id = "unbound".into();
        items.push(injected);
        items.retain(|item| item.id != "missing");
        let mut conflict = items
            .iter()
            .find(|item| item.id == "conflict")
            .unwrap()
            .clone();
        conflict.enabled = false;
        items.push(conflict);
        let duplicate = items
            .iter()
            .find(|item| item.id == "duplicate")
            .unwrap()
            .clone();
        items.push(duplicate);
        for item in items {
            match item.id.as_str() {
                "changed" => item.drift = true,
                "revoked" => item.enabled = false,
                "external" => item.source = "discovered".into(),
                _ => {}
            }
        }
        Ok(declared)
    }

    async fn list_tools(
        &self,
        _: &AgentManifest,
        _: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        panic!("no tool discovery needed")
    }
    async fn invoke_skill(
        &self,
        _: &AgentManifest,
        _: &str,
        _: &str,
    ) -> Result<InvokeResult, AdapterError> {
        panic!("listing cannot invoke a skill")
    }
    async fn call_tool(
        &self,
        _: &AgentManifest,
        _: &str,
        _: &str,
        _: Value,
    ) -> Result<ToolCallResult, AdapterError> {
        panic!("listing cannot call a tool")
    }
}

fn catalog(entries: Vec<(&str, Value)>) -> String {
    let skills: Vec<_> = entries
        .iter()
        .map(|(id, buddy)| {
            json!({
                "id":id,"prompt_guidance":"private-guidance-marker","buddy":buddy
            })
        })
        .collect();
    let bindings: Vec<_> = entries
        .iter()
        .filter(|(id, _)| *id != "unbound")
        .map(|(id, _)| json!({"ref":id}))
        .collect();
    serde_yaml::to_string(&json!({
        "apiVersion":"cuemesh.dev/v1","kind":"Team",
        "catalogs":{"skills":skills},
        "agents":[{"id":"lead","type":"generic","capabilities":{"skills":"supported"},"skills":{"items":bindings}}]
    })).unwrap()
}

fn placement_row() -> Value {
    json!({"host":"maya","phase":"modeling","group":"gallery"})
}

#[tokio::test]
async fn adapter_drift_disabled_absent_and_unbound_rows_are_filtered() {
    let yaml = catalog(
        [
            "changed",
            "current",
            "revoked",
            "missing",
            "conflict",
            "duplicate",
            "external",
            "unbound",
        ]
        .map(|id| (id, json!({"shortcuts":[placement_row()]})))
        .to_vec(),
    );
    let mut state = service(&yaml).await;
    state.generic_adapter = Arc::new(Inventory);
    let result = list(&router(state), "lead", TOKEN, StatusCode::OK).await;
    assert_eq!(
        result["prompt_guidance"],
        json!([
            "changed",
            "current",
            "revoked",
            "missing",
            "conflict",
            "duplicate",
            "external"
        ])
    );
    assert_eq!(
        result["home_shortcuts"],
        json!([
            {"skillId":"current","host":"maya","phase":"modeling","group":"gallery"}
        ])
    );
}

#[tokio::test]
async fn bad_shapes_and_unsafe_fields_cannot_supply_defaults_or_override_identity() {
    let mut rows = vec![
        Value::Null,
        json!({}),
        json!(["maya", "modeling", "gallery"]),
    ];
    for (key, value) in [
        ("host", json!("Maya")),
        ("host", json!("maya-2024")),
        ("host", json!("*")),
        ("host", json!("file:///private-marker")),
        ("phase", json!("make-it")),
        ("group", json!("run")),
        ("group", json!(false)),
        ("agentId", json!("someone")),
        ("skillId", json!("spoof")),
        ("prompt", json!("private-marker")),
        ("source", json!("private-marker")),
        ("path", json!("private-marker")),
        ("script", json!("private-marker")),
        ("permissions", json!(true)),
        ("model", json!("private-marker")),
    ] {
        let mut bad = placement_row();
        bad[key] = value;
        rows.push(bad);
    }
    rows.push(placement_row());
    let good = json!({"shortcuts":[placement_row()]});
    let long = "a".repeat(65);
    let yaml = catalog(vec![
        ("unknown", json!({"groups":[placement_row()]})),
        ("wrong-shape", json!({"shortcuts":placement_row()})),
        (
            "extra",
            json!({"shortcuts":[placement_row()],"script":"private-marker"}),
        ),
        ("bad--id", good.clone()),
        ("Upper", good.clone()),
        (&long, good),
        ("mixed", json!({"shortcuts":rows})),
    ]);
    let body = list(&router(service(&yaml).await), "lead", TOKEN, StatusCode::OK).await;
    assert_eq!(
        body["home_shortcuts"],
        json!([
            {"skillId":"mixed","host":"maya","phase":"modeling","group":"gallery"}
        ])
    );
    assert!(!body.to_string().contains("private-"));
}

#[tokio::test]
async fn first_32_unique_placements_are_kept_across_the_agent_in_stable_order() {
    let ids: Vec<_> = (0..36).map(|i| format!("skill-{i}")).collect();
    let yaml = catalog(
        ids.iter()
            .map(|id| {
                (
                    id.as_str(),
                    json!({"shortcuts":[placement_row(),placement_row()]}),
                )
            })
            .collect(),
    );
    let result = list(&router(service(&yaml).await), "lead", TOKEN, StatusCode::OK).await;
    let rows = result["home_shortcuts"].as_array().unwrap();
    assert_eq!(rows.len(), 32);
    for (row, id) in rows.iter().zip(ids) {
        assert_eq!(row["skillId"], id);
        assert_eq!(row.as_object().unwrap().len(), 4);
    }
}
