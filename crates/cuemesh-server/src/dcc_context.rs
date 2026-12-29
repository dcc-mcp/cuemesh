use super::*;
use cuemesh_adapters::local_host_pid;

#[derive(Serialize)]
struct InstanceView<'a> {
    id: &'a str,
    app: &'a str,
    label: &'a str,
    version: Option<&'a str>,
    instance_type: Option<&'a str>,
    host_pid: Option<u64>,
    files: Vec<&'a str>,
}

impl<'a> InstanceView<'a> {
    fn from_gateway(instance: &'a Value) -> Option<Self> {
        let id = instance["instance_id"].as_str()?;
        let app = instance["dcc_type"].as_str()?;
        let label = instance["display_id"].as_str().unwrap_or(id);
        let version = instance["version"]
            .as_str()
            .filter(|value| !value.is_empty());
        let instance_type = instance
            .pointer("/lifecycle/instance_type")
            .and_then(Value::as_str);
        let files = instance["documents"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter_map(|path| path.rsplit(['/', '\\']).next())
            .filter(|name| !name.is_empty())
            .collect();
        Some(Self {
            id,
            app,
            label,
            version,
            instance_type,
            host_pid: local_host_pid(instance),
            files,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_the_gateway_instance_type() {
        for instance_type in [Some("gui"), Some("standalone"), Some("new-mode"), None] {
            let entry = json!({
                "instance_id": "test-instance",
                "dcc_type": "blender",
                "lifecycle": { "instance_type": instance_type },
            });
            let view = InstanceView::from_gateway(&entry).unwrap();
            assert_eq!(view.instance_type, instance_type);
        }
    }
}

pub(super) fn requested_pid(value: Option<&Value>) -> Result<Option<u32>, ServerError> {
    value
        .map(|value| {
            value
                .as_u64()
                .and_then(|pid| u32::try_from(pid).ok())
                .filter(|pid| *pid != 0)
                .ok_or_else(|| ServerError::InvalidRequest("invalid DCC host PID".into()))
        })
        .transpose()
}

pub(super) async fn instances(State(state): State<AppState>) -> Result<Json<Value>, ServerError> {
    state.require_dcc(None, Operation::Read)?;
    let instances = state.dcc_mcp_adapter.live_instances().await?;
    let mut views = instances
        .iter()
        .filter_map(InstanceView::from_gateway)
        .collect::<Vec<_>>();
    views.sort_unstable_by_key(|instance| (instance.app, instance.label, instance.id));
    let policy = state.policy()?;
    let mut views = json!(views);
    for view in views.as_array_mut().into_iter().flatten() {
        policy.dcc(view["id"].as_str()).annotate(view);
    }
    Ok(Json(json!({ "instances": views })))
}

/// A turn may name a loaded capability. It cannot use the field to load or grant tools.
pub(super) async fn confirm_turn_skill(
    state: &AppState,
    context: Option<&Value>,
) -> Result<(), ServerError> {
    let Some(ctx) = context else { return Ok(()) };
    let Some(value) = ctx.pointer("/attrs/requested_dcc_skill") else {
        return Ok(());
    };
    let invalid = || {
        ServerError::InvalidRequest(
            "A DCC skill requires its exact live host and a confirmed load".into(),
        )
    };
    let skill = value
        .as_str()
        .filter(|name| {
            (1..=cuemesh_adapters::MAX_DCC_SKILL_NAME_LEN).contains(&name.len())
                && name.starts_with(|c: char| c.is_ascii_alphanumeric())
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
        })
        .ok_or_else(invalid)?;
    let app = ctx["app"].as_str().ok_or_else(invalid)?;
    let id = ctx["attrs"]["gateway_session"]
        .as_str()
        .ok_or_else(invalid)?;
    let pid = requested_pid(ctx.pointer("/attrs/pid"))?.ok_or_else(invalid)?;
    if ctx["kind"] != "dcc" || ctx["attrs"]["dcc_lock"] != id {
        return Err(invalid());
    }
    state.require_dcc(Some(id), Operation::Read)?;
    match state
        .dcc_mcp_adapter
        .confirm_instance_skill(app, id, pid, skill)
        .await
    {
        Ok(()) => Ok(()),
        // Unloaded and foreign skills are admission errors; stale targets return 409; gateway failures are upstream.
        Err(AdapterError::Unsupported(_)) => Err(invalid()),
        Err(AdapterError::TargetChanged(_)) => Err(ServerError::DccTargetChanged),
        Err(error) => Err(ServerError::Adapter(error)),
    }
}

/// Match the same private registration identity used by Live Call. Only the
/// digest, never gateway addresses or launch data, belongs in a run's admission.
pub(super) async fn verified_launch(
    state: &AppState,
    app: &str,
    id: &str,
    pid: u32,
) -> Result<String, ServerError> {
    let mut fingerprint = None;
    state
        .dcc_mcp_adapter
        .verify_local_instance_guarded(app, id, pid, |identity| {
            fingerprint = Some(conversations::digest(identity));
            true
        })
        .await
        .map_err(|_| ServerError::DccTargetChanged)?;
    fingerprint.ok_or(ServerError::DccTargetChanged)
}

/// Reconfirm the exact process before allowing an operation that was waiting for review.
pub(super) async fn verify_run_host(
    state: &AppState,
    task: &TaskRecord,
) -> Result<(), ServerError> {
    if dcc_route::target(task.context.as_ref())?.is_some() {
        let session = task
            .session_id
            .as_deref()
            .ok_or(ServerError::DccTargetChanged)?;
        let lane = session_runtime::key(session, task);
        let claim = state
            .runtime_sessions
            .bound_task(&lane)
            .await
            .ok_or(ServerError::DccTargetChanged)?;
        let binding = dcc_route::Binding::for_task(&claim)?.ok_or(ServerError::DccTargetChanged)?;
        binding.check_run(state, task).await?;
        return binding.verify(state).await;
    }
    let Some(ctx) = task.context.as_ref().filter(|ctx| ctx["kind"] == "dcc") else {
        return Ok(());
    };
    let Some(id) = ctx["attrs"]["gateway_session"].as_str() else {
        return Ok(());
    };
    let Some(pid) = requested_pid(ctx.pointer("/attrs/pid"))? else {
        return Ok(());
    };
    let app = ctx["app"]
        .as_str()
        .ok_or_else(|| ServerError::InvalidRequest("Missing DCC application".into()))?;
    state.require_dcc(Some(id), Operation::Read)?;
    state
        .dcc_mcp_adapter
        .verify_local_instance(app, id, pid)
        .await
        .map_err(|_| ServerError::DccTargetChanged)
}

#[derive(Deserialize)]
pub(super) struct CaptureQuery {
    app: Option<String>,
    pid: Option<u32>,
    instance_id: Option<String>,
}

enum Selector<'a> {
    Instance(&'a str),
    Host { app: &'a str, pid: u32 },
}

impl Selector<'_> {
    fn matches(&self, instance: &Value) -> bool {
        match self {
            Self::Instance(id) => instance["instance_id"] == *id,
            Self::Host { app, pid } => {
                instance["dcc_type"] == *app && local_host_pid(instance) == Some((*pid).into())
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum CanvasView {
    Idle { canvas: () },
    Live { canvas: CanvasTopology },
}

#[derive(Deserialize, Serialize)]
struct CanvasTopology {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document_id: Option<String>,
    nodes: Vec<CanvasNode>,
    links: Vec<CanvasLink>,
}

#[derive(Deserialize, Serialize)]
struct CanvasNode {
    id: String,
    title: String,
    position: [f64; 2],
    size: [f64; 2],
}

#[derive(Deserialize, Serialize)]
struct CanvasLink {
    source: String,
    target: String,
}

pub(super) async fn canvas(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    state.require_dcc(Some(&id), Operation::Read)?;
    let context = state.dcc_mcp_adapter.instance_canvas(&id).await?;
    let view: CanvasView = serde_json::from_value(context)
        .map_err(|_| AdapterError::Failed("DCC-MCP returned an invalid canvas snapshot".into()))?;
    if let CanvasView::Live { canvas } = &view {
        if canvas.nodes.len() > 400 || canvas.links.len() > 800 {
            return Err(AdapterError::Failed("Canvas snapshot exceeds its limits".into()).into());
        }
    }
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(view)).into_response())
}

pub(super) async fn skills(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    state.require_dcc(Some(&id), Operation::Read)?;
    let skills = state.dcc_mcp_adapter.instance_skills(&id).await?;
    Ok(Json(json!({"instance_id":id,"skills":skills})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SkillRequest {
    name: String,
}

pub(super) async fn load_skill(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(skill): Json<SkillRequest>,
) -> Result<Json<Value>, ServerError> {
    state.require_dcc(Some(&id), Operation::Change)?;
    state
        .dcc_mcp_adapter
        .activate_instance_skill(&id, &skill.name)
        .await?;
    Ok(Json(
        json!({"instance_id":id,"name":skill.name,"loaded":true}),
    ))
}

pub(super) async fn capture(
    State(state): State<AppState>,
    Query(query): Query<CaptureQuery>,
) -> Result<Json<Value>, ServerError> {
    let selector = match (
        query.instance_id.as_deref(),
        query.app.as_deref(),
        query.pid,
    ) {
        (Some(id), None, None) if !id.is_empty() => Selector::Instance(id),
        (None, Some(app), Some(pid))
            if matches!(app, "maya" | "blender" | "3dsmax" | "unreal" | "houdini") && pid != 0 =>
        {
            Selector::Host { app, pid }
        }
        _ => {
            return Err(ServerError::InvalidRequest(
                "Provide an instance_id or a valid DCC app and PID".into(),
            ));
        }
    };
    state.require_dcc(query.instance_id.as_deref(), Operation::Read)?;
    let live = state.dcc_mcp_adapter.live_instances().await?;
    let mut matches = live.iter().filter(|item| selector.matches(item));
    let target = matches
        .next()
        .ok_or_else(|| ServerError::NotFound("DCC host is not registered".into()))?;
    if matches.next().is_some() {
        return Err(ServerError::InvalidRequest(
            "DCC host registration is ambiguous".into(),
        ));
    }
    let instance = InstanceView::from_gateway(target).ok_or_else(|| {
        ServerError::BadGateway("DCC-MCP response has no instance identity".into())
    })?;
    state.require_dcc(Some(instance.id), Operation::Read)?;
    let mut attrs = json!({
        "gateway_session": instance.id,
        "dcc_lock": instance.id,
        "display_id": instance.label,
    });
    if let Selector::Host { pid, .. } = selector {
        attrs["pid"] = json!(pid);
    }
    if let Some(version) = instance.version {
        attrs["version"] = json!(version);
    }
    if let Some(instance_type) = instance.instance_type {
        attrs["instance_type"] = json!(instance_type);
    }
    if let Some(scene) = target["scene"].as_str().filter(|value| !value.is_empty()) {
        attrs["scene"] = json!(scene);
    }
    let file = target["documents"]
        .as_array()
        .and_then(|documents| match documents.as_slice() {
            [document] => document.as_str(),
            _ => None,
        })
        .filter(|value| !value.is_empty());
    if let Some(file) = file {
        attrs["file"] = json!(file);
    } else if target["documents"].as_array().is_none_or(Vec::is_empty) {
        if let Ok(Some(scene)) = state
            .dcc_mcp_adapter
            .capture_scene_context(&live, instance.app, instance.id)
            .await
        {
            if let Some(file) = scene.file {
                attrs["file"] = json!(file);
            } else if scene.unsaved {
                attrs["file_state"] = json!("unsaved");
            }
            if let Some(name) = scene.scene {
                attrs["scene"] = json!(name);
            }
            if let Some(version) = scene.version {
                attrs["version"] = json!(version);
            }
        }
    }
    Ok(Json(json!({
        "kind": "dcc", "app": instance.app, "captured_at": now(), "attrs": attrs,
    })))
}
