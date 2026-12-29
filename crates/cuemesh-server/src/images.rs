use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};

pub(super) mod publication;

/// Maximum number of ordered session images in a single model turn.
pub const DCC_MAX_REFERENCE_IMAGES: usize = 12;
/// Per-image limit on decoded bytes, before Base64 transport.
pub const DCC_MAX_REFERENCE_IMAGE_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Upload {
    name: String,
    mime_type: String,
    data: String,
}

pub(super) struct Content<'a> {
    pub mime_type: &'a str,
    pub data: &'a str,
}

impl<'a> Content<'a> {
    pub(super) fn parse(
        mime_type: Option<&'a str>,
        data: Option<&'a str>,
    ) -> Result<Self, ServerError> {
        Self::check(mime_type, data, false)
    }

    fn check(
        mime_type: Option<&'a str>,
        data: Option<&'a str>,
        publication: bool,
    ) -> Result<Self, ServerError> {
        let invalid =
            || ServerError::InvalidRequest("Expected a PNG, JPEG or WebP image up to 1 MiB".into());
        let mime_type = mime_type.ok_or_else(invalid)?;
        let data = data
            .filter(|data| data.len() <= DCC_MAX_REFERENCE_IMAGE_BYTES.div_ceil(3) * 4)
            .ok_or_else(invalid)?;
        let bytes = STANDARD.decode(data).map_err(|_| invalid())?;
        let valid_signature = match mime_type {
            "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
            "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
            "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
            _ => false,
        };
        // The legacy prompt transport accepts signatures. Publishing a
        // preview also requires a complete container, without decoding pixels.
        let complete = !publication
            || match mime_type {
                "image/png" => {
                    bytes.len() >= 45
                        && bytes.get(12..16) == Some(b"IHDR")
                        && bytes.ends_with(b"\0\0\0\0IEND\xaeB\x60\x82")
                }
                "image/jpeg" => bytes.len() >= 5 && bytes.ends_with(b"\xff\xd9"),
                "image/webp" => {
                    bytes.len() >= 20
                        && matches!(bytes.get(12..16), Some(b"VP8X" | b"VP8L" | b"VP8 "))
                        && bytes[4..8] == ((bytes.len() - 8) as u32).to_le_bytes()
                }
                _ => false,
            };
        if !valid_signature || !complete || bytes.len() > DCC_MAX_REFERENCE_IMAGE_BYTES {
            return Err(invalid());
        }
        Ok(Self { mime_type, data })
    }
}

fn key(session: &str, id: &str) -> String {
    format!("session-image:{session}:{id}")
}

async fn load(state: &AppState, session: &str, id: &str) -> Result<Value, ServerError> {
    Uuid::parse_str(id)
        .map_err(|_| ServerError::InvalidRequest("Invalid reference image ID".into()))?;
    let (revision, image) = state.store.settings(&key(session, id)).await?;
    if revision == 0 {
        return Err(ServerError::NotFound(
            "Reference image in this session".into(),
        ));
    }
    Ok(image)
}

pub(super) async fn upload(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(session): Path<String>,
    Json(input): Json<Upload>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    ensure_session(&state, &session).await?;
    identifier(&input.name, "reference image name")?;
    Content::parse(Some(&input.mime_type), Some(&input.data))?;
    let id = Uuid::new_v4().simple().to_string();
    state
        .store
        .merge_settings(
            &key(&session, &id),
            0,
            json!({
                "id":id, "name":input.name, "mime_type":input.mime_type, "data":input.data
            }),
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"id":id, "name":input.name, "mime_type":input.mime_type})),
    ))
}

pub(super) async fn get(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &session).await?;
    Ok(Json(load(&state, &session, &id).await?))
}

pub(super) fn has_reference(context: &Value) -> bool {
    context.pointer("/attrs/reference_image_id").is_some()
        || context.pointer("/attrs/reference_image_ids").is_some()
}

fn native_images(entry: &cuemesh_manifest::Entrypoint) -> bool {
    is_claude_cli(entry) || codex_app_server::matches(entry) || pi_rpc::matches(entry)
}

// Static discovery is per agent. An ACP session's handshake must not
// advertise the capability of one upstream to another session or account.
pub(super) fn image_input(entry: &cuemesh_manifest::Entrypoint, available: bool) -> &'static str {
    if !available || openmausbot::matches(entry) {
        "unsupported"
    } else if native_images(entry) && entry.command.as_ref().is_some_and(|c| !c.is_empty()) {
        "supported"
    } else {
        "unknown"
    }
}

pub(super) fn capabilities(supported: bool) -> Value {
    json!({
        "reference_images": supported,
        "max_reference_images": if supported { DCC_MAX_REFERENCE_IMAGES } else { 0 },
        "max_reference_image_bytes": if supported { DCC_MAX_REFERENCE_IMAGE_BYTES } else { 0 },
    })
}

pub(super) fn require_image_adapter(
    agent: &cuemesh_manifest::AgentManifest,
) -> Result<(), ServerError> {
    if model_api::is_model_api_agent(agent)
        || agent
            .entrypoints
            .get("acp")
            .is_none_or(openmausbot::matches)
    {
        return Err(ServerError::InvalidRequest(
            "The selected runtime does not support reference images".into(),
        ));
    }
    Ok(())
}

pub(super) fn check_prompt_support(
    state: &AppState,
    agent: &str,
    entry: &cuemesh_manifest::Entrypoint,
    session: &str,
    upstream: Option<&str>,
    count: usize,
) -> Result<(), ServerError> {
    if native_images(entry) {
        return Ok(());
    }
    let caps = state.acp_agent_capabilities.read().map_err(|_| {
        ServerError::InvalidRequest("Cannot verify runtime image capabilities".into())
    })?;
    let advertised = upstream
        .and_then(|id| caps.get(&acp_session_key(agent, id, Some(session))))
        .and_then(|caps| caps.pointer("/promptCapabilities/image"));
    // Keep the legacy single-image transport for old adapters that did not
    // report capabilities. A positive handshake is required for a batch.
    if advertised == Some(&Value::Bool(true)) || (count == 1 && advertised.is_none()) {
        return Ok(());
    }
    Err(ServerError::InvalidRequest(
        "This ACP session has not advertised support for reference images".into(),
    ))
}

/// The two wire forms are mutually exclusive even when either value is null.
/// Never interpret Desktop's display-only attachment IDs as model input.
pub(super) fn reference_ids(context: &Value) -> Result<Vec<&str>, ServerError> {
    let single = context.pointer("/attrs/reference_image_id");
    let multiple = context.pointer("/attrs/reference_image_ids");
    let invalid = || ServerError::InvalidRequest("Invalid reference image ID".into());
    let items = match (single, multiple) {
        (None, None) => return Ok(Vec::new()),
        (Some(_), Some(_)) => {
            return Err(ServerError::InvalidRequest(
                "Use reference_image_id or reference_image_ids, never both".into(),
            ))
        }
        (Some(id), None) => std::slice::from_ref(id),
        (None, Some(Value::Array(ids))) if (1..=DCC_MAX_REFERENCE_IMAGES).contains(&ids.len()) => {
            ids.as_slice()
        }
        (None, Some(_)) => {
            return Err(ServerError::InvalidRequest(format!(
                "reference_image_ids must be an array of 1 to {DCC_MAX_REFERENCE_IMAGES} image IDs"
            )))
        }
    };
    let mut seen = std::collections::HashSet::new();
    items
        .iter()
        .map(|item| {
            let id = item.as_str().ok_or_else(invalid)?;
            let uuid = Uuid::parse_str(id).map_err(|_| invalid())?;
            if uuid.is_nil() {
                return Err(invalid());
            }
            if !seen.insert(uuid) {
                return Err(ServerError::InvalidRequest(
                    "Duplicate reference image ID".into(),
                ));
            }
            Ok(id)
        })
        .collect()
}

async fn load_many(
    state: &AppState,
    session: &str,
    ids: &[&str],
) -> Result<Vec<Value>, ServerError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let keys: Vec<_> = ids.iter().map(|id| key(session, id)).collect();
    let images = state.store.settings_many(&keys).await?;
    // Validate the whole ordered batch before exposing any block or receipt.
    if images.len() != ids.len()
        || images
            .iter()
            .zip(ids)
            .any(|(image, id)| image["id"].as_str() != Some(*id))
    {
        return Err(ServerError::NotFound(
            "Reference image in this session".into(),
        ));
    }
    for image in &images {
        Content::parse(image["mime_type"].as_str(), image["data"].as_str())?;
    }
    Ok(images)
}

pub(super) async fn validate_reference(
    state: &AppState,
    session: &str,
    context: Option<&Value>,
) -> Result<(), ServerError> {
    let ids = reference_ids(context.unwrap_or(&Value::Null))?;
    load_many(state, session, &ids).await?;
    Ok(())
}

fn same_target(prior: &Value, current: &Value) -> bool {
    // Never let two unbound DCC windows inherit from each other.
    if current["kind"] == "dcc"
        && (current
            .pointer("/attrs/gateway_session")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
            || current["app"].as_str().is_none())
    {
        return false;
    }
    same_source(prior, current)
}

fn same_source(prior: &Value, current: &Value) -> bool {
    [
        "/kind",
        "/app",
        "/host",
        "/attrs/gateway_session",
        "/attrs/pid",
    ]
    .iter()
    .all(|field| prior.pointer(field) == current.pointer(field))
}

pub(super) async fn for_prompt(
    state: &AppState,
    task: &TaskRecord,
    session: &str,
    user_message_id: &str,
    media: &mut publication::Turn,
) -> Result<Vec<Value>, ServerError> {
    *media = publication::Turn::default();
    if task.session_id.as_deref() != Some(session) {
        return Err(ServerError::InvalidRequest(
            "Reference image session does not match the prompt".into(),
        ));
    }
    let context = task.context.as_ref().unwrap_or(&Value::Null);
    let ids = reference_ids(context)?;
    let images = if ids.is_empty() {
        if task.source == cuemesh_persist::coding_thread::SOURCE {
            return Ok(Vec::new());
        }
        let history = task_checkpoints::history(state, task, session, user_message_id).await?;
        let Some(prior) = history
            .iter()
            .rev()
            .filter(|row| row.session_id == session && row.role == "user")
            .filter_map(|row| row.context.as_ref())
            .find(|prior| same_target(prior, context) && has_reference(prior))
        else {
            return Ok(Vec::new());
        };
        // An imported or stale group is untrusted. Never replay a partial set,
        // fall back to an older selection, or grant publication on inheritance.
        let Ok(inherited) = reference_ids(prior) else {
            return Ok(Vec::new());
        };
        match load_many(state, session, &inherited).await {
            Ok(images) => images,
            Err(ServerError::NotFound(_) | ServerError::InvalidRequest(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        }
    } else {
        let images = load_many(state, session, &ids).await?;
        for (id, image) in ids.iter().zip(&images) {
            media.bind(id, image);
        }
        images
    };
    Ok(images
        .into_iter()
        .map(|mut image| {
            // Move the large Base64 strings rather than cloning the whole batch.
            let mut block = json!({"type":"image","mimeType":image["mime_type"]});
            block["data"] = image["data"].take();
            block
        })
        .collect())
}
