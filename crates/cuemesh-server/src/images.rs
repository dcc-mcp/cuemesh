use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};

pub(super) mod publication;

const MAX_IMAGE_BYTES: usize = 1024 * 1024;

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
            .filter(|data| data.len() <= MAX_IMAGE_BYTES.div_ceil(3) * 4)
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
        if !valid_signature || !complete || bytes.len() > MAX_IMAGE_BYTES {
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
    State(state): State<AppState>,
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
    State(state): State<AppState>,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &session).await?;
    Ok(Json(load(&state, &session, &id).await?))
}

pub(super) async fn validate_reference(
    state: &AppState,
    session: &str,
    context: Option<&Value>,
) -> Result<(), ServerError> {
    if let Some(image) = context.and_then(|value| value.pointer("/attrs/reference_image_id")) {
        let id = image.as_str().ok_or_else(|| {
            ServerError::InvalidRequest("Reference image ID must be a string".into())
        })?;
        load(state, session, id).await?;
    }
    Ok(())
}

fn reference(context: &Value) -> Option<&str> {
    context.pointer("/attrs/reference_image_id")?.as_str()
}

fn dcc_target(context: &Value) -> Option<&Value> {
    context.pointer("/attrs/gateway_session")
}

pub(super) async fn for_prompt(
    state: &AppState,
    task: &TaskRecord,
    session: &str,
    user_message_id: &str,
    media: &mut publication::Turn,
) -> Result<Option<Value>, ServerError> {
    let context = task.context.as_ref().unwrap_or(&Value::Null);
    let image = match reference(context) {
        Some(id) => {
            let image = load(state, session, id).await?;
            media.bind(id, &image);
            image
        }
        None => {
            let history = state.store.list_messages(session).await?;
            let Some(id) = history
                .iter()
                .take_while(|message| message.id != user_message_id)
                .filter(|message| message.role == "user")
                .filter_map(|message| message.context.as_ref())
                .filter(|prior| dcc_target(prior) == dcc_target(context))
                .filter_map(reference)
                .last()
            else {
                return Ok(None);
            };
            match load(state, session, id).await {
                Ok(image) => image,
                // Imported history may carry references from another instance.
                Err(ServerError::NotFound(_) | ServerError::InvalidRequest(_)) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
    };
    Ok(Some(
        json!({"type":"image","mimeType":image["mime_type"],"data":image["data"]}),
    ))
}
