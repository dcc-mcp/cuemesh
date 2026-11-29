use super::*;
use axum::extract::DefaultBodyLimit;
use axum::routing::delete;
use base64::{engine::general_purpose::STANDARD, Engine};
use cuemesh_persist::work::{ArtifactDecision, Grant, NewItem, Role, Trigger, Upload, Workspace};
use cuemesh_persist::Bot;
use sha2::Digest;
use subtle::ConstantTimeEq;

const MAX_ARTIFACT: usize = 16 * 1024 * 1024;
const WORKSPACE: &str = "/api/v1/workspaces/{workspace}";
const ITEM: &str = "/api/v1/workspaces/{workspace}/work-items/{item}";

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/workspaces", get(workspaces))
        .route("/api/v1/work/me", get(me))
        .route("/api/v1/work/pair", post(pair))
        .route("/api/v1/work/ingress/{trigger}", post(ingress))
        .route(WORKSPACE, put(save_workspace))
        .route(&format!("{WORKSPACE}/grants"), get(grants).post(invite))
        .route(&format!("{WORKSPACE}/grants/{{id}}"), delete(revoke))
        .route(
            &format!("{WORKSPACE}/triggers"),
            get(triggers).post(create_trigger),
        )
        .route(
            &format!("{WORKSPACE}/triggers/{{id}}"),
            delete(disable_trigger),
        )
        .route(
            &format!("{WORKSPACE}/triggers/{{id}}/deliveries"),
            get(deliveries),
        )
        .route(
            &format!("{WORKSPACE}/work-items"),
            get(items).post(create_item),
        )
        .route(ITEM, get(item).patch(change_item))
        .route(&format!("{ITEM}/events"), get(timeline))
        .route(&format!("{ITEM}/session"), get(session))
        .route(&format!("{ITEM}/runs"), get(runs).post(start_run))
        .route(
            &format!("{ITEM}/artifacts"),
            get(artifacts)
                .post(upload)
                .layer(DefaultBodyLimit::max(MAX_ARTIFACT.div_ceil(3) * 4 + 4096)),
        )
        .route(
            &format!("{ITEM}/artifacts/{{artifact}}/versions"),
            post(append_version).layer(DefaultBodyLimit::max(MAX_ARTIFACT.div_ceil(3) * 4 + 4096)),
        )
        .route(
            &format!("{ITEM}/artifacts/{{artifact}}/versions/{{version}}"),
            get(download),
        )
        .route(
            &format!("{ITEM}/artifacts/{{artifact}}/versions/{{version}}/review"),
            put(review),
        )
}

struct Identity(Option<Grant>);

#[derive(PartialEq)]
enum Access {
    Read,
    Operate,
    Review,
    Owner,
}

impl Identity {
    fn id(&self) -> &str {
        self.0.as_ref().map_or("owner", |grant| &grant.id)
    }

    fn check(&self, workspace: &str, access: Access) -> Result<(), ServerError> {
        let Some(grant) = &self.0 else {
            return Ok(());
        };
        if grant.workspace_id == workspace
            && match access {
                Access::Read => true,
                Access::Operate => grant.role == Role::Operator,
                Access::Review => grant.role == Role::Reviewer,
                Access::Owner => false,
            }
        {
            Ok(())
        } else {
            Err(ServerError::Forbidden)
        }
    }
}

fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn header_text<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    headers.get(key).and_then(|v| v.to_str().ok())
}

async fn identity(state: &AppState, headers: &HeaderMap) -> Result<Identity, ServerError> {
    let bearer =
        header_text(headers, "authorization").and_then(|value| value.strip_prefix("Bearer "));
    if let Some(token) = bearer.filter(|token| token.starts_with("cm_device_")) {
        return state
            .store
            .credential(&hash(token.as_bytes()))
            .await?
            .map(|grant| Identity(Some(grant)))
            .ok_or(ServerError::Unauthorized);
    }
    if let Some(expected) = &state.token {
        let supplied = bearer
            .or_else(|| header_text(headers, "x-cuemesh-token"))
            .ok_or(ServerError::Unauthorized)?;
        if !bool::from(expected.as_bytes().ct_eq(supplied.as_bytes())) {
            return Err(ServerError::Unauthorized);
        }
    } else if state.mode != "local"
        || bearer.is_some()
        || headers.contains_key("authorization")
        || headers.contains_key("x-cuemesh-token")
    {
        return Err(ServerError::Unauthorized);
    }
    Ok(Identity(None))
}

async fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    workspace: &str,
    access: Access,
) -> Result<Identity, ServerError> {
    let identity = identity(state, headers).await?;
    identity.check(workspace, access)?;
    Ok(identity)
}

fn invalid(message: &str) -> ServerError {
    ServerError::InvalidRequest(message.into())
}

fn id(prefix: &str) -> String {
    format!("{prefix}_{}", Uuid::new_v4().simple())
}

fn random_secret(prefix: &str) -> String {
    format!(
        "{prefix}{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

fn segment(value: &str) -> Result<(), ServerError> {
    if value.is_empty()
        || value.len() > 96
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(invalid(
            "Expected an identifier with up to 96 letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}

fn text(value: &str, max: usize, required: bool) -> Result<String, ServerError> {
    let value = value.trim();
    if (required && value.is_empty()) || value.len() > max || value.contains('\0') {
        return Err(invalid(
            "A required text field is empty or exceeds its length limit",
        ));
    }
    Ok(value.into())
}

async fn me(State(state): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ServerError> {
    let actor = identity(&state, &headers).await?;
    let result = match actor.0 {
        Some(grant) => {
            json!({"actor_id":grant.id,"workspace_id":grant.workspace_id,"role":grant.role,"label":grant.label})
        }
        None => json!({"actor_id":"owner","role":"owner"}),
    };
    Ok(Json(result))
}

async fn workspaces(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    let identity = identity(&state, &headers).await?;
    let entries = state
        .store
        .workspaces()
        .await?
        .into_iter()
        .filter(|entry| identity.check(&entry.id, Access::Read).is_ok())
        .collect::<Vec<_>>();
    Ok(Json(json!({"items":entries})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Name {
    name: String,
}

async fn save_workspace(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Name>,
) -> Result<Json<Workspace>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    segment(&workspace)?;
    let workspace = Workspace {
        id: workspace,
        name: text(&body.name, 120, true)?,
    };
    state.store.save_workspace(&workspace).await?;
    Ok(Json(workspace))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Invite {
    label: String,
    role: Role,
    kind: GrantKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum GrantKind {
    Device,
    Plugin,
}

async fn invite(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Invite>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    if matches!(
        (&body.kind, &body.role),
        (GrantKind::Plugin, Role::Reviewer)
    ) {
        return Err(invalid(
            "A review grant must belong to a person using a device",
        ));
    }
    let grant = Grant {
        id: id("actor"),
        workspace_id: workspace,
        label: text(&body.label, 96, true)?,
        role: body.role,
        kind: match body.kind {
            GrantKind::Device => "device",
            GrantKind::Plugin => "plugin",
        }
        .into(),
        paired: false,
        revoked: false,
    };
    let code = random_secret("cm_pair_");
    let expires = Utc::now().timestamp() + 600;
    state
        .store
        .invite(&grant, &hash(code.as_bytes()), expires)
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"grant":grant,"code":code,"expires_at_unix":expires})),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    code: String,
}

async fn pair(
    State(state): State<AppState>,
    Json(body): Json<Pair>,
) -> Result<Json<Value>, ServerError> {
    if !body.code.starts_with("cm_pair_") || body.code.len() != 72 {
        return Err(ServerError::Unauthorized);
    }
    let secret = random_secret("cm_device_");
    let grant = state
        .store
        .pair(
            &hash(body.code.as_bytes()),
            &hash(secret.as_bytes()),
            Utc::now().timestamp(),
        )
        .await?
        .ok_or(ServerError::Unauthorized)?;
    Ok(Json(json!({"grant":grant,"token":secret})))
}

async fn grants(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    Ok(Json(json!({"items":state.store.grants(&workspace).await?})))
}

async fn revoke(
    State(state): State<AppState>,
    Path((workspace, grant)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    state.store.revoke(&workspace, &grant).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Default, Deserialize)]
struct Page {
    #[serde(default)]
    after: String,
}

async fn items(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Query(page): Query<Page>,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    let mut items = state.store.items(&workspace, &page.after).await?;
    let next = if items.len() > 100 {
        items.pop();
        items.last().map(|item| item.id.clone())
    } else {
        None
    };
    Ok(Json(json!({"items":items,"next_cursor":next})))
}

async fn item(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    Ok(Json(json!(state.store.item(&workspace, &item).await?)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateItem {
    title: String,
    #[serde(default)]
    description: String,
    session_id: Option<String>,
}

async fn create_item(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Json(body): Json<CreateItem>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Operate).await?;
    if body.session_id.is_some() {
        actor.check(&workspace, Access::Owner)?;
    }
    let item = NewItem {
        id: id("work"),
        workspace_id: workspace,
        title: text(&body.title, 180, true)?,
        description: text(&body.description, 16384, false)?,
        session: None,
        session_id: body.session_id,
        external: None,
    };
    Ok((
        StatusCode::CREATED,
        Json(json!(state.store.create_item(item, actor.id()).await?)),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditItem {
    revision: i64,
    status: Option<String>,
    assignee: Option<String>,
}

async fn change_item(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<EditItem>,
) -> Result<Json<Value>, ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Operate).await?;
    if body.status.is_none() && body.assignee.is_none() {
        return Err(invalid("Provide a status or assignee"));
    }
    let assignee = body
        .assignee
        .map(|value| text(&value, 120, false))
        .transpose()?;
    let assignee = assignee
        .as_deref()
        .map(|value| (!value.is_empty()).then_some(value));
    Ok(Json(json!(
        state
            .store
            .change_item(
                &workspace,
                &item,
                body.revision,
                body.status.as_deref(),
                assignee,
                actor.id()
            )
            .await?
    )))
}

#[derive(Deserialize)]
struct Cursor {
    #[serde(default)]
    after: i64,
}

async fn timeline(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
    Query(cursor): Query<Cursor>,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    let events = state
        .store
        .timeline(&workspace, &item, cursor.after)
        .await?;
    let next = events
        .last()
        .and_then(|event| event["seq"].as_i64())
        .unwrap_or(cursor.after);
    Ok(Json(json!({"events":events,"next_after":next})))
}

async fn session(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    let record = state.store.item(&workspace, &item).await?;
    let Some(session) = record.session_id else {
        return Ok(Json(json!({"session_id":null,"messages":[]})));
    };
    Ok(Json(
        json!({"session_id":session,"messages":state.store.list_messages(&session).await?}),
    ))
}

async fn runs(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    let mut items = Vec::new();
    for id in state.store.runs_for_item(&workspace, &item).await? {
        let task = state
            .store
            .get_task(&id)
            .await?
            .ok_or(ServerError::NotFound(id))?;
        items.push(workflows::view(&state, &task).await?);
    }
    Ok(Json(json!({"items":items})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunItem {
    bot_id: String,
}

fn prepare(state: &AppState, bot: &Bot, source: &str) -> Result<TaskRecord, ServerError> {
    let workflow = workflows::find(state, &bot.config.workflow_id)?;
    let request = bots::workflow_request(&bot.config);
    workflows::validate_input(&request)?;
    let mut task = workflows::make_task(id("team"), workflow, &request, Some(bot), None);
    task.source = source.into();
    Ok(task)
}

async fn start_run(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<RunItem>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Owner).await?;
    let key = format!(
        "manual:{}",
        request_key(&headers)?.ok_or_else(|| invalid("Idempotency-Key is required"))?
    );
    let bot = state.store.bot(&body.bot_id).await?;
    let task = prepare(&state, &bot, "work-item")?;
    let run_id = state
        .store
        .enqueue_item_run(&workspace, &item, &key, &bot, &task, actor.id())
        .await?;
    state.scheduler_notify.notify_one();
    Ok((StatusCode::ACCEPTED, Json(json!({"run_id":run_id}))))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTrigger {
    source: String,
    event_type: String,
    bot_id: Option<String>,
    secret_env: String,
}

fn event_secret(name: &str) -> Result<String, ServerError> {
    if !name.starts_with("CUEMESH_WEBHOOK_")
        || name.len() > 128
        || !name
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
    {
        return Err(invalid("Use a CUEMESH_WEBHOOK_ environment variable name"));
    }
    std::env::var(name)
        .ok()
        .filter(|value| value.len() >= 32)
        .ok_or_else(|| invalid("Trigger secret must be configured with at least 32 bytes"))
}

async fn create_trigger(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Json(body): Json<CreateTrigger>,
) -> Result<(StatusCode, Json<Trigger>), ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    event_secret(&body.secret_env)?;
    segment(&body.source)?;
    if let Some(bot) = &body.bot_id {
        state.store.bot(bot).await?;
    }
    let trigger = Trigger {
        id: id("trigger"),
        workspace_id: workspace,
        source: body.source,
        event_type: text(&body.event_type, 96, true)?,
        bot_id: body.bot_id,
        secret_env: body.secret_env,
        enabled: true,
    };
    state.store.create_trigger(&trigger).await?;
    Ok((StatusCode::CREATED, Json(trigger)))
}

async fn triggers(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    Ok(Json(
        json!({"items":state.store.triggers(&workspace).await?}),
    ))
}

async fn disable_trigger(
    State(state): State<AppState>,
    Path((workspace, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    state.store.disable_trigger(&workspace, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn deliveries(
    State(state): State<AppState>,
    Path((workspace, id)): Path<(String, String)>,
    headers: HeaderMap,
    Query(page): Query<Page>,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    let mut items = state.store.deliveries(&workspace, &id, &page.after).await?;
    let next = if items.len() > 100 {
        items.pop();
        items.last().map(|item| item.event_id.clone())
    } else {
        None
    };
    Ok(Json(json!({"items":items,"next_cursor":next})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inbound {
    event_id: String,
    event_type: String,
    external_id: String,
    title: String,
    #[serde(default)]
    description: String,
}

fn verify(trigger: &Trigger, headers: &HeaderMap, body: &[u8]) -> Result<(), ServerError> {
    let secret = event_secret(&trigger.secret_env).map_err(|_| ServerError::Unauthorized)?;
    let at = header_text(headers, "x-cuemesh-timestamp").ok_or(ServerError::Unauthorized)?;
    let unix = at.parse::<i64>().map_err(|_| ServerError::Unauthorized)?;
    if Utc::now().timestamp().abs_diff(unix) > 300 {
        return Err(ServerError::Unauthorized);
    }
    let signature = header_text(headers, "x-cuemesh-signature")
        .and_then(|v| v.strip_prefix("sha256="))
        .filter(|sig| sig.len() == 64)
        .and_then(|sig| hex::decode(sig).ok())
        .ok_or(ServerError::Unauthorized)?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|_| ServerError::Unauthorized)?;
    mac.update(at.as_bytes());
    mac.update(b".");
    mac.update(body);
    mac.verify_slice(&signature)
        .map_err(|_| ServerError::Unauthorized)
}

async fn ingress(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if body.len() > 32768 {
        return Err(invalid("Event body exceeds 32 KiB"));
    }
    let trigger = state.store.trigger(&id).await?;
    if !trigger.enabled {
        return Err(ServerError::NotFound(id));
    }
    verify(&trigger, &headers, &body)?;
    let event: Inbound =
        serde_json::from_slice(&body).map_err(|_| invalid("Invalid event body"))?;
    if event.event_type != trigger.event_type {
        return Ok((StatusCode::OK, Json(json!({"matched":false}))));
    }
    let event_id = text(&event.event_id, 180, true)?;
    let digest = hash(&body);
    if let Some(previous) = state
        .store
        .delivery(&trigger.id, &event_id, &digest)
        .await?
    {
        return Ok((StatusCode::ACCEPTED, Json(json!(previous))));
    }
    let bot = match &trigger.bot_id {
        Some(id) => Some(state.store.bot(id).await?),
        None => None,
    };
    let dispatch = bot
        .as_ref()
        .filter(|bot| bot.config.enabled)
        .map(|bot| prepare(&state, bot, "bot-event").map(|task| (bot, task)))
        .transpose()?;
    let item = NewItem {
        id: super::work::id("work"),
        workspace_id: trigger.workspace_id.clone(),
        title: text(&event.title, 180, true)?,
        description: text(&event.description, 16384, false)?,
        session: bot.as_ref().map(|bot| new_session(&bot.config.agent_id)),
        session_id: None,
        external: Some((trigger.source.clone(), text(&event.external_id, 240, true)?)),
    };
    let delivery = state
        .store
        .receive(
            &trigger,
            &event_id,
            &digest,
            item,
            dispatch.as_ref().map(|(bot, task)| (*bot, task)),
        )
        .await?;
    state.scheduler_notify.notify_one();
    Ok((StatusCode::ACCEPTED, Json(json!(delivery))))
}

async fn artifacts(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    Ok(Json(
        json!({"items":state.store.artifact_versions(&workspace,&item).await?}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    name: String,
    data: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    expected_version: i64,
    data: String,
}

fn artifact_bytes(data: &str) -> Result<Vec<u8>, ServerError> {
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| invalid("Expected base64 artifact data"))?;
    if bytes.is_empty() || bytes.len() > MAX_ARTIFACT {
        return Err(invalid("Artifact must have 1 byte to 16 MiB"));
    }
    Ok(bytes)
}

async fn upload(
    State(state): State<AppState>,
    Path((workspace, item)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<Artifact>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Operate).await?;
    let name = text(&body.name, 240, true)?;
    if name == "."
        || name == ".."
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        return Err(invalid("Artifact name must be a file basename"));
    }
    let bytes = artifact_bytes(&body.data)?;
    let upload = Upload {
        artifact_id: id("artifact"),
        name: Some(name),
        expected_version: 0,
        sha256: hash(&bytes),
        bytes,
    };
    Ok((
        StatusCode::CREATED,
        Json(json!(
            state
                .store
                .upload_artifact(&workspace, &item, upload, actor.id())
                .await?
        )),
    ))
}

async fn append_version(
    State(state): State<AppState>,
    Path((workspace, item, artifact)): Path<(String, String, String)>,
    headers: HeaderMap,
    Json(body): Json<Version>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Operate).await?;
    let bytes = artifact_bytes(&body.data)?;
    let upload = Upload {
        artifact_id: artifact,
        name: None,
        expected_version: body.expected_version,
        sha256: hash(&bytes),
        bytes,
    };
    Ok((
        StatusCode::CREATED,
        Json(json!(
            state
                .store
                .upload_artifact(&workspace, &item, upload, actor.id())
                .await?
        )),
    ))
}

async fn download(
    State(state): State<AppState>,
    Path((workspace, item, artifact, version)): Path<(String, String, String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Read).await?;
    let (metadata, bytes) = state
        .store
        .download_artifact(&workspace, &item, &artifact, version)
        .await?;
    Ok(Json(
        json!({"artifact":metadata,"data":STANDARD.encode(bytes)}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decide {
    decision: String,
    #[serde(default)]
    note: String,
}

async fn review(
    State(state): State<AppState>,
    Path((workspace, item, artifact, version)): Path<(String, String, String, i64)>,
    headers: HeaderMap,
    Json(body): Json<Decide>,
) -> Result<Json<Value>, ServerError> {
    let actor = authorize(&state, &headers, &workspace, Access::Review).await?;
    if !matches!(body.decision.as_str(), "approved" | "changes_requested") {
        return Err(invalid("Unknown review decision"));
    }
    let note = text(&body.note, 4096, false)?;
    Ok(Json(json!(
        state
            .store
            .review_artifact(
                &workspace,
                &item,
                &artifact,
                version,
                ArtifactDecision {
                    actor: actor.id(),
                    decision: &body.decision,
                    note: &note,
                }
            )
            .await?
    )))
}
