use super::*;
use axum::extract::DefaultBodyLimit;
use axum::routing::delete;
use base64::{engine::general_purpose::STANDARD, Engine};
use cuemesh_persist::work::{
    ArtifactDecision, Delivery, EventSource, Grant, NewItem, Role, Trigger, Upload, Workspace,
};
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
        .route("/api/v1/work/events/{source}", post(publish))
        .route(
            &format!("{WORKSPACE}/event-sources"),
            get(event_sources).post(create_event_source),
        )
        .route(
            &format!("{WORKSPACE}/event-sources/{{id}}"),
            delete(disable_event_source),
        )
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
    } else if !state.allows_anonymous_owner()
        || state.mode != "local"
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

fn secret_name(name: &str) -> Result<(), ServerError> {
    if !name.starts_with("CUEMESH_WEBHOOK_")
        || name.len() > 128
        || !name
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
    {
        return Err(invalid("Use a CUEMESH_WEBHOOK_ environment variable name"));
    }
    Ok(())
}

/// ADR 0006: an event source variable holds one or more whitespace-separated
/// secrets, so an operator can rotate without downtime. `whsec_<base64>` values
/// (issued by Standard Webhooks tooling) are decoded; anything else is raw bytes.
fn source_secrets(name: &str) -> Result<Vec<Vec<u8>>, ServerError> {
    secret_name(name)?;
    let raw = std::env::var(name)
        .map_err(|_| invalid("Event source secret must be configured before use"))?;
    let mut keys = Vec::new();
    for part in raw.split_whitespace() {
        let key = match part.strip_prefix("whsec_") {
            Some(encoded) => STANDARD
                .decode(encoded)
                .ok()
                .filter(|key| key.len() >= 24)
                .ok_or_else(|| invalid("A whsec_ secret must hold at least 24 base64 bytes"))?,
            None if part.len() >= 32 => part.as_bytes().to_vec(),
            None => return Err(invalid("Event source secrets must be at least 32 bytes")),
        };
        keys.push(key);
    }
    if keys.is_empty() || keys.len() > 4 {
        return Err(invalid("Configure one to four event source secrets"));
    }
    Ok(keys)
}

/// Standard Webhooks verification: HMAC-SHA256 over `id.timestamp.body`, base64,
/// any `v1,` entry of the space-separated header matching any configured secret.
fn standard_signature_valid(
    secrets: &[Vec<u8>],
    id: &str,
    timestamp: &str,
    now: i64,
    body: &[u8],
    header: &str,
) -> bool {
    let Ok(at) = timestamp.parse::<i64>() else {
        return false;
    };
    if now.abs_diff(at) > 300 {
        return false;
    }
    let candidates: Vec<Vec<u8>> = header
        .split_whitespace()
        .take(8)
        .filter_map(|entry| entry.strip_prefix("v1,"))
        .filter_map(|encoded| STANDARD.decode(encoded).ok())
        .collect();
    secrets.iter().any(|secret| {
        candidates.iter().any(|signature| {
            let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret) else {
                return false;
            };
            mac.update(id.as_bytes());
            mac.update(b".");
            mac.update(timestamp.as_bytes());
            mac.update(b".");
            mac.update(body);
            mac.verify_slice(signature).is_ok()
        })
    })
}

fn event_secret(name: &str) -> Result<String, ServerError> {
    secret_name(name)?;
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
    let fields = EventFields::new(&event.title, &event.description, &event.external_id)?;
    let delivery = deliver(&state, &trigger, &event_id, &hash(&body), &fields).await?;
    state.scheduler_notify.notify_one();
    Ok((StatusCode::ACCEPTED, Json(json!(delivery))))
}

struct EventFields {
    title: String,
    description: String,
    external_id: String,
}

impl EventFields {
    fn new(title: &str, description: &str, external_id: &str) -> Result<Self, ServerError> {
        Ok(Self {
            title: text(title, 180, true)?,
            description: text(description, 16384, false)?,
            external_id: text(external_id, 240, true)?,
        })
    }
}

/// One trigger's delivery. Deduplicated by `(trigger, event id)`, so a fan-out
/// retry only admits work for the triggers that did not receive it yet.
async fn deliver(
    state: &AppState,
    trigger: &Trigger,
    event_id: &str,
    digest: &str,
    fields: &EventFields,
) -> Result<Delivery, ServerError> {
    if let Some(previous) = state.store.delivery(&trigger.id, event_id, digest).await? {
        return Ok(previous);
    }
    let bot = match &trigger.bot_id {
        Some(id) => Some(state.store.bot(id).await?),
        None => None,
    };
    let dispatch = bot
        .as_ref()
        .filter(|bot| bot.config.enabled)
        .map(|bot| prepare(state, bot, "bot-event").map(|task| (bot, task)))
        .transpose()?;
    let item = NewItem {
        id: super::work::id("work"),
        workspace_id: trigger.workspace_id.clone(),
        title: fields.title.clone(),
        description: fields.description.clone(),
        session: bot.as_ref().map(|bot| new_session(&bot.config.agent_id)),
        session_id: None,
        external: Some((trigger.source.clone(), fields.external_id.clone())),
    };
    Ok(state
        .store
        .receive(
            trigger,
            event_id,
            digest,
            item,
            dispatch.as_ref().map(|(bot, task)| (*bot, task)),
        )
        .await?)
}

/// Upper bound on triggers one event may reach. Exceeding it is refused before
/// anything is delivered, instead of silently skipping the tail.
const MAX_FANOUT: usize = 64;

/// Whether retrying the same event could change this trigger's outcome. A
/// missing bot or an invalid workflow fails identically on every retry, so it
/// must not tell the producer to retry.
fn delivery_failure_is_transient(error: &ServerError) -> bool {
    match error {
        ServerError::Persist(PersistError::Conflict(_))
        | ServerError::Persist(PersistError::NotFound(_))
        | ServerError::Persist(PersistError::InvalidInput(_))
        | ServerError::NotFound(_)
        | ServerError::Directory(_)
        | ServerError::InvalidRequest(_)
        | ServerError::Forbidden
        | ServerError::Unauthorized => false,
        _ => true,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Published {
    event_type: String,
    external_id: String,
    title: String,
    #[serde(default)]
    description: String,
}

/// ADR 0006: verify once with Standard Webhooks headers, then deliver to every
/// enabled trigger in the workspace whose event type matches. Each trigger is
/// independent: one failing delivery is reported without blocking the others.
async fn publish(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if body.len() > 32768 {
        return Err(invalid("Event body exceeds 32 KiB"));
    }
    let source = state.store.event_source(&id).await?;
    if !source.enabled {
        return Err(ServerError::NotFound(id));
    }
    let secrets = source_secrets(&source.secret_env).map_err(|_| ServerError::Unauthorized)?;
    let event_id = header_text(&headers, "webhook-id").ok_or(ServerError::Unauthorized)?;
    let timestamp = header_text(&headers, "webhook-timestamp").ok_or(ServerError::Unauthorized)?;
    let signature = header_text(&headers, "webhook-signature").ok_or(ServerError::Unauthorized)?;
    if !standard_signature_valid(
        &secrets,
        event_id,
        timestamp,
        Utc::now().timestamp(),
        &body,
        signature,
    ) {
        return Err(ServerError::Unauthorized);
    }
    let event_id = text(event_id, 180, true)?;
    let event: Published =
        serde_json::from_slice(&body).map_err(|_| invalid("Invalid event body"))?;
    let event_type = text(&event.event_type, 96, true)?;
    let fields = EventFields::new(&event.title, &event.description, &event.external_id)?;
    let digest = hash(&body);
    let triggers = state
        .store
        .matching_triggers(&source.workspace_id, &event_type)
        .await?;
    if triggers.len() > MAX_FANOUT {
        return Err(invalid(
            "More than 64 enabled triggers match this event type; narrow the event types",
        ));
    }
    let (mut conflict, mut retryable, mut failed) = (false, false, false);
    let mut results = Vec::with_capacity(triggers.len());
    for trigger in &triggers {
        match deliver(&state, trigger, &event_id, &digest, &fields).await {
            Ok(delivery) => results.push(json!({"trigger_id": trigger.id, "delivery": delivery})),
            Err(error) => {
                if matches!(error, ServerError::Persist(PersistError::Conflict(_))) {
                    conflict = true;
                } else if delivery_failure_is_transient(&error) {
                    retryable = true;
                } else {
                    failed = true;
                }
                results.push(json!({
                    "trigger_id": trigger.id,
                    "error": redact_secrets(&error.to_string())
                }));
            }
        }
    }
    if !triggers.is_empty() {
        state.scheduler_notify.notify_one();
    }
    // A retry is safe: delivered triggers deduplicate, so only failures re-run.
    let status = if retryable {
        StatusCode::SERVICE_UNAVAILABLE
    } else if conflict {
        StatusCode::CONFLICT
    } else if triggers.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((
        status,
        Json(json!({
            "event_id": event_id,
            "event_type": event_type,
            "matched": triggers.len(),
            // Permanent per-trigger failures are reported but do not ask for a
            // retry: the owner must fix that trigger, not the producer resend.
            "failed": failed,
            "deliveries": results,
        })),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateEventSource {
    secret_env: String,
}

fn event_source_view(source: &EventSource) -> Value {
    json!({
        "id": source.id,
        "workspace_id": source.workspace_id,
        "enabled": source.enabled,
        "publish_url": format!("/api/v1/work/events/{}", source.id),
    })
}

async fn create_event_source(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
    Json(body): Json<CreateEventSource>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    // Fail at creation, not at the first event, when the secret is missing.
    source_secrets(&body.secret_env)?;
    let source = EventSource {
        id: id("source"),
        workspace_id: workspace,
        secret_env: body.secret_env,
        enabled: true,
    };
    state.store.create_event_source(&source).await?;
    Ok((StatusCode::CREATED, Json(event_source_view(&source))))
}

async fn event_sources(
    State(state): State<AppState>,
    Path(workspace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    let items: Vec<Value> = state
        .store
        .event_sources(&workspace)
        .await?
        .iter()
        .map(event_source_view)
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn disable_event_source(
    State(state): State<AppState>,
    Path((workspace, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ServerError> {
    authorize(&state, &headers, &workspace, Access::Owner).await?;
    state.store.disable_event_source(&workspace, &id).await?;
    Ok(StatusCode::NO_CONTENT)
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

#[cfg(test)]
mod event_source_tests {
    use super::*;

    fn sign(secret: &[u8], id: &str, timestamp: &str, body: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).unwrap();
        mac.update(format!("{id}.{timestamp}.").as_bytes());
        mac.update(body);
        format!("v1,{}", STANDARD.encode(mac.finalize().into_bytes()))
    }

    #[test]
    fn only_transient_delivery_failures_ask_the_producer_to_retry() {
        assert!(delivery_failure_is_transient(&ServerError::Timeout(
            "db".into()
        )));
        assert!(delivery_failure_is_transient(&ServerError::Unavailable(
            "db".into()
        )));
        assert!(delivery_failure_is_transient(&ServerError::BadGateway(
            "up".into()
        )));
        // Retrying cannot fix these; a 503 would loop the producer forever.
        assert!(!delivery_failure_is_transient(&ServerError::NotFound(
            "bot".into()
        )));
        assert!(!delivery_failure_is_transient(
            &ServerError::InvalidRequest("workflow".into())
        ));
        assert!(!delivery_failure_is_transient(&ServerError::Persist(
            PersistError::NotFound("trigger".into())
        )));
        assert!(!delivery_failure_is_transient(&ServerError::Persist(
            PersistError::Conflict("event")
        )));
    }

    #[test]
    fn matches_the_standard_webhooks_reference_vector() {
        // Published by the Standard Webhooks / Svix libraries; independent of this code.
        let secret = STANDARD.decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap();
        let id = "msg_p5jXN8AQM9LWM0D4loKWxJek";
        let timestamp = "1614265330";
        let body = br#"{"test": 2432232314}"#;
        let expected = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";
        assert!(standard_signature_valid(
            &[secret.clone()],
            id,
            timestamp,
            1614265330,
            body,
            expected
        ));
        assert_eq!(sign(&secret, id, timestamp, body), expected);
    }

    #[test]
    fn rotation_accepts_either_secret_and_any_listed_signature() {
        let old = b"old-secret-old-secret-old-secret-0".to_vec();
        let new = b"new-secret-new-secret-new-secret-1".to_vec();
        let body = br#"{"event_type":"dcc.file.exported"}"#;
        let header = format!("v1,AAAA {}", sign(&old, "evt_1", "1000", body));
        assert!(standard_signature_valid(
            &[new.clone(), old.clone()],
            "evt_1",
            "1000",
            1000,
            body,
            &header
        ));
        // Removing the old secret after rotation stops accepting its signatures.
        assert!(!standard_signature_valid(
            &[new],
            "evt_1",
            "1000",
            1000,
            body,
            &header
        ));
    }

    #[test]
    fn rejects_a_replayed_or_altered_event() {
        let secret = b"a-secret-of-at-least-thirty-two-bytes".to_vec();
        let body = br#"{"event_type":"dcc.file.exported"}"#;
        let header = sign(&secret, "evt_1", "1000", body);
        let keys = [secret];
        // Outside the five-minute window.
        assert!(!standard_signature_valid(
            &keys, "evt_1", "1000", 1301, body, &header
        ));
        // The id is bound into the signature, so it cannot be swapped.
        assert!(!standard_signature_valid(
            &keys, "evt_2", "1000", 1000, body, &header
        ));
        // A different body.
        assert!(!standard_signature_valid(
            &keys, "evt_1", "1000", 1000, b"{}", &header
        ));
        // Body-only HMAC (the earlier per-trigger mistake) is not accepted here.
        let mut mac = Hmac::<Sha256>::new_from_slice(&keys[0]).unwrap();
        mac.update(body);
        let body_only = format!("v1,{}", STANDARD.encode(mac.finalize().into_bytes()));
        assert!(!standard_signature_valid(
            &keys, "evt_1", "1000", 1000, body, &body_only
        ));
    }
}
