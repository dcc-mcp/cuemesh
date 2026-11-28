use super::*;

#[derive(Deserialize)]
pub(super) struct CreateRunRequest {
    content: String,
}

pub(super) async fn create_session_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<CreateRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let session = ensure_session(&state, &id).await?;
    let task = enqueue_prompt(
        &state,
        &session,
        &request.content,
        "web",
        request_key(&headers)?,
    )
    .await?;
    Ok((StatusCode::ACCEPTED, Json(prompt_run(&task))))
}

pub(super) fn prompt_run(task: &TaskRecord) -> Value {
    json!({
        "id": task.id, "session_id": task.session_id, "agent_id": task.agent_id,
        "kind": "prompt", "source": task.source, "status": task.status,
        "attempts": task.attempts, "max_attempts": task.max_attempts,
        "created_at": task.created_at, "updated_at": task.updated_at,
        "completed_at": task.completed_at, "error": task.last_error
    })
}

pub(super) fn request_key(headers: &HeaderMap) -> Result<Option<&str>, ServerError> {
    headers
        .get("idempotency-key")
        .map(|value| {
            let key = value
                .to_str()
                .map_err(|_| ServerError::InvalidRequest("invalid idempotency key".into()))?;
            identifier(key, "idempotency key")?;
            Ok(key)
        })
        .transpose()
}

pub(super) fn identifier(value: &str, field: &str) -> Result<(), ServerError> {
    if value.trim().is_empty() || value.len() > 200 || value.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(format!(
            "{field} must be 1 to 200 bytes without control characters"
        )));
    }
    Ok(())
}

pub(super) async fn enqueue_prompt(
    state: &AppState,
    session: &SessionRecord,
    content: &str,
    source: &str,
    key: Option<&str>,
) -> Result<TaskRecord, ServerError> {
    enqueue_turn(
        state,
        session,
        TurnRequest {
            content,
            source,
            key,
            thread_id: None,
            max_attempts: 1,
            run_after: None,
        },
    )
    .await
}

pub(super) struct TurnRequest<'a> {
    pub content: &'a str,
    pub source: &'a str,
    pub key: Option<&'a str>,
    pub thread_id: Option<String>,
    pub max_attempts: i64,
    pub run_after: Option<String>,
}

pub(super) async fn enqueue_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
) -> Result<TaskRecord, ServerError> {
    if request.content.trim().is_empty() || request.content.len() > 256 * 1024 {
        return Err(ServerError::InvalidRequest(
            "prompt must be 1 to 262144 bytes".into(),
        ));
    }
    if !(1..=10).contains(&request.max_attempts) || session.status != "open" {
        return Err(ServerError::InvalidRequest(
            "run requires an open session and 1 to 10 attempts".into(),
        ));
    }
    let agent = state.directory.agent(&session.agent_id)?;
    let entrypoint = agent
        .entrypoints
        .get("acp")
        .ok_or_else(|| ServerError::InvalidRequest("agent has no ACP entrypoint".into()))?;
    let timestamp = now();
    let scheduled = request
        .run_after
        .map(|value| utc_timestamp(&value))
        .transpose()?;
    let thread_id = request.thread_id.unwrap_or_else(|| session.id.clone());
    let fingerprint = digest(&json!([
        request.content,
        request.source,
        thread_id,
        request.max_attempts,
        scheduled
    ]));
    let task = TaskRecord {
        id: format!("run_{}", Uuid::new_v4().simple()),
        session_id: Some(session.id.clone()),
        agent_id: session.agent_id.clone(),
        kind: "prompt".into(),
        source: request.source.into(),
        thread_id: Some(thread_id),
        worker_id: None,
        execution_dir: entrypoint_cwd(entrypoint),
        prompt: redact_secrets(request.content),
        status: "queued".into(),
        attempts: 0,
        max_attempts: request.max_attempts,
        run_after: scheduled.unwrap_or_else(|| timestamp.clone()),
        lease_until: None,
        lease_owner: None,
        last_error: None,
        created_at: timestamp.clone(),
        updated_at: timestamp,
        completed_at: None,
    };
    let (task, _) = state
        .store
        .enqueue_task(&task, request.key.map(|key| (key, fingerprint.as_str())))
        .await?;
    state.scheduler_notify.notify_one();
    Ok(task)
}

fn digest(value: &Value) -> String {
    use sha2::Digest;
    hex::encode(Sha256::digest(value.to_string()))
}

fn utc_timestamp(value: &str) -> Result<String, ServerError> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc).to_rfc3339())
        .map_err(|_| ServerError::InvalidRequest("timestamp must be RFC3339".into()))
}

#[derive(Serialize, Deserialize)]
struct ImportMessage {
    role: String,
    content: String,
    created_at: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct ImportSessionRequest {
    agent_id: String,
    source: Option<String>,
    external_id: Option<String>,
    messages: Vec<ImportMessage>,
}

pub(super) async fn import_session(
    State(state): State<AppState>,
    Json(request): Json<ImportSessionRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    state.directory.agent(&request.agent_id)?;
    if request.messages.is_empty()
        || request.messages.len() > 1000
        || request
            .messages
            .iter()
            .map(|message| message.content.len())
            .sum::<usize>()
            > 1024 * 1024
    {
        return Err(ServerError::InvalidRequest(
            "import requires 1 to 1000 text messages totaling at most 1 MiB".into(),
        ));
    }
    let fingerprint = digest(&json!(&request.messages));
    let identity = match (request.source.as_deref(), request.external_id.as_deref()) {
        (Some(source), Some(id)) => {
            identifier(source, "source")?;
            identifier(id, "external_id")?;
            Some((source, id, fingerprint.as_str()))
        }
        (None, None) => None,
        _ => {
            return Err(ServerError::InvalidRequest(
                "source and external_id must be supplied together".into(),
            ))
        }
    };
    let mut session = new_session(&request.agent_id);
    let mut messages = Vec::with_capacity(request.messages.len());
    for input in request.messages {
        if !matches!(input.role.as_str(), "user" | "assistant") || input.content.trim().is_empty() {
            return Err(ServerError::InvalidRequest(
                "import messages require user or assistant role and non-empty text".into(),
            ));
        }
        let mut message = message_record(&session.id, &input.role, &input.content);
        message.created_at = input
            .created_at
            .map(|value| utc_timestamp(&value))
            .transpose()?
            .unwrap_or_else(|| session.created_at.clone());
        messages.push(message);
    }
    session.created_at = messages[0].created_at.clone();
    let (session, created) = state
        .store
        .import_session(&session, &messages, identity)
        .await?;
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(
            json!({ "session": session, "imported_messages": messages.len(), "created": created }),
        ),
    ))
}

pub(super) fn message_record(session_id: &str, role: &str, content: &str) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{}", Uuid::new_v4().simple()),
        session_id: session_id.into(),
        role: role.into(),
        content: redact_secrets(content),
        seq: 0,
        created_at: now(),
    }
}

pub(super) async fn cancel_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(prompt_run(&request_cancel(&state, &id).await?)))
}

pub(super) async fn request_cancel(state: &AppState, id: &str) -> Result<TaskRecord, ServerError> {
    state
        .store
        .cancel_task(id, &now())
        .await?
        .ok_or_else(|| ServerError::NotFound(id.into()))
}

pub(super) fn terminal(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "cancelled")
}

fn assistant_id(task: &TaskRecord) -> String {
    format!("msg_{}_assistant", task.id)
}

pub(super) async fn run_output(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<String>, ServerError> {
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let id = assistant_id(task);
    Ok(state
        .store
        .list_messages(session_id)
        .await?
        .into_iter()
        .find(|message| message.id == id)
        .map(|message| message.content))
}

pub(super) async fn await_output(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<String>, ServerError> {
    loop {
        let task = state
            .store
            .get_task(&task.id)
            .await?
            .ok_or_else(|| ServerError::NotFound(task.id.clone()))?;
        match task.status.as_str() {
            "completed" => return run_output(state, &task).await,
            "failed" | "cancelled" => {
                return Err(ServerError::InvalidRequest(
                    task.last_error
                        .unwrap_or_else(|| format!("run was {}", task.status)),
                ))
            }
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

pub(super) async fn execute_task(state: &AppState, mut task: TaskRecord) {
    let outcome = work_attempt(state, &task).await;
    let timestamp = now();
    task.updated_at = timestamp.clone();
    let (output, usage) = match outcome {
        Ok((output, usage)) => {
            task.status = "completed".into();
            task.last_error = None;
            task.completed_at = Some(timestamp);
            (output, Some(usage))
        }
        Err(error) => {
            if let Some(session_id) = task.session_id.as_deref() {
                discard_upstream(state, &task.agent_id, session_id).await;
            }
            task.last_error = Some(redact_secrets(&error.to_string()));
            if task.attempts < task.max_attempts {
                task.status = "retry_wait".into();
                task.run_after = timestamp_after_seconds((task.attempts * 2).min(60));
            } else {
                task.status = "failed".into();
                task.completed_at = Some(timestamp);
            }
            (None, None)
        }
    };
    let committed = state
        .store
        .finish_claimed_task(&task, output.as_ref(), usage.as_ref())
        .await;
    if let Err(error) = &committed {
        eprintln!("CueMesh could not persist run completion: {error}");
    }
    let completed = matches!(committed, Ok(true))
        && state
            .store
            .get_task(&task.id)
            .await
            .ok()
            .flatten()
            .is_some_and(|current| current.status == "completed");
    if usage.is_some() && !completed {
        if let Some(session) = task.session_id.as_deref() {
            discard_upstream(state, &task.agent_id, session).await;
        }
    }
}

async fn discard_upstream(state: &AppState, agent_id: &str, session_id: &str) {
    let upstream = state.acp_cuemesh_sessions.lock().await.remove(session_id);
    if let Some(upstream) = upstream {
        let process = state
            .acp_sessions
            .lock()
            .await
            .remove(&acp_session_key(agent_id, &upstream));
        if let Some(process) = process {
            let _ = process.lock().await.child.kill().await;
        }
    }
}

async fn work_attempt(
    state: &AppState,
    task: &TaskRecord,
) -> Result<(Option<MessageRecord>, UsageRecord), ServerError> {
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let mut user = message_record(session_id, "user", &task.prompt);
    user.id = format!("msg_{}_user", task.id);
    if !state.store.start_prompt_attempt(task, &user).await? {
        return Err(ServerError::InvalidRequest(
            "run stopped before dispatch".into(),
        ));
    }
    let mut execution = Box::pin(prompt_acp_session(state, task, session_id, &user.id));
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    heartbeat.tick().await;
    let (output, usage) = loop {
        tokio::select! {
            result = &mut execution => break result?,
            _ = tick.tick() => {
                let current = state.store.get_task(&task.id).await?;
                if current.is_none_or(|run| run.status != "running" || run.lease_owner != task.lease_owner || run.attempts != task.attempts) {
                    return Err(ServerError::InvalidRequest("run stopped".into()));
                }
            }
            _ = heartbeat.tick() => {
                if !state.store.renew_task_lease(task, &now(), &timestamp_after_seconds(120)).await? {
                    return Err(ServerError::InvalidRequest("run lease is no longer active".into()));
                }
            }
        }
    };
    let agent = state.directory.agent(&task.agent_id)?;
    let usage = prompt_usage(
        session_id,
        agent,
        &task.prompt,
        output.as_deref(),
        usage.as_ref(),
    );
    let message = output.map(|text| {
        let mut message = message_record(session_id, "assistant", &text);
        message.id = assistant_id(task);
        message
    });
    Ok((message, usage))
}

#[derive(Deserialize)]
pub(super) struct EventQuery {
    after: Option<i64>,
}

pub(super) async fn session_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    ensure_session(&state, &id).await?;
    Ok(sse(subscribe(state, id, None, cursor(query, &headers)?)))
}

pub(super) async fn run_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let task = state
        .store
        .get_task(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(id.clone()))?;
    let session_id = task
        .session_id
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    Ok(sse(subscribe(
        state,
        session_id,
        Some(id),
        cursor(query, &headers)?,
    )))
}

fn cursor(query: EventQuery, headers: &HeaderMap) -> Result<i64, ServerError> {
    let last = headers
        .get("last-event-id")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .filter(|value| *value >= 0)
                .ok_or_else(|| ServerError::InvalidRequest("invalid Last-Event-ID".into()))
        })
        .transpose()?;
    let after = query.after.unwrap_or(-1);
    if after < -1 {
        return Err(ServerError::InvalidRequest("invalid event cursor".into()));
    }
    Ok(after.max(last.unwrap_or(-1)))
}

pub(super) async fn session_events_json(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &id).await?;
    let after = cursor(query, &HeaderMap::new())?;
    let events = state.store.event_page(&id, None, after).await?;
    let next_after = events.last().map(|event| event.seq).unwrap_or(after);
    Ok(Json(
        json!({ "session_id": id, "events": events, "next_after": next_after }),
    ))
}

pub(super) fn subscribe(
    state: AppState,
    session_id: String,
    run_id: Option<String>,
    mut after: i64,
) -> tokio_stream::wrappers::ReceiverStream<Result<EventRecord, PersistError>> {
    let (send, receive) = mpsc::channel(32);
    tokio::spawn(async move {
        loop {
            let finished = if let Some(id) = &run_id {
                match state.store.get_task(id).await {
                    Ok(task) => task.is_none_or(|task| terminal(&task.status)),
                    Err(error) => {
                        let _ = send.send(Err(error)).await;
                        break;
                    }
                }
            } else {
                false
            };
            match state
                .store
                .event_page(&session_id, run_id.as_deref(), after)
                .await
            {
                Ok(events) if events.is_empty() && finished => break,
                Ok(events) if events.is_empty() => {
                    tokio::select! {
                        _ = send.closed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                }
                Ok(events) => {
                    for event in events {
                        after = event.seq;
                        if send.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(error) => {
                    let _ = send.send(Err(error)).await;
                    break;
                }
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(receive)
}

fn sse(
    stream: impl Stream<Item = Result<EventRecord, PersistError>> + Send + 'static,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    Sse::new(stream.filter_map(|item| async move {
        // Closing on a storage error lets the client reconnect from the last delivered ID.
        item.ok().map(|item| {
            Ok(Event::default()
                .id(item.seq.to_string())
                .event(item.event_type)
                .data(item.data.to_string()))
        })
    }))
    .keep_alive(KeepAlive::default())
}
