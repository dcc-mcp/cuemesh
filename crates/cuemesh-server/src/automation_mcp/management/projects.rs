//! Private projection of the same registered projects that automation uses.
//! The desktop has no attach, selection, collision-policy or path parameters.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct List {
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Create {
    name: String,
}

fn view(project: RegisteredProject) -> Value {
    json!({
        "id":project.id, "title":project.name, "path":project.path,
        "created_at":project.created_at,
    })
}

pub(crate) async fn list(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Extension<Principal>,
    headers: HeaderMap,
    Path(agent): Path<String>,
    Query(query): Query<List>,
) -> Result<Response, ServerError> {
    owner(&state, principal, &headers)?;
    let page = project_registry::Page::new(query.limit, query.offset)?;
    let _guard = projects_lock().lock().await;
    lead(&state, &agent, "list_projects")?;
    let (store, _) = project_registry::visible(&state, &agent)?;
    let (projects, next) = page.collect(store.projects.into_iter().map(view));
    let can_create = lead(&state, &agent, "create_project").is_ok();
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(json!({"projects":projects,"next_offset":next,"can_create":can_create})),
    )
        .into_response())
}

pub(crate) async fn create(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Extension<Principal>,
    headers: HeaderMap,
    Path(agent): Path<String>,
    uri: axum::http::Uri,
    Json(input): Json<Create>,
) -> Result<Response, ServerError> {
    owner(&state, principal, &headers)?;
    if uri.query().is_some() || input.name.contains(['/', '\\']) {
        return Err(invalid("Provide only a project name"));
    }
    let request = CreateProjectArgs {
        name: input.name,
        path: None,
        root: None,
        select: None,
        on_collision: None,
    };
    let result = project_registry::create(&state, &agent, request, || async {
        lead(&state, &agent, "create_project")
    })
    .await?;
    let status = if result.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(
            json!({"project":view(result.project),"created":result.created,"reused":result.reused}),
        ),
    )
        .into_response())
}
