//! Resolve name and path collisions under the registry lock, before creating
//! a directory. A repeated request must select the same canonical identity.
use super::*;
use project_scope::Boundary;
use std::path::Path;

pub(super) const MAX_PROJECTS: usize = 4096;
pub(super) const MAX_BYTES: usize = 4 * 1024 * 1024;

pub(super) struct Page {
    offset: usize,
    limit: usize,
}

impl Page {
    pub(super) fn new(limit: Option<usize>, offset: Option<usize>) -> Result<Self, ServerError> {
        let limit = limit.unwrap_or(50);
        if !(1..=100).contains(&limit) {
            return Err(invalid("Use a project limit between 1 and 100"));
        }
        Ok(Self {
            offset: offset.unwrap_or(0),
            limit,
        })
    }

    pub(super) fn collect<T>(self, items: impl Iterator<Item = T>) -> (Vec<T>, Option<usize>) {
        let mut page = items
            .skip(self.offset)
            .take(self.limit + 1)
            .collect::<Vec<_>>();
        let next = (page.len() > self.limit).then(|| self.offset + self.limit);
        page.truncate(self.limit);
        (page, next)
    }
}

pub(super) fn visible(
    state: &AppState,
    agent: &str,
) -> Result<(ProjectsStore, Boundary), ServerError> {
    let mut store = load_projects_store(&workspace_root(state, agent))?;
    let boundary = Boundary::new(state, agent)?;
    store.projects.retain(|p| boundary.registered(p).is_ok());
    Ok((store, boundary))
}

#[derive(Serialize)]
pub(super) struct Published {
    pub(super) project: RegisteredProject,
    pub(super) created: bool,
    pub(super) reused: bool,
    collision: bool,
    selected: bool,
}

/// The caller supplies its own live authority check. Never synthesize a run
/// or bypass the second check between resolving and publishing a destination.
pub(super) async fn create<F>(
    state: &AppState,
    agent: &str,
    request: CreateProjectArgs,
    authorize: impl Fn() -> F,
) -> Result<Published, ServerError>
where
    F: std::future::Future<Output = Result<(), ServerError>>,
{
    let raw = request.name.trim();
    let safe_name = stream_privacy::Stream::new(state).complete(raw);
    let name = safe_name.trim();
    if name.is_empty() || raw.chars().count() > 128 || raw.chars().any(char::is_control) {
        return Err(invalid(
            "Project name must be 1 to 128 printable characters",
        ));
    }
    let mode = request.on_collision.as_deref().unwrap_or("error");
    if !matches!(mode, "error" | "reuse" | "suffix") {
        return Err(invalid(
            "Expected on_collision to be error, reuse, or suffix",
        ));
    }
    let workspace = workspace_root(state, agent);
    let _guard = projects_lock().lock().await;
    authorize().await?;
    let store = load_projects_store(&workspace)?;
    let boundary = Boundary::new(state, agent)?;
    let (resolution, collision) = resolve(&boundary, &store, &request, name, mode)?;
    authorize().await?;
    publish(
        &workspace,
        &boundary,
        store,
        resolution,
        request.select.unwrap_or(false),
        collision,
    )
}

pub(super) fn check_location(root: &Path) -> Result<(), ServerError> {
    let path = projects_store_path(root);
    for (target, directory) in [(root, true), (path.as_path(), false)] {
        let metadata = match target.symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(invalid("Project registry location is unavailable")),
            Ok(metadata) => metadata,
        };
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if metadata.file_attributes() & 0x400 != 0 {
                return Err(invalid("Project registry location is redirected"));
            }
        }
        if metadata.is_symlink()
            || (directory && !metadata.is_dir())
            || (!directory && !metadata.is_file())
        {
            return Err(invalid("Project registry location is invalid"));
        }
    }
    Ok(())
}

pub(super) fn save(root: &Path, store: &ProjectsStore) -> Result<(), ServerError> {
    check_location(root)?;
    check_capacity(store)?;
    save_projects_store(root, store)?;
    if load_projects_store(root)? != *store {
        return Err(ServerError::Conflict(
            "Project registry changed during save".into(),
        ));
    }
    Ok(())
}

enum Resolution {
    Existing(RegisteredProject),
    New(RegisteredProject),
}

fn resolve(
    boundary: &Boundary,
    store: &ProjectsStore,
    request: &CreateProjectArgs,
    name: &str,
    mode: &str,
) -> Result<(Resolution, bool), ServerError> {
    let attach = request
        .path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|path| boundary.existing(path))
        .transpose()?;
    let root = request
        .root
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let parent = match &attach {
        Some(_) if root.is_some() => {
            return Err(invalid("Choose an existing path or a creation root"))
        }
        Some(_) => None,
        None => Some(boundary.creation_root(root)?),
    };
    for n in 1..=MAX_PROJECTS {
        let label = if n == 1 {
            name.to_owned()
        } else {
            format!("{name}-{n}")
        };
        let path = if let Some(dir) = &parent {
            let candidate = dir.join(slugify_project_name(&label));
            let target = boundary.candidate(&candidate)?;
            if !paths_equal(&candidate.to_string_lossy(), &target.to_string_lossy()) {
                return Err(invalid("Project directory was redirected"));
            }
            target
                .into_os_string()
                .into_string()
                .map_err(|_| invalid("Invalid project path"))?
        } else {
            attach
                .clone()
                .ok_or_else(|| invalid("Missing project path"))?
        };

        let same_path = store.projects.iter().find(|p| paths_equal(&p.path, &path));
        if let Some(existing) = same_path {
            let exact = existing.name.eq_ignore_ascii_case(&label);
            if exact
                || mode == "reuse"
                || (mode == "suffix"
                    && attach.is_some()
                    && is_numeric_suffix_of(&existing.name, name))
            {
                boundary.registered(existing)?;
                return Ok((Resolution::Existing(existing.clone()), !exact || n > 1));
            }
            if attach.is_some() || mode != "suffix" {
                return Err(ServerError::Conflict(
                    "Project path is already registered under another name".into(),
                ));
            }
        }
        let same_name = store
            .projects
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(&label));
        if let Some(existing) = same_name {
            if mode == "reuse" {
                boundary.registered(existing)?;
                return Ok((Resolution::Existing(existing.clone()), true));
            }
        }
        let occupied = parent.is_some()
            && Path::new(&path)
                .try_exists()
                .map_err(|_| invalid("Cannot verify the project location"))?;
        if same_name.is_none() && same_path.is_none() && !occupied {
            return Ok((
                Resolution::New(RegisteredProject {
                    id: local_project_id(&path),
                    name: label,
                    kind: "local_workspace".into(),
                    path,
                    source: if attach.is_some() {
                        "attached"
                    } else {
                        "created"
                    }
                    .into(),
                    created_at: attach.is_none().then(now),
                }),
                n > 1,
            ));
        }
        if mode != "suffix" {
            return Err(ServerError::Conflict("Project name or directory is already in use. Choose a different name or attach the folder explicitly.".into()));
        }
    }
    Err(ServerError::Conflict("No available project suffix".into()))
}

fn publish(
    root: &Path,
    boundary: &Boundary,
    mut store: ProjectsStore,
    resolution: Resolution,
    select: bool,
    collision: bool,
) -> Result<Published, ServerError> {
    let reused = matches!(resolution, Resolution::Existing(_));
    let project = match resolution {
        Resolution::Existing(project) | Resolution::New(project) => project,
    };
    let created = !reused && project.source == "created";
    if !reused {
        store.projects.push(project.clone());
    }
    if select {
        store.active_project_id = Some(project.id.clone());
    }
    if created {
        check_capacity(&store)?;
        let path = Path::new(&project.path);
        boundary.create_parents(
            path.parent()
                .ok_or_else(|| invalid("Missing project parent"))?,
        )?;
        if boundary.candidate(path)? != path {
            return Err(invalid("Project location changed during creation"));
        }
        std::fs::create_dir(path).map_err(|error| match error.kind() {
            std::io::ErrorKind::AlreadyExists => {
                ServerError::Conflict("Project directory is already in use".into())
            }
            _ => invalid("Cannot create the project directory"),
        })?;
    }
    boundary.registered(&project)?;
    if !reused || select {
        save(root, &store)?;
    }
    Ok(Published {
        selected: store.active_project_id.as_deref() == Some(&project.id),
        project,
        created,
        reused,
        collision,
    })
}

fn check_capacity(store: &ProjectsStore) -> Result<(), ServerError> {
    if store.projects.len() > MAX_PROJECTS || serde_json::to_vec_pretty(store)?.len() > MAX_BYTES {
        return Err(ServerError::Conflict("Project registry is full".into()));
    }
    Ok(())
}
