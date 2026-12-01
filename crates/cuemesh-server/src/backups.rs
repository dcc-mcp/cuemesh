use super::*;
use std::path::{Path as FsPath, PathBuf};
use tokio::io::AsyncReadExt;

const EXTENSION: &str = ".cuemesh.sqlite";

fn root(state: &AppState) -> Result<&FsPath, ServerError> {
    if !state.store.supports_local_backups() {
        return Err(PersistError::BackupBackend.into());
    }
    state
        .backup_dir
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("backup storage is unavailable".into()))
}

fn validate_id(id: &str) -> Result<(), ServerError> {
    if id.strip_prefix("bak_").is_none_or(|suffix| {
        suffix.len() != 32 || !suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
    }) {
        return Err(ServerError::NotFound(id.into()));
    }
    Ok(())
}

fn backup_path(state: &AppState, id: &str) -> Result<PathBuf, ServerError> {
    let directory = root(state)?;
    validate_id(id)?;
    let path = directory.join(format!("{id}{EXTENSION}"));
    let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            ServerError::NotFound(id.into())
        } else {
            PersistError::from(error).into()
        }
    })?;
    if !metadata.file_type().is_file() {
        return Err(ServerError::NotFound(id.into()));
    }
    Ok(path)
}

fn blocking_error(_: tokio::task::JoinError) -> ServerError {
    ServerError::Persist(PersistError::Conflict("backup worker stopped"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BackupRequest {}

pub(super) async fn create(
    State(state): State<AppState>,
    Json(_): Json<BackupRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let id = format!("bak_{}", Uuid::new_v4().simple());
    let directory = root(&state)?.to_path_buf();
    let manifests: std::collections::BTreeMap<_, _> = state
        .directory
        .set()
        .files
        .iter()
        .map(|record| (record.path.clone(), record.raw.clone()))
        .collect();
    let metadata = tokio::task::spawn_blocking(move || -> Result<Value, PersistError> {
        std::fs::create_dir_all(&directory)?;
        let staging = tempfile::tempdir_in(&directory)?;
        let snapshot = staging.path().join("snapshot.sqlite");
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        drop(options.open(&snapshot)?);
        state.store.snapshot_database(&snapshot)?;
        cuemesh_persist::backup::write_backup_metadata(&snapshot, &id, &json!(manifests))?;
        let (metadata, _) = cuemesh_persist::backup::read_backup(&snapshot, false)?;
        std::fs::rename(snapshot, directory.join(format!("{id}{EXTENSION}")))?;
        Ok(metadata)
    })
    .await
    .map_err(blocking_error)??;
    Ok((StatusCode::CREATED, Json(metadata)))
}

pub(super) async fn list(State(state): State<AppState>) -> Result<Json<Value>, ServerError> {
    let directory = root(&state)?.to_path_buf();
    let backups = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, PersistError> {
        let paths = match std::fs::read_dir(directory) {
            Ok(paths) => paths,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut backups = Vec::new();
        for entry in paths {
            let entry = entry?;
            let filename = entry.file_name();
            let id = filename
                .to_str()
                .and_then(|name| name.strip_suffix(EXTENSION));
            if id.is_some_and(|id| validate_id(id).is_ok()) && entry.file_type()?.is_file() {
                if let Ok((metadata, _)) =
                    cuemesh_persist::backup::read_backup(&entry.path(), false)
                {
                    backups.push(metadata);
                }
            }
        }
        backups.sort_by(|left, right| {
            right["created_at"]
                .as_str()
                .cmp(&left["created_at"].as_str())
        });
        Ok(backups)
    })
    .await
    .map_err(blocking_error)??;
    Ok(Json(json!({"backups": backups})))
}

pub(super) async fn download(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    let path = backup_path(&state, &id)?;
    let file = tokio::fs::File::open(path)
        .await
        .map_err(PersistError::from)?;
    let size = file.metadata().await.map_err(PersistError::from)?.len();
    let stream = futures_util::stream::try_unfold(file, |mut file| async {
        let mut bytes = vec![0; 64 * 1024];
        let size = file.read(&mut bytes).await?;
        bytes.truncate(size);
        Ok::<_, std::io::Error>((size > 0).then_some((bytes, file)))
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/vnd.sqlite3".into()),
            (header::CONTENT_LENGTH, size.to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{id}{EXTENSION}\""),
            ),
            (header::CACHE_CONTROL, "no-store".into()),
        ],
        axum::body::Body::from_stream(stream),
    )
        .into_response())
}

pub(super) async fn restore(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(_): Json<BackupRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let snapshot = backup_path(&state, &id)?;
    let restored_id = format!("restore_{}", Uuid::new_v4().simple());
    let directory = root(&state)?.join("restores");
    let home = directory.join(&restored_id);
    let restored = tokio::task::spawn_blocking(move || {
        std::fs::create_dir_all(directory).map_err(PersistError::from)?;
        restore_backup(&snapshot, &home)?;
        Ok::<_, ServerError>(restored_id)
    })
    .await
    .map_err(blocking_error)??;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": restored, "backup_id": id, "state": "restored",
            "location": format!("backups/restores/{restored}"),
        })),
    ))
}

pub fn restore_backup(snapshot: &FsPath, home: &FsPath) -> Result<(), ServerError> {
    if home.exists() {
        return Err(PersistError::Conflict("restore requires a new CueMesh home").into());
    }
    let parent = home
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(FsPath::new("."));
    std::fs::create_dir_all(parent).map_err(PersistError::from)?;
    let staging = tempfile::tempdir_in(parent).map_err(PersistError::from)?;
    let manifests = staging.path().join("manifests");
    let data = staging.path().join("data");
    std::fs::create_dir(&manifests).map_err(PersistError::from)?;
    std::fs::create_dir(&data).map_err(PersistError::from)?;
    let destination = data.join("cuemesh.db");
    std::fs::copy(snapshot, &destination).map_err(PersistError::from)?;
    let (_, records) = cuemesh_persist::backup::read_backup(&destination, true)?;
    let records = records
        .as_object()
        .ok_or_else(|| ServerError::InvalidRequest("backup manifest index is invalid".into()))?;
    for (name, raw) in records {
        let parts = name.split('/');
        if name.is_empty()
            || name.contains(['\\', ':', '\0'])
            || parts.clone().any(|part| {
                part.is_empty() || part == "." || part == ".." || part.ends_with(['.', ' '])
            })
        {
            return Err(ServerError::InvalidRequest(
                "backup contains an invalid manifest path".into(),
            ));
        }
        let path = manifests.join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(PersistError::from)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(PersistError::from)?;
        serde_json::to_writer_pretty(&mut file, raw)?;
    }
    cuemesh_manifest::ManifestSet::load(&manifests)
        .map_err(|_| ServerError::InvalidRequest("backup manifests do not compose".into()))?;
    std::fs::create_dir(home).map_err(PersistError::from)?;
    std::fs::rename(manifests, home.join("manifests")).map_err(PersistError::from)?;
    std::fs::rename(data, home.join("data")).map_err(PersistError::from)?;
    Ok(())
}
