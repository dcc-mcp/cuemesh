use super::*;
use cuemesh_manifest::{ManifestRecord, ManifestSet};
use std::fs::{self, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::Path as FilePath;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Change {
    Create {
        definition: Value,
        manifest: Option<String>,
    },
    Update {
        id: String,
        definition: Value,
        manifest: Option<String>,
    },
    Delete {
        id: String,
        manifest: Option<String>,
    },
    Disable {
        id: String,
    },
}

pub(super) async fn apply(
    State(state): State<AppState>,
    Json(change): Json<Change>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    // A declaration may specify an executable to launch on the service host.
    if state.mode != "local"
        || !state
            .bind
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|bind| bind.ip().is_loopback())
    {
        return Err(AdapterError::AuthorizationRequired(
            "Cuefile changes must go through the local loopback service".into(),
        )
        .into());
    }
    let root = state.manifest_dir.clone().ok_or_else(|| {
        ServerError::InvalidRequest("this instance has no writable manifest directory".into())
    })?;
    let result = tokio::task::spawn_blocking(move || write_change(&root, change))
        .await
        .map_err(|_| ServerError::InvalidRequest("Cuefile change worker failed".into()))?;
    if result.is_ok() {
        scheduler::Health::configure_all(&state).await;
    }
    result.map(|(status, result)| (status, Json(result)))
}

fn invalid(message: impl Into<String>) -> ServerError {
    ServerError::InvalidRequest(message.into())
}

fn conflict(message: &'static str) -> ServerError {
    PersistError::Conflict(message).into()
}

fn io_error(error: io::Error) -> ServerError {
    invalid(format!("Cuefile write failed: {error}"))
}

fn compose_error(error: cuemesh_manifest::ComposeError) -> ServerError {
    invalid(redact_secrets(&error.to_string()))
}

fn one_agent(definition: Value) -> Result<serde_json::Map<String, Value>, ServerError> {
    let agent = if let Some(agents) = definition.get("agents") {
        let list = agents
            .as_array()
            .filter(|list| list.len() == 1)
            .ok_or_else(|| invalid("a Cuefile definition must contain exactly one agent"))?;
        for key in ["includes", "channels", "catalogs"] {
            let nonempty = match &definition[key] {
                Value::Null => false,
                Value::Array(items) => !items.is_empty(),
                Value::Object(items) => !items.is_empty(),
                _ => true,
            };
            if nonempty {
                return Err(invalid("pass the agent mapping; configure team includes, catalogs, and channels in Cuefile"));
            }
        }
        list[0].clone()
    } else {
        definition
    };
    agent
        .as_object()
        .cloned()
        .ok_or_else(|| invalid("an agent mapping is required"))
}

fn select_manifest<'a>(
    declarations: &[&'a ManifestRecord],
    requested: Option<&str>,
) -> Result<&'a ManifestRecord, ServerError> {
    if let Some(id) = requested {
        return declarations
            .iter()
            .copied()
            .find(|record| record.id == id)
            .ok_or_else(|| ServerError::NotFound(id.into()));
    }
    match declarations {
        [record] => Ok(record),
        [] => Err(invalid("the agent has no Cuefile declaration")),
        _ => Err(conflict(
            "the agent spans Cuefiles; select one with --manifest",
        )),
    }
}

fn write_change(root: &FilePath, change: Change) -> Result<(StatusCode, Value), ServerError> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join(".cuemesh-manifests.lock"))
        .map_err(io_error)?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => conflict("another Cuefile edit is in progress"),
        TryLockError::Error(error) => io_error(error),
    })?;

    let loaded = ManifestSet::load(root).map_err(compose_error)?;
    let (action, id, record, definition) = match change {
        Change::Create {
            definition,
            manifest,
        } => {
            let definition = one_agent(definition)?;
            let id = definition
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty() && !id.contains('/'))
                .ok_or_else(|| invalid("a valid agent id is required"))?
                .to_owned();
            if !loaded.manifests_for(&id).is_empty() {
                return Err(conflict("the agent already has a Cuefile declaration"));
            }
            // Includes precede their parent in the composed set.
            let file = if let Some(target) = manifest {
                loaded
                    .files
                    .iter()
                    .find(|file| file.id == target)
                    .ok_or_else(|| ServerError::NotFound(target))?
            } else {
                loaded
                    .files
                    .last()
                    .ok_or_else(|| invalid("no Cuefile to edit"))?
            };
            ("create", id, file, Some(definition))
        }
        Change::Update {
            id,
            definition,
            manifest,
        } => {
            let file = select_manifest(&loaded.manifests_for(&id), manifest.as_deref())?;
            let definition = one_agent(definition)?;
            if definition
                .get("id")
                .is_some_and(|value| value.as_str() != Some(id.as_str()))
            {
                return Err(invalid("the definition ID must match the selected agent"));
            }
            ("update", id, file, Some(definition))
        }
        Change::Delete { id, manifest } => {
            let file = select_manifest(&loaded.manifests_for(&id), manifest.as_deref())?;
            ("delete", id, file, None)
        }
        Change::Disable { id } => {
            let file = loaded
                .manifests_for(&id)
                .last()
                .copied()
                .ok_or_else(|| ServerError::NotFound(id.clone()))?;
            let definition = serde_json::Map::from_iter([("enabled".into(), Value::Bool(false))]);
            ("disable", id, file, Some(definition))
        }
    };

    let canonical_root = root.canonicalize().map_err(io_error)?;
    let path = canonical_root
        .join(&record.path)
        .canonicalize()
        .map_err(io_error)?;
    if !path.starts_with(&canonical_root) {
        return Err(invalid("Cuefile is outside the configured directory"));
    }
    let original = fs::read(&path).map_err(io_error)?;
    let is_json = path.extension().is_some_and(|ext| ext == "json");
    let mut document: Value = if is_json {
        serde_json::from_slice(&original)?
    } else {
        serde_yaml::from_slice(&original)
            .map_err(|_| invalid("Cuefile YAML changed during the edit"))?
    };
    if document != record.raw {
        return Err(conflict(
            "Cuefile changed during the edit; retry with the latest declaration",
        ));
    }
    let agents = document
        .as_object_mut()
        .ok_or_else(|| invalid("invalid Cuefile mapping"))?
        .entry("agents")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| invalid("Cuefile agents must be a list"))?;
    if action == "create" {
        agents.push(Value::Object(
            definition.ok_or_else(|| invalid("missing agent definition"))?,
        ));
    } else {
        let position = agents
            .iter()
            .position(|agent| agent["id"] == id)
            .ok_or_else(|| conflict("agent declaration changed during the edit"))?;
        if let Some(definition) = definition {
            agents[position]
                .as_object_mut()
                .ok_or_else(|| invalid("invalid agent mapping"))?
                .extend(definition);
        } else {
            agents.remove(position);
        }
    }
    let validated = ManifestSet::load_with_replacement(&canonical_root, &path, &document)
        .map_err(compose_error)?;
    let expected_active = validated.agent(&id).is_some();
    let remaining = validated
        .manifests_for(&id)
        .iter()
        .map(|file| &file.id)
        .collect::<Vec<_>>();
    if document != record.raw {
        let bytes = if is_json {
            let mut bytes = serde_json::to_vec_pretty(&document)?;
            bytes.push(b'\n');
            bytes
        } else {
            serde_yaml::to_string(&document)
                .map_err(|_| invalid("failed to serialize Cuefile YAML"))?
                .into_bytes()
        };
        atomic_write(&path, &original, &bytes)?;
    }
    Ok((
        if action == "create" {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        json!({
            "action": action, "agent_id": id, "manifest_id": record.id, "path": record.path,
            "source": "cuefile", "restart_required": true, "enabled_after_restart": expected_active,
            "remaining_declarations": remaining
        }),
    ))
}

fn atomic_write(path: &FilePath, original: &[u8], replacement: &[u8]) -> Result<(), ServerError> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("Cuefile has no parent directory"))?;
    let mut staged = tempfile::NamedTempFile::new_in(parent).map_err(io_error)?;
    staged.write_all(replacement).map_err(io_error)?;
    #[cfg(unix)]
    staged
        .as_file()
        .set_permissions(fs::metadata(path).map_err(io_error)?.permissions())
        .map_err(io_error)?;
    staged.as_file().sync_all().map_err(io_error)?;
    if fs::read(path).map_err(io_error)? != original {
        return Err(conflict(
            "Cuefile changed during the edit; retry with the latest declaration",
        ));
    }
    replace(staged, path).map_err(io_error)
}

#[cfg(not(windows))]
fn replace(staged: tempfile::NamedTempFile, path: &FilePath) -> io::Result<()> {
    staged
        .persist(path)
        .map(|_| ())
        .map_err(|error| error.error)
}

#[cfg(windows)]
fn replace(staged: tempfile::NamedTempFile, path: &FilePath) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::null;
    use windows_sys::Win32::Storage::FileSystem::ReplaceFileW;

    let staged = staged.into_temp_path();
    let wide = |path: &FilePath| {
        path.as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>()
    };
    let source = wide(&staged);
    let target = wide(path);
    // ReplaceFile preserves the original file's Windows access control list.
    let result =
        unsafe { ReplaceFileW(target.as_ptr(), source.as_ptr(), null(), 0, null(), null()) };
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
