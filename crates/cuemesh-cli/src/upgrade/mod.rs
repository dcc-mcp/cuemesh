use clap::Subcommand;
use cuemesh_lifecycle::InstanceLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Seek};
use std::path::{Path, PathBuf};

#[derive(Subcommand)]
pub enum Command {
    /// Verify a local release manifest and binary.
    Check {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Verify and stage a binary for the next supervised launch.
    Apply {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Verify SHA-256 and atomically swap the active binary in place (creates `.old` backup).
    Swap {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        target: Option<PathBuf>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    binary: PathBuf,
    sha256: String,
}

#[derive(Serialize, Deserialize)]
struct Staged {
    sha256: String,
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn verify(reader: &mut impl io::Read, expected: &str) -> io::Result<()> {
    let mut digest = Sha256::new();
    io::copy(reader, &mut digest)?;
    if hex::encode(digest.finalize()).eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "upgrade SHA-256 mismatch",
        ))
    }
}

fn candidate_path(directory: &Path, digest: &str) -> PathBuf {
    directory.join(format!("cuemesh-{digest}{}", std::env::consts::EXE_SUFFIX))
}

/// Per-binary lock shared by `cleanup_old` and `apply_staged` so a supervisor
/// cannot delete the recovery backup while a swap is in progress.
pub fn swap_lock_path(active: &Path) -> PathBuf {
    let mut os = active.as_os_str().to_os_string();
    os.push(".swap.lock");
    PathBuf::from(os)
}

/// Perform `cleanup_old` only when no swap is in progress. Returns `true` when
/// the backup was cleaned up.
pub fn cleanup_old_if_idle(active: &Path) -> bool {
    match InstanceLock::acquire(&swap_lock_path(active)) {
        Ok(lock) => {
            let cleaned = sidecarkit::AtomicBinarySwap::cleanup_old(active);
            drop(lock);
            cleaned
        }
        Err(_) => false,
    }
}

/// Copy and verify the release binary into a temporary file beside `active`
/// before touching the installed binary. `sidecarkit` 0.2 copies directly into
/// the active path when source and target are on different filesystems; a
/// failed copy there leaves a truncated binary that rollback cannot restore.
fn stage_for_swap(source: &Path, active: &Path, sha256: &str) -> io::Result<PathBuf> {
    let parent = active
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut staged = tempfile::Builder::new()
        .prefix("cuemesh-swap-")
        .suffix(std::env::consts::EXE_SUFFIX)
        .tempfile_in(parent)?;
    #[cfg(windows)]
    {
        // The staged file becomes the installed binary after the rename. Keep
        // the existing installation's access rights so other authorized
        // accounts and service users can still launch it after an upgrade.
        // A fresh install has no binary yet, so fall back to owner-only.
        if active.exists() {
            crate::endpoint::copy_file_dacl(active, staged.path())?;
        } else {
            crate::endpoint::restrict(staged.path())?;
        }
    }
    #[cfg(not(windows))]
    crate::endpoint::restrict(staged.path())?;
    let mut binary = File::open(source)?;
    io::copy(&mut binary, &mut staged)?;
    staged.rewind()?;
    verify(&mut staged, sha256)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        staged
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o700))?;
    }
    staged.as_file().sync_all()?;
    let (_, staged_path) = staged.keep().map_err(|error| error.error)?;
    Ok(staged_path)
}

pub fn run(command: Command, directory: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if let Command::Swap { manifest, target } = command {
        let release: Release = serde_json::from_slice(&fs::read(&manifest)?)?;
        if !valid_digest(&release.sha256) {
            return Err("upgrade manifest sha256 must contain 64 hexadecimal digits".into());
        }
        let source = manifest
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(release.binary);
        let active = match target {
            Some(path) => path,
            None => std::env::current_exe()?,
        };
        let sha256 = release.sha256.to_ascii_lowercase();
        // Stage on the target filesystem first: never let sidecarkit copy a
        // partial binary straight into the active path.
        let staged = stage_for_swap(&source, &active, &sha256)?;
        let result = (|| -> Result<_, Box<dyn std::error::Error>> {
            let _lock = InstanceLock::acquire(&swap_lock_path(&active))?;
            let receipt = sidecarkit::AtomicBinarySwap::apply_staged(&active, &staged, &sha256)?;
            Ok(receipt)
        })();
        let _ = fs::remove_file(&staged);
        let receipt = result?;
        println!(
            "{}",
            serde_json::json!({
                "swapped": true,
                "active_path": receipt.active_path,
                "backup_path": receipt.backup_path,
                "sha256": receipt.verified_sha256,
            })
        );
        return Ok(());
    }
    let (manifest, apply) = match command {
        Command::Check { manifest } => (manifest, false),
        Command::Apply { manifest } => (manifest, true),
        Command::Swap { .. } => unreachable!(),
    };
    let release: Release = serde_json::from_slice(&fs::read(&manifest)?)?;
    if !valid_digest(&release.sha256) {
        return Err("upgrade manifest sha256 must contain 64 hexadecimal digits".into());
    }
    let sha256 = release.sha256.to_ascii_lowercase();
    let source = manifest
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(release.binary);
    let mut binary = File::open(source)?;
    verify(&mut binary, &sha256)?;
    let staged_path = if apply {
        Some(stage(&mut binary, directory, &sha256)?)
    } else {
        None
    };
    println!(
        "{}",
        serde_json::json!({"verified": true, "sha256": sha256, "staged": staged_path})
    );
    Ok(())
}

fn stage(binary: &mut File, directory: &Path, sha256: &str) -> io::Result<PathBuf> {
    fs::create_dir_all(directory)?;
    let path = candidate_path(directory, sha256);
    if File::open(&path)
        .and_then(|mut existing| verify(&mut existing, sha256))
        .is_err()
    {
        let mut staged = tempfile::NamedTempFile::new_in(directory)?;
        crate::endpoint::restrict(staged.path())?;
        binary.rewind()?;
        io::copy(binary, &mut staged)?;
        staged.rewind()?;
        verify(&mut staged, sha256)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            staged
                .as_file()
                .set_permissions(fs::Permissions::from_mode(0o700))?;
        }
        staged.as_file().sync_all()?;
        staged.persist(&path).map_err(|error| error.error)?;
    }
    crate::endpoint::write_private_json(
        &directory.join("staged.json"),
        &Staged {
            sha256: sha256.into(),
        },
    )?;
    Ok(path)
}

pub fn staged_candidate(directory: &Path) -> io::Result<Option<PathBuf>> {
    let receipt = match fs::read(directory.join("staged.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let staged: Staged = serde_json::from_slice(&receipt)?;
    if !valid_digest(&staged.sha256) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid staged upgrade digest",
        ));
    }
    let path = candidate_path(directory, &staged.sha256);
    verify(&mut File::open(&path)?, &staged.sha256)?;
    Ok(Some(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(data: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(data);
        hex::encode(hasher.finalize())
    }

    #[test]
    fn stage_for_swap_rejects_mismatch_without_touching_active() {
        let tmp = tempfile::tempdir().unwrap();
        let active = tmp.path().join("cuemesh");
        let source = tmp.path().join("release");
        fs::write(&active, b"installed-binary").unwrap();
        fs::write(&source, b"new-binary").unwrap();

        let err = stage_for_swap(&source, &active, &digest(b"wrong-binary")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(&active).unwrap(), b"installed-binary");
        // No temp files are left beside the active binary.
        let staged: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("cuemesh-swap-"))
            .collect();
        assert!(staged.is_empty(), "leftover staged files: {staged:?}");
    }

    #[test]
    fn stage_for_swap_creates_verified_copy_beside_active() {
        let tmp = tempfile::tempdir().unwrap();
        let active = tmp.path().join("cuemesh");
        let source = tmp.path().join("release");
        fs::write(&active, b"installed-binary").unwrap();
        fs::write(&source, b"new-binary-v2").unwrap();

        let staged = stage_for_swap(&source, &active, &digest(b"new-binary-v2")).unwrap();
        assert_eq!(staged.parent(), Some(tmp.path()));
        assert_eq!(fs::read(&staged).unwrap(), b"new-binary-v2");
        let mut staged_file = File::open(&staged).unwrap();
        verify(&mut staged_file, &digest(b"new-binary-v2")).unwrap();
        drop(staged_file);
    }

    #[test]
    fn cleanup_old_is_skipped_while_a_swap_holds_the_lock() {
        let tmp = tempfile::tempdir().unwrap();
        let active = tmp.path().join("cuemesh");
        let backup = sidecarkit::AtomicBinarySwap::backup_path_for(&active);
        fs::write(&active, b"new-binary").unwrap();
        fs::write(&backup, b"old-binary").unwrap();

        // A swap holds the shared lock, as it does across the whole swap + rollback.
        let _swap_lock = InstanceLock::acquire(&swap_lock_path(&active)).unwrap();
        assert!(!cleanup_old_if_idle(&active));
        assert!(
            backup.exists(),
            "backup must survive while a swap is in progress"
        );

        drop(_swap_lock);
        assert!(cleanup_old_if_idle(&active));
        assert!(!backup.exists());
    }
}
