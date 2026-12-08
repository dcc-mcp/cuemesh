use clap::Subcommand;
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
        let receipt =
            sidecarkit::AtomicBinarySwap::apply_staged(&active, &source, &release.sha256)?;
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
