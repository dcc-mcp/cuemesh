//! NVM can leave an npm shim behind when its package is removed. Recover only
//! from a missing payload, never from an authentication or execution failure.
use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf, Prefix};

use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;
use windows_sys::Win32::System::WindowsProgramming::DRIVE_FIXED;

const PACKAGE: &str = "node_modules/@tencent-ai/codebuddy-code";
const ENTRY: &str = "bin/codebuddy";

fn local_dir(path: &Path) -> bool {
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return false;
    };
    let Prefix::Disk(letter) = prefix.kind() else {
        return false;
    };
    let drive = [u16::from(letter), u16::from(b':'), u16::from(b'\\'), 0];
    // SAFETY: drive is a null-terminated drive root.
    path.is_absolute() && unsafe { GetDriveTypeW(drive.as_ptr()) } == DRIVE_FIXED
}

fn regular(path: &Path) -> bool {
    path.symlink_metadata()
        .is_ok_and(|m| m.is_file() && m.len() > 0)
}

fn small_file(path: &Path, limit: u64) -> Option<String> {
    let meta = path.symlink_metadata().ok()?;
    if !meta.is_file() || meta.len() > limit {
        return None;
    }
    fs::read_to_string(path).ok()
}

fn nvm_version(home: &Path, dir: &Path) -> bool {
    if dir.parent() != Some(home) {
        return false;
    }
    let Some(version) = dir
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| s.strip_prefix('v'))
    else {
        return false;
    };
    let mut parts = version.split('.');
    (0..3).all(|_| {
        parts
            .next()
            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    }) && parts.next().is_none()
}

fn command_in(dir: &Path) -> std::io::Result<Option<PathBuf>> {
    for ext in ["exe", "cmd", "bat", "com"] {
        let file = dir.join("codebuddy").with_extension(ext);
        match file.symlink_metadata() {
            Ok(_) => return Ok(Some(file)),
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(None)
}

fn replacement(home: &Path, link: &Path, path: &std::ffi::OsStr) -> Option<PathBuf> {
    if !local_dir(home) || !local_dir(link) {
        return None;
    }
    let home = home.canonicalize().ok()?;
    let active = link.canonicalize().ok()?;
    if !nvm_version(&home, &active) {
        return None;
    }
    let mut missing = None;
    // Match CueMesh's executable precedence. Never search unlisted NVM versions.
    for dir in env::split_paths(path).filter(|dir| !dir.as_os_str().is_empty()) {
        if !local_dir(&dir) {
            return None;
        }
        let Some(shim) = command_in(&dir).ok()? else {
            continue;
        };
        if shim.extension()? != "cmd" {
            return None;
        }
        let real = dir.canonicalize().ok()?;
        let script = small_file(&shim, 4096)?;
        if !script.contains(r"%dp0%\node_modules\@tencent-ai\codebuddy-code\bin\codebuddy") {
            return None;
        }
        if !nvm_version(&home, &real) {
            return None;
        }
        let package = real.join(PACKAGE);
        let entry = package.join(ENTRY);
        if real == active {
            if !entry
                .symlink_metadata()
                .is_err_and(|err| err.kind() == ErrorKind::NotFound)
            {
                return None;
            }
            missing = Some(script);
            continue;
        }
        if missing.as_ref() != Some(&script)
            || !regular(&real.join("node.exe"))
            || !regular(&entry)
            || entry.canonicalize().ok()? != entry
        {
            return None;
        }
        let meta: serde_json::Value =
            serde_json::from_str(&small_file(&package.join("package.json"), 256 * 1024)?).ok()?;
        if meta["name"] != "@tencent-ai/codebuddy-code"
            || !matches!(
                meta["bin"]["codebuddy"].as_str(),
                Some("./bin/codebuddy" | "bin/codebuddy")
            )
        {
            return None;
        }
        // Node consumes a normal drive path. Only return it if the exact
        // launcher still resolves to the candidate that passed validation.
        let plain = Path::new(real.to_str()?.strip_prefix(r"\\?\")?);
        let launcher = plain.join("codebuddy.cmd");
        if !local_dir(plain) || launcher.canonicalize().ok()? != real.join("codebuddy.cmd") {
            return None;
        }
        return Some(launcher);
    }
    None
}

pub(super) fn installed_replacement() -> Option<PathBuf> {
    let home = env::var_os("NVM_HOME")?;
    let link = env::var_os("NVM_SYMLINK")?;
    let path = env::var_os("PATH")?;
    replacement(Path::new(&home), Path::new(&link), &path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_matching_complete_installation_already_on_path_can_replace_a_missing_payload() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let first = home.join("v1.0.0");
        let second = home.join("v2.0.0");
        let other = home.join("custom");
        let script = r#""%dp0%\node_modules\@tencent-ai\codebuddy-code\bin\codebuddy" %*"#;
        for dir in [&first, &second, &other] {
            let package = dir.join(PACKAGE);
            fs::create_dir_all(package.join("bin")).unwrap();
            fs::write(dir.join("codebuddy.cmd"), script).unwrap();
            fs::write(dir.join("node.exe"), "metadata only").unwrap();
            fs::write(
                package.join("package.json"),
                r#"{"name":"@tencent-ai/codebuddy-code","bin":{"codebuddy":"./bin/codebuddy"}}"#,
            )
            .unwrap();
            if dir != &first {
                fs::write(package.join(ENTRY), "metadata only").unwrap();
            }
        }
        let select =
            |roots: &[&PathBuf]| replacement(home, &first, &env::join_paths(roots).unwrap());
        let selected = select(&[&first, &second]).unwrap();
        assert!(local_dir(&selected));
        assert_eq!(
            selected.canonicalize().unwrap(),
            second.canonicalize().unwrap().join("codebuddy.cmd")
        );
        assert!(select(&[&first]).is_none());
        assert!(select(&[&second, &first]).is_none());
        assert!(select(&[&first, &other, &second]).is_none());
        fs::write(first.join(PACKAGE).join(ENTRY), "primary").unwrap();
        assert!(select(&[&first, &second]).is_none());
    }

    #[test]
    fn a_different_program_or_an_unverified_package_stops_discovery() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let first = home.join("v1.0.0");
        let second = home.join("v2.0.0");
        let script = r#""%dp0%\node_modules\@tencent-ai\codebuddy-code\bin\codebuddy" %*"#;
        let path = env::join_paths([&first, &second]).unwrap();
        fs::create_dir(&first).unwrap();
        fs::create_dir_all(second.join(PACKAGE).join("bin")).unwrap();
        fs::write(first.join("codebuddy.cmd"), script).unwrap();
        fs::write(second.join("node.exe"), "metadata only").unwrap();
        let launcher = second.join("codebuddy.cmd");
        let entry = second.join(PACKAGE).join(ENTRY);
        let meta = second.join(PACKAGE).join("package.json");
        let valid = r#"{"name":"@tencent-ai/codebuddy-code","bin":{"codebuddy":"bin/codebuddy"}}"#;
        fs::write(&launcher, script).unwrap();
        fs::write(&entry, "metadata only").unwrap();
        fs::write(&meta, valid).unwrap();
        let select = || replacement(home, &first, &path);
        let check_valid = || {
            let chosen = select().expect("the known good installation must resolve");
            assert!(local_dir(&chosen));
            assert_eq!(
                chosen.canonicalize().unwrap(),
                launcher.canonicalize().unwrap()
            );
        };
        check_valid();

        fs::write(&launcher, format!("{script}\r\nrem changed")).unwrap();
        assert!(select().is_none());
        fs::write(&launcher, script).unwrap();
        check_valid();

        fs::remove_file(&entry).unwrap();
        assert!(select().is_none());
        fs::write(&entry, "metadata only").unwrap();
        check_valid();

        fs::remove_file(&meta).unwrap();
        assert!(select().is_none());
        fs::write(&meta, valid).unwrap();
        check_valid();
        for invalid in [
            "{",
            r#"{"name":"other","bin":{"codebuddy":"bin/codebuddy"}}"#,
            r#"{"name":"@tencent-ai/codebuddy-code","bin":{"codebuddy":"bin/other"}}"#,
        ] {
            fs::write(&meta, invalid).unwrap();
            assert!(select().is_none());
            fs::write(&meta, valid).unwrap();
            check_valid();
        }
        let native = first.join("codebuddy.exe");
        fs::write(&native, "metadata only").unwrap();
        assert!(select().is_none());
        fs::remove_file(native).unwrap();
        check_valid();
        assert!(replacement(Path::new("."), &first, &path).is_none());
    }
}
