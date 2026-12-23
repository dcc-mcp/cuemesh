use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// The discovery record at `CUEMESH_HOME/run/cuemesh.endpoint.json`.
///
/// Fields are only ever added; readers must ignore fields they do not know.
/// The record never contains credentials.
#[derive(Deserialize, Serialize)]
pub struct Endpoint {
    pub product: String,
    pub pid: u32,
    /// Identifies one server lifetime, even when the OS recycles a PID or port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub mode: String,
    pub bind: SocketAddr,
    pub token_required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    /// Version of the local graceful takeover marker protocol understood by
    /// this daemon. Missing means a legacy peer that must be stopped manually.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_api_version: Option<String>,
}

impl Endpoint {
    /// Whether this record describes a live CueMesh process.
    pub fn is_live(&self) -> bool {
        self.product == "CueMesh" && cuemesh_lifecycle::is_alive(self.pid)
    }
}

/// The published record of this process, withdrawn when dropped.
pub struct Publication {
    path: PathBuf,
}

impl Drop for Publication {
    fn drop(&mut self) {
        withdraw(&self.path, std::process::id());
    }
}

pub fn publish(
    path: &Path,
    instance_id: &str,
    bind: SocketAddr,
    mode: &str,
    token_required: bool,
    owner_pid: Option<u32>,
) -> io::Result<Publication> {
    let entry = Endpoint {
        product: "CueMesh".into(),
        pid: std::process::id(),
        instance_id: Some(instance_id.to_owned()),
        mode: mode.into(),
        bind,
        token_required,
        supervisor_pid: std::env::var("CUEMESH_SUPERVISOR_PID")
            .ok()
            .and_then(|pid| pid.parse().ok()),
        owner_pid,
        api_version: Some("v1".into()),
        version: Some(env!("CARGO_PKG_VERSION").into()),
        started_at: Some(chrono::Utc::now().to_rfc3339()),
        takeover_api_version: (crate::takeover::supervised_locally(mode, bind, owner_pid)
            && std::env::var_os("CUEMESH_DAEMON_SCOPE").is_some())
            .then(|| crate::takeover::TAKEOVER_API_VERSION.into()),
    };
    write_private_json(path, &entry)?;
    Ok(Publication {
        path: path.to_owned(),
    })
}

pub fn read(path: &Path) -> Option<Endpoint> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// Remove the record at `path` if it was published by `pid`.
pub fn withdraw(path: &Path, pid: u32) {
    if read(path).is_some_and(|entry| entry.pid == pid) {
        let _ = std::fs::remove_file(path);
    }
}

/// Remove the record at `path` if its publisher is no longer running.
pub fn withdraw_stale(path: &Path) {
    if let Some(entry) = read(path).filter(|entry| !entry.is_live()) {
        withdraw(path, entry.pid);
    }
}

pub fn write_private_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    restrict(file.path())?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.persist(path).map_err(|error| error.error)?;
    Ok(())
}

#[cfg(unix)]
pub(crate) fn restrict(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

/// Read the DACL-bearing self-relative security descriptor of `path`.
#[cfg(windows)]
pub(crate) fn file_dacl_descriptor(path: &Path) -> io::Result<Vec<u8>> {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::null_mut;
    use windows_sys::Win32::Security::{GetFileSecurityW, DACL_SECURITY_INFORMATION};

    let wide: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    let mut needed = 0u32;
    let ok = unsafe {
        GetFileSecurityW(
            wide.as_ptr(),
            DACL_SECURITY_INFORMATION,
            null_mut(),
            0,
            &mut needed,
        )
    };
    if ok == 0 && io::Error::last_os_error().raw_os_error() != Some(122) {
        // 122 = ERROR_INSUFFICIENT_BUFFER, expected from the size probe.
        return Err(io::Error::last_os_error());
    }
    if needed == 0 {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "file has no security descriptor",
        ));
    }
    let mut buffer = vec![0u8; needed as usize];
    let ok = unsafe {
        GetFileSecurityW(
            wide.as_ptr(),
            DACL_SECURITY_INFORMATION,
            buffer.as_mut_ptr() as *mut _,
            needed,
            &mut needed,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    buffer.truncate(needed as usize);
    Ok(buffer)
}

/// Apply a self-relative security descriptor's DACL to `path`.
#[cfg(windows)]
pub(crate) fn set_file_dacl(path: &Path, descriptor: &[u8]) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Security::{SetFileSecurityW, DACL_SECURITY_INFORMATION};

    let wide: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    let ok = unsafe {
        SetFileSecurityW(
            wide.as_ptr(),
            DACL_SECURITY_INFORMATION,
            descriptor.as_ptr() as *mut _,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Copy `from`'s DACL to `to`, preserving every account that can access `from`.
#[cfg(windows)]
pub(crate) fn copy_file_dacl(from: &Path, to: &Path) -> io::Result<()> {
    let descriptor = file_dacl_descriptor(from)?;
    set_file_dacl(to, &descriptor)
}

#[cfg(windows)]
pub(crate) fn restrict(path: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::null_mut;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW;
    use windows_sys::Win32::Security::{
        SetFileSecurityW, DACL_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION,
    };

    let security: Vec<_> = "D:P(A;;FA;;;OW)".encode_utf16().chain([0]).collect();
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    let mut descriptor = null_mut();
    // SDDL grants access to the file owner only, with a protected DACL.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            security.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let result = if SetFileSecurityW(
            path.as_ptr(),
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            descriptor,
        ) == 0
        {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        };
        LocalFree(descriptor);
        result
    }
}

#[cfg(all(test, windows))]
mod security_tests {
    use super::*;
    use std::fs;
    use std::os::windows::ffi::OsStrExt;

    #[test]
    fn copy_file_dacl_preserves_the_source_descriptor() {
        let tmp = tempfile::tempdir().unwrap();
        let active = tmp.path().join("active.exe");
        let staged = tmp.path().join("staged.exe");
        fs::write(&active, b"installed").unwrap();
        fs::write(&staged, b"staged").unwrap();

        // Give the "active binary" a permissive DACL that includes Users,
        // simulating an existing shared installation other accounts can run.
        let sddl: Vec<_> = "D:(A;;FX;;;WD)".encode_utf16().chain([0]).collect();
        let mut descriptor = std::ptr::null_mut();
        assert_eq!(
            unsafe {
                windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    sddl.as_ptr(),
                    1,
                    &mut descriptor,
                    std::ptr::null_mut(),
                )
            },
            1
        );
        assert_eq!(
            unsafe {
                windows_sys::Win32::Security::SetFileSecurityW(
                    active.as_os_str().encode_wide().chain([0]).collect::<Vec<_>>().as_ptr(),
                    windows_sys::Win32::Security::DACL_SECURITY_INFORMATION,
                    descriptor,
                )
            },
            1
        );
        unsafe { windows_sys::Win32::Foundation::LocalFree(descriptor) };

        let before = file_dacl_descriptor(&active).unwrap();
        copy_file_dacl(&active, &staged).unwrap();
        let after = file_dacl_descriptor(&staged).unwrap();
        assert_eq!(before, after, "staged binary must keep the active binary's DACL");
    }
}
