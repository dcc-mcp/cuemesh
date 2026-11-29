use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::Path;

#[derive(Deserialize, Serialize)]
pub struct Endpoint {
    pub product: String,
    pub pid: u32,
    pub mode: String,
    pub bind: SocketAddr,
    pub token_required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supervisor_pid: Option<u32>,
}

pub fn publish(path: &Path, bind: SocketAddr, mode: &str, token_required: bool) -> io::Result<()> {
    let entry = Endpoint {
        product: "CueMesh".into(),
        pid: std::process::id(),
        mode: mode.into(),
        bind,
        token_required,
        supervisor_pid: std::env::var("CUEMESH_SUPERVISOR_PID")
            .ok()
            .and_then(|pid| pid.parse().ok()),
    };
    write_private_json(path, &entry)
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
