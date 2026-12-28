//! Walk the fixed local volume from the top down. Every component stays
//! pinned against writes and replacement until the bounded read finishes.
use super::LIMIT;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
use std::path::{Path, PathBuf};
use windows_sys::Win32::Storage::FileSystem::{
    GetDriveTypeW, GetFileInformationByHandle, GetFileType, GetFinalPathNameByHandleW,
    QueryDosDeviceW, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_HIDDEN,
    FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS, FILE_ATTRIBUTE_RECALL_ON_OPEN,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_SYSTEM, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_TYPE_DISK,
    VOLUME_NAME_NT,
};

fn component(name: &str) -> bool {
    if name.is_empty()
        || name.trim() != name
        || name.ends_with('.')
        || name.contains([':', '*', '?', '"', '<', '>', '|'])
        || name.chars().any(char::is_control)
    {
        return false;
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    !matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|suffix| {
            matches!(
                suffix,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    })
}

// Validate the original segments before Path normalizes separators and ".".
fn disk_path(raw: &str) -> Option<PathBuf> {
    let path = raw.replace('/', "\\");
    let bytes = path.as_bytes();
    if !bytes.first()?.is_ascii_alphabetic()
        || bytes.get(1..3)? != b":\\"
        || !path[3..].split('\\').all(component)
    {
        return None;
    }
    Some(path.into())
}

fn paths(workspace: &Path, supplied: &str) -> Option<(PathBuf, PathBuf)> {
    // canonicalize() adds this prefix to a trusted host path on Windows.
    // A request may only supply an ordinary absolute drive path.
    let raw = workspace.to_str()?;
    let root = disk_path(
        raw.strip_prefix(r"\\?\")
            .unwrap_or(raw)
            .trim_end_matches(['\\', '/']),
    )?;
    let target = disk_path(supplied)?;
    let relative = target.strip_prefix(&root).ok()?;
    let mut segments = relative.iter();
    let file = segments.next_back()?.to_str()?;
    if !super::report_name(file)
        || !super::public_name(root.file_name()?.to_str()?)
        || matches!(
            root.file_name()?.to_str()?.to_ascii_lowercase().as_str(),
            "temp" | "tmp"
        )
        || segments.any(|part| !part.to_str().is_some_and(super::public_name))
    {
        return None;
    }
    for broad in [std::env::temp_dir(), std::env::current_dir().ok()?] {
        let name = broad.to_str()?;
        let name = name
            .strip_prefix(r"\\?\")
            .unwrap_or(name)
            .replace('/', "\\");
        if Path::new(&name.to_ascii_lowercase()).starts_with(root.to_str()?.to_ascii_lowercase()) {
            return None;
        }
    }
    Some((root, target))
}

// GetDriveType alone can accept a SUBST alias. Require a real disk device
// and compare its NT path with the normalized name of every opened handle.
fn volume(path: &Path) -> Option<String> {
    let letter = u16::from(*path.to_str()?.as_bytes().first()?);
    let drive = [letter, b':' as u16, 0];
    let mut buffer = [0_u16; 512];
    // SAFETY: drive is terminated and the buffer length is in UTF-16 units.
    if unsafe { QueryDosDeviceW(drive.as_ptr(), buffer.as_mut_ptr(), buffer.len() as u32) } == 0 {
        return None;
    }
    let device = String::from_utf16(&buffer[..buffer.iter().position(|c| *c == 0)?]).ok()?;
    let number = device.strip_prefix(r"\Device\HarddiskVolume")?;
    let root = [letter, b':' as u16, b'\\' as u16, 0];
    const DRIVE_FIXED: u32 = 3;
    // SAFETY: root is a terminated drive root, validated above.
    if number.is_empty()
        || !number.bytes().all(|b| b.is_ascii_digit())
        || unsafe { GetDriveTypeW(root.as_ptr()) } != DRIVE_FIXED
    {
        return None;
    }
    Some(device)
}

fn verify(file: &File, path: &Path, device: &str, directory: bool, inside: bool) -> Option<u64> {
    let handle = file.as_raw_handle();
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the borrowed file owns the handle and info is writable.
    if unsafe {
        GetFileType(handle) != FILE_TYPE_DISK || GetFileInformationByHandle(handle, &mut info) == 0
    } {
        return None;
    }
    let attributes = info.dwFileAttributes;
    if (attributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || attributes
            & (FILE_ATTRIBUTE_REPARSE_POINT
                | FILE_ATTRIBUTE_OFFLINE
                | FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS
                | FILE_ATTRIBUTE_RECALL_ON_OPEN)
            != 0
        || (inside && attributes & (FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_SYSTEM) != 0)
        || (!directory && info.nNumberOfLinks != 1)
        || (info.nFileIndexHigh == 0 && info.nFileIndexLow == 0)
    {
        return None;
    }
    let expected = format!("{device}{}", path.to_str()?.get(2..)?);
    let mut buffer = vec![0_u16; expected.encode_utf16().count() + 2];
    // SAFETY: the handle remains live and the buffer covers the supplied length.
    let len = unsafe {
        GetFinalPathNameByHandleW(
            handle,
            buffer.as_mut_ptr(),
            buffer.len() as u32,
            VOLUME_NAME_NT,
        )
    } as usize;
    if len == 0 || len >= buffer.len() {
        return None;
    }
    let actual = String::from_utf16(&buffer[..len]).ok()?;
    if !actual
        .trim_end_matches('\\')
        .eq_ignore_ascii_case(expected.trim_end_matches('\\'))
    {
        return None;
    }
    Some((u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow))
}

fn pin(path: &Path, directory: bool) -> Option<File> {
    let flags = if directory {
        FILE_FLAG_BACKUP_SEMANTICS
    } else {
        0
    };
    OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(flags | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OPEN_NO_RECALL)
        .open(path)
        .ok()
}

struct Report {
    file: File,
    _parents: Vec<File>,
    target: PathBuf,
    device: String,
    size: u64,
}

impl Report {
    fn open(workspace: &Path, supplied: &str) -> Option<Self> {
        let (root, target) = paths(workspace, supplied)?;
        let device = volume(&root)?;
        let ancestors: Vec<_> = target.parent()?.ancestors().collect();
        let mut parents = Vec::with_capacity(ancestors.len());
        for path in ancestors.into_iter().rev() {
            let dir = pin(path, true)?;
            verify(&dir, path, &device, true, path.starts_with(&root))?;
            parents.push(dir);
        }
        let file = pin(&target, false)?;
        let size = verify(&file, &target, &device, false, true)?;
        if !(1..=LIMIT).contains(&size) {
            return None;
        }
        Some(Self {
            file,
            _parents: parents,
            target,
            device,
            size,
        })
    }

    fn bytes(self) -> Option<Vec<u8>> {
        let mut bytes = Vec::with_capacity(self.size as usize + 1);
        (&self.file).take(LIMIT + 1).read_to_end(&mut bytes).ok()?;
        if bytes.len() as u64 != self.size
            || verify(&self.file, &self.target, &self.device, false, true)? != self.size
        {
            return None;
        }
        Some(bytes)
    }
}

pub(super) fn read(workspace: &Path, supplied: &str) -> Option<Vec<u8>> {
    Report::open(workspace, supplied)?.bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    #[test]
    fn pinned_report_blocks_replacement_and_releases_after_read() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("workspace");
        let parent = root.join("reports");
        let file = parent.join("report.html");
        fs::create_dir_all(&parent).unwrap();
        fs::write(&file, b"original").unwrap();
        let pinned = Report::open(&root, file.to_str().unwrap()).expect("pinned report");
        let moved = root.join("moved");
        assert!(fs::rename(&parent, &moved).is_err());
        assert!(fs::rename(&file, parent.join("other.html")).is_err());
        assert!(OpenOptions::new().write(true).open(&file).is_err());
        assert_eq!(pinned.bytes().unwrap(), b"original");
        fs::write(&file, b"replacement").unwrap();
        fs::rename(&parent, &moved).unwrap();
    }

    #[test]
    fn hidden_attributes_and_ambient_roots_are_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("workspace");
        fs::create_dir(&root).unwrap();
        let file = root.join("ordinary.html");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .attributes(FILE_ATTRIBUTE_HIDDEN)
            .open(&file)
            .unwrap()
            .write_all(b"hidden")
            .unwrap();
        assert!(Report::open(&root, file.to_str().unwrap()).is_none());
        for broad in [std::env::temp_dir(), std::env::current_dir().unwrap()] {
            assert!(paths(&broad, broad.join("ordinary.html").to_str().unwrap()).is_none());
        }
    }
}
