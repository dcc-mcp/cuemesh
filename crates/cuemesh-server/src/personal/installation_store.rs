//! A missing installation list is empty. An unreadable list must never be replaced.
use serde::de::DeserializeOwned;
use std::{fs, io, path::Path};

pub(super) fn load<T: DeserializeOwned>(path: &Path) -> io::Result<Vec<T>> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| io::ErrorKind::InvalidData.into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_file_can_start_an_empty_store() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("installations.json");
        assert!(load::<String>(&path).unwrap().is_empty());
        assert!(load::<String>(tmp.path()).is_err());
        for invalid in [b"[".as_slice(), br#"["old",{}]"#] {
            fs::write(&path, invalid).unwrap();
            assert_eq!(
                load::<String>(&path).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert!(fs::read(&path).unwrap() == invalid);
        }
    }
}
