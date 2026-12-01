use super::*;
use rusqlite::OpenFlags;
use serde_json::json;

pub fn write_backup_metadata(path: &Path, id: &str, manifest: &Value) -> Result<(), PersistError> {
    let connection =
        rusqlite::Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS cuemesh_backup (
            singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
            id TEXT NOT NULL, created_at TEXT NOT NULL, format INTEGER NOT NULL, manifests TEXT NOT NULL
        );",
    )?;
    connection.execute(
        "INSERT OR REPLACE INTO cuemesh_backup VALUES (1, ?1, ?2, 1, ?3)",
        params![id, now(), manifest.to_string()],
    )?;
    Ok(())
}

pub fn read_backup(path: &Path, integrity: bool) -> Result<(Value, Value), PersistError> {
    let connection = rusqlite::Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.execute_batch("PRAGMA trusted_schema = OFF;")?;
    if integrity {
        let check: String = connection.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        if check != "ok" {
            return Err(PersistError::Conflict("backup integrity check failed"));
        }
    }
    let (id, created_at, format, manifests): (String, String, i64, String) = connection.query_row(
        "SELECT id, created_at, format, manifests FROM cuemesh_backup WHERE singleton = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    if format != 1 {
        return Err(PersistError::Conflict("unsupported backup format"));
    }
    Ok((
        json!({"id": id, "created_at": created_at, "format": format, "bytes": std::fs::metadata(path)?.len()}),
        serde_json::from_str(&manifests)?,
    ))
}
