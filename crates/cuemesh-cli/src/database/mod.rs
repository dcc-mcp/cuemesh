use crate::failure::Failure;
use cuemesh_persist::{PostgresStore, SqliteStore, Store};
use std::path::PathBuf;
use std::sync::Arc;

/// A database target parsed from `--database` or `CUEMESH_DATABASE_URL`.
pub enum Database {
    Postgres(String),
    Sqlite(PathBuf),
}

impl Database {
    pub fn parse(value: &str) -> Result<Self, String> {
        if let Some((scheme, _)) = value.split_once("://") {
            if scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql")
            {
                return Ok(Self::Postgres(value.to_owned()));
            }
            if scheme.eq_ignore_ascii_case("sqlite") {
                let path = &value[scheme.len() + 3..];
                if path.trim().is_empty() {
                    return Err("sqlite database URL must include a file path".into());
                }
                return Ok(Self::Sqlite(PathBuf::from(path)));
            }
            return Err("unsupported database URL scheme; use sqlite:// or postgresql://".into());
        }
        if value.trim().is_empty() {
            return Err("database path must not be empty".into());
        }
        Ok(Self::Sqlite(PathBuf::from(value)))
    }

    /// A description that never contains credentials.
    pub fn label(&self) -> String {
        match self {
            Self::Postgres(_) => "postgresql".into(),
            Self::Sqlite(path) => path.to_string_lossy().into_owned(),
        }
    }

    pub async fn open(&self) -> Result<Arc<dyn Store>, Failure> {
        match self {
            Self::Postgres(url) => {
                let pool_size = match std::env::var("CUEMESH_POSTGRES_POOL_SIZE") {
                    Ok(value) => value.parse().map_err(|_| {
                        Failure::configuration(
                            "CUEMESH_POSTGRES_POOL_SIZE must be a positive integer",
                        )
                    })?,
                    Err(std::env::VarError::NotPresent) => PostgresStore::DEFAULT_POOL_SIZE,
                    Err(std::env::VarError::NotUnicode(_)) => {
                        return Err(Failure::configuration(
                            "CUEMESH_POSTGRES_POOL_SIZE must be a positive integer",
                        ));
                    }
                };
                let store = PostgresStore::open_with_pool_size(url, pool_size)
                    .await
                    .map_err(Failure::runtime)?;
                Ok(Arc::new(store))
            }
            Self::Sqlite(path) => Ok(Arc::new(SqliteStore::open(path).map_err(Failure::runtime)?)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Database;

    #[test]
    fn targets_are_parsed_without_exposing_credentials() {
        let postgres = Database::parse("postgresql://user:secret@db/cuemesh").unwrap();
        assert_eq!(postgres.label(), "postgresql");
        assert!(matches!(
            Database::parse("sqlite://data/cuemesh.db"),
            Ok(Database::Sqlite(_))
        ));
        assert!(matches!(
            Database::parse("data/cuemesh.db"),
            Ok(Database::Sqlite(_))
        ));
        assert!(Database::parse("sqlite://").is_err());
        assert!(Database::parse("mysql://db").is_err());
        assert!(Database::parse(" ").is_err());
    }
}
