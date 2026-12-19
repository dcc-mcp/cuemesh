use crate::{db::Connection, PersistError};
use chrono::{DateTime, Utc};
use rusqlite::params;

/// Preserve every immutable public field. Derive the newly introduced observed
/// time from the historical timestamp, parsing offsets and truncating to ms
/// exactly (SQLite's date functions round fractions near a second boundary).
/// A malformed legacy timestamp has no recoverable instant: observe it at upgrade.
fn backfill(db: &Connection) -> Result<(), PersistError> {
    let upgrade_ms = Utc::now().timestamp_millis();
    let mut after = 0_i64;
    loop {
        let batch: Vec<(i64, String)> = db.prepare("SELECT seq,created_at FROM feed_entries WHERE seq>?1 AND observed_ms IS NULL ORDER BY seq LIMIT 256")?
            .query_map([after], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_,_>>()?;
        if batch.is_empty() {
            return Ok(());
        }
        for (seq, at) in batch {
            let ms = DateTime::parse_from_rfc3339(&at).map_or(upgrade_ms, |d| d.timestamp_millis());
            db.execute(
                "UPDATE feed_entries SET observed_ms=?1 WHERE seq=?2",
                params![ms, seq],
            )?;
            after = seq;
        }
    }
}

pub(super) fn postgres(tx: &Connection) -> Result<(), PersistError> {
    tx.execute_batch(
        "ALTER TABLE feed_entries ADD COLUMN style TEXT, ADD COLUMN observed_ms BIGINT",
    )?;
    backfill(tx)?;
    tx.execute_batch("ALTER TABLE feed_entries ALTER COLUMN observed_ms SET NOT NULL, ALTER COLUMN observed_ms SET DEFAULT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")?;
    Ok(())
}

/// A current schema alone does not guarantee the subscription clock survived
/// a restore. Never allocate a revision already held by an existing consumer.
pub(super) fn sqlite(db: &Connection) -> Result<(), PersistError> {
    let ready: bool = db.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM feed_subscription_clock
            WHERE singleton=1 AND revision >=
                (SELECT COALESCE(MAX(revision), 0) FROM feed_subscriptions)
        )",
        params![],
        |row| row.get(0),
    )?;
    if !ready {
        return Err(PersistError::Conflict(
            "SQLite subscription revision clock is missing or behind stored subscriptions",
        ));
    }
    Ok(())
}

pub(super) fn upgrade_sqlite(tx: &Connection) -> Result<(), PersistError> {
    let present: i64 = tx.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('feed_entries') WHERE name='observed_ms'",
        params![],
        |r| r.get(0),
    )?;
    if present == 0 {
        tx.execute_batch("ALTER TABLE feed_entries ADD COLUMN style TEXT; ALTER TABLE feed_entries ADD COLUMN observed_ms BIGINT;")?;
        backfill(tx)?;
        // Older clients can still append during rolling upgrades. SQLite forbids
        // nonconstant defaults on an added column, so supply ingestion time here.
        tx.execute_batch("CREATE TRIGGER feed_observe_legacy_insert AFTER INSERT ON feed_entries WHEN NEW.observed_ms IS NULL BEGIN UPDATE feed_entries SET observed_ms=CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER) WHERE seq=NEW.seq; END")?;
    }
    tx.execute_batch(include_str!("subscriptions.sql"))?;
    sqlite(tx)
}
