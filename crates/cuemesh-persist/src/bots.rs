use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BotConfig {
    pub name: String,
    pub agent_id: String,
    pub workflow_id: String,
    pub instance_id: String,
    #[serde(default)]
    pub input: BTreeMap<String, Value>,
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Serialize)]
pub struct Bot {
    pub id: String,
    pub revision: i64,
    pub config: BotConfig,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    pub interval_seconds: i64,
    pub start_at_unix: i64,
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Serialize)]
pub struct BotSchedule {
    pub id: String,
    pub bot_id: String,
    pub revision: i64,
    pub config: ScheduleConfig,
    pub next_run_at_unix: i64,
    pub last_run_id: Option<String>,
    pub last_error: Option<String>,
}

const SCHEDULE_COLUMNS: &str = "id, bot_id, revision, interval_seconds, start_at, enabled,
    next_run_at, last_run_id, last_error";

pub(super) fn migrate(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS bots (
            id TEXT PRIMARY KEY, revision INTEGER NOT NULL, config TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS bot_schedules (
            id TEXT NOT NULL, bot_id TEXT NOT NULL REFERENCES bots(id), revision INTEGER NOT NULL,
            interval_seconds INTEGER NOT NULL, start_at INTEGER NOT NULL, enabled INTEGER NOT NULL,
            next_run_at INTEGER NOT NULL, last_run_id TEXT, last_error TEXT, PRIMARY KEY (bot_id, id)
        );
        CREATE INDEX IF NOT EXISTS bot_schedules_due ON bot_schedules(enabled, next_run_at);",
    )
}

fn bot_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Bot> {
    let config: Value = row.get(2)?;
    Ok(Bot {
        id: row.get(0)?,
        revision: row.get(1)?,
        config: serde_json::from_value(config).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                2,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
    })
}

pub(super) fn list(connection: &Connection) -> Result<Vec<Bot>, PersistError> {
    let mut statement = connection.prepare("SELECT id, revision, config FROM bots ORDER BY id")?;
    let rows = statement
        .query_map([], bot_from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn get(connection: &Connection, id: &str) -> Result<Bot, PersistError> {
    connection
        .query_row(
            "SELECT id, revision, config FROM bots WHERE id=?1",
            [id],
            bot_from_row,
        )
        .optional()?
        .ok_or_else(|| PersistError::NotFound(id.into()))
}

pub(super) fn save(connection: &mut Connection, bot: &Bot) -> Result<Bot, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let config = serde_json::to_string(&bot.config)?;
    let changed = if bot.revision == 0 {
        transaction.execute(
            "INSERT INTO bots(id, revision, config) VALUES (?1, 1, ?2)
            ON CONFLICT(id) DO NOTHING",
            params![bot.id, config],
        )?
    } else {
        transaction.execute(
            "UPDATE bots SET revision=revision+1, config=?2 WHERE id=?1 AND revision=?3",
            params![bot.id, config, bot.revision],
        )?
    };
    if changed == 0 {
        return Err(PersistError::StaleRevision);
    }
    let saved = get(&transaction, &bot.id)?;
    transaction.commit()?;
    Ok(saved)
}

fn schedule_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<BotSchedule> {
    Ok(BotSchedule {
        id: row.get(0)?,
        bot_id: row.get(1)?,
        revision: row.get(2)?,
        config: ScheduleConfig {
            interval_seconds: row.get(3)?,
            start_at_unix: row.get(4)?,
            enabled: row.get(5)?,
        },
        next_run_at_unix: row.get(6)?,
        last_run_id: row.get(7)?,
        last_error: row.get(8)?,
    })
}

pub(super) fn schedules(
    connection: &Connection,
    bot_id: &str,
) -> Result<Vec<BotSchedule>, PersistError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {SCHEDULE_COLUMNS} FROM bot_schedules
        WHERE bot_id=?1 ORDER BY id"
    ))?;
    let rows = statement
        .query_map([bot_id], schedule_from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn save_schedule(
    connection: &mut Connection,
    schedule: &BotSchedule,
) -> Result<BotSchedule, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    get(&transaction, &schedule.bot_id)?;
    let config = &schedule.config;
    let changed = if schedule.revision == 0 {
        transaction.execute("INSERT INTO bot_schedules(id, bot_id, revision, interval_seconds, start_at, enabled, next_run_at)
            VALUES (?1, ?2, 1, ?3, ?4, ?5, ?4) ON CONFLICT(bot_id, id) DO NOTHING",
            params![schedule.id, schedule.bot_id, config.interval_seconds, config.start_at_unix, config.enabled])?
    } else {
        transaction.execute(
            "UPDATE bot_schedules SET revision=revision+1,
            next_run_at=CASE WHEN interval_seconds=?3 AND start_at=?4 THEN next_run_at ELSE ?4 END,
            interval_seconds=?3, start_at=?4, enabled=?5 WHERE id=?1 AND bot_id=?2 AND revision=?6",
            params![
                schedule.id,
                schedule.bot_id,
                config.interval_seconds,
                config.start_at_unix,
                config.enabled,
                schedule.revision
            ],
        )?
    };
    if changed == 0 {
        return Err(PersistError::StaleRevision);
    }
    let saved = transaction.query_row(
        &format!("SELECT {SCHEDULE_COLUMNS} FROM bot_schedules WHERE bot_id=?1 AND id=?2"),
        params![schedule.bot_id, schedule.id],
        schedule_from_row,
    )?;
    transaction.commit()?;
    Ok(saved)
}

pub(super) fn due(
    connection: &Connection,
    at: i64,
) -> Result<Vec<(Bot, BotSchedule)>, PersistError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {SCHEDULE_COLUMNS} FROM bot_schedules
        WHERE enabled=1 AND next_run_at<=?1 AND bot_id IN (
          SELECT id FROM bots WHERE json_extract(config, '$.enabled')=1)
        ORDER BY next_run_at, bot_id, id LIMIT 20"
    ))?;
    let schedules = statement
        .query_map([at], schedule_from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    schedules
        .into_iter()
        .map(|schedule| Ok((get(connection, &schedule.bot_id)?, schedule)))
        .collect()
}

pub(super) fn dispatch(
    connection: &mut Connection,
    bot: &Bot,
    schedule: &BotSchedule,
    next_run: i64,
    task: Result<&TaskRecord, &str>,
) -> Result<(), PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = transaction.execute(
        "UPDATE bot_schedules SET next_run_at=?1, last_error=?2
         WHERE bot_id=?3 AND id=?4 AND revision=?5 AND next_run_at=?6 AND enabled=1
           AND EXISTS(SELECT 1 FROM bots WHERE id=?3 AND revision=?7 AND json_extract(config,'$.enabled')=1)",
        params![next_run, task.as_ref().err(), bot.id, schedule.id, schedule.revision, schedule.next_run_at_unix,
            bot.revision],
    )?;
    if let (1, Ok(task)) = (changed, task) {
        let busy = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM bot_schedules s JOIN tasks t ON t.id=s.last_run_id
             WHERE s.bot_id=?1 AND s.id=?2 AND t.status IN ('queued','running','retry_wait','cancel_requested'))",
            params![bot.id, schedule.id], |row| row.get::<_, bool>(0),
        )?;
        if !busy {
            turns::insert_task(&transaction, task)?;
            transaction.execute(
                "UPDATE bot_schedules SET last_run_id=?3 WHERE bot_id=?1 AND id=?2",
                params![bot.id, schedule.id, task.id],
            )?;
        }
    }
    transaction.commit()?;
    Ok(())
}
