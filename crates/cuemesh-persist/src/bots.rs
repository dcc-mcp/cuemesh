use super::*;
use chrono::{Datelike, NaiveTime, TimeZone};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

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
    #[serde(
        default,
        alias = "ignoreRateLimitHold",
        skip_serializing_if = "Option::is_none"
    )]
    pub ignore_rate_limit_hold: Option<bool>,
    /// Ordered runtime fallback IDs for runs dispatched by this bot.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_runtime_fallback"
    )]
    pub runtime_fallback: Option<Vec<String>>,
}

fn deserialize_runtime_fallback<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PolicyObject {
        #[serde(default)]
        runtimes: Vec<String>,
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RawFallback {
        List(Vec<String>),
        Object(PolicyObject),
    }

    Ok(
        Option::<RawFallback>::deserialize(deserializer)?.map(|raw| match raw {
            RawFallback::List(runtimes) => runtimes,
            RawFallback::Object(obj) => obj.runtimes,
        }),
    )
}

#[derive(Clone, Serialize)]
pub struct Bot {
    pub id: String,
    pub revision: i64,
    pub config: BotConfig,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_seconds: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_at_unix: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calendar: Option<CalendarSchedule>,
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarSchedule {
    timezone: Tz,
    local_time: NaiveTime,
    weekdays: BTreeSet<u32>,
}

impl CalendarSchedule {
    fn next(&self, after: i64) -> Option<i64> {
        if self.weekdays.is_empty() || self.weekdays.iter().any(|day| !(1..=7).contains(day)) {
            return None;
        }
        let date = self.timezone.timestamp_opt(after, 0).single()?.date_naive();
        // A weekly occurrence can be skipped when its local time does not exist.
        (0..=14).find_map(|offset| {
            let date = date.checked_add_days(chrono::Days::new(offset))?;
            if !self.weekdays.contains(&date.weekday().number_from_monday()) {
                return None;
            }
            let next = self
                .timezone
                .from_local_datetime(&date.and_time(self.local_time))
                .earliest()?
                .timestamp();
            (next > after).then_some(next)
        })
    }
}

impl ScheduleConfig {
    pub fn first_run(&self, now: i64) -> Option<i64> {
        match (&self.calendar, self.interval_seconds, self.start_at_unix) {
            (Some(calendar), None, None) => calendar.next(now),
            (None, Some(interval), Some(start))
                if (5..=31_536_000).contains(&interval)
                    && (1..=253_402_300_799).contains(&start) =>
            {
                Some(start)
            }
            _ => None,
        }
    }

    pub fn next_run_after(&self, at: i64, due: i64) -> Option<i64> {
        if let Some(calendar) = &self.calendar {
            return calendar.next(at);
        }
        let interval = self.interval_seconds.filter(|interval| *interval > 0)?;
        Some(at - (at - due) % interval + interval)
    }
}

#[derive(Clone, Serialize)]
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
    next_run_at, last_run_id, last_error, calendar_json";

pub(super) fn migrate(connection: &rusqlite::Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS bots (
            id TEXT PRIMARY KEY, revision INTEGER NOT NULL, config TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS bot_schedules (
            id TEXT NOT NULL, bot_id TEXT NOT NULL REFERENCES bots(id), revision INTEGER NOT NULL,
            interval_seconds INTEGER NOT NULL, start_at INTEGER NOT NULL, enabled INTEGER NOT NULL,
            next_run_at INTEGER NOT NULL, last_run_id TEXT, last_error TEXT, calendar_json TEXT,
            PRIMARY KEY (bot_id, id)
        );
        CREATE INDEX IF NOT EXISTS bot_schedules_due ON bot_schedules(enabled, next_run_at);",
    )?;
    let has_calendar = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('bot_schedules') WHERE name='calendar_json')",
        params![],
        |row| row.get::<_, bool>(0),
    )?;
    if !has_calendar {
        connection.execute(
            "ALTER TABLE bot_schedules ADD COLUMN calendar_json TEXT",
            params![],
        )?;
    }
    Ok(())
}

fn bot_from_row(row: &db::Row<'_, '_>) -> rusqlite::Result<Bot> {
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
        .query_map(params![], bot_from_row)?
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

fn schedule_from_row(row: &db::Row<'_, '_>) -> rusqlite::Result<BotSchedule> {
    let calendar: Option<Value> = row.get(9)?;
    let calendar = calendar
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                9,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    Ok(BotSchedule {
        id: row.get(0)?,
        bot_id: row.get(1)?,
        revision: row.get(2)?,
        config: ScheduleConfig {
            interval_seconds: if calendar.is_none() {
                Some(row.get(3)?)
            } else {
                None
            },
            start_at_unix: if calendar.is_none() {
                Some(row.get(4)?)
            } else {
                None
            },
            calendar,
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
    let calendar = config
        .calendar
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let interval = config.interval_seconds.unwrap_or_default();
    let start = config.start_at_unix.unwrap_or_default();
    let changed = if schedule.revision == 0 {
        transaction.execute(
            "INSERT INTO bot_schedules(id, bot_id, revision, interval_seconds, start_at, enabled, next_run_at, calendar_json)
             VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6, ?7) ON CONFLICT(bot_id, id) DO NOTHING",
            params![schedule.id, schedule.bot_id, interval, start, config.enabled, schedule.next_run_at_unix, calendar],
        )?
    } else {
        transaction.execute(
            "UPDATE bot_schedules SET revision=revision+1,
             next_run_at=CASE WHEN interval_seconds=?3 AND start_at=?4 AND calendar_json IS NOT DISTINCT FROM ?7 THEN next_run_at ELSE ?6 END,
             interval_seconds=?3, start_at=?4, enabled=?5, calendar_json=?7
             WHERE id=?1 AND bot_id=?2 AND revision=?8",
            params![schedule.id, schedule.bot_id, interval, start, config.enabled, schedule.next_run_at_unix, calendar, schedule.revision],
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
          SELECT id FROM bots WHERE CAST(json_extract(config, '$.enabled') AS TEXT) IN ('1', 'true'))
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
           AND EXISTS(SELECT 1 FROM bots WHERE id=?3 AND revision=?7 AND CAST(json_extract(config,'$.enabled') AS TEXT) IN ('1', 'true'))",
        params![next_run, task.as_ref().err(), bot.id, schedule.id, schedule.revision, schedule.next_run_at_unix,
            bot.revision],
    )?;
    if let (1, Ok(task)) = (changed, task) {
        let busy = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM bot_schedules s JOIN tasks t ON t.id=s.last_run_id
             WHERE s.bot_id=?1 AND s.id=?2 AND t.status IN ('queued','running','retry_wait','cancel_requested'))",
            params![bot.id, schedule.id], |row| row.get::<bool>(0),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn unix(value: &str) -> i64 {
        chrono::DateTime::parse_from_rfc3339(value)
            .unwrap()
            .timestamp()
    }

    fn new_york_sunday(time: &str) -> ScheduleConfig {
        serde_json::from_value(serde_json::json!({
            "calendar": {"timezone":"America/New_York", "local_time":time, "weekdays":[7]},
            "enabled":true
        }))
        .unwrap()
    }

    #[test]
    fn skips_nonexistent_local_time_and_uses_the_earlier_repeated_time() {
        let spring = new_york_sunday("02:30:00");
        assert_eq!(
            spring.first_run(unix("2026-03-08T00:00:00Z")),
            Some(unix("2026-03-15T06:30:00Z"))
        );
        let autumn = new_york_sunday("01:30:00");
        let first = unix("2026-11-01T05:30:00Z");
        assert_eq!(autumn.first_run(first - 1), Some(first));
        assert_eq!(
            autumn.next_run_after(first, first),
            Some(unix("2026-11-08T06:30:00Z"))
        );
    }
}
