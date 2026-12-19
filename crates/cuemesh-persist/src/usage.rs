//! Account-local accounting. Counters, attribution and sync capture commit together.
#[cfg(test)]
mod tests;
use super::{db, insert_counters, Connection, PersistError, UsageRecord};
use cuemesh_core::usage::*;
use db::OptionalExtension;
use rusqlite::{params, ToSql};
use std::collections::BTreeMap;

fn utc(value: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|t| {
            t.to_utc()
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        })
        .unwrap_or_default()
}

// Run once in the schema transaction. Preserve original timestamps for sync,
// normalizing offsets and variable fractions only in the indexed sort key.
pub(super) fn backfill(db: &Connection) -> Result<(), PersistError> {
    let mut last = String::new();
    loop {
        let batch = db
            .prepare("SELECT id,created_at FROM usage_records WHERE id>?1 ORDER BY id LIMIT 256")?
            .query_map([&last], |r| Ok((r.get::<String>(0)?, r.get::<String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        if batch.is_empty() {
            break;
        }
        for (id, created_at) in batch {
            db.execute(
                "INSERT INTO usage_details(usage_id,at_utc,origin) VALUES(?1,?2,'legacy')",
                params![id, utc(&created_at)],
            )?;
            last = id;
        }
    }
    Ok(())
}

pub(super) fn legacy(
    db: &Connection,
    record: &UsageRecord,
    origin: &str,
) -> Result<(), PersistError> {
    let details = UsageDetails {
        origin: origin.into(),
        outcome: if origin == "runtime" {
            "success"
        } else {
            "unknown"
        }
        .into(),
        token_basis: match record.measurement.tokens {
            "" => "unknown",
            basis => basis,
        }
        .into(),
        cost_known: record.measurement.cost_known || record.cost_micros > 0,
        ..Default::default()
    };
    insert(db, record, &details)
}

fn insert(db: &Connection, record: &UsageRecord, d: &UsageDetails) -> Result<(), PersistError> {
    let gateway_session = if d.origin == "gateway" {
        let mut local = record.clone();
        local.session_id = None;
        insert_counters(db, &local)?;
        record.session_id.as_deref()
    } else {
        insert_counters(db, record)?;
        None
    };
    db.execute("INSERT INTO usage_details(usage_id,at_utc,origin,outcome,token_basis,cost_known,latency_ms,app,tenant,workspace,route,service,gateway_session,run_id)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
        params![record.id,utc(&record.created_at),d.origin,d.outcome,d.token_basis,i64::from(d.cost_known),d.latency_ms,d.app,d.tenant,d.workspace,d.route,d.service,gateway_session,d.run_id])?;
    Ok(())
}

const TABLES:&str="usage_details d JOIN usage_records u ON u.id=d.usage_id LEFT JOIN run_usage r ON r.usage_id=d.usage_id";
const COLUMNS:&str="u.id,COALESCE(d.gateway_session,u.session_id),u.agent_id,u.provider,u.model,u.source,u.input_tokens,u.output_tokens,u.input_bytes,u.output_bytes,u.cost_micros,u.created_at,
    d.app,d.tenant,d.workspace,d.route,d.service,COALESCE(d.run_id,r.run_id),d.origin,d.outcome,d.latency_ms,d.token_basis,d.cost_known";

fn entry(row: &db::Row<'_, '_>) -> rusqlite::Result<UsageEntry> {
    let details = UsageDetails {
        app: row.get(12)?,
        tenant: row.get(13)?,
        workspace: row.get(14)?,
        route: row.get(15)?,
        service: row.get(16)?,
        run_id: row.get(17)?,
        origin: row.get(18)?,
        outcome: row.get(19)?,
        latency_ms: row.get(20)?,
        token_basis: row.get(21)?,
        cost_known: row.get::<i64>(22)? != 0,
    };
    let record = UsageRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        agent_id: row.get(2)?,
        provider: row.get(3)?,
        model: row.get(4)?,
        source: row.get(5)?,
        input_tokens: row.get(6)?,
        output_tokens: row.get(7)?,
        input_bytes: row.get(8)?,
        output_bytes: row.get(9)?,
        cost_micros: row.get(10)?,
        created_at: row.get(11)?,
        measurement: Measurement {
            tokens: match details.token_basis.as_str() {
                "reported" => "reported",
                "estimated" => "estimated",
                "unavailable" => "unavailable",
                _ => "unknown",
            },
            cost_known: details.cost_known,
        },
    };
    Ok(UsageEntry { record, details })
}

// Compatibility for internal callers which explicitly request every record.
pub(super) fn list(db: &Connection) -> Result<Vec<UsageRecord>, PersistError> {
    let sql = format!("SELECT {COLUMNS} FROM {TABLES} ORDER BY d.at_utc DESC,d.usage_id DESC");
    Ok(db
        .prepare(&sql)?
        .query_map(params![], |r| entry(r).map(|e| e.record))?
        .collect::<Result<Vec<_>, _>>()?)
}

pub(super) fn record(
    db: &Connection,
    mut incoming: UsageEntry,
) -> Result<(UsageRecord, bool), PersistError> {
    let tx = db.begin(true)?;
    // UUID attempts are single-use. Idempotent external reports use a stable
    // key digest and compare every normalized field except server receipt time.
    if incoming.details.origin != "gateway" {
        let existing = tx
            .query_row(
                &format!("SELECT {COLUMNS} FROM {TABLES} WHERE u.id=?1"),
                [&incoming.record.id],
                entry,
            )
            .optional()?;
        if let Some(stored) = existing {
            incoming
                .record
                .created_at
                .clone_from(&stored.record.created_at);
            if serde_json::to_value(&stored)? != serde_json::to_value(&incoming)? {
                return Err(PersistError::Conflict(
                    "usage key already recorded with different data",
                ));
            }
            tx.commit()?;
            return Ok((stored.record, false));
        }
    }
    insert(&tx, &incoming.record, &incoming.details)?;
    tx.commit()?;
    Ok((incoming.record, true))
}

const SUMS:&str="COUNT(*),
    CAST(COALESCE(SUM(u.input_tokens),0) AS BIGINT),CAST(COALESCE(SUM(u.output_tokens),0) AS BIGINT),
    CAST(COALESCE(SUM(u.input_bytes),0) AS BIGINT),CAST(COALESCE(SUM(u.output_bytes),0) AS BIGINT),
    CAST(COALESCE(SUM(u.cost_micros),0) AS BIGINT),COUNT(CASE WHEN d.cost_known=1 THEN 1 END),
    CAST(COALESCE(SUM(d.latency_ms),0) AS BIGINT),COUNT(d.latency_ms),
    COUNT(CASE WHEN d.outcome='error' THEN 1 END),COUNT(CASE WHEN d.outcome='cancelled' THEN 1 END)";

fn totals(r: &db::Row<'_, '_>) -> rusqlite::Result<UsageTotals> {
    let input_tokens: i64 = r.get(1)?;
    let output_tokens = r.get(2)?;
    let input_bytes: i64 = r.get(3)?;
    let output_bytes = r.get(4)?;
    Ok(UsageTotals {
        requests: r.get(0)?,
        input_tokens,
        output_tokens,
        total_tokens: input_tokens.saturating_add(output_tokens),
        input_bytes,
        output_bytes,
        total_bytes: input_bytes.saturating_add(output_bytes),
        cost_micros: r.get(5)?,
        cost_known_requests: r.get(6)?,
        latency_ms: r.get(7)?,
        timed_requests: r.get(8)?,
        errors: r.get(9)?,
        cancelled: r.get(10)?,
    })
}

fn dimension(f: &UsageFilter) -> Option<String> {
    let column = f.group_by.map(|g| match g {
        UsageGroup::Agent => "u.agent_id",
        UsageGroup::Provider => "u.provider",
        UsageGroup::Model => "u.model",
        UsageGroup::Source => "u.source",
        UsageGroup::App => "d.app",
        UsageGroup::Tenant => "d.tenant",
        UsageGroup::Workspace => "d.workspace",
        UsageGroup::Route => "d.route",
        UsageGroup::Service => "d.service",
        UsageGroup::Outcome => "d.outcome",
        UsageGroup::Origin => "d.origin",
        UsageGroup::TokenBasis => "d.token_basis",
        UsageGroup::Session => "COALESCE(d.gateway_session,u.session_id,'')",
        UsageGroup::Run => "COALESCE(d.run_id,r.run_id,'')",
    });
    let bucket = f.bucket.map(|b| match b {
        UsageBucket::Day => "substr(d.at_utc,1,10)",
        UsageBucket::Hour => "substr(d.at_utc,1,13)",
        UsageBucket::Minute => "substr(d.at_utc,1,16)",
    });
    match (bucket, column) {
        (Some(b), Some(c)) => Some(format!("{b} || '|' || {c}")),
        _ => bucket.or(column).map(str::to_owned),
    }
}

#[derive(Clone, Default)]
struct Predicate {
    sql: String,
    args: Vec<String>,
}

impl Predicate {
    fn bind(&mut self, value: &str) -> String {
        self.args.push(value.into());
        format!("?{}", self.args.len())
    }
    fn params(&self) -> Vec<&dyn ToSql> {
        self.args.iter().map(|s| s as &dyn ToSql).collect()
    }
    fn new(f: &UsageFilter) -> Result<Self, PersistError> {
        let mut p = Self {
            sql: "1=1".into(),
            ..Default::default()
        };
        for (column, value) in [
            ("u.agent_id", &f.agent_id),
            ("u.source", &f.source),
            ("u.provider", &f.provider),
            ("u.model", &f.model),
            ("d.app", &f.app),
            ("d.tenant", &f.tenant),
            ("d.workspace", &f.workspace),
            ("d.route", &f.route),
            ("d.service", &f.service),
            ("d.origin", &f.origin),
            ("d.outcome", &f.outcome),
            ("d.token_basis", &f.token_basis),
            ("COALESCE(d.gateway_session,u.session_id)", &f.session_id),
            ("COALESCE(d.run_id,r.run_id)", &f.run_id),
        ] {
            if let Some(value) = value {
                let param = p.bind(value);
                p.sql.push_str(&format!(" AND {column}={param}"));
            }
        }
        let from = f.from.as_deref().map(utc);
        let until = f.until.as_deref().map(utc);
        if from.as_deref() == Some("")
            || until.as_deref() == Some("")
            || matches!((&from,&until),(Some(a),Some(b)) if a>=b)
        {
            return Err(PersistError::InvalidInput(
                "expected increasing RFC3339 usage bounds",
            ));
        }
        if let Some(at) = from {
            let param = p.bind(&at);
            p.sql.push_str(&format!(" AND d.at_utc>={param}"));
        }
        if let Some(at) = until {
            let param = p.bind(&at);
            p.sql
                .push_str(&format!(" AND d.at_utc<>'' AND d.at_utc<{param}"));
        }
        Ok(p)
    }
}

pub(super) fn page(db: &Connection, f: UsageFilter) -> Result<UsagePage, PersistError> {
    let mut p = Predicate::new(&f)?;
    let limit = f.limit.clamp(1, 500);
    let fetch = limit + 1;
    let tx = db.begin(false)?;
    let summary = if f.skip_summary {
        None
    } else {
        Some(tx.query_row(
            &format!("SELECT {SUMS} FROM {TABLES} WHERE {}", p.sql),
            p.params().as_slice(),
            totals,
        )?)
    };
    let mut groups = BTreeMap::new();
    let mut next_group = None;
    if let Some(key) = dimension(&f) {
        let mut g = p.clone();
        if let Some(after) = &f.after_group {
            let param = g.bind(after);
            g.sql.push_str(&format!(" AND ({key})>{param}"));
        }
        let sql=format!("SELECT {SUMS}, {key} AS group_key FROM {TABLES} WHERE {} GROUP BY group_key ORDER BY group_key LIMIT {fetch}",g.sql);
        let mut last = None;
        for row in tx.prepare(&sql)?.query_map(g.params().as_slice(), |r| {
            Ok((r.get::<String>(11)?, totals(r)?))
        })? {
            let (label, sums) = row?;
            if groups.len() == limit {
                next_group = last;
                break;
            }
            last = Some(label.clone());
            groups.insert(label, sums);
        }
    }
    if let Some((at, id)) = &f.before {
        let time = p.bind(at);
        let id = p.bind(id);
        p.sql
            .push_str(&format!(" AND (d.at_utc,d.usage_id)<({time},{id})"));
    }
    let sql=format!("SELECT {COLUMNS} FROM {TABLES} WHERE {} ORDER BY d.at_utc DESC,d.usage_id DESC LIMIT {fetch}",p.sql);
    let mut records = tx
        .prepare(&sql)?
        .query_map(p.params().as_slice(), entry)?
        .collect::<Result<Vec<_>, _>>()?;
    let next = if records.len() > limit {
        records.pop();
        records
            .last()
            .map(|e| (utc(&e.record.created_at), e.record.id.clone()))
    } else {
        None
    };
    tx.commit()?;
    Ok(UsagePage {
        records,
        summary,
        groups,
        next,
        next_group,
    })
}
