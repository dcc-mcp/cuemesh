use super::{
    validate_text, ContextQuery, ContextRecord, PersistError, MAX_ID_BYTES, MAX_KIND_BYTES,
};
use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use serde_json::{json, Value};
use std::fmt::Write;

const DEFAULT_LIMIT: usize = 25;
const MAX_LIMIT: usize = 100;
const SELECT: &str =
    "SELECT r.seq, r.client_id, r.context_id, r.record_id, r.kind, r.summary, r.created_at";

// Use disjoint token prefixes for exact scope keys and summary characters.
// Hex encoding also prevents any input from becoming FTS query syntax.
fn scope(owner: &str, client: Option<&str>, context: Option<&str>, kind: Option<&str>) -> String {
    let mut text = String::new();
    for (prefix, field) in [
        ('o', Some(owner)),
        ('c', client),
        ('x', context),
        ('k', kind),
    ] {
        if let Some(value) = field {
            text.push(prefix);
            for byte in value.as_bytes() {
                write!(text, "{byte:02x}").unwrap();
            }
            text.push(' ');
        }
    }
    text
}

// FTS5 phrase positions provide literal substring search even for one or
// two Chinese characters, without a LIKE scan or a recent-history cutoff.
fn append_summary(text: &mut String, summary: &str) {
    for ch in summary.chars().flat_map(char::to_lowercase) {
        write!(text, "u{:x} ", ch as u32).unwrap();
    }
}

pub(super) fn terms(owner: &str, record: &ContextRecord) -> String {
    let mut text = scope(
        owner,
        Some(&record.client_id),
        Some(&record.context_id),
        Some(&record.kind),
    );
    append_summary(&mut text, &record.summary);
    text
}

pub(super) struct Page {
    sql: String,
    args: Vec<SqlValue>,
    limit: usize,
}

impl Page {
    pub(super) fn new(owner: &str, query: &ContextQuery) -> Result<Self, PersistError> {
        validate_text(owner, MAX_ID_BYTES, "invalid owner")?;
        let client = query.client_id.as_deref();
        let context = query.context_id.as_deref();
        let kind = query.kind.as_deref();
        // Keep the owner predicate authoritative even for FTS queries. Only
        // static SQL fragments enter the statement. All input is bound.
        let (source, cursor) = if query.q.is_some() {
            // Drive the join in FTS rowid order and seek the record by PK.
            (
                "context_fts CROSS JOIN context_records r ON r.seq = context_fts.rowid",
                "context_fts.rowid",
            )
        } else {
            ("context_records r", "r.seq")
        };
        let mut sql = format!("{SELECT} FROM {source} WHERE r.owner = ?");
        let mut args = vec![SqlValue::Text(owner.to_owned())];
        for (field, predicate, max, error) in [
            (
                client,
                " AND r.client_id = ?",
                MAX_ID_BYTES,
                "invalid clientId",
            ),
            (
                context,
                " AND r.context_id = ?",
                MAX_ID_BYTES,
                "invalid contextId",
            ),
            (kind, " AND r.kind = ?", MAX_KIND_BYTES, "invalid kind"),
        ] {
            if let Some(value) = field {
                validate_text(value, max, error)?;
                sql.push_str(predicate);
                args.push(SqlValue::Text(value.to_owned()));
            }
        }
        if let Some(q) = &query.q {
            validate_text(q, 512, "invalid q")?;
            let mut expression = scope(owner, client, context, kind);
            expression.push('"');
            append_summary(&mut expression, q.trim());
            expression.push('"');
            sql.push_str(" AND context_fts MATCH ?");
            args.push(SqlValue::Text(expression));
        }
        if let Some(before) = query.before {
            write!(sql, " AND {cursor} < ?").unwrap();
            args.push(SqlValue::Integer(before));
        }
        write!(sql, " ORDER BY {cursor} DESC LIMIT ?").unwrap();
        let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
        args.push(SqlValue::Integer(limit as i64 + 1));
        Ok(Self { sql, args, limit })
    }

    pub(super) fn search(self, db: &Connection) -> Result<Value, PersistError> {
        let mut statement = db.prepare_cached(&self.sql)?;
        let mut rows = statement.query(params_from_iter(self.args))?;
        let mut items = Vec::with_capacity(self.limit);
        let mut next_before = None;
        let mut last = 0;
        while let Some(row) = rows.next()? {
            if items.len() == self.limit {
                next_before = Some(last);
                break;
            }
            last = row.get::<_, i64>(0)?;
            items.push(json!({
                "seq": last,
                "clientId": row.get::<_, String>(1)?,
                "contextId": row.get::<_, String>(2)?,
                "recordId": row.get::<_, String>(3)?,
                "kind": row.get::<_, String>(4)?,
                "summary": row.get::<_, String>(5)?,
                "createdAt": row.get::<_, String>(6)?,
            }));
        }
        let mut result = json!({"nextBefore": next_before});
        result["items"] = Value::Array(items);
        Ok(result)
    }
}

#[test]
fn pages_seek_indexes() {
    use super::ContextIndex;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plans.sqlite");
    let _index = ContextIndex::open(&path).unwrap();
    let db = Connection::open(&path).unwrap();

    for mask in 0..8 {
        for before in [None, Some(100)] {
            for q in [None, Some("交接".to_owned())] {
                let query = ContextQuery {
                    client_id: (mask & 1 != 0).then(|| "client".into()),
                    context_id: (mask & 2 != 0).then(|| "context".into()),
                    kind: (mask & 4 != 0).then(|| "handoff".into()),
                    q,
                    before,
                    limit: Some(5),
                };
                let page = Page::new("owner", &query).unwrap();
                let plan = db
                    .prepare(&format!("EXPLAIN QUERY PLAN {}", page.sql))
                    .unwrap()
                    .query_map(params_from_iter(page.args), |r| r.get::<_, String>(3))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
                    .join("\n");
                assert!(
                    !plan.contains("TEMP B-TREE") && !plan.contains("SCAN r "),
                    "{plan}"
                );
                if query.q.is_some() {
                    assert!(
                        plan.contains("context_fts VIRTUAL TABLE INDEX") && plan.contains(":M"),
                        "{plan}"
                    );
                    assert!(
                        plan.contains("SEARCH r USING INTEGER PRIMARY KEY"),
                        "{plan}"
                    );
                } else {
                    assert!(plan.contains("SEARCH r USING INDEX context_by_"), "{plan}");
                    assert!(plan.contains("owner=?"), "{plan}");
                    for (bit, column) in [(1, "client_id"), (2, "context_id"), (4, "kind")] {
                        if mask & bit != 0 {
                            assert!(plan.contains(&format!("{column}=?")), "{plan}");
                        }
                    }
                    if before.is_some() {
                        assert!(plan.contains("seq<?"), "{plan}");
                    }
                }
            }
        }
    }
}
