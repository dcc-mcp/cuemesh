//! Relational query boundary shared by the SQLite and PostgreSQL stores.
use bytes::BytesMut;
use postgres::types::{IsNull, ToSql, Type};
use rusqlite::types::{FromSql, ToSqlOutput, Value, ValueRef};
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::error::Error as StdError;

pub type Result<T> = std::result::Result<T, Error>;
type RowResult<T> = rusqlite::Result<T>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("PostgreSQL {operation} failed ({code})")]
    Postgres {
        operation: &'static str,
        code: String,
    },
    #[error("query returned no rows")]
    NoRows,
    #[error("unsupported database parameter type")]
    Parameter,
}

impl Error {
    pub(super) fn postgres(operation: &'static str, error: postgres::Error) -> Self {
        Self::Postgres {
            operation,
            // Server error details can contain bound data or authentication metadata.
            code: error
                .code()
                .map_or("driver or network error", |code| code.code())
                .to_owned(),
        }
    }

    pub(super) fn config(operation: &'static str) -> Self {
        Self::Postgres {
            operation,
            code: "invalid connection settings".into(),
        }
    }
}

pub(super) trait OptionalExtension<T> {
    fn optional(self) -> Result<Option<T>>;
}

impl<T> OptionalExtension<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Error::NoRows | Error::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

pub(super) trait Params {
    fn values(self) -> Result<Vec<Value>>;
}

impl<P: rusqlite::ToSql, const N: usize> Params for [P; N] {
    fn values(self) -> Result<Vec<Value>> {
        self.iter().map(|param| value(param)).collect()
    }
}

impl Params for &[&dyn rusqlite::ToSql] {
    fn values(self) -> Result<Vec<Value>> {
        self.iter().map(|param| value(*param)).collect()
    }
}

fn value(param: &dyn rusqlite::ToSql) -> Result<Value> {
    match param.to_sql()? {
        ToSqlOutput::Owned(value) => Ok(value),
        ToSqlOutput::Borrowed(ValueRef::Null) => Ok(Value::Null),
        ToSqlOutput::Borrowed(ValueRef::Integer(v)) => Ok(Value::Integer(v)),
        ToSqlOutput::Borrowed(ValueRef::Real(v)) => Ok(Value::Real(v)),
        ToSqlOutput::Borrowed(ValueRef::Text(bytes)) => std::str::from_utf8(bytes)
            .map(|s| Value::Text(s.to_owned()))
            .map_err(|_| Error::Parameter),
        ToSqlOutput::Borrowed(ValueRef::Blob(bytes)) => Ok(Value::Blob(bytes.to_vec())),
        _ => Err(Error::Parameter),
    }
}

#[derive(Debug)]
struct Parameter<'a>(&'a Value);

impl ToSql for Parameter<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Send + Sync>> {
        match self.0 {
            Value::Null => Ok(IsNull::Yes),
            Value::Integer(value) => match *ty {
                Type::INT2 => i16::try_from(*value)?.to_sql(ty, out),
                Type::INT4 => i32::try_from(*value)?.to_sql(ty, out),
                Type::BOOL => (*value != 0).to_sql(ty, out),
                _ => value.to_sql(ty, out),
            },
            Value::Real(value) => value.to_sql(ty, out),
            Value::Text(value) => value.to_sql(ty, out),
            Value::Blob(value) => value.to_sql(ty, out),
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    postgres::types::to_sql_checked!();
}

pub(super) enum Row<'row, 'statement> {
    Sqlite(&'row rusqlite::Row<'statement>),
    Postgres(&'row postgres::Row),
}

impl Row<'_, '_> {
    pub(super) fn named<T: FromSql>(&self, name: &str) -> RowResult<T> {
        let index = match self {
            Self::Sqlite(row) => row.as_ref().column_index(name)?,
            Self::Postgres(row) => row
                .columns()
                .iter()
                .position(|column| column.name() == name)
                .ok_or_else(|| rusqlite::Error::InvalidColumnName(name.into()))?,
        };
        self.get(index)
    }

    pub(super) fn get<T: FromSql>(&self, index: usize) -> RowResult<T> {
        let Self::Postgres(row) = self else {
            let Self::Sqlite(row) = self else {
                unreachable!()
            };
            return row.get(index);
        };
        fn read<T, U>(
            row: &postgres::Row,
            index: usize,
            convert: impl FnOnce(T) -> U,
        ) -> RowResult<Value>
        where
            T: for<'a> postgres::types::FromSql<'a>,
            Value: From<U>,
        {
            row.try_get::<_, Option<T>>(index)
                .map(|column| column.map_or(Value::Null, |value| convert(value).into()))
                .map_err(|_| rusqlite::Error::InvalidQuery)
        }

        let ty = row
            .columns()
            .get(index)
            .ok_or(rusqlite::Error::InvalidColumnIndex(index))?
            .type_();
        let value = match *ty {
            Type::INT2 => read(row, index, i64::from as fn(i16) -> i64),
            Type::INT4 => read(row, index, i64::from as fn(i32) -> i64),
            Type::INT8 => read(row, index, |value: i64| value),
            Type::BOOL => read(row, index, i64::from as fn(bool) -> i64),
            Type::FLOAT8 => read(row, index, |value: f64| value),
            Type::TEXT | Type::VARCHAR => read(row, index, |value: String| value),
            Type::BYTEA => read(row, index, |value: Vec<u8>| value),
            _ => Err(rusqlite::Error::InvalidQuery),
        }?;
        T::column_result(ValueRef::from(&value)).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(index, value.data_type(), Box::new(error))
        })
    }
}

pub(super) struct Connection {
    inner: Backend,
    pub(super) events: crate::live::Topics<()>,
    pending_events: RefCell<BTreeSet<(String, Option<String>)>>,
}

pub(super) enum Backend {
    Sqlite(rusqlite::Connection),
    Postgres(PostgresConnection),
}

pub(super) struct PostgresConnection {
    client: RefCell<postgres::Client>,
    in_transaction: Cell<bool>,
}

impl Connection {
    pub(super) fn sqlite_connection(db: rusqlite::Connection) -> Self {
        Self {
            inner: Backend::Sqlite(db),
            events: Default::default(),
            pending_events: RefCell::new(BTreeSet::new()),
        }
    }

    pub(super) fn event_written(&self, event: &cuemesh_core::EventRecord) {
        let subject = (
            event.session_id.clone(),
            event
                .data
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
        );
        let in_transaction = match &self.inner {
            Backend::Sqlite(db) => !db.is_autocommit(),
            Backend::Postgres(db) => db.in_transaction.get(),
        };
        if in_transaction {
            self.pending_events.borrow_mut().insert(subject);
        } else {
            self.publish_event(&subject);
        }
    }

    fn publish_event(&self, (session, run): &(String, Option<String>)) {
        // Check only after commit. A viewer may have joined mid-transaction.
        if self.events.viewers() == 0 {
            return;
        }
        self.events
            .publish(&crate::live::event_topic(session, None), ());
        if let Some(run) = run {
            self.events
                .publish(&crate::live::event_topic(session, Some(run)), ());
        }
    }

    pub(super) fn postgres(client: postgres::Client) -> Self {
        Self {
            inner: Backend::Postgres(PostgresConnection {
                client: RefCell::new(client),
                in_transaction: Cell::new(false),
            }),
            events: Default::default(),
            pending_events: RefCell::new(BTreeSet::new()),
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        matches!(&self.inner, Backend::Postgres(connection) if connection.client.borrow().is_closed())
    }

    pub(super) fn sqlite(&self) -> Option<&rusqlite::Connection> {
        match &self.inner {
            Backend::Sqlite(connection) => Some(connection),
            Backend::Postgres(_) => None,
        }
    }

    #[cfg(test)]
    pub(super) fn sqlite_mut(&mut self) -> Option<&mut rusqlite::Connection> {
        match &mut self.inner {
            Backend::Sqlite(connection) => Some(connection),
            Backend::Postgres(_) => None,
        }
    }

    pub(super) fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        let values = params.values()?;
        match &self.inner {
            Backend::Sqlite(db) => Ok(db.execute(sql, rusqlite::params_from_iter(values.iter()))?),
            Backend::Postgres(db) => self.write(move || {
                let bind = pg_parameters(&values);
                let pg = bind
                    .iter()
                    .map(|value| value as &(dyn ToSql + Sync))
                    .collect::<Vec<_>>();
                let affected = db
                    .client
                    .borrow_mut()
                    .execute(&pg_sql(sql), &pg)
                    .map_err(|error| Error::postgres("statement", error))?;
                usize::try_from(affected).map_err(|_| Error::Parameter)
            }),
        }
    }

    pub(super) fn execute_batch(&self, sql: &str) -> Result<()> {
        match &self.inner {
            Backend::Sqlite(db) => Ok(db.execute_batch(sql)?),
            Backend::Postgres(db) => db
                .client
                .borrow_mut()
                .batch_execute(sql)
                .map_err(|error| Error::postgres("statement batch", error)),
        }
    }

    pub(super) fn query_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        callback: impl FnOnce(&Row<'_, '_>) -> RowResult<T>,
    ) -> Result<T> {
        let values = params.values()?;
        match &self.inner {
            Backend::Sqlite(db) => Ok(db.query_row(
                sql,
                rusqlite::params_from_iter(values.iter()),
                |row| callback(&Row::Sqlite(row)),
            )?),
            Backend::Postgres(db) => {
                let run = || {
                    let rows = db.query(sql, &values)?;
                    let row = rows.first().ok_or(Error::NoRows)?;
                    Ok(callback(&Row::Postgres(row))?)
                };
                let keyword = sql.split_whitespace().next().unwrap_or_default();
                if ["INSERT", "UPDATE", "DELETE"]
                    .iter()
                    .any(|verb| verb.eq_ignore_ascii_case(keyword))
                {
                    self.write(run)
                } else {
                    run()
                }
            }
        }
    }

    pub(super) fn prepare(&self, sql: &str) -> Result<Statement<'_>> {
        Ok(Statement {
            db: self,
            sql: sql.to_owned(),
        })
    }

    pub(super) fn transaction(&mut self) -> Result<Transaction<'_>> {
        self.begin(false)
    }

    pub(super) fn transaction_with_behavior(
        &mut self,
        behavior: rusqlite::TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        self.begin(!matches!(behavior, rusqlite::TransactionBehavior::Deferred))
    }

    pub(super) fn begin(&self, write: bool) -> Result<Transaction<'_>> {
        match &self.inner {
            Backend::Sqlite(db) => {
                db.execute_batch(if write { "BEGIN IMMEDIATE" } else { "BEGIN" })?
            }
            Backend::Postgres(db) => {
                db.client
                    .borrow_mut()
                    .batch_execute(if write {
                        "BEGIN"
                    } else {
                        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
                    })
                    .map_err(|error| Error::postgres("transaction start", error))?;
                if write {
                    // Acquire the PostgreSQL equivalent of SQLite BEGIN IMMEDIATE before
                    // checking leases, source keys, revisions, or allocating event cursors.
                    let reservation = db.client.borrow_mut().query_one(
                        "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(current_schema() || ':cuemesh:write', 0))", &[],
                    );
                    if let Err(error) = reservation {
                        let _ = db.client.borrow_mut().batch_execute("ROLLBACK");
                        return Err(Error::postgres("write reservation", error));
                    }
                }
                db.in_transaction.set(true);
            }
        }
        Ok(Transaction {
            db: self,
            active: true,
        })
    }

    fn write<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        if matches!(&self.inner, Backend::Postgres(db) if !db.in_transaction.get()) {
            let transaction = self.begin(true)?;
            let result = operation()?;
            transaction.commit()?;
            Ok(result)
        } else {
            operation()
        }
    }
}

impl PostgresConnection {
    fn query(&self, sql: &str, values: &[Value]) -> Result<Vec<postgres::Row>> {
        let bind = pg_parameters(values);
        let pg = bind
            .iter()
            .map(|value| value as &(dyn ToSql + Sync))
            .collect::<Vec<_>>();
        self.client
            .borrow_mut()
            .query(&pg_sql(sql), &pg)
            .map_err(|error| Error::postgres("query", error))
    }
}

fn pg_parameters(values: &[Value]) -> Vec<Parameter<'_>> {
    values.iter().map(Parameter).collect()
}

// Shared SQL uses numbered placeholders to preserve the existing SQLite bind order.
pub(super) fn pg_sql(sql: &str) -> String {
    let mut output = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut quote = None;
    while let Some(ch) = chars.next() {
        match (quote, ch) {
            (Some(delimiter), candidate) if delimiter == candidate => {
                if chars.peek() == Some(&candidate) {
                    output.push(ch);
                    chars.next();
                } else {
                    quote = None;
                }
                output.push(ch);
            }
            (None, '\'' | '"') => {
                quote = Some(ch);
                output.push(ch);
            }
            (None, '?') if chars.peek().is_some_and(char::is_ascii_digit) => output.push('$'),
            _ => output.push(ch),
        }
    }
    output
}

pub(super) struct Statement<'a> {
    db: &'a Connection,
    sql: String,
}

impl Statement<'_> {
    pub(super) fn query_map<T>(
        &mut self,
        params: impl Params,
        mut callback: impl FnMut(&Row<'_, '_>) -> RowResult<T>,
    ) -> Result<std::vec::IntoIter<RowResult<T>>> {
        let values = params.values()?;
        let rows: Vec<_> = match &self.db.inner {
            Backend::Sqlite(db) => {
                let mut stmt = db.prepare(&self.sql)?;
                let rows = stmt.query_map(rusqlite::params_from_iter(values.iter()), |row| {
                    callback(&Row::Sqlite(row))
                })?;
                rows.collect()
            }
            Backend::Postgres(db) => db
                .query(&self.sql, &values)?
                .iter()
                .map(|row| callback(&Row::Postgres(row)))
                .collect(),
        };
        Ok(rows.into_iter())
    }
}

pub(super) struct Transaction<'a> {
    db: &'a Connection,
    active: bool,
}

impl std::ops::Deref for Transaction<'_> {
    type Target = Connection;
    fn deref(&self) -> &Self::Target {
        self.db
    }
}

impl Transaction<'_> {
    pub(super) fn commit(mut self) -> Result<()> {
        self.db.execute_batch("COMMIT")?;
        self.active = false;
        for subject in std::mem::take(&mut *self.db.pending_events.borrow_mut()) {
            self.db.publish_event(&subject);
        }
        Ok(())
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.db.execute_batch("ROLLBACK");
            self.db.pending_events.borrow_mut().clear();
        }
        if let Backend::Postgres(db) = &self.db.inner {
            db.in_transaction.set(false);
        }
    }
}
