use super::work::*;
use super::*;
use native_tls::{Certificate, TlsConnector};
use postgres::config::SslMode;
use postgres_native_tls::MakeTlsConnector;
use std::thread;
use tokio::sync::{mpsc, oneshot};

mod import;
mod tenant;
#[cfg(test)]
mod tests;
pub use import::ImportReport;

type Operation = Box<dyn FnOnce(Result<&RelationalStore, PersistError>) + Send>;
const MIGRATIONS: &[&str] = &[
    include_str!("postgres/001_initial.sql"),
    include_str!("postgres/002_task_lease_generation.sql"),
    include_str!("postgres/003_feed_memory.sql"),
    include_str!("resume.sql"),
    include_str!("prompt_dispatch.sql"),
    include_str!("subscriptions.sql"),
    include_str!("postgres/007_sync.sql"),
    include_str!("lineage.sql"),
    include_str!("goals.sql"),
    include_str!("postgres/008_inbox_counters.sql"),
    include_str!("usage.sql"),
    include_str!("handoff.sql"),
    include_str!("steer.sql"),
    include_str!("handoff_returns.sql"),
    include_str!("handoff_sender.sql"),
    include_str!("issues.sql"),
    include_str!("postgres/009_task_waiting_reason.sql"),
    include_str!("postgres/010_notification_policy.sql"),
    include_str!("external_wakes.sql"),
    include_str!("task_checkpoints.sql"),
    include_str!("user_tasks.sql"),
    include_str!("run_control.sql"),
    include_str!("hybrid.sql"),
    include_str!("postgres/011_task_subject.sql"),
    include_str!("quota.sql"),
    include_str!("postgres/012_import.sql"),
    include_str!("artifact_catalog.sql"),
    include_str!("postgres/013_tool_catalog.sql"),
    include_str!("app_registry.sql"),
    include_str!("connector_receipts.sql"),
];
const MAX_POOL_SIZE: usize = 32;

/// Runs relational operations on bounded workers, each owning a PostgreSQL connection.
#[derive(Clone)]
pub struct PostgresStore {
    operations: mpsc::Sender<Operation>,
    events: live::Topics<()>,
    scope: tenant::Scope,
}

impl PostgresStore {
    pub const DEFAULT_POOL_SIZE: usize = 4;
    pub const SCHEMA_VERSION: usize = MIGRATIONS.len();

    pub async fn open(dsn: &str) -> Result<Self, PersistError> {
        Self::open_with_pool_size(dsn, Self::DEFAULT_POOL_SIZE).await
    }

    pub async fn open_with_pool_size(dsn: &str, size: usize) -> Result<Self, PersistError> {
        if !(1..=MAX_POOL_SIZE).contains(&size) {
            return Err(PersistError::PostgresPoolSize { max: MAX_POOL_SIZE });
        }
        let connector = Arc::new(connection_config(dsn)?);
        let (operations, queue) = mpsc::channel::<Operation>(64);
        let queue = Arc::new(Mutex::new(queue));
        let (started, mut startup) = mpsc::channel(size);
        let events = live::Topics::default();
        for index in 0..size {
            let connector = Arc::clone(&connector);
            let queue = Arc::clone(&queue);
            let started = started.clone();
            thread::Builder::new()
                .name(format!("cuemesh-postgres-{}", index + 1))
                .spawn(move || run_worker(&connector, &queue, started))?;
        }
        drop(started);
        let scope = startup.recv().await.ok_or(PersistError::PostgresWorker)??;
        for _ in 1..size {
            if startup.recv().await.ok_or(PersistError::PostgresWorker)?? != scope {
                return Err(PersistError::Conflict(
                    "inconsistent PostgreSQL pool namespace",
                ));
            }
        }
        Ok(Self {
            operations,
            events,
            scope,
        })
    }

    fn operation<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RelationalStore) -> Result<T, PersistError> + Send + 'static,
        reply: impl FnOnce(Result<T, PersistError>) + Send + 'static,
    ) -> Result<Operation, PersistError> {
        let scope = self.scope.clone();
        let events = self.events.clone();
        let subject = quota::Subject::current();
        if !subject.permits(&scope.id) {
            return Err(PersistError::Conflict(
                "authenticated tenant does not match store",
            ));
        }
        Ok(Box::new(move |engine| {
            let result = engine.and_then(|engine| {
                {
                    let mut db = engine.connection()?;
                    scope.bind(&db)?;
                    db.events = events.clone();
                }
                let engine = RelationalStore {
                    events,
                    ..engine.clone()
                };
                subject.sync_scope(|| operation(&engine))
            });
            reply(result);
        }))
    }

    pub(super) async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RelationalStore) -> Result<T, PersistError> + Send + 'static,
    ) -> Result<T, PersistError> {
        let (send, receive) = oneshot::channel();
        let job = self.operation(operation, move |result| {
            let _ = send.send(result);
        })?;
        self.operations
            .send(job)
            .await
            .map_err(|_| PersistError::PostgresWorker)?;
        receive.await.map_err(|_| PersistError::PostgresWorker)?
    }

    /// Synchronous catalogs and task probes may run inside a Tokio runtime
    /// or a local executor. Never nest an executor or block a pool worker on
    /// the caller. Fail fast on saturation instead of growing a second queue.
    pub(crate) fn execute_blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RelationalStore) -> Result<T, PersistError> + Send + 'static,
    ) -> Result<T, PersistError> {
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let job = self.operation(operation, move |result| {
            let _ = send.send(result);
        })?;
        self.operations
            .try_send(job)
            .map_err(|_| PersistError::PostgresWorker)?;
        receive.recv().map_err(|_| PersistError::PostgresWorker)?
    }
}

fn run_worker(
    connector: &ConnectionConfig,
    queue: &Mutex<mpsc::Receiver<Operation>>,
    started: mpsc::Sender<Result<tenant::Scope, PersistError>>,
) {
    let (engine, root) = match connector.connect() {
        Ok((connection, root)) => (RelationalStore::from_connection(connection, None), root),
        Err(error) => {
            let _ = started.blocking_send(Err(error));
            return;
        }
    };
    if started.blocking_send(Ok(root.clone())).is_err() {
        return;
    }
    drop(started);
    let mut discard = false;
    loop {
        let operation = {
            let Ok(mut pending) = queue.lock() else {
                return;
            };
            pending.blocking_recv()
        };
        let Some(operation) = operation else {
            return;
        };
        // A lost connection may have committed the previous operation. Never replay it.
        let ready = engine.connection().and_then(|mut connection| {
            if discard || connection.is_closed() {
                let (replacement, scope) = connector.connect()?;
                if scope != root {
                    return Err(PersistError::Conflict(
                        "PostgreSQL namespace changed on reconnect",
                    ));
                }
                *connection = replacement;
            }
            Ok(&engine)
        });
        let connected = ready.is_ok();
        operation(ready);
        // Even cancellation drops only the response, never the cleanup. A
        // failed reset disqualifies this physical connection for reuse.
        discard = !connected
            || engine
                .connection()
                .and_then(|db| tenant::clear(&db))
                .is_err();
    }
}

struct ConnectionConfig {
    config: postgres::Config,
    tls: MakeTlsConnector,
}

impl ConnectionConfig {
    fn connect(&self) -> Result<(db::Connection, tenant::Scope), PersistError> {
        let client = self
            .config
            .connect(self.tls.clone())
            .map_err(|error| db::Error::postgres("connection", error))?;
        let db = db::Connection::postgres(client);
        let root = tenant::Scope::root(&db)?;
        tenant::clear(&db)?;
        Ok((db, root))
    }
}

fn connection_config(dsn: &str) -> Result<ConnectionConfig, PersistError> {
    let Some((scheme, address)) = dsn.split_once("://") else {
        return Err(db::Error::config("DSN parsing").into());
    };
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "postgres" | "postgresql") || address.contains('#') {
        return Err(db::Error::config("DSN parsing").into());
    }
    let (authority, query) = address.split_once('?').unwrap_or((address, ""));
    let mut driver_dsn = format!("{scheme}://{authority}");
    let mut separator = '?';

    let mut tls_mode = SslMode::Require;
    let mut tls_root = None;
    for option in query.split('&').filter(|option| !option.is_empty()) {
        // libpq URI escaping treats plus as a literal and percent-escapes spaces.
        let encoded = option.replace('+', "%2B");
        let Some((key, value)) = url::form_urlencoded::parse(encoded.as_bytes()).next() else {
            return Err(db::Error::config("DSN parsing").into());
        };
        match key.as_ref() {
            "sslmode" => {
                tls_mode = match value.as_ref() {
                    "disable" => SslMode::Disable,
                    "prefer" => SslMode::Prefer,
                    "require" | "verify-full" => SslMode::Require,
                    _ => return Err(db::Error::config("TLS mode").into()),
                };
            }
            "sslrootcert" => tls_root = Some(value.into_owned()),
            _ => {
                driver_dsn.push(separator);
                driver_dsn.push_str(option);
                separator = '&';
            }
        }
    }
    let mut config: postgres::Config = driver_dsn
        .parse()
        .map_err(|_| db::Error::config("DSN parsing"))?;
    config.ssl_mode(tls_mode);
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(Duration::from_secs(10));
    }
    if config.get_application_name().is_none() {
        config.application_name("cuemesh");
    }

    let mut tls = TlsConnector::builder();
    if let Some(root) = tls_root {
        let bytes = std::fs::read(root).map_err(|_| db::Error::config("TLS root certificate"))?;
        let cert =
            Certificate::from_pem(&bytes).map_err(|_| db::Error::config("TLS root certificate"))?;
        tls.add_root_certificate(cert);
    }
    let tls = tls.build().map_err(|_| db::Error::config("TLS setup"))?;
    Ok(ConnectionConfig {
        config,
        tls: MakeTlsConnector::new(tls),
    })
}

pub(super) fn migrate(connection: &db::Connection) -> Result<(), PersistError> {
    migrate_through(connection, MIGRATIONS)
}

fn migrate_through(connection: &db::Connection, migrations: &[&str]) -> Result<(), PersistError> {
    let transaction = connection.begin(true)?;
    let before = tenant::existing_tables(&transaction)?;
    apply_steps(&transaction, migrations)?;
    tenant::protect_tables(&transaction, &before)?;
    transaction.commit()?;
    Ok(())
}

// Use the same ordered steps when constructing historical upgrade fixtures.
// The caller installs row guards before the migration transaction commits.
fn apply_steps(transaction: &db::Connection, steps: &[&str]) -> Result<(), PersistError> {
    transaction.execute_batch(
        "CREATE TABLE IF NOT EXISTS cuemesh_schema_migrations (version BIGINT PRIMARY KEY)",
    )?;
    let (first, present, count): (i64, i64, i64) = transaction.query_row(
        "SELECT COALESCE(MIN(version), 1), COALESCE(MAX(version), 0), COUNT(*)
         FROM cuemesh_schema_migrations",
        params![],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    if present > steps.len() as i64 {
        return Err(PersistError::Conflict(
            "PostgreSQL schema requires a newer CueMesh version",
        ));
    }
    // The primary key makes 1..=present the only valid nonempty prefix.
    // Replaying an unknown subset of ALTERs could corrupt an edited history.
    if first != 1 || count != present {
        return Err(PersistError::Conflict(
            "PostgreSQL migration history is not contiguous",
        ));
    }
    for (index, migration) in steps.iter().enumerate().skip(present as usize) {
        if index + 1 == 6 {
            subscription_migration::postgres(transaction)?;
        }
        transaction.execute_batch(migration)?;
        if index + 1 == 11 {
            usage::backfill(transaction)?;
        }
        transaction.execute(
            "INSERT INTO cuemesh_schema_migrations(version) VALUES (?1)",
            [(index + 1) as i64],
        )?;
    }
    issues::migrate_in(transaction)?;
    Ok(())
}

macro_rules! dispatch {
    ($store:ident, $operation:path $(, $arg:expr)*) => {
        $store.execute(move |engine| futures_executor::block_on($operation(engine $(, $arg)*))).await
    };
}

mod checkpoints;
mod control;
#[path = "external_wakes_postgres.rs"]
mod external_wakes_postgres;
#[path = "user_tasks/postgres.rs"]
mod user_task_store;

#[async_trait]
impl SteerStore for PostgresStore {
    async fn dispatch_message(
        &self,
        turn: &TaskRecord,
        key_hash: &str,
        input: SteerInput,
        live: Option<&str>,
    ) -> Result<(TaskRecord, Option<SteerInput>), PersistError> {
        let (turn, key_hash, live) = (turn.clone(), key_hash.to_owned(), live.map(str::to_owned));
        dispatch!(
            self,
            SteerStore::dispatch_message,
            &turn,
            &key_hash,
            input,
            live.as_deref()
        )
    }

    async fn dispatcher_snapshot(
        &self,
        session: &str,
        agent: &str,
    ) -> Result<(Option<TaskRecord>, Vec<Value>), PersistError> {
        let (session, agent) = (session.to_owned(), agent.to_owned());
        dispatch!(self, SteerStore::dispatcher_snapshot, &session, &agent)
    }

    async fn submit_input(
        &self,
        run: &str,
        key: &str,
        input: SteerInput,
    ) -> Result<Option<SteerInput>, PersistError> {
        let (run, key) = (run.to_owned(), key.to_owned());
        dispatch!(self, SteerStore::submit_input, &run, &key, input)
    }
    async fn steer_input(&self, run: &str, key: &str) -> Result<Option<SteerInput>, PersistError> {
        let (run, key) = (run.to_owned(), key.to_owned());
        dispatch!(self, SteerStore::steer_input, &run, &key)
    }
    async fn reserve_input(&self, task: &TaskRecord) -> Result<Option<SteerInput>, PersistError> {
        let task = task.clone();
        dispatch!(self, SteerStore::reserve_input, &task)
    }
    async fn reserve_next_turn(
        &self,
        task: &TaskRecord,
        rejected: Option<&str>,
    ) -> Result<Option<SteerInput>, PersistError> {
        let (task, rejected) = (task.clone(), rejected.map(str::to_owned));
        dispatch!(
            self,
            SteerStore::reserve_next_turn,
            &task,
            rejected.as_deref()
        )
    }
    async fn resolve_input(
        &self,
        task: &TaskRecord,
        id: &str,
        accepted: bool,
    ) -> Result<(), PersistError> {
        let (task, id) = (task.clone(), id.to_owned());
        dispatch!(self, SteerStore::resolve_input, &task, &id, accepted)
    }
}

#[async_trait]
impl Store for PostgresStore {
    async fn app_registration(
        &self,
        scope: &AppScope,
        app_id: &str,
    ) -> Result<AppDefinition, PersistError> {
        let (scope, app_id) = (scope.clone(), app_id.to_owned());
        dispatch!(self, Store::app_registration, &scope, &app_id)
    }

    async fn app_registrations(
        &self,
        scope: &AppScope,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<AppDefinition>, PersistError> {
        let (scope, after) = (scope.clone(), after.map(str::to_owned));
        dispatch!(
            self,
            Store::app_registrations,
            &scope,
            after.as_deref(),
            limit
        )
    }

    async fn mutate_app_registration(
        &self,
        scope: &AppScope,
        request: &AppMutation,
        registration_id: Option<&str>,
    ) -> Result<app_registry::AppMutationReceipt, PersistError> {
        let (scope, request, registration_id) = (
            scope.clone(),
            request.clone(),
            registration_id.map(str::to_owned),
        );
        dispatch!(
            self,
            Store::mutate_app_registration,
            &scope,
            &request,
            registration_id.as_deref()
        )
    }

    async fn lookup_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        now_epoch_secs: i64,
        window_secs: Option<i64>,
    ) -> Result<cuemesh_core::connector_contract::ReplayDecision, PersistError> {
        let (scope, req) = (scope.clone(), req.clone());
        dispatch!(
            self,
            Store::lookup_connector_receipt,
            &scope,
            &req,
            now_epoch_secs,
            window_secs
        )
    }

    async fn record_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        receipt: &cuemesh_core::connector_contract::InvocationReceipt,
        recorded_at_epoch_secs: i64,
        dedupe_window_secs: Option<i64>,
    ) -> Result<cuemesh_core::connector_contract::InvocationReceipt, PersistError> {
        let (scope, req, receipt) = (scope.clone(), req.clone(), receipt.clone());
        dispatch!(
            self,
            Store::record_connector_receipt,
            &scope,
            &req,
            &receipt,
            recorded_at_epoch_secs,
            dedupe_window_secs
        )
    }

    async fn transition_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        next_status: cuemesh_core::connector_contract::ReceiptStatus,
        error: Option<cuemesh_core::connector_contract::SanitizedError>,
        updated_at_epoch_secs: i64,
    ) -> Result<cuemesh_core::connector_contract::InvocationReceipt, PersistError> {
        let (scope, req) = (scope.clone(), req.clone());
        dispatch!(
            self,
            Store::transition_connector_receipt,
            &scope,
            &req,
            next_status,
            error,
            updated_at_epoch_secs
        )
    }

    fn event_topics(&self) -> Option<live::Topics<()>> {
        Some(self.events.clone())
    }

    fn artifact_catalog(
        &self,
        space: artifact_catalog::Space,
    ) -> Option<artifact_catalog::Catalog> {
        Some(artifact_catalog::Catalog::shared(self.clone(), space))
    }

    fn tenants(&self) -> Option<&dyn TenantStorage> {
        Some(self)
    }

    async fn issue_snapshot(
        &self,
        selection: issues::IssueSelection,
    ) -> Result<issues::IssueSnapshot, PersistError> {
        dispatch!(self, Store::issue_snapshot, selection)
    }
    async fn commit_issues(
        &self,
        revision: i64,
        next_seq: u64,
        changes: Vec<cuemesh_core::work_tracker::IssueRecord>,
    ) -> Result<(), PersistError> {
        dispatch!(self, Store::commit_issues, revision, next_seq, changes)
    }
    async fn delete_issues(&self, revision: i64, ids: Vec<String>) -> Result<(), PersistError> {
        dispatch!(self, Store::delete_issues, revision, ids)
    }
    async fn issue_page(
        &self,
        filter: issues::IssueFilter,
    ) -> Result<issues::IssuePage, PersistError> {
        dispatch!(self, Store::issue_page, filter)
    }
    async fn issue_detail(&self, id: &str) -> Result<issues::IssueDetail, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::issue_detail, &id)
    }
    async fn issue_counts(&self) -> Result<issues::IssueCounts, PersistError> {
        dispatch!(self, Store::issue_counts)
    }
    async fn subscriptions(&self) -> Result<Vec<Subscription>, PersistError> {
        dispatch!(self, Store::subscriptions)
    }
    async fn subscription(&self, id: &str) -> Result<Subscription, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::subscription, &id)
    }
    async fn put_subscription(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        config: SubscriptionConfig,
    ) -> Result<Subscription, PersistError> {
        let id = id.to_owned();
        dispatch!(
            self,
            Store::put_subscription,
            &id,
            expected_revision,
            config
        )
    }
    async fn remove_subscription(&self, id: &str, revision: i64) -> Result<(), PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::remove_subscription, &id, revision)
    }
    async fn subscription_history(
        &self,
        id: &str,
        revision: i64,
        before: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        let id = id.to_owned();
        dispatch!(
            self,
            Store::subscription_history,
            &id,
            revision,
            before,
            limit
        )
    }
    async fn subscription_events(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        let id = id.to_owned();
        let consumer = consumer.to_owned();
        dispatch!(
            self,
            Store::subscription_events,
            &id,
            revision,
            &consumer,
            after,
            limit
        )
    }
    async fn subscription_checkpoint(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
    ) -> Result<SubscriptionCheckpoint, PersistError> {
        let id = id.to_owned();
        let consumer = consumer.to_owned();
        dispatch!(
            self,
            Store::subscription_checkpoint,
            &id,
            revision,
            &consumer
        )
    }
    async fn ack_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        seq: i64,
    ) -> Result<SubscriptionCheckpoint, PersistError> {
        let id = id.to_owned();
        let consumer = consumer.to_owned();
        dispatch!(self, Store::ack_subscription, &id, revision, &consumer, seq)
    }
    async fn bootstrap_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        let id = id.to_owned();
        let consumer = consumer.to_owned();
        dispatch!(
            self,
            Store::bootstrap_subscription,
            &id,
            revision,
            &consumer,
            limit
        )
    }
    async fn append_feed(&self, entry: NewFeedEntry) -> Result<FeedEntry, PersistError> {
        dispatch!(self, Store::append_feed, entry)
    }

    async fn list_feed(
        &self,
        agent_id: Option<&str>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<FeedPage, PersistError> {
        let agent_id = agent_id.map(str::to_owned);
        dispatch!(self, Store::list_feed, agent_id.as_deref(), before, limit)
    }

    async fn add_memory(
        &self,
        agent_id: &str,
        memory: NewMemory,
    ) -> Result<AgentMemory, PersistError> {
        let agent_id = agent_id.to_owned();
        dispatch!(self, Store::add_memory, &agent_id, memory)
    }

    async fn hot_memories(&self, agent_id: &str, limit: usize) -> Result<MemoryPage, PersistError> {
        let agent_id = agent_id.to_owned();
        dispatch!(self, Store::hot_memories, &agent_id, limit)
    }

    async fn memory_revision(&self, agent_id: &str) -> Result<i64, PersistError> {
        let agent_id = agent_id.to_owned();
        dispatch!(self, Store::memory_revision, &agent_id)
    }

    async fn remove_memory(&self, agent_id: &str, id: i64) -> Result<bool, PersistError> {
        let agent_id = agent_id.to_owned();
        dispatch!(self, Store::remove_memory, &agent_id, id)
    }

    fn database_backend(&self) -> &'static str {
        "postgresql"
    }

    fn supports_local_backups(&self) -> bool {
        false
    }

    async fn migrate(&self) -> Result<(), PersistError> {
        dispatch!(self, Store::migrate)
    }

    async fn bots(&self) -> Result<Vec<Bot>, PersistError> {
        dispatch!(self, Store::bots)
    }

    async fn bot(&self, id: &str) -> Result<Bot, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::bot, &id)
    }

    async fn save_bot(&self, bot: &Bot) -> Result<Bot, PersistError> {
        let bot = bot.to_owned();
        dispatch!(self, Store::save_bot, &bot)
    }

    async fn bot_schedules(&self, bot_id: &str) -> Result<Vec<BotSchedule>, PersistError> {
        let bot_id = bot_id.to_owned();
        dispatch!(self, Store::bot_schedules, &bot_id)
    }

    async fn save_bot_schedule(&self, schedule: &BotSchedule) -> Result<BotSchedule, PersistError> {
        let schedule = schedule.to_owned();
        dispatch!(self, Store::save_bot_schedule, &schedule)
    }

    async fn due_bot_schedules(&self, at: i64) -> Result<Vec<(Bot, BotSchedule)>, PersistError> {
        dispatch!(self, Store::due_bot_schedules, at)
    }

    async fn dispatch_bot_schedule(
        &self,
        bot: &Bot,
        schedule: &BotSchedule,
        next_run: i64,
        task: Result<&TaskRecord, &str>,
    ) -> Result<(), PersistError> {
        let bot = bot.to_owned();
        let schedule = schedule.to_owned();
        let task = task.cloned().map_err(str::to_owned);
        dispatch!(
            self,
            Store::dispatch_bot_schedule,
            &bot,
            &schedule,
            next_run,
            task.as_ref().map_err(String::as_str)
        )
    }

    async fn inbox_page(&self, filter: InboxFilter) -> Result<Value, PersistError> {
        dispatch!(self, Store::inbox_page, filter)
    }

    async fn inbox_item(&self, id: &str) -> Result<Value, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::inbox_item, &id)
    }

    async fn edit_inbox(&self, id: &str, edit: InboxEdit) -> Result<Value, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::edit_inbox, &id, edit)
    }

    async fn inbox_changes(&self, after: i64) -> Result<Vec<(i64, String)>, PersistError> {
        dispatch!(self, Store::inbox_changes, after)
    }

    async fn settings(&self, key: &str) -> Result<(i64, Value), PersistError> {
        let key = key.to_owned();
        dispatch!(self, Store::settings, &key)
    }

    async fn settings_many(&self, keys: &[String]) -> Result<Vec<Value>, PersistError> {
        let keys = keys.to_vec();
        dispatch!(self, Store::settings_many, &keys)
    }

    async fn merge_settings(
        &self,
        key: &str,
        revision: i64,
        patch: Value,
    ) -> Result<(i64, Value), PersistError> {
        let key = key.to_owned();
        dispatch!(self, Store::merge_settings, &key, revision, patch)
    }

    async fn replace_settings(
        &self,
        key: &str,
        revision: i64,
        value: Value,
    ) -> Result<(i64, Value), PersistError> {
        let key = key.to_owned();
        dispatch!(self, Store::replace_settings, &key, revision, value)
    }

    async fn plugin_overrides(
        &self,
        agent_id: &str,
    ) -> Result<BTreeMap<String, bool>, PersistError> {
        let agent_id = agent_id.to_owned();
        dispatch!(self, Store::plugin_overrides, &agent_id)
    }

    async fn set_plugin_enabled(
        &self,
        agent_id: &str,
        plugin_id: &str,
        enabled: bool,
    ) -> Result<(), PersistError> {
        let agent_id = agent_id.to_owned();
        let plugin_id = plugin_id.to_owned();
        dispatch!(
            self,
            Store::set_plugin_enabled,
            &agent_id,
            &plugin_id,
            enabled
        )
    }

    async fn upsert_session(&self, session: &SessionRecord) -> Result<(), PersistError> {
        let session = session.to_owned();
        dispatch!(self, Store::upsert_session, &session)
    }

    async fn admit_coding_run(
        &self,
        request: &super::coding_thread::Admission,
    ) -> Result<TaskRecord, PersistError> {
        let request = request.clone();
        dispatch!(self, Store::admit_coding_run, &request)
    }

    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, PersistError> {
        dispatch!(self, Store::list_sessions)
    }

    async fn session_titles(&self) -> Result<BTreeMap<String, String>, PersistError> {
        dispatch!(self, Store::session_titles)
    }

    async fn session_resume(&self, id: &str) -> Result<Value, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::session_resume, &id)
    }

    async fn session_execution(
        &self,
        id: &str,
        excluding: Option<&str>,
    ) -> Result<Option<(String, String)>, PersistError> {
        let id = id.to_owned();
        let excluding = excluding.map(str::to_owned);
        dispatch!(self, Store::session_execution, &id, excluding.as_deref())
    }

    async fn reconciliation_receipt(
        &self,
        session: &str,
        run: &str,
    ) -> Result<Value, PersistError> {
        let (session, run) = (session.to_owned(), run.to_owned());
        dispatch!(self, Store::reconciliation_receipt, &session, &run)
    }

    async fn acknowledge_uncertain(
        &self,
        session: &str,
        run: &str,
        note: &str,
    ) -> Result<Value, PersistError> {
        let (session, run, note) = (session.to_owned(), run.to_owned(), note.to_owned());
        dispatch!(self, Store::acknowledge_uncertain, &session, &run, &note)
    }

    async fn get_session(&self, id: &str) -> Result<Option<SessionRecord>, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::get_session, &id)
    }

    async fn bind_channel_session(
        &self,
        channel_id: &str,
        conversation_id: &str,
        session: &SessionRecord,
    ) -> Result<(SessionRecord, bool), PersistError> {
        let channel_id = channel_id.to_owned();
        let conversation_id = conversation_id.to_owned();
        let session = session.to_owned();
        dispatch!(
            self,
            Store::bind_channel_session,
            &channel_id,
            &conversation_id,
            &session
        )
    }

    async fn upsert_task(&self, task: &TaskRecord) -> Result<(), PersistError> {
        let task = task.to_owned();
        dispatch!(self, Store::upsert_task, &task)
    }

    async fn patch_task_context(
        &self,
        id: &str,
        key: &str,
        value: &Value,
    ) -> Result<(), PersistError> {
        let id = id.to_owned();
        let key = key.to_owned();
        let value = value.clone();
        dispatch!(self, Store::patch_task_context, &id, &key, &value)
    }

    async fn defer_queued_task(
        &self,
        id: &str,
        at: &str,
        until: &str,
        context_key: &str,
        hold: &Value,
    ) -> Result<bool, PersistError> {
        let id = id.to_owned();
        let at = at.to_owned();
        let until = until.to_owned();
        let context_key = context_key.to_owned();
        let hold = hold.clone();
        dispatch!(
            self,
            Store::defer_queued_task,
            &id,
            &at,
            &until,
            &context_key,
            &hold
        )
    }

    async fn release_queued_task_hold(
        &self,
        id: &str,
        at: &str,
        context_key: &str,
    ) -> Result<bool, PersistError> {
        let id = id.to_owned();
        let at = at.to_owned();
        let context_key = context_key.to_owned();
        dispatch!(
            self,
            Store::release_queued_task_hold,
            &id,
            &at,
            &context_key
        )
    }

    async fn check_handoff(&self, request: &HandoffRequest) -> Result<(), PersistError> {
        let request = request.clone();
        dispatch!(self, Store::check_handoff, &request)
    }

    async fn admit_handoff_turn(
        &self,
        task: &TaskRecord,
        admission: &Admission,
        new: &NewHandoff,
        fingerprint: &str,
    ) -> Result<(TaskRecord, bool), PersistError> {
        let task = task.to_owned();
        let admission = admission.to_owned();
        let new = new.to_owned();
        let fingerprint = fingerprint.to_owned();
        dispatch!(
            self,
            Store::admit_handoff_turn,
            &task,
            &admission,
            &new,
            &fingerprint
        )
    }

    async fn handoffs(&self, session: &str) -> Result<Vec<Handoff>, PersistError> {
        let session = session.to_owned();
        dispatch!(self, Store::handoffs, &session)
    }

    async fn handoff(&self, id: &str) -> Result<Option<Handoff>, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::handoff, &id)
    }

    async fn pending_handoff_sessions(&self) -> Result<Vec<String>, PersistError> {
        dispatch!(self, Store::pending_handoff_sessions)
    }

    async fn handoff_batch(&self, session: &str) -> Result<Vec<WakeItem>, PersistError> {
        let session = session.to_owned();
        dispatch!(self, Store::handoff_batch, &session)
    }

    async fn admit_handoff_wake(
        &self,
        task: &TaskRecord,
        items: &[WakeItem],
        key: &str,
        fingerprint: &str,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let items = items.to_owned();
        let key = key.to_owned();
        let fingerprint = fingerprint.to_owned();
        dispatch!(
            self,
            Store::admit_handoff_wake,
            &task,
            &items,
            &key,
            &fingerprint
        )
    }

    async fn enqueue_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
    ) -> Result<(TaskRecord, bool), PersistError> {
        let task = task.to_owned();
        let idempotency =
            idempotency.map(|(field0, field1)| (field0.to_owned(), field1.to_owned()));
        dispatch!(
            self,
            Store::enqueue_task,
            &task,
            idempotency
                .as_ref()
                .map(|(field0, field1)| (field0.as_str(), field1.as_str()))
        )
    }

    async fn channel_event_exists(
        &self,
        channel_id: &str,
        event_id: &str,
    ) -> Result<bool, PersistError> {
        let channel_id = channel_id.to_owned();
        let event_id = event_id.to_owned();
        dispatch!(self, Store::channel_event_exists, &channel_id, &event_id)
    }

    async fn enqueue_channel_task(
        &self,
        channel_id: &str,
        event_id: &str,
        task: &TaskRecord,
        idempotency: (&str, &str),
        binding: &provenance::SessionProvenance,
    ) -> Result<Option<TaskRecord>, PersistError> {
        let channel_id = channel_id.to_owned();
        let event_id = event_id.to_owned();
        let task = task.to_owned();
        let binding = binding.clone();
        let (key, fingerprint) = (idempotency.0.to_owned(), idempotency.1.to_owned());
        dispatch!(
            self,
            Store::enqueue_channel_task,
            &channel_id,
            &event_id,
            &task,
            (key.as_str(), fingerprint.as_str()),
            &binding
        )
    }

    async fn admit_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
    ) -> Result<(TaskRecord, bool), PersistError> {
        let task = task.to_owned();
        let idempotency =
            idempotency.map(|(field0, field1)| (field0.to_owned(), field1.to_owned()));
        let admission = admission.to_owned();
        dispatch!(
            self,
            Store::admit_task,
            &task,
            idempotency
                .as_ref()
                .map(|(field0, field1)| (field0.as_str(), field1.as_str())),
            &admission
        )
    }

    async fn replay_task(
        &self,
        task: &TaskRecord,
        key: &str,
        fingerprint: &str,
        admission: &Admission,
        harness_id: Option<String>,
        default_model: Option<String>,
    ) -> Result<Option<(TaskRecord, Option<provenance::SessionProvenance>)>, PersistError> {
        let task = task.to_owned();
        let key = key.to_owned();
        let fingerprint = fingerprint.to_owned();
        let admission = admission.to_owned();
        dispatch!(
            self,
            Store::replay_task,
            &task,
            key.as_str(),
            fingerprint.as_str(),
            &admission,
            harness_id,
            default_model
        )
    }

    async fn commit_run_batch(
        &self,
        runs: &[(TaskRecord, Admission)],
        checkpoints: &[super::RunCheckpoint],
    ) -> Result<(), PersistError> {
        let runs = runs.to_vec();
        let checkpoints = checkpoints.to_vec();
        dispatch!(self, Store::commit_run_batch, &runs, &checkpoints)
    }

    async fn prepare_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let message = message.to_owned();
        dispatch!(self, Store::prepare_prompt_attempt, &task, &message)
    }

    async fn start_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let message = message.to_owned();
        dispatch!(self, Store::start_prompt_attempt, &task, &message)
    }

    async fn record_sent_prompt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        let (task, message) = (task.clone(), message.clone());
        dispatch!(self, Store::record_sent_prompt, &task, &message)
    }

    async fn append_prompt_delta(
        &self,
        task: &TaskRecord,
        event: &EventRecord,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let event = event.to_owned();
        dispatch!(self, Store::append_prompt_delta, &task, &event)
    }

    async fn cancel_task(&self, id: &str, at: &str) -> Result<Option<TaskRecord>, PersistError> {
        let id = id.to_owned();
        let at = at.to_owned();
        dispatch!(self, Store::cancel_task, &id, &at)
    }

    async fn link_run(
        &self,
        run: &str,
        parent: &str,
        on_parent_cancel: &str,
        at: &str,
    ) -> Result<RunLink, PersistError> {
        let (run, parent) = (run.to_owned(), parent.to_owned());
        let (policy, at) = (on_parent_cancel.to_owned(), at.to_owned());
        dispatch!(self, Store::link_run, &run, &parent, &policy, &at)
    }

    async fn run_parent(&self, run: &str) -> Result<Option<RunLink>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, Store::run_parent, &run)
    }

    async fn run_children(&self, run: &str) -> Result<Vec<RunLink>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, Store::run_children, &run)
    }

    async fn set_goal(
        &self,
        root: &str,
        objective: &str,
        limits: &GoalLimits,
        at: &str,
    ) -> Result<Goal, PersistError> {
        let (root, objective) = (root.to_owned(), objective.to_owned());
        let (limits, at) = (limits.to_owned(), at.to_owned());
        dispatch!(self, Store::set_goal, &root, &objective, &limits, &at)
    }

    async fn goal_for_run(&self, run: &str) -> Result<Option<(Goal, GoalUsage)>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, Store::goal_for_run, &run)
    }

    async fn import_session(
        &self,
        session: &SessionRecord,
        messages: &[MessageRecord],
        identity: Option<(&str, &str, &str)>,
    ) -> Result<(SessionRecord, bool), PersistError> {
        let session = session.to_owned();
        let messages = messages.to_owned();
        let identity = identity.map(|(field0, field1, field2)| {
            (field0.to_owned(), field1.to_owned(), field2.to_owned())
        });
        dispatch!(
            self,
            Store::import_session,
            &session,
            &messages,
            identity.as_ref().map(|(field0, field1, field2)| (
                field0.as_str(),
                field1.as_str(),
                field2.as_str()
            ))
        )
    }

    async fn list_tasks(&self) -> Result<Vec<TaskRecord>, PersistError> {
        dispatch!(self, Store::list_tasks)
    }

    async fn get_task(&self, id: &str) -> Result<Option<TaskRecord>, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::get_task, &id)
    }

    fn get_task_blocking(&self, id: &str) -> Result<Option<TaskRecord>, PersistError> {
        let id = id.to_owned();
        self.execute_blocking(move |engine| engine.get_task_blocking(&id))
    }

    async fn append_usage(&self, usage: &UsageRecord) -> Result<(), PersistError> {
        let usage = usage.to_owned();
        dispatch!(self, Store::append_usage, &usage)
    }

    async fn list_usage(&self) -> Result<Vec<UsageRecord>, PersistError> {
        dispatch!(self, Store::list_usage)
    }
    async fn record_usage(&self, entry: UsageEntry) -> Result<(UsageRecord, bool), PersistError> {
        dispatch!(self, Store::record_usage, entry)
    }
    async fn usage_page(&self, filter: UsageFilter) -> Result<UsagePage, PersistError> {
        dispatch!(self, Store::usage_page, filter)
    }

    async fn claim_next_task(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
    ) -> Result<Option<TaskRecord>, PersistError> {
        let now = now.to_owned();
        let lease_until = lease_until.to_owned();
        let lease_owner = lease_owner.to_owned();
        dispatch!(
            self,
            Store::claim_next_task,
            &now,
            &lease_until,
            &lease_owner
        )
    }

    async fn admit_quota(
        &self,
        subject: &quota::Subject,
        resource: quota::Resource,
        limits: quota::Limits,
        utc_seconds: i64,
    ) -> Result<Option<quota::Rejection>, PersistError> {
        if !subject.permits(&self.scope.id) {
            return Err(PersistError::InvalidInput(
                "quota subject belongs to another tenant",
            ));
        }
        let subject = subject.clone();
        dispatch!(
            self,
            Store::admit_quota,
            &subject,
            resource,
            limits,
            utc_seconds
        )
    }

    async fn claim_scheduled(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
        exclude_runtimes: &[String],
        limits: Option<quota::Limits>,
    ) -> Result<Option<(TaskRecord, quota::Subject)>, PersistError> {
        let now = now.to_owned();
        let lease_until = lease_until.to_owned();
        let lease_owner = lease_owner.to_owned();
        let exclude_runtimes = exclude_runtimes.to_vec();
        let claimed = dispatch!(
            self,
            Store::claim_scheduled,
            &now,
            &lease_until,
            &lease_owner,
            &exclude_runtimes,
            limits
        )?;
        Ok(claimed.map(|(task, subject)| (task, subject.in_tenant(&self.scope.id))))
    }

    async fn sync_waiting_for_runtime_capacity(
        &self,
        now: &str,
        saturated_runtimes: &[String],
    ) -> Result<Vec<String>, PersistError> {
        let now = now.to_owned();
        let saturated_runtimes = saturated_runtimes.to_vec();
        dispatch!(
            self,
            Store::sync_waiting_for_runtime_capacity,
            &now,
            &saturated_runtimes
        )
    }

    async fn waiting_for_runtime_capacity_ids(&self) -> Result<Vec<String>, PersistError> {
        dispatch!(self, Store::waiting_for_runtime_capacity_ids)
    }

    async fn set_task_waiting_reason(
        &self,
        id: &str,
        reason: Option<&str>,
    ) -> Result<bool, PersistError> {
        let id = id.to_owned();
        let reason = reason.map(str::to_owned);
        dispatch!(self, Store::set_task_waiting_reason, &id, reason.as_deref())
    }

    async fn recover_running_tasks(&self, now: &str) -> Result<usize, PersistError> {
        let now = now.to_owned();
        dispatch!(self, Store::recover_running_tasks, &now)
    }

    async fn renew_task_lease(
        &self,
        task: &TaskRecord,
        now: &str,
        lease_until: &str,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let now = now.to_owned();
        let lease_until = lease_until.to_owned();
        dispatch!(self, Store::renew_task_lease, &task, &now, &lease_until)
    }

    async fn checkpoint_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        revision: i64,
        checkpoint: Value,
    ) -> Result<i64, PersistError> {
        let task = task.to_owned();
        let at = at.to_owned();
        dispatch!(
            self,
            Store::checkpoint_team_task,
            &task,
            &at,
            revision,
            checkpoint
        )
    }

    async fn defer_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        until: &str,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let at = at.to_owned();
        let until = until.to_owned();
        dispatch!(self, Store::defer_team_task, &task, &at, &until)
    }

    async fn finish_claimed_task(
        &self,
        task: &TaskRecord,
        output: Option<&MessageRecord>,
        usage: Option<&UsageRecord>,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let output = output.cloned();
        let usage = usage.cloned();
        dispatch!(
            self,
            Store::finish_claimed_task,
            &task,
            output.as_ref(),
            usage.as_ref()
        )
    }

    async fn requeue_claimed_task(
        &self,
        task: &TaskRecord,
        agent_id: &str,
        context: &Value,
        options_json: Option<&str>,
        at: &str,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let context = context.clone();
        let agent_id = agent_id.to_owned();
        let options_json = options_json.map(str::to_owned);
        let at = at.to_owned();
        dispatch!(
            self,
            Store::requeue_claimed_task,
            &task,
            &agent_id,
            &context,
            options_json.as_deref(),
            &at
        )
    }

    async fn append_message(&self, message: &MessageRecord) -> Result<MessageRecord, PersistError> {
        let message = message.to_owned();
        dispatch!(self, Store::append_message, &message)
    }

    async fn event_page(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError> {
        let session_id = session_id.to_owned();
        let run_id = run_id.map(str::to_owned);
        dispatch!(
            self,
            Store::event_page,
            &session_id,
            run_id.as_deref(),
            after
        )
    }

    async fn event_cursor(&self, session_id: &str) -> Result<i64, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(self, Store::event_cursor, &session_id)
    }

    async fn list_messages(&self, session_id: &str) -> Result<Vec<MessageRecord>, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(self, Store::list_messages, &session_id)
    }

    async fn get_message(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<MessageRecord>, PersistError> {
        let session_id = session_id.to_owned();
        let id = id.to_owned();
        dispatch!(self, Store::get_message, &session_id, &id)
    }

    async fn message_content(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<String>, PersistError> {
        let session_id = session_id.to_owned();
        let id = id.to_owned();
        dispatch!(self, Store::message_content, &session_id, &id)
    }

    async fn upsert_run(&self, run: &RunRecord) -> Result<(), PersistError> {
        let run = run.to_owned();
        dispatch!(self, Store::upsert_run, &run)
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, PersistError> {
        dispatch!(self, Store::list_runs)
    }

    async fn get_run(&self, id: &str) -> Result<Option<RunRecord>, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::get_run, &id)
    }

    async fn append_event(&self, event: &EventRecord) -> Result<(), PersistError> {
        let event = event.to_owned();
        dispatch!(self, Store::append_event, &event)
    }

    async fn list_events(
        &self,
        session_id: &str,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(self, Store::list_events, &session_id, after)
    }

    async fn upsert_approval(&self, approval: &ApprovalRecord) -> Result<(), PersistError> {
        let approval = approval.to_owned();
        dispatch!(self, Store::upsert_approval, &approval)
    }

    async fn list_approvals(&self) -> Result<Vec<ApprovalRecord>, PersistError> {
        dispatch!(self, Store::list_approvals)
    }

    async fn decide_pending_approval(
        &self,
        approval: &ApprovalRecord,
    ) -> Result<bool, PersistError> {
        let approval = approval.to_owned();
        dispatch!(self, Store::decide_pending_approval, &approval)
    }

    async fn get_approval(&self, id: &str) -> Result<Option<ApprovalRecord>, PersistError> {
        let id = id.to_owned();
        dispatch!(self, Store::get_approval, &id)
    }

    async fn remember_channel_event(
        &self,
        channel_id: &str,
        platform_event_id: &str,
    ) -> Result<bool, PersistError> {
        let channel_id = channel_id.to_owned();
        let platform_event_id = platform_event_id.to_owned();
        dispatch!(
            self,
            Store::remember_channel_event,
            &channel_id,
            &platform_event_id
        )
    }

    async fn visible_context_client(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(self, Store::visible_context_client, &session_id)
    }

    async fn search_context_history(
        &self,
        agent_id: Option<&str>,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ContextHit>, PersistError> {
        let agent_id = agent_id.map(str::to_owned);
        let session_id = session_id.map(str::to_owned);
        let query = query.to_owned();
        dispatch!(
            self,
            Store::search_context_history,
            agent_id.as_deref(),
            session_id.as_deref(),
            &query,
            limit
        )
    }

    async fn context_tool_receipts(
        &self,
        session_id: &str,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ToolReceipt>, PersistError> {
        let session_id = session_id.to_owned();
        let run_id = run_id.to_owned();
        dispatch!(
            self,
            Store::context_tool_receipts,
            &session_id,
            &run_id,
            limit
        )
    }

    async fn search_messages_fts(
        &self,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<cuemesh_core::mesh::MemorySearchHit>, PersistError> {
        let session_id = session_id.map(str::to_owned);
        let query = query.to_owned();
        dispatch!(
            self,
            Store::search_messages_fts,
            session_id.as_deref(),
            &query,
            limit
        )
    }

    async fn read_message_window(
        &self,
        session_id: &str,
        from_seq: i64,
        to_seq: i64,
        limit: usize,
    ) -> Result<Vec<MessageRecord>, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(
            self,
            Store::read_message_window,
            &session_id,
            from_seq,
            to_seq,
            limit
        )
    }

    async fn query_memory_readonly(&self, sql: &str, limit: usize) -> Result<Value, PersistError> {
        let sql = sql.to_owned();
        dispatch!(self, Store::query_memory_readonly, &sql, limit)
    }

    fn snapshot_database(&self, _destination: &Path) -> Result<(), PersistError> {
        Err(PersistError::BackupBackend)
    }

    async fn sync_identity(&self) -> Result<SyncIdentity, PersistError> {
        dispatch!(self, Store::sync_identity)
    }

    async fn set_sync_role(
        &self,
        role: SyncRole,
        hub_origin: Option<&str>,
    ) -> Result<SyncIdentity, PersistError> {
        let hub_origin = hub_origin.map(str::to_owned);
        dispatch!(self, Store::set_sync_role, role, hub_origin.as_deref())
    }

    async fn bind_hub_lineage(&self, hub_lineage: &str) -> Result<(), PersistError> {
        let hub_lineage = hub_lineage.to_owned();
        dispatch!(self, Store::bind_hub_lineage, &hub_lineage)
    }

    async fn outbox_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<SyncRecord>, PersistError> {
        dispatch!(self, Store::outbox_batch, after, limit)
    }

    async fn ack_outbox(
        &self,
        acked_through: i64,
        results: &[SyncResult],
    ) -> Result<(), PersistError> {
        let results = results.to_owned();
        dispatch!(self, Store::ack_outbox, acked_through, &results)
    }

    async fn backfill_step(&self, limit: usize) -> Result<bool, PersistError> {
        dispatch!(self, Store::backfill_step, limit)
    }

    async fn hub_apply_push(
        &self,
        node_id: &str,
        records: &[SyncRecord],
    ) -> Result<SyncPushOutcome, PersistError> {
        let node_id = node_id.to_owned();
        let records = records.to_owned();
        dispatch!(self, Store::hub_apply_push, &node_id, &records)
    }

    async fn hub_changes(
        &self,
        after: i64,
        limit: usize,
        exclude_node: &str,
    ) -> Result<SyncChangePage, PersistError> {
        let exclude_node = exclude_node.to_owned();
        dispatch!(self, Store::hub_changes, after, limit, &exclude_node)
    }

    async fn node_apply_changes(
        &self,
        changes: &[SyncChange],
        next_after: i64,
    ) -> Result<(), PersistError> {
        let changes = changes.to_owned();
        dispatch!(self, Store::node_apply_changes, &changes, next_after)
    }

    async fn sync_status(&self) -> Result<SyncStatus, PersistError> {
        dispatch!(self, Store::sync_status)
    }

    async fn list_conflicts(&self, open_only: bool) -> Result<Vec<SyncConflict>, PersistError> {
        dispatch!(self, Store::list_conflicts, open_only)
    }

    async fn resolve_conflict(
        &self,
        id: i64,
        resolution: ConflictResolution,
    ) -> Result<SyncConflict, PersistError> {
        dispatch!(self, Store::resolve_conflict, id, resolution)
    }

    async fn set_sync_error(&self, code: &str) -> Result<(), PersistError> {
        let code = code.to_owned();
        dispatch!(self, Store::set_sync_error, &code)
    }

    async fn set_sync_success(&self, at: &str) -> Result<(), PersistError> {
        let at = at.to_owned();
        dispatch!(self, Store::set_sync_success, &at)
    }

    async fn session_home(&self, session_id: &str) -> Result<Option<String>, PersistError> {
        let session_id = session_id.to_owned();
        dispatch!(self, Store::session_home, &session_id)
    }
}

#[async_trait]
impl WorkStore for PostgresStore {
    async fn workspaces(&self) -> Result<Vec<Workspace>, PersistError> {
        dispatch!(self, WorkStore::workspaces)
    }

    async fn save_workspace(&self, workspace: &Workspace) -> Result<(), PersistError> {
        let workspace = workspace.to_owned();
        dispatch!(self, WorkStore::save_workspace, &workspace)
    }

    async fn grants(&self, workspace: &str) -> Result<Vec<Grant>, PersistError> {
        let workspace = workspace.to_owned();
        dispatch!(self, WorkStore::grants, &workspace)
    }

    async fn invite(&self, grant: &Grant, hash: &str, expires: i64) -> Result<(), PersistError> {
        let grant = grant.to_owned();
        let hash = hash.to_owned();
        dispatch!(self, WorkStore::invite, &grant, &hash, expires)
    }

    async fn pair(
        &self,
        invite: &str,
        token: &str,
        at: i64,
    ) -> Result<Option<Grant>, PersistError> {
        let invite = invite.to_owned();
        let token = token.to_owned();
        dispatch!(self, WorkStore::pair, &invite, &token, at)
    }

    async fn credential(&self, token: &str) -> Result<Option<Grant>, PersistError> {
        let token = token.to_owned();
        dispatch!(self, WorkStore::credential, &token)
    }

    async fn revoke(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::revoke, &workspace, &id)
    }

    async fn items(&self, workspace: &str, after: &str) -> Result<Vec<WorkItem>, PersistError> {
        let workspace = workspace.to_owned();
        let after = after.to_owned();
        dispatch!(self, WorkStore::items, &workspace, &after)
    }

    async fn item(&self, workspace: &str, id: &str) -> Result<WorkItem, PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::item, &workspace, &id)
    }

    async fn create_item(&self, item: NewItem, actor: &str) -> Result<WorkItem, PersistError> {
        let actor = actor.to_owned();
        dispatch!(self, WorkStore::create_item, item, &actor)
    }

    async fn change_item(
        &self,
        workspace: &str,
        id: &str,
        revision: i64,
        status: Option<&str>,
        assignee: Option<Option<&str>>,
        actor: &str,
    ) -> Result<WorkItem, PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        let status = status.map(str::to_owned);
        let assignee = assignee.map(|value| value.map(str::to_owned));
        let actor = actor.to_owned();
        dispatch!(
            self,
            WorkStore::change_item,
            &workspace,
            &id,
            revision,
            status.as_deref(),
            assignee.as_ref().map(|value| value.as_deref()),
            &actor
        )
    }

    async fn timeline(
        &self,
        workspace: &str,
        id: &str,
        after: i64,
    ) -> Result<Vec<Value>, PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::timeline, &workspace, &id, after)
    }

    async fn runs_for_item(&self, workspace: &str, id: &str) -> Result<Vec<String>, PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::runs_for_item, &workspace, &id)
    }

    async fn enqueue_item_run(
        &self,
        workspace: &str,
        id: &str,
        key: &str,
        bot: &Bot,
        task: &TaskRecord,
        actor: &str,
    ) -> Result<String, PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        let key = key.to_owned();
        let bot = bot.to_owned();
        let task = task.to_owned();
        let actor = actor.to_owned();
        dispatch!(
            self,
            WorkStore::enqueue_item_run,
            &workspace,
            &id,
            &key,
            &bot,
            &task,
            &actor
        )
    }

    async fn triggers(&self, workspace: &str) -> Result<Vec<Trigger>, PersistError> {
        let workspace = workspace.to_owned();
        dispatch!(self, WorkStore::triggers, &workspace)
    }

    async fn trigger(&self, id: &str) -> Result<Trigger, PersistError> {
        let id = id.to_owned();
        dispatch!(self, WorkStore::trigger, &id)
    }

    async fn create_trigger(&self, trigger: &Trigger) -> Result<(), PersistError> {
        let trigger = trigger.to_owned();
        dispatch!(self, WorkStore::create_trigger, &trigger)
    }

    async fn event_sources(&self, workspace: &str) -> Result<Vec<EventSource>, PersistError> {
        let workspace = workspace.to_owned();
        dispatch!(self, WorkStore::event_sources, &workspace)
    }

    async fn event_source(&self, id: &str) -> Result<EventSource, PersistError> {
        let id = id.to_owned();
        dispatch!(self, WorkStore::event_source, &id)
    }

    async fn create_event_source(&self, source: &EventSource) -> Result<(), PersistError> {
        let source = source.to_owned();
        dispatch!(self, WorkStore::create_event_source, &source)
    }

    async fn disable_event_source(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::disable_event_source, &workspace, &id)
    }

    async fn matching_triggers(
        &self,
        workspace: &str,
        event_type: &str,
    ) -> Result<Vec<Trigger>, PersistError> {
        let workspace = workspace.to_owned();
        let event_type = event_type.to_owned();
        dispatch!(self, WorkStore::matching_triggers, &workspace, &event_type)
    }

    async fn disable_trigger(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        let workspace = workspace.to_owned();
        let id = id.to_owned();
        dispatch!(self, WorkStore::disable_trigger, &workspace, &id)
    }

    async fn deliveries(
        &self,
        workspace: &str,
        trigger: &str,
        after: &str,
    ) -> Result<Vec<Delivery>, PersistError> {
        let workspace = workspace.to_owned();
        let trigger = trigger.to_owned();
        let after = after.to_owned();
        dispatch!(self, WorkStore::deliveries, &workspace, &trigger, &after)
    }

    async fn delivery(
        &self,
        trigger: &str,
        event: &str,
        digest: &str,
    ) -> Result<Option<Delivery>, PersistError> {
        let trigger = trigger.to_owned();
        let event = event.to_owned();
        let digest = digest.to_owned();
        dispatch!(self, WorkStore::delivery, &trigger, &event, &digest)
    }

    async fn receive(
        &self,
        trigger: &Trigger,
        event: &str,
        digest: &str,
        item: NewItem,
        dispatch: Option<(&Bot, &TaskRecord)>,
    ) -> Result<Delivery, PersistError> {
        let trigger = trigger.to_owned();
        let event = event.to_owned();
        let digest = digest.to_owned();
        let dispatch = dispatch.map(|(field0, field1)| (field0.to_owned(), field1.to_owned()));
        dispatch!(
            self,
            WorkStore::receive,
            &trigger,
            &event,
            &digest,
            item,
            dispatch.as_ref().map(|(field0, field1)| (field0, field1))
        )
    }

    async fn artifact_versions(
        &self,
        workspace: &str,
        item: &str,
    ) -> Result<Vec<ArtifactVersion>, PersistError> {
        let workspace = workspace.to_owned();
        let item = item.to_owned();
        dispatch!(self, WorkStore::artifact_versions, &workspace, &item)
    }

    async fn upload_artifact(
        &self,
        workspace: &str,
        item: &str,
        upload: Upload,
        actor: &str,
    ) -> Result<ArtifactVersion, PersistError> {
        let workspace = workspace.to_owned();
        let item = item.to_owned();
        let actor = actor.to_owned();
        dispatch!(
            self,
            WorkStore::upload_artifact,
            &workspace,
            &item,
            upload,
            &actor
        )
    }

    async fn download_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
    ) -> Result<(ArtifactVersion, Vec<u8>), PersistError> {
        let workspace = workspace.to_owned();
        let item = item.to_owned();
        let artifact = artifact.to_owned();
        dispatch!(
            self,
            WorkStore::download_artifact,
            &workspace,
            &item,
            &artifact,
            version
        )
    }

    async fn review_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
        review: ArtifactDecision<'_>,
    ) -> Result<ArtifactVersion, PersistError> {
        let workspace = workspace.to_owned();
        let item = item.to_owned();
        let artifact = artifact.to_owned();
        let actor = review.actor.to_owned();
        let decision = review.decision.to_owned();
        let note = review.note.to_owned();
        dispatch!(
            self,
            WorkStore::review_artifact,
            &workspace,
            &item,
            &artifact,
            version,
            ArtifactDecision {
                actor: &actor,
                decision: &decision,
                note: &note
            }
        )
    }
}
