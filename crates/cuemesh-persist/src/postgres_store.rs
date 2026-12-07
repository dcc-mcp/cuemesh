use super::work::*;
use super::*;
use native_tls::{Certificate, TlsConnector};
use postgres::config::SslMode;
use postgres_native_tls::MakeTlsConnector;
use std::thread;
use tokio::sync::{mpsc, oneshot};

type Operation = Box<dyn FnOnce(Result<&RelationalStore, PersistError>) + Send>;
const MIGRATIONS: &[&str] = &[
    include_str!("postgres/001_initial.sql"),
    include_str!("postgres/002_task_lease_generation.sql"),
];
const MAX_POOL_SIZE: usize = 32;

/// Runs relational operations on bounded workers, each owning a PostgreSQL connection.
pub struct PostgresStore {
    operations: mpsc::Sender<Operation>,
}

impl PostgresStore {
    pub const DEFAULT_POOL_SIZE: usize = 4;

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
        for index in 0..size {
            let connector = Arc::clone(&connector);
            let queue = Arc::clone(&queue);
            let started = started.clone();
            thread::Builder::new()
                .name(format!("cuemesh-postgres-{}", index + 1))
                .spawn(move || run_worker(&connector, &queue, started))?;
        }
        drop(started);
        for _ in 0..size {
            startup.recv().await.ok_or(PersistError::PostgresWorker)??;
        }
        Ok(Self { operations })
    }

    async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RelationalStore) -> Result<T, PersistError> + Send + 'static,
    ) -> Result<T, PersistError> {
        let (send, receive) = oneshot::channel();
        self.operations
            .send(Box::new(move |engine| {
                let _ = send.send(engine.and_then(operation));
            }))
            .await
            .map_err(|_| PersistError::PostgresWorker)?;
        receive.await.map_err(|_| PersistError::PostgresWorker)?
    }
}

fn run_worker(
    connector: &ConnectionConfig,
    queue: &Mutex<mpsc::Receiver<Operation>>,
    started: mpsc::Sender<Result<(), PersistError>>,
) {
    let engine = match connector.connect() {
        Ok(connection) => RelationalStore {
            connection: Arc::new(Mutex::new(connection)),
        },
        Err(error) => {
            let _ = started.blocking_send(Err(error));
            return;
        }
    };
    if started.blocking_send(Ok(())).is_err() {
        return;
    }
    drop(started);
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
            if connection.is_closed() {
                *connection = connector.connect()?;
            }
            Ok(&engine)
        });
        operation(ready);
    }
}

struct ConnectionConfig {
    config: postgres::Config,
    tls: MakeTlsConnector,
}

impl ConnectionConfig {
    fn connect(&self) -> Result<db::Connection, PersistError> {
        let client = self
            .config
            .connect(self.tls.clone())
            .map_err(|error| db::Error::postgres("connection", error))?;
        Ok(db::Connection::postgres(client))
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
    let transaction = connection.begin(true)?;
    transaction.execute_batch(
        "CREATE TABLE IF NOT EXISTS cuemesh_schema_migrations (version BIGINT PRIMARY KEY)",
    )?;
    let present: i64 = transaction.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM cuemesh_schema_migrations",
        params![],
        |row| row.get(0),
    )?;
    if present > MIGRATIONS.len() as i64 {
        return Err(PersistError::Conflict(
            "PostgreSQL schema requires a newer CueMesh version",
        ));
    }
    for (index, migration) in MIGRATIONS.iter().enumerate().skip(present as usize) {
        transaction.execute_batch(migration)?;
        transaction.execute(
            "INSERT INTO cuemesh_schema_migrations(version) VALUES (?1)",
            [(index + 1) as i64],
        )?;
    }
    transaction.commit()?;
    Ok(())
}

macro_rules! dispatch {
    ($store:ident, $operation:path $(, $arg:expr)*) => {
        $store.execute(move |engine| futures_executor::block_on($operation(engine $(, $arg)*))).await
    };
}

#[async_trait]
impl Store for PostgresStore {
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

    async fn merge_settings(
        &self,
        key: &str,
        revision: i64,
        patch: Value,
    ) -> Result<(i64, Value), PersistError> {
        let key = key.to_owned();
        dispatch!(self, Store::merge_settings, &key, revision, patch)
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

    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, PersistError> {
        dispatch!(self, Store::list_sessions)
    }

    async fn session_titles(&self) -> Result<BTreeMap<String, String>, PersistError> {
        dispatch!(self, Store::session_titles)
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

    async fn start_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        let task = task.to_owned();
        let message = message.to_owned();
        dispatch!(self, Store::start_prompt_attempt, &task, &message)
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

    async fn append_usage(&self, usage: &UsageRecord) -> Result<(), PersistError> {
        let usage = usage.to_owned();
        dispatch!(self, Store::append_usage, &usage)
    }

    async fn list_usage(&self) -> Result<Vec<UsageRecord>, PersistError> {
        dispatch!(self, Store::list_usage)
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
