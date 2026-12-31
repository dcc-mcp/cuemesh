pub mod app_registry;
pub mod artifact_catalog;
pub mod backup;
mod bots;
pub mod coding_thread;
pub mod connector_receipts;
pub mod context_index;
pub mod history_embeddings;
pub mod live;
pub use sync::hybrid;
mod local_model;
pub use local_model::local_agent_model;
mod db;
mod deployment;
pub use deployment::{deployment_key, stage_session_project};
mod feed;
mod subscription_migration;
mod subscriptions;
mod sync;
pub use feed::{AgentMemory, FeedEntry, FeedPage, MemoryPage, NewFeedEntry, NewMemory};
pub use subscriptions::{
    Subscription, SubscriptionCheckpoint, SubscriptionConfig, SubscriptionFilter, SubscriptionPage,
    SubscriptionView,
};
pub use sync::{
    ConflictResolution, SyncChange, SyncChangePage, SyncConflict, SyncIdentity, SyncPushOutcome,
    SyncRecord, SyncResult, SyncRole, SyncStatus, MAX_CHANGE_PAGE_BYTES,
};

pub mod external_wakes;
mod goals;
mod handoff;
pub use handoff::{Handoff, HandoffChange, HandoffRequest, NewHandoff, ReturnReason, WakeItem};
mod inbox;
pub mod issues;
mod lineage;
pub mod memory_fts;
mod notification;
mod postgres_store;
pub mod provenance;
pub mod quota;
mod reconciliation;
mod resume;
pub mod run_control;
mod sqlite_migration;
pub use sqlite_migration::set_embedded_normal_synchronous;
mod steer;
pub use steer::{SteerInput, SteerStore};
pub mod task_checkpoints;
mod turns;
mod usage;
pub mod user_tasks;
pub mod work;
pub use bots::{Bot, BotConfig, BotSchedule, ScheduleConfig};
pub use goals::{Admission, Goal, GoalLimits, GoalUsage, GOAL_LIMIT_ERROR};
pub use inbox::{InboxEdit, InboxFilter};
pub use lineage::{RunLink, ABANDON, REQUEST_CANCEL};
pub use postgres_store::{ImportReport, PostgresStore};

use async_trait::async_trait;
use chrono::Utc;
use cuemesh_core::app_registry_contract::{AppDefinition, AppMutation, AppScope};
use cuemesh_core::usage::{UsageEntry, UsageFilter, UsagePage};
use cuemesh_core::{
    ApprovalRecord, EventRecord, MessageRecord, RunRecord, SessionRecord, TaskRecord, UsageRecord,
};
use db::{Connection, OptionalExtension};
use rusqlite::{params, TransactionBehavior};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use turns::TASK_COLUMNS;

#[derive(Debug, Error)]
pub enum PersistError {
    #[error("revision is stale")]
    StaleRevision,
    #[error("Handoff {handoff_id} returned to the main agent: {reason}")]
    HandoffReturned {
        handoff_id: String,
        reason: ReturnReason,
    },
    #[error("file operation failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    Relational(#[from] db::Error),
    #[error("CueMesh snapshots are supported for SQLite only. Use PostgreSQL backup tools for PostgreSQL.")]
    BackupBackend,
    #[error("PostgreSQL persistence worker unavailable")]
    PostgresWorker,
    #[error("PostgreSQL pool size must be between 1 and {max}")]
    PostgresPoolSize { max: usize },
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("record not found: {0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(&'static str),
    #[error("{0}")]
    InvalidInput(&'static str),
    #[error(transparent)]
    AppRegistry(#[from] cuemesh_core::app_registry_contract::AppRegistryError),
    #[error("database lock poisoned")]
    LockPoisoned,
}

/// An exact replacement guarded by the current revision. Revision zero creates
/// a new record, so simultaneous admissions cannot claim the same request.
#[derive(Debug, Clone)]
pub struct RunCheckpoint {
    pub key: String,
    pub revision: i64,
    pub value: Value,
}

/// Trusted account administration, separate from normal tenant operations.
/// A local store uses a different file for each account and has no such handle.
#[async_trait]
pub trait TenantStorage: Send + Sync {
    fn validate_role(&self) -> Result<(), PersistError>;
    /// Only a verified hub grant may project the operator's central memory
    /// tables. This capability cannot be used as an ordinary account store.
    fn hub_memories(
        &self,
        binding: &hybrid::Binding,
        team: hybrid::TeamAccess,
    ) -> Result<Arc<dyn hybrid::HybridStore>, PersistError>;
    async fn open_tenant(
        &self,
        principal: &cuemesh_core::platform::Principal,
    ) -> Result<Arc<dyn Store>, PersistError>;
    async fn purge_tenant(&self, tenant: &str) -> Result<(), PersistError>;
}

#[async_trait]
pub trait Store:
    work::WorkStore
    + SteerStore
    + hybrid::HybridStore
    + external_wakes::ExternalWakeStore
    + task_checkpoints::CheckpointStore
    + user_tasks::UserTaskStore
    + run_control::ControlStore
    + artifact_catalog::library::registration::PublicationStore
    + Send
    + Sync
{
    /// Local write notifications; remote writers are reconciled on a slow idle tick.
    fn event_topics(&self) -> Option<live::Topics<()>> {
        None
    }

    /// Local deployments keep the existing account-private sidecar files.
    fn artifact_catalog(
        &self,
        _space: artifact_catalog::Space,
    ) -> Option<artifact_catalog::Catalog> {
        None
    }

    fn tenants(&self) -> Option<&dyn TenantStorage> {
        None
    }

    /// Optional local derived index. Remote stores keep their native text path.
    fn history_embeddings(&self) -> Option<history_embeddings::HistoryEmbeddings> {
        None
    }

    fn database_backend(&self) -> &'static str {
        "sqlite"
    }

    fn supports_local_backups(&self) -> bool {
        true
    }

    /// Internal app metadata storage. Callers must authorize the resolved scope
    /// before selecting the account-private store; this is not a route or grant.
    async fn app_registration(
        &self,
        scope: &AppScope,
        app_id: &str,
    ) -> Result<AppDefinition, PersistError>;
    async fn app_registrations(
        &self,
        scope: &AppScope,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<AppDefinition>, PersistError>;
    async fn mutate_app_registration(
        &self,
        scope: &AppScope,
        request: &AppMutation,
        registration_id: Option<&str>,
    ) -> Result<app_registry::AppMutationReceipt, PersistError>;

    /// Durable 5-tuple idempotent connector receipt operations mirroring
    /// `cuemesh_core::connector_contract::ReceiptLedger`.
    async fn lookup_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        now_epoch_secs: i64,
        window_secs: Option<i64>,
    ) -> Result<cuemesh_core::connector_contract::ReplayDecision, PersistError>;
    async fn record_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        receipt: &cuemesh_core::connector_contract::InvocationReceipt,
        recorded_at_epoch_secs: i64,
        dedupe_window_secs: Option<i64>,
    ) -> Result<cuemesh_core::connector_contract::InvocationReceipt, PersistError>;
    async fn transition_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        next_status: cuemesh_core::connector_contract::ReceiptStatus,
        error: Option<cuemesh_core::connector_contract::SanitizedError>,
        updated_at_epoch_secs: i64,
    ) -> Result<cuemesh_core::connector_contract::InvocationReceipt, PersistError>;

    async fn issue_snapshot(
        &self,
        selection: issues::IssueSelection,
    ) -> Result<issues::IssueSnapshot, PersistError>;
    async fn commit_issues(
        &self,
        revision: i64,
        next_seq: u64,
        changes: Vec<cuemesh_core::work_tracker::IssueRecord>,
    ) -> Result<(), PersistError>;
    async fn delete_issues(&self, revision: i64, ids: Vec<String>) -> Result<(), PersistError>;
    async fn issue_page(
        &self,
        filter: issues::IssueFilter,
    ) -> Result<issues::IssuePage, PersistError>;
    async fn issue_detail(&self, id: &str) -> Result<issues::IssueDetail, PersistError>;
    async fn issue_counts(&self) -> Result<issues::IssueCounts, PersistError>;

    async fn migrate(&self) -> Result<(), PersistError>;
    async fn subscriptions(&self) -> Result<Vec<Subscription>, PersistError>;
    async fn subscription(&self, id: &str) -> Result<Subscription, PersistError>;
    async fn put_subscription(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        config: SubscriptionConfig,
    ) -> Result<Subscription, PersistError>;
    async fn remove_subscription(&self, id: &str, revision: i64) -> Result<(), PersistError>;
    async fn subscription_history(
        &self,
        id: &str,
        revision: i64,
        before: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError>;
    async fn subscription_events(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError>;
    async fn subscription_checkpoint(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
    ) -> Result<SubscriptionCheckpoint, PersistError>;
    async fn ack_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        seq: i64,
    ) -> Result<SubscriptionCheckpoint, PersistError>;
    async fn bootstrap_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError>;
    async fn append_feed(&self, entry: NewFeedEntry) -> Result<FeedEntry, PersistError>;
    async fn list_feed(
        &self,
        agent_id: Option<&str>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<FeedPage, PersistError>;
    async fn add_memory(
        &self,
        agent_id: &str,
        memory: NewMemory,
    ) -> Result<AgentMemory, PersistError>;
    async fn hot_memories(&self, agent_id: &str, limit: usize) -> Result<MemoryPage, PersistError>;
    async fn memory_revision(&self, agent_id: &str) -> Result<i64, PersistError>;
    async fn remove_memory(&self, agent_id: &str, id: i64) -> Result<bool, PersistError>;
    async fn bots(&self) -> Result<Vec<Bot>, PersistError>;
    async fn bot(&self, id: &str) -> Result<Bot, PersistError>;
    async fn save_bot(&self, bot: &Bot) -> Result<Bot, PersistError>;
    async fn bot_schedules(&self, bot_id: &str) -> Result<Vec<BotSchedule>, PersistError>;
    async fn save_bot_schedule(&self, schedule: &BotSchedule) -> Result<BotSchedule, PersistError>;
    async fn due_bot_schedules(&self, at: i64) -> Result<Vec<(Bot, BotSchedule)>, PersistError>;
    async fn dispatch_bot_schedule(
        &self,
        bot: &Bot,
        schedule: &BotSchedule,
        next_run: i64,
        task: Result<&TaskRecord, &str>,
    ) -> Result<(), PersistError>;
    async fn inbox_page(&self, filter: InboxFilter) -> Result<Value, PersistError>;
    async fn inbox_item(&self, id: &str) -> Result<Value, PersistError>;
    async fn edit_inbox(&self, id: &str, edit: InboxEdit) -> Result<Value, PersistError>;
    async fn inbox_changes(&self, after: i64) -> Result<Vec<(i64, String)>, PersistError>;
    async fn settings(&self, key: &str) -> Result<(i64, Value), PersistError>;
    /// Read several settings keys in one query. Missing keys are returned as
    /// `(0, {})`, matching `settings`. Used to avoid one lock/query per key
    /// when assembling a list (e.g. the agent directory).
    async fn settings_many(&self, keys: &[String]) -> Result<Vec<Value>, PersistError>;
    async fn merge_settings(
        &self,
        key: &str,
        revision: i64,
        patch: Value,
    ) -> Result<(i64, Value), PersistError>;
    /// Revision-checked full replacement of a settings snapshot (does not
    /// recursively merge prior keys, so cleared optional fields and evicted
    /// map entries are genuinely removed on subsequent reads).
    async fn replace_settings(
        &self,
        key: &str,
        revision: i64,
        value: Value,
    ) -> Result<(i64, Value), PersistError>;
    fn snapshot_database(&self, destination: &Path) -> Result<(), PersistError>;
    async fn plugin_overrides(
        &self,
        agent_id: &str,
    ) -> Result<BTreeMap<String, bool>, PersistError>;
    async fn set_plugin_enabled(
        &self,
        agent_id: &str,
        plugin_id: &str,
        enabled: bool,
    ) -> Result<(), PersistError>;
    async fn upsert_session(&self, session: &SessionRecord) -> Result<(), PersistError>;
    /// Atomically publish a separate coding thread, its first run and the originating receipt.
    async fn admit_coding_run(
        &self,
        request: &coding_thread::Admission,
    ) -> Result<TaskRecord, PersistError>;
    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, PersistError>;
    async fn session_titles(&self) -> Result<BTreeMap<String, String>, PersistError>;
    async fn get_session(&self, id: &str) -> Result<Option<SessionRecord>, PersistError>;
    async fn session_resume(&self, id: &str) -> Result<Value, PersistError>;
    /// Latest admitted (run ID, execution JSON) for a session. Exclude the
    /// executing run when checking the grant issued before its admission.
    async fn session_execution(
        &self,
        id: &str,
        excluding: Option<&str>,
    ) -> Result<Option<(String, String)>, PersistError>;
    async fn reconciliation_receipt(&self, session: &str, run: &str)
        -> Result<Value, PersistError>;
    async fn acknowledge_uncertain(
        &self,
        session: &str,
        run: &str,
        note: &str,
    ) -> Result<Value, PersistError>;
    async fn bind_channel_session(
        &self,
        channel_id: &str,
        conversation_id: &str,
        session: &SessionRecord,
    ) -> Result<(SessionRecord, bool), PersistError>;
    async fn upsert_task(&self, task: &TaskRecord) -> Result<(), PersistError>;
    /// Atomically replace one key inside a task's context JSON without
    /// overwriting unrelated task fields changed by concurrent writers.
    async fn patch_task_context(
        &self,
        id: &str,
        key: &str,
        value: &Value,
    ) -> Result<(), PersistError>;
    /// Atomically defer an unclaimed queued/retry-wait task (`attempts = 0`) to
    /// `until` and record `hold` under `context_key`, preserving its original
    /// `run_after` lower bound and unrelated task/context fields.
    async fn defer_queued_task(
        &self,
        id: &str,
        at: &str,
        until: &str,
        context_key: &str,
        hold: &Value,
    ) -> Result<bool, PersistError>;
    /// Atomically clear `context_key` on an unclaimed queued/retry-wait task
    /// (`attempts = 0`) and make it due at `at` without moving `run_after`
    /// earlier than its original requested start time.
    async fn release_queued_task_hold(
        &self,
        id: &str,
        at: &str,
        context_key: &str,
    ) -> Result<bool, PersistError>;

    /// Record an early refusal without opening a child session. Admission rechecks.
    async fn check_handoff(&self, request: &HandoffRequest) -> Result<(), PersistError>;

    /// Admit a managed child with its parent index and handoff in one transaction.
    async fn admit_handoff(
        &self,
        task: &TaskRecord,
        admission: &Admission,
        new: &NewHandoff,
        fingerprint: &str,
    ) -> Result<(), PersistError> {
        self.admit_handoff_turn(task, admission, new, fingerprint)
            .await
            .map(|_| ())
    }

    /// Return the committed task (which can be an earlier run on replay)
    /// and whether this call admitted new work.
    async fn admit_handoff_turn(
        &self,
        task: &TaskRecord,
        admission: &Admission,
        new: &NewHandoff,
        fingerprint: &str,
    ) -> Result<(TaskRecord, bool), PersistError>;

    async fn handoffs(&self, session: &str) -> Result<Vec<Handoff>, PersistError>;

    async fn handoff(&self, id: &str) -> Result<Option<Handoff>, PersistError>;

    async fn pending_handoff_sessions(&self) -> Result<Vec<String>, PersistError>;

    async fn handoff_batch(&self, session: &str) -> Result<Vec<WakeItem>, PersistError>;

    /// Returns false if the pending revisions changed or the parent became busy.
    async fn admit_handoff_wake(
        &self,
        task: &TaskRecord,
        items: &[WakeItem],
        key: &str,
        fingerprint: &str,
    ) -> Result<bool, PersistError>;

    async fn enqueue_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
    ) -> Result<(TaskRecord, bool), PersistError>;
    /// Skip previously accepted deliveries before resolving a mutable agent.
    async fn channel_event_exists(
        &self,
        channel_id: &str,
        event_id: &str,
    ) -> Result<bool, PersistError>;
    /// Commit the inbox receipt, prompt and first binding. None denotes a duplicate.
    async fn enqueue_channel_task(
        &self,
        channel_id: &str,
        event_id: &str,
        task: &TaskRecord,
        idempotency: (&str, &str),
        binding: &provenance::SessionProvenance,
    ) -> Result<Option<TaskRecord>, PersistError>;
    /// ADR 0006/0007: admit a run with its parent link and goal in one transaction.
    async fn admit_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
    ) -> Result<(TaskRecord, bool), PersistError>;
    /// Resolve a stored receipt under the same write reservation as admission,
    /// validating the submitted goal, options, schedule and parent lineage.
    async fn replay_task(
        &self,
        task: &TaskRecord,
        key: &str,
        fingerprint: &str,
        admission: &Admission,
        harness_id: Option<String>,
        default_model: Option<String>,
    ) -> Result<Option<(TaskRecord, Option<provenance::SessionProvenance>)>, PersistError>;
    /// Commit all queued tasks, lineage, goals and orchestration state together.
    async fn commit_run_batch(
        &self,
        runs: &[(TaskRecord, Admission)],
        checkpoints: &[RunCheckpoint],
    ) -> Result<(), PersistError>;

    /// Stage the transcript before local preflight. This is not a dispatch receipt.
    async fn prepare_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError>;
    async fn start_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError>;
    /// Record a completed or uncertain provider send. This is evidence,
    /// never permission to start an action while the run is taken over.
    async fn record_sent_prompt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError>;
    async fn append_prompt_delta(
        &self,
        task: &TaskRecord,
        event: &EventRecord,
    ) -> Result<bool, PersistError>;
    async fn cancel_task(&self, id: &str, at: &str) -> Result<Option<TaskRecord>, PersistError>;
    /// ADR 0006: record that `run` was started on behalf of `parent`.
    async fn link_run(
        &self,
        run: &str,
        parent: &str,
        on_parent_cancel: &str,
        at: &str,
    ) -> Result<RunLink, PersistError>;
    async fn run_parent(&self, run: &str) -> Result<Option<RunLink>, PersistError>;
    async fn run_children(&self, run: &str) -> Result<Vec<RunLink>, PersistError>;
    /// ADR 0007: attach a goal to the root run of a tree.
    async fn set_goal(
        &self,
        root: &str,
        objective: &str,
        limits: &GoalLimits,
        at: &str,
    ) -> Result<Goal, PersistError>;
    /// The goal governing `run`'s tree, with current usage.
    async fn goal_for_run(&self, run: &str) -> Result<Option<(Goal, GoalUsage)>, PersistError>;
    async fn import_session(
        &self,
        session: &SessionRecord,
        messages: &[MessageRecord],
        identity: Option<(&str, &str, &str)>,
    ) -> Result<(SessionRecord, bool), PersistError>;
    async fn list_tasks(&self) -> Result<Vec<TaskRecord>, PersistError>;
    async fn get_task(&self, id: &str) -> Result<Option<TaskRecord>, PersistError>;
    /// Synchronous task lookup for `spawn_blocking` workers that must not hold
    /// a Tokio runtime thread while querying SQLite.
    fn get_task_blocking(&self, id: &str) -> Result<Option<TaskRecord>, PersistError>;
    async fn append_usage(&self, usage: &UsageRecord) -> Result<(), PersistError>;
    async fn record_usage(&self, entry: UsageEntry) -> Result<(UsageRecord, bool), PersistError>;
    async fn usage_page(&self, filter: UsageFilter) -> Result<UsagePage, PersistError>;
    async fn list_usage(&self) -> Result<Vec<UsageRecord>, PersistError>;
    async fn claim_next_task(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
    ) -> Result<Option<TaskRecord>, PersistError>;
    /// Claim the oldest eligible task whose runtime/agent is not in `exclude_runtimes`,
    /// recording `waiting_for_runtime_capacity` on eligible tasks skipped due to saturation.
    async fn claim_next_task_excluding(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
        exclude_runtimes: &[String],
    ) -> Result<Option<TaskRecord>, PersistError> {
        Ok(self
            .claim_scheduled(now, lease_until, lease_owner, exclude_runtimes, None)
            .await?
            .map(|(task, _)| task))
    }

    async fn claim_scheduled(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
        exclude_runtimes: &[String],
        limits: Option<quota::Limits>,
    ) -> Result<Option<(TaskRecord, quota::Subject)>, PersistError>;

    async fn admit_quota(
        &self,
        subject: &quota::Subject,
        resource: quota::Resource,
        limits: quota::Limits,
        utc_seconds: i64,
    ) -> Result<Option<quota::Rejection>, PersistError>;

    /// Synchronize `waiting_for_runtime_capacity` across eligible queued/retry_wait tasks
    /// for the currently saturated runtime/agent keys and return their ordered task ids.
    async fn sync_waiting_for_runtime_capacity(
        &self,
        now: &str,
        saturated_runtimes: &[String],
    ) -> Result<Vec<String>, PersistError>;
    /// Read the ordered ids of queued/retry_wait tasks currently marked as waiting for
    /// runtime capacity without acquiring the database writer lock.
    async fn waiting_for_runtime_capacity_ids(&self) -> Result<Vec<String>, PersistError>;
    /// Record why an eligible queued task was skipped by the scheduler.
    async fn set_task_waiting_reason(
        &self,
        id: &str,
        reason: Option<&str>,
    ) -> Result<bool, PersistError>;
    async fn recover_running_tasks(&self, now: &str) -> Result<usize, PersistError>;
    async fn renew_task_lease(
        &self,
        task: &TaskRecord,
        now: &str,
        lease_until: &str,
    ) -> Result<bool, PersistError>;
    async fn checkpoint_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        revision: i64,
        checkpoint: Value,
    ) -> Result<i64, PersistError>;
    async fn defer_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        until: &str,
    ) -> Result<bool, PersistError>;
    async fn finish_claimed_task(
        &self,
        task: &TaskRecord,
        output: Option<&MessageRecord>,
        usage: Option<&UsageRecord>,
    ) -> Result<bool, PersistError>;
    /// Requeue a claimed run on another runtime under the caller's lease when
    /// the current attempt is proven free of unconfirmed external effects.
    /// Increments `lease_generation` so the original worker's heartbeat and
    /// completion cannot touch the requeued attempt.
    async fn requeue_claimed_task(
        &self,
        task: &TaskRecord,
        agent_id: &str,
        context: &Value,
        options_json: Option<&str>,
        at: &str,
    ) -> Result<bool, PersistError>;
    async fn append_message(&self, message: &MessageRecord) -> Result<MessageRecord, PersistError>;
    async fn event_page(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError>;
    async fn event_cursor(&self, session_id: &str) -> Result<i64, PersistError>;
    async fn list_messages(&self, session_id: &str) -> Result<Vec<MessageRecord>, PersistError>;
    /// Exact lookup within the caller's authorized session, including role, seq and context.
    async fn get_message(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<MessageRecord>, PersistError>;
    async fn message_content(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<String>, PersistError>;
    async fn upsert_run(&self, run: &RunRecord) -> Result<(), PersistError>;
    async fn list_runs(&self) -> Result<Vec<RunRecord>, PersistError>;
    async fn get_run(&self, id: &str) -> Result<Option<RunRecord>, PersistError>;
    async fn append_event(&self, event: &EventRecord) -> Result<(), PersistError>;
    async fn list_events(
        &self,
        session_id: &str,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError>;
    async fn upsert_approval(&self, approval: &ApprovalRecord) -> Result<(), PersistError>;
    async fn decide_pending_approval(
        &self,
        approval: &ApprovalRecord,
    ) -> Result<bool, PersistError>;
    async fn list_approvals(&self) -> Result<Vec<ApprovalRecord>, PersistError>;
    async fn get_approval(&self, id: &str) -> Result<Option<ApprovalRecord>, PersistError>;
    async fn remember_channel_event(
        &self,
        channel_id: &str,
        platform_event_id: &str,
    ) -> Result<bool, PersistError>;

    // ADR 0005 hybrid sync. Pure storage; the HTTP layer owns transport.
    async fn sync_identity(&self) -> Result<SyncIdentity, PersistError>;
    async fn set_sync_role(
        &self,
        role: SyncRole,
        hub_origin: Option<&str>,
    ) -> Result<SyncIdentity, PersistError>;
    async fn bind_hub_lineage(&self, hub_lineage: &str) -> Result<(), PersistError>;
    async fn outbox_batch(&self, after: i64, limit: usize)
        -> Result<Vec<SyncRecord>, PersistError>;
    async fn ack_outbox(
        &self,
        acked_through: i64,
        results: &[SyncResult],
    ) -> Result<(), PersistError>;
    async fn backfill_step(&self, limit: usize) -> Result<bool, PersistError>;
    async fn hub_apply_push(
        &self,
        node_id: &str,
        records: &[SyncRecord],
    ) -> Result<SyncPushOutcome, PersistError>;
    async fn hub_changes(
        &self,
        after: i64,
        limit: usize,
        exclude_node: &str,
    ) -> Result<SyncChangePage, PersistError>;
    async fn node_apply_changes(
        &self,
        changes: &[SyncChange],
        next_after: i64,
    ) -> Result<(), PersistError>;
    async fn sync_status(&self) -> Result<SyncStatus, PersistError>;
    async fn list_conflicts(&self, open_only: bool) -> Result<Vec<SyncConflict>, PersistError>;
    async fn resolve_conflict(
        &self,
        id: i64,
        resolution: ConflictResolution,
    ) -> Result<SyncConflict, PersistError>;
    async fn set_sync_error(&self, code: &str) -> Result<(), PersistError>;
    async fn set_sync_success(&self, at: &str) -> Result<(), PersistError>;
    async fn session_home(&self, session_id: &str) -> Result<Option<String>, PersistError>;

    /// Resolve a visible thread to its stored agent in this account.
    async fn visible_context_client(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, PersistError>;
    /// Scope by session ownership and visibility before applying the result limit.
    async fn search_context_history(
        &self,
        agent_id: Option<&str>,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ContextHit>, PersistError>;
    /// Project terminal tool metadata for one authorized run without streaming its log.
    async fn context_tool_receipts(
        &self,
        session_id: &str,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ToolReceipt>, PersistError>;

    async fn search_messages_fts(
        &self,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<cuemesh_core::mesh::MemorySearchHit>, PersistError>;
    async fn read_message_window(
        &self,
        session_id: &str,
        from_seq: i64,
        to_seq: i64,
        limit: usize,
    ) -> Result<Vec<MessageRecord>, PersistError>;
    async fn query_memory_readonly(&self, sql: &str, limit: usize) -> Result<Value, PersistError>;
}

/// Number of independent read connections kept alongside the single writer.
/// A read connection lets SELECTs run in parallel under SQLite WAL mode instead
/// of queueing behind the one write connection's mutex.
const READ_CONNECTIONS: usize = 8;

/// A pool of read-only SQLite connections. Each connection has its own mutex so
/// a single rusqlite `Connection` is never shared across threads (it is `!Sync`).
#[derive(Clone)]
struct ReadPool {
    connections: Arc<Vec<Mutex<Connection>>>,
    next: Arc<std::sync::atomic::AtomicUsize>,
}

impl ReadPool {
    fn open(path: &Path) -> Result<Self, PersistError> {
        let mut connections = Vec::with_capacity(READ_CONNECTIONS);
        for _ in 0..READ_CONNECTIONS {
            // These connections are read-only by convention (only read methods
            // borrow them). Open them read-write so WAL/-shm files work normally.
            let connection = rusqlite::Connection::open(path)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            connections.push(Mutex::new(Connection::sqlite_connection(connection)));
        }
        Ok(Self {
            connections: Arc::new(connections),
            next: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    fn open_memory(connection: &rusqlite::Connection) -> Result<Self, PersistError> {
        // An in-memory database is private to its connection, so a clone of the
        // primary connection cannot see its tables. Cache-table statements are
        // exercised by the file-backed tests; keep the in-memory store on the
        // writer for reads to avoid a permanently empty reader.
        let _ = connection;
        Ok(Self {
            connections: Arc::new(Vec::new()),
            next: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    fn connection(&self) -> Option<Result<std::sync::MutexGuard<'_, Connection>, PersistError>> {
        let connections = &self.connections;
        if connections.is_empty() {
            return None;
        }
        let index =
            self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % connections.len();
        Some(
            connections[index]
                .lock()
                .map_err(|_| PersistError::LockPoisoned),
        )
    }
}

#[derive(Clone)]
pub struct RelationalStore {
    connection: Arc<Mutex<Connection>>,
    // Joining a live read must not queue behind the SQLite writer.
    events: live::Topics<()>,
    /// `None` for PostgreSQL stores and in-memory SQLite stores.
    reads: Option<ReadPool>,
}

pub type SqliteStore = RelationalStore;

impl RelationalStore {
    pub const SCHEMA_VERSION: usize = sqlite_migration::SCHEMA_VERSION;

    fn from_connection(connection: Connection, reads: Option<ReadPool>) -> Self {
        Self {
            events: connection.events.clone(),
            connection: Arc::new(Mutex::new(connection)),
            reads,
        }
    }

    pub fn open(path: &Path) -> Result<Self, PersistError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        }
        let connection = rusqlite::Connection::open(path)?;
        sqlite_migration::configure(&connection)?;
        let reads = ReadPool::open(path)?;
        Ok(Self::from_connection(
            Connection::sqlite_connection(connection),
            Some(reads),
        ))
    }

    pub fn open_memory() -> Result<Self, PersistError> {
        let connection = rusqlite::Connection::open_in_memory()?;
        let reads = ReadPool::open_memory(&connection)?;
        Ok(Self::from_connection(
            Connection::sqlite_connection(connection),
            Some(reads),
        ))
    }

    fn connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>, PersistError> {
        self.connection
            .lock()
            .map_err(|_| PersistError::LockPoisoned)
    }

    /// Acquire a read connection when one is available, falling back to the
    /// primary connection (e.g. PostgreSQL or an in-memory store).
    fn read_connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>, PersistError> {
        if let Some(Some(guard)) = self.reads.as_ref().map(ReadPool::connection) {
            return guard;
        }
        self.connection()
    }
}

fn write_checkpoint(
    transaction: &Connection,
    checkpoint: &RunCheckpoint,
) -> Result<(), PersistError> {
    let value = checkpoint.value.to_string();
    let changed = if checkpoint.revision == 0 {
        transaction.execute(
            "INSERT INTO workspace_settings(key, revision, value) VALUES (?1, 1, ?2)
                     ON CONFLICT(key) DO NOTHING",
            params![checkpoint.key, value],
        )?
    } else {
        transaction.execute(
            "UPDATE workspace_settings SET revision = revision + 1, value = ?2
                     WHERE key = ?1 AND revision = ?3",
            params![checkpoint.key, value, checkpoint.revision],
        )?
    };
    if changed != 1 {
        return Err(PersistError::StaleRevision);
    }
    Ok(())
}

fn write_settings(connection: &Connection, key: &str, value: &Value) -> Result<(), PersistError> {
    connection.execute(
        "INSERT INTO workspace_settings(key, revision, value) VALUES (?1, 1, ?2)
         ON CONFLICT(key) DO UPDATE SET revision = workspace_settings.revision + 1, value = excluded.value",
        params![key, value.to_string()],
    )?;
    Ok(())
}

fn read_settings(connection: &Connection, key: &str) -> Result<(i64, Value), PersistError> {
    let entry: Option<(i64, String)> = connection
        .query_row(
            "SELECT revision, value FROM workspace_settings WHERE key = ?1",
            [key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match entry {
        Some((revision, value)) => Ok((revision, serde_json::from_str(&value)?)),
        None => Ok((0, serde_json::json!({}))),
    }
}

/// Read several settings keys in one query, preserving the input order. Each
/// entry is `(revision, value)`; a missing key yields `(0, {})`, matching
/// `read_settings`. This lets list endpoints collapse many per-key lookups into
/// one round trip on one connection.
fn read_settings_many(
    connection: &Connection,
    keys: &[&str],
) -> Result<Vec<(i64, Value)>, PersistError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders = (1..=keys.len())
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT key, revision, value FROM workspace_settings WHERE key IN ({placeholders})"
    );
    let params: Vec<&dyn rusqlite::ToSql> =
        keys.iter().map(|key| key as &dyn rusqlite::ToSql).collect();
    let mut found: std::collections::HashMap<String, (i64, Value)> =
        std::collections::HashMap::new();
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params.as_slice(), |row| {
        let key: String = row.get(0)?;
        let revision: i64 = row.get(1)?;
        let raw: String = row.get(2)?;
        Ok((key, revision, raw))
    })?;
    for row in rows {
        let (key, revision, raw) = row?;
        found.insert(key, (revision, serde_json::from_str(&raw)?));
    }
    Ok(keys
        .iter()
        .map(|key| found.remove(*key).unwrap_or((0, serde_json::json!({}))))
        .collect())
}

fn merge_json_patch(target: Value, patch: Value) -> Value {
    let Value::Object(patch) = patch else {
        return patch;
    };
    let mut target = match target {
        Value::Object(object) => object,
        _ => serde_json::Map::new(),
    };
    for (key, value) in patch {
        let previous = target.remove(&key).unwrap_or(Value::Null);
        if !value.is_null() {
            target.insert(key, merge_json_patch(previous, value));
        }
    }
    Value::Object(target)
}

fn session_from_row(row: &db::Row<'_, '_>) -> rusqlite::Result<SessionRecord> {
    Ok(SessionRecord {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        status: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
        closed_at: row.get(5)?,
    })
}

#[async_trait]
impl Store for RelationalStore {
    async fn app_registration(
        &self,
        scope: &AppScope,
        app_id: &str,
    ) -> Result<AppDefinition, PersistError> {
        app_registry::get(&*self.read_connection()?, scope, app_id)
    }

    async fn app_registrations(
        &self,
        scope: &AppScope,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<AppDefinition>, PersistError> {
        app_registry::list(&*self.read_connection()?, scope, after, limit)
    }

    async fn mutate_app_registration(
        &self,
        scope: &AppScope,
        request: &AppMutation,
        registration_id: Option<&str>,
    ) -> Result<app_registry::AppMutationReceipt, PersistError> {
        app_registry::mutate(&*self.connection()?, scope, request, registration_id)
    }

    async fn lookup_connector_receipt(
        &self,
        scope: &cuemesh_core::connector_contract::AccountScope,
        req: &cuemesh_core::connector_contract::InvocationRequest,
        now_epoch_secs: i64,
        window_secs: Option<i64>,
    ) -> Result<cuemesh_core::connector_contract::ReplayDecision, PersistError> {
        connector_receipts::lookup(
            &*self.read_connection()?,
            scope,
            req,
            now_epoch_secs,
            window_secs,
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
        connector_receipts::record(
            &*self.connection()?,
            scope,
            req,
            receipt,
            recorded_at_epoch_secs,
            dedupe_window_secs,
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
        connector_receipts::transition_status(
            &*self.connection()?,
            scope,
            req,
            next_status,
            error,
            updated_at_epoch_secs,
        )
    }

    fn event_topics(&self) -> Option<live::Topics<()>> {
        Some(self.events.clone())
    }

    async fn issue_snapshot(
        &self,
        selection: issues::IssueSelection,
    ) -> Result<issues::IssueSnapshot, PersistError> {
        issues::snapshot(&*self.read_connection()?, &selection)
    }
    async fn commit_issues(
        &self,
        revision: i64,
        next_seq: u64,
        changes: Vec<cuemesh_core::work_tracker::IssueRecord>,
    ) -> Result<(), PersistError> {
        issues::commit(&*self.connection()?, revision, next_seq, &changes)
    }
    async fn delete_issues(&self, revision: i64, ids: Vec<String>) -> Result<(), PersistError> {
        issues::delete(&*self.connection()?, revision, &ids)
    }
    async fn issue_page(
        &self,
        filter: issues::IssueFilter,
    ) -> Result<issues::IssuePage, PersistError> {
        issues::page(&*self.read_connection()?, &filter)
    }
    async fn issue_detail(&self, id: &str) -> Result<issues::IssueDetail, PersistError> {
        issues::detail(&*self.read_connection()?, id)
    }
    async fn issue_counts(&self) -> Result<issues::IssueCounts, PersistError> {
        issues::counts(&*self.read_connection()?)
    }
    fn history_embeddings(&self) -> Option<history_embeddings::HistoryEmbeddings> {
        Some(history_embeddings::HistoryEmbeddings(self.clone()))
    }

    async fn subscriptions(&self) -> Result<Vec<Subscription>, PersistError> {
        subscriptions::list(&*self.read_connection()?)
    }
    async fn subscription(&self, id: &str) -> Result<Subscription, PersistError> {
        subscriptions::get(&*self.read_connection()?, id)
    }
    async fn put_subscription(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        config: SubscriptionConfig,
    ) -> Result<Subscription, PersistError> {
        subscriptions::put(&*self.connection()?, id, expected_revision, config)
    }
    async fn remove_subscription(&self, id: &str, revision: i64) -> Result<(), PersistError> {
        subscriptions::remove(&*self.connection()?, id, revision)
    }
    async fn subscription_history(
        &self,
        id: &str,
        revision: i64,
        before: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        subscriptions::history(&*self.read_connection()?, id, revision, before, limit)
    }
    async fn subscription_events(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        // `events` advances the consumer checkpoint on its write pass, so it must
        // stay on the single writer connection to preserve write serialization.
        subscriptions::events(&*self.connection()?, id, revision, consumer, after, limit)
    }
    async fn subscription_checkpoint(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
    ) -> Result<SubscriptionCheckpoint, PersistError> {
        subscriptions::checkpoint(&*self.read_connection()?, id, revision, consumer)
    }
    async fn ack_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        seq: i64,
    ) -> Result<SubscriptionCheckpoint, PersistError> {
        subscriptions::ack(&*self.connection()?, id, revision, consumer, seq)
    }
    async fn bootstrap_subscription(
        &self,
        id: &str,
        revision: i64,
        consumer: &str,
        limit: usize,
    ) -> Result<SubscriptionPage, PersistError> {
        subscriptions::bootstrap(&*self.connection()?, id, revision, consumer, limit)
    }
    async fn append_feed(&self, entry: NewFeedEntry) -> Result<FeedEntry, PersistError> {
        feed::append(&*self.connection()?, entry)
    }

    async fn list_feed(
        &self,
        agent_id: Option<&str>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<FeedPage, PersistError> {
        feed::list(&*self.read_connection()?, agent_id, before, limit)
    }

    async fn add_memory(
        &self,
        agent_id: &str,
        memory: NewMemory,
    ) -> Result<AgentMemory, PersistError> {
        feed::add_memory(&*self.connection()?, agent_id, memory)
    }

    async fn hot_memories(&self, agent_id: &str, limit: usize) -> Result<MemoryPage, PersistError> {
        feed::hot(&*self.read_connection()?, agent_id, limit)
    }

    async fn memory_revision(&self, agent_id: &str) -> Result<i64, PersistError> {
        feed::revision(&*self.read_connection()?, agent_id)
    }

    async fn remove_memory(&self, agent_id: &str, id: i64) -> Result<bool, PersistError> {
        feed::remove_memory(&*self.connection()?, agent_id, id)
    }

    async fn bots(&self) -> Result<Vec<Bot>, PersistError> {
        bots::list(&*self.read_connection()?)
    }

    async fn bot(&self, id: &str) -> Result<Bot, PersistError> {
        bots::get(&*self.read_connection()?, id)
    }

    async fn save_bot(&self, bot: &Bot) -> Result<Bot, PersistError> {
        bots::save(&mut *self.connection()?, bot)
    }

    async fn bot_schedules(&self, bot_id: &str) -> Result<Vec<BotSchedule>, PersistError> {
        bots::schedules(&*self.read_connection()?, bot_id)
    }

    async fn save_bot_schedule(&self, schedule: &BotSchedule) -> Result<BotSchedule, PersistError> {
        bots::save_schedule(&mut *self.connection()?, schedule)
    }

    async fn due_bot_schedules(&self, at: i64) -> Result<Vec<(Bot, BotSchedule)>, PersistError> {
        bots::due(&*self.read_connection()?, at)
    }

    async fn dispatch_bot_schedule(
        &self,
        bot: &Bot,
        schedule: &BotSchedule,
        next_run: i64,
        task: Result<&TaskRecord, &str>,
    ) -> Result<(), PersistError> {
        bots::dispatch(&mut *self.connection()?, bot, schedule, next_run, task)
    }

    async fn inbox_page(&self, filter: InboxFilter) -> Result<Value, PersistError> {
        // The page uses a deferred read transaction only. Keeping it on the
        // writer would make every inbox refresh queue behind mutations.
        inbox::page(&mut *self.read_connection()?, filter)
    }

    async fn inbox_item(&self, id: &str) -> Result<Value, PersistError> {
        inbox::item(&*self.read_connection()?, id)
    }

    async fn edit_inbox(&self, id: &str, edit: InboxEdit) -> Result<Value, PersistError> {
        inbox::edit(&mut *self.connection()?, id, edit)
    }

    async fn inbox_changes(&self, after: i64) -> Result<Vec<(i64, String)>, PersistError> {
        inbox::changes(&*self.read_connection()?, after)
    }

    async fn settings(&self, key: &str) -> Result<(i64, Value), PersistError> {
        read_settings(&*self.read_connection()?, key)
    }

    async fn settings_many(&self, keys: &[String]) -> Result<Vec<Value>, PersistError> {
        let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        Ok(read_settings_many(&*self.read_connection()?, &refs)?
            .into_iter()
            .map(|(_, value)| value)
            .collect())
    }

    async fn merge_settings(
        &self,
        key: &str,
        revision: i64,
        patch: Value,
    ) -> Result<(i64, Value), PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (current, value) = read_settings(&transaction, key)?;
        if current != revision {
            return Err(PersistError::StaleRevision);
        }
        let updated = if current == 0 {
            patch
        } else {
            merge_json_patch(value, patch)
        };
        write_settings(&transaction, key, &updated)?;
        let updated = read_settings(&transaction, key)?;
        transaction.commit()?;
        Ok(updated)
    }

    async fn replace_settings(
        &self,
        key: &str,
        revision: i64,
        value: Value,
    ) -> Result<(i64, Value), PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (current, _) = read_settings(&transaction, key)?;
        if current != revision {
            return Err(PersistError::StaleRevision);
        }
        write_settings(&transaction, key, &value)?;
        let updated = read_settings(&transaction, key)?;
        transaction.commit()?;
        Ok(updated)
    }

    fn snapshot_database(&self, destination: &Path) -> Result<(), PersistError> {
        let source = {
            let connection = self.connection()?;
            connection
                .sqlite()
                .ok_or(PersistError::BackupBackend)?
                .path()
                .filter(|path| !path.is_empty())
                .map(str::to_owned)
        };
        let path = destination.to_string_lossy();
        if let Some(source) = source {
            let reader = rusqlite::Connection::open_with_flags(
                source,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            reader.busy_timeout(Duration::from_secs(5))?;
            reader.execute("VACUUM INTO ?1", [path.as_ref()])?;
        } else {
            self.connection()?
                .sqlite()
                .ok_or(PersistError::BackupBackend)?
                .execute("VACUUM INTO ?1", [path.as_ref()])?;
        }
        Ok(())
    }
    async fn migrate(&self) -> Result<(), PersistError> {
        let db = self.connection()?;
        let Some(connection) = db.sqlite() else {
            return postgres_store::migrate(&db);
        };
        sqlite_migration::migrate(&db, connection)?;
        // Run feature checks even when the versioned schema was already current.
        subscription_migration::sqlite(&db)?;
        issues::migrate(&db)?;
        Ok(())
    }

    async fn plugin_overrides(
        &self,
        agent_id: &str,
    ) -> Result<BTreeMap<String, bool>, PersistError> {
        let connection = self.read_connection()?;
        let mut query = connection
            .prepare("SELECT plugin_id, enabled FROM agent_plugin_overrides WHERE agent_id = ?1")?;
        let overrides = query
            .query_map([agent_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        Ok(overrides)
    }

    async fn set_plugin_enabled(
        &self,
        agent_id: &str,
        plugin_id: &str,
        enabled: bool,
    ) -> Result<(), PersistError> {
        self.connection()?.execute(
            "INSERT INTO agent_plugin_overrides (agent_id, plugin_id, enabled) VALUES (?1, ?2, ?3)
             ON CONFLICT(agent_id, plugin_id) DO UPDATE SET enabled = excluded.enabled",
            params![agent_id, plugin_id, enabled],
        )?;
        Ok(())
    }

    async fn upsert_session(&self, session: &SessionRecord) -> Result<(), PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        transaction.execute(
            "INSERT INTO sessions(id, agent_id, status, created_at, updated_at, closed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(id) DO UPDATE SET agent_id=excluded.agent_id, status=excluded.status, updated_at=excluded.updated_at, closed_at=excluded.closed_at",
            params![session.id, session.agent_id, session.status, session.created_at, session.updated_at, session.closed_at],
        )?;
        sync::capture_session(&transaction, &session.id)?;
        transaction.commit()?;
        Ok(())
    }

    async fn admit_coding_run(
        &self,
        request: &coding_thread::Admission,
    ) -> Result<TaskRecord, PersistError> {
        coding_thread::admit(&*self.connection()?, request)
    }

    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare("SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions ORDER BY updated_at DESC, id DESC")?;
        let rows = statement
            .query_map(params![], session_from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn session_titles(&self) -> Result<BTreeMap<String, String>, PersistError> {
        let connection = self.read_connection()?;
        let mut query = connection.prepare(
            "SELECT s.id, (SELECT substr(m.content, 1, 120) FROM messages m
                          WHERE m.session_id = s.id AND m.role = 'user' ORDER BY m.seq LIMIT 1)
             FROM sessions s",
        )?;
        let titles = query
            .query_map(params![], |row| {
                Ok((row.get::<String>(0)?, row.get::<Option<String>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(titles
            .into_iter()
            .filter_map(|(id, title)| title.map(|title| (id, title)))
            .collect())
    }

    async fn session_resume(&self, id: &str) -> Result<Value, PersistError> {
        resume::snapshot(&*self.read_connection()?, id)
    }

    async fn session_execution(
        &self,
        id: &str,
        excluding: Option<&str>,
    ) -> Result<Option<(String, String)>, PersistError> {
        // turns::admit_new records prompt.queued at attempt zero. Its session
        // sequence survives clock changes. A missing event cannot clear a grant.
        let db = self.read_connection()?;
        Ok(db
            .query_row(
                "SELECT t.id, json_extract(t.options_json,'$.execution') FROM tasks t
             LEFT JOIN events e ON e.id='evt_' || t.id || '_prompt.queued_0'
               AND e.session_id=t.session_id AND e.event_type='prompt.queued'
             WHERE t.session_id=?1 AND t.kind='prompt' AND t.options_json IS NOT NULL
               AND (CAST(?2 AS TEXT) IS NULL OR t.id<>?2)
               AND json_extract(t.options_json,'$.execution') IS NOT NULL
             ORDER BY COALESCE(e.seq,-1) DESC, t.created_at DESC, t.id DESC LIMIT 1",
                params![id, excluding],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    async fn reconciliation_receipt(
        &self,
        session: &str,
        run: &str,
    ) -> Result<Value, PersistError> {
        reconciliation::get(&*self.read_connection()?, session, run)
    }

    async fn acknowledge_uncertain(
        &self,
        session: &str,
        run: &str,
        note: &str,
    ) -> Result<Value, PersistError> {
        reconciliation::acknowledge(&*self.connection()?, session, run, note)
    }

    async fn get_session(&self, id: &str) -> Result<Option<SessionRecord>, PersistError> {
        let connection = self.read_connection()?;
        Ok(connection.query_row(
            "SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions WHERE id = ?1",
            [id],
            session_from_row,
        ).optional()?)
    }

    async fn bind_channel_session(
        &self,
        channel_id: &str,
        conversation_id: &str,
        session: &SessionRecord,
    ) -> Result<(SessionRecord, bool), PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = transaction
            .query_row(
                "SELECT s.id, s.agent_id, s.status, s.created_at, s.updated_at, s.closed_at
                 FROM channel_sessions AS c JOIN sessions AS s ON s.id = c.session_id
                 WHERE c.channel_id = ?1 AND c.conversation_id = ?2 AND c.agent_id = ?3",
                params![channel_id, conversation_id, session.agent_id],
                session_from_row,
            )
            .optional()?;
        if let Some(existing) = existing {
            transaction.commit()?;
            return Ok((existing, false));
        }
        transaction.execute(
            "INSERT INTO sessions(id, agent_id, status, created_at, updated_at, closed_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                session.id,
                session.agent_id,
                session.status,
                session.created_at,
                session.updated_at,
                session.closed_at
            ],
        )?;
        transaction.execute(
            "INSERT INTO channel_sessions(channel_id, conversation_id, agent_id, session_id)
             VALUES (?1, ?2, ?3, ?4)",
            params![channel_id, conversation_id, session.agent_id, session.id],
        )?;
        sync::capture_session(&transaction, &session.id)?;
        transaction.commit()?;
        Ok((session.clone(), true))
    }

    async fn check_handoff(&self, request: &HandoffRequest) -> Result<(), PersistError> {
        handoff::check(&*self.connection()?, request)
    }

    async fn admit_handoff_turn(
        &self,
        task: &TaskRecord,
        admission: &Admission,
        new: &NewHandoff,
        fingerprint: &str,
    ) -> Result<(TaskRecord, bool), PersistError> {
        turns::enqueue(
            &mut *self.connection()?,
            task,
            Some((&new.key, fingerprint)),
            Some(admission),
            Some(new),
        )
    }

    async fn handoffs(&self, session: &str) -> Result<Vec<Handoff>, PersistError> {
        handoff::list(&*self.read_connection()?, session)
    }

    async fn handoff(&self, id: &str) -> Result<Option<Handoff>, PersistError> {
        handoff::get(&*self.read_connection()?, id)
    }

    async fn pending_handoff_sessions(&self) -> Result<Vec<String>, PersistError> {
        handoff::pending(&*self.read_connection()?)
    }

    async fn handoff_batch(&self, session: &str) -> Result<Vec<WakeItem>, PersistError> {
        handoff::batch(&*self.read_connection()?, session)
    }

    async fn admit_handoff_wake(
        &self,
        task: &TaskRecord,
        items: &[WakeItem],
        key: &str,
        fingerprint: &str,
    ) -> Result<bool, PersistError> {
        handoff::wake(&*self.connection()?, task, items, key, fingerprint)
    }

    async fn enqueue_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
    ) -> Result<(TaskRecord, bool), PersistError> {
        turns::enqueue(&mut *self.connection()?, task, idempotency, None, None)
    }

    async fn channel_event_exists(
        &self,
        channel_id: &str,
        event_id: &str,
    ) -> Result<bool, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT 1 FROM channel_inbox WHERE channel_id=?1 AND platform_event_id=?2",
                params![channel_id, event_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    async fn enqueue_channel_task(
        &self,
        channel_id: &str,
        event_id: &str,
        task: &TaskRecord,
        idempotency: (&str, &str),
        binding: &provenance::SessionProvenance,
    ) -> Result<Option<TaskRecord>, PersistError> {
        turns::enqueue_channel(
            &mut *self.connection()?,
            channel_id,
            event_id,
            task,
            idempotency,
            binding,
        )
    }

    async fn admit_task(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
    ) -> Result<(TaskRecord, bool), PersistError> {
        turns::enqueue(
            &mut *self.connection()?,
            task,
            idempotency,
            Some(admission),
            None,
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
        turns::replay(
            &mut *self.connection()?,
            task,
            key,
            fingerprint,
            admission,
            harness_id,
            default_model,
        )
    }

    async fn commit_run_batch(
        &self,
        runs: &[(TaskRecord, Admission)],
        checkpoints: &[RunCheckpoint],
    ) -> Result<(), PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for checkpoint in checkpoints {
            write_checkpoint(&transaction, checkpoint)?;
        }
        for (task, admission) in runs {
            turns::admit_new(&transaction, task, Some(admission))?;
        }
        transaction.commit()?;
        Ok(())
    }

    async fn prepare_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        turns::stage_attempt(
            &mut *self.connection()?,
            task,
            message,
            turns::PromptStage::Prepare,
        )
    }

    async fn start_prompt_attempt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        turns::stage_attempt(
            &mut *self.connection()?,
            task,
            message,
            turns::PromptStage::BeforeSend,
        )
    }

    async fn record_sent_prompt(
        &self,
        task: &TaskRecord,
        message: &MessageRecord,
    ) -> Result<bool, PersistError> {
        turns::stage_attempt(
            &mut *self.connection()?,
            task,
            message,
            turns::PromptStage::AlreadySent,
        )
    }

    async fn append_prompt_delta(
        &self,
        task: &TaskRecord,
        event: &EventRecord,
    ) -> Result<bool, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !turns::append_delta(&transaction, task, event, &event.created_at)? {
            return Ok(false);
        }
        transaction.commit()?;
        Ok(true)
    }

    async fn cancel_task(&self, id: &str, at: &str) -> Result<Option<TaskRecord>, PersistError> {
        turns::cancel(&mut *self.connection()?, id, at)
    }

    async fn link_run(
        &self,
        run: &str,
        parent: &str,
        on_parent_cancel: &str,
        at: &str,
    ) -> Result<RunLink, PersistError> {
        lineage::link(&*self.connection()?, run, parent, on_parent_cancel, at)
    }

    async fn run_parent(&self, run: &str) -> Result<Option<RunLink>, PersistError> {
        lineage::parent(&*self.read_connection()?, run)
    }

    async fn run_children(&self, run: &str) -> Result<Vec<RunLink>, PersistError> {
        lineage::children(&*self.read_connection()?, run)
    }

    async fn set_goal(
        &self,
        root: &str,
        objective: &str,
        limits: &GoalLimits,
        at: &str,
    ) -> Result<Goal, PersistError> {
        goals::set(&*self.connection()?, root, objective, limits, at)
    }

    async fn goal_for_run(&self, run: &str) -> Result<Option<(Goal, GoalUsage)>, PersistError> {
        let db = self.read_connection()?;
        let root = goals::root_of(&db, run)?;
        let Some(goal) = goals::goal(&db, &root)? else {
            return Ok(None);
        };
        let used = goals::usage(&db, &root)?;
        Ok(Some((goal, used)))
    }

    async fn import_session(
        &self,
        session: &SessionRecord,
        messages: &[MessageRecord],
        identity: Option<(&str, &str, &str)>,
    ) -> Result<(SessionRecord, bool), PersistError> {
        turns::import(&mut *self.connection()?, session, messages, identity)
    }

    async fn upsert_task(&self, task: &TaskRecord) -> Result<(), PersistError> {
        let connection = self.connection()?;
        // Explicit workers own an attempt from creation. Insert its immutable
        // snapshot and receipt atomically, without a prompt or a scheduler lease.
        if task.kind == "node_execution" && task.deployment_admission.is_some() {
            let transaction = connection.begin(true)?;
            turns::insert_task(&transaction, task)?;
            deployment::claim(
                &transaction,
                &mut task.clone(),
                task.attempts,
                task.lease_generation,
            )?;
            transaction.commit()?;
            return Ok(());
        }
        connection.execute(
            &format!("INSERT INTO tasks({TASK_COLUMNS}, notify_outcome, quota_subject) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, 0, ?22, ?23, ?24) ON CONFLICT(id) DO UPDATE SET session_id=excluded.session_id, agent_id=excluded.agent_id, kind=excluded.kind, source=excluded.source, thread_id=excluded.thread_id, worker_id=excluded.worker_id, execution_dir=excluded.execution_dir, prompt=excluded.prompt, status=excluded.status, attempts=excluded.attempts, max_attempts=excluded.max_attempts, run_after=excluded.run_after, lease_until=excluded.lease_until, lease_owner=excluded.lease_owner, last_error=excluded.last_error, updated_at=excluded.updated_at, completed_at=excluded.completed_at, options_json=excluded.options_json, context_json=excluded.context_json, waiting_reason=excluded.waiting_reason, notify_outcome=excluded.notify_outcome"),
            params![
                task.id,
                task.session_id,
                task.agent_id,
                task.kind,
                task.source,
                task.thread_id,
                task.worker_id,
                task.execution_dir,
                task.prompt,
                task.status,
                task.attempts,
                task.max_attempts,
                task.run_after,
                task.lease_until,
                task.lease_owner,
                task.last_error,
                task.created_at,
                task.updated_at,
                task.completed_at,
                task.options_json,
                task.context,
                task.waiting_reason,
                notification::outcome(&connection, task, None)?,
                quota::Subject::current().as_str(),
            ],
        )?;
        Ok(())
    }

    async fn patch_task_context(
        &self,
        id: &str,
        key: &str,
        value: &Value,
    ) -> Result<(), PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        let current: Option<Option<String>> = transaction
            .query_row(
                "SELECT context_json FROM tasks WHERE id = ?1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(current) = current else {
            return Err(PersistError::NotFound(format!("task {id}")));
        };
        let mut context: Value = current
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_else(|| Value::Object(Default::default()));
        if !context.is_object() {
            context = Value::Object(Default::default());
        }
        context
            .as_object_mut()
            .expect("context is an object")
            .insert(key.to_owned(), value.clone());
        transaction.execute(
            "UPDATE tasks SET context_json = ?1 WHERE id = ?2",
            params![context.to_string(), id],
        )?;
        transaction.commit()?;
        Ok(())
    }

    async fn defer_queued_task(
        &self,
        id: &str,
        at: &str,
        until: &str,
        context_key: &str,
        hold: &Value,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        let current: Option<(String, i64, Option<String>, String, Option<String>)> = transaction
            .query_row(
                "SELECT status, attempts, lease_until, run_after, context_json FROM tasks WHERE id = ?1",
                [id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((status, attempts, lease_until, current_run_after, current_context)) = current
        else {
            return Ok(false);
        };
        if !matches!(status.as_str(), "queued" | "retry_wait")
            || attempts != 0
            || lease_until
                .as_deref()
                .is_some_and(|lease| timestamp_gt(lease, at))
        {
            return Ok(false);
        }
        let mut context: Value = current_context
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_else(|| Value::Object(Default::default()));
        if !context.is_object() {
            context = Value::Object(Default::default());
        }
        let original_run_after = context
            .get(context_key)
            .and_then(Value::as_object)
            .and_then(|prev| prev.get("originalRunAfter"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| current_run_after.clone());
        let effective_until = if timestamp_gt(&original_run_after, until) {
            chrono::DateTime::parse_from_rfc3339(&original_run_after)
                .map(|dt| dt.with_timezone(&Utc).to_rfc3339())
                .unwrap_or_else(|_| original_run_after.clone())
        } else {
            until.to_owned()
        };
        let mut next_hold = hold.clone();
        if let Some(hold_obj) = next_hold.as_object_mut() {
            hold_obj.insert("until".into(), Value::String(effective_until.clone()));
            hold_obj.insert("originalRunAfter".into(), Value::String(original_run_after));
        }
        context
            .as_object_mut()
            .expect("context is an object")
            .insert(context_key.to_owned(), next_hold);
        let changed = transaction.execute(
            "UPDATE tasks SET run_after = ?1, context_json = ?2, updated_at = ?3
             WHERE id = ?4 AND status IN ('queued', 'retry_wait') AND attempts = 0
             AND (lease_until IS NULL OR lease_until <= ?3)",
            params![effective_until, context.to_string(), at, id],
        )?;
        transaction.commit()?;
        Ok(changed == 1)
    }

    async fn release_queued_task_hold(
        &self,
        id: &str,
        at: &str,
        context_key: &str,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        let current: Option<(String, i64, Option<String>, String, Option<String>)> = transaction
            .query_row(
                "SELECT status, attempts, lease_until, run_after, context_json FROM tasks WHERE id = ?1",
                [id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((status, attempts, lease_until, current_run_after, current_context)) = current
        else {
            return Ok(false);
        };
        if !matches!(status.as_str(), "queued" | "retry_wait")
            || attempts != 0
            || lease_until
                .as_deref()
                .is_some_and(|lease| timestamp_gt(lease, at))
        {
            return Ok(false);
        }
        let mut context: Value = current_context
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_else(|| Value::Object(Default::default()));
        let Some(hold_obj) = context.get(context_key).and_then(Value::as_object) else {
            return Ok(false);
        };
        let next_run_after = if let Some(orig) = hold_obj
            .get("originalRunAfter")
            .and_then(Value::as_str)
            .filter(|orig| timestamp_gt(orig, at))
        {
            chrono::DateTime::parse_from_rfc3339(orig)
                .map(|dt| dt.with_timezone(&Utc).to_rfc3339())
                .unwrap_or_else(|_| orig.to_owned())
        } else if hold_obj
            .get("until")
            .and_then(Value::as_str)
            .is_some_and(|until| timestamp_gt(&current_run_after, until))
            && timestamp_gt(&current_run_after, at)
        {
            chrono::DateTime::parse_from_rfc3339(&current_run_after)
                .map(|dt| dt.with_timezone(&Utc).to_rfc3339())
                .unwrap_or(current_run_after)
        } else {
            at.to_owned()
        };
        context
            .as_object_mut()
            .expect("context is an object")
            .insert(context_key.to_owned(), Value::Null);
        let changed = transaction.execute(
            "UPDATE tasks SET run_after = ?1, context_json = ?2, updated_at = ?3
             WHERE id = ?4 AND status IN ('queued', 'retry_wait') AND attempts = 0
             AND (lease_until IS NULL OR lease_until <= ?3)",
            params![next_run_after, context.to_string(), at, id],
        )?;
        transaction.commit()?;
        Ok(changed == 1)
    }

    async fn list_tasks(&self) -> Result<Vec<TaskRecord>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare(&format!(
            "SELECT {TASK_COLUMNS} FROM tasks ORDER BY created_at DESC"
        ))?;
        let rows = statement
            .query_map(params![], task_from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn get_task(&self, id: &str) -> Result<Option<TaskRecord>, PersistError> {
        self.get_task_blocking(id)
    }

    fn get_task_blocking(&self, id: &str) -> Result<Option<TaskRecord>, PersistError> {
        Ok(turns::task_by_id(&*self.read_connection()?, id)?)
    }

    async fn append_usage(&self, usage: &UsageRecord) -> Result<(), PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        write_usage(&transaction, usage)?;
        transaction.commit()?;
        Ok(())
    }
    async fn record_usage(&self, entry: UsageEntry) -> Result<(UsageRecord, bool), PersistError> {
        usage::record(&*self.connection()?, entry)
    }
    async fn usage_page(&self, filter: UsageFilter) -> Result<UsagePage, PersistError> {
        usage::page(&*self.read_connection()?, filter)
    }
    async fn list_usage(&self) -> Result<Vec<UsageRecord>, PersistError> {
        usage::list(&*self.read_connection()?)
    }

    async fn claim_next_task(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
    ) -> Result<Option<TaskRecord>, PersistError> {
        self.claim_next_task_excluding(now, lease_until, lease_owner, &[])
            .await
    }

    async fn admit_quota(
        &self,
        subject: &quota::Subject,
        resource: quota::Resource,
        limits: quota::Limits,
        utc_seconds: i64,
    ) -> Result<Option<quota::Rejection>, PersistError> {
        quota::admit(&*self.connection()?, subject, resource, limits, utc_seconds)
    }

    async fn claim_scheduled(
        &self,
        now: &str,
        lease_until: &str,
        lease_owner: &str,
        exclude_runtimes: &[String],
        limits: Option<quota::Limits>,
    ) -> Result<Option<(TaskRecord, quota::Subject)>, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        turns::recover_expired(&transaction, now)?;
        steer::schedule_followups(&transaction, now)?;
        let _ = sync_capacity_waiting_in(&transaction, now, exclude_runtimes)?;
        if let Some(limits) = limits {
            quota::refresh_waiting(&transaction, now, limits)?;
        }
        let exclude: Vec<&str> = exclude_runtimes
            .iter()
            .map(String::as_str)
            .filter(|item| !item.is_empty())
            .collect();
        let sql = claim_ready_task_sql(exclude.len(), limits);
        let mut bound: Vec<Box<dyn rusqlite::ToSql>> = vec![
            Box::new(now.to_owned()),
            Box::new(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.to_owned()),
        ];
        for runtime in &exclude {
            bound.push(Box::new((*runtime).to_owned()));
        }
        let refs: Vec<&dyn rusqlite::ToSql> = bound.iter().map(|b| b.as_ref()).collect();
        let task = transaction
            .query_row(&sql, refs.as_slice(), |row| {
                Ok((
                    task_from_row(row)?,
                    quota::Subject::restored(row.named("quota_subject")?),
                ))
            })
            .optional()?;
        let Some((mut task, subject)) = task else {
            transaction.commit()?;
            return Ok(None);
        };
        // A resource can be detached, revoked or reset after wake admission,
        // including while the scheduler is waiting for a runtime slot.
        if !external_wakes::claimable(&transaction, &task)? {
            turns::cancel_one(&transaction, &task.id, now)?;
            transaction.commit()?;
            return Ok(None);
        }
        // ADR 0007: a tree that already reached its goal admits nothing more.
        // Checked in the claim transaction so two workers cannot both slip under.
        if let Some(reason) = goals::enforce(&transaction, &task, now)? {
            turns::stop_for_goal(&transaction, &task, &reason, now)?;
            transaction.commit()?;
            return Ok(None);
        }
        let attempts = task.attempts + 1;
        let generation = task
            .lease_generation
            .checked_add(1)
            .ok_or(PersistError::Conflict("task lease generation exhausted"))?;
        transaction.execute(
            "UPDATE tasks SET status = 'running', attempts = ?1, lease_until = ?2,
             lease_owner = ?3, worker_id = ?3, updated_at = ?4, lease_generation = ?5,
             waiting_reason = NULL WHERE id = ?6",
            params![attempts, lease_until, lease_owner, now, generation, task.id],
        )?;
        deployment::claim(&transaction, &mut task, attempts, generation)?;
        handoff::transition(&transaction, &task, "running", None, now)?;
        if limits.is_some() {
            quota::record_dispatch(&transaction, &subject)?;
        }
        transaction.commit()?;
        task.status = "running".to_string();
        task.attempts = attempts;
        task.lease_until = Some(lease_until.to_string());
        task.lease_owner = Some(lease_owner.to_string());
        task.lease_generation = generation;
        task.worker_id = Some(lease_owner.to_string());
        task.updated_at = now.to_string();
        task.waiting_reason = None;
        Ok(Some((task, subject)))
    }

    async fn sync_waiting_for_runtime_capacity(
        &self,
        now: &str,
        saturated_runtimes: &[String],
    ) -> Result<Vec<String>, PersistError> {
        let exclude: Vec<&str> = saturated_runtimes
            .iter()
            .map(String::as_str)
            .filter(|item| !item.is_empty())
            .collect();
        if exclude.is_empty() {
            let any_marked: bool = self.read_connection()?.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE status IN ('queued', 'retry_wait') AND waiting_reason = ?1)",
                params![cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY],
                |row| row.get(0),
            )?;
            if !any_marked {
                return Ok(Vec::new());
            }
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let waiting = sync_capacity_waiting_in(&transaction, now, saturated_runtimes)?;
        transaction.commit()?;
        Ok(waiting)
    }

    async fn waiting_for_runtime_capacity_ids(&self) -> Result<Vec<String>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare(
            "SELECT id FROM tasks WHERE status IN ('queued', 'retry_wait') AND waiting_reason = ?1
             ORDER BY run_after ASC, created_at ASC, id ASC",
        )?;
        let ids = statement
            .query_map(params![cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY], |row| {
                row.get::<String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ids)
    }

    async fn set_task_waiting_reason(
        &self,
        id: &str,
        reason: Option<&str>,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        Ok(connection.execute(
            "UPDATE tasks SET waiting_reason = ?1 WHERE id = ?2
             AND status IN ('queued', 'retry_wait')
             AND ((waiting_reason IS NULL AND CAST(?1 AS TEXT) IS NOT NULL)
                  OR (waiting_reason IS NOT NULL
                      AND (CAST(?1 AS TEXT) IS NULL OR waiting_reason <> CAST(?1 AS TEXT))))",
            params![reason, id],
        )? > 0)
    }

    async fn recover_running_tasks(&self, now: &str) -> Result<usize, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count = turns::recover_expired(&transaction, now)?;
        transaction.commit()?;
        Ok(count)
    }

    async fn renew_task_lease(
        &self,
        task: &TaskRecord,
        now: &str,
        lease_until: &str,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        Ok(connection.execute(
            "UPDATE tasks SET lease_until = ?1, updated_at = ?2
             WHERE id = ?3 AND status = 'running' AND lease_owner = ?4
             AND attempts = ?5 AND lease_until > ?2 AND lease_generation = ?6",
            params![
                lease_until,
                now,
                task.id,
                task.lease_owner,
                task.attempts,
                task.lease_generation
            ],
        )? == 1)
    }

    async fn checkpoint_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        revision: i64,
        checkpoint: Value,
    ) -> Result<i64, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if task.kind != "team"
            || turns::active_task(&transaction, task, at)?.as_deref() != Some("running")
        {
            return Err(PersistError::Conflict("team run is no longer active"));
        }
        let key = format!("team-run:{}", task.id);
        if read_settings(&transaction, &key)?.0 != revision {
            return Err(PersistError::StaleRevision);
        }
        task_checkpoints::record_team(&transaction, task, at, &checkpoint)?;
        transaction.execute(
            "INSERT INTO workspace_settings(key, revision, value) VALUES (?1, 1, ?2)
             ON CONFLICT(key) DO UPDATE SET revision = workspace_settings.revision + 1, value = excluded.value",
            params![key, checkpoint.to_string()],
        )?;
        transaction.commit()?;
        Ok(revision + 1)
    }

    async fn defer_team_task(
        &self,
        task: &TaskRecord,
        at: &str,
        until: &str,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        Ok(connection.execute(
            "UPDATE tasks SET status = 'queued', attempts = attempts - 1, run_after = ?1,
             updated_at = ?2, lease_until = NULL, lease_owner = NULL WHERE id = ?3
             AND kind = 'team' AND status = 'running' AND lease_owner = ?4
             AND attempts = ?5 AND lease_until > ?2 AND lease_generation = ?6",
            params![
                until,
                at,
                task.id,
                task.lease_owner,
                task.attempts,
                task.lease_generation
            ],
        )? == 1)
    }

    async fn finish_claimed_task(
        &self,
        task: &TaskRecord,
        output: Option<&MessageRecord>,
        usage: Option<&UsageRecord>,
    ) -> Result<bool, PersistError> {
        turns::finish(&mut *self.connection()?, task, output, usage)
    }

    async fn requeue_claimed_task(
        &self,
        task: &TaskRecord,
        agent_id: &str,
        context: &Value,
        options_json: Option<&str>,
        at: &str,
    ) -> Result<bool, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if turns::active_task(&transaction, task, at)?.as_deref() != Some("running") {
            return Ok(false);
        }
        if !turns::can_fallback_attempt(&transaction, task)? {
            return Ok(false);
        }
        let generation = task
            .lease_generation
            .checked_add(1)
            .ok_or(PersistError::Conflict("task lease generation exhausted"))?;
        let original = context
            .get("original_runtime")
            .and_then(Value::as_str)
            .unwrap_or(task.agent_id.as_str());
        let remove_external_resume = agent_id != original
            && context
                .as_object()
                .is_some_and(|obj| !obj.contains_key("external_resume"));
        let remove_keys: &[&str] = if remove_external_resume {
            &["external_resume"]
        } else {
            &[]
        };
        let merged_json =
            turns::merged_context_json(&transaction, &task.id, Some(context), remove_keys)?;
        let merged_context = merged_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .or_else(|| Some(context.clone()));
        let changed = transaction.execute(
            "UPDATE tasks SET status = 'queued', agent_id = ?1, context_json = ?2,
             options_json = ?3,
             max_attempts = CASE WHEN max_attempts > attempts THEN max_attempts ELSE attempts + 1 END,
             run_after = ?4, updated_at = ?4, lease_until = NULL, lease_owner = NULL,
             lease_generation = ?5, waiting_reason = NULL, last_error = NULL,
             completed_at = NULL WHERE id = ?6",
            params![
                agent_id,
                merged_json,
                options_json,
                at,
                generation,
                task.id
            ],
        )? == 1;
        if changed {
            let transitioned = TaskRecord {
                agent_id: agent_id.into(),
                status: "queued".into(),
                context: merged_context,
                options_json: options_json.map(str::to_owned),
                last_error: None,
                waiting_reason: None,
                ..task.clone()
            };
            turns::task_event(&transaction, &transitioned, "prompt.runtime_fallback", at)?;
            handoff::transition(&transaction, &transitioned, "waiting", None, at)?;
            crate::sync::capture_run(&transaction, &task.id)?;
        }
        transaction.commit()?;
        Ok(changed)
    }

    async fn append_message(&self, message: &MessageRecord) -> Result<MessageRecord, PersistError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let in_progress = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE session_id = ?1
                AND status IN ('running', 'cancel_requested', 'retry_wait'))",
            [&message.session_id],
            |row| row.get::<bool>(0),
        )?;
        if in_progress {
            return Err(PersistError::Conflict(
                "cannot append a message while a run is active",
            ));
        }
        let message = turns::write_message(&transaction, message, None)?;
        transaction.commit()?;
        Ok(message)
    }
    async fn list_messages(&self, session_id: &str) -> Result<Vec<MessageRecord>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare("SELECT id, session_id, role, content, seq, created_at, context_json FROM messages WHERE session_id = ?1 ORDER BY seq ASC")?;
        let rows = statement
            .query_map([session_id], |row| {
                Ok(MessageRecord {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    role: row.get(2)?,
                    content: row.get(3)?,
                    seq: row.get(4)?,
                    created_at: row.get(5)?,
                    context: row.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn get_message(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<MessageRecord>, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT id, session_id, role, content, seq, created_at, context_json
                 FROM messages WHERE id = ?1 AND session_id = ?2",
                params![id, session_id],
                memory_fts::message_from_row,
            )
            .optional()?)
    }

    async fn message_content(
        &self,
        session_id: &str,
        id: &str,
    ) -> Result<Option<String>, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT content FROM messages WHERE id = ?1 AND session_id = ?2",
                params![id, session_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    async fn upsert_run(&self, run: &RunRecord) -> Result<(), PersistError> {
        let connection = self.connection()?;
        connection.execute("INSERT INTO runs(id, session_id, agent_id, kind, status, skill_id, server_id, tool, created_at, updated_at, finished_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(id) DO UPDATE SET status=excluded.status, updated_at=excluded.updated_at, finished_at=excluded.finished_at", params![run.id, run.session_id, run.agent_id, run.kind, run.status, run.skill_id, run.server_id, run.tool, run.created_at, run.updated_at, run.finished_at])?;
        Ok(())
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare("SELECT id, session_id, agent_id, kind, status, skill_id, server_id, tool, created_at, updated_at, finished_at FROM runs ORDER BY created_at DESC")?;
        let rows = statement
            .query_map(params![], |row| {
                Ok(RunRecord {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    agent_id: row.get(2)?,
                    kind: row.get(3)?,
                    status: row.get(4)?,
                    skill_id: row.get(5)?,
                    server_id: row.get(6)?,
                    tool: row.get(7)?,
                    created_at: row.get(8)?,
                    updated_at: row.get(9)?,
                    finished_at: row.get(10)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn get_run(&self, id: &str) -> Result<Option<RunRecord>, PersistError> {
        let connection = self.read_connection()?;
        Ok(connection.query_row("SELECT id, session_id, agent_id, kind, status, skill_id, server_id, tool, created_at, updated_at, finished_at FROM runs WHERE id = ?1", [id], |row| {
            Ok(RunRecord {
                id: row.get(0)?, session_id: row.get(1)?, agent_id: row.get(2)?, kind: row.get(3)?, status: row.get(4)?, skill_id: row.get(5)?, server_id: row.get(6)?, tool: row.get(7)?, created_at: row.get(8)?, updated_at: row.get(9)?, finished_at: row.get(10)?,
            })
        }).optional()?)
    }

    async fn append_event(&self, event: &EventRecord) -> Result<(), PersistError> {
        turns::write_event(&*self.connection()?, event)
    }

    async fn event_page(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError> {
        let connection = self.read_connection()?;
        read_events(&connection, session_id, run_id, after, 128)
    }

    async fn event_cursor(&self, session_id: &str) -> Result<i64, PersistError> {
        let connection = self.read_connection()?;
        Ok(connection.query_row(
            "SELECT COALESCE(MAX(seq), -1) FROM events WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )?)
    }

    async fn list_events(
        &self,
        session_id: &str,
        after: i64,
    ) -> Result<Vec<EventRecord>, PersistError> {
        let connection = self.read_connection()?;
        read_events(&connection, session_id, None, after, i64::MAX)
    }

    async fn upsert_approval(&self, approval: &ApprovalRecord) -> Result<(), PersistError> {
        let db = self.connection()?;
        let connection = db.begin(true)?;
        connection.execute("INSERT INTO approvals(id, session_id, run_id, status, summary, created_at, decided_at, decided_by) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT(id) DO UPDATE SET status=excluded.status, decided_at=excluded.decided_at, decided_by=excluded.decided_by", params![approval.id, approval.session_id, approval.run_id, approval.status, approval.summary, approval.created_at, approval.decided_at, approval.decided_by])?;
        issues::approval_links(&connection, &approval.id)?;
        connection.commit()?;
        Ok(())
    }

    async fn decide_pending_approval(
        &self,
        approval: &ApprovalRecord,
    ) -> Result<bool, PersistError> {
        let connection = self.connection()?;
        let transaction = connection.begin(true)?;
        let changed = run_control::decide_pending_in(&transaction, approval)?;
        transaction.commit()?;
        Ok(changed)
    }

    async fn list_approvals(&self) -> Result<Vec<ApprovalRecord>, PersistError> {
        let connection = self.read_connection()?;
        let mut statement = connection.prepare("SELECT id, session_id, run_id, status, summary, created_at, decided_at, decided_by FROM approvals ORDER BY created_at DESC")?;
        let rows = statement
            .query_map(params![], |row| {
                Ok(ApprovalRecord {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    run_id: row.get(2)?,
                    status: row.get(3)?,
                    summary: row.get(4)?,
                    created_at: row.get(5)?,
                    decided_at: row.get(6)?,
                    decided_by: row.get(7)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn get_approval(&self, id: &str) -> Result<Option<ApprovalRecord>, PersistError> {
        let connection = self.read_connection()?;
        Ok(connection.query_row("SELECT id, session_id, run_id, status, summary, created_at, decided_at, decided_by FROM approvals WHERE id = ?1", [id], |row| {
            Ok(ApprovalRecord { id: row.get(0)?, session_id: row.get(1)?, run_id: row.get(2)?, status: row.get(3)?, summary: row.get(4)?, created_at: row.get(5)?, decided_at: row.get(6)?, decided_by: row.get(7)? })
        }).optional()?)
    }

    async fn remember_channel_event(
        &self,
        channel_id: &str,
        platform_event_id: &str,
    ) -> Result<bool, PersistError> {
        turns::remember_event(&*self.connection()?, channel_id, platform_event_id)
    }

    async fn sync_identity(&self) -> Result<SyncIdentity, PersistError> {
        sync::identity(&*self.read_connection()?)
    }
    async fn set_sync_role(
        &self,
        role: SyncRole,
        hub_origin: Option<&str>,
    ) -> Result<SyncIdentity, PersistError> {
        sync::set_role(&*self.connection()?, role, hub_origin)
    }
    async fn bind_hub_lineage(&self, hub_lineage: &str) -> Result<(), PersistError> {
        sync::bind_hub_lineage(&*self.connection()?, hub_lineage)
    }
    async fn outbox_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<SyncRecord>, PersistError> {
        sync::outbox_batch(&*self.read_connection()?, after, limit)
    }
    async fn ack_outbox(
        &self,
        acked_through: i64,
        results: &[SyncResult],
    ) -> Result<(), PersistError> {
        sync::ack_outbox(&*self.connection()?, acked_through, results)
    }
    async fn backfill_step(&self, limit: usize) -> Result<bool, PersistError> {
        sync::backfill_step(&*self.connection()?, limit)
    }
    async fn hub_apply_push(
        &self,
        node_id: &str,
        records: &[SyncRecord],
    ) -> Result<SyncPushOutcome, PersistError> {
        sync::hub_apply_push(&*self.connection()?, node_id, records)
    }
    async fn hub_changes(
        &self,
        after: i64,
        limit: usize,
        exclude_node: &str,
    ) -> Result<SyncChangePage, PersistError> {
        sync::hub_changes(&*self.read_connection()?, after, limit, exclude_node)
    }
    async fn node_apply_changes(
        &self,
        changes: &[SyncChange],
        next_after: i64,
    ) -> Result<(), PersistError> {
        sync::node_apply_changes(&*self.connection()?, changes, next_after)
    }
    async fn sync_status(&self) -> Result<SyncStatus, PersistError> {
        sync::status(&*self.read_connection()?)
    }
    async fn list_conflicts(&self, open_only: bool) -> Result<Vec<SyncConflict>, PersistError> {
        sync::list_conflicts(&*self.read_connection()?, open_only)
    }
    async fn resolve_conflict(
        &self,
        id: i64,
        resolution: ConflictResolution,
    ) -> Result<SyncConflict, PersistError> {
        sync::resolve_conflict(&*self.connection()?, id, resolution)
    }
    async fn set_sync_error(&self, code: &str) -> Result<(), PersistError> {
        sync::set_error(&*self.connection()?, code)
    }
    async fn set_sync_success(&self, at: &str) -> Result<(), PersistError> {
        sync::set_success(&*self.connection()?, at)
    }
    async fn session_home(&self, session_id: &str) -> Result<Option<String>, PersistError> {
        sync::session_home(&*self.read_connection()?, session_id)
    }

    async fn visible_context_client(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, PersistError> {
        memory_fts::visible_context_client(&*self.read_connection()?, session_id)
    }

    async fn search_context_history(
        &self,
        agent_id: Option<&str>,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ContextHit>, PersistError> {
        memory_fts::search_context_history(
            &*self.read_connection()?,
            agent_id,
            session_id,
            query,
            limit,
        )
    }

    async fn context_tool_receipts(
        &self,
        session_id: &str,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<memory_fts::ToolReceipt>, PersistError> {
        memory_fts::context_tool_receipts(&*self.read_connection()?, session_id, run_id, limit)
    }

    async fn search_messages_fts(
        &self,
        session_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<cuemesh_core::mesh::MemorySearchHit>, PersistError> {
        let connection = self.read_connection()?;
        memory_fts::search_messages_fts(&connection, session_id, query, limit)
    }

    async fn read_message_window(
        &self,
        session_id: &str,
        from_seq: i64,
        to_seq: i64,
        limit: usize,
    ) -> Result<Vec<MessageRecord>, PersistError> {
        let connection = self.read_connection()?;
        memory_fts::read_message_window(&connection, session_id, from_seq, to_seq, limit)
    }

    async fn query_memory_readonly(&self, sql: &str, limit: usize) -> Result<Value, PersistError> {
        let connection = self.read_connection()?;
        memory_fts::query_memory_readonly(&connection, sql, limit)
    }
}

fn task_from_row(row: &db::Row<'_, '_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        agent_id: row.get(2)?,
        kind: row.get(3)?,
        source: row.get(4)?,
        thread_id: row.get(5)?,
        worker_id: row.get(6)?,
        execution_dir: row.get(7)?,
        deployment_admission: None,
        prompt: row.get(8)?,
        status: row.get(9)?,
        attempts: row.get(10)?,
        max_attempts: row.get(11)?,
        run_after: row.get(12)?,
        lease_until: row.get(13)?,
        lease_owner: row.get(14)?,
        last_error: row.get(15)?,
        created_at: row.get(16)?,
        updated_at: row.get(17)?,
        completed_at: row.get(18)?,
        options_json: row.get(19)?,
        context: row.get(20)?,
        lease_generation: row.get(21)?,
        waiting_reason: row.get(22)?,
    })
}

const READY_TASK_WHERE: &str = "status IN ('queued', 'retry_wait') AND attempts < max_attempts AND run_after <= ?1 AND (lease_until IS NULL OR lease_until <= ?1)
    AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.session_id=ready.session_id
        AND t.status IN ('failed','cancelled') AND t.last_error=?2
        AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations r WHERE r.run_id=t.id AND r.session_id=t.session_id))
    AND NOT EXISTS (SELECT 1 FROM run_takeovers h WHERE h.run_id=ready.id)
    AND (ready.source<>'handoff_wake' OR (
        NOT EXISTS(SELECT 1 FROM approvals a WHERE a.session_id=ready.session_id AND a.status='pending')
        AND NOT EXISTS(SELECT 1 FROM tasks b WHERE b.session_id=ready.session_id
            AND b.status IN ('running','cancel_requested','needs_reconciliation'))))
    AND NOT EXISTS (SELECT 1 FROM tasks AS blocker WHERE COALESCE(blocker.thread_id, blocker.session_id) = COALESCE(ready.thread_id, ready.session_id)
        AND (blocker.status IN ('running', 'cancel_requested') OR
            ((blocker.status = 'retry_wait' OR (blocker.status = 'queued' AND blocker.run_after <= ?1))
             AND (blocker.created_at, blocker.id) < (ready.created_at, ready.id))))
    AND NOT EXISTS (SELECT 1 FROM tasks AS dcc_owner
        WHERE COALESCE(json_extract(json_extract(ready.context_json, '$.attrs'), '$.dcc_lock'),
                      json_extract(json_extract(ready.context_json, '$.attrs'), '$.gateway_session')) IS NOT NULL
        AND COALESCE(json_extract(json_extract(dcc_owner.context_json, '$.attrs'), '$.dcc_lock'),
                     json_extract(json_extract(dcc_owner.context_json, '$.attrs'), '$.gateway_session'))
            = COALESCE(json_extract(json_extract(ready.context_json, '$.attrs'), '$.dcc_lock'),
                       json_extract(json_extract(ready.context_json, '$.attrs'), '$.gateway_session'))
        AND (dcc_owner.status IN ('running', 'cancel_requested') OR
            (dcc_owner.status IN ('queued', 'retry_wait') AND (dcc_owner.created_at, dcc_owner.id) < (ready.created_at, ready.id))))
    AND NOT EXISTS (SELECT 1 FROM tasks AS owner WHERE ready.kind = 'team' AND owner.kind = 'team'
        AND json_extract(owner.context_json, '$.instance_id') = json_extract(ready.context_json, '$.instance_id')
        AND (owner.status IN ('running', 'cancel_requested') OR
            (owner.status IN ('queued', 'retry_wait') AND (owner.created_at, owner.id) < (ready.created_at, ready.id))))";

const TASK_CONTEXT_RUNTIME_SQL: &str = "COALESCE(
    json_extract(ready.context_json, '$.runtime'),
    json_extract(json_extract(ready.context_json, '$.attrs'), '$.runtime'),
    ''
)";

fn numbered_placeholders(start_index: usize, count: usize) -> String {
    (0..count)
        .map(|offset| format!("?{}", start_index + offset))
        .collect::<Vec<_>>()
        .join(", ")
}

fn claim_ready_task_sql(exclude_count: usize, limits: Option<quota::Limits>) -> String {
    let filter = if exclude_count == 0 {
        String::new()
    } else {
        let placeholders = numbered_placeholders(3, exclude_count);
        format!(
            "AND ready.agent_id NOT IN ({placeholders})
                 AND {TASK_CONTEXT_RUNTIME_SQL} NOT IN ({placeholders})"
        )
    };
    let order = limits.map_or_else(|| " ORDER BY ".into(), quota::fair_order);
    format!(
        "SELECT {TASK_COLUMNS}, quota_subject FROM tasks AS ready WHERE {READY_TASK_WHERE}
         {filter} {order} run_after ASC, created_at ASC, id ASC LIMIT 1"
    )
}

fn waiting_ready_task_sql(exclude_count: usize) -> String {
    let placeholders = numbered_placeholders(3, exclude_count);
    format!(
        "SELECT ready.id, ready.waiting_reason FROM tasks AS ready WHERE {READY_TASK_WHERE}
         AND (ready.agent_id IN ({placeholders}) OR {TASK_CONTEXT_RUNTIME_SQL} IN ({placeholders}))
         ORDER BY run_after ASC, created_at ASC, id ASC"
    )
}

fn sync_capacity_waiting_in(
    connection: &Connection,
    now: &str,
    saturated_runtimes: &[String],
) -> Result<Vec<String>, PersistError> {
    let exclude: Vec<&str> = saturated_runtimes
        .iter()
        .map(String::as_str)
        .filter(|item| !item.is_empty())
        .collect();
    if exclude.is_empty() {
        connection.execute(
            "UPDATE tasks SET waiting_reason = NULL
             WHERE status IN ('queued', 'retry_wait') AND waiting_reason = ?1",
            params![cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY],
        )?;
        return Ok(Vec::new());
    }
    let sql = waiting_ready_task_sql(exclude.len());
    let mut bound: Vec<Box<dyn rusqlite::ToSql>> = vec![
        Box::new(now.to_owned()),
        Box::new(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.to_owned()),
    ];
    for runtime in &exclude {
        bound.push(Box::new((*runtime).to_owned()));
    }
    let refs: Vec<&dyn rusqlite::ToSql> = bound.iter().map(|b| b.as_ref()).collect();
    let mut statement = connection.prepare(&sql)?;
    let rows = statement
        .query_map(refs.as_slice(), |row| {
            Ok((row.get::<String>(0)?, row.get::<Option<String>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut waiting_ids = Vec::with_capacity(rows.len());
    for (id, current) in rows {
        if current.as_deref() != Some(cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY) {
            connection.execute(
                "UPDATE tasks SET waiting_reason = ?1
                 WHERE id = ?2 AND status IN ('queued', 'retry_wait')",
                params![cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY, id],
            )?;
        }
        waiting_ids.push(id);
    }
    if waiting_ids.is_empty() {
        connection.execute(
            "UPDATE tasks SET waiting_reason = NULL
             WHERE status IN ('queued', 'retry_wait') AND waiting_reason = ?1",
            params![cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY],
        )?;
    } else {
        let id_placeholders = numbered_placeholders(2, waiting_ids.len());
        let clear_sql = format!(
            "UPDATE tasks SET waiting_reason = NULL
             WHERE status IN ('queued', 'retry_wait')
               AND waiting_reason = ?1
               AND id NOT IN ({id_placeholders})"
        );
        let mut clear_bound: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(
            cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY.to_owned(),
        )];
        for id in &waiting_ids {
            clear_bound.push(Box::new(id.clone()));
        }
        let clear_refs: Vec<&dyn rusqlite::ToSql> =
            clear_bound.iter().map(|b| b.as_ref()).collect();
        connection.execute(&clear_sql, clear_refs.as_slice())?;
    }
    Ok(waiting_ids)
}

pub fn now() -> String {
    Utc::now().to_rfc3339()
}

fn timestamp_gt(left: &str, right: &str) -> bool {
    match (
        chrono::DateTime::parse_from_rfc3339(left),
        chrono::DateTime::parse_from_rfc3339(right),
    ) {
        (Ok(l), Ok(r)) => l > r,
        _ => left > right,
    }
}

fn write_usage(connection: &Connection, usage: &UsageRecord) -> Result<(), PersistError> {
    usage::legacy(connection, usage, "runtime")
}

fn insert_counters(connection: &Connection, usage: &UsageRecord) -> Result<(), PersistError> {
    connection.execute(
            "INSERT INTO usage_records(id, session_id, agent_id, provider, model, source, input_tokens, output_tokens, input_bytes, output_bytes, cost_micros, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                usage.id,
                usage.session_id,
                usage.agent_id,
                usage.provider,
                usage.model,
                usage.source,
                usage.input_tokens,
                usage.output_tokens,
                usage.input_bytes,
                usage.output_bytes,
                usage.cost_micros,
                usage.created_at,
            ],
        )?;
    sync::capture_usage(connection, usage)?;
    Ok(())
}

fn read_events(
    connection: &Connection,
    session_id: &str,
    run_id: Option<&str>,
    after: i64,
    limit: i64,
) -> Result<Vec<EventRecord>, PersistError> {
    let mut statement = connection.prepare("SELECT id, session_id, seq, event_type, data_json, created_at FROM events WHERE session_id = ?1 AND seq > ?2 AND (CAST(?3 AS TEXT) IS NULL OR json_extract(data_json, '$.run_id') = ?3) ORDER BY seq ASC LIMIT ?4")?;
    let rows = statement
        .query_map(params![session_id, after, run_id, limit], |row| {
            let data_json: String = row.get(4)?;
            let data = serde_json::from_str(&data_json).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    4,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            Ok(EventRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                seq: row.get(2)?,
                event_type: row.get(3)?,
                data,
                created_at: row.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn every_file_connection_uses_full_wal_durability() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("durable.sqlite");
        for _ in 0..2 {
            let store = SqliteStore::open(&path).unwrap();
            let connection = store.connection().unwrap();
            assert_eq!(
                connection
                    .query_row("PRAGMA journal_mode", [0i64; 0], |r| r.get::<String>(0))
                    .unwrap(),
                "wal"
            );
            assert_eq!(
                connection
                    .query_row("PRAGMA synchronous", [0i64; 0], |r| r.get::<i64>(0))
                    .unwrap(),
                2
            );
        }
    }

    #[tokio::test]
    async fn settings_many_preserves_order_and_matches_single_reads() {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("settings.db")).unwrap();
        store.migrate().await.unwrap();
        store
            .merge_settings("agent:alpha", 0, json!({"name": "Alpha"}))
            .await
            .unwrap();
        store
            .merge_settings("agent:beta", 0, json!({"model": "beta-model"}))
            .await
            .unwrap();

        let keys = vec![
            "agent:beta".to_owned(),
            "missing".to_owned(),
            "agent:alpha".to_owned(),
        ];
        let values = store.settings_many(&keys).await.unwrap();
        assert_eq!(values[0]["model"], json!("beta-model"));
        assert_eq!(values[1], json!({}));
        assert_eq!(values[2]["name"], json!("Alpha"));

        // Each batched value must equal the value from a single read.
        for (key, expected) in [
            ("agent:beta", &values[0]),
            ("missing", &values[1]),
            ("agent:alpha", &values[2]),
        ] {
            assert_eq!(&store.settings(key).await.unwrap().1, expected);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_reads_use_independent_connections() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("concurrent.db");
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        store
            .merge_settings("shared", 0, json!({"value": 1}))
            .await
            .unwrap();

        // More simultaneous readers than writer connections; if reads shared
        // the single writer mutex this would still pass, so assert the pool is
        // wired up and each reader sees committed data.
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                store.settings("shared").await.unwrap().1
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap()["value"], json!(1));
        }
        assert_eq!(
            store.reads.as_ref().unwrap().connections.len(),
            READ_CONNECTIONS
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_only_inbox_and_work_queries_do_not_wait_for_the_writer() {
        use crate::work::{WorkStore, Workspace};

        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("reader-paths.db")).unwrap();
        store.migrate().await.unwrap();
        store
            .save_workspace(&Workspace {
                id: "studio".into(),
                name: "Studio".into(),
            })
            .await
            .unwrap();

        let held_store = store.clone();
        let (locked, locked_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let writer = std::thread::spawn(move || {
            let _writer = held_store.connection().unwrap();
            locked.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.recv().unwrap();

        let reader_store = store.clone();
        let reader = tokio::spawn(async move {
            let page = reader_store.inbox_page(InboxFilter::default()).await?;
            let workspaces = reader_store.workspaces().await?;
            let grants = reader_store.grants("studio").await?;
            let items = reader_store.items("studio", "").await?;
            let triggers = reader_store.triggers("studio").await?;
            let sources = reader_store.event_sources("studio").await?;
            Ok::<_, PersistError>((page, workspaces, grants, items, triggers, sources))
        });
        let result = tokio::time::timeout(Duration::from_secs(1), reader).await;

        // Always release the writer before asserting so a failure cannot leave
        // the worker blocked on the test's lock.
        release.send(()).unwrap();
        writer.join().unwrap();
        let (page, workspaces, grants, items, triggers, sources) = result
            .expect("read-only store paths must not share the writer mutex")
            .expect("reader task")
            .expect("reader result");
        assert_eq!(page["items"], json!([]));
        assert_eq!(workspaces.len(), 1);
        assert_eq!(workspaces[0].id, "studio");
        assert!(grants.is_empty());
        assert!(items.is_empty());
        assert!(triggers.is_empty());
        assert!(sources.is_empty());
    }

    #[tokio::test]
    async fn migrates_and_remembers_channel_events_idempotently() {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("data.db")).unwrap();
        store.migrate().await.unwrap();
        assert!(store
            .remember_channel_event("feishu", "evt-1")
            .await
            .unwrap());
        assert!(!store
            .remember_channel_event("feishu", "evt-1")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn reuses_channel_session_from_a_new_store_connection() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("channels.db");
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        let session = SessionRecord {
            id: "original".to_owned(),
            agent_id: "claude".to_owned(),
            status: "open".to_owned(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        };
        assert!(
            store
                .bind_channel_session("wecom", "chat", &session)
                .await
                .unwrap()
                .1
        );
        drop(store);
        let restarted = SqliteStore::open(&path).unwrap();
        restarted.migrate().await.unwrap();
        let new_session = SessionRecord {
            id: "new".to_owned(),
            ..session
        };
        let (found, created) = restarted
            .bind_channel_session("wecom", "chat", &new_session)
            .await
            .unwrap();
        assert!(!created);
        assert_eq!(found.id, "original");
        assert!(restarted.get_session("new").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn active_task_lease_survives_second_instance_recovery() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("shared.db");
        let first = SqliteStore::open(&path).unwrap();
        let second = SqliteStore::open(&path).unwrap();
        first.migrate().await.unwrap();
        second.migrate().await.unwrap();

        first
            .upsert_task(&TaskRecord {
                id: "task-shared".to_string(),
                session_id: None,
                agent_id: "agent".to_string(),
                kind: "prompt".to_string(),
                source: "api".to_string(),
                thread_id: Some("thread".to_string()),
                worker_id: None,
                execution_dir: None,
                deployment_admission: None,
                options_json: None,
                context: None,
                prompt: "hello".to_string(),
                status: "queued".to_string(),
                attempts: 0,
                max_attempts: 3,
                run_after: "2026-01-01T00:00:00Z".to_string(),
                lease_until: None,
                lease_owner: None,
                lease_generation: 0,
                waiting_reason: None,
                last_error: None,
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                completed_at: None,
            })
            .await
            .unwrap();

        let claimed = first
            .claim_next_task("2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z", "instance-a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.lease_owner.as_deref(), Some("instance-a"));
        assert_eq!(
            second
                .recover_running_tasks("2026-01-01T00:00:30Z")
                .await
                .unwrap(),
            0
        );
        assert!(second
            .claim_next_task("2026-01-01T00:00:30Z", "2026-01-01T00:01:30Z", "instance-b",)
            .await
            .unwrap()
            .is_none());

        let reclaimed = second
            .claim_next_task("2026-01-01T00:02:00Z", "2026-01-01T00:03:00Z", "instance-b")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reclaimed.lease_owner.as_deref(), Some("instance-b"));
        assert!(!first
            .renew_task_lease(&claimed, "2026-01-01T00:02:01Z", "2026-01-01T00:03:10Z")
            .await
            .unwrap());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_team_fences_the_earlier_claim_in_sqlite() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("teams.db");
        let worker = SqliteStore::open(&path).unwrap();
        let peer = SqliteStore::open(&path).unwrap();
        worker.migrate().await.unwrap();
        verify_deferred_team_lease(&worker, &peer).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires a fresh disposable PostgreSQL database"]
    async fn deferred_team_fences_the_earlier_claim_in_postgres() {
        let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN")
            .expect("set a fresh disposable test database");
        let worker = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
        let peer = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
        worker.migrate().await.unwrap();
        peer.migrate().await.unwrap();
        verify_deferred_team_lease(&worker, &peer).await;
    }

    async fn verify_deferred_team_lease(worker: &dyn Store, peer: &dyn Store) {
        let start = "2026-01-01T00:00:00Z";
        let waiting = "2026-01-01T00:00:02Z";
        let expires = "2026-01-01T00:01:00Z";
        let record = TaskRecord {
            id: "team_a".into(),
            session_id: None,
            agent_id: "modeler".into(),
            kind: "team".into(),
            source: "team-workflow".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            deployment_admission: None,
            prompt: "Workflow".into(),
            options_json: None,
            context: Some(serde_json::json!({"instance_id":"blender-a"})),
            status: "queued".into(),
            attempts: 0,
            max_attempts: 3,
            run_after: start.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            last_error: None,
            created_at: start.into(),
            updated_at: start.into(),
            completed_at: None,
        };
        worker.enqueue_task(&record, None).await.unwrap();
        worker
            .enqueue_task(
                &TaskRecord {
                    id: "team_b".into(),
                    ..record
                },
                None,
            )
            .await
            .unwrap();
        let claimed = worker
            .claim_next_task(start, expires, "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, "team_a");
        assert_eq!(
            worker
                .checkpoint_team_task(&claimed, start, 0, serde_json::json!({"active":true}))
                .await
                .unwrap(),
            1
        );
        assert!(worker
            .defer_team_task(&claimed, start, waiting)
            .await
            .unwrap());
        assert!(peer
            .claim_next_task(start, expires, "peer")
            .await
            .unwrap()
            .is_none());
        // Both processes use the same stable worker id. The defer retains
        // its attempt budget and the same run is still first for this target.
        let (left, right) = tokio::join!(
            worker.claim_next_task(waiting, expires, "worker"),
            peer.claim_next_task(waiting, expires, "worker"),
        );
        let resumed = match (left.unwrap(), right.unwrap()) {
            (Some(resumed), None) | (None, Some(resumed)) => resumed,
            claims => panic!("expected one claim for the same target, got {claims:?}"),
        };
        assert_eq!(resumed.id, claimed.id);
        assert_eq!(resumed.attempts, claimed.attempts);
        assert_eq!(resumed.worker_id, claimed.worker_id);
        assert_eq!(resumed.lease_owner, claimed.lease_owner);
        assert_eq!(resumed.lease_generation, claimed.lease_generation + 1);
        assert!(serde_json::to_value(&resumed)
            .unwrap()
            .get("lease_generation")
            .is_none());
        assert!(!worker
            .renew_task_lease(&claimed, waiting, expires)
            .await
            .unwrap());
        assert!(!worker
            .defer_team_task(&claimed, waiting, expires)
            .await
            .unwrap());
        let mut stale_finish = claimed.clone();
        stale_finish.status = "completed".into();
        stale_finish.updated_at = waiting.into();
        assert!(!worker
            .finish_claimed_task(&stale_finish, None, None)
            .await
            .unwrap());
        assert!(matches!(
            worker
                .checkpoint_team_task(&claimed, waiting, 1, serde_json::json!({}))
                .await,
            Err(PersistError::Conflict(_))
        ));
        assert_eq!(
            peer.settings("team-run:team_a").await.unwrap().1["active"],
            true
        );
        assert!(worker
            .renew_task_lease(&resumed, waiting, expires)
            .await
            .unwrap());
        assert_eq!(
            peer.checkpoint_team_task(&resumed, waiting, 1, serde_json::json!({"active":false}))
                .await
                .unwrap(),
            2
        );
        let mut completed = resumed;
        completed.status = "completed".into();
        completed.updated_at = waiting.into();
        completed.completed_at = Some(waiting.into());
        assert!(worker
            .finish_claimed_task(&completed, None, None)
            .await
            .unwrap());
        assert!(!peer
            .finish_claimed_task(&completed, None, None)
            .await
            .unwrap());
        assert_eq!(
            peer.get_task(&completed.id).await.unwrap().unwrap().status,
            "completed"
        );
    }

    #[tokio::test]
    async fn dcc_lock_serializes_same_host_and_allows_distinct_hosts_in_sqlite() {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("dcc-lock.db")).unwrap();
        store.migrate().await.unwrap();
        verify_dcc_lock_serialization(&store).await;
    }

    #[tokio::test]
    #[ignore = "requires a fresh disposable PostgreSQL database"]
    async fn dcc_lock_serializes_same_host_and_allows_distinct_hosts_in_postgres() {
        let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN")
            .expect("set a fresh disposable test database");
        let store = PostgresStore::open(&dsn).await.unwrap();
        store.migrate().await.unwrap();
        verify_dcc_lock_serialization(&store).await;
    }

    async fn verify_dcc_lock_serialization(store: &dyn Store) {
        let start = "2026-01-01T00:00:00Z";
        let expires = "2026-01-01T00:01:00Z";
        store
            .upsert_session(&SessionRecord {
                id: "session".into(),
                agent_id: "agent".into(),
                status: "open".into(),
                created_at: start.into(),
                updated_at: start.into(),
                closed_at: None,
            })
            .await
            .unwrap();

        fn dcc_task(id: &str, attrs: Value, created_at: &str, at: &str) -> TaskRecord {
            TaskRecord {
                id: id.into(),
                session_id: Some("session".into()),
                agent_id: "agent".into(),
                kind: "prompt".into(),
                source: "test".into(),
                thread_id: Some(id.into()),
                worker_id: None,
                execution_dir: None,
                deployment_admission: None,
                prompt: "edit scene".into(),
                options_json: None,
                context: Some(attrs),
                status: "queued".into(),
                attempts: 0,
                max_attempts: 3,
                run_after: at.into(),
                lease_until: None,
                lease_owner: None,
                lease_generation: 0,
                waiting_reason: None,
                last_error: None,
                created_at: created_at.into(),
                updated_at: at.into(),
                completed_at: None,
            }
        }

        // Legacy tasks carry only gateway_session: the effective lock falls
        // back to it so same-host lanes still serialize.
        let legacy = [
            (
                "dcc-0",
                serde_json::json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"maya-a"}}),
                "2026-01-01T00:00:01Z",
            ),
            (
                "dcc-1",
                serde_json::json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"maya-a"}}),
                "2026-01-01T00:00:02Z",
            ),
            (
                "dcc-2",
                serde_json::json!({"kind":"dcc","app":"blender","attrs":{"gateway_session":"blender-a"}}),
                "2026-01-01T00:00:03Z",
            ),
        ];
        for (id, attrs, created) in legacy {
            store
                .enqueue_task(&dcc_task(id, attrs, created, start), None)
                .await
                .unwrap();
        }
        let first = store
            .claim_next_task(start, expires, "worker-a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, "dcc-0");
        let parallel = store
            .claim_next_task(start, expires, "worker-b")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(parallel.id, "dcc-2");
        assert!(store
            .claim_next_task(start, expires, "worker-c")
            .await
            .unwrap()
            .is_none());
        let mut completed = first.clone();
        completed.status = "completed".into();
        completed.updated_at = start.into();
        completed.completed_at = Some(start.into());
        assert!(store
            .finish_claimed_task(&completed, None, None)
            .await
            .unwrap());
        let resumed = store
            .claim_next_task(start, expires, "worker-c")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, "dcc-1");

        // Explicit nested dcc_lock: two different hosts/lanes with the same
        // lock must not both claim, while a different lock runs in parallel.
        let explicit = [
            (
                "dcc-3",
                serde_json::json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"maya-x","dcc_lock":"host-x"}}),
                "2026-01-01T00:00:11Z",
            ),
            (
                "dcc-4",
                serde_json::json!({"kind":"dcc","app":"blender","attrs":{"gateway_session":"blender-y","dcc_lock":"host-x"}}),
                "2026-01-01T00:00:12Z",
            ),
            (
                "dcc-5",
                serde_json::json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"maya-z","dcc_lock":"host-z"}}),
                "2026-01-01T00:00:13Z",
            ),
        ];
        for (id, attrs, created) in explicit {
            store
                .enqueue_task(&dcc_task(id, attrs, created, start), None)
                .await
                .unwrap();
        }
        let owner = store
            .claim_next_task(start, expires, "worker-d")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(owner.id, "dcc-3");
        let different_lock = store
            .claim_next_task(start, expires, "worker-e")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(different_lock.id, "dcc-5");
        assert!(store
            .claim_next_task(start, expires, "worker-f")
            .await
            .unwrap()
            .is_none());
        let mut owner_done = owner.clone();
        owner_done.status = "completed".into();
        owner_done.updated_at = start.into();
        owner_done.completed_at = Some(start.into());
        assert!(store
            .finish_claimed_task(&owner_done, None, None)
            .await
            .unwrap());
        let same_lock = store
            .claim_next_task(start, expires, "worker-f")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(same_lock.id, "dcc-4");
    }

    #[tokio::test]
    async fn claim_next_task_excluding_skips_saturated_agents_and_exposes_waiting_reason() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let start = "2026-01-01T00:00:00Z";
        let expires = "2026-01-01T00:01:00Z";
        for (id, agent) in [("first", "slow"), ("second", "fast"), ("third", "slow")] {
            store
                .enqueue_task(
                    &TaskRecord {
                        id: id.into(),
                        session_id: None,
                        agent_id: agent.into(),
                        kind: "prompt".into(),
                        source: "api".into(),
                        prompt: "do work".into(),
                        status: "queued".into(),
                        attempts: 0,
                        max_attempts: 1,
                        run_after: start.into(),
                        created_at: start.into(),
                        updated_at: start.into(),
                        waiting_reason: None,
                        completed_at: None,
                        lease_until: None,
                        lease_owner: None,
                        lease_generation: 0,
                        last_error: None,
                        thread_id: None,
                        worker_id: None,
                        execution_dir: None,
                        deployment_admission: None,
                        options_json: None,
                        context: None,
                    },
                    None,
                )
                .await
                .unwrap();
        }
        let first = store
            .claim_next_task(start, expires, "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, "first");
        store
            .set_task_waiting_reason("third", Some(cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY))
            .await
            .unwrap();
        let second = store
            .claim_next_task_excluding(start, expires, "worker", &["slow".into()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.id, "second");
        assert!(store
            .claim_next_task_excluding(start, expires, "worker", &["slow".into()])
            .await
            .unwrap()
            .is_none());
        let waiting = store.get_task("third").await.unwrap().unwrap();
        assert_eq!(
            waiting.waiting_reason.as_deref(),
            Some(cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY)
        );
        let mut first_done = first.clone();
        first_done.status = "completed".into();
        first_done.completed_at = Some(start.into());
        first_done.waiting_reason = None;
        assert!(store
            .finish_claimed_task(&first_done, None, None)
            .await
            .unwrap());
        let third = store
            .claim_next_task_excluding(start, expires, "worker", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(third.id, "third");
        assert_eq!(third.waiting_reason, None);
    }

    #[tokio::test]
    async fn claim_excluding_preserves_session_fifo_filters_context_runtime_and_clears_on_cancel() {
        // Verify generated SQL translates cleanly for PostgreSQL with zero unnumbered `?`.
        assert!(!db::pg_sql(&claim_ready_task_sql(2, None)).contains('?'));
        assert!(!db::pg_sql(&waiting_ready_task_sql(2)).contains('?'));

        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        for sid in ["s1", "s2"] {
            store
                .upsert_session(&SessionRecord {
                    id: sid.into(),
                    agent_id: "fast".into(),
                    status: "open".into(),
                    created_at: "2026-01-01T00:00:00Z".into(),
                    updated_at: "2026-01-01T00:00:00Z".into(),
                    closed_at: None,
                })
                .await
                .unwrap();
        }

        let expires = "2099-01-01T00:02:00Z";
        // Turn 1 in s1 targets saturated `slow` via context.runtime even though agent_id is `fast`.
        // Turn 2 in s1 targets `fast`, so per-session FIFO must keep it behind Turn 1.
        // Turn 3 in s2 targets `fast`, so it is independent and must dispatch immediately.
        for (id, sid, at, ctx) in [
            (
                "s1-turn1-ctx-slow",
                "s1",
                "2026-01-01T00:00:01Z",
                Some(json!({"runtime": "slow"})),
            ),
            ("s1-turn2-fast", "s1", "2026-01-01T00:00:02Z", None),
            ("s2-turn1-fast", "s2", "2026-01-01T00:00:03Z", None),
        ] {
            let mut task: TaskRecord = serde_json::from_value(json!({
                "id": id,
                "session_id": sid,
                "agent_id": "fast",
                "kind": "prompt",
                "source": "api",
                "prompt": "work",
                "status": "queued",
                "attempts": 0,
                "max_attempts": 1,
                "run_after": at,
                "created_at": at,
                "updated_at": at
            }))
            .unwrap();
            task.context = ctx;
            store.enqueue_task(&task, None).await.unwrap();
        }

        let now_ts = "2026-01-01T00:00:10Z";
        let claimed = store
            .claim_next_task_excluding(now_ts, expires, "worker", &["slow".into()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, "s2-turn1-fast");
        assert!(store
            .claim_next_task_excluding(now_ts, expires, "worker", &["slow".into()])
            .await
            .unwrap()
            .is_none());

        let turn1 = store.get_task("s1-turn1-ctx-slow").await.unwrap().unwrap();
        assert_eq!(turn1.status, "queued");
        assert_eq!(turn1.attempts, 0);
        assert_eq!(
            turn1.waiting_reason.as_deref(),
            Some(cuemesh_core::WAITING_FOR_RUNTIME_CAPACITY)
        );
        // Turn 2 in s1 is waiting on Turn 1 in its session, not claimed out of order.
        let turn2 = store.get_task("s1-turn2-fast").await.unwrap().unwrap();
        assert_eq!(turn2.status, "queued");
        assert_eq!(turn2.attempts, 0);

        // Cancelling the waiting head clears waiting_reason and unblocks Turn 2 in s1.
        let cancelled = store
            .cancel_task("s1-turn1-ctx-slow", "2026-01-01T00:00:11Z")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(cancelled.waiting_reason, None);
        assert_eq!(
            store
                .get_task("s1-turn1-ctx-slow")
                .await
                .unwrap()
                .unwrap()
                .waiting_reason,
            None
        );

        let next = store
            .claim_next_task_excluding("2026-01-01T00:00:12Z", expires, "worker", &["slow".into()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.id, "s1-turn2-fast");
    }

    #[tokio::test]
    async fn replay_task_preserves_inherited_goal_and_repairs_provenance() {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("replay.db")).unwrap();
        store.migrate().await.unwrap();
        store
            .upsert_session(&SessionRecord {
                id: "session".into(),
                agent_id: "agent".into(),
                status: "open".into(),
                created_at: "2026-12-24T00:00:00+00:00".into(),
                updated_at: "2026-12-24T00:00:00+00:00".into(),
                closed_at: None,
            })
            .await
            .unwrap();
        let at = "2026-12-24T00:00:00+00:00";
        let task = |id: &str| TaskRecord {
            id: id.into(),
            session_id: Some("session".into()),
            agent_id: "agent".into(),
            kind: "prompt".into(),
            source: "web".into(),
            thread_id: Some("session".into()),
            worker_id: None,
            execution_dir: None,
            deployment_admission: None,
            prompt: "inspect".into(),
            options_json: Some(json!({"model": "sonnet"}).to_string()),
            context: None,
            status: "queued".into(),
            attempts: 0,
            max_attempts: 1,
            run_after: at.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            last_error: None,
            created_at: at.into(),
            updated_at: at.into(),
            completed_at: None,
        };
        let root = task("run_root");
        store
            .admit_task(
                &root,
                None,
                &Admission {
                    goal: Some(("ship".into(), GoalLimits::default())),
                    parent: None,
                },
            )
            .await
            .unwrap();
        let child = task("run_child");
        store
            .admit_task(
                &child,
                Some(("key", "fingerprint")),
                &Admission {
                    goal: None,
                    parent: Some(("run_root".into(), REQUEST_CANCEL.into())),
                },
            )
            .await
            .unwrap();

        // Same key and fingerprint under the tree's inherited goal replays the
        // child and writes the missing write-once binding from its stored task.
        let (replayed, binding) = store
            .replay_task(
                &task("run_ignored"),
                "key",
                "fingerprint",
                &Admission {
                    goal: None,
                    parent: Some(("run_root".into(), REQUEST_CANCEL.into())),
                },
                Some("acp".into()),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        let binding = binding.expect("initial replay repairs missing provenance");
        assert_eq!(replayed.id, "run_child");
        assert_eq!(binding.harness_id.as_deref(), Some("acp"));
        assert_eq!(binding.model.as_deref(), Some("sonnet"));
        assert_eq!(binding.bound_at, at);
        let (_, stored) = store
            .settings(&provenance::provenance_key("session"))
            .await
            .unwrap();
        assert_eq!(provenance::extract_binding(&stored), Some(binding.clone()));

        // When a binding already exists, replay returns the stored binding unchanged.
        let (_, existing_binding) = store
            .replay_task(
                &task("run_ignored"),
                "key",
                "fingerprint",
                &Admission {
                    goal: None,
                    parent: Some(("run_root".into(), REQUEST_CANCEL.into())),
                },
                Some("model-api".into()),
                Some("other-default".into()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(existing_binding, Some(binding));

        // A changed fingerprint (e.g. adding or changing a goal) is a conflict;
        // a repeated replay of the inherited child stays idempotent.
        assert!(matches!(
            store
                .replay_task(
                    &task("run_ignored"),
                    "key",
                    "other-fingerprint",
                    &Admission {
                        goal: None,
                        parent: Some(("run_root".into(), REQUEST_CANCEL.into())),
                    },
                    Some("acp".into()),
                    None,
                )
                .await,
            Err(PersistError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn replay_task_uses_default_model_and_skips_pre_reset_provenance_after_fresh_start() {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("replay-fresh.db")).unwrap();
        store.migrate().await.unwrap();
        store
            .upsert_session(&SessionRecord {
                id: "session".into(),
                agent_id: "model-agent".into(),
                status: "open".into(),
                created_at: "2026-12-24T00:00:00Z".into(),
                updated_at: "2026-12-24T00:00:00Z".into(),
                closed_at: None,
            })
            .await
            .unwrap();
        let at = "2026-12-24T00:00:00Z";
        let task = TaskRecord {
            id: "run_default_model".into(),
            session_id: Some("session".into()),
            agent_id: "model-agent".into(),
            kind: "prompt".into(),
            source: "web".into(),
            thread_id: Some("session".into()),
            worker_id: None,
            execution_dir: None,
            deployment_admission: None,
            prompt: "inspect".into(),
            options_json: None,
            context: None,
            status: "queued".into(),
            attempts: 0,
            max_attempts: 1,
            run_after: at.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            last_error: None,
            created_at: at.into(),
            updated_at: at.into(),
            completed_at: None,
        };
        store
            .enqueue_task(&task, Some(("default-key", "fp-default")))
            .await
            .unwrap();

        // Repairing an unbound model-api receipt preserves the resolved default model.
        let (replayed, repaired) = store
            .replay_task(
                &task,
                "default-key",
                "fp-default",
                &Admission::default(),
                Some("model-api".into()),
                Some("gpt-5.4".into()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replayed.id, "run_default_model");
        let repaired = repaired.expect("model-api replay repairs default model");
        assert_eq!(repaired.harness_id.as_deref(), Some("model-api"));
        assert_eq!(repaired.model.as_deref(), Some("gpt-5.4"));

        // Start Fresh clears provenance and appends a `session.fresh_start` event
        // (test mixed RFC3339 `+00:00` vs `Z` formatting so ordering is chronological).
        let (rev, _) = store
            .settings(&provenance::provenance_key("session"))
            .await
            .unwrap();
        store
            .merge_settings(
                &provenance::provenance_key("session"),
                rev,
                json!({ "binding": Value::Null }),
            )
            .await
            .unwrap();
        store
            .append_event(&EventRecord {
                id: "evt_fresh_1".into(),
                session_id: "session".into(),
                seq: 0,
                event_type: "session.fresh_start".into(),
                data: json!({ "reset_at": "2026-12-24T00:00:00.500+00:00" }),
                created_at: "2026-12-24T00:00:00.500+00:00".into(),
            })
            .await
            .unwrap();

        let (replayed_after_reset, binding_after_reset) = store
            .replay_task(
                &task,
                "default-key",
                "fp-default",
                &Admission::default(),
                Some("model-api".into()),
                Some("gpt-5.4".into()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replayed_after_reset.id, "run_default_model");
        assert!(binding_after_reset.is_none());
        let (_, stored_after_reset) = store
            .settings(&provenance::provenance_key("session"))
            .await
            .unwrap();
        assert!(provenance::extract_binding(&stored_after_reset).is_none());
    }
}
