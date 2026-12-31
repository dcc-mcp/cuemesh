//! One physical schema per account, one bounded pool for the entire service.
//! Search path selects objects. Forced RLS additionally denies qualified reads
//! from another scope and reads from a fresh, unbound application connection.
use super::{db, params, PersistError, PostgresStore, Store, TenantStorage};
use crate::{hybrid, quota};
use cuemesh_core::platform::{Principal, DEFAULT_TENANT_ID};
use std::sync::Arc;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Scope {
    pub(super) id: Arc<str>,
    schema: Arc<str>,
    root: bool,
    bypass_rls: bool,
    hub: Option<Arc<HubGrant>>,
}

#[derive(Clone, PartialEq, Eq)]
struct HubGrant {
    personal: String,
    team_read: String,
    team_write: String,
}

impl Scope {
    pub(super) fn root(db: &db::Connection) -> Result<Self, PersistError> {
        let (schema, bypass_rls): (Option<String>, bool) = db.query_row(
            "SELECT pg_catalog.current_schema()::text, rolsuper OR rolbypassrls
             FROM pg_catalog.pg_roles WHERE rolname = current_user",
            params![],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let schema = schema
            .filter(|s| {
                !s.is_empty()
                    && !s.starts_with("pg_")
                    && !s.starts_with("cm_t_")
                    && s != "information_schema"
            })
            .ok_or(PersistError::Conflict(
                "PostgreSQL requires a dedicated CueMesh root schema",
            ))?;
        Ok(Self {
            id: DEFAULT_TENANT_ID.into(),
            schema: schema.into(),
            root: true,
            bypass_rls,
            hub: None,
        })
    }

    pub(super) fn bind(&self, db: &db::Connection) -> Result<(), PersistError> {
        // Do not inherit the rest of a DSN's search_path, especially public.
        // No application SQL runs between checkout and this statement.
        let hub = self.hub.as_deref();
        let active: Option<String> = db.query_row(
            "SELECT pg_catalog.current_schema()::text FROM (
                SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident(?1), false),
                       pg_catalog.set_config('cuemesh.tenant_schema', ?1, false),
                       pg_catalog.set_config('cuemesh.hub_personal', ?2, false),
                       pg_catalog.set_config('cuemesh.hub_team_read', ?3, false),
                       pg_catalog.set_config('cuemesh.hub_team_write', ?4, false)
             ) AS bound",
            [
                self.schema.as_ref(),
                hub.map_or("", |g| g.personal.as_str()),
                hub.map_or("", |g| g.team_read.as_str()),
                hub.map_or("", |g| g.team_write.as_str()),
            ],
            |r| r.get(0),
        )?;
        if active.as_deref() != Some(&self.schema) {
            return Err(PersistError::Conflict(
                "PostgreSQL tenant schema unavailable",
            ));
        }
        Ok(())
    }

    fn require_admin(&self, id: &str) -> Result<(), PersistError> {
        if !self.root
            || id.is_empty()
            || id.len() > 64
            || id == DEFAULT_TENANT_ID
            || !id.as_bytes()[0].is_ascii_alphanumeric()
            || !id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(PersistError::InvalidInput(
                "invalid PostgreSQL tenant scope",
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl TenantStorage for PostgresStore {
    fn hub_memories(
        &self,
        binding: &hybrid::Binding,
        team: hybrid::TeamAccess,
    ) -> Result<Arc<dyn hybrid::HybridStore>, PersistError> {
        self.validate_role()?;
        self.scope.require_admin(&binding.account_id)?;
        if !binding.valid() || !quota::Subject::current().permits(&binding.account_id) {
            return Err(PersistError::InvalidInput("invalid hub memory grant"));
        }
        let team_space = binding.team().storage_key()?;
        let grant = HubGrant {
            personal: binding.personal().storage_key()?,
            team_read: if team.allows(false) {
                team_space.clone()
            } else {
                String::new()
            },
            team_write: if team.allows(true) {
                team_space
            } else {
                String::new()
            },
        };
        Ok(Arc::new(Self {
            operations: self.operations.clone(),
            events: Default::default(),
            scope: Scope {
                id: binding.account_id.as_str().into(),
                schema: self.scope.schema.clone(),
                root: false,
                bypass_rls: false,
                hub: Some(Arc::new(grant)),
            },
        }))
    }

    fn validate_role(&self) -> Result<(), PersistError> {
        if !self.scope.root {
            return Err(PersistError::InvalidInput(
                "tenant handles cannot administer accounts",
            ));
        }
        // Keep existing single-account databases usable, but never silently
        // claim RLS isolation for a login that PostgreSQL exempts from it.
        if self.scope.bypass_rls {
            return Err(PersistError::Conflict(
                "shared PostgreSQL requires a NOSUPERUSER NOBYPASSRLS service role",
            ));
        }
        Ok(())
    }

    async fn open_tenant(&self, principal: &Principal) -> Result<Arc<dyn Store>, PersistError> {
        Ok(Arc::new(self.for_principal(principal).await?))
    }

    async fn purge_tenant(&self, id: &str) -> Result<(), PersistError> {
        self.manage_schema(id, true).await.map(|_| ())
    }
}

pub(super) fn clear(db: &db::Connection) -> Result<(), PersistError> {
    db.execute_batch("SET search_path = ''; SET cuemesh.tenant_schema = '';
        SET cuemesh.hub_personal = ''; SET cuemesh.hub_team_read = ''; SET cuemesh.hub_team_write = ''")?;
    Ok(())
}

impl PostgresStore {
    /// The root handle is the compatibility view for the default owner.
    /// Only this trusted capability may provision an authenticated tenant.
    pub async fn for_principal(&self, principal: &Principal) -> Result<Self, PersistError> {
        if !self.scope.root {
            return Err(PersistError::InvalidInput(
                "missing or invalid tenant principal",
            ));
        }
        let account = quota::storage_account(principal)?;
        let scope = if account == DEFAULT_TENANT_ID {
            self.scope.clone()
        } else {
            let schema = self.manage_schema(account, false).await?;
            Scope {
                id: account.into(),
                schema: schema.into(),
                root: false,
                bypass_rls: false,
                hub: None,
            }
        };
        Ok(Self {
            operations: self.operations.clone(),
            // One event registry per account, shared by all pool workers.
            events: if scope.root {
                self.events.clone()
            } else {
                Default::default()
            },
            scope,
        })
    }

    async fn manage_schema(&self, id: &str, purge: bool) -> Result<String, PersistError> {
        self.validate_role()?;
        self.scope.require_admin(id)?;
        let id = id.to_owned();
        self.execute(move |engine| {
            let db = engine.connection()?;
            // Serialize concurrent first opens and purges using the root lock.
            let tx = db.begin(true)?;
            // Include the legacy namespace; two deployments may share a DB.
            // No request, account ID or DSN fragment is interpolated as SQL.
            let schema: String = tx.query_row(
                "SELECT 'cm_t_' || left(encode(sha256(convert_to(
                 current_schema()::text || ':' || ?1::text, 'UTF8')), 'hex'), 56)",
                [&id],
                |r| r.get(0),
            )?;
            let owned: Option<bool> = tx.query_row(
                "SELECT (SELECT pg_catalog.pg_get_userbyid(nspowner) = current_user AND
                        coalesce(obj_description(oid, 'pg_namespace'), '') = 'CueMesh tenant v1'
                         FROM pg_catalog.pg_namespace WHERE nspname = ?1::text)",
                [&schema],
                |r| r.get(0),
            )?;
            match (owned, purge) {
                (Some(false), _) => {
                    return Err(PersistError::Conflict(
                        "PostgreSQL tenant namespace is not owned by CueMesh",
                    ))
                }
                (None, false) => tx.execute_batch(&format!(
                    "CREATE SCHEMA {schema}; REVOKE ALL ON SCHEMA {schema} FROM PUBLIC;
                     COMMENT ON SCHEMA {schema} IS 'CueMesh tenant v1'"
                ))?,
                (Some(true), true) => tx.execute_batch(&format!("DROP SCHEMA {schema} CASCADE"))?,
                _ => {}
            }
            tx.commit()?;
            Ok(schema)
        })
        .await
    }
}

// Parent tables precede their dependents. Also used by the SQLite importer.
// Do not change policies on unrelated tables in an existing root namespace.
pub(super) const TABLES: &[&str] = &[
    "sessions",
    "messages",
    "tasks",
    "runs",
    "events",
    "approvals",
    "prompt_requests",
    "session_imports",
    "agent_plugin_overrides",
    "channel_inbox",
    "channel_sessions",
    "bots",
    "bot_schedules",
    "usage_records",
    "usage_details",
    "run_usage",
    "workspaces",
    "work_grants",
    "work_items",
    "work_triggers",
    "work_event_sources",
    "work_deliveries",
    "work_runs",
    "work_timeline",
    "work_artifacts",
    "work_artifact_versions",
    "work_reviews",
    "inbox_items",
    "inbox_changes",
    "inbox_counters",
    "workspace_settings",
    "feed_entries",
    "agent_memories",
    "agent_memory_revisions",
    "prompt_reconciliations",
    "feed_subscription_clock",
    "feed_subscriptions",
    "feed_consumer_progress",
    "sync_identity",
    "sync_state",
    "sync_log",
    "sync_inbox",
    "sync_conflicts",
    "sync_subscription_map",
    "session_homes",
    "sync_remote_runs",
    "sync_memory_binding",
    "sync_memory_private",
    "sync_memory_records",
    "sync_memory_inbox",
    "run_lineage",
    "run_goals",
    "handoffs",
    "handoff_audit",
    "handoff_returns",
    "handoff_senders",
    "steer_inputs",
    "steer_receipts",
    "issue_state",
    "issue_records",
    "issue_terms",
    "issue_approval_links",
    "external_bindings",
    "external_event_receipts",
    "task_checkpoint_bindings",
    "task_checkpoints",
    "task_step_receipts",
    "task_rewinds",
    "user_tasks",
    "user_task_events",
    "user_task_runs",
    "user_task_aliases",
    "user_task_calls",
    "live_control_receipts",
    "user_task_actions",
    "run_controls",
    "run_takeovers",
    "run_questions",
    "task_dispatch",
    "request_quotas",
    "app_registry_records",
    "app_registry_receipts",
    "connector_receipts",
];

pub(super) const ARTIFACTS: &[&str] = &[
    "artifacts",
    "artifact_versions",
    "artifact_kv",
    "artifact_comments",
];
pub(super) const OUTPUTS: &[&str] = &[
    "tool_artifacts",
    "tool_artifact_versions",
    "tool_artifact_kv",
    "tool_artifact_comments",
];

/// The legacy root may share a schema with non-CueMesh objects. Capture its
/// pre-existing relations under the migration lock, without trusting names.
pub(super) fn existing_tables(tx: &db::Connection) -> Result<Vec<i64>, PersistError> {
    Ok(tx
        .prepare(
            "SELECT oid::bigint FROM pg_catalog.pg_class
         WHERE relnamespace=current_schema()::regnamespace AND relkind IN ('r','p')",
        )?
        .query_map(params![], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub(super) fn protect_tables(tx: &db::Connection, before: &[i64]) -> Result<(), PersistError> {
    // A restrictive policy cannot be bypassed by another permissive policy.
    // Use the physical schema literal, not current_schema() on the read side.
    // Guard every relation in private schemas and every newly migrated table
    // in the root, even before a later feature extends the import manifest.
    let existing = before
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    tx.execute_batch(&format!(
        r#"DO $guard$
        DECLARE obj regclass; rel record; visible text; writable text;
          ordinary constant text := $rule$COALESCE(current_setting('cuemesh.hub_personal', true),'')=''$rule$;
        BEGIN
          FOR rel IN SELECT c.oid::regclass AS object_id,c.relname FROM pg_catalog.pg_class c
            WHERE c.relnamespace=current_schema()::regnamespace AND c.relkind IN ('r','p')
            AND (left(current_schema()::text,5)='cm_t_'
              OR c.oid::bigint <> ALL(ARRAY[{existing}]::bigint[])
              OR c.relname IN ('cuemesh_schema_migrations','cuemesh_sqlite_import','{}')
              OR EXISTS (SELECT FROM pg_policy WHERE polrelid=c.oid AND polname='cuemesh_scope'))
          LOOP
            obj := rel.object_id;
            IF NOT EXISTS (SELECT FROM pg_policy WHERE polrelid=obj AND polname='cuemesh_scope') THEN
              EXECUTE format('CREATE POLICY cuemesh_scope ON %s AS RESTRICTIVE USING
                (current_setting(''cuemesh.tenant_schema'', true) = %L)', obj, current_schema());
            END IF;
            -- A hub grant sees only its two exact space keys. A read-only
            -- team grant cannot turn an UPSERT into a team retirement.
            IF NOT EXISTS (SELECT FROM pg_policy WHERE polrelid=obj AND polname='cuemesh_hub') THEN
              visible := ordinary;
              writable := ordinary;
              IF rel.relname='sync_memory_records' THEN
                visible := ordinary || $rule$ OR space IN (current_setting('cuemesh.hub_personal',true),
                    NULLIF(current_setting('cuemesh.hub_team_read',true),''))$rule$;
                writable := ordinary || $rule$ OR space IN (current_setting('cuemesh.hub_personal',true),
                    NULLIF(current_setting('cuemesh.hub_team_write',true),''))$rule$;
              ELSIF rel.relname='sync_memory_inbox' THEN
                visible := ordinary || $rule$ OR principal=current_setting('cuemesh.hub_personal',true)$rule$;
                writable := visible;
              ELSIF rel.relname='sync_identity' THEN
                visible := 'true';
              END IF;
              EXECUTE format('CREATE POLICY cuemesh_hub ON %s AS RESTRICTIVE USING (%s) WITH CHECK (%s)',obj,visible,writable);
            END IF;
            IF rel.relname IN ('sync_memory_records','sync_identity') AND NOT EXISTS
                (SELECT FROM pg_policy WHERE polrelid=obj AND polname='cuemesh_hub_no_delete') THEN
              EXECUTE format('CREATE POLICY cuemesh_hub_no_delete ON %s AS RESTRICTIVE FOR DELETE USING (%s)',obj,ordinary);
            END IF;
            IF NOT EXISTS (SELECT FROM pg_policy WHERE polrelid=obj AND polname='cuemesh_access') THEN
              EXECUTE format('CREATE POLICY cuemesh_access ON %s USING (true)', obj);
            END IF;
            IF NOT EXISTS (SELECT FROM pg_class WHERE oid=obj AND relrowsecurity AND relforcerowsecurity) THEN
              EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY', obj);
              EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', obj);
            END IF;
          END LOOP;
        END $guard$"#, [TABLES, ARTIFACTS, OUTPUTS].concat().join("','")
    ))?;
    Ok(())
}
