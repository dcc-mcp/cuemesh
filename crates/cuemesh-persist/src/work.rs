use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize)]
pub struct Workspace {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Viewer,
    Operator,
    Reviewer,
}

impl Role {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Reviewer => "reviewer",
        }
    }

    fn from_sql(value: &str) -> rusqlite::Result<Self> {
        match value {
            "viewer" => Ok(Self::Viewer),
            "operator" => Ok(Self::Operator),
            "reviewer" => Ok(Self::Reviewer),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Grant {
    pub id: String,
    pub workspace_id: String,
    pub label: String,
    pub role: Role,
    pub kind: String,
    pub paired: bool,
    pub revoked: bool,
}

#[derive(Debug, Serialize)]
pub struct WorkItem {
    pub id: String,
    pub workspace_id: String,
    pub title: String,
    pub description: String,
    pub status: String,
    pub revision: i64,
    pub assignee: Option<String>,
    pub session_id: Option<String>,
    pub external_source: Option<String>,
    pub external_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug)]
pub struct NewItem {
    pub id: String,
    pub workspace_id: String,
    pub title: String,
    pub description: String,
    pub session: Option<SessionRecord>,
    pub session_id: Option<String>,
    pub external: Option<(String, String)>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Trigger {
    pub id: String,
    pub workspace_id: String,
    pub source: String,
    pub event_type: String,
    pub bot_id: Option<String>,
    #[serde(skip)]
    pub secret_env: String,
    pub enabled: bool,
}

/// ADR 0006: a workspace credential that authorizes events, not owner actions.
/// Only the environment variable *name* is stored.
#[derive(Clone, Debug, Serialize)]
pub struct EventSource {
    pub id: String,
    pub workspace_id: String,
    #[serde(skip)]
    pub secret_env: String,
    pub enabled: bool,
}

#[derive(Debug, Serialize)]
pub struct Delivery {
    pub event_id: String,
    pub item_id: String,
    pub run_id: Option<String>,
    pub received_at: String,
}

#[derive(Debug, Serialize)]
pub struct ArtifactVersion {
    pub artifact_id: String,
    pub version: i64,
    pub name: String,
    pub sha256: String,
    pub size: i64,
    pub actor_id: String,
    pub created_at: String,
    pub review: Option<Review>,
}

#[derive(Debug, Serialize)]
pub struct Review {
    pub actor_id: String,
    pub decision: String,
    pub note: String,
    pub created_at: String,
}

#[derive(Debug)]
pub struct Upload {
    pub artifact_id: String,
    pub name: Option<String>,
    pub expected_version: i64,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

pub struct ArtifactDecision<'a> {
    pub actor: &'a str,
    pub decision: &'a str,
    pub note: &'a str,
}

#[async_trait]
pub trait WorkStore {
    async fn workspaces(&self) -> Result<Vec<Workspace>, PersistError>;
    async fn save_workspace(&self, workspace: &Workspace) -> Result<(), PersistError>;
    async fn grants(&self, workspace: &str) -> Result<Vec<Grant>, PersistError>;
    async fn invite(&self, grant: &Grant, hash: &str, expires: i64) -> Result<(), PersistError>;
    async fn pair(&self, invite: &str, token: &str, at: i64)
        -> Result<Option<Grant>, PersistError>;
    async fn credential(&self, token: &str) -> Result<Option<Grant>, PersistError>;
    async fn revoke(&self, workspace: &str, id: &str) -> Result<(), PersistError>;
    async fn items(&self, workspace: &str, after: &str) -> Result<Vec<WorkItem>, PersistError>;
    async fn item(&self, workspace: &str, id: &str) -> Result<WorkItem, PersistError>;
    async fn create_item(&self, item: NewItem, actor: &str) -> Result<WorkItem, PersistError>;
    async fn change_item(
        &self,
        workspace: &str,
        id: &str,
        revision: i64,
        status: Option<&str>,
        assignee: Option<Option<&str>>,
        actor: &str,
    ) -> Result<WorkItem, PersistError>;
    async fn timeline(
        &self,
        workspace: &str,
        id: &str,
        after: i64,
    ) -> Result<Vec<Value>, PersistError>;
    async fn runs_for_item(&self, workspace: &str, id: &str) -> Result<Vec<String>, PersistError>;
    async fn enqueue_item_run(
        &self,
        workspace: &str,
        id: &str,
        key: &str,
        bot: &Bot,
        task: &TaskRecord,
        actor: &str,
    ) -> Result<String, PersistError>;
    async fn triggers(&self, workspace: &str) -> Result<Vec<Trigger>, PersistError>;
    async fn trigger(&self, id: &str) -> Result<Trigger, PersistError>;
    async fn create_trigger(&self, trigger: &Trigger) -> Result<(), PersistError>;
    async fn disable_trigger(&self, workspace: &str, id: &str) -> Result<(), PersistError>;
    async fn event_sources(&self, workspace: &str) -> Result<Vec<EventSource>, PersistError>;
    async fn event_source(&self, id: &str) -> Result<EventSource, PersistError>;
    async fn create_event_source(&self, source: &EventSource) -> Result<(), PersistError>;
    async fn disable_event_source(&self, workspace: &str, id: &str) -> Result<(), PersistError>;
    /// Enabled triggers in `workspace` whose event type matches, in a stable order.
    async fn matching_triggers(
        &self,
        workspace: &str,
        event_type: &str,
    ) -> Result<Vec<Trigger>, PersistError>;
    async fn deliveries(
        &self,
        workspace: &str,
        trigger: &str,
        after: &str,
    ) -> Result<Vec<Delivery>, PersistError>;
    async fn delivery(
        &self,
        trigger: &str,
        event: &str,
        digest: &str,
    ) -> Result<Option<Delivery>, PersistError>;
    async fn receive(
        &self,
        trigger: &Trigger,
        event: &str,
        digest: &str,
        item: NewItem,
        dispatch: Option<(&Bot, &TaskRecord)>,
    ) -> Result<Delivery, PersistError>;
    async fn artifact_versions(
        &self,
        workspace: &str,
        item: &str,
    ) -> Result<Vec<ArtifactVersion>, PersistError>;
    async fn upload_artifact(
        &self,
        workspace: &str,
        item: &str,
        upload: Upload,
        actor: &str,
    ) -> Result<ArtifactVersion, PersistError>;
    async fn download_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
    ) -> Result<(ArtifactVersion, Vec<u8>), PersistError>;
    async fn review_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
        review: ArtifactDecision<'_>,
    ) -> Result<ArtifactVersion, PersistError>;
}

const ITEM: &str = "id,workspace_id,title,description,status,revision,assignee,session_id,external_source,external_id,created_at,updated_at";
const GRANT: &str = "id,workspace_id,label,role,kind,token_hash IS NOT NULL,revoked";
const TRIGGER: &str = "id,workspace_id,source,event_type,bot_id,secret_env,enabled";
const VERSION: &str = "a.id,v.version,a.name,v.sha256,length(v.bytes),v.actor_id,v.created_at,r.actor_id,r.decision,r.note,r.created_at";
const VERSION_JOIN: &str =
    "FROM work_artifacts a JOIN work_artifact_versions v ON v.artifact_id=a.id
    LEFT JOIN work_reviews r ON r.artifact_id=v.artifact_id AND r.version=v.version";
const DELIVERY: &str = "event_id,item_id,run_id,received_at";

fn query_rows<T>(
    db: &Connection,
    sql: &str,
    parameters: impl db::Params,
    row: impl FnMut(&db::Row<'_, '_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, PersistError> {
    Ok(db
        .prepare(sql)?
        .query_map(parameters, row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn grant_row(r: &db::Row<'_, '_>) -> rusqlite::Result<Grant> {
    Ok(Grant {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        label: r.get(2)?,
        role: Role::from_sql(&r.get::<String>(3)?)?,
        kind: r.get(4)?,
        paired: r.get(5)?,
        revoked: r.get(6)?,
    })
}

fn item_row(r: &db::Row<'_, '_>) -> rusqlite::Result<WorkItem> {
    Ok(WorkItem {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        title: r.get(2)?,
        description: r.get(3)?,
        status: r.get(4)?,
        revision: r.get(5)?,
        assignee: r.get(6)?,
        session_id: r.get(7)?,
        external_source: r.get(8)?,
        external_id: r.get(9)?,
        created_at: r.get(10)?,
        updated_at: r.get(11)?,
    })
}

fn trigger_row(r: &db::Row<'_, '_>) -> rusqlite::Result<Trigger> {
    Ok(Trigger {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        source: r.get(2)?,
        event_type: r.get(3)?,
        bot_id: r.get(4)?,
        secret_env: r.get(5)?,
        enabled: r.get(6)?,
    })
}

fn delivery_row(r: &db::Row<'_, '_>) -> rusqlite::Result<Delivery> {
    Ok(Delivery {
        event_id: r.get(0)?,
        item_id: r.get(1)?,
        run_id: r.get(2)?,
        received_at: r.get(3)?,
    })
}

fn version_row(r: &db::Row<'_, '_>) -> rusqlite::Result<ArtifactVersion> {
    let review = match r.get::<Option<String>>(7)? {
        Some(actor_id) => Some(Review {
            actor_id,
            decision: r.get(8)?,
            note: r.get(9)?,
            created_at: r.get(10)?,
        }),
        None => None,
    };
    Ok(ArtifactVersion {
        artifact_id: r.get(0)?,
        version: r.get(1)?,
        name: r.get(2)?,
        sha256: r.get(3)?,
        size: r.get(4)?,
        actor_id: r.get(5)?,
        created_at: r.get(6)?,
        review,
    })
}

fn workspace_exists(db: &Connection, workspace: &str) -> Result<(), PersistError> {
    found(
        db.query_row("SELECT 1 FROM workspaces WHERE id=?1", [workspace], |_| {
            Ok(())
        })
        .optional()?,
        workspace,
    )
}

fn found<T>(result: Option<T>, id: &str) -> Result<T, PersistError> {
    result.ok_or_else(|| PersistError::NotFound(id.into()))
}

fn item_at(db: &Connection, workspace: &str, id: &str) -> Result<WorkItem, PersistError> {
    found(
        db.query_row(
            &format!("SELECT {ITEM} FROM work_items WHERE id=?1 AND workspace_id=?2"),
            params![id, workspace],
            item_row,
        )
        .optional()?,
        id,
    )
}

fn log(
    db: &Connection,
    item: &str,
    kind: &str,
    actor: &str,
    data: Value,
) -> Result<(), PersistError> {
    db.execute(
        "INSERT INTO work_timeline(item_id,kind,actor_id,data,created_at) VALUES(?1,?2,?3,?4,?5)",
        params![item, kind, actor, data, now()],
    )?;
    Ok(())
}

pub(super) fn finish_run(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    db.execute(
        "INSERT INTO work_timeline(item_id,kind,actor_id,data,created_at)
         SELECT item_id,?2,'scheduler',?3,?4 FROM work_runs WHERE run_id=?1",
        params![
            task.id,
            format!("run.{}", task.status),
            serde_json::json!({"run_id":task.id,"attempt":task.attempts}),
            task.updated_at
        ],
    )?;
    Ok(())
}

fn add_item(
    db: &Connection,
    item: NewItem,
    status: &str,
    actor: &str,
) -> Result<WorkItem, PersistError> {
    workspace_exists(db, &item.workspace_id)?;
    let session_id = if let Some(session) = item.session {
        db.execute("INSERT INTO sessions(id,agent_id,status,created_at,updated_at,closed_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![session.id,session.agent_id,session.status,session.created_at,session.updated_at,session.closed_at])?;
        crate::sync::capture_session(db, &session.id)?;
        Some(session.id)
    } else {
        if let Some(id) = &item.session_id {
            found(
                db.query_row("SELECT 1 FROM sessions WHERE id=?1", [id], |_| Ok(()))
                    .optional()?,
                id,
            )?;
        }
        item.session_id
    };
    let (source, external_id) = item.external.unzip();
    let at = now();
    db.execute("INSERT INTO work_items(id,workspace_id,title,description,status,revision,session_id,external_source,external_id,created_at,updated_at)
                VALUES(?1,?2,?3,?4,?5,1,?6,?7,?8,?9,?9)",
        params![item.id,item.workspace_id,item.title,item.description,status,session_id,source,external_id,at])?;
    log(
        db,
        &item.id,
        "work_item.created",
        actor,
        serde_json::json!({"status":status}),
    )?;
    item_at(db, &item.workspace_id, &item.id)
}

fn find_delivery(
    db: &Connection,
    trigger: &str,
    event: &str,
    digest: &str,
) -> Result<Option<Delivery>, PersistError> {
    let entry = db
        .query_row(
            &format!(
                "SELECT {DELIVERY},digest FROM work_deliveries WHERE trigger_id=?1 AND event_id=?2"
            ),
            params![trigger, event],
            |r| Ok((delivery_row(r)?, r.get::<String>(4)?)),
        )
        .optional()?;
    match entry {
        Some((delivery, existing)) if digest == existing => Ok(Some(delivery)),
        Some(_) => Err(PersistError::Conflict(
            "event ID already used with different content",
        )),
        None => Ok(None),
    }
}

const EVENT_SOURCE: &str = "id,workspace_id,secret_env,enabled";

fn event_source_row(r: &db::Row<'_, '_>) -> rusqlite::Result<EventSource> {
    Ok(EventSource {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        secret_env: r.get(2)?,
        enabled: r.get(3)?,
    })
}

fn trigger_at(db: &Connection, id: &str) -> Result<Trigger, PersistError> {
    found(
        db.query_row(
            &format!("SELECT {TRIGGER} FROM work_triggers WHERE id=?1"),
            [id],
            trigger_row,
        )
        .optional()?,
        id,
    )
}

fn enqueue(
    db: &Connection,
    item: &WorkItem,
    key: &str,
    bot: &Bot,
    task: &TaskRecord,
    actor: &str,
) -> Result<String, PersistError> {
    let existing = db
        .query_row(
            "SELECT run_id,bot_id FROM work_runs WHERE item_id=?1 AND request_key=?2",
            params![item.id, key],
            |r| Ok((r.get::<String>(0)?, r.get::<String>(1)?)),
        )
        .optional()?;
    if let Some((id, bot_id)) = existing {
        if bot.id == bot_id {
            return Ok(id);
        }
        return Err(PersistError::Conflict(
            "work run key already used with another Bot",
        ));
    }
    if !matches!(item.status.as_str(), "ready" | "in_progress") {
        return Err(PersistError::Conflict(
            "work item must be ready before dispatch",
        ));
    }
    if super::bots::get(db, &bot.id)?.revision != bot.revision {
        return Err(PersistError::StaleRevision);
    }
    let mut task = task.clone();
    task.session_id = item.session_id.clone();
    if let Some(context) = &mut task.context {
        context["work_item_id"] = serde_json::json!(item.id);
        context["workspace_id"] = serde_json::json!(item.workspace_id);
    }
    turns::insert_task(db, &task)?;
    db.execute(
        "INSERT INTO work_runs(item_id,run_id,request_key,bot_id) VALUES(?1,?2,?3,?4)",
        params![item.id, task.id, key, bot.id],
    )?;
    db.execute(
        "UPDATE work_items SET status='in_progress', revision=revision+1,updated_at=?1 WHERE id=?2",
        params![now(), item.id],
    )?;
    log(
        db,
        &item.id,
        "run.queued",
        actor,
        serde_json::json!({"run_id":task.id,"bot_id":bot.id}),
    )?;
    Ok(task.id)
}

fn artifact_at(
    db: &Connection,
    item: &str,
    artifact: &str,
    version: i64,
) -> Result<ArtifactVersion, PersistError> {
    found(
        db.query_row(
            &format!(
                "SELECT {VERSION} {VERSION_JOIN} WHERE a.item_id=?1 AND a.id=?2 AND v.version=?3"
            ),
            params![item, artifact, version],
            version_row,
        )
        .optional()?,
        artifact,
    )
}

fn transition(from: &str, to: &str) -> bool {
    from == to
        || matches!(
            (from, to),
            ("triage", "ready" | "closed")
                | ("ready", "in_progress" | "closed")
                | ("in_progress", "ready" | "in_review" | "closed")
                | ("in_review", "done" | "in_progress" | "closed")
                | ("done" | "closed", "ready")
        )
}

#[async_trait]
impl WorkStore for SqliteStore {
    async fn workspaces(&self) -> Result<Vec<Workspace>, PersistError> {
        query_rows(
            &*self.read_connection()?,
            "SELECT id,name FROM workspaces ORDER BY id",
            params![],
            |r| {
                Ok(Workspace {
                    id: r.get(0)?,
                    name: r.get(1)?,
                })
            },
        )
    }

    async fn save_workspace(&self, workspace: &Workspace) -> Result<(), PersistError> {
        self.connection()?.execute(
            "INSERT INTO workspaces(id,name) VALUES(?1,?2)
            ON CONFLICT(id) DO UPDATE SET name=excluded.name",
            params![workspace.id, workspace.name],
        )?;
        Ok(())
    }

    async fn grants(&self, workspace: &str) -> Result<Vec<Grant>, PersistError> {
        query_rows(
            &*self.read_connection()?,
            &format!("SELECT {GRANT} FROM work_grants WHERE workspace_id=?1 ORDER BY id"),
            [workspace],
            grant_row,
        )
    }

    async fn invite(&self, grant: &Grant, hash: &str, expires: i64) -> Result<(), PersistError> {
        let db = self.connection()?;
        workspace_exists(&db, &grant.workspace_id)?;
        db.execute("INSERT INTO work_grants(id,workspace_id,label,role,kind,invitation_hash,invitation_expires) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![grant.id,grant.workspace_id,grant.label,grant.role.as_str(),grant.kind,hash,expires])?;
        Ok(())
    }

    async fn pair(
        &self,
        invite: &str,
        token: &str,
        at: i64,
    ) -> Result<Option<Grant>, PersistError> {
        Ok(self.connection()?.query_row(&format!("UPDATE work_grants SET token_hash=?1,invitation_hash=NULL
            WHERE invitation_hash=?2 AND invitation_expires>=?3 AND revoked=0 AND token_hash IS NULL RETURNING {GRANT}"),
            params![token,invite,at],grant_row).optional()?)
    }

    async fn credential(&self, token: &str) -> Result<Option<Grant>, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                &format!("SELECT {GRANT} FROM work_grants WHERE token_hash=?1 AND revoked=0"),
                [token],
                grant_row,
            )
            .optional()?)
    }

    async fn revoke(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        if self.connection()?.execute("UPDATE work_grants SET revoked=1,token_hash=NULL,invitation_hash=NULL WHERE workspace_id=?1 AND id=?2",
            params![workspace,id])? == 0 { return Err(PersistError::NotFound(id.into())); }
        Ok(())
    }

    async fn items(&self, workspace: &str, after: &str) -> Result<Vec<WorkItem>, PersistError> {
        let mut db = self.read_connection()?;
        let transaction = db.transaction()?;
        workspace_exists(&transaction, workspace)?;
        let rows = query_rows(&transaction,&format!("SELECT {ITEM} FROM work_items WHERE workspace_id=?1 AND id>?2 ORDER BY id LIMIT 101"),
            params![workspace,after],item_row)?;
        transaction.commit()?;
        Ok(rows)
    }

    async fn item(&self, workspace: &str, id: &str) -> Result<WorkItem, PersistError> {
        item_at(&*self.read_connection()?, workspace, id)
    }

    async fn create_item(&self, item: NewItem, actor: &str) -> Result<WorkItem, PersistError> {
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let created = add_item(&tx, item, "triage", actor)?;
        tx.commit()?;
        Ok(created)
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
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = item_at(&tx, workspace, id)?;
        if item.revision != revision {
            return Err(PersistError::StaleRevision);
        }
        let stage = status.unwrap_or(&item.status);
        if !transition(&item.status, stage) {
            return Err(PersistError::Conflict("invalid work item transition"));
        }
        if stage == "done" && item.status != "done" {
            let pending = tx.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM work_artifacts a
                   JOIN work_artifact_versions v ON v.artifact_id=a.id
                   LEFT JOIN work_reviews r ON r.artifact_id=v.artifact_id AND r.version=v.version
                   WHERE a.item_id=?1
                     AND v.version=(SELECT MAX(version) FROM work_artifact_versions WHERE artifact_id=a.id)
                     AND r.decision IS DISTINCT FROM 'approved'
                 )",
                [id],
                |row| row.get::< bool>(0),
            )?;
            if pending {
                return Err(PersistError::Conflict(
                    "latest artifact versions require approval",
                ));
            }
        }
        let owner = assignee.unwrap_or(item.assignee.as_deref());
        tx.execute("UPDATE work_items SET status=?1,assignee=?2,revision=revision+1,updated_at=?3 WHERE id=?4",
            params![stage,owner,now(),id])?;
        log(
            &tx,
            id,
            "work_item.changed",
            actor,
            serde_json::json!({"status":stage,"assignee":owner}),
        )?;
        let changed = item_at(&tx, workspace, id)?;
        tx.commit()?;
        Ok(changed)
    }

    async fn timeline(
        &self,
        workspace: &str,
        id: &str,
        after: i64,
    ) -> Result<Vec<Value>, PersistError> {
        let mut db = self.read_connection()?;
        let transaction = db.transaction()?;
        item_at(&transaction, workspace, id)?;
        let rows = query_rows(&transaction,"SELECT seq,kind,actor_id,data,created_at FROM work_timeline WHERE item_id=?1 AND seq>?2 ORDER BY seq LIMIT 100",
            params![id,after],|r| Ok(serde_json::json!({"seq":r.get::<i64>(0)?,"kind":r.get::<String>(1)?,
                "actor_id":r.get::<String>(2)?,"data":r.get::<Value>(3)?,"created_at":r.get::<String>(4)?})))?;
        transaction.commit()?;
        Ok(rows)
    }

    async fn runs_for_item(&self, workspace: &str, id: &str) -> Result<Vec<String>, PersistError> {
        let mut db = self.read_connection()?;
        let transaction = db.transaction()?;
        item_at(&transaction, workspace, id)?;
        let rows = query_rows(
            &transaction,
            "SELECT run_id FROM work_runs WHERE item_id=?1 ORDER BY rowid DESC LIMIT 100",
            [id],
            |r| r.get(0),
        )?;
        transaction.commit()?;
        Ok(rows)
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
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = item_at(&tx, workspace, id)?;
        let run = enqueue(&tx, &item, key, bot, task, actor)?;
        tx.commit()?;
        Ok(run)
    }

    async fn triggers(&self, workspace: &str) -> Result<Vec<Trigger>, PersistError> {
        query_rows(
            &*self.read_connection()?,
            &format!("SELECT {TRIGGER} FROM work_triggers WHERE workspace_id=?1 ORDER BY id"),
            [workspace],
            trigger_row,
        )
    }

    async fn trigger(&self, id: &str) -> Result<Trigger, PersistError> {
        trigger_at(&*self.read_connection()?, id)
    }

    async fn create_trigger(&self, trigger: &Trigger) -> Result<(), PersistError> {
        let db = self.connection()?;
        workspace_exists(&db, &trigger.workspace_id)?;
        db.execute("INSERT INTO work_triggers(id,workspace_id,source,event_type,bot_id,secret_env) VALUES(?1,?2,?3,?4,?5,?6)",
            params![trigger.id,trigger.workspace_id,trigger.source,trigger.event_type,trigger.bot_id,trigger.secret_env])?;
        Ok(())
    }

    async fn event_sources(&self, workspace: &str) -> Result<Vec<EventSource>, PersistError> {
        query_rows(
            &*self.read_connection()?,
            &format!(
                "SELECT {EVENT_SOURCE} FROM work_event_sources WHERE workspace_id=?1 ORDER BY id"
            ),
            [workspace],
            event_source_row,
        )
    }

    async fn event_source(&self, id: &str) -> Result<EventSource, PersistError> {
        found(
            self.read_connection()?
                .query_row(
                    &format!("SELECT {EVENT_SOURCE} FROM work_event_sources WHERE id=?1"),
                    [id],
                    event_source_row,
                )
                .optional()?,
            id,
        )
    }

    async fn create_event_source(&self, source: &EventSource) -> Result<(), PersistError> {
        let db = self.connection()?;
        workspace_exists(&db, &source.workspace_id)?;
        db.execute(
            "INSERT INTO work_event_sources(id,workspace_id,secret_env) VALUES(?1,?2,?3)",
            params![source.id, source.workspace_id, source.secret_env],
        )?;
        Ok(())
    }

    async fn disable_event_source(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        if self.connection()?.execute(
            "UPDATE work_event_sources SET enabled=0 WHERE workspace_id=?1 AND id=?2",
            params![workspace, id],
        )? == 0
        {
            return Err(PersistError::NotFound(id.into()));
        }
        Ok(())
    }

    async fn matching_triggers(
        &self,
        workspace: &str,
        event_type: &str,
    ) -> Result<Vec<Trigger>, PersistError> {
        query_rows(
            &*self.read_connection()?,
            &format!(
                "SELECT {TRIGGER} FROM work_triggers WHERE workspace_id=?1 AND event_type=?2 AND enabled=1 ORDER BY id LIMIT 65"
            ),
            params![workspace, event_type],
            trigger_row,
        )
    }

    async fn disable_trigger(&self, workspace: &str, id: &str) -> Result<(), PersistError> {
        if self.connection()?.execute(
            "UPDATE work_triggers SET enabled=0 WHERE workspace_id=?1 AND id=?2",
            params![workspace, id],
        )? == 0
        {
            return Err(PersistError::NotFound(id.into()));
        }
        Ok(())
    }

    async fn deliveries(
        &self,
        workspace: &str,
        trigger: &str,
        after: &str,
    ) -> Result<Vec<Delivery>, PersistError> {
        let mut db = self.read_connection()?;
        let transaction = db.transaction()?;
        if trigger_at(&transaction, trigger)?.workspace_id != workspace {
            return Err(PersistError::NotFound(trigger.into()));
        }
        let rows = query_rows(&transaction,&format!("SELECT {DELIVERY} FROM work_deliveries WHERE trigger_id=?1 AND event_id>?2 ORDER BY event_id LIMIT 101"),
            params![trigger,after],delivery_row)?;
        transaction.commit()?;
        Ok(rows)
    }

    async fn delivery(
        &self,
        trigger: &str,
        event: &str,
        digest: &str,
    ) -> Result<Option<Delivery>, PersistError> {
        find_delivery(&*self.read_connection()?, trigger, event, digest)
    }

    async fn receive(
        &self,
        trigger: &Trigger,
        event: &str,
        digest: &str,
        item: NewItem,
        dispatch: Option<(&Bot, &TaskRecord)>,
    ) -> Result<Delivery, PersistError> {
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !trigger_at(&tx, &trigger.id)?.enabled {
            return Err(PersistError::NotFound(trigger.id.clone()));
        }
        if let Some(previous) = find_delivery(&tx, &trigger.id, event, digest)? {
            return Ok(previous);
        }
        let (source, external) = item
            .external
            .as_ref()
            .ok_or(PersistError::Conflict("event has no external reference"))?;
        let existing=tx.query_row(&format!("SELECT {ITEM} FROM work_items WHERE workspace_id=?1 AND external_source=?2 AND external_id=?3"),
            params![item.workspace_id,source,external],item_row).optional()?;
        let actor = format!("trigger:{}", trigger.id);
        let item = match existing {
            Some(item) => item,
            None => add_item(
                &tx,
                item,
                if dispatch.is_some() {
                    "ready"
                } else {
                    "triage"
                },
                &actor,
            )?,
        };
        let run_id = if let Some((bot, task)) =
            dispatch.filter(|_| matches!(item.status.as_str(), "ready" | "in_progress"))
        {
            Some(enqueue(&tx, &item, &task.id, bot, task, &actor)?)
        } else {
            None
        };
        let received_at = now();
        tx.execute("INSERT INTO work_deliveries(trigger_id,event_id,digest,item_id,run_id,received_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![trigger.id,event,digest,item.id,run_id,received_at])?;
        log(
            &tx,
            &item.id,
            "event.received",
            &actor,
            serde_json::json!({"event_id":event,"event_type":trigger.event_type,"run_id":run_id}),
        )?;
        tx.commit()?;
        Ok(Delivery {
            event_id: event.into(),
            item_id: item.id,
            run_id,
            received_at,
        })
    }

    async fn artifact_versions(
        &self,
        workspace: &str,
        item: &str,
    ) -> Result<Vec<ArtifactVersion>, PersistError> {
        let mut db = self.read_connection()?;
        let transaction = db.transaction()?;
        item_at(&transaction, workspace, item)?;
        let rows = query_rows(
            &transaction,
            &format!(
                "SELECT {VERSION} {VERSION_JOIN} WHERE a.item_id=?1 ORDER BY a.id,v.version DESC"
            ),
            [item],
            version_row,
        )?;
        transaction.commit()?;
        Ok(rows)
    }

    async fn upload_artifact(
        &self,
        workspace: &str,
        item: &str,
        upload: Upload,
        actor: &str,
    ) -> Result<ArtifactVersion, PersistError> {
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        item_at(&tx, workspace, item)?;
        if let Some(name) = upload.name {
            tx.execute(
                "INSERT INTO work_artifacts(id,item_id,name) VALUES(?1,?2,?3)",
                params![upload.artifact_id, item, name],
            )?;
        } else {
            found(
                tx.query_row(
                    "SELECT 1 FROM work_artifacts WHERE id=?1 AND item_id=?2",
                    params![upload.artifact_id, item],
                    |_| Ok(()),
                )
                .optional()?,
                &upload.artifact_id,
            )?;
        }
        let latest: i64 = tx.query_row(
            "SELECT COALESCE(MAX(version),0) FROM work_artifact_versions WHERE artifact_id=?1",
            [&upload.artifact_id],
            |r| r.get(0),
        )?;
        if latest != upload.expected_version {
            return Err(PersistError::StaleRevision);
        }
        let version = latest + 1;
        tx.execute("INSERT INTO work_artifact_versions(artifact_id,version,sha256,bytes,actor_id,created_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![upload.artifact_id,version,upload.sha256,upload.bytes,actor,now()])?;
        log(
            &tx,
            item,
            "artifact.version_created",
            actor,
            serde_json::json!({"artifact_id":upload.artifact_id,"version":version,"sha256":upload.sha256}),
        )?;
        let entry = artifact_at(&tx, item, &upload.artifact_id, version)?;
        tx.commit()?;
        Ok(entry)
    }

    async fn download_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
    ) -> Result<(ArtifactVersion, Vec<u8>), PersistError> {
        let db = self.connection()?;
        item_at(&db, workspace, item)?;
        let entry = artifact_at(&db, item, artifact, version)?;
        let bytes = db.query_row(
            "SELECT bytes FROM work_artifact_versions WHERE artifact_id=?1 AND version=?2",
            params![artifact, version],
            |r| r.get(0),
        )?;
        Ok((entry, bytes))
    }

    async fn review_artifact(
        &self,
        workspace: &str,
        item: &str,
        artifact: &str,
        version: i64,
        review: ArtifactDecision<'_>,
    ) -> Result<ArtifactVersion, PersistError> {
        let ArtifactDecision {
            actor,
            decision,
            note,
        } = review;
        let mut db = self.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        item_at(&tx, workspace, item)?;
        let current = artifact_at(&tx, item, artifact, version)?;
        if let Some(review) = &current.review {
            if review.actor_id == actor && review.decision == decision && review.note == note {
                return Ok(current);
            }
            return Err(PersistError::Conflict(
                "artifact version has already been reviewed",
            ));
        }
        tx.execute("INSERT INTO work_reviews(artifact_id,version,actor_id,decision,note,created_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![artifact,version,actor,decision,note,now()])?;
        log(
            &tx,
            item,
            "artifact.reviewed",
            actor,
            serde_json::json!({"artifact_id":artifact,"version":version,
            "sha256":current.sha256,"decision":decision,"note":note}),
        )?;
        let entry = artifact_at(&tx, item, artifact, version)?;
        tx.commit()?;
        Ok(entry)
    }
}
