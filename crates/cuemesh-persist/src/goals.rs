//! Goals (ADR 0007): a durable budget and stop condition over a run tree.
//! Enforced at claim time, inside the claim transaction.
use super::*;
use serde::{Deserialize, Serialize};

pub const GOAL_ACTIVE: &str = "active";
pub const GOAL_EXHAUSTED: &str = "exhausted";
/// Prefix of `last_error` on a run refused because its tree hit a limit.
pub const GOAL_LIMIT_ERROR: &str = "goal_limit";

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GoalLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_runs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Goal {
    pub root_run_id: String,
    pub objective: String,
    #[serde(flatten)]
    pub limits: GoalLimits,
    pub status: String,
    pub stop_reason: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// What a new run is bound to when it is admitted. Stored in the admission
/// transaction so no worker can claim the run before it is bounded.
#[derive(Clone, Debug, Default)]
pub struct Admission {
    /// `(objective, limits)` for a root run.
    pub goal: Option<(String, GoalLimits)>,
    /// `(parent_run_id, on_parent_cancel)` for a child run (ADR 0006).
    pub parent: Option<(String, String)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GoalUsage {
    /// Runs in the tree that have been admitted to execution (attempts > 0).
    pub runs: i64,
    pub total_tokens: i64,
    pub cost_micros: i64,
}

const COLUMNS: &str = "root_run_id,objective,max_runs,max_total_tokens,max_cost_micros,deadline,status,stop_reason,created_at,updated_at";

fn goal_row(r: &db::Row<'_, '_>) -> rusqlite::Result<Goal> {
    Ok(Goal {
        root_run_id: r.get(0)?,
        objective: r.get(1)?,
        limits: GoalLimits {
            max_runs: r.get(2)?,
            max_total_tokens: r.get(3)?,
            max_cost_micros: r.get(4)?,
            deadline: r.get(5)?,
        },
        status: r.get(6)?,
        stop_reason: r.get(7)?,
        created_at: r.get(8)?,
        updated_at: r.get(9)?,
    })
}

fn validate(limits: &GoalLimits) -> Result<(), PersistError> {
    for value in [
        limits.max_runs,
        limits.max_total_tokens,
        limits.max_cost_micros,
    ]
    .into_iter()
    .flatten()
    {
        if value < 1 {
            return Err(PersistError::InvalidInput("goal limits must be positive"));
        }
    }
    if let Some(deadline) = &limits.deadline {
        chrono::DateTime::parse_from_rfc3339(deadline)
            .map_err(|_| PersistError::InvalidInput("goal deadline must be RFC 3339"))?;
    }
    Ok(())
}

/// The root of the tree `run` belongs to. One query with no depth cap: stopping
/// early would return an intermediate ancestor and skip the real root's goal.
/// Each run has at most one parent, so the ancestors form a chain; a chain with
/// no parentless member is a cycle, which is an error rather than a root.
pub(super) fn root_of(db: &Connection, run: &str) -> Result<String, PersistError> {
    let root: Option<String> = db
        .query_row(
            "WITH RECURSIVE up(id) AS (SELECT CAST(?1 AS TEXT)
                 UNION SELECT l.parent_run_id FROM run_lineage l JOIN up ON l.run_id = up.id)
             SELECT id FROM up WHERE NOT EXISTS (SELECT 1 FROM run_lineage l WHERE l.run_id = up.id)",
            params![run],
            |r| r.get(0),
        )
        .optional()?;
    root.ok_or(PersistError::Conflict("run lineage has a cycle"))
}

/// Every run in the tree rooted at `?1`, through all edges (a goal bounds the
/// whole tree, including `abandon` subtrees: abandon is about cancellation, not
/// about who pays). Never truncated: a budget computed from part of a tree would
/// let the omitted runs through. `UNION` terminates on a malformed cycle.
const TREE: &str = "WITH RECURSIVE tree(id) AS (SELECT CAST(?1 AS TEXT)
    UNION SELECT l.run_id FROM run_lineage l JOIN tree ON l.parent_run_id = tree.id)";

pub(super) fn goal(db: &Connection, root: &str) -> Result<Option<Goal>, PersistError> {
    Ok(db
        .query_row(
            &format!("SELECT {COLUMNS} FROM run_goals WHERE root_run_id=?1"),
            params![root],
            goal_row,
        )
        .optional()?)
}

pub(super) fn usage(db: &Connection, root: &str) -> Result<GoalUsage, PersistError> {
    // Admission history, not the retry counter: a deferred team run gives its
    // attempt back, but it was admitted and has been paid for. Every claim
    // advances `lease_generation` and nothing rewinds it.
    let runs: i64 = db.query_row(
        &format!(
            "{TREE} SELECT COUNT(*) FROM tasks WHERE id IN (SELECT id FROM tree)
             AND (attempts > 0 OR lease_generation > 0)"
        ),
        params![root],
        |r| r.get(0),
    )?;
    // Usage is attributed to the run that produced it (`run_usage`), not to its
    // session: two roots can share a session and must not pay for each other.
    // PostgreSQL's SUM(bigint) is NUMERIC; cast so both backends read an integer.
    let (total_tokens, cost_micros): (i64, i64) = db.query_row(
        &format!(
            "{TREE} SELECT CAST(COALESCE(SUM(u.input_tokens + u.output_tokens), 0) AS BIGINT),
                    CAST(COALESCE(SUM(u.cost_micros), 0) AS BIGINT)
             FROM usage_records u JOIN run_usage r ON r.usage_id = u.id
             WHERE r.run_id IN (SELECT id FROM tree)"
        ),
        params![root],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(GoalUsage {
        runs,
        total_tokens,
        cost_micros,
    })
}

/// The first limit that claiming this run would cross, if any. `admitted` runs
/// (a retry, or a team run resuming after deferral) are already in `used.runs`,
/// so `max_runs` only refuses a run that would be a new admission.
pub(super) fn exceeded(
    goal: &Goal,
    used: &GoalUsage,
    now: &str,
    admitted: bool,
) -> Option<&'static str> {
    if goal.status != GOAL_ACTIVE {
        return Some("goal_closed");
    }
    let limits = &goal.limits;
    if !admitted && limits.max_runs.is_some_and(|max| used.runs >= max) {
        return Some("max_runs");
    }
    if limits
        .max_total_tokens
        .is_some_and(|max| used.total_tokens >= max)
    {
        return Some("max_total_tokens");
    }
    if limits
        .max_cost_micros
        .is_some_and(|max| used.cost_micros >= max)
    {
        return Some("max_cost_micros");
    }
    if let Some(deadline) = &limits.deadline {
        let past = match (
            chrono::DateTime::parse_from_rfc3339(deadline),
            chrono::DateTime::parse_from_rfc3339(now),
        ) {
            (Ok(deadline), Ok(now)) => now >= deadline,
            // An unreadable clock must not silently disable the deadline.
            _ => true,
        };
        if past {
            return Some("deadline");
        }
    }
    None
}

/// Everything about a goal that can be checked before touching the database.
pub(super) fn check(objective: &str, limits: &GoalLimits) -> Result<(), PersistError> {
    validate(limits)?;
    if objective.chars().count() > 2000 {
        return Err(PersistError::InvalidInput(
            "goal objective is at most 2000 characters",
        ));
    }
    Ok(())
}

pub(super) fn set(
    db: &Connection,
    root: &str,
    objective: &str,
    limits: &GoalLimits,
    at: &str,
) -> Result<Goal, PersistError> {
    check(objective, limits)?;
    let tx = db.begin(true)?;
    let goal = insert(&tx, root, objective, limits, at)?;
    tx.commit()?;
    Ok(goal)
}

/// Attach a goal inside the caller's transaction (`check` first).
pub(super) fn insert(
    tx: &Connection,
    root: &str,
    objective: &str,
    limits: &GoalLimits,
    at: &str,
) -> Result<Goal, PersistError> {
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
        params![root],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(PersistError::NotFound(root.into()));
    }
    if crate::lineage::parent(tx, root)?.is_some() {
        return Err(PersistError::InvalidInput(
            "a goal belongs to the root of a run tree, not to a child run",
        ));
    }
    if let Some(existing) = goal(tx, root)? {
        if existing.objective == objective && existing.limits == *limits {
            return Ok(existing);
        }
        return Err(PersistError::Conflict("run already has a different goal"));
    }
    tx.execute(
        &format!("INSERT INTO run_goals({COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,?8,?8)"),
        params![
            root,
            objective,
            limits.max_runs,
            limits.max_total_tokens,
            limits.max_cost_micros,
            limits.deadline,
            GOAL_ACTIVE,
            at
        ],
    )?;
    goal(tx, root)?.ok_or_else(|| PersistError::NotFound(root.into()))
}

pub(super) fn exhaust(
    db: &Connection,
    root: &str,
    reason: &str,
    at: &str,
) -> Result<(), PersistError> {
    db.execute(
        "UPDATE run_goals SET status=?1, stop_reason=?2, updated_at=?3 WHERE root_run_id=?4 AND status=?5",
        params![GOAL_EXHAUSTED, reason, at, root, GOAL_ACTIVE],
    )?;
    Ok(())
}

/// Called in the claim transaction before `run` is dispatched. Returns the limit
/// that stops it, after winding the tree down; `None` lets the claim proceed.
pub(super) fn enforce(
    db: &Connection,
    run: &TaskRecord,
    at: &str,
) -> Result<Option<String>, PersistError> {
    let root = root_of(db, &run.id)?;
    let Some(goal) = goal(db, &root)? else {
        return Ok(None);
    };
    let used = usage(db, &root)?;
    let admitted = run.attempts > 0 || run.lease_generation > 0;
    let Some(reason) = exceeded(&goal, &used, at, admitted) else {
        return Ok(None);
    };
    exhaust(db, &root, reason, at)?;
    Ok(Some(reason.to_owned()))
}
