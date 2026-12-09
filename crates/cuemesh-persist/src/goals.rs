//! Goals (ADR 0007): a durable budget and stop condition over a run tree.
//! Enforced at claim time, inside the claim transaction.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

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

/// The root of the tree `run` belongs to: walk `run_lineage` upward.
pub(super) fn root_of(db: &Connection, run: &str) -> Result<String, PersistError> {
    let mut current = run.to_owned();
    let mut seen = HashSet::from([current.clone()]);
    for _ in 0..crate::lineage::MAX_TREE {
        match crate::lineage::parent(db, &current)? {
            Some(link) if seen.insert(link.parent_run_id.clone()) => current = link.parent_run_id,
            _ => break,
        }
    }
    Ok(current)
}

/// Every run in the tree rooted at `root`, through all edges (a goal bounds the
/// whole tree, including `abandon` subtrees: abandon is about cancellation, not
/// about who pays).
pub(super) fn tree(db: &Connection, root: &str) -> Result<Vec<String>, PersistError> {
    let mut seen = HashSet::from([root.to_owned()]);
    let mut ordered = vec![root.to_owned()];
    let mut stack = vec![root.to_owned()];
    while let Some(parent) = stack.pop() {
        for child in crate::lineage::children(db, &parent)? {
            if ordered.len() >= crate::lineage::MAX_TREE || !seen.insert(child.run_id.clone()) {
                continue;
            }
            ordered.push(child.run_id.clone());
            stack.push(child.run_id);
        }
    }
    Ok(ordered)
}

pub(super) fn goal(db: &Connection, root: &str) -> Result<Option<Goal>, PersistError> {
    Ok(db
        .query_row(
            &format!("SELECT {COLUMNS} FROM run_goals WHERE root_run_id=?1"),
            params![root],
            goal_row,
        )
        .optional()?)
}

pub(super) fn usage(db: &Connection, runs: &[String]) -> Result<GoalUsage, PersistError> {
    let mut total = GoalUsage::default();
    let mut sessions = HashSet::new();
    for run in runs {
        let row: Option<(i64, Option<String>)> = db
            .query_row(
                "SELECT attempts, session_id FROM tasks WHERE id=?1",
                params![run],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((attempts, session)) = row else {
            continue;
        };
        if attempts > 0 {
            total.runs += 1;
        }
        if let Some(session) = session {
            sessions.insert(session);
        }
    }
    for session in sessions {
        let (tokens, cost): (i64, i64) = db.query_row(
            "SELECT COALESCE(SUM(input_tokens + output_tokens),0), COALESCE(SUM(cost_micros),0)
             FROM usage_records WHERE session_id=?1",
            params![session],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        total.total_tokens += tokens;
        total.cost_micros += cost;
    }
    Ok(total)
}

/// The first limit that admitting one more run would cross, if any.
pub(super) fn exceeded(goal: &Goal, used: &GoalUsage, now: &str) -> Option<&'static str> {
    if goal.status != GOAL_ACTIVE {
        return Some("goal_closed");
    }
    let limits = &goal.limits;
    if limits.max_runs.is_some_and(|max| used.runs >= max) {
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

pub(super) fn set(
    db: &Connection,
    root: &str,
    objective: &str,
    limits: &GoalLimits,
    at: &str,
) -> Result<Goal, PersistError> {
    validate(limits)?;
    if objective.chars().count() > 2000 {
        return Err(PersistError::InvalidInput(
            "goal objective is at most 2000 characters",
        ));
    }
    let tx = db.begin(true)?;
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
        params![root],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(PersistError::NotFound(root.into()));
    }
    if crate::lineage::parent(&tx, root)?.is_some() {
        return Err(PersistError::InvalidInput(
            "a goal belongs to the root of a run tree, not to a child run",
        ));
    }
    if let Some(existing) = goal(&tx, root)? {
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
    let created = goal(&tx, root)?.ok_or_else(|| PersistError::NotFound(root.into()))?;
    tx.commit()?;
    Ok(created)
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
    run: &str,
    at: &str,
) -> Result<Option<String>, PersistError> {
    let root = root_of(db, run)?;
    let Some(goal) = goal(db, &root)? else {
        return Ok(None);
    };
    let runs = tree(db, &root)?;
    let used = usage(db, &runs)?;
    let Some(reason) = exceeded(&goal, &used, at) else {
        return Ok(None);
    };
    exhaust(db, &root, reason, at)?;
    Ok(Some(reason.to_owned()))
}
