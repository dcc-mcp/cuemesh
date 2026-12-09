//! Run lineage (ADR 0006): which run started which, and what a child does when
//! its parent is explicitly cancelled. Execution state; never synchronized.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const REQUEST_CANCEL: &str = "request_cancel";
pub const ABANDON: &str = "abandon";
/// Upper bound on one walk of a tree, so a malformed graph cannot stall a write.
pub const MAX_TREE: usize = 1000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunLink {
    pub run_id: String,
    pub parent_run_id: String,
    pub on_parent_cancel: String,
    pub created_at: String,
}

const COLUMNS: &str = "run_id,parent_run_id,on_parent_cancel,created_at";

fn link_row(r: &db::Row<'_, '_>) -> rusqlite::Result<RunLink> {
    Ok(RunLink {
        run_id: r.get(0)?,
        parent_run_id: r.get(1)?,
        on_parent_cancel: r.get(2)?,
        created_at: r.get(3)?,
    })
}

fn task_exists(db: &Connection, id: &str) -> Result<bool, PersistError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
        params![id],
        |r| r.get::<bool>(0),
    )?)
}

pub(super) fn parent(db: &Connection, run: &str) -> Result<Option<RunLink>, PersistError> {
    Ok(db
        .query_row(
            &format!("SELECT {COLUMNS} FROM run_lineage WHERE run_id=?1"),
            params![run],
            link_row,
        )
        .optional()?)
}

pub(super) fn children(db: &Connection, run: &str) -> Result<Vec<RunLink>, PersistError> {
    Ok(db
        .prepare(&format!(
            "SELECT {COLUMNS} FROM run_lineage WHERE parent_run_id=?1 ORDER BY created_at, run_id LIMIT 1000"
        ))?
        .query_map(params![run], link_row)?
        .collect::<Result<Vec<_>, _>>()?)
}

/// Record that `run` was started on behalf of `parent`. Repeating the same link
/// is a no-op so an idempotent retry of the child admission stays idempotent.
pub(super) fn link(
    db: &Connection,
    run: &str,
    parent_run: &str,
    policy: &str,
    at: &str,
) -> Result<RunLink, PersistError> {
    let tx = db.begin(true)?;
    let link = link_in(&tx, run, parent_run, policy, at)?;
    tx.commit()?;
    Ok(link)
}

/// `link` inside the caller's transaction, so a child can be admitted and
/// linked atomically: an unlinked child would look like an unbounded root.
pub(super) fn link_in(
    tx: &Connection,
    run: &str,
    parent_run: &str,
    policy: &str,
    at: &str,
) -> Result<RunLink, PersistError> {
    if !matches!(policy, REQUEST_CANCEL | ABANDON) {
        return Err(PersistError::InvalidInput(
            "on_parent_cancel must be request_cancel or abandon",
        ));
    }
    if run == parent_run {
        return Err(PersistError::InvalidInput("a run cannot be its own parent"));
    }
    if !task_exists(tx, run)? {
        return Err(PersistError::NotFound(run.into()));
    }
    if !task_exists(tx, parent_run)? {
        return Err(PersistError::NotFound(parent_run.into()));
    }
    if let Some(existing) = parent(tx, run)? {
        if existing.parent_run_id == parent_run && existing.on_parent_cancel == policy {
            return Ok(existing);
        }
        return Err(PersistError::Conflict("run already has a different parent"));
    }
    // The new parent's ancestors must not include the child, at any depth.
    let cycle = tx.query_row(
        "WITH RECURSIVE up(id) AS (SELECT CAST(?1 AS TEXT)
             UNION SELECT l.parent_run_id FROM run_lineage l JOIN up ON l.run_id = up.id)
         SELECT EXISTS(SELECT 1 FROM up WHERE id = ?2)",
        params![parent_run, run],
        |r| r.get::<bool>(0),
    )?;
    if cycle {
        return Err(PersistError::Conflict("lineage would form a cycle"));
    }
    tx.execute(
        &format!("INSERT INTO run_lineage({COLUMNS}) VALUES(?1,?2,?3,?4)"),
        params![run, parent_run, policy, at],
    )?;
    Ok(RunLink {
        run_id: run.into(),
        parent_run_id: parent_run.into(),
        on_parent_cancel: policy.into(),
        created_at: at.into(),
    })
}

/// Descendants reached only through `request_cancel` edges, parents before
/// children. An `abandon` edge stops the walk: that subtree outlives the cancel.
pub(super) fn cancellable_descendants(
    db: &Connection,
    root: &str,
) -> Result<Vec<String>, PersistError> {
    let mut seen = HashSet::from([root.to_owned()]);
    let mut ordered = Vec::new();
    let mut stack = vec![root.to_owned()];
    while let Some(parent_run) = stack.pop() {
        for child in children(db, &parent_run)? {
            if child.on_parent_cancel != REQUEST_CANCEL || !seen.insert(child.run_id.clone()) {
                continue;
            }
            if ordered.len() >= MAX_TREE {
                return Ok(ordered);
            }
            ordered.push(child.run_id.clone());
            stack.push(child.run_id);
        }
    }
    Ok(ordered)
}
