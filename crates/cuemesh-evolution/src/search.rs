//! Failure-driven search over explicit vocabulary edits. The evaluator is the
//! only owner of the labels. A query and its selected secondary term completely
//! determine the retrieval operation, so unchanged evidence can be reused.
use crate::{Edit, Playbook};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Rank {
    Miss,
    Top5,
    First,
}

pub trait Evaluator {
    type Error;
    /// Score one query against an independent target, never a candidate's claim.
    fn evaluate(
        &self,
        id: usize,
        alternative: Option<&str>,
    ) -> impl Future<Output = Result<Rank, Self::Error>> + Send;
}

#[derive(Clone, Copy, Debug)]
pub struct Sample<'a> {
    query: &'a str,
    holdout: bool,
}

impl<'a> Sample<'a> {
    pub fn training(query: &'a str) -> Self {
        Self {
            query,
            holdout: false,
        }
    }

    pub fn holdout(query: &'a str) -> Self {
        Self {
            query,
            holdout: true,
        }
    }

    pub fn query(&self) -> &'a str {
        self.query
    }

    pub fn is_holdout(&self) -> bool {
        self.holdout
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Budget {
    pub rounds: usize,
    pub width: usize,
    pub max_evaluations: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            rounds: 4,
            width: 3,
            max_evaluations: 256,
        }
    }
}

#[derive(Debug, Error)]
pub enum SearchError<E> {
    #[error("expected 2–96 distinct queries with training and holdout examples")]
    Samples,
    #[error("expected 1–32 distinct, valid edits")]
    Edits,
    #[error("expected 1–32 rounds, width 1–4 and 1–384 evaluations")]
    Limits,
    #[error("evaluation budget exhausted before a complete comparison")]
    Exhausted,
    #[error("evaluation failed")]
    Evaluation(E),
}

#[derive(Default, Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Ord, PartialOrd)]
pub struct Score {
    pub top5: usize,
    pub top1: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Comparison {
    pub total: usize,
    pub before: Score,
    pub after: Score,
    pub regressions: usize,
}

impl Comparison {
    fn improves(&self) -> bool {
        self.regressions == 0 && self.after > self.before
    }

    /// Reject logically impossible count combinations supplied by a client:
    /// `top1 <= top5 <= total` for both scores and `regressions <= total`.
    pub fn validate(&self) -> bool {
        self.before.top1 <= self.before.top5
            && self.before.top5 <= self.total
            && self.after.top1 <= self.after.top5
            && self.after.top5 <= self.total
            && self.regressions <= self.total
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Round {
    pub edit_id: String,
    pub training: Comparison,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Decision {
    NoImprovement,
    HoldoutRejected,
    Improved,
}

#[derive(Debug, Serialize)]
pub struct Proposal {
    pub edit: Edit,
    pub status: Status,
}

/// Best training disposition across the parents on which an edit was tried.
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Ord, PartialOrd)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    NoGain,
    Regression,
    Outranked,
    Selected,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub decision: Decision,
    pub candidate: Playbook,
    pub training: Comparison,
    pub holdout: Option<Comparison>,
    pub rounds: Vec<Round>,
    pub evaluations: usize,
    pub evidence: Vec<Outcome>,
    pub proposals: Vec<Proposal>,
}

/// Indexed by the input position, training first. Never includes queries,
/// expected records or document text.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Outcome {
    pub before: Rank,
    pub after: Rank,
}

fn outcomes<'a>(before: &'a Results, after: &'a Results) -> impl Iterator<Item = Outcome> + 'a {
    before.iter().map(move |(id, &rank)| Outcome {
        before: rank,
        after: after[id],
    })
}

type Results = BTreeMap<usize, Rank>;

fn compare(before: &Results, after: &Results) -> Comparison {
    let score = |rows: &Results| Score {
        top5: rows.values().filter(|&&r| r != Rank::Miss).count(),
        top1: rows.values().filter(|&&r| r == Rank::First).count(),
    };
    Comparison {
        total: before.len(),
        before: score(before),
        after: score(after),
        regressions: before.iter().filter(|(id, r)| after[id] < **r).count(),
    }
}

struct Replay<'a, E> {
    samples: &'a [Sample<'a>],
    evaluator: &'a E,
    limit: usize,
    cache: BTreeMap<(usize, Option<String>), Rank>,
}

impl<E: Evaluator> Replay<'_, E> {
    async fn rank(&mut self, id: usize, book: &Playbook) -> Result<Rank, SearchError<E::Error>> {
        let term = book.alternative(self.samples[id].query);
        let key = (id, term.map(str::to_owned));
        if let Some(&rank) = self.cache.get(&key) {
            return Ok(rank);
        }
        if self.cache.len() >= self.limit {
            return Err(SearchError::Exhausted);
        }
        let rank = self
            .evaluator
            .evaluate(id, term)
            .await
            .map_err(SearchError::Evaluation)?;
        self.cache.insert(key, rank);
        Ok(rank)
    }

    async fn measure(
        &mut self,
        book: &Playbook,
        holdout: bool,
    ) -> Result<Results, SearchError<E::Error>> {
        let mut ranks = Results::new();
        for (i, row) in self.samples.iter().enumerate() {
            if row.holdout == holdout {
                ranks.insert(i, self.rank(i, book).await?);
            }
        }
        Ok(ranks)
    }

    // Probe only affected failures first. A candidate needs a gain there
    // before spending budget on passing controls. A single regression vetoes it.
    async fn improves(
        &mut self,
        parent: &Playbook,
        child: &Playbook,
        current: &Results,
    ) -> Result<Trial, SearchError<E::Error>> {
        let mut scores = current.clone();
        let mut gain = false;
        for controls in [false, true] {
            for (&id, &rank) in current {
                let query = self.samples[id].query;
                if (rank == Rank::First) != controls
                    || parent.alternative(query) == child.alternative(query)
                {
                    continue;
                }
                let next = self.rank(id, child).await?;
                if next < rank {
                    return Ok(Trial::Regressed);
                }
                gain |= next > rank;
                scores.insert(id, next);
            }
            if !gain {
                return Ok(Trial::Unchanged);
            }
        }
        Ok(Trial::Better(scores))
    }
}

enum Trial {
    Regressed,
    Unchanged,
    Better(Results),
}

#[derive(Clone)]
struct Candidate {
    book: Playbook,
    ranks: Results,
    rounds: Vec<Round>,
    choices: Vec<usize>,
}

impl Candidate {
    fn score(&self) -> Score {
        self.rounds
            .last()
            .map_or_default(|round| round.training.after)
    }

    fn path(&self) -> impl Iterator<Item = &str> {
        self.rounds.iter().map(|r| r.edit_id.as_str())
    }
}

/// Keep the aggregate leader and specialists that cover tasks on which all
/// retained candidates are weaker. The tie-break is independent of input order.
fn frontier(mut children: Vec<Candidate>, width: usize) -> Vec<Candidate> {
    children.sort_by(|a, b| {
        b.score()
            .cmp(&a.score())
            .then_with(|| a.path().cmp(b.path()))
    });
    let mut covered = Results::new();
    let mut selected = Vec::new();
    for child in children {
        if child
            .ranks
            .iter()
            .any(|(id, rank)| *rank > covered.get(id).copied().unwrap_or(Rank::Miss))
        {
            for (&id, &rank) in &child.ranks {
                let best = covered.entry(id).or_insert(Rank::Miss);
                *best = rank.max(*best);
            }
            selected.push(child);
            if selected.len() == width {
                break;
            }
        }
    }
    selected
}

/// Incrementally select non-regressing edits. For small suites evaluate every
/// viable proposal on the whole training split, then open the holdout once.
pub async fn refine<E: Evaluator>(
    base: &Playbook,
    samples: &[Sample<'_>],
    edits: &[Edit],
    budget: Budget,
    evaluator: &E,
) -> Result<Report, SearchError<E::Error>> {
    if !(1..=32).contains(&budget.rounds)
        || !(1..=4).contains(&budget.width)
        || !(1..=384).contains(&budget.max_evaluations)
    {
        return Err(SearchError::Limits);
    }
    let mut queries = BTreeSet::new();
    if !(2..=96).contains(&samples.len())
        || !samples.iter().any(|s| s.holdout)
        || !samples.iter().any(|s| !s.holdout)
        || samples.iter().any(|s| {
            s.query.trim().is_empty()
                || s.query.len() > 256
                || !queries.insert(s.query.trim().to_lowercase())
        })
    {
        return Err(SearchError::Samples);
    }
    if !(1..=32).contains(&edits.len())
        || edits
            .iter()
            .any(|edit| base.apply(std::slice::from_ref(edit)).is_err())
    {
        return Err(SearchError::Edits);
    }
    // Alternatives for a single entry can compete but cannot coexist on a path.
    let mut proposals: Vec<_> = edits
        .iter()
        .cloned()
        .map(|edit| Proposal {
            edit,
            status: Status::NoGain,
        })
        .collect();
    proposals.sort_by(|a, b| {
        a.edit
            .id()
            .cmp(b.edit.id())
            .then_with(|| a.edit.cmp(&b.edit))
    });
    if proposals.windows(2).any(|p| p[0].edit == p[1].edit) {
        return Err(SearchError::Edits);
    }
    let mut replay = Replay {
        samples,
        evaluator,
        limit: budget.max_evaluations,
        cache: BTreeMap::new(),
    };
    let baseline = replay.measure(base, false).await?;
    let mut champion = Candidate {
        book: base.clone(),
        ranks: baseline.clone(),
        rounds: Vec::new(),
        choices: Vec::new(),
    };
    let mut parents = vec![champion.clone()];
    for _ in 0..budget.rounds {
        let mut children = Vec::new();
        for parent in &parents {
            for (index, proposal) in proposals.iter_mut().enumerate() {
                let edit = &proposal.edit;
                let id = edit.id();
                if parent.path().any(|used| used == id) {
                    continue;
                }
                // Two alternative edits may compete for the same trigger.
                let Ok(book) = parent.book.apply(std::slice::from_ref(edit)) else {
                    continue;
                };
                let ranks = match replay.improves(&parent.book, &book, &parent.ranks).await? {
                    Trial::Regressed => {
                        proposal.status = proposal.status.max(Status::Regression);
                        continue;
                    }
                    Trial::Unchanged => continue,
                    Trial::Better(ranks) => ranks,
                };
                proposal.status = Status::Outranked;
                let mut rounds = parent.rounds.clone();
                rounds.push(Round {
                    edit_id: id.into(),
                    training: compare(&parent.ranks, &ranks),
                });
                let mut choices = parent.choices.clone();
                choices.push(index);
                children.push(Candidate {
                    book,
                    ranks,
                    rounds,
                    choices,
                });
            }
        }
        parents = frontier(children, budget.width);
        let Some(leader) = parents.first() else { break };
        if leader.score() > champion.score() {
            champion = leader.clone();
        }
    }
    let Candidate {
        book: candidate,
        ranks: current,
        rounds,
        choices,
    } = champion;
    for index in choices {
        proposals[index].status = Status::Selected;
    }
    let training = compare(&baseline, &current);
    let mut evidence: Vec<_> = outcomes(&baseline, &current).collect();
    let (decision, holdout) = if training.improves() {
        let before = replay.measure(base, true).await?;
        let after = replay.measure(&candidate, true).await?;
        let check = compare(&before, &after);
        evidence.extend(outcomes(&before, &after));
        let decision = if check.improves() {
            Decision::Improved
        } else {
            Decision::HoldoutRejected
        };
        (decision, Some(check))
    } else {
        (Decision::NoImprovement, None)
    };
    Ok(Report {
        decision,
        candidate,
        training,
        holdout,
        rounds,
        evaluations: replay.cache.len(),
        evidence,
        proposals,
    })
}
