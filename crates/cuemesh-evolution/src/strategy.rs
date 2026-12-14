//! Reviewed, bounded execution & routing playbooks for Super Agent orchestration.
//!
//! Strictly separates Execution Experience from User Memory and Security Policy:
//! a `StrategyRule` can only recommend allowlisted agent IDs, execution modes,
//! catalog skill IDs, bounded iteration caps, and non-executable verification hints.
//! It can NEVER widen tool permissions, bypass approvals, or inject raw shell/code.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use thiserror::Error;

use crate::{Budget, Comparison, Decision, Outcome, Rank, Round, Sample, Score, SearchError};

const MAX_STRATEGY_RULES: usize = 32;
const MAX_SKILLS_PER_RULE: usize = 4;
const MAX_ITERATIONS_CAP: u8 = 5;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExecutionMode {
    #[default]
    Auto,
    Fast,
    Fanout,
    Hyra,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StrategyRule {
    pub id: String,
    pub trigger: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_mode: Option<ExecutionMode>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skill_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_iterations: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_hint: Option<String>,
}

#[derive(Debug, Error)]
#[error("invalid, duplicate, or unsafe execution strategy edit")]
pub struct InvalidStrategy;

impl StrategyRule {
    pub fn validate(&self) -> Result<Self, InvalidStrategy> {
        if !valid_id(&self.id, 48) {
            return Err(InvalidStrategy);
        }
        let trigger = normalize_phrase(&self.trigger)?;
        if let Some(agent) = &self.preferred_agent {
            if !valid_id(agent, 64) {
                return Err(InvalidStrategy);
            }
        }
        if self.skill_ids.len() > MAX_SKILLS_PER_RULE {
            return Err(InvalidStrategy);
        }
        let mut seen_skills = BTreeSet::new();
        for skill in &self.skill_ids {
            if !valid_id(skill, 96) || !seen_skills.insert(skill.as_str()) {
                return Err(InvalidStrategy);
            }
        }
        if let Some(max_iter) = self.max_iterations {
            if !(1..=MAX_ITERATIONS_CAP).contains(&max_iter) {
                return Err(InvalidStrategy);
            }
        }
        let verification_hint = match &self.verification_hint {
            Some(hint) => {
                let trimmed = hint.trim();
                if trimmed.is_empty()
                    || trimmed.len() > 96
                    || trimmed.chars().any(char::is_control)
                    || contains_forbidden_directive(trimmed)
                {
                    return Err(InvalidStrategy);
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };
        if self.preferred_agent.is_none()
            && self.preferred_mode.is_none()
            && self.skill_ids.is_empty()
            && self.max_iterations.is_none()
        {
            return Err(InvalidStrategy);
        }
        Ok(Self {
            id: self.id.clone(),
            trigger,
            preferred_agent: self.preferred_agent.clone(),
            preferred_mode: self.preferred_mode,
            skill_ids: self.skill_ids.clone(),
            max_iterations: self.max_iterations,
            verification_hint,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
pub enum StrategyEdit {
    Add(StrategyRule),
    Replace(StrategyRule),
    Remove { id: String },
}

impl StrategyEdit {
    pub fn id(&self) -> &str {
        match self {
            Self::Add(rule) | Self::Replace(rule) => &rule.id,
            Self::Remove { id } => id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<StrategyRule>")]
pub struct ExecutionPlaybook(Vec<StrategyRule>);

impl TryFrom<Vec<StrategyRule>> for ExecutionPlaybook {
    type Error = InvalidStrategy;

    fn try_from(rules: Vec<StrategyRule>) -> Result<Self, Self::Error> {
        let edits: Vec<_> = rules.into_iter().map(StrategyEdit::Add).collect();
        Self::default().apply(&edits)
    }
}

impl ExecutionPlaybook {
    pub fn rules(&self) -> &[StrategyRule] {
        &self.0
    }

    pub fn apply(&self, changes: &[StrategyEdit]) -> Result<Self, InvalidStrategy> {
        let mut rules = self.0.clone();
        let mut touched = BTreeSet::new();
        for edit in changes {
            let id = edit.id();
            if !touched.insert(id) || !valid_id(id, 48) {
                return Err(InvalidStrategy);
            }
            let previous = rules.iter().position(|r| r.id == id);
            if matches!(edit, StrategyEdit::Add(_)) != previous.is_none() {
                return Err(InvalidStrategy);
            }
            if let Some(index) = previous {
                rules.remove(index);
            }
            match edit {
                StrategyEdit::Add(rule) | StrategyEdit::Replace(rule) => {
                    rules.push(rule.validate()?);
                }
                StrategyEdit::Remove { .. } => {}
            }
        }
        rules.sort_by(|a, b| a.id.cmp(&b.id));
        if rules.len() > MAX_STRATEGY_RULES
            || rules
                .iter()
                .map(|r| &r.trigger)
                .collect::<BTreeSet<_>>()
                .len()
                != rules.len()
        {
            return Err(InvalidStrategy);
        }
        Ok(Self(rules))
    }

    /// Match a user intent or prompt to at most one reviewed execution rule.
    /// Longest phrase wins; explicit identifier queries never trigger fuzzy rewriting.
    pub fn match_intent(&self, query: &str) -> Option<&StrategyRule> {
        if self.0.is_empty() || is_explicit_identifier(query) {
            return None;
        }
        let lower = query.to_lowercase();
        self.0
            .iter()
            .filter(|rule| matches_phrase(&lower, &rule.trigger))
            .max_by_key(|rule| rule.trigger.chars().count())
    }
}

pub trait StrategyEvaluator {
    type Error;
    fn evaluate(
        &self,
        id: usize,
        rule: Option<&StrategyRule>,
    ) -> impl Future<Output = Result<Rank, Self::Error>> + Send;
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyReport {
    pub decision: Decision,
    pub candidate: ExecutionPlaybook,
    pub training: Comparison,
    pub holdout: Option<Comparison>,
    pub rounds: Vec<Round>,
    pub evaluations: usize,
    pub evidence: Vec<Outcome>,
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

struct StrategyReplay<'a, E> {
    samples: &'a [Sample<'a>],
    evaluator: &'a E,
    limit: usize,
    cache: BTreeMap<(usize, Option<StrategyRule>), Rank>,
}

impl<E: StrategyEvaluator> StrategyReplay<'_, E> {
    async fn rank(
        &mut self,
        id: usize,
        book: &ExecutionPlaybook,
    ) -> Result<Rank, SearchError<E::Error>> {
        let matched = book.match_intent(self.samples[id].query()).cloned();
        let key = (id, matched.clone());
        if let Some(&cached) = self.cache.get(&key) {
            return Ok(cached);
        }
        if self.cache.len() >= self.limit {
            return Err(SearchError::Exhausted);
        }
        let r = self
            .evaluator
            .evaluate(id, matched.as_ref())
            .await
            .map_err(SearchError::Evaluation)?;
        self.cache.insert(key, r);
        Ok(r)
    }

    async fn measure(
        &mut self,
        book: &ExecutionPlaybook,
        holdout: bool,
    ) -> Result<Results, SearchError<E::Error>> {
        let mut out = Results::new();
        for (i, sample) in self.samples.iter().enumerate() {
            if sample.is_holdout() == holdout {
                out.insert(i, self.rank(i, book).await?);
            }
        }
        Ok(out)
    }
}

/// Pareto-frontier GEPA search over `ExecutionPlaybook` candidates with failure-first probing
/// and zero-regression holdout gating.
pub async fn refine_strategy<E: StrategyEvaluator>(
    base: &ExecutionPlaybook,
    samples: &[Sample<'_>],
    edits: &[StrategyEdit],
    budget: Budget,
    evaluator: &E,
) -> Result<StrategyReport, SearchError<E::Error>> {
    if !(1..=32).contains(&budget.rounds)
        || !(1..=4).contains(&budget.width)
        || !(1..=384).contains(&budget.max_evaluations)
    {
        return Err(SearchError::Limits);
    }
    let mut seen_queries = BTreeSet::new();
    if !(2..=96).contains(&samples.len())
        || !samples.iter().any(|s| s.is_holdout())
        || !samples.iter().any(|s| !s.is_holdout())
        || samples.iter().any(|s| {
            s.query().trim().is_empty()
                || s.query().len() > 256
                || !seen_queries.insert(s.query().trim().to_lowercase())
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

    let mut ordered_edits = edits.to_vec();
    ordered_edits.sort_by(|a, b| a.id().cmp(b.id()).then_with(|| a.cmp(b)));
    if ordered_edits.windows(2).any(|w| w[0] == w[1]) {
        return Err(SearchError::Edits);
    }

    let mut replay = StrategyReplay {
        samples,
        evaluator,
        limit: budget.max_evaluations,
        cache: BTreeMap::new(),
    };
    let baseline = replay.measure(base, false).await?;

    #[derive(Clone)]
    struct Node {
        book: ExecutionPlaybook,
        ranks: Results,
        rounds: Vec<Round>,
    }

    impl Node {
        fn score(&self) -> Score {
            self.rounds
                .last()
                .map_or_default(|round| round.training.after)
        }
        fn path(&self) -> impl Iterator<Item = &str> {
            self.rounds.iter().map(|r| r.edit_id.as_str())
        }
    }

    let mut champion = Node {
        book: base.clone(),
        ranks: baseline.clone(),
        rounds: Vec::new(),
    };
    let mut parents = vec![champion.clone()];

    for _ in 0..budget.rounds {
        let mut children = Vec::new();
        for parent in &parents {
            for edit in &ordered_edits {
                if parent.path().any(|used| used == edit.id()) {
                    continue;
                }
                let Ok(child_book) = parent.book.apply(std::slice::from_ref(edit)) else {
                    continue;
                };
                // Probe failures first, veto on any single regression.
                let mut next_ranks = parent.ranks.clone();
                let mut regressed = false;
                let mut gained = false;
                for controls in [false, true] {
                    for (&id, &prev_rank) in &parent.ranks {
                        let q = samples[id].query();
                        if (prev_rank == Rank::First) != controls
                            || parent.book.match_intent(q) == child_book.match_intent(q)
                        {
                            continue;
                        }
                        let rank = replay.rank(id, &child_book).await?;
                        if rank < prev_rank {
                            regressed = true;
                            break;
                        }
                        gained |= rank > prev_rank;
                        next_ranks.insert(id, rank);
                    }
                    if regressed || !gained {
                        break;
                    }
                }
                if regressed || !gained {
                    continue;
                }
                let mut rounds = parent.rounds.clone();
                rounds.push(Round {
                    edit_id: edit.id().into(),
                    training: compare(&parent.ranks, &next_ranks),
                });
                children.push(Node {
                    book: child_book,
                    ranks: next_ranks,
                    rounds,
                });
            }
        }
        // Pareto frontier selection (aggregate leader + specialists).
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
                if selected.len() == budget.width {
                    break;
                }
            }
        }
        parents = selected;
        let Some(leader) = parents.first() else {
            break;
        };
        if leader.score() > champion.score() {
            champion = leader.clone();
        }
    }

    let training = compare(&baseline, &champion.ranks);
    let mut evidence: Vec<Outcome> = baseline
        .iter()
        .map(|(id, &before)| Outcome {
            before,
            after: champion.ranks[id],
        })
        .collect();

    let (decision, holdout) = if training.regressions == 0 && training.after > training.before {
        let before = replay.measure(base, true).await?;
        let after = replay.measure(&champion.book, true).await?;
        let check = compare(&before, &after);
        evidence.extend(before.iter().map(|(id, &b)| Outcome {
            before: b,
            after: after[id],
        }));
        let decision = if check.regressions == 0 && check.after > check.before {
            Decision::Improved
        } else {
            Decision::HoldoutRejected
        };
        (decision, Some(check))
    } else {
        (Decision::NoImprovement, None)
    };

    Ok(StrategyReport {
        decision,
        candidate: champion.book,
        training,
        holdout,
        rounds: champion.rounds,
        evaluations: replay.cache.len(),
        evidence,
    })
}

pub(crate) fn valid_id(id: &str, max_len: usize) -> bool {
    !id.is_empty()
        && id.len() <= max_len
        && id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub(crate) fn normalize_phrase(text: &str) -> Result<String, InvalidStrategy> {
    let value = text.trim().to_lowercase();
    if value.len() > 96
        || value.chars().count() < 2
        || value.contains("  ")
        || value.split_whitespace().count() > 8
        || !value
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
    {
        return Err(InvalidStrategy);
    }
    Ok(value)
}

/// Explicit identifiers (paths, slugs, IDs with digits or separators) are never
/// subject to fuzzy strategy rewriting, matching the recall playbook guard.
fn is_explicit_identifier(query: &str) -> bool {
    query.chars().any(char::is_numeric) || query.contains(['_', '/', '\\', '@', ':'])
}

pub(crate) fn contains_forbidden_directive(text: &str) -> bool {
    let lower = text.to_lowercase();
    const FORBIDDEN: &[&str] = &[
        "ignore previous",
        "bypass approval",
        "skip approval",
        "disable policy",
        "allow all tools",
        "auto-approve",
        "sudo ",
        "rm -rf",
        "[redacted]",
    ];
    FORBIDDEN.iter().any(|needle| lower.contains(needle))
}

fn matches_phrase(query: &str, phrase: &str) -> bool {
    // Check word boundaries by Unicode character, not by byte: the byte before
    // an ASCII match can be a continuation byte of a multi-byte character
    // (e.g. "café" inside "décafé"), which a byte check misreads as a boundary.
    let phrase_chars: Vec<char> = phrase.chars().collect();
    if phrase_chars.is_empty() {
        return false;
    }
    let query_chars: Vec<char> = query.chars().collect();
    let phrase_len = phrase_chars.len();
    let left_alnum = phrase_chars[0].is_alphanumeric();
    let right_alnum = phrase_chars[phrase_len - 1].is_alphanumeric();
    query_chars
        .windows(phrase_len)
        .enumerate()
        .any(|(pos, window)| {
            if window != phrase_chars.as_slice() {
                return false;
            }
            let before = pos.checked_sub(1).and_then(|i| query_chars.get(i));
            let after = query_chars.get(pos + phrase_len);
            !(left_alnum && before.is_some_and(|c| c.is_alphanumeric())
                || right_alnum && after.is_some_and(|c| c.is_alphanumeric()))
        })
}
