//! Gear DarwinX: fresh-sample re-verification gate against overfitting and accidental success.
//!
//! Verifies a candidate that already passed training + holdout against a strictly
//! disjoint fresh sample split, checking zero regression, positive gain, and
//! bounded generalization gap relative to holdout performance.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

use crate::opro::comparison_bps;
use crate::{Comparison, Evaluator, Outcome, Playbook, Rank, Score};

const MAX_FRESH_SAMPLES: usize = 64;

/// Stable case identity for overlap checks: lowercase, trim, and strip
/// punctuation-only variations so `"render image"` and `"render image!"` are
/// recognized as the same evaluated query.
fn case_identity(query: &str) -> String {
    query
        .trim()
        .to_lowercase()
        .trim_matches(|c: char| !c.is_alphanumeric())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct DarwinXConfig {
    /// Minimum number of disjoint fresh samples required before confirmation.
    pub min_fresh_samples: usize,
    /// Maximum allowed regressions on the fresh split (0 = strict zero-regression).
    pub max_fresh_regressions: usize,
    /// Require strict positive improvement (`after > before`) on the fresh split.
    pub require_fresh_gain: bool,
    /// Maximum allowed drop (`holdout_bps - fresh_bps`) in basis points (e.g. 2000 = 20%).
    pub max_generalization_gap_bps: u32,
}

impl Default for DarwinXConfig {
    fn default() -> Self {
        Self {
            min_fresh_samples: 2,
            max_fresh_regressions: 0,
            require_fresh_gain: true,
            max_generalization_gap_bps: 2000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DarwinXVerdict {
    Confirmed,
    InsufficientFreshSamples,
    RegressedOnFresh,
    NoFreshGain,
    OverfitRejected,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DarwinXReport {
    pub verdict: DarwinXVerdict,
    pub holdout: Comparison,
    pub fresh: Comparison,
    pub holdout_bps: u32,
    pub fresh_bps: u32,
    pub generalization_gap_bps: u32,
    pub evaluations: usize,
    pub evidence: Vec<Outcome>,
}

#[derive(Debug, Error)]
pub enum DarwinXError<E> {
    #[error("fresh split overlaps existing training/holdout queries or contains duplicates")]
    LeakageDetected,
    #[error("fresh split exceeds maximum size (64)")]
    TooManySamples,
    #[error("min_fresh_samples must be positive")]
    InvalidConfig,
    #[error("evaluation failed")]
    Evaluation(E),
}

/// Re-verify `candidate` vs `base` on `fresh_queries` that are guaranteed disjoint from
/// `prior_queries` (the union of training and holdout queries).
pub async fn verify_fresh<E: Evaluator>(
    base: &Playbook,
    candidate: &Playbook,
    prior_queries: &[&str],
    fresh_queries: &[&str],
    holdout: &Comparison,
    config: &DarwinXConfig,
    evaluator: &E,
) -> Result<DarwinXReport, DarwinXError<E::Error>> {
    if fresh_queries.len() > MAX_FRESH_SAMPLES {
        return Err(DarwinXError::TooManySamples);
    }
    // A zero minimum with require_fresh_gain disabled could confirm a candidate
    // with zero evaluations; require at least one fresh sample at the boundary.
    if config.min_fresh_samples == 0 {
        return Err(DarwinXError::InvalidConfig);
    }

    let prior_norm: BTreeSet<String> = prior_queries.iter().map(|q| case_identity(q)).collect();
    let mut fresh_norm = BTreeSet::new();
    for q in fresh_queries {
        let norm = case_identity(q);
        if norm.is_empty() || prior_norm.contains(&norm) || !fresh_norm.insert(norm) {
            return Err(DarwinXError::LeakageDetected);
        }
    }

    let holdout_bps = comparison_bps(holdout);
    if fresh_queries.len() < config.min_fresh_samples {
        let empty = Comparison {
            total: fresh_queries.len(),
            before: Score::default(),
            after: Score::default(),
            regressions: 0,
        };
        return Ok(DarwinXReport {
            verdict: DarwinXVerdict::InsufficientFreshSamples,
            holdout: holdout.clone(),
            fresh: empty,
            holdout_bps,
            fresh_bps: 0,
            generalization_gap_bps: holdout_bps,
            evaluations: 0,
            evidence: Vec::new(),
        });
    }

    let mut before_ranks = Vec::with_capacity(fresh_queries.len());
    let mut after_ranks = Vec::with_capacity(fresh_queries.len());
    let mut evaluations = 0usize;

    for (idx, query) in fresh_queries.iter().enumerate() {
        let base_alt = base.alternative(query);
        let cand_alt = candidate.alternative(query);
        let b_rank = evaluator
            .evaluate(idx, base_alt)
            .await
            .map_err(DarwinXError::Evaluation)?;
        evaluations += 1;
        let a_rank = if base_alt == cand_alt {
            b_rank
        } else {
            evaluations += 1;
            evaluator
                .evaluate(idx, cand_alt)
                .await
                .map_err(DarwinXError::Evaluation)?
        };
        before_ranks.push(b_rank);
        after_ranks.push(a_rank);
    }

    let score = |ranks: &[Rank]| Score {
        top5: ranks.iter().filter(|&&r| r != Rank::Miss).count(),
        top1: ranks.iter().filter(|&&r| r == Rank::First).count(),
    };
    let regressions = before_ranks
        .iter()
        .zip(&after_ranks)
        .filter(|(b, a)| a < b)
        .count();
    let fresh = Comparison {
        total: fresh_queries.len(),
        before: score(&before_ranks),
        after: score(&after_ranks),
        regressions,
    };
    let fresh_bps = comparison_bps(&fresh);
    let generalization_gap_bps = holdout_bps.saturating_sub(fresh_bps);

    let verdict = if fresh.regressions > config.max_fresh_regressions {
        DarwinXVerdict::RegressedOnFresh
    } else if config.require_fresh_gain && fresh.after <= fresh.before {
        DarwinXVerdict::NoFreshGain
    } else if generalization_gap_bps > config.max_generalization_gap_bps {
        DarwinXVerdict::OverfitRejected
    } else {
        DarwinXVerdict::Confirmed
    };

    let evidence = before_ranks
        .into_iter()
        .zip(after_ranks)
        .map(|(before, after)| Outcome { before, after })
        .collect();

    Ok(DarwinXReport {
        verdict,
        holdout: holdout.clone(),
        fresh,
        holdout_bps,
        fresh_bps,
        generalization_gap_bps,
        evaluations,
        evidence,
    })
}
