//! Gear RRSI (Rapid Screening / Early Pruning) with small-suite exact fallback.
//!
//! Screens candidate pools across staged mini-batches, immediately pruning any
//! candidate that regresses or is dominated, while switching cleanly to exact
//! full-suite comparison whenever the suite is small enough to avoid order-sensitive
//! small-sample tie losses.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use thiserror::Error;

use crate::{Rank, Score};

const MAX_CANDIDATES: usize = 32;
const MAX_SAMPLES: usize = 128;
/// Maximum candidate ID length accepted by the screening boundary. Bounds the
/// memory used by repeated stage survivor copies and JSON serialization.
const MAX_CANDIDATE_ID_LEN: usize = 128;
/// Exact mode can need `MAX_CANDIDATES * small_suite_exact_threshold` calls;
/// size the default budget to cover the whole advertised fallback pool.
const DEFAULT_MAX_EVALUATIONS: usize = MAX_CANDIDATES * 48;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct RrsiConfig {
    /// Survivor count at each successive screening stage (e.g. `[4, 3, 2]` or `[4, 2, 1]`).
    pub stage_survivors: Vec<usize>,
    /// When total samples <= this threshold, run exact full comparison to prevent
    /// small-sample tie/order sensitivity (per offline Gear replay findings).
    pub small_suite_exact_threshold: usize,
    /// Hard evaluation call budget across all candidates and stages.
    pub max_evaluations: usize,
    /// Require zero regressions relative to baseline scores.
    pub zero_regression_veto: bool,
}

impl Default for RrsiConfig {
    fn default() -> Self {
        Self {
            stage_survivors: vec![4, 3, 2],
            small_suite_exact_threshold: 48,
            max_evaluations: DEFAULT_MAX_EVALUATIONS,
            zero_regression_veto: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScreeningDisposition {
    Selected,
    Survivor,
    PrunedRegressed,
    PrunedNoGain,
    PrunedOutranked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScreenedCandidate {
    pub candidate_id: String,
    pub disposition: ScreeningDisposition,
    pub score: Score,
    pub evaluated_samples: usize,
    pub regressions: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StageSummary {
    pub stage: usize,
    pub sample_count: usize,
    pub entered: usize,
    pub survived: usize,
    pub survivor_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScreeningReport {
    pub exact_mode: bool,
    pub winner_id: Option<String>,
    pub baseline_score: Score,
    pub evaluations: usize,
    pub brute_force_evaluations: usize,
    pub stages: Vec<StageSummary>,
    pub candidates: Vec<ScreenedCandidate>,
}

#[derive(Debug, Error)]
pub enum RrsiError<E> {
    #[error("expected 1..=32 distinct candidate ids")]
    InvalidCandidates,
    #[error("expected 1..=128 baseline sample ranks")]
    InvalidSamples,
    #[error("invalid RRSI config")]
    InvalidConfig,
    #[error("candidate id exceeds maximum length (128)")]
    InvalidCandidateId,
    #[error("RRSI evaluation budget exhausted")]
    Exhausted,
    #[error("evaluation failed")]
    Evaluation(E),
}

pub trait CandidateEvaluator {
    type Error;
    fn evaluate_candidate(
        &self,
        candidate_id: &str,
        sample_index: usize,
    ) -> impl Future<Output = Result<Rank, Self::Error>> + Send;
}

/// Screen `candidate_ids` against `baseline_ranks` (indexed `0..N`).
/// Deterministic and completely independent of candidate input order.
pub async fn screen_candidates<E: CandidateEvaluator>(
    candidate_ids: &[String],
    baseline_ranks: &[Rank],
    config: &RrsiConfig,
    evaluator: &E,
) -> Result<ScreeningReport, RrsiError<E::Error>> {
    if !(1..=MAX_CANDIDATES).contains(&candidate_ids.len()) {
        return Err(RrsiError::InvalidCandidates);
    }
    if !(1..=MAX_SAMPLES).contains(&baseline_ranks.len()) {
        return Err(RrsiError::InvalidSamples);
    }
    if config.max_evaluations == 0 || config.max_evaluations > 4096 {
        return Err(RrsiError::InvalidConfig);
    }
    // Bound the number of screening stages so repeated sample caps cannot copy
    // survivor ID vectors without bound. 8 stages is well above any useful
    // schedule for at most 32 candidates.
    if config.stage_survivors.len() > MAX_CANDIDATES {
        return Err(RrsiError::InvalidConfig);
    }

    let mut ordered_ids: Vec<String> = candidate_ids.to_vec();
    ordered_ids.sort();
    ordered_ids.dedup();
    if ordered_ids.len() != candidate_ids.len() || ordered_ids.iter().any(|s| s.trim().is_empty()) {
        return Err(RrsiError::InvalidCandidates);
    }
    if candidate_ids.iter().any(|s| s.len() > MAX_CANDIDATE_ID_LEN) {
        return Err(RrsiError::InvalidCandidateId);
    }

    let n = baseline_ranks.len();
    let brute_force_evaluations = ordered_ids.len() * n;
    let baseline_score = score_ranks(baseline_ranks);
    let exact_mode =
        n <= config.small_suite_exact_threshold || config.stage_survivors.is_empty() || n < 4;

    // Order samples so failures (Miss/Top5) are probed before First controls!
    let mut sample_order: Vec<usize> = (0..n).collect();
    sample_order.sort_by_key(|&i| (baseline_ranks[i], i));

    let mut eval_count = 0usize;
    let mut scores_by_candidate: BTreeMap<String, Vec<(usize, Rank)>> = BTreeMap::new();
    let mut dispositions: BTreeMap<String, ScreeningDisposition> = BTreeMap::new();
    let mut regressions_map: BTreeMap<String, usize> = BTreeMap::new();

    let stage_sample_caps: Vec<(usize, usize)> = if exact_mode {
        vec![(n, 1)]
    } else {
        let k = config.stage_survivors.len();
        config
            .stage_survivors
            .iter()
            .enumerate()
            .map(|(idx, &survivors)| {
                let frac_num = idx + 1;
                let cap = (n * frac_num).div_ceil(k);
                (cap.clamp(1, n), survivors.max(1))
            })
            .collect()
    };

    let mut active = ordered_ids.clone();
    let mut stages = Vec::new();

    for (stage_idx, (sample_cap, keep_count)) in stage_sample_caps.iter().enumerate() {
        let entered = active.len();
        let mut next_round: Vec<(String, Score, usize)> = Vec::new();

        for cid in &active {
            let entry = scores_by_candidate.entry(cid.clone()).or_default();
            let already = entry.len();
            let mut regressed = *regressions_map.get(cid).unwrap_or(&0);
            let mut vetoed = false;

            for &sample_idx in &sample_order[already..*sample_cap] {
                if eval_count >= config.max_evaluations {
                    return Err(RrsiError::Exhausted);
                }
                eval_count += 1;
                let rank = evaluator
                    .evaluate_candidate(cid, sample_idx)
                    .await
                    .map_err(RrsiError::Evaluation)?;
                if rank < baseline_ranks[sample_idx] {
                    regressed += 1;
                    if config.zero_regression_veto {
                        vetoed = true;
                        entry.push((sample_idx, rank));
                        break;
                    }
                }
                entry.push((sample_idx, rank));
            }
            regressions_map.insert(cid.clone(), regressed);

            let stage_base = score_subset(baseline_ranks, &sample_order[..entry.len()]);
            let stage_cand = score_pairs(entry);
            if vetoed {
                dispositions.insert(cid.clone(), ScreeningDisposition::PrunedRegressed);
                continue;
            }
            if stage_cand <= stage_base && *sample_cap == n {
                dispositions.insert(cid.clone(), ScreeningDisposition::PrunedNoGain);
                continue;
            }
            next_round.push((cid.clone(), stage_cand, regressed));
        }

        // Deterministic sort: highest score, fewest regressions, lexical ID tie-break.
        next_round.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.0.cmp(&b.0))
        });

        let mut survivors = Vec::new();
        for (pos, (cid, _, _)) in next_round.into_iter().enumerate() {
            if pos < *keep_count || exact_mode {
                survivors.push(cid);
            } else {
                dispositions.insert(cid, ScreeningDisposition::PrunedOutranked);
            }
        }

        stages.push(StageSummary {
            stage: stage_idx + 1,
            sample_count: *sample_cap,
            entered,
            survived: survivors.len(),
            survivor_ids: survivors.clone(),
        });
        active = survivors;
        if active.is_empty() {
            break;
        }
    }

    // Final winner must strictly beat baseline across the evaluated full suite (with zero regressions if enabled).
    let winner_id = active
        .iter()
        .find(|cid| {
            let entry = &scores_by_candidate[*cid];
            let reg = *regressions_map.get(*cid).unwrap_or(&0);
            entry.len() == n
                && (!config.zero_regression_veto || reg == 0)
                && score_pairs(entry) > baseline_score
        })
        .cloned();

    let mut candidates = Vec::with_capacity(ordered_ids.len());
    for cid in ordered_ids {
        let entry = scores_by_candidate.get(&cid).cloned().unwrap_or_default();
        let score = score_pairs(&entry);
        let regressions = *regressions_map.get(&cid).unwrap_or(&0);
        let disposition = if winner_id.as_deref() == Some(cid.as_str()) {
            ScreeningDisposition::Selected
        } else if let Some(&d) = dispositions.get(&cid) {
            d
        } else if active.contains(&cid) {
            if score <= baseline_score {
                ScreeningDisposition::PrunedNoGain
            } else {
                ScreeningDisposition::Survivor
            }
        } else {
            ScreeningDisposition::PrunedOutranked
        };
        candidates.push(ScreenedCandidate {
            candidate_id: cid,
            disposition,
            score,
            evaluated_samples: entry.len(),
            regressions,
        });
    }

    Ok(ScreeningReport {
        exact_mode,
        winner_id,
        baseline_score,
        evaluations: eval_count,
        brute_force_evaluations,
        stages,
        candidates,
    })
}

fn score_ranks(ranks: &[Rank]) -> Score {
    Score {
        top5: ranks.iter().filter(|&&r| r != Rank::Miss).count(),
        top1: ranks.iter().filter(|&&r| r == Rank::First).count(),
    }
}

fn score_subset(baseline: &[Rank], indices: &[usize]) -> Score {
    Score {
        top5: indices
            .iter()
            .filter(|&&i| baseline[i] != Rank::Miss)
            .count(),
        top1: indices
            .iter()
            .filter(|&&i| baseline[i] == Rank::First)
            .count(),
    }
}

fn score_pairs(pairs: &[(usize, Rank)]) -> Score {
    Score {
        top5: pairs.iter().filter(|(_, r)| *r != Rank::Miss).count(),
        top1: pairs.iter().filter(|(_, r)| *r == Rank::First).count(),
    }
}
