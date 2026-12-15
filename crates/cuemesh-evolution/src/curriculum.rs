//! Gear Curriculum: failure-driven regression and practice suite generation.
//!
//! Converts verified execution failures into deduplicated, bounded regression cases
//! with difficulty tiers and deterministic train/holdout/fresh splits so every
//! fixed failure permanently strengthens future GEPA / OPRO / DarwinX evaluations.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};

use crate::diagnosis::{classify_failure, ExecutionEvidence, FailureClass, RunOutcome};
use crate::strategy::ExecutionMode;

const MAX_CURRICULUM_CASES: usize = 64;
/// Generous cap on remembered run identities; well above the stored evidence
/// window so replaying the full log stays idempotent while the set stays bounded.
const MAX_PROCESSED_RUNS: usize = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Difficulty {
    Easy,
    Medium,
    Hard,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CurriculumCase {
    pub id: String,
    pub intent_tag: String,
    pub source_failure: FailureClass,
    pub source_run_id: String,
    pub failed_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_skill: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_mode: Option<ExecutionMode>,
    pub difficulty: Difficulty,
    #[serde(default)]
    pub occurrences: u32,
    #[serde(default)]
    pub pass_streak: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurriculumSplits {
    pub training: Vec<CurriculumCase>,
    pub holdout: Vec<CurriculumCase>,
    pub fresh: Vec<CurriculumCase>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurriculumSuite {
    #[serde(default)]
    cases: Vec<CurriculumCase>,
    /// Verified run identities already applied to the cases above. Replaying the
    /// same evidence must not increment occurrences or clear a pass streak.
    #[serde(default)]
    processed_runs: BTreeSet<String>,
    /// Insertion order of `processed_runs`, oldest first. Eviction must follow
    /// ingestion age rather than lexical ID order, otherwise a newly processed
    /// run whose ID sorts low is instantly dropped from replay protection.
    #[serde(default)]
    processed_order: VecDeque<String>,
}

impl CurriculumSuite {
    pub fn cases(&self) -> &[CurriculumCase] {
        &self.cases
    }

    /// Synthesize and merge new regression cases from verified execution evidence.
    /// Returns the IDs of newly added or upgraded cases.
    pub fn ingest_evidence(&mut self, evidence: &[ExecutionEvidence]) -> Vec<String> {
        // Index verified successes by intent_tag to enrich expected targets when available.
        let mut winning_by_intent = std::collections::BTreeMap::<String, &ExecutionEvidence>::new();
        for item in evidence {
            if item.verified && item.outcome == RunOutcome::Succeeded {
                let tag = item.intent_tag.trim().to_lowercase();
                if tag.len() >= 2 && tag.len() <= 96 {
                    winning_by_intent.entry(tag).or_insert(item);
                }
            }
        }

        let mut touched = Vec::new();
        for item in evidence {
            if !is_ingestible(item) {
                continue;
            }
            let intent_tag = item.intent_tag.trim().to_lowercase();
            let failure_class = classify_failure(item);
            let id = case_id(&intent_tag, failure_class, &item.agent_id);
            let win = winning_by_intent.get(&intent_tag).copied();
            // Replaying an already-ingested run must not count it again or reset
            // a pass streak, but a verified contrast that arrives later can still
            // fill missing expected targets on the matching case.
            let replay = self.processed_runs.contains(&item.run_id);

            if let Some(existing) = self.cases.iter_mut().find(|c| c.id == id) {
                if replay {
                    if enrich_expected_targets(existing, win) {
                        touched.push(id);
                    }
                    continue;
                }
                existing.occurrences = existing.occurrences.saturating_add(1);
                existing.pass_streak = 0;
                if existing.occurrences >= 3 || item.iterations >= 3 {
                    existing.difficulty = Difficulty::Hard;
                } else if existing.occurrences >= 2 || item.iterations >= 2 {
                    existing.difficulty = existing.difficulty.max(Difficulty::Medium);
                }
                enrich_expected_targets(existing, win);
                touched.push(id);
            } else if !replay {
                let difficulty = if item.iterations >= 3
                    || matches!(
                        failure_class,
                        FailureClass::OutputRegression | FailureClass::Timeout
                    ) {
                    Difficulty::Hard
                } else if item.iterations == 2
                    || matches!(
                        failure_class,
                        FailureClass::ToolError | FailureClass::WrongRoute
                    )
                {
                    Difficulty::Medium
                } else {
                    Difficulty::Easy
                };
                self.cases.push(CurriculumCase {
                    id: id.clone(),
                    intent_tag,
                    source_failure: failure_class,
                    source_run_id: item.run_id.clone(),
                    failed_agent_id: item.agent_id.clone(),
                    expected_agent: win.map(|w| w.agent_id.clone()),
                    expected_skill: win.and_then(|w| w.skill_ids.first().cloned()),
                    expected_mode: win.map(|w| w.mode),
                    difficulty,
                    occurrences: 1,
                    pass_streak: 0,
                });
                touched.push(id);
            }
        }

        // Remember every successfully processed verified failure run so a replay
        // of the full evidence log is idempotent, tracking insertion order for
        // age-based eviction.
        for item in evidence {
            if !self.processed_runs.contains(&item.run_id) && is_ingestible(item) {
                self.processed_runs.insert(item.run_id.clone());
                self.processed_order.push_back(item.run_id.clone());
            }
        }
        while self.processed_runs.len() > MAX_PROCESSED_RUNS {
            // Evict the oldest ingested run, not the lexically smallest ID; a
            // newly processed run whose ID sorts low must stay replay-protected.
            // Skip stale deque entries (e.g. IDs already evicted from an older
            // serialized suite). The set fallback bootstraps suites with no order.
            let oldest = loop {
                match self.processed_order.pop_front() {
                    Some(id) if self.processed_runs.contains(&id) => break Some(id),
                    Some(_) => continue,
                    None => break self.processed_runs.iter().next().cloned(),
                }
            };
            match oldest {
                Some(id) => {
                    self.processed_runs.remove(&id);
                }
                None => break,
            }
        }

        // Prioritize unmastered and harder cases, keep bounded.
        self.cases.sort_by(|a, b| {
            a.pass_streak
                .cmp(&b.pass_streak)
                .then_with(|| b.difficulty.cmp(&a.difficulty))
                .then_with(|| b.occurrences.cmp(&a.occurrences))
                .then_with(|| a.id.cmp(&b.id))
        });
        self.cases.truncate(MAX_CURRICULUM_CASES);
        let retained: BTreeSet<&str> = self.cases.iter().map(|c| c.id.as_str()).collect();

        // Deduplicate and drop IDs of cases discarded during truncation so the
        // caller never receives an ID that cannot be recorded as a pass.
        let mut seen = BTreeSet::new();
        touched.retain(|id| retained.contains(id.as_str()) && seen.insert(id.clone()));
        touched
    }

    /// Record a verified regression pass for a curriculum case.
    pub fn record_pass(&mut self, case_id: &str) -> bool {
        if let Some(case) = self.cases.iter_mut().find(|c| c.id == case_id) {
            case.pass_streak = case.pass_streak.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Deterministically partition cases into disjoint `training` (~50%), `holdout` (~25%),
    /// and `fresh` (~25%) splits suitable for GEPA + DarwinX evaluation.
    ///
    /// The split is derived from each case's normalized intent, not from its
    /// position or ID. Adding or evicting unrelated cases therefore never moves
    /// an existing case into a different split, and all cases that share an
    /// intent always land in the same split.
    pub fn split_for_verification(&self) -> CurriculumSplits {
        let mut sorted = self.cases.clone();
        sorted.sort_by(|a, b| a.id.cmp(&b.id));
        let mut splits = CurriculumSplits::default();
        for case in sorted {
            match intent_bucket(&case.intent_tag) {
                0 | 1 => splits.training.push(case),
                2 => splits.holdout.push(case),
                _ => splits.fresh.push(case),
            }
        }
        splits
    }
}

/// Fill any missing expected targets on a case from a verified winning contrast.
/// Returns `true` when at least one field changed, so the caller can mark the
/// case as touched for persistence without counting a replayed failure again.
fn enrich_expected_targets(
    case: &mut CurriculumCase,
    win: Option<&ExecutionEvidence>,
) -> bool {
    let win = match win {
        Some(w) => w,
        None => return false,
    };
    let mut changed = false;
    if case.expected_agent.is_none() {
        case.expected_agent = Some(win.agent_id.clone());
        changed = true;
    }
    if case.expected_skill.is_none() {
        if let Some(skill) = win.skill_ids.first() {
            case.expected_skill = Some(skill.clone());
            changed = true;
        }
    }
    if case.expected_mode.is_none() {
        case.expected_mode = Some(win.mode);
        changed = true;
    }
    changed
}

fn is_ingestible(item: &ExecutionEvidence) -> bool {
    if !item.verified || item.outcome == RunOutcome::Succeeded {
        return false;
    }
    let tag = item.intent_tag.trim();
    (2..=96).contains(&tag.len())
}

fn case_id(intent_tag: &str, class: FailureClass, agent_id: &str) -> String {
    format!(
        "curr-{:012x}",
        fnv1a(&[intent_tag, &format!("{class:?}"), agent_id])
    )
}

/// Stable FNV-1a over UTF-8 parts with a separator, used for derived identities.
fn fnv1a(parts: &[&str]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for part in parts {
        for b in part.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100000001b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Split bucket derived solely from the normalized intent tag so membership is
/// stable across additions/evictions and shared by all cases of the same intent.
fn intent_bucket(intent_tag: &str) -> u64 {
    fnv1a(&[&intent_tag.trim().to_lowercase()]) % 4
}
