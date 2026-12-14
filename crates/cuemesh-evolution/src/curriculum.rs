//! Gear Curriculum: failure-driven regression and practice suite generation.
//!
//! Converts verified execution failures into deduplicated, bounded regression cases
//! with difficulty tiers and deterministic train/holdout/fresh splits so every
//! fixed failure permanently strengthens future GEPA / OPRO / DarwinX evaluations.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

use crate::diagnosis::{ExecutionEvidence, FailureClass, RunOutcome};
use crate::strategy::ExecutionMode;

const MAX_CURRICULUM_CASES: usize = 64;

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
            if !item.verified || item.outcome == RunOutcome::Succeeded {
                continue;
            }
            let intent_tag = item.intent_tag.trim().to_lowercase();
            if intent_tag.len() < 2 || intent_tag.len() > 96 {
                continue;
            }
            let failure_class = item.failure_class.unwrap_or(match item.outcome {
                RunOutcome::TimedOut => FailureClass::Timeout,
                RunOutcome::ApprovalDenied => FailureClass::ApprovalDenied,
                RunOutcome::RecursionBlocked => FailureClass::RecursionBlocked,
                _ => FailureClass::Unknown,
            });
            let id = case_id(&intent_tag, failure_class, &item.agent_id);
            let win = winning_by_intent.get(&intent_tag).copied();

            if let Some(existing) = self.cases.iter_mut().find(|c| c.id == id) {
                existing.occurrences = existing.occurrences.saturating_add(1);
                existing.pass_streak = 0;
                if existing.occurrences >= 3 || item.iterations >= 3 {
                    existing.difficulty = Difficulty::Hard;
                } else if existing.occurrences >= 2 || item.iterations >= 2 {
                    existing.difficulty = existing.difficulty.max(Difficulty::Medium);
                }
                if existing.expected_agent.is_none() {
                    existing.expected_agent = win.map(|w| w.agent_id.clone());
                }
                if existing.expected_skill.is_none() {
                    existing.expected_skill = win.and_then(|w| w.skill_ids.first().cloned());
                }
                touched.push(id);
            } else {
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

        // Prioritize unmastered and harder cases, keep bounded.
        self.cases.sort_by(|a, b| {
            a.pass_streak
                .cmp(&b.pass_streak)
                .then_with(|| b.difficulty.cmp(&a.difficulty))
                .then_with(|| b.occurrences.cmp(&a.occurrences))
                .then_with(|| a.id.cmp(&b.id))
        });
        self.cases.truncate(MAX_CURRICULUM_CASES);

        // Deduplicate touched IDs preserving order.
        let mut seen = BTreeSet::new();
        touched.retain(|id| seen.insert(id.clone()));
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
    pub fn split_for_verification(&self) -> CurriculumSplits {
        let mut sorted = self.cases.clone();
        sorted.sort_by(|a, b| a.id.cmp(&b.id));
        let mut splits = CurriculumSplits::default();
        for (idx, case) in sorted.into_iter().enumerate() {
            match idx % 4 {
                0 | 1 => splits.training.push(case),
                2 => splits.holdout.push(case),
                _ => splits.fresh.push(case),
            }
        }
        splits
    }
}

fn case_id(intent_tag: &str, class: FailureClass, agent_id: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for part in [intent_tag, &format!("{class:?}"), agent_id] {
        for b in part.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100000001b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("curr-{h:012x}")
}
