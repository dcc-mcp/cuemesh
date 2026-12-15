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
    /// The largest ingestion request whose run identities fit the replay window.
    pub const MAX_BATCH_SIZE: usize = MAX_PROCESSED_RUNS;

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
        // Successful contrasts may arrive separately after a failure was recorded.
        for case in &mut self.cases {
            let win = winning_by_intent.get(&case.intent_tag).copied();
            if enrich_expected_targets(case, win) {
                touched.push(case.id.clone());
            }
        }
        let mut batch_runs = BTreeSet::new();
        for item in evidence {
            if !is_ingestible(item) || !batch_runs.insert(&item.run_id) {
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
                    continue;
                }
                existing.occurrences = existing.occurrences.saturating_add(1);
                existing.pass_streak = 0;
                if existing.occurrences >= 3 || item.iterations >= 3 {
                    existing.difficulty = Difficulty::Hard;
                } else if existing.occurrences >= 2 || item.iterations >= 2 {
                    existing.difficulty = existing.difficulty.max(Difficulty::Medium);
                }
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

        // Suites serialized without `processed_order` load with an empty queue
        // while `processed_runs` keeps its IDs. Queue those legacy IDs first (in
        // lexical order) so eviction removes them before any newly appended run;
        // otherwise the new run is the only eviction candidate and loses replay
        // protection. Suites whose set and queue are already in sync are unchanged.
        if self.processed_order.len() != self.processed_runs.len() {
            let tracked: BTreeSet<String> = self.processed_order.iter().cloned().collect();
            let untracked: Vec<String> = self
                .processed_runs
                .iter()
                .filter(|id| !tracked.contains(*id))
                .cloned()
                .collect();
            self.processed_order.extend(untracked);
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

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(run_id: &str) -> ExecutionEvidence {
        ExecutionEvidence {
            run_id: run_id.into(),
            agent_id: "worker".into(),
            mode: ExecutionMode::Fast,
            intent_tag: "shared intent".into(),
            skill_ids: vec![],
            outcome: RunOutcome::Failed,
            failure_class: Some(FailureClass::ToolError),
            duration_ms: 1,
            iterations: 1,
            tool_calls: 1,
            verified: true,
        }
    }

    #[test]
    fn late_success_enriches_a_case_without_replaying_the_failure() {
        let mut suite = CurriculumSuite::default();
        let id = suite.ingest_evidence(&[failure("one")])[0].clone();
        assert!(suite.record_pass(&id));
        let mut win = failure("two");
        win.outcome = RunOutcome::Succeeded;
        win.failure_class = None;
        win.agent_id = "specialist".into();
        assert_eq!(suite.ingest_evidence(&[win]), vec![id]);
        let case = &suite.cases()[0];
        assert_eq!(case.expected_agent.as_deref(), Some("specialist"));
        assert_eq!((case.occurrences, case.pass_streak), (1, 1));
    }

    #[test]
    fn duplicate_failures_in_one_batch_count_once_per_run() {
        let mut suite = CurriculumSuite::default();
        let first = failure("first");
        let mut pending = first.clone();
        pending.verified = false;
        let touched = suite.ingest_evidence(&[pending, first.clone(), first, failure("second")]);
        assert_eq!(touched.len(), 1);
        assert_eq!(suite.cases()[0].occurrences, 2);
        assert_eq!(suite.processed_order.len(), 2);
    }

    /// A suite serialized before `processed_order` existed loads with a full
    /// `processed_runs` set but an empty eviction queue. The next processed run
    /// must stay replay-protected even though the set is already at the cap:
    /// legacy IDs are queued first and evicted before any newly appended run.
    #[test]
    fn orderless_suite_evicts_legacy_ids_before_new_runs() {
        let mut suite = CurriculumSuite::default();
        for i in 0..MAX_PROCESSED_RUNS {
            suite.processed_runs.insert(format!("z{i:06}"));
        }
        assert!(suite.processed_order.is_empty());
        assert_eq!(suite.processed_runs.len(), MAX_PROCESSED_RUNS);

        let fresh = failure("a-fresh");
        let touched = suite.ingest_evidence(std::slice::from_ref(&fresh));
        assert_eq!(touched.len(), 1, "new run must still be ingested");
        let id = touched[0].clone();

        // The new run was just processed; eviction must have removed a legacy
        // ID instead, leaving the new run in the replay-protection set.
        assert!(
            suite.processed_runs.contains("a-fresh"),
            "new run was evicted in the same call it was ingested"
        );
        assert!(
            !suite.processed_runs.contains("z000000"),
            "a legacy ID should be evicted first, not the new run"
        );
        assert_eq!(suite.processed_runs.len(), MAX_PROCESSED_RUNS);

        // A replay is detected: occurrences do not increase and the earned pass
        // streak is preserved.
        assert!(suite.record_pass(&id));
        suite.ingest_evidence(std::slice::from_ref(&fresh));
        let case = suite.cases().iter().find(|c| c.id == id).unwrap();
        assert_eq!(case.occurrences, 1, "replay recounted the new run");
        assert_eq!(case.pass_streak, 1, "replay cleared the pass streak");
    }
}
