//! Gear OPRO (Optimization by PROmpting): score-history-guided iterative candidate optimization.
//!
//! Tracks evaluated instruction/template candidates ordered in ascending score
//! (lowest -> highest) so the strongest exemplars sit closest to the generation
//! boundary, enforces strict non-privilege & length guards, and gates acceptance
//! on strict non-regressing improvement.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

use crate::strategy::{contains_forbidden_directive, valid_id};
use crate::Comparison;

const MAX_HISTORY: usize = 32;
const MAX_GUIDANCE_LEN: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstructionCandidate {
    pub id: String,
    pub label: String,
    pub guidance: String,
}

#[derive(Debug, Error)]
#[error("invalid or unsafe instruction candidate")]
pub struct InvalidCandidate;

impl InstructionCandidate {
    pub fn validate(&self) -> Result<Self, InvalidCandidate> {
        if !valid_id(&self.id, 48) {
            return Err(InvalidCandidate);
        }
        let label = self.label.trim();
        let guidance = self.guidance.trim();
        if label.is_empty()
            || label.len() > 96
            || label.chars().any(char::is_control)
            || guidance.len() < 8
            || guidance.len() > MAX_GUIDANCE_LEN
            || guidance
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
            || contains_forbidden_directive(guidance)
            || contains_forbidden_directive(label)
        {
            return Err(InvalidCandidate);
        }
        Ok(Self {
            id: self.id.clone(),
            label: label.to_owned(),
            guidance: guidance.to_owned(),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OproEntry {
    pub candidate: InstructionCandidate,
    /// Normalized quality score in basis points (`0..=10000`, where `10000 = 100.00%`).
    pub score_bps: u32,
    pub training: Comparison,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdout: Option<Comparison>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_summary: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct OproConfig {
    pub max_history: usize,
    pub top_k_context: usize,
    /// Minimum basis-point gain over the current best candidate required to accept.
    pub min_improvement_bps: u32,
}

impl Default for OproConfig {
    fn default() -> Self {
        Self {
            max_history: MAX_HISTORY,
            top_k_context: 8,
            min_improvement_bps: 100,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OproVerdict {
    Accepted,
    RejectedRegression,
    RejectedInsufficientGain,
    RejectedDuplicate,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OproStepResult {
    pub verdict: OproVerdict,
    pub candidate_id: String,
    pub score_bps: u32,
    pub best_score_bps: u32,
    pub delta_bps: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OproTrajectory {
    #[serde(default)]
    entries: Vec<OproEntry>,
}

impl OproTrajectory {
    pub fn entries(&self) -> &[OproEntry] {
        &self.entries
    }

    pub fn best(&self) -> Option<&OproEntry> {
        self.entries.iter().max_by(|a, b| {
            a.score_bps
                .cmp(&b.score_bps)
                .then_with(|| b.candidate.id.cmp(&a.candidate.id))
        })
    }

    /// Record an evaluated candidate into the OPRO trajectory, keeping entries sorted
    /// ascending by `score_bps` (so best exemplars appear last in the meta-prompt).
    pub fn record(
        &mut self,
        candidate: InstructionCandidate,
        training: Comparison,
        holdout: Option<Comparison>,
        failure_summary: Option<String>,
        config: &OproConfig,
    ) -> Result<OproStepResult, InvalidCandidate> {
        let candidate = candidate.validate()?;
        let failure_summary =
            failure_summary.map(|s| s.trim().chars().take(160).collect::<String>());
        if self
            .entries
            .iter()
            .any(|e| e.candidate.id == candidate.id || e.candidate.guidance == candidate.guidance)
        {
            let best_score_bps = self.best().map_or(0, |b| b.score_bps);
            return Ok(OproStepResult {
                verdict: OproVerdict::RejectedDuplicate,
                candidate_id: candidate.id,
                score_bps: 0,
                best_score_bps,
                delta_bps: 0,
            });
        }

        let effective = holdout.as_ref().unwrap_or(&training);
        let score_bps = comparison_bps(effective);
        let prev_best = self.best().map_or(0, |b| b.score_bps);
        let delta_bps = i64::from(score_bps) - i64::from(prev_best);

        let regressed =
            training.regressions > 0 || holdout.as_ref().is_some_and(|h| h.regressions > 0);
        // An empty trajectory let the first valid candidate seed the search;
        // afterwards acceptance requires a strict gain that also meets the
        // configured minimum, so a tied candidate with min=0 is not accepted.
        let improved = score_bps > prev_best
            && score_bps.saturating_sub(prev_best) >= config.min_improvement_bps;
        let verdict = if regressed {
            OproVerdict::RejectedRegression
        } else if self.entries.is_empty() || improved {
            OproVerdict::Accepted
        } else {
            OproVerdict::RejectedInsufficientGain
        };

        let candidate_id = candidate.id.clone();
        // Only accepted candidates enter the trajectory. Rejected candidates
        // must not become the reported best, appear in proposal context, or
        // raise the threshold for later candidates.
        if verdict == OproVerdict::Accepted {
            self.entries.push(OproEntry {
                candidate,
                score_bps,
                training,
                holdout,
                failure_summary,
            });
            // Sort ascending by score_bps (OPRO invariant: best examples appear last).
            self.entries.sort_by(|a, b| {
                a.score_bps
                    .cmp(&b.score_bps)
                    .then_with(|| a.candidate.id.cmp(&b.candidate.id))
            });
            let cap = config.max_history.clamp(1, MAX_HISTORY);
            if self.entries.len() > cap {
                let drain = self.entries.len() - cap;
                self.entries.drain(0..drain);
            }
        }

        // A rejected candidate never enters the trajectory. If no accepted
        // history exists, report the empty-history baseline of 0 rather than
        // the rejected candidate's score (which would sit beside "best": null).
        let best_score_bps = self.best().map_or(0, |b| b.score_bps);
        Ok(OproStepResult {
            verdict,
            candidate_id,
            score_bps,
            best_score_bps,
            delta_bps,
        })
    }

    /// Render the top-K score-ordered history slice for external or local candidate proposal.
    pub fn render_history_context(&self, top_k: usize) -> String {
        let k = top_k.clamp(1, MAX_HISTORY);
        let slice = if self.entries.len() > k {
            &self.entries[self.entries.len() - k..]
        } else {
            &self.entries[..]
        };
        let mut lines = Vec::with_capacity(slice.len() + 1);
        lines.push("OPRO score-ordered candidate history (ascending):".to_string());
        let mut seen = BTreeSet::new();
        for entry in slice {
            if !seen.insert(&entry.candidate.id) {
                continue;
            }
            let pct = f64::from(entry.score_bps) / 100.0;
            let note = entry
                .failure_summary
                .as_deref()
                .map(|s| format!(" | note: {s}"))
                .unwrap_or_default();
            lines.push(format!(
                "- [{pct:.2}%] {} ({}): {}{}",
                entry.candidate.id, entry.candidate.label, entry.candidate.guidance, note
            ));
        }
        lines.join("\n")
    }
}

/// Composite quality score in basis points (`0..=10000`): 70% top1 accuracy + 30% top5 accuracy.
pub fn comparison_bps(comp: &Comparison) -> u32 {
    if comp.total == 0 {
        return 0;
    }
    // Use wide intermediates: a large but valid count on a 64-bit target can
    // otherwise overflow u64 multiplication before the final clamp.
    let total = comp.total as u128;
    let top1 = (comp.after.top1 as u128 * 7000) / total;
    let top5 = (comp.after.top5 as u128 * 3000) / total;
    (top1 + top5).min(10_000) as u32
}
