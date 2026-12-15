//! Structured, secret-free execution evidence and deterministic failure-mode attribution.
//! Captures verified execution outcomes without storing transcripts, secrets, or raw prompts.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::strategy::{ExecutionMode, StrategyEdit, StrategyRule};

const MAX_EVIDENCE_ITEMS: usize = 256;
const MAX_PATTERNS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunOutcome {
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
    ApprovalDenied,
    RecursionBlocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FailureClass {
    ToolError,
    MissingSkill,
    WrongRoute,
    Timeout,
    ApprovalDenied,
    OutputRegression,
    RecursionBlocked,
    Unknown,
}

/// Secret-free summary of one executed run or subagent attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionEvidence {
    pub run_id: String,
    pub agent_id: String,
    pub mode: ExecutionMode,
    pub intent_tag: String,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    pub outcome: RunOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<FailureClass>,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default = "default_iterations")]
    pub iterations: u8,
    #[serde(default)]
    pub tool_calls: u32,
    /// True only when verified by an independent check or explicit human/test confirmation.
    #[serde(default)]
    pub verified: bool,
}

fn default_iterations() -> u8 {
    1
}

/// Classify a verified run into one failure class.
///
/// Policy-stop outcomes (approval denial, recursion guard) take precedence over
/// any explicit class so evolution never proposes a retry that would widen
/// permissions or bypass an anti-recursion guard. Ordinary failures keep their
/// explicit class when present.
pub fn classify_failure(item: &ExecutionEvidence) -> FailureClass {
    match item.outcome {
        RunOutcome::ApprovalDenied => FailureClass::ApprovalDenied,
        RunOutcome::RecursionBlocked => FailureClass::RecursionBlocked,
        _ => item.failure_class.unwrap_or(match item.outcome {
            RunOutcome::TimedOut => FailureClass::Timeout,
            _ => FailureClass::Unknown,
        }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SuggestedAction {
    SwitchAgent {
        agent_id: String,
    },
    EnableSkill {
        skill_id: String,
    },
    SwitchMode {
        mode: ExecutionMode,
        max_iterations: u8,
    },
    AddRegressionCase,
    ReviewPolicyOrBudget,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailurePattern {
    pub failure_class: FailureClass,
    pub intent_tag: String,
    pub occurrences: usize,
    pub affected_agents: Vec<String>,
    pub sample_run_ids: Vec<String>,
    pub suggested_action: SuggestedAction,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosisReport {
    pub total_evidence: usize,
    pub verified_failures: usize,
    pub verified_successes: usize,
    pub patterns: Vec<FailurePattern>,
    pub proposed_edits: Vec<StrategyEdit>,
}

/// Deterministically cluster verified failures and synthesize candidate `StrategyEdit`
/// proposals only when contrastive verified successes (or safe retry escalation) support them.
pub fn diagnose(evidence: &[ExecutionEvidence]) -> DiagnosisReport {
    let slice = if evidence.len() > MAX_EVIDENCE_ITEMS {
        &evidence[evidence.len() - MAX_EVIDENCE_ITEMS..]
    } else {
        evidence
    };

    let mut verified_failures = 0usize;
    let mut verified_successes = 0usize;

    // Track verified successes by intent_tag to find proven winning agent/skill/mode.
    let mut successes_by_intent: BTreeMap<String, Vec<&ExecutionEvidence>> = BTreeMap::new();
    // Group verified failures by (intent_tag, failure_class).
    let mut failure_groups: BTreeMap<(String, FailureClass), Vec<&ExecutionEvidence>> =
        BTreeMap::new();

    for item in slice {
        if !item.verified {
            continue;
        }
        let tag = item.intent_tag.trim().to_lowercase();
        if tag.len() < 2 || tag.len() > 96 {
            continue;
        }
        if item.outcome == RunOutcome::Succeeded {
            verified_successes += 1;
            successes_by_intent.entry(tag).or_default().push(item);
        } else {
            verified_failures += 1;
            let class = classify_failure(item);
            failure_groups.entry((tag, class)).or_default().push(item);
        }
    }

    let mut patterns = Vec::new();
    let mut by_trigger: BTreeMap<String, (u8, StrategyRule)> = BTreeMap::new();

    for ((intent_tag, failure_class), rows) in failure_groups {
        let affected_agents: Vec<String> = rows
            .iter()
            .map(|r| r.agent_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let sample_run_ids: Vec<String> = rows.iter().take(5).map(|r| r.run_id.clone()).collect();

        let winning = successes_by_intent
            .get(&intent_tag)
            .and_then(|wins| best_contrast(wins, &affected_agents));

        let suggested_action = match failure_class {
            FailureClass::ApprovalDenied | FailureClass::RecursionBlocked => {
                // Evolution must NEVER widen permissions or disable anti-recursion guards.
                SuggestedAction::ReviewPolicyOrBudget
            }
            FailureClass::WrongRoute => {
                if let Some((best_agent, _, _)) = &winning {
                    if !affected_agents.contains(best_agent) {
                        SuggestedAction::SwitchAgent {
                            agent_id: best_agent.clone(),
                        }
                    } else {
                        SuggestedAction::AddRegressionCase
                    }
                } else {
                    SuggestedAction::AddRegressionCase
                }
            }
            FailureClass::MissingSkill => {
                if let Some((_, Some(skill), _)) = &winning {
                    SuggestedAction::EnableSkill {
                        skill_id: skill.clone(),
                    }
                } else {
                    SuggestedAction::AddRegressionCase
                }
            }
            FailureClass::ToolError | FailureClass::OutputRegression => {
                if let Some((_, Some(skill), _)) = &winning {
                    SuggestedAction::EnableSkill {
                        skill_id: skill.clone(),
                    }
                } else if rows.iter().all(|r| r.mode != ExecutionMode::Hyra) {
                    SuggestedAction::SwitchMode {
                        mode: ExecutionMode::Hyra,
                        max_iterations: 3,
                    }
                } else {
                    SuggestedAction::AddRegressionCase
                }
            }
            FailureClass::Timeout => SuggestedAction::SwitchMode {
                mode: ExecutionMode::Fast,
                max_iterations: 1,
            },
            FailureClass::Unknown => SuggestedAction::AddRegressionCase,
        };

        // Synthesize a typed, safe StrategyEdit whenever actionable and valid.
        // Deduplicate & merge by normalized trigger so a single intent_tag with multiple
        // failure classes never emits conflicting duplicate-trigger rules.
        let rule_id = stable_rule_id(&intent_tag, failure_class);
        let (priority, candidate_rule) = match &suggested_action {
            SuggestedAction::SwitchAgent { agent_id } => (
                3u8,
                Some(StrategyRule {
                    id: rule_id,
                    trigger: intent_tag.clone(),
                    preferred_agent: Some(agent_id.clone()),
                    preferred_mode: winning.as_ref().map(|(_, _, m)| *m),
                    skill_ids: winning
                        .as_ref()
                        .and_then(|(_, s, _)| s.clone())
                        .into_iter()
                        .collect(),
                    max_iterations: None,
                    verification_hint: Some("verified-route-contrast".into()),
                }),
            ),
            SuggestedAction::EnableSkill { skill_id } => (
                2u8,
                Some(StrategyRule {
                    id: rule_id,
                    trigger: intent_tag.clone(),
                    preferred_agent: None,
                    preferred_mode: None,
                    skill_ids: vec![skill_id.clone()],
                    max_iterations: None,
                    verification_hint: Some("verified-skill-contrast".into()),
                }),
            ),
            SuggestedAction::SwitchMode {
                mode,
                max_iterations,
            } => (
                1u8,
                Some(StrategyRule {
                    id: rule_id,
                    trigger: intent_tag.clone(),
                    preferred_agent: None,
                    preferred_mode: Some(*mode),
                    skill_ids: Vec::new(),
                    max_iterations: Some(*max_iterations),
                    verification_hint: Some("verified-mode-escalation".into()),
                }),
            ),
            SuggestedAction::AddRegressionCase | SuggestedAction::ReviewPolicyOrBudget => (0u8, None),
        };
        if let Some(rule) = candidate_rule {
            if let Ok(normalized) = rule.validate() {
                let key = normalized.trigger.clone();
                match by_trigger.get_mut(&key) {
                    None => {
                        by_trigger.insert(key, (priority, normalized));
                    }
                    Some((existing_prio, existing_rule)) => {
                        if priority > *existing_prio {
                            let mut merged = normalized;
                            if merged.preferred_mode.is_none() {
                                if let Some(mode) = existing_rule.preferred_mode {
                                    merged.preferred_mode = Some(mode);
                                    // Adopting a compatible mode must carry its
                                    // cap with it (e.g. Fast/max_iterations=1),
                                    // otherwise the timeout recommendation is
                                    // silently dropped from the merged edit.
                                    if merged.max_iterations.is_none() {
                                        merged.max_iterations = existing_rule.max_iterations;
                                    }
                                }
                            }
                            for sk in &existing_rule.skill_ids {
                                if !merged.skill_ids.contains(sk) {
                                    merged.skill_ids.push(sk.clone());
                                }
                            }
                            if let Ok(valid) = merged.validate() {
                                *existing_prio = priority;
                                *existing_rule = valid;
                            }
                        } else {
                            let mut merged = existing_rule.clone();
                            if merged.preferred_agent.is_none() {
                                merged.preferred_agent = normalized.preferred_agent;
                            }
                            if merged.preferred_mode.is_none() {
                                if let Some(mode) = normalized.preferred_mode {
                                    merged.preferred_mode = Some(mode);
                                    // Adopting a compatible mode must carry its
                                    // cap with it (e.g. Fast/max_iterations=1).
                                    if merged.max_iterations.is_none() {
                                        merged.max_iterations = normalized.max_iterations;
                                    }
                                }
                            }
                            for sk in &normalized.skill_ids {
                                if !merged.skill_ids.contains(sk) {
                                    merged.skill_ids.push(sk.clone());
                                }
                            }
                            if let Ok(valid) = merged.validate() {
                                *existing_rule = valid;
                            }
                        }
                    }
                }
            }
        }

        patterns.push(FailurePattern {
            failure_class,
            intent_tag,
            occurrences: rows.len(),
            affected_agents,
            sample_run_ids,
            suggested_action,
        });
    }

    patterns.sort_by(|a, b| {
        b.occurrences
            .cmp(&a.occurrences)
            .then_with(|| a.intent_tag.cmp(&b.intent_tag))
            .then_with(|| a.failure_class.cmp(&b.failure_class))
    });
    let mut proposed_edits: Vec<StrategyEdit> = by_trigger
        .into_values()
        .map(|(_, rule)| StrategyEdit::Add(rule))
        .collect();
    patterns.truncate(MAX_PATTERNS);
    proposed_edits.truncate(MAX_PATTERNS);

    DiagnosisReport {
        total_evidence: slice.len(),
        verified_failures,
        verified_successes,
        patterns,
        proposed_edits,
    }
}

fn best_contrast(
    wins: &[&ExecutionEvidence],
    failed_agents: &[String],
) -> Option<(String, Option<String>, ExecutionMode)> {
    // Count verified wins per (agent_id, primary_skill, mode), preferring non-failed agents.
    let mut tally: BTreeMap<(bool, String, Option<String>, ExecutionMode), usize> = BTreeMap::new();
    for win in wins {
        let is_different = !failed_agents.contains(&win.agent_id);
        let primary_skill = win.skill_ids.first().cloned();
        *tally
            .entry((is_different, win.agent_id.clone(), primary_skill, win.mode))
            .or_insert(0) += 1;
    }
    tally
        .into_iter()
        .max_by(|(k1, c1), (k2, c2)| {
            k1.0.cmp(&k2.0)
                .then_with(|| c1.cmp(c2))
                .then_with(|| k2.1.cmp(&k1.1))
        })
        .map(|((_, agent, skill, mode), _)| (agent, skill, mode))
}

fn stable_rule_id(intent_tag: &str, class: FailureClass) -> String {
    let prefix = match class {
        FailureClass::ToolError => "tool",
        FailureClass::MissingSkill => "skill",
        FailureClass::WrongRoute => "route",
        FailureClass::Timeout => "timeout",
        FailureClass::ApprovalDenied => "approval",
        FailureClass::OutputRegression => "regress",
        FailureClass::RecursionBlocked => "recurse",
        FailureClass::Unknown => "unknown",
    };
    let mut slug = String::new();
    for ch in intent_tag.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
        } else if (ch == ' ' || ch == '-' || ch == '_') && !slug.ends_with('-') {
            slug.push('-');
        }
        if slug.len() >= 20 {
            break;
        }
    }
    let slug = slug.trim_matches('-');
    // Always append a stable suffix derived from the full normalized intent so
    // distinct intents that share a readable prefix (e.g. "maya rig" vs
    // "maya-rig") never collapse to the same rule ID. Keep the slug short so
    // the result stays within the 48-byte rule ID limit.
    let mut h: u64 = 0xcbf29ce484222325;
    for b in intent_tag.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    let suffix = format!("{:010x}", h & 0x00ff_ffff_ffff);
    if slug.is_empty() {
        format!("strat-{prefix}-{suffix}")
    } else {
        format!("strat-{prefix}-{slug}-{suffix}")
    }
}
