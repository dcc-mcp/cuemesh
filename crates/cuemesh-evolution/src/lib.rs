//! Bounded, offline policy search and continuous self-improvement algorithms
//! (ACE playbooks, GEPA Pareto search, RRSI rapid screening, OPRO trajectory optimization,
//! DarwinX fresh-sample re-verification, failure diagnosis, and failure-driven Curriculum).
//!
//! No storage, network, tools, or model access inside this crate.

pub mod curriculum;
pub mod darwinx;
pub mod diagnosis;
pub mod opro;
mod playbook;
pub mod rrsi;
mod search;
pub mod strategy;

pub use curriculum::{CurriculumCase, CurriculumSplits, CurriculumSuite, Difficulty};
pub use darwinx::{verify_fresh, DarwinXConfig, DarwinXError, DarwinXReport, DarwinXVerdict};
pub use diagnosis::{
    classify_failure, diagnose, DiagnosisReport, ExecutionEvidence, FailureClass, FailurePattern,
    RunOutcome, SuggestedAction,
};
pub use opro::{
    comparison_bps, InstructionCandidate, InvalidCandidate, OproConfig, OproEntry, OproStepResult,
    OproTrajectory, OproVerdict,
};
pub use playbook::{shared_phrase, Edit, InvalidEdit, Playbook, Rule};
pub use rrsi::{
    screen_candidates, CandidateEvaluator, RrsiConfig, RrsiError, ScreenedCandidate,
    ScreeningDisposition, ScreeningReport, StageSummary,
};
pub use search::{
    refine, Budget, Comparison, Decision, Evaluator, Outcome, Proposal, Rank, Report, Round,
    Sample, Score, SearchError, Status,
};
pub use strategy::{
    refine_strategy, ExecutionMode, ExecutionPlaybook, InvalidStrategy, StrategyEdit,
    StrategyEvaluator, StrategyReport, StrategyRule,
};
