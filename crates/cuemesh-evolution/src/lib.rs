//! Bounded, offline policy search. No storage, network, tools or model access.

mod playbook;
mod search;

pub use playbook::{shared_phrase, Edit, InvalidEdit, Playbook, Rule};
pub use search::{
    refine, Budget, Comparison, Decision, Evaluator, Outcome, Proposal, Rank, Report, Round,
    Sample, Score, SearchError, Status,
};
