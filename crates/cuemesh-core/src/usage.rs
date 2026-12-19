//! Accounting metadata is local to the account. The legacy sync payload carries
//! the counters only. In particular a remote reporter cannot mint gateway traffic.
use super::UsageRecord;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Measurement {
    pub tokens: &'static str,
    pub cost_known: bool,
}

#[derive(Debug, Clone, Default)]
pub struct AttemptMeta {
    pub app: String,
    pub tenant: String,
    pub workspace: String,
    pub source: String,
    pub route: String,
    pub service: String,
    pub model: String,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub agent_id: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct UsageDetails {
    pub app: String,
    pub tenant: String,
    pub workspace: String,
    pub route: String,
    pub service: String,
    pub run_id: Option<String>,
    pub origin: String,
    pub outcome: String,
    pub latency_ms: Option<i64>,
    pub token_basis: String,
    pub cost_known: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageEntry {
    #[serde(flatten)]
    pub record: UsageRecord,
    #[serde(flatten)]
    pub details: UsageDetails,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageGroup {
    Agent,
    Provider,
    Model,
    Source,
    App,
    Tenant,
    Workspace,
    Route,
    Service,
    Outcome,
    Origin,
    TokenBasis,
    Session,
    Run,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageBucket {
    Minute,
    Hour,
    Day,
}

#[derive(Debug, Clone, Default)]
pub struct UsageFilter {
    pub agent_id: Option<String>,
    pub source: Option<String>,
    pub app: Option<String>,
    pub tenant: Option<String>,
    pub workspace: Option<String>,
    pub route: Option<String>,
    pub service: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub origin: Option<String>,
    pub outcome: Option<String>,
    pub token_basis: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub from: Option<String>,
    pub until: Option<String>,
    pub group_by: Option<UsageGroup>,
    pub bucket: Option<UsageBucket>,
    pub before: Option<(String, String)>,
    pub after_group: Option<String>,
    pub limit: usize,
    pub skip_summary: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct UsageTotals {
    pub requests: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub input_bytes: i64,
    pub output_bytes: i64,
    pub total_bytes: i64,
    pub cost_micros: i64,
    pub cost_known_requests: i64,
    pub latency_ms: i64,
    pub timed_requests: i64,
    pub errors: i64,
    pub cancelled: i64,
}

#[derive(Debug)]
pub struct UsagePage {
    pub records: Vec<UsageEntry>,
    pub summary: Option<UsageTotals>,
    pub groups: std::collections::BTreeMap<String, UsageTotals>,
    pub next: Option<(String, String)>,
    pub next_group: Option<String>,
}
