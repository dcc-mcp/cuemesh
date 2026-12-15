//! Unified Gear evolution runtime for CueMesh Super Agent orchestration.
//!
//! Completes the full Gear algorithm suite alongside `context_recall::evolution`:
//! - **Execution Evidence & Diagnosis** (`diagnose`): secret-free failure attribution -> typed `StrategyEdit` proposals
//! - **ExecutionPlaybook** (`refine_strategy`): GEPA Pareto-frontier search + CAS revision + digest-bound promote + rollback
//! - **DarwinX** (`verify_fresh`): fresh-sample anti-overfit re-verification gate (zero leakage)
//! - **Curriculum** (`CurriculumSuite`): failure-driven regression & practice case synthesis with disjoint train/holdout/fresh splits
//! - **OPRO** (`OproTrajectory`): score-ordered ascending instruction/checklist optimization with safety guardrails
//! - **RRSI** (`screen_candidates`): rapid early-pruning screening with small-suite exact comparison fallback
//!
//! Strict safety invariants:
//! - Account-scoped via `accounts::ScopedState` (ADR 0008).
//! - Separates Execution Experience from User Memory and Security Policy.
//! - Live Super Agent routing reads ONLY explicitly promoted revisions; unreviewed runs never mutate live behavior.

use crate::accounts::{self, ScopedState};
use crate::{inbox, now, AppState, ServerError};
use axum::extract::{DefaultBodyLimit, Path, Query};
use axum::http::{header, HeaderMap};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use cuemesh_core::platform::{AuditOutcome, Principal};
use cuemesh_evolution::{
    diagnose, refine_strategy, screen_candidates, verify_fresh, Budget, CandidateEvaluator,
    Comparison, CurriculumSuite, DarwinXConfig, DarwinXError, DarwinXReport, DarwinXVerdict,
    Decision, DiagnosisReport, ExecutionEvidence, ExecutionMode, ExecutionPlaybook,
    InstructionCandidate, OproConfig, OproTrajectory, Playbook, Rank, RrsiConfig, Sample,
    StrategyEdit, StrategyEvaluator, StrategyReport, StrategyRule,
};
use cuemesh_persist::PersistError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const STRATEGIES_KEY: &str = "evolution-engine:v1:strategies";
const EVIDENCE_KEY: &str = "evolution-engine:v1:evidence";
const CURRICULUM_KEY: &str = "evolution-engine:v1:curriculum";
const OPRO_KEY: &str = "evolution-engine:v1:opro";
const HISTORY_LIMIT: usize = 8;
const MAX_STORED_EVIDENCE: usize = 256;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/evolution/evidence", get(list_evidence).post(post_evidence))
        .route("/api/v1/evolution/diagnose", post(post_diagnose))
        .route("/api/v1/evolution/strategies", get(get_strategies))
        .route(
            "/api/v1/evolution/strategies/evaluate",
            post(evaluate_strategies),
        )
        .route(
            "/api/v1/evolution/strategies/promote",
            post(promote_strategies),
        )
        .route(
            "/api/v1/evolution/strategies/rollback",
            post(rollback_strategies),
        )
        .route(
            "/api/v1/evolution/strategies/suggest",
            post(suggest_strategy),
        )
        .route("/api/v1/evolution/curriculum", get(get_curriculum))
        .route(
            "/api/v1/evolution/curriculum/ingest",
            post(ingest_curriculum),
        )
        .route(
            "/api/v1/evolution/curriculum/{id}/pass",
            post(record_curriculum_pass),
        )
        .route("/api/v1/evolution/opro", get(get_opro))
        .route("/api/v1/evolution/opro/record", post(record_opro))
        .route("/api/v1/evolution/rrsi/screen", post(screen_rrsi))
        .route("/api/v1/evolution/darwinx/verify", post(verify_darwinx))
        .layer(DefaultBodyLimit::max(256 * 1024))
}

fn require_write(principal: Option<&Principal>) -> Result<Principal, ServerError> {
    let p = principal.cloned().ok_or(ServerError::Unauthorized)?;
    if !p
        .scopes
        .iter()
        .any(|s| matches!(s.as_str(), "*" | "account:write"))
    {
        return Err(ServerError::Forbidden);
    }
    Ok(p)
}

fn private_revision_response(revision: i64, value: Value) -> Response {
    let mut output = inbox::revision_response(revision, value);
    output.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, no-store"),
    );
    output
}

// ---------------------------------------------------------------------------
// Persisted envelopes
// ---------------------------------------------------------------------------

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EvidenceStore {
    #[serde(default)]
    items: Vec<ExecutionEvidence>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StrategyVersion {
    revision: i64,
    created_at: String,
    playbook: ExecutionPlaybook,
    #[serde(flatten)]
    source: StrategySource,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
enum StrategySource {
    Promote {
        digest: String,
        training: Comparison,
        holdout: Comparison,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fresh_verified: Option<bool>,
    },
    Rollback {
        from: i64,
    },
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StrategyHistory {
    #[serde(default)]
    versions: Vec<StrategyVersion>,
}

impl StrategyHistory {
    fn current(&self) -> ExecutionPlaybook {
        self.versions
            .first()
            .map(|v| v.playbook.clone())
            .unwrap_or_default()
    }
}

async fn load_strategy_history(state: &AppState) -> Result<(i64, StrategyHistory), ServerError> {
    let (revision, data) = state.store.settings(STRATEGIES_KEY).await?;
    let history: StrategyHistory = if data.is_null() || data == json!({}) {
        StrategyHistory::default()
    } else {
        serde_json::from_value(data)?
    };
    Ok((revision, history))
}

async fn load_evidence_store(state: &AppState) -> Result<(i64, EvidenceStore), ServerError> {
    let (revision, data) = state.store.settings(EVIDENCE_KEY).await?;
    let store: EvidenceStore = if data.is_null() || data == json!({}) {
        EvidenceStore::default()
    } else {
        serde_json::from_value(data)?
    };
    Ok((revision, store))
}

async fn load_curriculum_suite(state: &AppState) -> Result<(i64, CurriculumSuite), ServerError> {
    let (revision, data) = state.store.settings(CURRICULUM_KEY).await?;
    let suite: CurriculumSuite = if data.is_null() || data == json!({}) {
        CurriculumSuite::default()
    } else {
        serde_json::from_value(data)?
    };
    Ok((revision, suite))
}

async fn load_opro_trajectory(state: &AppState) -> Result<(i64, OproTrajectory), ServerError> {
    let (revision, data) = state.store.settings(OPRO_KEY).await?;
    let trajectory: OproTrajectory = if data.is_null() || data == json!({}) {
        OproTrajectory::default()
    } else {
        serde_json::from_value(data)?
    };
    Ok((revision, trajectory))
}

// ---------------------------------------------------------------------------
// Internal helpers consumed by SuperAgent orchestration & MCP discovery
// ---------------------------------------------------------------------------

pub(crate) async fn active_strategy_playbook(
    state: &AppState,
) -> Result<(i64, ExecutionPlaybook), ServerError> {
    let (rev, hist) = load_strategy_history(state).await?;
    Ok((rev, hist.current()))
}

#[allow(dead_code)]
pub(crate) async fn match_active_strategy(
    state: &AppState,
    prompt: &str,
) -> Result<Option<(i64, StrategyRule)>, ServerError> {
    let (rev, book) = active_strategy_playbook(state).await?;
    Ok(book.match_intent(prompt).cloned().map(|rule| (rev, rule)))
}

pub(crate) async fn record_evidence_internal(
    state: &AppState,
    item: ExecutionEvidence,
) -> Result<(), ServerError> {
    validate_evidence(&item)?;
    for _ in 0..5 {
        let (rev, mut store) = load_evidence_store(state).await?;
        // A retry after a curriculum-ingestion conflict must not append the
        // same event twice. Key idempotency on the verified run identity.
        if let Some(existing) = store.items.iter_mut().find(|e| e.run_id == item.run_id) {
            // A later verified submission for the same run must update the
            // stored record, otherwise the audit entry and curriculum input
            // disagree with evidence (the stored copy stays unverified and is
            // skipped by diagnosis). Identical retries remain idempotent; any
            // other conflicting payload is rejected.
            if *existing == item {
                return Ok(());
            }
            if existing.verified != item.verified
                && same_evidence_payload(existing, &item)
            {
                if item.verified {
                    let mut updated = item.clone();
                    std::mem::swap(existing, &mut updated);
                    match state
                        .store
                        .merge_settings(EVIDENCE_KEY, rev, serde_json::to_value(&store)?)
                        .await
                    {
                        Ok(_) => return Ok(()),
                        Err(PersistError::StaleRevision) => continue,
                        Err(err) => return Err(err.into()),
                    }
                }
                // A downgrade from verified to unverified is not allowed.
                return Err(ServerError::InvalidRequest(
                    "cannot downgrade verified execution evidence".into(),
                ));
            }
            return Err(ServerError::InvalidRequest(
                "conflicting execution evidence for the same run".into(),
            ));
        }
        store.items.push(item.clone());
        if store.items.len() > MAX_STORED_EVIDENCE {
            let drain = store.items.len() - MAX_STORED_EVIDENCE;
            store.items.drain(0..drain);
        }
        match state
            .store
            .merge_settings(EVIDENCE_KEY, rev, serde_json::to_value(&store)?)
            .await
        {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("evidence log updated concurrently; retry").into())
}

pub(crate) async fn ingest_curriculum_from_evidence(
    state: &AppState,
    items: &[ExecutionEvidence],
) -> Result<Vec<String>, ServerError> {
    if items.len() > CurriculumSuite::MAX_BATCH_SIZE {
        return Err(ServerError::InvalidRequest(format!(
            "at most {} curriculum entries per batch",
            CurriculumSuite::MAX_BATCH_SIZE
        )));
    }
    for _ in 0..5 {
        let (rev, mut suite) = load_curriculum_suite(state).await?;
        let before = suite.clone();
        let touched = suite.ingest_evidence(items);
        // Pruned cases may still advance the durable replay window.
        if suite == before {
            return Ok(Vec::new());
        }
        match state
            .store
            .merge_settings(CURRICULUM_KEY, rev, serde_json::to_value(&suite)?)
            .await
        {
            Ok(_) => return Ok(touched),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("curriculum updated concurrently; retry").into())
}

#[allow(dead_code)]
pub(crate) async fn summary_snapshot(state: &AppState) -> Value {
    let (strat_rev, strat_book) = active_strategy_playbook(state)
        .await
        .unwrap_or((0, ExecutionPlaybook::default()));
    let (_, evidence) = load_evidence_store(state)
        .await
        .unwrap_or((0, EvidenceStore::default()));
    let (_, curriculum) = load_curriculum_suite(state)
        .await
        .unwrap_or((0, CurriculumSuite::default()));
    let (_, opro) = load_opro_trajectory(state)
        .await
        .unwrap_or((0, OproTrajectory::default()));
    let splits = curriculum.split_for_verification();
    json!({
        "algorithms": ["ace", "gepa", "rrsi", "opro", "darwinx", "curriculum"],
        "strategyRevision": strat_rev,
        "activeStrategyRules": strat_book.rules().len(),
        "evidenceCount": evidence.items.len(),
        "curriculumCases": curriculum.cases().len(),
        "curriculumSplits": {
            "training": splits.training.len(),
            "holdout": splits.holdout.len(),
            "fresh": splits.fresh.len()
        },
        "oproEntries": opro.entries().len(),
        "oproBest": opro.best().map(|b| json!({
            "id": b.candidate.id,
            "label": b.candidate.label,
            "scoreBps": b.score_bps
        }))
    })
}

/// Trusted identifiers and tags may contain only ASCII alphanumerics and the
/// separators `-`, `_`, `.` and `/`. Raw free-form text (prompts, transcripts,
/// secrets) never qualifies, so evidence stays secret-free at rest.
fn valid_evidence_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
}

/// Compare every evidence field except `verified`. A later submission may only
/// flip `verified` for the same run; any change to the payload itself is a
/// conflicting record and must be rejected rather than silently replacing the
/// stored evidence.
fn same_evidence_payload(a: &ExecutionEvidence, b: &ExecutionEvidence) -> bool {
    a.run_id == b.run_id
        && a.agent_id == b.agent_id
        && a.mode == b.mode
        && a.intent_tag == b.intent_tag
        && a.skill_ids == b.skill_ids
        && a.outcome == b.outcome
        && a.failure_class == b.failure_class
        && a.duration_ms == b.duration_ms
        && a.iterations == b.iterations
        && a.tool_calls == b.tool_calls
}

fn validate_evidence(item: &ExecutionEvidence) -> Result<(), ServerError> {
    if item.run_id.len() > 96
        || item.agent_id.len() > 64
        || !(2..=96).contains(&item.intent_tag.trim().len())
        || item.intent_tag.len() > 96
        || item.skill_ids.len() > 8
        || !valid_evidence_token(item.run_id.trim())
        || !valid_evidence_token(item.agent_id.trim())
        || !valid_evidence_token(item.intent_tag.trim())
        || item
            .skill_ids
            .iter()
            .any(|s| !valid_evidence_token(s.trim()))
    {
        return Err(ServerError::InvalidRequest(
            "invalid execution evidence payload".into(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Evidence & Diagnosis handlers
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct EvidenceQuery {
    agent_id: Option<String>,
    intent_tag: Option<String>,
    verified_only: Option<bool>,
}

async fn list_evidence(
    ScopedState(state): ScopedState,
    Query(query): Query<EvidenceQuery>,
) -> Result<Json<Value>, ServerError> {
    let (rev, store) = load_evidence_store(&state).await?;
    let items: Vec<&ExecutionEvidence> = store
        .items
        .iter()
        .filter(|e| {
            query
                .agent_id
                .as_deref()
                .is_none_or(|a| e.agent_id == a)
                && query
                    .intent_tag
                    .as_deref()
                    .is_none_or(|t| e.intent_tag.eq_ignore_ascii_case(t))
                && (!query.verified_only.unwrap_or(false) || e.verified)
        })
        .collect();
    Ok(Json(json!({
        "revision": rev,
        "count": items.len(),
        "items": items
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PostEvidenceInput {
    evidence: ExecutionEvidence,
    #[serde(default)]
    ingest_curriculum: bool,
}

async fn post_evidence(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(input): Json<PostEvidenceInput>,
) -> Result<Json<Value>, ServerError> {
    let principal = require_write(principal.as_deref())?;
    validate_evidence(&input.evidence)?;
    record_evidence_internal(&state, input.evidence.clone()).await?;
    let curriculum_touched = if input.ingest_curriculum {
        ingest_curriculum_from_evidence(&state, std::slice::from_ref(&input.evidence)).await?
    } else {
        Vec::new()
    };
    accounts::record_audit(
        &state,
        &principal,
        "evolution.evidence.record",
        EVIDENCE_KEY,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("run_id".into(), json!(input.evidence.run_id)),
            ("verified".into(), json!(input.evidence.verified)),
        ]),
    )
    .await;
    Ok(Json(json!({
        "recorded": true,
        "curriculumTouched": curriculum_touched
    })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DiagnoseInput {
    /// Optional explicit evidence slice; when omitted, diagnoses stored account evidence.
    #[serde(default)]
    evidence: Option<Vec<ExecutionEvidence>>,
}

async fn post_diagnose(
    ScopedState(state): ScopedState,
    Json(input): Json<DiagnoseInput>,
) -> Result<Json<DiagnosisReport>, ServerError> {
    let items = match input.evidence {
        Some(list) => {
            for e in &list {
                validate_evidence(e)?;
            }
            list
        }
        None => load_evidence_store(&state).await?.1.items,
    };
    Ok(Json(diagnose(&items)))
}

// ---------------------------------------------------------------------------
// ExecutionPlaybook Strategy Evaluation (GEPA + optional DarwinX), Promote & Rollback
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StrategyCase {
    q: String,
    #[serde(default)]
    expected_agent: Option<String>,
    #[serde(default)]
    expected_mode: Option<ExecutionMode>,
    #[serde(default)]
    expected_skill: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StrategyExperiment {
    training: Vec<StrategyCase>,
    holdout: Vec<StrategyCase>,
    #[serde(default)]
    fresh: Vec<StrategyCase>,
    edits: Vec<StrategyEdit>,
    #[serde(default)]
    budget: Budget,
    #[serde(default)]
    darwinx: DarwinXConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StrategyReview {
    revision: i64,
    digest: String,
    report: StrategyReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    fresh_check: Option<FreshStrategyCheck>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FreshStrategyCheck {
    verdict: DarwinXVerdict,
    comparison: Comparison,
    generalization_gap_bps: u32,
}

struct CaseStrategyEvaluator<'a> {
    cases: &'a [StrategyCase],
}

impl StrategyEvaluator for CaseStrategyEvaluator<'_> {
    type Error = ServerError;

    async fn evaluate(
        &self,
        id: usize,
        rule: Option<&StrategyRule>,
    ) -> Result<Rank, Self::Error> {
        let case = &self.cases[id];
        Ok(score_strategy_case(case, rule))
    }
}

/// Stable case identity for overlap checks: lowercase, trim whitespace, and
/// strip leading/trailing punctuation so punctuation-only copies of the same
/// evaluated query cannot be split across training, holdout and fresh sets.
fn case_identity(query: &str) -> String {
    query
        .trim()
        .to_lowercase()
        .trim_matches(|c: char| !c.is_alphanumeric())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn score_strategy_case(case: &StrategyCase, rule: Option<&StrategyRule>) -> Rank {
    let Some(rule) = rule else {
        return Rank::Miss;
    };
    let mut checks = 0usize;
    let mut matched = 0usize;
    if let Some(exp_agent) = &case.expected_agent {
        checks += 1;
        if rule.preferred_agent.as_deref() == Some(exp_agent.as_str()) {
            matched += 1;
        }
    }
    if let Some(exp_mode) = case.expected_mode {
        checks += 1;
        if rule.preferred_mode == Some(exp_mode) {
            matched += 1;
        }
    }
    if let Some(exp_skill) = &case.expected_skill {
        checks += 1;
        if rule.skill_ids.iter().any(|s| s == exp_skill) {
            matched += 1;
        }
    }
    if checks == 0 {
        return Rank::Miss;
    }
    if matched == checks {
        Rank::First
    } else if matched > 0 {
        Rank::Top5
    } else {
        Rank::Miss
    }
}

async fn run_strategy_review(
    state: &AppState,
    revision: i64,
    base: &ExecutionPlaybook,
    experiment: &StrategyExperiment,
) -> Result<StrategyReview, ServerError> {
    if experiment.training.is_empty() || experiment.holdout.is_empty() {
        return Err(ServerError::InvalidRequest(
            "supply non-empty training and holdout strategy cases".into(),
        ));
    }
    // Enforce zero leakage across training, holdout, and fresh queries. Use a
    // normalized case identity that ignores trailing punctuation so variants
    // like "render image!" cannot masquerade as a distinct fresh case.
    let mut seen = BTreeSet::new();
    for row in experiment
        .training
        .iter()
        .chain(&experiment.holdout)
        .chain(&experiment.fresh)
    {
        let identity = case_identity(&row.q);
        if identity.is_empty() || row.q.len() > 256 || !seen.insert(identity) {
            return Err(ServerError::InvalidRequest(
                "strategy cases must be distinct, non-empty, and disjoint across splits".into(),
            ));
        }
    }

    let combined: Vec<StrategyCase> = experiment
        .training
        .iter()
        .chain(&experiment.holdout)
        .cloned()
        .collect();
    let samples: Vec<Sample<'_>> = experiment
        .training
        .iter()
        .map(|c| Sample::training(&c.q))
        .chain(experiment.holdout.iter().map(|c| Sample::holdout(&c.q)))
        .collect();
    let evaluator = CaseStrategyEvaluator { cases: &combined };
    let report = refine_strategy(base, &samples, &experiment.edits, experiment.budget, &evaluator)
        .await
        .map_err(|err| ServerError::InvalidRequest(err.to_string()))?;

    // Optional DarwinX fresh-split re-verification on disjoint fresh cases.
    let fresh_check = if !experiment.fresh.is_empty() && report.decision == Decision::Improved {
        let holdout = report.holdout.as_ref().expect("improved has holdout");
        let holdout_bps = cuemesh_evolution::comparison_bps(holdout);
        let mut before_ranks = Vec::with_capacity(experiment.fresh.len());
        let mut after_ranks = Vec::with_capacity(experiment.fresh.len());
        for row in &experiment.fresh {
            before_ranks.push(score_strategy_case(row, base.match_intent(&row.q)));
            after_ranks.push(score_strategy_case(
                row,
                report.candidate.match_intent(&row.q),
            ));
        }
        let mk_score = |ranks: &[Rank]| cuemesh_evolution::Score {
            top5: ranks.iter().filter(|&&r| r != Rank::Miss).count(),
            top1: ranks.iter().filter(|&&r| r == Rank::First).count(),
        };
        let regressions = before_ranks
            .iter()
            .zip(&after_ranks)
            .filter(|(b, a)| a < b)
            .count();
        let fresh_comp = Comparison {
            total: experiment.fresh.len(),
            before: mk_score(&before_ranks),
            after: mk_score(&after_ranks),
            regressions,
        };
        let fresh_bps = cuemesh_evolution::comparison_bps(&fresh_comp);
        let gap = holdout_bps.saturating_sub(fresh_bps);
        let verdict = if experiment.fresh.len() < experiment.darwinx.min_fresh_samples {
            DarwinXVerdict::InsufficientFreshSamples
        } else if regressions > experiment.darwinx.max_fresh_regressions {
            DarwinXVerdict::RegressedOnFresh
        } else if experiment.darwinx.require_fresh_gain && fresh_comp.after <= fresh_comp.before {
            DarwinXVerdict::NoFreshGain
        } else if gap > experiment.darwinx.max_generalization_gap_bps {
            DarwinXVerdict::OverfitRejected
        } else {
            DarwinXVerdict::Confirmed
        };
        Some(FreshStrategyCheck {
            verdict,
            comparison: fresh_comp,
            generalization_gap_bps: gap,
        })
    } else {
        None
    };

    let digest_payload = serde_json::to_vec(&(
        &state.account_id,
        STRATEGIES_KEY,
        revision,
        base,
        experiment,
        &report,
        &fresh_check,
    ))?;
    let digest = hex::encode(Sha256::digest(digest_payload));

    Ok(StrategyReview {
        revision,
        digest,
        report,
        fresh_check,
    })
}

async fn get_strategies(ScopedState(state): ScopedState) -> Result<Response, ServerError> {
    let (revision, history) = load_strategy_history(&state).await?;
    Ok(private_revision_response(
        revision,
        json!({
            "revision": revision,
            "playbook": history.current(),
            "versions": history.versions
        }),
    ))
}

async fn evaluate_strategies(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(experiment): Json<StrategyExperiment>,
) -> Result<Response, ServerError> {
    require_write(principal.as_deref())?;
    let (revision, history) = load_strategy_history(&state).await?;
    let review = run_strategy_review(&state, revision, &history.current(), &experiment).await?;
    Ok(private_revision_response(
        revision,
        serde_json::to_value(review)?,
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PromoteStrategyInput {
    digest: String,
    experiment: StrategyExperiment,
}

async fn promote_strategies(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Json(input): Json<PromoteStrategyInput>,
) -> Result<Response, ServerError> {
    let principal = require_write(principal.as_deref())?;
    let expected_rev = inbox::revision_header(&headers)?;
    let (revision, mut history) = load_strategy_history(&state).await?;
    if revision != expected_rev {
        return Err(PersistError::StaleRevision.into());
    }
    let review =
        run_strategy_review(&state, revision, &history.current(), &input.experiment).await?;
    let fresh_ok = review
        .fresh_check
        .as_ref()
        .is_none_or(|f| f.verdict == DarwinXVerdict::Confirmed);
    if review.digest != input.digest || review.report.decision != Decision::Improved || !fresh_ok {
        return Err(PersistError::Conflict(
            "strategy review changed, failed holdout, or failed DarwinX fresh verification",
        )
        .into());
    }

    let fresh_verified = review
        .fresh_check
        .as_ref()
        .map(|f| f.verdict == DarwinXVerdict::Confirmed);
    let source = StrategySource::Promote {
        digest: review.digest,
        training: review.report.training,
        holdout: review
            .report
            .holdout
            .ok_or(PersistError::Conflict("missing holdout evidence"))?,
        fresh_verified,
    };
    history.versions.insert(
        0,
        StrategyVersion {
            revision: revision + 1,
            created_at: now(),
            playbook: review.report.candidate,
            source,
        },
    );
    history.versions.truncate(HISTORY_LIMIT);
    let (next_rev, _) = state
        .store
        .merge_settings(STRATEGIES_KEY, revision, serde_json::to_value(&history)?)
        .await?;
    accounts::record_audit(
        &state,
        &principal,
        "evolution.strategies.promote",
        STRATEGIES_KEY,
        AuditOutcome::Allowed,
        BTreeMap::from([("revision".into(), json!(next_rev))]),
    )
    .await;
    Ok(private_revision_response(
        next_rev,
        json!({
            "revision": next_rev,
            "playbook": history.current(),
            "versions": history.versions
        }),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RollbackStrategyInput {
    revision: i64,
}

async fn rollback_strategies(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Json(input): Json<RollbackStrategyInput>,
) -> Result<Response, ServerError> {
    let principal = require_write(principal.as_deref())?;
    let expected_rev = inbox::revision_header(&headers)?;
    let (revision, mut history) = load_strategy_history(&state).await?;
    if revision != expected_rev {
        return Err(PersistError::StaleRevision.into());
    }
    if input.revision == revision {
        return Err(PersistError::Conflict("target revision is already active").into());
    }
    let playbook = if input.revision == 0 {
        ExecutionPlaybook::default()
    } else {
        history
            .versions
            .iter()
            .find(|v| v.revision == input.revision)
            .ok_or_else(|| ServerError::NotFound("strategy revision".into()))?
            .playbook
            .clone()
    };
    history.versions.insert(
        0,
        StrategyVersion {
            revision: revision + 1,
            created_at: now(),
            playbook,
            source: StrategySource::Rollback {
                from: input.revision,
            },
        },
    );
    history.versions.truncate(HISTORY_LIMIT);
    let (next_rev, _) = state
        .store
        .merge_settings(STRATEGIES_KEY, revision, serde_json::to_value(&history)?)
        .await?;
    accounts::record_audit(
        &state,
        &principal,
        "evolution.strategies.rollback",
        STRATEGIES_KEY,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("revision".into(), json!(next_rev)),
            ("from".into(), json!(input.revision)),
        ]),
    )
    .await;
    Ok(private_revision_response(
        next_rev,
        json!({
            "revision": next_rev,
            "playbook": history.current(),
            "versions": history.versions
        }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SuggestStrategyInput {
    q: String,
}

async fn suggest_strategy(
    ScopedState(state): ScopedState,
    Json(input): Json<SuggestStrategyInput>,
) -> Result<Json<Value>, ServerError> {
    let (revision, book) = active_strategy_playbook(&state).await?;
    let matched = book.match_intent(&input.q).cloned();
    Ok(Json(json!({
        "revision": revision,
        "rule": matched
    })))
}

// ---------------------------------------------------------------------------
// Curriculum handlers
// ---------------------------------------------------------------------------

async fn get_curriculum(ScopedState(state): ScopedState) -> Result<Response, ServerError> {
    let (revision, suite) = load_curriculum_suite(&state).await?;
    let splits = suite.split_for_verification();
    Ok(private_revision_response(
        revision,
        json!({
            "revision": revision,
            "count": suite.cases().len(),
            "cases": suite.cases(),
            "splits": splits
        }),
    ))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IngestCurriculumInput {
    #[serde(default)]
    evidence: Option<Vec<ExecutionEvidence>>,
}

async fn ingest_curriculum(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(input): Json<IngestCurriculumInput>,
) -> Result<Response, ServerError> {
    let principal = require_write(principal.as_deref())?;
    let items = match input.evidence {
        Some(list) => {
            for e in &list {
                validate_evidence(e)?;
            }
            list
        }
        None => load_evidence_store(&state).await?.1.items,
    };
    let touched = ingest_curriculum_from_evidence(&state, &items).await?;
    let (revision, suite) = load_curriculum_suite(&state).await?;
    accounts::record_audit(
        &state,
        &principal,
        "evolution.curriculum.ingest",
        CURRICULUM_KEY,
        AuditOutcome::Allowed,
        BTreeMap::from([("touched".into(), json!(touched.len()))]),
    )
    .await;
    Ok(private_revision_response(
        revision,
        json!({
            "revision": revision,
            "touched": touched,
            "count": suite.cases().len(),
            "cases": suite.cases(),
            "splits": suite.split_for_verification()
        }),
    ))
}

async fn record_curriculum_pass(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(case_id): Path<String>,
) -> Result<Response, ServerError> {
    let principal = require_write(principal.as_deref())?;
    for _ in 0..5 {
        let (rev, mut suite) = load_curriculum_suite(&state).await?;
        if !suite.record_pass(&case_id) {
            return Err(ServerError::NotFound("curriculum case".into()));
        }
        match state
            .store
            .merge_settings(CURRICULUM_KEY, rev, serde_json::to_value(&suite)?)
            .await
        {
            Ok((next_rev, _)) => {
                accounts::record_audit(
                    &state,
                    &principal,
                    "evolution.curriculum.pass",
                    CURRICULUM_KEY,
                    AuditOutcome::Allowed,
                    BTreeMap::from([("case_id".into(), json!(case_id))]),
                )
                .await;
                return Ok(private_revision_response(
                    next_rev,
                    json!({
                        "revision": next_rev,
                        "caseId": case_id,
                        "cases": suite.cases()
                    }),
                ));
            }
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("curriculum changed concurrently; retry").into())
}

// ---------------------------------------------------------------------------
// OPRO handlers
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct OproQuery {
    top_k: Option<usize>,
}

async fn get_opro(
    ScopedState(state): ScopedState,
    Query(query): Query<OproQuery>,
) -> Result<Response, ServerError> {
    let (revision, trajectory) = load_opro_trajectory(&state).await?;
    let top_k = query.top_k.unwrap_or(8).clamp(1, 32);
    Ok(private_revision_response(
        revision,
        json!({
            "revision": revision,
            "count": trajectory.entries().len(),
            "best": trajectory.best(),
            "entries": trajectory.entries(),
            "context": trajectory.render_history_context(top_k)
        }),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecordOproInput {
    candidate: InstructionCandidate,
    training: Comparison,
    #[serde(default)]
    holdout: Option<Comparison>,
    #[serde(default)]
    failure_summary: Option<String>,
    #[serde(default)]
    config: OproConfig,
}

async fn record_opro(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(input): Json<RecordOproInput>,
) -> Result<Response, ServerError> {
    let principal = require_write(principal.as_deref())?;
    if !input.training.validate() || input.holdout.as_ref().is_some_and(|c| !c.validate()) {
        return Err(ServerError::InvalidRequest(
            "comparison counts must satisfy top1 <= top5 <= total and regressions <= total"
                .into(),
        ));
    }
    for _ in 0..5 {
        let (rev, mut trajectory) = load_opro_trajectory(&state).await?;
        let step = trajectory
            .record(
                input.candidate.clone(),
                input.training.clone(),
                input.holdout.clone(),
                input.failure_summary.clone(),
                &input.config,
            )
            .map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        match state
            .store
            .merge_settings(OPRO_KEY, rev, serde_json::to_value(&trajectory)?)
            .await
        {
            Ok((next_rev, _)) => {
                accounts::record_audit(
                    &state,
                    &principal,
                    "evolution.opro.record",
                    OPRO_KEY,
                    AuditOutcome::Allowed,
                    BTreeMap::from([
                        ("candidate_id".into(), json!(step.candidate_id)),
                        ("verdict".into(), json!(step.verdict)),
                    ]),
                )
                .await;
                return Ok(private_revision_response(
                    next_rev,
                    json!({
                        "revision": next_rev,
                        "step": step,
                        "best": trajectory.best(),
                        "context": trajectory.render_history_context(input.config.top_k_context)
                    }),
                ));
            }
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("OPRO trajectory updated concurrently; retry").into())
}

// ---------------------------------------------------------------------------
// RRSI Rapid Screening handler
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RrsiScreenInput {
    baseline_ranks: Vec<Rank>,
    candidate_ranks: BTreeMap<String, Vec<Rank>>,
    #[serde(default)]
    config: RrsiConfig,
}

struct MatrixCandidateEvaluator {
    table: BTreeMap<String, Vec<Rank>>,
}

impl CandidateEvaluator for MatrixCandidateEvaluator {
    type Error = ServerError;

    async fn evaluate_candidate(
        &self,
        candidate_id: &str,
        sample_index: usize,
    ) -> Result<Rank, Self::Error> {
        self.table
            .get(candidate_id)
            .and_then(|rows| rows.get(sample_index))
            .copied()
            .ok_or_else(|| ServerError::InvalidRequest("missing candidate score row".into()))
    }
}

async fn screen_rrsi(
    ScopedState(_state): ScopedState,
    Json(input): Json<RrsiScreenInput>,
) -> Result<Json<Value>, ServerError> {
    let n = input.baseline_ranks.len();
    if input.candidate_ranks.values().any(|rows| rows.len() != n) {
        return Err(ServerError::InvalidRequest(
            "every candidate rank vector must match baseline_ranks length".into(),
        ));
    }
    let ids: Vec<String> = input.candidate_ranks.keys().cloned().collect();
    let evaluator = MatrixCandidateEvaluator {
        table: input.candidate_ranks,
    };
    let report = screen_candidates(&ids, &input.baseline_ranks, &input.config, &evaluator)
        .await
        .map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
    Ok(Json(serde_json::to_value(report)?))
}

// ---------------------------------------------------------------------------
// DarwinX Fresh-Sample Re-Verification handler
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DarwinXVerifyInput {
    base: Playbook,
    candidate: Playbook,
    prior_queries: Vec<String>,
    fresh_cases: Vec<DarwinXFreshCase>,
    holdout: Comparison,
    #[serde(default)]
    config: DarwinXConfig,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DarwinXFreshCase {
    q: String,
    expected_alternative: String,
}

struct ExpectedAltEvaluator<'a> {
    cases: &'a [DarwinXFreshCase],
}

impl cuemesh_evolution::Evaluator for ExpectedAltEvaluator<'_> {
    type Error = ServerError;

    async fn evaluate(&self, id: usize, alternative: Option<&str>) -> Result<Rank, Self::Error> {
        let expected = &self.cases[id].expected_alternative;
        Ok(match alternative {
            Some(alt) if alt.eq_ignore_ascii_case(expected) => Rank::First,
            _ => Rank::Miss,
        })
    }
}

async fn verify_darwinx(
    ScopedState(_state): ScopedState,
    Json(input): Json<DarwinXVerifyInput>,
) -> Result<Json<DarwinXReport>, ServerError> {
    if !input.holdout.validate() {
        return Err(ServerError::InvalidRequest(
            "holdout comparison counts are inconsistent".into(),
        ));
    }
    let prior_refs: Vec<&str> = input.prior_queries.iter().map(String::as_str).collect();
    let fresh_refs: Vec<&str> = input.fresh_cases.iter().map(|c| c.q.as_str()).collect();
    let eval = ExpectedAltEvaluator {
        cases: &input.fresh_cases,
    };
    let report = verify_fresh(
        &input.base,
        &input.candidate,
        &prior_refs,
        &fresh_refs,
        &input.holdout,
        &input.config,
        &eval,
    )
    .await
    .map_err(|err| match err {
        DarwinXError::LeakageDetected => {
            ServerError::InvalidRequest("DarwinX leakage detected: fresh query overlaps prior split".into())
        }
        DarwinXError::TooManySamples | DarwinXError::InvalidConfig => {
            ServerError::InvalidRequest(err.to_string())
        }
        DarwinXError::Evaluation(e) => e,
    })?;
    Ok(Json(report))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_recall::tests::state;

    fn sample(run_id: &str, verified: bool) -> ExecutionEvidence {
        ExecutionEvidence {
            run_id: run_id.into(),
            agent_id: "worker-a".into(),
            mode: ExecutionMode::Fast,
            intent_tag: "maya-rig".into(),
            skill_ids: vec![],
            outcome: cuemesh_evolution::RunOutcome::Failed,
            failure_class: Some(cuemesh_evolution::FailureClass::ToolError),
            duration_ms: 100,
            iterations: 1,
            tool_calls: 1,
            verified,
        }
    }

    #[tokio::test]
    async fn curriculum_rejects_oversized_batches_before_mutation() {
        let state = state().await;
        let items = vec![sample("one", true); CurriculumSuite::MAX_BATCH_SIZE + 1];
        let err = ingest_curriculum_from_evidence(&state, &items).await.unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest(_)));
        assert_eq!(load_curriculum_suite(&state).await.unwrap().0, 0);
    }

    #[tokio::test]
    async fn curriculum_remembers_pruned_runs_without_touching_retained_cases() {
        let state = state().await;
        let hard: Vec<_> = (0..64).map(|i| {
            let mut item = sample(&format!("hard-{i}"), true);
            item.intent_tag = item.run_id.clone();
            item.iterations = 3;
            item
        }).collect();
        ingest_curriculum_from_evidence(&state, &hard).await.unwrap();
        let pruned = [sample("pruned", true)];
        for _ in 0..2 {
            assert!(ingest_curriculum_from_evidence(&state, &pruned).await.unwrap().is_empty());
            assert_eq!(load_curriculum_suite(&state).await.unwrap().0, 2);
        }
    }

    #[tokio::test]
    async fn record_evidence_updates_verified_state_for_same_run() {
        let state = state().await;
        // First record is unverified.
        record_evidence_internal(&state, sample("run-1", false))
            .await
            .unwrap();
        let (_, store) = load_evidence_store(&state).await.unwrap();
        assert_eq!(store.items.len(), 1);
        assert!(!store.items[0].verified);

        // A later verified submission for the same run must update the stored
        // record rather than being silently dropped.
        record_evidence_internal(&state, sample("run-1", true))
            .await
            .unwrap();
        let (_, store) = load_evidence_store(&state).await.unwrap();
        assert_eq!(store.items.len(), 1, "duplicate run must not be appended");
        assert!(store.items[0].verified, "verified update was dropped");

        // An identical retry remains idempotent.
        record_evidence_internal(&state, sample("run-1", true))
            .await
            .unwrap();
        let (_, store) = load_evidence_store(&state).await.unwrap();
        assert_eq!(store.items.len(), 1);
        assert!(store.items[0].verified);
    }

    #[tokio::test]
    async fn record_evidence_rejects_payload_change_on_verification_upgrade() {
        // Each of these changes a single evidence field while flipping verified.
        // None may pass the upgrade guard, which must compare every field except
        // `verified`.
        let mutations: Vec<fn(&mut ExecutionEvidence)> = vec![
            |e| e.intent_tag = "asset-export".into(),
            |e| e.mode = ExecutionMode::Hyra,
            |e| e.skill_ids = vec!["exporter".into()],
            |e| {
                e.failure_class = Some(cuemesh_evolution::FailureClass::Timeout);
            },
            |e| e.duration_ms = 999,
            |e| e.iterations = 3,
            |e| e.tool_calls = 7,
            |e| e.outcome = cuemesh_evolution::RunOutcome::TimedOut,
        ];
        for (i, mutate) in mutations.iter().enumerate() {
            let run_id = format!("run-{i}");
            let state = state().await;
            record_evidence_internal(&state, sample(&run_id, false))
                .await
                .unwrap();

            let mut changed = sample(&run_id, true);
            mutate(&mut changed);
            let err = record_evidence_internal(&state, changed).await.unwrap_err();
            assert!(
                matches!(err, ServerError::InvalidRequest(_)),
                "payload mutation {i} was accepted as a verification upgrade: {err:?}"
            );

            // The stored record must remain the original unverified evidence.
            let (_, store) = load_evidence_store(&state).await.unwrap();
            assert_eq!(store.items.len(), 1);
            assert_eq!(store.items[0], sample(&run_id, false));
        }
    }

    #[tokio::test]
    async fn record_evidence_rejects_conflicting_and_downgrade_updates() {
        let state = state().await;
        record_evidence_internal(&state, sample("run-1", true))
            .await
            .unwrap();
        // Verified -> unverified downgrade is rejected.
        assert!(record_evidence_internal(&state, sample("run-1", false))
            .await
            .is_err());
        // A conflicting agent on the same run is rejected.
        let mut conflicting = sample("run-1", true);
        conflicting.agent_id = "other".into();
        assert!(record_evidence_internal(&state, conflicting)
            .await
            .is_err());
        let (_, store) = load_evidence_store(&state).await.unwrap();
        assert_eq!(store.items.len(), 1);
        assert!(store.items[0].verified);
    }
}
