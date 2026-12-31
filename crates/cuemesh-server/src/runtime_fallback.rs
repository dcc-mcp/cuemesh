//! Explicit, ordered runtime fallback for scheduled and delegated runs.
//!
//! A schedule, delegation, or run declares an ordered fallback list of agent
//! runtimes when it is admitted. Before any retry on another runtime, the
//! failed attempt must be proven free of external side effects: an unknown
//! outcome, or a dispatched turn that may already have changed external state,
//! is parked for reconciliation instead of being replayed elsewhere.
use super::*;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashSet;

pub(crate) const MAX_FALLBACKS: usize = 8;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UnavailabilityReason {
    #[default]
    Offline,
    LoginRequired,
    QuotaExhausted,
    TurnFailed,
}

impl UnavailabilityReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::LoginRequired => "login_required",
            Self::QuotaExhausted => "quota_exhausted",
            Self::TurnFailed => "turn_failed",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub(crate) struct FallbackPolicy {
    #[serde(default)]
    pub(crate) runtimes: Vec<String>,
}

impl<'de> Deserialize<'de> for FallbackPolicy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PolicyObject {
            #[serde(default)]
            runtimes: Vec<String>,
        }

        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawPolicy {
            List(Vec<String>),
            Object(PolicyObject),
        }

        match RawPolicy::deserialize(deserializer)? {
            RawPolicy::List(runtimes) => Ok(Self { runtimes }),
            RawPolicy::Object(obj) => Ok(Self {
                runtimes: obj.runtimes,
            }),
        }
    }
}

pub(crate) fn deserialize_optional_runtimes<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<FallbackPolicy>::deserialize(deserializer)?.map(|p| p.runtimes))
}

pub(crate) fn deserialize_tri_state_policy<'de, D>(
    deserializer: D,
) -> Result<Option<Option<FallbackPolicy>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<FallbackPolicy>::deserialize(deserializer).map(Some)
}

pub(crate) fn is_promptable_runtime(agent: &cuemesh_manifest::AgentManifest) -> bool {
    agent.enabled != Some(false)
        && (agent.agent_type == AgentType::ModelApi || agent.entrypoints.contains_key("acp"))
}

/// Filter a previously validated fallback list down to currently known,
/// enabled, promptable runtimes (excluding `primary`), so a later disable or
/// removal of a backup runtime never blocks a healthy primary schedule or
/// workflow.
pub(crate) fn filter_promptable(
    directory: &cuemesh_manifest::TeamManifest,
    primary: &str,
    runtimes: &[String],
) -> Option<FallbackPolicy> {
    let mut seen = HashSet::new();
    let kept: Vec<String> = runtimes
        .iter()
        .filter_map(|raw| {
            let id = raw.trim();
            if id.is_empty() || id == primary || !seen.insert(id) {
                return None;
            }
            directory
                .agents
                .iter()
                .find(|agent| agent.id == id && is_promptable_runtime(agent))
                .map(|_| id.to_owned())
        })
        .collect();
    (!kept.is_empty()).then_some(FallbackPolicy { runtimes: kept })
}

impl FallbackPolicy {
    /// Validate an ordered runtime list against the team directory and drop a
    /// self-reference to `primary` so schedules, bots, and delegated child runs
    /// sharing a declared fallback list never loop onto their current runtime.
    pub(crate) fn normalized_for(
        &self,
        directory: &cuemesh_manifest::TeamManifest,
        primary: &str,
    ) -> Result<Self, ServerError> {
        if self.runtimes.len() > MAX_FALLBACKS {
            return Err(ServerError::InvalidRequest(format!(
                "runtime_fallback supports at most {MAX_FALLBACKS} runtimes"
            )));
        }
        let mut seen = HashSet::new();
        let mut normalized = Vec::with_capacity(self.runtimes.len());
        for raw_id in &self.runtimes {
            let id = raw_id.trim();
            conversations::identifier(id, "runtime_fallback runtime")?;
            if !seen.insert(id) {
                return Err(ServerError::InvalidRequest(
                    "runtime_fallback contains duplicate runtimes".into(),
                ));
            }
            let Some(agent) = directory.agents.iter().find(|agent| agent.id == id) else {
                return Err(ServerError::InvalidRequest(format!(
                    "runtime_fallback references unknown agent runtime '{id}'"
                )));
            };
            if !is_promptable_runtime(agent) {
                return Err(ServerError::InvalidRequest(format!(
                    "runtime_fallback runtime '{id}' is disabled or not promptable"
                )));
            }
            if id != primary {
                normalized.push(id.to_owned());
            }
        }
        Ok(Self {
            runtimes: normalized,
        })
    }
}

/// Parse a declared fallback list from stored task context.
pub(crate) fn from_context(context: Option<&Value>) -> Option<FallbackPolicy> {
    let value = context?.get("runtime_fallback")?;
    serde_json::from_value(value.clone()).ok()
}

/// Admission strips these fields. A scheduler retry must name the actual
/// owning runtime and a declared destination, with dispatch provenance.
pub(crate) fn dispatched(task: &TaskRecord, owner: &str) -> bool {
    let Some(context) = task.context.as_ref() else {
        return false;
    };
    task.agent_id != owner
        && context["original_runtime"] == owner
        && context["fallback_runtime"] == task.agent_id
        && context["runtime_fallback_status"] == "fallback_dispatched"
        && context["runtime_fallback_tried"]
            .as_array()
            .is_some_and(|items| {
                items.iter().any(|v| v == owner) && !items.iter().any(|v| v == &task.agent_id)
            })
        && from_context(Some(context))
            .is_some_and(|policy| policy.runtimes.contains(&task.agent_id))
}

pub(crate) fn with_context(
    context: Option<Value>,
    policy: &FallbackPolicy,
) -> Result<Value, ServerError> {
    let mut context = context.unwrap_or_else(|| json!({ "kind": "runtime", "app": "cuemesh" }));
    let object = context
        .as_object_mut()
        .ok_or_else(|| ServerError::InvalidRequest("context must be an object".into()))?;
    object.insert("runtime_fallback".into(), serde_json::to_value(policy)?);
    Ok(context)
}

pub(crate) fn record(context: &mut Value, key: &str, value: Value) {
    if let Some(object) = context.as_object_mut() {
        object.insert(key.into(), value);
    }
}

/// Strip transient per-run fallback provenance when cloning a context onto a
/// brand-new child or retry run.
pub(crate) fn strip_transient_fields(context: &mut Value) {
    if let Some(object) = context.as_object_mut() {
        for key in [
            "original_runtime",
            "fallback_runtime",
            "runtime_fallback_reason",
            "runtime_fallback_status",
            "runtime_fallback_tried",
        ] {
            object.remove(key);
        }
    }
}

/// Provenance of whether the failed attempt could have produced external state
/// changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttemptSafety {
    /// Failed before `prompt.started`: no prompt was sent to the runtime.
    NotDispatched,
    /// `prompt.started` fired, but the provider explicitly rejected the turn
    /// (`prompt.provider_failed`) with zero tool calls, streamed deltas,
    /// approval requests, or task worktree registrations.
    CleanProviderRejection,
    /// `prompt.started` fired without a confirmed clean rejection, or after
    /// tool/output/worktree activity that may have changed external state.
    UncertainOrSideEffects,
}

/// Outcome of inspecting a failed run before any fallback decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// The error is not a runtime unavailability (e.g. cancellation), or all
    /// declared fallback runtimes have already been tried/unavailable after a
    /// safe failure: settle the run normally without another dispatch.
    Settle,
    /// The failed turn's outcome is unknown or may have changed external
    /// state: park the run for operator reconciliation and record the reason.
    Park(UnavailabilityReason),
    /// Retry the same turn on the next eligible declared runtime.
    Fallback {
        runtime: String,
        reason: UnavailabilityReason,
    },
}

pub(crate) fn decide(
    task: &TaskRecord,
    reason: Option<UnavailabilityReason>,
    safety: AttemptSafety,
    mut is_candidate_ready: impl FnMut(&str) -> bool,
) -> Decision {
    let Some(policy) = from_context(task.context.as_ref()) else {
        return Decision::Settle;
    };
    let Some(reason) = reason else {
        return Decision::Settle;
    };
    if safety == AttemptSafety::UncertainOrSideEffects {
        return Decision::Park(reason);
    }

    let mut tried: HashSet<&str> = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get("runtime_fallback_tried"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    if let Some(orig) = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get("original_runtime"))
        .and_then(Value::as_str)
    {
        tried.insert(orig);
    }
    tried.insert(task.agent_id.as_str());

    // Enforce strict forward progression through the declared ordered list so
    // retries can never ping-pong between two backup runtimes.
    let start_idx = policy
        .runtimes
        .iter()
        .position(|candidate| candidate == &task.agent_id)
        .map_or(0, |idx| idx + 1);

    let Some(next) = policy.runtimes[start_idx..]
        .iter()
        .find(|candidate| !tried.contains(candidate.as_str()) && is_candidate_ready(candidate))
        .cloned()
    else {
        return Decision::Settle;
    };
    Decision::Fallback {
        runtime: next,
        reason,
    }
}

fn is_cancellation_or_lease_stop(error: &ServerError) -> bool {
    matches!(
        error,
        ServerError::InvalidRequest(msg)
            if matches!(
                msg.as_str(),
                "run stopped" | "run stopped before dispatch" | "run lease is no longer active"
            )
    )
}

fn is_acp_startup_failure(msg: &str) -> bool {
    msg.starts_with("ACP command failed to start:")
        || msg.starts_with("ACP command stdin is unavailable")
        || msg.starts_with("ACP command stdout is unavailable")
        || msg == "ACP runtime could not open the session"
        || msg == "ACP session/new returned no sessionId"
        || msg == "ACP session is not connected; call session/new first"
        || msg == "OpenMausBot session is not connected"
        || msg == "agent has no ACP entrypoint"
        || msg == "ACP command must not be empty"
        || msg.starts_with("Codex initialize ")
        || msg.starts_with("Codex rejected initialize")
        || msg.starts_with("Codex thread/start ")
        || msg.starts_with("Codex rejected thread/start")
        || msg == "Invalid Codex app-server response"
}

fn provider_detail_looks_like_login_required(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("login required")
        || lower.contains("please run /login")
        || lower.contains("invalid api key")
        || lower.contains("refused the bot api key")
        || lower.contains("authentication failed")
        || lower.contains("unauthorized")
        || lower.contains("http 401")
        || lower.contains("http 403")
}

fn provider_detail_looks_like_quota_exhausted(
    detail: &str,
    codex_error_info: Option<&str>,
) -> bool {
    if let Some(info) = codex_error_info {
        let info_lower = info.to_ascii_lowercase();
        if info_lower.contains("usagelimit")
            || info_lower.contains("ratelimit")
            || info_lower.contains("quota")
        {
            return true;
        }
    }
    let lower = detail.to_ascii_lowercase();
    lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("quota exceeded")
        || lower.contains("quota exhausted")
        || lower.contains("usage limit")
        || lower.contains("out of quota")
        || lower.contains("insufficient_quota")
        || lower.contains("http 429")
}

fn classify_http_acp_error(
    msg: &str,
    discovery_hint: Option<UnavailabilityReason>,
    quota_exhausted: bool,
) -> Option<UnavailabilityReason> {
    if msg == "ACP endpoint token is not configured"
        || msg.starts_with("ACP endpoint environment variable is not set:")
        || msg.starts_with("ACP endpoint returned 401")
        || msg.starts_with("ACP endpoint returned 403")
    {
        return Some(UnavailabilityReason::LoginRequired);
    }
    if msg.starts_with("ACP endpoint returned 429") {
        return Some(UnavailabilityReason::QuotaExhausted);
    }
    if msg.starts_with("ACP endpoint request failed:") {
        return Some(
            if discovery_hint == Some(UnavailabilityReason::LoginRequired) {
                UnavailabilityReason::LoginRequired
            } else if quota_exhausted {
                UnavailabilityReason::QuotaExhausted
            } else {
                UnavailabilityReason::Offline
            },
        );
    }
    if msg.starts_with("ACP endpoint returned ") {
        return Some(if quota_exhausted {
            UnavailabilityReason::QuotaExhausted
        } else {
            UnavailabilityReason::TurnFailed
        });
    }
    None
}

/// Classify why the selected runtime cannot continue. Returns `None` for
/// cancellations, lease stops, DCC target mismatches, and storage errors that
/// are not runtime unavailability and must settle without fallback.
pub(crate) fn classify_failure(
    error: &ServerError,
    dispatched: bool,
    task_cancelled: bool,
    discovery_hint: Option<UnavailabilityReason>,
    quota_exhausted: bool,
    provider_error_info: Option<&str>,
) -> Option<UnavailabilityReason> {
    if task_cancelled || is_cancellation_or_lease_stop(error) {
        return None;
    }
    match error {
        ServerError::DccTargetChanged
        | ServerError::AccessDenied(_)
        | ServerError::Quota { .. }
        | ServerError::Persist(_)
        | ServerError::Conflict(_)
        | ServerError::PreconditionRequired => None,
        ServerError::Serialization(_) if dispatched => Some(if quota_exhausted {
            UnavailabilityReason::QuotaExhausted
        } else {
            UnavailabilityReason::TurnFailed
        }),
        ServerError::Serialization(_) => None,
        ServerError::Adapter(AdapterError::AuthorizationRequired(_)) => {
            Some(UnavailabilityReason::LoginRequired)
        }
        ServerError::Adapter(_) => None,
        ServerError::Directory(_) => Some(UnavailabilityReason::Offline),
        ServerError::Unauthorized | ServerError::Forbidden => {
            Some(UnavailabilityReason::LoginRequired)
        }
        ServerError::ModelApi { code, .. } => Some(match *code {
            "needs_token" | "auth_failed" => UnavailabilityReason::LoginRequired,
            "rate_limited" => UnavailabilityReason::QuotaExhausted,
            "upstream_unavailable" | "network_blocked" if !dispatched => {
                UnavailabilityReason::Offline
            }
            _ => UnavailabilityReason::TurnFailed,
        }),
        ServerError::Unavailable(_) => Some(
            if discovery_hint == Some(UnavailabilityReason::LoginRequired) {
                UnavailabilityReason::LoginRequired
            } else if quota_exhausted {
                UnavailabilityReason::QuotaExhausted
            } else {
                UnavailabilityReason::Offline
            },
        ),
        ServerError::ProviderTurnFailed(detail) => {
            if quota_exhausted
                || provider_detail_looks_like_quota_exhausted(detail, provider_error_info)
            {
                Some(UnavailabilityReason::QuotaExhausted)
            } else if discovery_hint == Some(UnavailabilityReason::LoginRequired)
                || provider_detail_looks_like_login_required(detail)
            {
                Some(UnavailabilityReason::LoginRequired)
            } else {
                Some(UnavailabilityReason::TurnFailed)
            }
        }
        ServerError::ReconciliationRequired(_)
        | ServerError::BadGateway(_)
        | ServerError::Timeout(_) => Some(if quota_exhausted {
            UnavailabilityReason::QuotaExhausted
        } else {
            UnavailabilityReason::TurnFailed
        }),
        ServerError::InvalidRequest(msg) if dispatched => {
            if quota_exhausted {
                Some(UnavailabilityReason::QuotaExhausted)
            } else if discovery_hint == Some(UnavailabilityReason::LoginRequired) {
                Some(UnavailabilityReason::LoginRequired)
            } else if msg.starts_with("ACP endpoint returned 401")
                || msg.starts_with("ACP endpoint returned 403")
            {
                Some(UnavailabilityReason::LoginRequired)
            } else if msg.starts_with("ACP endpoint returned 429") {
                Some(UnavailabilityReason::QuotaExhausted)
            } else {
                Some(UnavailabilityReason::TurnFailed)
            }
        }
        ServerError::InvalidRequest(msg) if !dispatched && is_acp_startup_failure(msg) => Some(
            if discovery_hint == Some(UnavailabilityReason::LoginRequired) {
                UnavailabilityReason::LoginRequired
            } else if quota_exhausted {
                UnavailabilityReason::QuotaExhausted
            } else {
                UnavailabilityReason::Offline
            },
        ),
        ServerError::InvalidRequest(msg) if !dispatched => {
            classify_http_acp_error(msg, discovery_hint, quota_exhausted)
        }
        ServerError::InvalidRequest(_) | ServerError::NotFound(_) => None,
    }
}

/// Adapt `options_json` when switching to a different fallback runtime so
/// provider-specific model/tier/skill overrides from the primary runtime do
/// not cause avoidable validation errors on the backup runtime.
pub(crate) fn adapt_options_for_runtime(
    directory: &Directory,
    runtime_id: &str,
    options_json: Option<&str>,
) -> Option<String> {
    let raw = options_json?;
    let mut opts: run_options::RunOptions = serde_json::from_str(raw).ok()?;
    let Ok(agent) = directory.agent(runtime_id) else {
        return None;
    };
    let allowed_skills = subagents::prompt_guidance_ids(directory, runtime_id).unwrap_or_default();
    let valid = |candidate: &run_options::RunOptions| -> Option<Option<String>> {
        if agent.agent_type == AgentType::ModelApi {
            let resolved = directory.team().resolve_model_api(agent).ok()?;
            candidate
                .encode_for_model_api(&resolved, &allowed_skills)
                .ok()
        } else if let Some(entrypoint) = agent.entrypoints.get("acp") {
            candidate
                .encode_with_skills(entrypoint, &allowed_skills)
                .ok()
        } else {
            None
        }
    };
    if let Some(encoded) = valid(&opts) {
        return encoded;
    }
    // Strip provider-specific model/effort/tier and filter skills to those the
    // fallback runtime actually declares.
    opts.model = None;
    opts.effort = None;
    opts.tier = None;
    if let Some(skills) = opts.skill_ids.take() {
        let kept: Vec<String> = skills
            .into_iter()
            .filter(|id| allowed_skills.contains(id))
            .collect();
        if !kept.is_empty() {
            opts.skill_ids = Some(kept);
        }
    }
    if let Some(encoded) = valid(&opts) {
        return encoded;
    }
    opts.skill_ids = None;
    if let Some(encoded) = valid(&opts) {
        return encoded;
    }
    opts.permission_mode = None;
    valid(&opts).flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fallback_task(context: Value) -> TaskRecord {
        TaskRecord {
            id: "run_1".into(),
            session_id: Some("ses_1".into()),
            agent_id: "primary".into(),
            kind: "prompt".into(),
            source: "schedule".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            deployment_admission: None,
            prompt: "do work".into(),
            options_json: None,
            context: Some(context),
            status: "running".into(),
            attempts: 1,
            max_attempts: 1,
            run_after: "2026-01-01T00:00:00Z".into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 1,
            waiting_reason: None,
            last_error: None,
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            completed_at: None,
        }
    }

    fn policy(runtimes: &[&str]) -> Value {
        json!({"runtime_fallback": {"runtimes": runtimes}})
    }

    #[test]
    fn fallback_requires_a_declared_dispatched_destination() {
        let mut task = fallback_task(json!({"runtime_fallback":{"runtimes":["backup"]},
            "original_runtime":"primary", "fallback_runtime":"backup",
            "runtime_fallback_status":"fallback_dispatched","runtime_fallback_tried":["primary"]}));
        task.agent_id = "backup".into();
        assert!(dispatched(&task, "primary"));
        assert!(!dispatched(&task, "other"));
        for key in [
            "runtime_fallback",
            "original_runtime",
            "fallback_runtime",
            "runtime_fallback_status",
            "runtime_fallback_tried",
        ] {
            let mut invalid = task.clone();
            invalid.context.as_mut().unwrap()[key] = Value::Null;
            assert!(!dispatched(&invalid, "primary"));
        }
    }

    #[test]
    fn policy_deserializes_from_array_and_object() {
        let from_list: FallbackPolicy = serde_json::from_value(json!(["a", "b"])).unwrap();
        let from_obj: FallbackPolicy =
            serde_json::from_value(json!({"runtimes": ["a", "b"]})).unwrap();
        assert_eq!(from_list, from_obj);
        assert_eq!(from_list.runtimes, vec!["a", "b"]);
        assert!(
            serde_json::from_value::<FallbackPolicy>(json!({"runtimes": ["a"], "extra": 1}))
                .is_err()
        );
    }

    #[test]
    fn classifies_all_four_reasons_and_ignores_cancellations() {
        assert_eq!(
            classify_failure(
                &ServerError::ModelApi {
                    code: "needs_token",
                    message: "login".into(),
                    retryable: false,
                },
                false,
                false,
                None,
                false,
                None,
            ),
            Some(UnavailabilityReason::LoginRequired)
        );
        assert_eq!(
            classify_failure(
                &ServerError::ModelApi {
                    code: "rate_limited",
                    message: "quota".into(),
                    retryable: true,
                },
                false,
                false,
                None,
                false,
                None,
            ),
            Some(UnavailabilityReason::QuotaExhausted)
        );
        assert_eq!(
            classify_failure(
                &ServerError::ProviderTurnFailed("Usage limit reached".into()),
                true,
                false,
                None,
                false,
                Some("UsageLimitExceeded"),
            ),
            Some(UnavailabilityReason::QuotaExhausted)
        );
        assert_eq!(
            classify_failure(
                &ServerError::ProviderTurnFailed("bad tool".into()),
                true,
                false,
                None,
                false,
                None,
            ),
            Some(UnavailabilityReason::TurnFailed)
        );
        assert_eq!(
            classify_failure(
                &ServerError::Unavailable("offline".into()),
                false,
                false,
                None,
                false,
                None,
            ),
            Some(UnavailabilityReason::Offline)
        );
        assert_eq!(
            classify_failure(
                &ServerError::InvalidRequest("ACP command failed to start: not found".into()),
                false,
                false,
                Some(UnavailabilityReason::LoginRequired),
                false,
                None,
            ),
            Some(UnavailabilityReason::LoginRequired)
        );
        // Cancellation / stop errors must never classify as runtime failures.
        assert_eq!(
            classify_failure(
                &ServerError::InvalidRequest("run stopped".into()),
                false,
                false,
                None,
                false,
                None,
            ),
            None
        );
        assert_eq!(
            classify_failure(
                &ServerError::Unavailable("offline".into()),
                false,
                true,
                None,
                false,
                None,
            ),
            None
        );
    }

    #[test]
    fn parks_uncertain_outcomes_and_progresses_strictly_forward_without_looping() {
        let task = fallback_task(policy(&["first", "second"]));
        assert_eq!(
            decide(
                &task,
                Some(UnavailabilityReason::LoginRequired),
                AttemptSafety::NotDispatched,
                |_| true,
            ),
            Decision::Fallback {
                runtime: "first".into(),
                reason: UnavailabilityReason::LoginRequired,
            }
        );
        assert_eq!(
            decide(
                &task,
                Some(UnavailabilityReason::TurnFailed),
                AttemptSafety::UncertainOrSideEffects,
                |_| true,
            ),
            Decision::Park(UnavailabilityReason::TurnFailed)
        );
        assert_eq!(
            decide(
                &task,
                Some(UnavailabilityReason::TurnFailed),
                AttemptSafety::CleanProviderRejection,
                |_| true,
            ),
            Decision::Fallback {
                runtime: "first".into(),
                reason: UnavailabilityReason::TurnFailed,
            }
        );

        // Once running on "first", next fallback must advance to "second".
        let mut on_first = fallback_task(json!({
            "runtime_fallback": {"runtimes": ["first", "second"]},
            "original_runtime": "primary",
            "runtime_fallback_tried": ["primary"],
        }));
        on_first.agent_id = "first".into();
        assert_eq!(
            decide(
                &on_first,
                Some(UnavailabilityReason::QuotaExhausted),
                AttemptSafety::NotDispatched,
                |_| true,
            ),
            Decision::Fallback {
                runtime: "second".into(),
                reason: UnavailabilityReason::QuotaExhausted,
            }
        );

        // Once running on "second", list is exhausted: must settle, never loop back to "first".
        let mut on_second = fallback_task(json!({
            "runtime_fallback": {"runtimes": ["first", "second"]},
            "original_runtime": "primary",
            "runtime_fallback_tried": ["primary", "first"],
        }));
        on_second.agent_id = "second".into();
        assert_eq!(
            decide(
                &on_second,
                Some(UnavailabilityReason::Offline),
                AttemptSafety::NotDispatched,
                |_| true,
            ),
            Decision::Settle
        );
    }
}
