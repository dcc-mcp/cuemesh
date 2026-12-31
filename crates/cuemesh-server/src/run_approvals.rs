use super::*;
pub(crate) mod interactive;

const APPROVAL_TTL_SECS: i64 = 300;
const MAX_APPROVAL_TEXT_BYTES: usize = 64 * 1024;
pub(super) const SESSION_COMMAND_OPTION: &str = "allowCommandForSession";
pub(super) const SESSION_COMMAND_SCOPE: &str = "cuemesh_command";

type PendingMap = HashMap<(String, String), PendingApprovalEntry>;

#[derive(Clone, Default)]
pub(crate) struct PendingRunApprovals(Arc<Mutex<PendingMap>>, run_control::Pending);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ApprovalReply {
    pub(crate) option_id: String,
    value: Option<String>,
}

struct PendingApprovalEntry {
    slot: Arc<ApprovalSlot>,
    session_id: String,
    attempt: i64,
    bound_call: Option<String>,
    title: String,
    detail: String,
    /// True only when the structured approval contract explicitly declares a
    /// read-only tool scope (`toolCall.kind` is `read` or `search`). Never
    /// inferred from presentation title or description text.
    verified_read_only: bool,
    approval_kind: Option<String>,
    command_execution: Option<Value>,
    expires_at: String,
    expires_at_unix: i64,
    options: Vec<ApprovalOptionView>,
    value_option_ids: std::collections::HashSet<String>,
    text_option_ids: std::collections::HashSet<String>,
    sender: tokio::sync::oneshot::Sender<ApprovalReply>,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingApprovalInspect {
    pub(crate) registration: Uuid,
    pub(crate) bound_call: Option<String>,
    pub(crate) run_id: String,
    pub(crate) approval_id: String,
    pub(crate) title: String,
    pub(crate) detail: String,
    pub(crate) verified_read_only: bool,
    pub(crate) approval_kind: Option<String>,
    pub(crate) command_execution: Option<Value>,
    pub(crate) allow_option_id: Option<String>,
    pub(crate) deny_option_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PendingApprovalSummary {
    pub(crate) approval_id: String,
    pub(crate) session_id: String,
    pub(crate) run_id: String,
    pub(crate) title: String,
    pub(crate) detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) approval_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) command_execution: Option<Value>,
    pub(crate) options: Vec<ApprovalOptionView>,
    pub(crate) expires_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct ApprovalOptionView {
    pub(crate) id: String,
    pub(crate) label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) kind: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) accepts_text: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DecideRunApprovalInput {
    option_id: String,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    account_id: Option<String>,
}

// Each registration has its own identity, even if a run and approval ID are reused.
// The same mutex serializes writes for this registration only.
struct ApprovalSlot {
    key: (String, String),
    decision: Mutex<()>,
    resolution_id: Uuid,
}

impl ApprovalSlot {
    fn new(key: (String, String)) -> Arc<Self> {
        Arc::new(Self {
            key,
            decision: Mutex::new(()),
            resolution_id: Uuid::new_v4(),
        })
    }

    fn current<'a>(self: &Arc<Self>, pending: &'a PendingMap) -> Option<&'a PendingApprovalEntry> {
        pending
            .get(&self.key)
            .filter(|entry| Arc::ptr_eq(&entry.slot, self))
    }

    fn take(self: &Arc<Self>, pending: &mut PendingMap) -> Option<PendingApprovalEntry> {
        self.current(pending)?;
        pending.remove(&self.key)
    }
}

struct CleanupGuard {
    map: PendingRunApprovals,
    slot: Arc<ApprovalSlot>,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.map.0.try_lock() {
            let _ = self.slot.take(&mut guard);
        } else {
            let map = self.map.clone();
            let slot = self.slot.clone();
            tokio::spawn(async move {
                let mut guard = map.0.lock().await;
                let _ = slot.take(&mut guard);
            });
        }
    }
}

fn classify_approval_option(opt: &ApprovalOptionView) -> Option<&'static str> {
    // ACP kinds carry the decision. A label may describe the action's history
    // (for example, "Allow previously rejected command").
    if let Some(kind) = opt.kind.as_deref().and_then(approval_choice) {
        return Some(kind);
    }
    match (approval_choice(&opt.id), approval_choice(&opt.label)) {
        (Some(id), Some(label)) if id != label => None,
        (id, label) => id.or(label),
    }
}

fn approval_choice(value: &str) -> Option<&'static str> {
    match value.trim().to_ascii_lowercase().as_str() {
        "allow" | "allow_once" | "allow_always" | "allow once" | "allow always" | "approve"
        | "accept" | "acceptforsession" | "allow for session" => Some("allow"),
        "reject" | "reject_once" | "reject_always" | "reject once" | "reject always" | "deny"
        | "decline" | "cancel" => Some("deny"),
        _ => None,
    }
}

fn is_broad_allow_value(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "allow_always" | "allow always" | "acceptforsession" | "allow for session"
    )
}

fn is_one_time_allow_option(opt: &ApprovalOptionView) -> bool {
    if classify_approval_option(opt) != Some("allow") {
        return false;
    }
    if let Some(kind) = opt.kind.as_deref() {
        if approval_choice(kind) == Some("allow") {
            return !is_broad_allow_value(kind);
        }
    }
    !is_broad_allow_value(&opt.id) && !is_broad_allow_value(&opt.label)
}

fn classify_entry_option(
    entry: &PendingApprovalEntry,
    opt: &ApprovalOptionView,
) -> Option<&'static str> {
    // Opaque value-returning options (e.g. Pi `select`/`input`/`editor`) must
    // never be classified as allow/deny or exempt from DCC host verification.
    if entry.value_option_ids.contains(&opt.id) {
        return None;
    }
    classify_approval_option(opt)
}

fn task_bound_call(task: &TaskRecord) -> Option<String> {
    task.context
        .as_ref()
        .filter(|_| task.source == "live")
        .and_then(|ctx| ctx["attrs"]["call_id"].as_str())
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
}

// A one-turn spoken answer must never be widened to an "always" or session option.
fn one_time_voice_option(option: &ApprovalOptionView) -> bool {
    ![
        option.kind.as_deref().unwrap_or_default(),
        &option.id,
        &option.label,
    ]
    .iter()
    .any(|raw| {
        let key: String = raw
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
            .to_ascii_lowercase();
        key.contains("always")
            || key.contains("forsession")
            || key.contains("forthissession")
            || key.contains("permanent")
    })
}

pub(super) fn has_allow_option(request: &Value) -> bool {
    parse_permission_options(request)
        .iter()
        .any(|opt| is_one_time_allow_option(opt) && one_time_voice_option(opt))
}

fn verified_read_only_scope(params: &Value) -> bool {
    matches!(
        params
            .pointer("/toolCall/kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref(),
        Some("read" | "search")
    )
}

const COMMAND_EXECUTION_FIELDS: &[&str] = &[
    "session_scope",
    "network_target",
    "thread_id",
    "turn_id",
    "item_id",
    "approval_id",
    "kind",
    "environment_id",
    "command",
    "cwd",
    "reason",
    "identity_source",
];

fn sanitize_command_execution(params: &Value) -> Option<Value> {
    let cmd_exec = params.get("command_execution").and_then(Value::as_object)?;
    let mut sanitized = serde_json::Map::new();
    for &key in COMMAND_EXECUTION_FIELDS {
        let Some(val) = cmd_exec.get(key) else {
            continue;
        };
        let value = match val {
            Value::String(text)
                if key == "session_scope"
                    && !matches!(text.as_str(), "native_thread" | SESSION_COMMAND_SCOPE) =>
            {
                continue
            }
            Value::String(text) if matches!(key, "command" | "cwd" | "reason") => {
                json!(redact_secrets(text))
            }
            Value::String(text) => json!(text),
            Value::Null => Value::Null,
            // Drop nested objects, arrays, numbers, and booleans (CWE-312).
            _ => continue,
        };
        sanitized.insert(key.to_owned(), value);
    }
    Some(Value::Object(sanitized))
}

/// A checked selection; commit still fences expiry, call closure and run cancellation.
pub(crate) struct PreparedApproval {
    require_unique_voice: bool,
    slot: Arc<ApprovalSlot>,
    task: TaskRecord,
    chosen: Option<String>,
    expires_at_unix: i64,
    value: Option<String>,
    source: String,
    decided_by: String,
    approval_kind: Option<String>,
    command_execution: Option<Value>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum VoiceChoiceError {
    Foreign,
    Ambiguous,
}

impl PreparedApproval {
    pub(crate) fn matches_registration(&self, pending: &PendingApprovalInspect) -> bool {
        self.slot.resolution_id == pending.registration
    }

    pub(crate) fn spoken(mut self) -> Self {
        self.require_unique_voice = true;
        self
    }
}

impl PendingRunApprovals {
    pub(super) fn controls(&self) -> &run_control::Pending {
        &self.1
    }

    pub(crate) async fn cancel_for_run(&self, run_id: &str) -> usize {
        let mut guard = self.0.lock().await;
        let before = guard.len();
        guard.retain(|(rid, _), _| rid != run_id);
        before.saturating_sub(guard.len())
    }

    #[cfg(test)]
    pub(crate) async fn cancel_for_session(&self, session_id: &str) -> usize {
        let mut guard = self.0.lock().await;
        let before = guard.len();
        guard.retain(|_, entry| entry.session_id != session_id || entry.bound_call.is_some());
        before.saturating_sub(guard.len())
    }

    pub(crate) async fn cancel_for_call(&self, session_id: &str, call_id: &str) {
        self.0.lock().await.retain(|_, entry| {
            entry.session_id != session_id || entry.bound_call.as_deref() != Some(call_id)
        });
    }

    #[cfg(test)]
    pub(crate) async fn peek_for_call(
        &self,
        session_id: &str,
        bound_call: Option<&str>,
    ) -> Option<PendingApprovalInspect> {
        self.voice_candidate(session_id, bound_call, None)
            .await
            .ok()
            .flatten()
    }

    /// An unqualified spoken answer addresses exactly one active registration.
    /// An explicit card selection must match both IDs within this call.
    pub(crate) async fn voice_candidate(
        &self,
        session_id: &str,
        bound_call: Option<&str>,
        explicit: Option<(&str, &str)>,
    ) -> Result<Option<PendingApprovalInspect>, VoiceChoiceError> {
        let now = Utc::now().timestamp();
        let guard = self.0.lock().await;
        let mut foreign = false;
        let mut selected = None;
        for ((run_id, approval_id), entry) in guard.iter() {
            if entry.session_id != session_id
                || entry.expires_at_unix <= now
                || entry.sender.is_closed()
                || explicit.is_some_and(|(run, id)| run != run_id || id != approval_id)
            {
                continue;
            }
            if entry.bound_call.as_deref() != bound_call {
                foreign = true;
                continue;
            }
            if selected.is_some() {
                return Err(VoiceChoiceError::Ambiguous);
            }
            let choice = |decision| {
                let mut matches = entry.options.iter().filter(|o| {
                    one_time_voice_option(o)
                        && classify_entry_option(entry, o) == Some(decision)
                        && (decision != "allow" || is_one_time_allow_option(o))
                });
                let option = matches.next()?;
                matches.next().is_none().then(|| option.id.clone())
            };
            selected = Some(PendingApprovalInspect {
                registration: entry.slot.resolution_id,
                approval_kind: entry.approval_kind.clone(),
                command_execution: entry.command_execution.clone(),
                bound_call: entry.bound_call.clone(),
                run_id: run_id.clone(),
                approval_id: approval_id.clone(),
                title: entry.title.clone(),
                detail: entry.detail.clone(),
                verified_read_only: entry.verified_read_only,
                allow_option_id: choice("allow"),
                deny_option_id: choice("deny"),
            });
        }
        if selected.is_none() && foreign {
            return Err(VoiceChoiceError::Foreign);
        }
        Ok(selected)
    }

    /// Resolve a pending ACP run approval while enforcing agreement with an
    /// explicit `allow` / `deny` decision. Rejects mismatched `option_id`
    /// selections (e.g. passing an allow option to `sa_run(deny)`).
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(crate) async fn resolve_pending_with_decision(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        source: &'static str,
        actor: &str,
    ) -> Result<Option<String>, ServerError> {
        self.resolve_pending_with_value(
            state,
            run_id,
            approval_id,
            option_id,
            decision,
            None,
            source,
            actor,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(crate) async fn resolve_pending_with_value(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        value: Option<&str>,
        source: &'static str,
        actor: &str,
    ) -> Result<Option<String>, ServerError> {
        let Some(prepared) = self
            .prepare_decision_with_value(
                state,
                run_id,
                approval_id,
                option_id,
                decision,
                value,
                None,
                source,
                actor,
            )
            .await?
        else {
            return Ok(None);
        };
        self.commit_decision(state, prepared).await.map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_decision(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        source: &'static str,
        actor: &str,
    ) -> Result<Option<PreparedApproval>, ServerError> {
        self.prepare_decision_with_value(
            state,
            run_id,
            approval_id,
            option_id,
            decision,
            None,
            None,
            source,
            actor,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_decision_with_value(
        &self,
        state: &AppState,
        run_id: &str,
        approval_id: &str,
        option_id: Option<&str>,
        decision: Option<&str>,
        value: Option<&str>,
        card_session: Option<&str>,
        source: &str,
        actor: &str,
    ) -> Result<Option<PreparedApproval>, ServerError> {
        let guard = self.0.lock().await;
        let key = (run_id.to_owned(), approval_id.to_owned());
        let Some(existing) = guard.get(&key) else {
            return Ok(None);
        };
        if existing.expires_at_unix <= Utc::now().timestamp() || existing.sender.is_closed() {
            return Err(ServerError::NotFound(approval_id.to_owned()));
        }

        let chosen = if let Some(oid) = option_id.map(str::trim).filter(|s| !s.is_empty()) {
            let Some(opt) = existing.options.iter().find(|o| o.id == oid) else {
                return Err(ServerError::InvalidRequest(format!(
                    "option_id '{oid}' is not a valid option for approval '{approval_id}'"
                )));
            };
            if let Some(dec) = decision {
                if classify_entry_option(existing, opt) != Some(dec) {
                    return Err(ServerError::InvalidRequest(format!(
                        "option_id '{oid}' does not confirm decision '{dec}'"
                    )));
                }
            }
            oid.to_owned()
        } else if let Some(dec) = decision {
            let matched = existing
                .options
                .iter()
                .find(|o| classify_entry_option(existing, o) == Some(dec))
                .map(|o| o.id.clone());
            let Some(oid) = matched else {
                return Err(ServerError::InvalidRequest(format!(
                    "no ACP approval option matches decision '{dec}' for approval '{approval_id}'"
                )));
            };
            oid
        } else {
            return Err(ServerError::InvalidRequest(
                "option_id or decision ('allow' | 'deny') is required".into(),
            ));
        };

        let scope = existing
            .command_execution
            .as_ref()
            .and_then(|identity| identity["session_scope"].as_str());
        if (chosen == SESSION_COMMAND_OPTION
            || (chosen == "acceptForSession" && scope == Some("native_thread")))
            && card_session != Some(existing.session_id.as_str())
        {
            return Err(ServerError::Conflict(
                "Session approval requires the current session".into(),
            ));
        }
        if chosen == SESSION_COMMAND_OPTION
            && (actor != "local-owner"
                || !runtime_policy::local_policy_environment(state)
                || scope != Some(SESSION_COMMAND_SCOPE))
        {
            return Err(ServerError::Forbidden);
        }
        let accepted_value = match value {
            Some(_) if !existing.text_option_ids.contains(&chosen) => {
                return Err(ServerError::InvalidRequest(format!(
                    "option_id '{chosen}' does not accept text input"
                )));
            }
            Some(text) if text.len() > MAX_APPROVAL_TEXT_BYTES => {
                return Err(ServerError::InvalidRequest(
                    "approval text value exceeds 64 KiB limit".into(),
                ));
            }
            Some(text) => Some(text.to_owned()),
            None if existing.text_option_ids.contains(&chosen) => {
                return Err(ServerError::InvalidRequest(format!(
                    "value is required for option_id '{chosen}'"
                )));
            }
            None => None,
        };

        // Only a known rejection can bypass process verification. The HTTP,
        // MCP and voice paths must all check the same execution attempt.
        let declining = existing
            .options
            .iter()
            .find(|opt| opt.id == chosen)
            .and_then(|opt| classify_entry_option(existing, opt))
            == Some("deny");
        let attempt = existing.attempt;
        let expires_at_unix = existing.expires_at_unix;
        let slot = existing.slot.clone();
        let approval_kind = existing.approval_kind.clone();
        let command_execution = existing.command_execution.clone();
        drop(guard);

        let task = state
            .store
            .get_task(run_id)
            .await?
            .filter(|t| t.status == "running" && t.attempts == attempt)
            .ok_or_else(|| ServerError::NotFound(approval_id.to_owned()))?;
        if !declining {
            dcc_context::verify_run_host(state, &task).await?;
        }
        Ok(Some(PreparedApproval {
            require_unique_voice: false,
            slot,
            task,
            chosen: Some(chosen),
            expires_at_unix,
            value: accepted_value,
            source: source.into(),
            decided_by: actor.to_owned(),
            approval_kind,
            command_execution,
        }))
    }

    /// A spoken denial on an opaque card must not select an unknown option.
    /// Fence the exact slot and drop that one sender after the durable receipt.
    pub(crate) async fn dismiss_voice_request(
        &self,
        state: &AppState,
        pending: &PendingApprovalInspect,
        actor: &str,
    ) -> Result<(), ServerError> {
        let key = (pending.run_id.clone(), pending.approval_id.clone());
        let missing = || ServerError::NotFound(pending.approval_id.clone());
        let (slot, attempt, expires_at_unix, approval_kind, command_execution) = {
            let map = self.0.lock().await;
            let entry = map.get(&key).ok_or_else(missing)?;
            if entry.slot.resolution_id != pending.registration
                || entry.bound_call != pending.bound_call
                || entry
                    .options
                    .iter()
                    .any(|o| classify_entry_option(entry, o) == Some("deny"))
            {
                return Err(missing());
            }
            (
                entry.slot.clone(),
                entry.attempt,
                entry.expires_at_unix,
                entry.approval_kind.clone(),
                entry.command_execution.clone(),
            )
        };
        let task = state
            .store
            .get_task(&pending.run_id)
            .await?
            .filter(|t| t.status == "running" && t.attempts == attempt)
            .ok_or_else(missing)?;
        self.commit_decision(
            state,
            PreparedApproval {
                require_unique_voice: true,
                slot,
                task,
                expires_at_unix,
                chosen: None,
                value: None,
                source: "voice".into(),
                decided_by: actor.into(),
                approval_kind,
                command_execution,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn commit_decision(
        &self,
        state: &AppState,
        prepared: PreparedApproval,
    ) -> Result<String, ServerError> {
        let chosen = prepared.chosen.clone();
        let decision = run_control::Decision {
            card_session: None,
            approval_id: prepared.slot.key.1.clone(),
            option_id: chosen.clone(),
            value: prepared.value.clone(),
            decision: chosen.is_none().then(|| "deny".into()),
        };
        run_control::resolve_prepared(
            state,
            &prepared.task.id.clone(),
            prepared.decided_by.clone(),
            &prepared.source.clone(),
            decision,
            prepared,
        )
        .await?;
        Ok(chosen.unwrap_or_default())
    }

    pub(crate) async fn commit_control(
        &self,
        state: &AppState,
        prepared: PreparedApproval,
        control: cuemesh_persist::run_control::Control,
    ) -> Result<Value, ServerError> {
        let mut receipt = None;
        let slot = &prepared.slot;
        let session_id = prepared
            .task
            .session_id
            .as_deref()
            .ok_or_else(|| ServerError::NotFound(slot.key.1.clone()))?;
        let write = async {
            let mut resolved_payload = json!({
                "session_id": session_id,
                "run_id": slot.key.0,
                "attempt": prepared.task.attempts,
                "approval_id": slot.key.1,
                "option_id": prepared.chosen,
                "source": prepared.source,
                "decided_by": prepared.decided_by,
            });
            if let Some(ref kind) = prepared.approval_kind {
                resolved_payload["approval_kind"] = json!(kind);
            }
            if let Some(ref cmd_exec) = prepared.command_execution {
                resolved_payload["command_execution"] = cmd_exec.clone();
            }
            let mut resolved = event(session_id, "prompt.approval.resolved", resolved_payload);
            // A lost receipt must not produce a second durable decision on retry.
            resolved.id = format!("evt_{}", slot.resolution_id.simple());
            let result = state
                .store
                .apply_control(
                    control,
                    cuemesh_persist::run_control::Effect::RuntimeDecision {
                        task: Box::new(prepared.task.clone()),
                        event: resolved,
                        expires_at_unix: prepared.expires_at_unix,
                    },
                )
                .await?;
            let accepted = !result.replay && result.receipt["outcome"] == "resolved";
            receipt = Some(result.receipt);
            Ok(accepted)
        };
        self.persist_decision(&prepared, write).await?;
        receipt.ok_or_else(|| ServerError::NotFound(slot.key.1.clone()))
    }

    async fn persist_decision(
        &self,
        prepared: &PreparedApproval,
        write: impl std::future::Future<Output = Result<bool, PersistError>>,
    ) -> Result<(), ServerError> {
        let slot = &prepared.slot;
        let missing = || ServerError::NotFound(slot.key.1.clone());
        let _writing = slot.decision.try_lock().map_err(|_| missing())?;
        let active = |entry: &PendingApprovalEntry| {
            entry.attempt == prepared.task.attempts
                && prepared.task.session_id.as_deref() == Some(entry.session_id.as_str())
                && entry.expires_at_unix > Utc::now().timestamp()
                && !entry.sender.is_closed()
        };
        let expires_at = {
            let pending = self.0.lock().await;
            let entry = slot
                .current(&pending)
                .filter(|e| active(e))
                .ok_or_else(missing)?;
            // A second card can arrive while the native host is being verified.
            // Never change which request a spoken decision would address.
            if prepared.require_unique_voice
                && pending.values().any(|other| {
                    !Arc::ptr_eq(&other.slot, slot)
                        && other.session_id == entry.session_id
                        && other.bound_call == entry.bound_call
                        && other.expires_at_unix > Utc::now().timestamp()
                        && !other.sender.is_closed()
                })
            {
                return Err(ServerError::InvalidRequest(
                    "Choose one pending approval card".into(),
                ));
            }
            entry.expires_at_unix
        };

        // A failed write releases only this registration's reservation. No
        // entry is reinserted, so cancellations and replacements always win.
        let remaining = expires_at - Utc::now().timestamp();
        if remaining <= 0 {
            return Err(missing());
        }
        let stored = timeout(Duration::from_secs(remaining as u64), write)
            .await
            .map_err(|_| missing())??;
        let mut pending = self.0.lock().await;
        let entry = slot.take(&mut pending).ok_or_else(missing)?;
        // A false receipt fences a stopped or superseded attempt permanently.
        if !stored || !active(&entry) {
            return Err(missing());
        }
        if let Some(option_id) = &prepared.chosen {
            entry
                .sender
                .send(ApprovalReply {
                    option_id: option_id.clone(),
                    value: prepared.value.clone(),
                })
                .map_err(|_| missing())?;
        }
        Ok(())
    }

    pub(crate) async fn for_session(&self, session_id: &str) -> Vec<PendingApprovalSummary> {
        let now_unix = Utc::now().timestamp();
        let guard = self.0.lock().await;
        guard
            .iter()
            .filter(|(_, entry)| entry.session_id == session_id && entry.expires_at_unix > now_unix)
            .map(|((run_id, approval_id), entry)| PendingApprovalSummary {
                approval_id: approval_id.clone(),
                session_id: entry.session_id.clone(),
                run_id: run_id.clone(),
                title: entry.title.clone(),
                detail: entry.detail.clone(),
                approval_kind: entry.approval_kind.clone(),
                command_execution: entry.command_execution.clone(),
                options: entry.options.clone(),
                expires_at: entry.expires_at.clone(),
            })
            .collect()
    }
}

fn parse_permission_options(params: &Value) -> Vec<ApprovalOptionView> {
    let Some(items) = params.get("options").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let id = item
            .get("optionId")
            .or_else(|| item.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let label = item
            .get("name")
            .or_else(|| item.get("label"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let (Some(id), Some(label)) = (id, label) {
            let kind = item
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            out.push(ApprovalOptionView {
                id: id.to_owned(),
                label: label.to_owned(),
                kind,
                accepts_text: false,
            });
        }
    }
    out
}

pub(super) async fn request_acp_permission(
    sink: DeltaSink<'_>,
    params: &Value,
    activity: Option<&turn_timeouts::TurnActivity>,
) -> Result<Option<Value>, ServerError> {
    request_permission(sink, params, activity, false).await
}

/// Only the Codex adapter can attest a reusable native thread. Generic ACP
/// JSON cannot opt itself in by copying the display fields.
pub(super) async fn request_codex_permission(
    sink: DeltaSink<'_>,
    params: &Value,
) -> Result<Option<Value>, ServerError> {
    request_permission(sink, params, None, true).await
}

async fn request_permission(
    sink: DeltaSink<'_>,
    params: &Value,
    activity: Option<&turn_timeouts::TurnActivity>,
    native_identity: bool,
) -> Result<Option<Value>, ServerError> {
    let options = parse_permission_options(params);
    let mut seen = std::collections::HashSet::new();
    if options.iter().any(|opt| !seen.insert(&opt.id)) {
        // A duplicate identifier cannot communicate which option was selected.
        return Ok(Some(json!({"outcome": "cancelled"})));
    }
    if options.is_empty() {
        return Ok(None);
    }
    let session_id = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let approval_id = format!("appr_{}", Uuid::new_v4().simple());
    let expires_dt = Utc::now() + ChronoDuration::seconds(APPROVAL_TTL_SECS);
    let expires_at = expires_dt.to_rfc3339();
    let expires_at_unix = expires_dt.timestamp();
    let title = params
        .pointer("/toolCall/title")
        .or_else(|| params.get("title"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Approve runtime action");
    let detail = params
        .pointer("/toolCall/description")
        .or_else(|| params.pointer("/toolCall/kind"))
        .or_else(|| params.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let verified_read_only = verified_read_only_scope(params);
    let approval_kind = params
        .get("approval_kind")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut command_execution = sanitize_command_execution(params);
    if !native_identity {
        if let Some(Value::Object(identity)) = &mut command_execution {
            identity.remove("session_scope");
            identity.remove("network_target");
        }
    }
    let (sender, receiver) = tokio::sync::oneshot::channel::<ApprovalReply>();
    let slot = ApprovalSlot::new((sink.task.id.clone(), approval_id.clone()));
    sink.approvals.0.lock().await.insert(
        slot.key.clone(),
        PendingApprovalEntry {
            slot: slot.clone(),
            session_id: session_id.to_owned(),
            attempt: sink.task.attempts,
            bound_call: task_bound_call(sink.task),
            title: title.to_owned(),
            detail: detail.to_owned(),
            verified_read_only,
            approval_kind: approval_kind.clone(),
            command_execution: command_execution.clone(),
            expires_at: expires_at.clone(),
            expires_at_unix,
            options: options.clone(),
            value_option_ids: std::collections::HashSet::new(),
            text_option_ids: std::collections::HashSet::new(),
            sender,
        },
    );
    let _guard = CleanupGuard {
        map: sink.approvals.clone(),
        slot,
    };

    let mut payload = json!({
        "session_id": session_id,
        "run_id": sink.task.id,
        "attempt": sink.task.attempts,
        "approval_id": approval_id,
        "title": redact_secrets(title),
        "detail": redact_secrets(detail),
        "verified_read_only": verified_read_only,
        "expires_at": expires_at,
        "options": options,
    });
    if let Some(ref kind) = approval_kind {
        payload["approval_kind"] = json!(kind);
    }
    if let Some(ref cmd_exec) = command_execution {
        payload["command_execution"] = cmd_exec.clone();
    }
    let requested = event(session_id, "prompt.approval.requested", payload);
    if !sink
        .store
        .append_prompt_delta(sink.task, &requested)
        .await?
    {
        return Err(ServerError::InvalidRequest("run stopped".into()));
    }

    let waiting = activity.map(turn_timeouts::TurnActivity::begin_waiting);
    let decision = timeout(Duration::from_secs(APPROVAL_TTL_SECS as u64), receiver).await;
    drop(waiting);
    match decision {
        Ok(Ok(selected)) => Ok(Some(json!({
            "outcome": "selected",
            "optionId": selected.option_id,
        }))),
        Ok(Err(_)) => Err(ServerError::InvalidRequest("run stopped".into())),
        Err(_) => {
            let mut expired_payload = json!({"run_id":sink.task.id,"attempt":sink.task.attempts,
                "approval_id":approval_id,"outcome":"expired"});
            if let Some(ref kind) = approval_kind {
                expired_payload["approval_kind"] = json!(kind);
            }
            if let Some(ref cmd_exec) = command_execution {
                expired_payload["command_execution"] = cmd_exec.clone();
            }
            let expired = event(session_id, "prompt.approval.resolved", expired_payload);
            if !sink.store.append_prompt_delta(sink.task, &expired).await? {
                return Err(ServerError::InvalidRequest("run stopped".into()));
            }
            Ok(Some(json!({ "outcome": "cancelled" })))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PiUiReplyKind {
    Value(String),
    Confirmed(bool),
    Cancelled,
}

#[derive(Clone, Debug)]
struct PiUiPlan {
    title: String,
    detail: String,
    options: Vec<ApprovalOptionView>,
    replies: HashMap<String, PiUiReplyKind>,
    value_option_ids: std::collections::HashSet<String>,
    text_option_ids: std::collections::HashSet<String>,
}

impl PiUiReplyKind {
    fn into_wire(self, request_id: &str) -> Value {
        match self {
            Self::Value(value) => json!({
                "type": "extension_ui_response",
                "id": request_id,
                "value": value,
            }),
            Self::Confirmed(confirmed) => json!({
                "type": "extension_ui_response",
                "id": request_id,
                "confirmed": confirmed,
            }),
            Self::Cancelled => json!({
                "type": "extension_ui_response",
                "id": request_id,
                "cancelled": true,
            }),
        }
    }
}

fn is_pi_fire_and_forget_method(method: &str) -> bool {
    matches!(
        method,
        "notify" | "setStatus" | "setWidget" | "setTitle" | "set_editor_text"
    )
}

fn build_pi_select_options(
    params: &Value,
) -> (
    Vec<ApprovalOptionView>,
    HashMap<String, PiUiReplyKind>,
    std::collections::HashSet<String>,
) {
    let mut out = Vec::new();
    let mut replies = HashMap::new();
    let mut value_option_ids = std::collections::HashSet::new();
    if let Some(items) = params.get("options").and_then(Value::as_array) {
        for (index, item) in items.iter().enumerate() {
            let (raw_value, raw_label) = if let Some(text) = item.as_str() {
                let trimmed = text.trim();
                let label = if trimmed.is_empty() {
                    format!("Option {}", index + 1)
                } else {
                    trimmed.to_owned()
                };
                (text.to_owned(), label)
            } else {
                let Some(raw) = item
                    .get("value")
                    .or_else(|| item.get("id"))
                    .and_then(Value::as_str)
                else {
                    continue;
                };
                let label = item
                    .get("label")
                    .or_else(|| item.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| raw.trim());
                if label.is_empty() {
                    continue;
                }
                (raw.to_owned(), label.to_owned())
            };
            // Always use opaque option IDs so raw values (secrets or deny/cancel
            // strings) never leak into events/summaries or alter decision semantics.
            let id = format!("option_{index}");
            value_option_ids.insert(id.clone());
            replies.insert(id.clone(), PiUiReplyKind::Value(raw_value));
            out.push(ApprovalOptionView {
                id,
                label: redact_secrets(&raw_label),
                kind: None,
                accepts_text: false,
            });
        }
    }
    (out, replies, value_option_ids)
}

fn plan_pi_ui_dialog(params: &Value) -> Option<PiUiPlan> {
    let method = params
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("confirm");
    if is_pi_fire_and_forget_method(method) {
        return None;
    }
    let title = redact_secrets(
        params
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Approve pi extension request"),
    );
    let detail = redact_secrets(
        params
            .get("message")
            .or_else(|| params.get("prefill"))
            .or_else(|| params.get("placeholder"))
            .or_else(|| params.get("detail"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    );

    match method {
        "confirm" => {
            let options = vec![
                ApprovalOptionView {
                    id: "confirm".into(),
                    label: "Confirm".into(),
                    kind: Some("allow_once".into()),
                    accepts_text: false,
                },
                ApprovalOptionView {
                    id: "deny".into(),
                    label: "Deny".into(),
                    kind: Some("reject_once".into()),
                    accepts_text: false,
                },
                ApprovalOptionView {
                    id: "cancel".into(),
                    label: "Cancel".into(),
                    kind: Some("cancel".into()),
                    accepts_text: false,
                },
            ];
            let replies = HashMap::from([
                ("confirm".into(), PiUiReplyKind::Confirmed(true)),
                ("deny".into(), PiUiReplyKind::Confirmed(false)),
                ("cancel".into(), PiUiReplyKind::Cancelled),
            ]);
            Some(PiUiPlan {
                title,
                detail,
                options,
                replies,
                value_option_ids: std::collections::HashSet::new(),
                text_option_ids: std::collections::HashSet::new(),
            })
        }
        "select" => {
            let (mut options, mut replies, value_option_ids) = build_pi_select_options(params);
            if options.is_empty() {
                return Some(PiUiPlan {
                    title,
                    detail,
                    options: Vec::new(),
                    replies,
                    value_option_ids,
                    text_option_ids: std::collections::HashSet::new(),
                });
            }
            options.push(ApprovalOptionView {
                id: "cancel".into(),
                label: "Cancel".into(),
                kind: Some("cancel".into()),
                accepts_text: false,
            });
            replies.insert("cancel".into(), PiUiReplyKind::Cancelled);
            Some(PiUiPlan {
                title,
                detail,
                options,
                replies,
                value_option_ids,
                text_option_ids: std::collections::HashSet::new(),
            })
        }
        "editor" => {
            let mut options = Vec::new();
            let mut replies = HashMap::new();
            let mut value_option_ids = std::collections::HashSet::new();
            let mut text_option_ids = std::collections::HashSet::new();
            if let Some(prefill) = params.get("prefill").and_then(Value::as_str) {
                options.push(ApprovalOptionView {
                    id: "accept_prefill".into(),
                    label: "Submit prefill".into(),
                    kind: None,
                    accepts_text: false,
                });
                value_option_ids.insert("accept_prefill".into());
                replies.insert(
                    "accept_prefill".into(),
                    PiUiReplyKind::Value(prefill.to_owned()),
                );
            } else {
                options.push(ApprovalOptionView {
                    id: "submit_empty".into(),
                    label: "Submit empty".into(),
                    kind: None,
                    accepts_text: false,
                });
                value_option_ids.insert("submit_empty".into());
                replies.insert("submit_empty".into(), PiUiReplyKind::Value(String::new()));
            }
            options.push(ApprovalOptionView {
                id: "submit_text".into(),
                label: "Submit text".into(),
                kind: None,
                accepts_text: true,
            });
            value_option_ids.insert("submit_text".into());
            text_option_ids.insert("submit_text".into());
            options.push(ApprovalOptionView {
                id: "cancel".into(),
                label: "Cancel".into(),
                kind: Some("cancel".into()),
                accepts_text: false,
            });
            replies.insert("cancel".into(), PiUiReplyKind::Cancelled);
            Some(PiUiPlan {
                title,
                detail,
                options,
                replies,
                value_option_ids,
                text_option_ids,
            })
        }
        // `input` and any future interactive dialog methods require an explicit
        // user decision and never resolve implicitly to an approval.
        _ => {
            let options = vec![
                ApprovalOptionView {
                    id: "submit_empty".into(),
                    label: "Submit empty".into(),
                    kind: None,
                    accepts_text: false,
                },
                ApprovalOptionView {
                    id: "submit_text".into(),
                    label: "Submit text".into(),
                    kind: None,
                    accepts_text: true,
                },
                ApprovalOptionView {
                    id: "cancel".into(),
                    label: "Cancel".into(),
                    kind: Some("cancel".into()),
                    accepts_text: false,
                },
            ];
            let replies = HashMap::from([
                ("submit_empty".into(), PiUiReplyKind::Value(String::new())),
                ("cancel".into(), PiUiReplyKind::Cancelled),
            ]);
            let value_option_ids =
                std::collections::HashSet::from(["submit_empty".into(), "submit_text".into()]);
            let text_option_ids = std::collections::HashSet::from(["submit_text".into()]);
            Some(PiUiPlan {
                title,
                detail,
                options,
                replies,
                value_option_ids,
                text_option_ids,
            })
        }
    }
}

/// Surface a pi `extension_ui_request` through the existing pending approval /
/// input request path. Fire-and-forget notifications (`notify`, `setStatus`,
/// `setWidget`, `setTitle`, `set_editor_text`) return `Ok(None)` because Pi expects
/// no response. Dialog methods (`select`, `confirm`, `input`, `editor`) block
/// until resolved or expired and return a complete `extension_ui_response` frame.
pub(super) async fn request_pi_ui_request(
    sink: DeltaSink<'_>,
    params: &Value,
) -> Result<Option<Value>, ServerError> {
    let Some(plan) = plan_pi_ui_dialog(params) else {
        return Ok(None);
    };
    let request_id = params
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ServerError::InvalidRequest("pi extension_ui_request requires a string id".into())
        })?;
    if plan.options.is_empty() {
        return Ok(Some(PiUiReplyKind::Cancelled.into_wire(request_id)));
    }
    let session_id = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let approval_id = format!("appr_{}", Uuid::new_v4().simple());
    let max_ttl = Duration::from_secs(APPROVAL_TTL_SECS as u64);
    let wait_duration = params
        .get("timeout")
        .and_then(Value::as_u64)
        .filter(|&ms| ms > 0)
        .map(|ms| Duration::from_millis(ms).min(max_ttl))
        .unwrap_or(max_ttl);
    let ttl_ms = i64::try_from(wait_duration.as_millis()).unwrap_or(APPROVAL_TTL_SECS * 1000);
    let expires_dt = Utc::now() + ChronoDuration::milliseconds(ttl_ms.max(1_000));
    let expires_at = expires_dt.to_rfc3339();
    let expires_at_unix = expires_dt.timestamp();
    let (sender, receiver) = tokio::sync::oneshot::channel::<ApprovalReply>();
    let slot = ApprovalSlot::new((sink.task.id.clone(), approval_id.clone()));
    sink.approvals.0.lock().await.insert(
        slot.key.clone(),
        PendingApprovalEntry {
            slot: slot.clone(),
            session_id: session_id.to_owned(),
            attempt: sink.task.attempts,
            bound_call: task_bound_call(sink.task),
            title: plan.title.clone(),
            detail: plan.detail.clone(),
            verified_read_only: false,
            approval_kind: None,
            command_execution: None,
            expires_at: expires_at.clone(),
            expires_at_unix,
            options: plan.options.clone(),
            value_option_ids: plan.value_option_ids.clone(),
            text_option_ids: plan.text_option_ids.clone(),
            sender,
        },
    );
    let _guard = CleanupGuard {
        map: sink.approvals.clone(),
        slot,
    };
    let requested = event(
        session_id,
        "prompt.approval.requested",
        json!({
            "run_id": sink.task.id,
            "attempt": sink.task.attempts,
            "approval_id": approval_id,
            "provider": "pi-rpc",
            "title": plan.title,
            "detail": plan.detail,
            "expires_at": expires_at,
            "options": plan.options,
        }),
    );
    if !sink
        .store
        .append_prompt_delta(sink.task, &requested)
        .await?
    {
        return Err(ServerError::InvalidRequest("run stopped".into()));
    }
    match timeout(wait_duration, receiver).await {
        Ok(Ok(selected)) => {
            run_control::wait_for_runtime(sink.store, sink.task).await?;
            let reply = if let (Some(text), true) = (
                selected.value,
                plan.text_option_ids.contains(&selected.option_id),
            ) {
                PiUiReplyKind::Value(text)
            } else {
                plan.replies
                    .get(&selected.option_id)
                    .cloned()
                    .unwrap_or(PiUiReplyKind::Cancelled)
            };
            Ok(Some(reply.into_wire(request_id)))
        }
        Ok(Err(_)) => Err(ServerError::InvalidRequest("run stopped".into())),
        Err(_) => {
            let expired = event(
                session_id,
                "prompt.approval.resolved",
                json!({"run_id":sink.task.id,"attempt":sink.task.attempts,
                    "approval_id":approval_id,"outcome":"expired"}),
            );
            if !sink.store.append_prompt_delta(sink.task, &expired).await? {
                return Err(ServerError::InvalidRequest("run stopped".into()));
            }
            Ok(Some(PiUiReplyKind::Cancelled.into_wire(request_id)))
        }
    }
}

pub(super) async fn decide(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path((run_id, approval_id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<DecideRunApprovalInput>,
) -> Result<Json<Value>, ServerError> {
    let actor = crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
    let target = crate::owner_approval_scope(&state, input.account_id.as_deref()).await?;
    // Return the stored identity, never an echo of a client-provided scope.
    // Older clients can still submit one-shot decisions using just the callback.
    let session = target
        .store
        .get_task(&run_id)
        .await?
        .and_then(|task| task.session_id);
    if input
        .session_id
        .as_ref()
        .is_some_and(|id| id.is_empty() || Some(id) != session.as_ref())
    {
        return Err(ServerError::Conflict("Approval session changed".into()));
    }
    let key = input.idempotency_key.as_deref().or(request_key(&headers)?);
    let receipt = run_control::submit(
        &target,
        &run_id,
        run_control::Caller::new(&principal, "http"),
        key,
        run_control::Signal::ApprovalDecision(run_control::Decision {
            card_session: input.session_id,
            approval_id: approval_id.clone(),
            option_id: Some(input.option_id.clone()),
            value: input.value,
            decision: None,
        }),
    )
    .await?;
    if receipt["outcome"] != "resolved" {
        return Err(ServerError::NotFound(approval_id));
    }
    Ok(Json(json!({
        "run_id": run_id,
        "approval_id": approval_id,
        "option_id": input.option_id,
        "session_id": session,
        "status": "resolved",
        "decided_by": actor,
        "control": receipt,
    })))
}

/// `GET /api/v1/sessions/{id}/approvals` — list active pending approvals for a session.
pub(super) async fn list_for_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = state
        .store
        .get_session(&session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("session '{session_id}' not found")))?;
    let approvals = state.pending_run_approvals.for_session(&session.id).await;
    Ok(Json(json!({
        "session_id": session.id,
        "approvals": approvals,
    })))
}

#[cfg(test)]
impl PendingRunApprovals {
    /// Register a live pending run approval for contract tests.
    pub(crate) async fn register_test_approval(
        &self,
        run_id: &str,
        approval_id: &str,
    ) -> tokio::sync::oneshot::Receiver<ApprovalReply> {
        self.register_test_approval_for_call(run_id, approval_id, None, None)
            .await
    }

    /// Register a pending run approval bound to a specific session and live call.
    pub(crate) async fn register_test_approval_for_call(
        &self,
        run_id: &str,
        approval_id: &str,
        session_id: Option<&str>,
        bound_call: Option<&str>,
    ) -> tokio::sync::oneshot::Receiver<ApprovalReply> {
        let key = (run_id.to_owned(), approval_id.to_owned());
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let expires_at_unix = Utc::now().timestamp() + APPROVAL_TTL_SECS;
        let entry = PendingApprovalEntry {
            slot: ApprovalSlot::new(key.clone()),
            session_id: session_id.unwrap_or("session_gate").into(),
            attempt: 1,
            bound_call: bound_call.map(str::to_owned),
            title: "export scene".into(),
            detail: "human approval required".into(),
            verified_read_only: false,
            approval_kind: None,
            command_execution: None,
            expires_at: Utc::now().to_rfc3339(),
            expires_at_unix,
            options: vec![
                ApprovalOptionView {
                    id: "allow_once".into(),
                    label: "Allow once".into(),
                    kind: Some("allow_once".into()),
                    accepts_text: false,
                },
                ApprovalOptionView {
                    id: "reject_once".into(),
                    label: "Reject".into(),
                    kind: Some("reject_once".into()),
                    accepts_text: false,
                },
            ],
            value_option_ids: std::collections::HashSet::new(),
            text_option_ids: std::collections::HashSet::new(),
            sender,
        };
        self.0.lock().await.insert(key, entry);
        receiver
    }
}

#[cfg(test)]
mod tests;
