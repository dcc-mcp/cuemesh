//! Account-local, turn-bound Desktop actions. Private requests never enter
//! the broadcast stream, replay history, workspace traces or provider tools.
use super::{
    append_trace_event, invalid, json, surface_bridge, workspace_root, Ordering, Scope,
    ServerError, Value,
};
use contract::{Request, SCOPED};
use surface_bridge::{SurfaceActionResult, SurfaceSnapshot};

mod contract;
mod conversation;
mod home_art;
mod schema;
mod sidebar;
#[cfg(test)]
mod targeted_tests;
#[cfg(test)]
mod tests;

pub(super) use schema::tool;

const CONTROL: &str = "control_desktop_ui";
const STATE: &str = "get_collaboration_state";

pub(super) const GUIDANCE: &str = "\
    If control_desktop_ui is listed, check get_workspace_environment.availableUiActions first. \
    Supply action and its fields together, e.g. {\"action\":\"query_library\",\"threadId\":\"…\"}. \
    get_collaboration_state, list_collaboration_items, open_collaboration_item, query_library, \
    open_library_item, manage_sidebar, inspect_diagram and compose_home_art are control_desktop_ui action values. \
    Use inspect_conversation for display, rendered counts and local permission blockers. \
    Only when requested, use set_conversation_display with display and the last observed expected_display. \
    Neither action grants access or returns message text. \
    Only when asked to customize today's decorative New Chat illustration, use compose_home_art \
    with operation \"inspect\" first. For \"compose\", reuse the returned date and scene exactly, \
    then choose palette, layout and ordered accents. This never changes facts or starts a provider. \
    The design lasts only in this connected window until local midnight or a connection change. \
    The separate provider tool list_collaboration_items uses a provider handle. \
    Use current Desktop result IDs for opens. For navigate_view use collaboration/work/trackers, \
    inbox for attention, or library/files. Sidebar mutations need local user review. \
    On approval_required or review_pending, ask the user to review, then call manage_sidebar with operation \"list\". \
    Never approve or retry a proposal. Opening a report does not verify rendering. \
    Check inspect_diagram with surface report or chat and report its actual status. \
    A legacy dispatch is unverified. Never infer completion from dispatch or a timeout.";

#[derive(Default)]
pub(super) struct Desktop {
    pub snapshot: Option<SurfaceSnapshot>,
    pub subscribers: usize,
}

fn supported(snapshot: &SurfaceSnapshot, action: &str) -> bool {
    snapshot.supported_actions.iter().any(|id| id == action)
        && !snapshot.action_catalog.iter().any(|entry| {
            entry["id"] == action
                && (entry["callable"] == false || entry["currentlyAvailable"] == false)
        })
}

fn filter_catalog(snapshot: &mut SurfaceSnapshot, targeted: bool) {
    let actions = snapshot
        .supported_actions
        .iter()
        .filter(|id| {
            contract::ACTIONS.iter().any(|spec| spec.id == id.as_str())
                && (targeted || !SCOPED.contains(&id.as_str()))
                && supported(snapshot, id)
        })
        .cloned()
        .collect();
    snapshot.supported_actions = actions;
    for entry in &mut snapshot.action_catalog {
        if let Some(id) = entry["id"].as_str() {
            if SCOPED.contains(&id) && !snapshot.supported_actions.iter().any(|s| s == id) {
                entry["currentlyAvailable"] = json!(false);
                if !targeted {
                    entry["unavailableReason"] = json!("targeted_dispatch_unavailable");
                }
            }
        }
    }
}

impl Desktop {
    /// Once a private client is observed, a missing or ambiguous match is
    /// offline for this caller. Never consult the last writer's snapshot.
    pub async fn current(scope: &Scope, targeted: bool) -> Self {
        let bridge = &scope.state.surface_bridge;
        if !scope.active.load(Ordering::SeqCst) || scope.require_tool(CONTROL).is_err() {
            return Self::default();
        }
        if !targeted && !bridge.has_targeted_clients() {
            let mut snapshot = bridge.snapshot().await;
            if !bridge.has_targeted_clients() {
                if let Some(state) = &mut snapshot {
                    filter_catalog(state, false);
                }
                return Self {
                    snapshot,
                    subscribers: bridge.subscriber_count(),
                };
            }
        }
        // The registry belongs to the verified account scope, including non-default accounts.
        if scope.check_project_action(CONTROL).await.is_err() {
            return Self::default();
        }
        let mut snapshot = bridge.targeted_snapshot(&scope.agent, scope.session_id.as_deref());
        if let Some(state) = &mut snapshot {
            filter_catalog(state, true);
        }
        Self {
            subscribers: usize::from(snapshot.is_some()),
            snapshot,
        }
    }

    pub fn actions(&self) -> &[String] {
        self.snapshot
            .as_ref()
            .map(|s| s.supported_actions.as_slice())
            .unwrap_or_default()
    }
}

pub(super) async fn environment(
    scope: &Scope,
    targeted: bool,
) -> Result<(Desktop, Option<Value>), ServerError> {
    let desktop = Desktop::current(scope, targeted).await;
    if !desktop.actions().iter().any(|action| action == STATE) {
        return Ok((desktop, None));
    }
    // The optional read is still a control action. A read-only grant to
    // get_workspace_environment alone must never mint a Desktop capability.
    scope.require_tool("get_workspace_environment")?;
    let response = dispatch_targeted(scope, STATE, json!({})).await;
    scope.require_tool("get_workspace_environment")?;
    let current = Desktop::current(scope, true).await;
    let state = response
        .ok()
        .filter(|receipt| receipt.ok)
        .and_then(|receipt| receipt.result)
        .filter(|_| {
            current.actions().iter().any(|action| action == STATE)
                && current.snapshot.as_ref().map(|s| &s.client_id)
                    == desktop.snapshot.as_ref().map(|s| &s.client_id)
        });
    Ok((current, state))
}

fn target(scope: &Scope, action: &str) -> Result<String, ServerError> {
    scope
        .state
        .surface_bridge
        .targeted_snapshot(&scope.agent, scope.session_id.as_deref())
        .filter(|snapshot| supported(snapshot, action))
        .map(|snapshot| snapshot.client_id)
        .ok_or_else(|| {
            ServerError::Unavailable(
                "Action requires one connected Desktop window for this session".into(),
            )
        })
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    matches!(
        normalized.as_str(),
        "token"
            | "accesstoken"
            | "refreshtoken"
            | "authtoken"
            | "idtoken"
            | "bearertoken"
            | "sessiontoken"
            | "password"
            | "passwd"
            | "secret"
            | "clientsecret"
            | "apikey"
            | "authorization"
            | "authheader"
            | "cookie"
            | "setcookie"
            | "credential"
            | "credentials"
            | "privatekey"
            | "xcuemeshsurface"
    )
}

fn strip_sensitive_keys(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|key, _| !is_sensitive_key(key));
            for child in map.values_mut() {
                strip_sensitive_keys(child);
            }
        }
        Value::Array(items) => {
            for item in items {
                strip_sensitive_keys(item);
            }
        }
        _ => {}
    }
}

fn sanitize_success_result(
    mut result: Value,
    privacy: &crate::stream_privacy::Stream<'_>,
) -> Value {
    strip_sensitive_keys(&mut result);
    crate::tool_output_preview::redact_value(&result, privacy)
}

async fn dispatch_targeted(
    scope: &Scope,
    action: &str,
    params: Value,
) -> Result<SurfaceActionResult, ServerError> {
    let session = scope.session_id.as_deref().ok_or(ServerError::Forbidden)?;
    scope.admit_tool(CONTROL).await?;
    scope.check_project_action(CONTROL).await?;
    let binding = scope
        .state
        .harness
        .kernel
        .bind_provider(cuemesh_core::harness::SURFACE_BRIDGE_SEAM)
        .map_err(crate::map_harness_error)?;
    let client = target(scope, action)?;
    let art_request = (action == home_art::ACTION).then(|| params.clone());
    let display = params
        .get("display")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let receipt = scope
        .state
        .surface_bridge
        .dispatch_to_desktop(&scope.agent, &scope.run, session, action, params)
        .await;
    scope.check_project_action(CONTROL).await?;
    let receipt = receipt?;
    scope
        .state
        .harness
        .kernel
        .verify_provider_binding(&binding)
        .map_err(crate::map_harness_error)?;
    if target(scope, action)? != client || receipt.action != action {
        return Err(ServerError::Forbidden);
    }
    let mut receipt = receipt;
    if receipt.ok {
        let Some(result) = receipt.result.take().filter(Value::is_object) else {
            return Err(ServerError::Unavailable(
                "Desktop returned no verifiable result".into(),
            ));
        };
        if art_request
            .as_ref()
            .is_some_and(|request| receipt.error.is_some() || !home_art::confirms(request, &result))
        {
            return Err(ServerError::Unavailable(
                "Desktop did not confirm the New Chat illustration".into(),
            ));
        }
        if matches!(action, conversation::INSPECT | conversation::SET)
            && (receipt.error.is_some()
                || !conversation::confirms(action, display.as_deref(), &result))
        {
            return Err(ServerError::Unavailable(
                "Desktop did not verify the conversation state".into(),
            ));
        }
        let privacy = crate::stream_privacy::Stream::new(&scope.state);
        receipt.result = Some(sanitize_success_result(result, &privacy));
    }
    Ok(receipt)
}

/// Versioned generic action client. Every operation initially requires the
/// existing change grant: an untrusted descriptor cannot downgrade admission
/// to read-only. Provider enablement is independent of the host advertisement.
pub(super) fn surface_tool() -> Value {
    json!({
        "name":"surface_actions",
        "description":"Discover or invoke an enabled host extension action in this session. Discover first; invoke with the exact catalogId, action ID and parameters. A receipt confirms delivery only; the host owns its local approval and effect verification.",
        "inputSchema":{
            "type":"object",
            "properties":{
                "operation":{"enum":["discover","invoke"]},
                "catalogId":{"type":"string"},
                "action":{"type":"string"},
                "params":{"type":"object"}
            },
            "required":["operation"],
            "additionalProperties":false
        }
    })
}

#[derive(serde::Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum ExtensionRequest {
    Discover,
    Invoke {
        #[serde(rename = "catalogId")]
        catalog_id: uuid::Uuid,
        action: String,
        params: Value,
    },
}

pub(super) async fn extension(scope: &Scope, args: Value) -> Result<Value, ServerError> {
    const TOOL: &str = "surface_actions";
    let request: ExtensionRequest =
        serde_json::from_value(args).map_err(|_| invalid("Invalid surface action request"))?;
    let session = scope.session_id.as_deref().ok_or(ServerError::Forbidden)?;
    scope.admit_tool(TOOL).await?;
    scope.check_project_action(TOOL).await?;
    let registration = scope
        .state
        .surface_bridge
        .targeted_catalog(&scope.agent, session)
        .ok_or_else(|| ServerError::Unavailable("No negotiated surface catalog".into()))?;
    let kernel = &scope.state.harness.kernel;
    let surface = kernel
        .bind_provider(cuemesh_core::harness::SURFACE_BRIDGE_SEAM)
        .map_err(crate::map_harness_error)?;
    let provider = kernel
        .bind_provider(registration.catalog.provider())
        .map_err(crate::map_harness_error)?;
    if provider.provider_id() != registration.catalog.provider() {
        return Err(ServerError::Forbidden);
    }
    let (catalog_id, action, params) = match request {
        ExtensionRequest::Discover => {
            return Ok(sanitize_success_result(
                json!({"ok":true,"catalogId":registration.id,"catalog":registration.catalog.into_wire()}),
                &crate::stream_privacy::Stream::new(&scope.state),
            ));
        }
        ExtensionRequest::Invoke {
            catalog_id,
            action,
            params,
        } => (catalog_id, action, params),
    };
    if catalog_id != registration.id {
        return Err(ServerError::Conflict(
            "Surface catalog binding is not current".into(),
        ));
    }
    let receipt = scope
        .state
        .surface_bridge
        .dispatch_registered_action(
            &scope.agent,
            &scope.run,
            session,
            &action,
            params,
            &registration,
        )
        .await?;
    scope.check_project_action(TOOL).await?;
    kernel
        .verify_provider_binding(&surface)
        .map_err(crate::map_harness_error)?;
    kernel
        .verify_provider_binding(&provider)
        .map_err(crate::map_harness_error)?;
    if !scope
        .state
        .surface_bridge
        .targeted_catalog(&scope.agent, session)
        .is_some_and(|current| current.id == registration.id)
    {
        return Err(ServerError::Conflict(
            "Surface catalog binding is not current".into(),
        ));
    }
    // Do not infer local approval or effect from a transport ACK, nor pass
    // arbitrary failure diagnostics through the agent interface.
    if !receipt.ok || receipt.error.is_some() {
        return Ok(
            json!({"ok":false,"verified":false,"error":"surface_action_failed","action":action,"actionId":receipt.action_id}),
        );
    }
    let result = receipt
        .result
        .filter(Value::is_object)
        .ok_or_else(|| ServerError::Unavailable("Surface returned no result".into()))?;
    let result = sanitize_success_result(result, &crate::stream_privacy::Stream::new(&scope.state));
    Ok(
        json!({"ok":true,"receiptVerified":true,"verified":false,"action":action,"actionId":receipt.action_id,"catalogRevision":receipt.catalog_revision,"result":result}),
    )
}

fn outcome(receipt: SurfaceActionResult) -> Value {
    let mut response = json!({
        "dispatched": true, "action":receipt.action, "actionId":receipt.action_id,
        "seq":receipt.seq, "ok":receipt.ok, "verified":receipt.ok,
    });
    if receipt.ok {
        response["result"] = receipt.result.unwrap_or(Value::Null);
    } else {
        let failure = failure_result(&receipt);
        response["error"] = failure["code"].clone();
        response["result"] = failure;
    }
    response
}

// A failed operation can contain a raw diagnostic or pending local proposal.
// Decode only documented result fields. Unknown values never become tool text.
fn failure_result(receipt: &SurfaceActionResult) -> Value {
    const CODES: &[&str] = &[
        "approval_required",
        "review_pending",
        "invalid_input",
        "invalid_params",
        "incompatible_version",
        "missing_permission",
        "profile_unavailable",
        "project_unavailable",
        "denied",
        "disconnected",
        "stale",
        "missing_file",
        "origin_unavailable",
        "unsupported",
        "unavailable",
        "result_too_large",
        "parse_error",
        "pending",
        "not_rendered",
        "diagram_unavailable",
        "theme_persistence_failed",
        "appearance_not_applied",
        "invalid_theme_preference",
        "panel_verification_failed",
        "display_conflict",
        "display_persistence_failed",
        "display_not_applied",
    ];
    let result = receipt.result.as_ref().unwrap_or(&Value::Null);
    let code = [
        receipt.error.as_deref(),
        result["code"].as_str(),
        result["status"].as_str(),
    ]
    .into_iter()
    .flatten()
    .find(|s| CODES.contains(s) || (receipt.action == home_art::ACTION && *s == "disabled"))
    .unwrap_or("desktop_action_failed");
    let mut safe = json!({"ok":false, "code":code});
    match (receipt.action.as_str(), code) {
        ("collapse_side_panels", "panel_verification_failed") => {
            for field in [
                "partialFailure",
                "leftOk",
                "rightOk",
                "tabsPreserved",
                "liveCallPreserved",
            ] {
                safe[field] = json!(result[field].as_bool());
            }
        }
        (
            "open_report" | "inspect_diagram",
            "parse_error"
            | "unsupported"
            | "not_rendered"
            | "pending"
            | "unavailable"
            | "diagram_unavailable",
        ) => {
            let status = match result["status"].as_str() {
                Some(
                    status @ ("parse_error"
                    | "unsupported"
                    | "not_rendered"
                    | "pending"
                    | "unavailable"
                    | "diagram_unavailable"),
                ) => status,
                _ => code,
            };
            safe["status"] = json!(status);
            if receipt.action == "open_report" {
                // A failed receipt can never attest to a successful render.
                safe["diagramRenderingVerified"] = json!(false);
            }
            if let Some(surface @ ("chat" | "report")) = result["surface"].as_str() {
                safe["surface"] = json!(surface);
            }
            if let Some(theme @ ("light" | "dark")) = result["theme"].as_str() {
                safe["theme"] = json!(theme);
            }
            if result["rendered"].is_boolean() {
                safe["rendered"] = json!(false);
            }
        }
        ("set_appearance", "theme_persistence_failed") => {
            safe["saved"] = json!(false);
        }
        _ => {}
    }
    safe
}

async fn check_destination(scope: &Scope, params: &Value) -> Result<(), ServerError> {
    let id = params["session_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("open_session_tab requires session_id"))?;
    if scope.state.store.get_session(id).await?.is_none() {
        return Err(ServerError::NotFound(
            "Destination session was not found".into(),
        ));
    }
    let (_, metadata) = crate::load_session_threads_meta(&scope.state).await?;
    if let Some(meta) = metadata.get(id) {
        if meta["deleted"] == true {
            return Err(ServerError::NotFound(
                "Destination session has been deleted".into(),
            ));
        }
        if meta["archived"] == true {
            return Err(invalid(
                "Unarchive the destination session before opening a tab",
            ));
        }
    }
    Ok(())
}

pub(super) async fn control(
    scope: &Scope,
    args: Value,
    targeted: bool,
) -> Result<Value, ServerError> {
    let request = Request::parse(args)?;
    let action = request.action;
    let bridge = &scope.state.surface_bridge;
    let native_read = action == "set_hotspot_read"
        && request.params["id"]
            .as_str()
            .map(str::trim)
            .is_some_and(surface_bridge::is_native_feed_id);
    let targeted =
        !native_read && (targeted || bridge.has_targeted_clients() || SCOPED.contains(&action));
    if !scope.active.load(Ordering::SeqCst) {
        return Err(ServerError::Forbidden);
    }
    if !targeted {
        scope.admit_tool(CONTROL).await?;
    }
    if native_read {
        scope.check_project_action(CONTROL).await?;
    }
    if action == "open_session_tab" {
        if targeted {
            scope.check_project_action(CONTROL).await?;
        }
        check_destination(scope, &request.params).await?;
    }
    if !scope.active.load(Ordering::SeqCst) {
        return Err(ServerError::Forbidden);
    }
    if !native_read && (targeted || bridge.has_targeted_clients()) {
        return dispatch_targeted(scope, action, request.normalized()?)
            .await
            .map(outcome);
    }

    // Compatibility only. A legacy event has no authenticated response.
    scope.require_tool(CONTROL)?;
    let (event, delivered) = bridge
        .dispatch(
            action,
            request.params,
            Some(scope.agent.clone()),
            Some(scope.run.clone()),
            scope.session_id.clone(),
        )
        .await?;
    append_trace_event(
        &workspace_root(&scope.state, &scope.agent),
        "desktop_ui",
        "client.action.dispatched",
        &format!(
            "Run {} dispatched desktop UI action '{}'",
            scope.run, action
        ),
        json!({"seq":event.seq,"action":action,"delivered":delivered}),
    );
    let mut response = json!({
        "dispatched":true,"verified":false,"seq":event.seq,"action":action,"deliveredSubscribers":delivered
    });
    if !matches!(
        action,
        "open_url" | "open_file" | "open_report" | "open_artifact" | "refresh_feed"
    ) {
        response["params"] = event.params;
    }
    Ok(response)
}
