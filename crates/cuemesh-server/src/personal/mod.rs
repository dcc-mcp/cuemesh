//! Single-responsibility modular `personal` domain for CueMesh Personal Agent:
//! - `types`: Pure domain DTOs and memory/window constants
//! - `workspace`: Bounded `IDENTITY.md` / `SOUL.md` / `MEMORY.md` storage & trace event I/O
//! - `memory_api`: HTTP handlers for identity, memory files, remember/forget, and trace logs
//! - `context`: 5-layer Personal Agent context compiler, recall engine, and turn diary
//! - `lanes`: Multi-lane concurrency, per-DCC lock inference, timeline pagination, and mid-flight steering
//! - `scheduler`: 5-field Cron evaluator, 10s zero-LLM `WorldSensorState` loop, and proactive dispatcher
//! - `script_watcher`: zero-token deterministic script polls with structured JSON events
//! - `autonomy_api`: HTTP handlers for schedules, self-directed autonomy tasks, and proactive heartbeat
//! - `wecom`: Multica-aligned Enterprise WeChat QR scan install, encrypted vault & live WebSocket connectors
//! - `wechat`: Native Rust Tencent iLink personal WeChat QR pairing & owner-only long-polling bridge
//! - `github`: Unified 3-tier GitHub auth (App Manifest/Device Flow, PAT, gh CLI), GraphQL PR sync, Review/Merge & Watcher
//! - `vault`: Local authenticated AES-256-CBC + HMAC-SHA256 credential vault
//! - `ecosystem`: Unified version & background auto-upgrade service (`dcc-mcp`, `dcc-cua`, `agent-buddy`, `cuemesh`) + flexible user `dcc-mcp` coexistence

pub mod autonomy_api;
pub(crate) mod connectors;
pub mod context;
pub mod ecosystem;
pub mod github;
mod installation_store;
pub mod lanes;
pub mod memory_api;
mod reply;
pub mod scheduler;
pub mod script_watcher;
pub mod types;
pub mod vault;
pub mod watcher_api;
pub mod wechat;
pub mod wecom;
pub mod workspace;

#[cfg(test)]
mod tests;

pub use context::{compile_turn_context, record_turn_diary};
pub(crate) use lanes::ensure_personal_session;
pub use scheduler::{tick_scheduler, tick_scheduler_for};
pub use types::*;
pub use workspace::{
    append_trace_event, is_silent_heartbeat_reply, personal_session_id, workspace_root,
};
pub(crate) use workspace::{
    atomic_write, ensure_workspace_dirs, file_mtime_iso, load_autonomy_tasks, load_episodes,
    load_sensor_state, save_autonomy_tasks, save_episodes, workspace_root_for_state,
};

use crate::{automation_mcp::management, AppState};
use axum::body::Body;
use axum::extract::State;
use axum::http::{Method, Request};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;

/// Whether a request path is exactly one of the two unauthenticated GitHub App
/// manifest browser-handoff routes (`/{agent}/github/app-manifest/{launch|callback}`).
/// Matching is exact: no trailing segments, no nested/encoded paths, so an
/// unrelated attachment route ending in the same segment cannot bypass the
/// owner check.
pub(crate) fn is_manifest_handoff_path(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/api/v1/personal/") else {
        return false;
    };
    let Some((agent_id, tail)) = rest.split_once("/github/app-manifest/") else {
        return false;
    };
    if agent_id.is_empty() || agent_id.contains('/') || tail.contains('/') {
        return false;
    }
    tail == "launch" || tail == "callback"
}

/// Authorize account-local personal-agent routes (runs, lanes, timeline,
/// schedules, autonomy tasks, proactive notifications, and account-scoped
/// memory/identity). Host-level integrations, vault secrets, script watchers,
/// and projects stay behind [`require_personal_owner`].
async fn require_personal_account(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    use cuemesh_core::platform::{AuthMethod, Principal};

    if crate::identity::mapped_memory_request(&request) {
        return next.run(request).await;
    }
    let extensions = request.extensions();
    let (Some(principal), Some(scoped)) = (
        extensions.get::<Principal>(),
        extensions.get::<crate::accounts::ScopedAppState>(),
    ) else {
        return crate::ServerError::Unauthorized.into_response();
    };
    let is_owner = principal.roles.iter().any(|r| r == "owner")
        && matches!(
            principal.auth_method,
            AuthMethod::StaticToken | AuthMethod::Loopback
        );
    if is_owner {
        return crate::collaboration::require_instance_owner(State(state), request, next).await;
    }
    let expected_subject = format!("account:{}", scoped.0.account_id);
    if principal.auth_method != AuthMethod::StaticToken
        || principal.subject_id != expected_subject
        || principal.tenant_id != scoped.0.account_id
    {
        return crate::ServerError::Unauthorized.into_response();
    }
    let required_scope = if matches!(*request.method(), Method::GET | Method::HEAD) {
        "account:read"
    } else {
        "account:write"
    };
    if !principal
        .scopes
        .iter()
        .any(|s| s == "*" || s == required_scope)
    {
        return crate::ServerError::Forbidden.into_response();
    }
    next.run(request).await
}

/// The vault, connectors, credential caches and installations are owner-only.
/// Mapped users can use the explicitly scoped memory handlers. The separate
/// GitHub App browser handoff requires the signed state nonce.
async fn require_personal_owner(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let browser_handoff = request.method() == Method::GET
        && is_manifest_handoff_path(path)
        && github::has_valid_manifest_state(request.uri().query());
    if browser_handoff || crate::identity::mapped_memory_request(&request) {
        return next.run(request).await;
    }
    crate::collaboration::require_instance_owner(State(state), request, next).await
}

pub fn routes(state: &AppState) -> Router<AppState> {
    // Ecosystem routes enforce instance ownership inside their handlers
    // (returning 403 for account tokens); keep them outside the personal
    // owner layer so their established status codes are preserved.
    let ecosystem = Router::new()
        .route(
            "/api/v1/ecosystem/components",
            get(ecosystem::get_ecosystem_components),
        )
        .route(
            "/api/v1/ecosystem/update-policy",
            put(ecosystem::put_ecosystem_update_policy),
        )
        .route(
            "/api/v1/ecosystem/check-updates",
            post(ecosystem::check_ecosystem_updates_now),
        )
        .route(
            "/api/v1/ecosystem/upgrade",
            post(ecosystem::trigger_ecosystem_upgrade),
        )
        .route(
            "/api/v1/ecosystem/dcc-mcp-binding",
            get(ecosystem::get_dcc_mcp_binding_status).put(ecosystem::put_dcc_mcp_binding_policy),
        );

    personal_routes(state)
        .merge(ecosystem)
        .route(
            "/api/v1/personal/{id}/memory/records",
            post(memory_api::memory_records),
        )
        .merge(history_routes(state))
}

// Only these three read-only handlers operate solely on the scoped store.
// Keep vault, device, workspace and connector APIs behind the owner guard.
fn history_routes(state: &AppState) -> Router<AppState> {
    let history = Router::new()
        .route(
            "/api/v1/personal/{id}/memory/search",
            get(memory_api::search_memory_fts),
        )
        .route(
            "/api/v1/personal/{id}/memory/read",
            get(memory_api::read_memory_window),
        )
        .route(
            "/api/v1/personal/{id}/memory/query",
            post(memory_api::query_memory_sql),
        );
    if state.store.tenants().is_some() {
        history
    } else {
        history.route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_personal_owner,
        ))
    }
}

fn personal_routes(state: &AppState) -> Router<AppState> {
    personal_account_routes(state).merge(personal_owner_routes(state))
}

fn personal_account_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        // Timeline & Multi-Lane Execution
        .route("/api/v1/personal/{id}/timeline", get(lanes::get_timeline))
        .route(
            "/api/v1/personal/{id}/runs",
            post(lanes::start_personal_run)
                .route_layer(middleware::from_fn(management::owner_turn)),
        )
        .route(
            "/api/v1/personal/{id}/runs/{run_id}/steer",
            post(lanes::steer_personal_run),
        )
        .route(
            "/api/v1/personal/{id}/lanes",
            get(lanes::list_personal_lanes),
        )
        // 5-Tier Memory & Identity
        .route(
            "/api/v1/personal/{id}/identity",
            put(memory_api::put_personal_identity),
        )
        .route(
            "/api/v1/personal/{id}/memory",
            get(memory_api::get_memory_overview),
        )
        .route(
            "/api/v1/personal/{id}/memory/file",
            get(memory_api::read_memory_file)
                .put(memory_api::write_memory_file)
                .delete(memory_api::delete_memory_file),
        )
        .route(
            "/api/v1/personal/{id}/memory/update",
            post(memory_api::update_memory),
        )
        .route(
            "/api/v1/personal/{id}/memory/recall",
            get(context::recall_endpoint),
        )
        .route("/api/v1/personal/{id}/compact", post(context::compact_now))
        .route(
            "/api/v1/personal/{id}/episodes/{ep_id}",
            delete(context::delete_episode),
        )
        .route(
            "/api/v1/personal/{id}/traces",
            get(memory_api::get_personal_traces),
        )
        // Schedules, Autonomy & Proactive Engine
        .route(
            "/api/v1/personal/{id}/schedules",
            get(autonomy_api::list_personal_schedules).post(autonomy_api::save_personal_schedule),
        )
        .route(
            "/api/v1/personal/{id}/schedules/{sched_id}/run",
            post(autonomy_api::run_personal_schedule_now),
        )
        .route(
            "/api/v1/personal/{id}/schedules/{sched_id}",
            delete(autonomy_api::delete_personal_schedule),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks",
            get(autonomy_api::list_autonomy_tasks).post(autonomy_api::save_autonomy_task),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks/{task_id}/run",
            post(autonomy_api::run_autonomy_task_now),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks/{task_id}",
            delete(autonomy_api::delete_autonomy_task),
        )
        .route(
            "/api/v1/personal/{id}/proactive",
            get(autonomy_api::get_proactive_config).put(autonomy_api::put_proactive_config),
        )
        .route(
            "/api/v1/personal/{id}/proactive/pulse",
            post(autonomy_api::trigger_proactive_pulse),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_personal_account,
        ))
}

fn personal_owner_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/personal/{id}/projects",
            get(management::projects::list)
                .post(management::projects::create)
                .layer(axum::extract::DefaultBodyLimit::max(4096)),
        )
        // Zero-token script watchers
        .route(
            "/api/v1/personal/{id}/watchers",
            get(watcher_api::list_watchers).post(watcher_api::save_watcher),
        )
        .route(
            "/api/v1/personal/{id}/watchers/{watcher_id}",
            delete(watcher_api::delete_watcher).patch(watcher_api::set_watcher_enabled),
        )
        .route(
            "/api/v1/personal/{id}/watchers/{watcher_id}/run",
            post(watcher_api::run_watcher),
        )
        .route(
            "/api/v1/personal/{id}/watchers/{watcher_id}/events",
            get(watcher_api::watcher_events),
        )
        .route(
            "/api/v1/personal/watchers/validate",
            post(watcher_api::validate_result),
        )
        // Enterprise WeChat (WeCom) Scan-Code, BYO Probe & Live WebSocket Binding
        .route(
            "/api/v1/personal/{id}/wecom/installations",
            get(wecom::list_wecom_installations),
        )
        .route(
            "/api/v1/personal/{id}/wecom/install/begin",
            post(wecom::begin_wecom_scan_install),
        )
        .route(
            "/api/v1/personal/{id}/wecom/install/{session_id}",
            get(wecom::get_wecom_scan_status),
        )
        .route(
            "/api/v1/personal/{id}/wecom/install/{session_id}/confirm",
            post(wecom::confirm_wecom_scan_session),
        )
        .route(
            "/api/v1/personal/{id}/wecom/probe",
            post(wecom::probe_wecom_byo),
        )
        .route(
            "/api/v1/personal/{id}/wecom/byo",
            post(wecom::register_wecom_byo),
        )
        .route(
            "/api/v1/personal/{id}/wecom/installations/{install_id}/reconnect",
            post(wecom::reconnect_wecom_installation),
        )
        .route(
            "/api/v1/personal/{id}/wecom/installations/{install_id}",
            delete(wecom::delete_wecom_installation),
        )
        // Personal WeChat (Tencent iLink) Native Rust QR Pairing & Owner-Only Bridge
        .route(
            "/api/v1/personal/{id}/wechat/installations",
            get(wechat::list_wechat_installations),
        )
        .route(
            "/api/v1/personal/{id}/wechat/install/begin",
            post(wechat::begin_wechat_scan_install),
        )
        .route(
            "/api/v1/personal/{id}/wechat/install/{session_id}",
            get(wechat::get_wechat_scan_status),
        )
        .route(
            "/api/v1/personal/{id}/wechat/install/{session_id}/verify",
            post(wechat::verify_wechat_scan_pin),
        )
        .route(
            "/api/v1/personal/{id}/wechat/installations/{install_id}/reconnect",
            post(wechat::reconnect_wechat_installation),
        )
        .route(
            "/api/v1/personal/{id}/wechat/installations/{install_id}",
            delete(wechat::delete_wechat_installation),
        )
        // Unified GitHub Auth (App Manifest / Device Flow / PAT / gh CLI), PR Sync, Review & Merge
        .route(
            "/api/v1/personal/{id}/github/status",
            get(github::get_github_status),
        )
        .route(
            "/api/v1/personal/{id}/github/config",
            put(github::put_github_config),
        )
        .route(
            "/api/v1/personal/{id}/github/token",
            delete(github::disconnect_github_token),
        )
        .route(
            "/api/v1/personal/{id}/github/device/begin",
            post(github::begin_github_device_flow),
        )
        .route(
            "/api/v1/personal/{id}/github/device/{session_id}",
            get(github::poll_github_device_flow),
        )
        .route(
            "/api/v1/personal/{id}/github/app-manifest/prepare",
            post(github::prepare_github_app_manifest),
        )
        .route(
            "/api/v1/personal/{id}/github/app-manifest/launch",
            get(github::launch_github_app_manifest),
        )
        .route(
            "/api/v1/personal/{id}/github/app-manifest/callback",
            get(github::callback_github_app_manifest),
        )
        .route(
            "/api/v1/personal/{id}/github/prs",
            get(github::list_github_prs),
        )
        .route(
            "/api/v1/personal/{id}/github/prs/review",
            post(github::submit_github_pr_review),
        )
        .route(
            "/api/v1/personal/{id}/github/prs/merge",
            post(github::merge_github_pr),
        )
        .route(
            "/api/v1/personal/{id}/github/watch/check",
            post(github::check_github_watch_deltas),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_personal_owner,
        ))
}

#[cfg(test)]
mod handoff_route_tests {
    use super::is_manifest_handoff_path;

    #[test]
    fn manifest_handoff_path_matches_only_exact_routes() {
        assert!(is_manifest_handoff_path(
            "/api/v1/personal/agent-1/github/app-manifest/launch"
        ));
        assert!(is_manifest_handoff_path(
            "/api/v1/personal/agent_1/github/app-manifest/callback"
        ));
        // A nested route or an extra trailing segment must not be treated as
        // an unauthenticated handoff.
        assert!(!is_manifest_handoff_path(
            "/api/v1/personal/agent-1/github/app-manifest/launch/attachment"
        ));
        assert!(!is_manifest_handoff_path(
            "/api/v1/personal/agent-1/nested/github/app-manifest/launch"
        ));
        assert!(!is_manifest_handoff_path(
            "/api/v1/personal/agent-1/github/app-manifest/prepare"
        ));
        assert!(!is_manifest_handoff_path(
            "other/github/app-manifest/launch"
        ));
        assert!(!is_manifest_handoff_path(
            "/api/v1/personal//github/app-manifest/launch"
        ));
    }
}
