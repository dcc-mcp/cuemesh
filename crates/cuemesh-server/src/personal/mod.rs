//! Single-responsibility modular `personal` domain for CueMesh Personal Agent:
//! - `types`: Pure domain DTOs and memory/window constants
//! - `workspace`: Bounded `IDENTITY.md` / `SOUL.md` / `MEMORY.md` storage & trace event I/O
//! - `memory_api`: HTTP handlers for identity, memory files, remember/forget, and trace logs
//! - `context`: 5-layer Personal Agent context compiler, recall engine, and turn diary
//! - `lanes`: Multi-lane concurrency, per-DCC lock inference, timeline pagination, and mid-flight steering
//! - `scheduler`: 5-field Cron evaluator, 10s zero-LLM `WorldSensorState` loop, and proactive dispatcher
//! - `script_watcher`: zero-token deterministic script polls with structured JSON events
//! - `autonomy_api`: HTTP handlers for schedules, self-directed autonomy tasks, and proactive heartbeat
//! - `wecom`: Multica-aligned Enterprise WeChat QR scan install & BYO / existing bot binding
//! - `ecosystem`: Unified version & background auto-upgrade service (`dcc-mcp`, `dcc-cua`, `agent-buddy`, `cuemesh`) + flexible user `dcc-mcp` coexistence

pub mod autonomy_api;
pub mod context;
pub mod ecosystem;
pub mod lanes;
pub mod memory_api;
pub mod scheduler;
pub mod script_watcher;
pub mod types;
pub mod watcher_api;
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
    load_sensor_state, save_autonomy_tasks, save_episodes,
};

use crate::AppState;
use axum::routing::{delete, get, post, put};
use axum::Router;

pub fn routes() -> Router<AppState> {
    Router::new()
        // Timeline & Multi-Lane Execution
        .route("/api/v1/personal/{id}/timeline", get(lanes::get_timeline))
        .route(
            "/api/v1/personal/{id}/runs",
            post(lanes::start_personal_run),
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
        // Enterprise WeChat (WeCom) Scan-Code & BYO / Existing Binding (Multica Pattern)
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
            "/api/v1/personal/{id}/wecom/byo",
            post(wecom::register_wecom_byo),
        )
        .route(
            "/api/v1/personal/{id}/wecom/installations/{install_id}",
            delete(wecom::delete_wecom_installation),
        )
        // Ecosystem Component Versions, Auto-Updater & Flexible User DCC-MCP Coexistence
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
        )
}
