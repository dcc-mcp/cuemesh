//! Unified WorkTracker canonical domain model inspired by:
//! - **Ynput AYON** (`Project -> Folder -> Task (StatusState) -> Product -> Version -> Representation`)
//! - **Linear `AgentSession`** (`working | needs_input | completed | failed` live binding)
//! - **DCC-MCP FPT / `fpt-cli`** (`dry_run` write preview gates)
//!
//! Unifies CG/VFX/game production trackers (ShotGrid/FPT via `dcc-mcp-fpt` & `fpt-cli`,
//! CGWire Kitsu, AYON, ftrack) and software issue trackers (Multica, Linear, Jira,
//! GitHub, private self-hosted trackers) behind one open, vendor-neutral contract.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Normalized lifecycle state modeled after AYON's `StatusState`, extended with
/// `Review` so both CG review cycles (`wfa`/`rev`/`Pending Review`) and code PR
/// reviews map cleanly across trackers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkStatusState {
    NotStarted,
    InProgress,
    Review,
    Blocked,
    Done,
}

impl WorkStatusState {
    /// Normalize a tracker-specific raw status string using an optional per-tracker
    /// override map first, falling back to industry conventions (AYON, ShotGrid/FPT,
    /// Kitsu, ftrack, Linear, Jira, Multica, GitHub).
    pub fn normalize(raw: &str, custom_map: Option<&BTreeMap<String, WorkStatusState>>) -> Self {
        let trimmed = raw.trim();
        let lower = trimmed.to_ascii_lowercase();
        if let Some(map) = custom_map {
            if let Some(mapped) = map.get(trimmed).or_else(|| map.get(&lower)) {
                return *mapped;
            }
            for (k, v) in map {
                if k.eq_ignore_ascii_case(trimmed) {
                    return *v;
                }
            }
        }
        match lower.as_str() {
            // Done / Approved / Final
            "done" | "closed" | "completed" | "complete" | "resolved" | "fin" | "final" | "apr"
            | "approved" | "omt" | "omitted" | "published" | "merged" | "已关闭" | "已完成"
            | "已解决" | "通过" => Self::Done,
            // Review / Pending Review / Waiting for Approval
            "review"
            | "in_review"
            | "in review"
            | "pending_review"
            | "pending review"
            | "rev"
            | "wfa"
            | "waiting_for_approval"
            | "ready_for_review"
            | "client_review"
            | "pending_client"
            | "待审核"
            | "审核中"
            | "待验收" => Self::Review,
            // Blocked / Retake / On Hold
            "blocked" | "hold" | "on_hold" | "on hold" | "hld" | "retake" | "rtk" | "rejected"
            | "changes_requested" | "paused" | "已阻塞" | "打回" | "返修" => Self::Blocked,
            // In Progress / WIP
            "in_progress" | "in progress" | "wip" | "ip" | "active" | "started" | "working"
            | "doing" | "assigned" | "进行中" | "处理中" => Self::InProgress,
            // Default: Not Started / Todo / Backlog
            _ => Self::NotStarted,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkItemKind {
    Epic,
    Story,
    Task,
    Bug,
    Subtask,
    DccTask,
    ReviewNote,
    #[default]
    Issue,
}

impl WorkItemKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Epic => "epic",
            Self::Story => "story",
            Self::Task => "task",
            Self::Bug => "bug",
            Self::Subtask => "subtask",
            Self::DccTask => "dcc_task",
            Self::ReviewNote => "review_note",
            Self::Issue => "issue",
        }
    }

    /// Normalize a platform-specific issue/task type (Jira `issuetype.name` + `subtask`,
    /// TAPD `需求`/`任务`/`缺陷`, Linear `Sub-issue`, ShotGrid/AYON/Kitsu `Task`/`Note`)
    /// into CueMesh's canonical `WorkItemKind`.
    pub fn normalize(raw: &str, is_subtask: bool) -> Self {
        if is_subtask {
            return Self::Subtask;
        }
        match raw.trim().to_ascii_lowercase().as_str() {
            "epic" | "initiative" | "theme" | "史诗" => Self::Epic,
            "story" | "user story" | "user_story" | "feature" | "requirement" | "需求"
            | "用户故事" => Self::Story,
            "subtask" | "sub-task" | "sub_task" | "sub-issue" | "sub_issue" | "子任务"
            | "子议题" => Self::Subtask,
            "bug" | "defect" | "incident" | "缺陷" | "故障" => Self::Bug,
            "dcc_task" | "dcc-task" | "dcctask" | "shot" | "asset" | "rig" | "rigging"
            | "lighting" | "animation" | "modeling" | "comp" | "fx" => Self::DccTask,
            "review_note" | "review-note" | "note" | "review" | "审阅" | "反馈" => {
                Self::ReviewNote
            }
            "task" | "chore" | "todo" | "action" | "任务" => Self::Task,
            _ => Self::Issue,
        }
    }
}

/// AYON-style recursive container replacing separate Asset / Sequence / Shot / Epic schemas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkFolder {
    pub project: String,
    /// e.g. `"Episode"`, `"Sequence"`, `"Shot"`, `"Asset"`, `"Character"`, `"Module"`.
    pub folder_type: String,
    /// Hierarchical path such as `"/episodes/ep01/sh010"` or `"/assets/chars/hero"`.
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
}

/// Physical file or review media representation attached to a [`WorkVersion`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkRepresentation {
    pub name: String,
    /// Extension or format tag (e.g. `"usd"`, `"fbx"`, `"mp4"`, `"png"`, `"diff"`).
    pub ext: String,
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway_review_id: Option<String>,
}

/// Numbered or Hero deliverable version linked to a [`WorkProduct`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkVersion {
    pub version: u32,
    #[serde(default)]
    pub hero: bool,
    pub raw_status: String,
    pub status_state: WorkStatusState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnail_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub representations: Vec<WorkRepresentation>,
}

/// Published output stream (AYON Product, e.g. `modelMain`, `rigHero`, `stagecutPreview`, `prDiff`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkProduct {
    pub name: String,
    pub product_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<WorkVersion>,
}

/// Linear-inspired live AgentSession state linking an external WorkItem to a CueMesh run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentSessionState {
    Working,
    NeedsInput,
    Completed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerAgentSession {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub super_run_id: Option<String>,
    pub agent_id: String,
    pub state: AgentSessionState,
    pub updated_at: String,
}

/// Canonical WorkItem shared across software issue trackers and CG production trackers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkItem {
    pub tracker_id: String,
    pub external_id: String,
    pub kind: WorkItemKind,
    /// Original platform type label (e.g. Jira `"Sub-task"` / `"Task"` / `"Epic"`, TAPD `"需求"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_type: Option<String>,
    /// Parent issue/epic ID for hierarchical trackers (Jira `fields.parent.id`, Linear `parentId`, TAPD `story_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Parent human-readable key (e.g. Jira `"ENG-10"`, CueMesh `"CM-101"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_key: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub raw_status: String,
    pub status_state: WorkStatusState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dcc_app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<WorkFolder>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub products: Vec<WorkProduct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<TrackerAgentSession>,
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
}

/// Safe `dry_run` write preview returned before mutating an external tracker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrackerWritePlan {
    pub tracker_id: String,
    pub action: String,
    pub external_id: String,
    pub dry_run: bool,
    pub changes: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
}

// ---------------------------------------------------------------------------
// Unified Bidirectional Issue Bridge Protocol (Jira / TAPD / Multica / ftrack
// / ShotGrid (FPT) / Kitsu / AYON + CueMesh Native Issues)
// ---------------------------------------------------------------------------

/// Capability contract declared by every WorkTracker bridge so frontend and
/// orchestrators adapt cleanly across all mainstream platforms and future plugins.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueBridgeCapabilities {
    pub read: bool,
    pub create: bool,
    pub transition: bool,
    pub comment: bool,
    pub pr_link: bool,
    pub artifact_attach: bool,
    pub bidirectional_sync: bool,
    pub custom_metadata: bool,
    pub dry_run_gate: bool,
}

impl IssueBridgeCapabilities {
    pub fn for_driver(driver: &str) -> Self {
        match driver.trim().to_ascii_lowercase().as_str() {
            "local" | "native" => Self {
                read: true,
                create: true,
                transition: true,
                comment: true,
                pr_link: true,
                artifact_attach: true,
                bidirectional_sync: false,
                custom_metadata: true,
                dry_run_gate: false,
            },
            "jira" | "tapd" | "multica" | "linear" | "github" => Self {
                read: true,
                create: true,
                transition: true,
                comment: true,
                pr_link: true,
                artifact_attach: true,
                bidirectional_sync: true,
                custom_metadata: true,
                dry_run_gate: true,
            },
            "dcc-mcp-fpt" | "fpt-cli" | "shotgrid" | "ftrack" | "kitsu" | "ayon" => Self {
                read: true,
                create: true,
                transition: true,
                comment: true,
                pr_link: false,
                artifact_attach: true,
                bidirectional_sync: true,
                custom_metadata: true,
                dry_run_gate: true,
            },
            _ => Self {
                read: true,
                create: false,
                transition: true,
                comment: true,
                pr_link: false,
                artifact_attach: false,
                bidirectional_sync: true,
                custom_metadata: true,
                dry_run_gate: true,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncDirection {
    Pull,
    Push,
    #[default]
    Bidirectional,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    #[default]
    LocalOnly,
    Synced,
    PendingPush,
    PendingPull,
    Conflict,
}

/// Mapping between a CueMesh Issue (`CM-xxx`) and an external tracker ticket/task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalIssueBinding {
    pub tracker_id: String,
    pub driver: String,
    pub external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default)]
    pub sync_direction: SyncDirection,
    #[serde(default)]
    pub sync_state: SyncState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_status: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub raw_metadata: BTreeMap<String, Value>,
}

/// Live binding between an Issue and a main Agent thread or named Subagent session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueSessionBinding {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// `"primary"` | `"subagent"` | `"dispatched"`
    pub relation: String,
    pub state: AgentSessionState,
    pub bound_at: String,
}

fn default_ci_unknown() -> String {
    "unknown".into()
}

/// Git Pull Request / Merge Request bound to an internal CueMesh Issue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssuePrLink {
    pub id: String,
    pub repo: String,
    pub number: u64,
    pub title: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// `"draft"` | `"open"` | `"merged"` | `"closed"`
    pub status: String,
    /// `"passing"` | `"failing"` | `"pending"` | `"unknown"`
    #[serde(default = "default_ci_unknown")]
    pub ci_status: String,
    pub linked_at: String,
}

/// Deliverable / artifact output linked to an Issue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueArtifactLink {
    pub output_id: String,
    pub kind: String,
    pub title: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueComment {
    pub id: String,
    pub author: String,
    pub body: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_to_tracker: Option<String>,
}

/// Canonical CueMesh Issue spine uniting local tickets, bidirectional external
/// tracker bridges, bound main/subagent sessions, PR links, deliverable artifacts,
/// and arbitrary extensible metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IssueRecord {
    pub id: String,
    pub key: String,
    pub kind: WorkItemKind,
    /// Original type label preserved across Jira/TAPD/Linear/ShotGrid bridges (e.g. `"Task"`, `"Sub-task"`, `"需求"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_type: Option<String>,
    /// Optional parent CueMesh issue ID (`iss_...`) for `Epic -> Story/Task -> Subtask` hierarchy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Optional parent human-readable key (`CM-101` or external key like `ENG-10`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_key: Option<String>,
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub status_state: WorkStatusState,
    pub raw_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dcc_app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<WorkFolder>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub external_bindings: Vec<ExternalIssueBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bound_sessions: Vec<IssueSessionBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_prs: Vec<IssuePrLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_artifacts: Vec<IssueArtifactLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub comments: Vec<IssueComment>,
    /// Arbitrary extensible key/value metadata (sprint, story_points, shot cut_in/out, custom fields).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
    pub created_at: String,
    pub updated_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_ayon_shotgrid_kitsu_and_custom_tracker_statuses() {
        assert_eq!(
            WorkStatusState::normalize("wtg", None),
            WorkStatusState::NotStarted
        );
        assert_eq!(
            WorkStatusState::normalize("ip", None),
            WorkStatusState::InProgress
        );
        assert_eq!(
            WorkStatusState::normalize("WIP", None),
            WorkStatusState::InProgress
        );
        assert_eq!(
            WorkStatusState::normalize("wfa", None),
            WorkStatusState::Review
        );
        assert_eq!(
            WorkStatusState::normalize("Pending Review", None),
            WorkStatusState::Review
        );
        assert_eq!(
            WorkStatusState::normalize("rtk", None),
            WorkStatusState::Blocked
        );
        assert_eq!(
            WorkStatusState::normalize("打回", None),
            WorkStatusState::Blocked
        );
        assert_eq!(
            WorkStatusState::normalize("fin", None),
            WorkStatusState::Done
        );
        assert_eq!(
            WorkStatusState::normalize("Approved", None),
            WorkStatusState::Done
        );

        // Custom studio override takes precedence over built-in mapping.
        let mut custom = BTreeMap::new();
        custom.insert("dir_check".into(), WorkStatusState::Review);
        custom.insert("fin".into(), WorkStatusState::InProgress);
        assert_eq!(
            WorkStatusState::normalize("DIR_CHECK", Some(&custom)),
            WorkStatusState::Review
        );
        assert_eq!(
            WorkStatusState::normalize("fin", Some(&custom)),
            WorkStatusState::InProgress
        );
    }

    #[test]
    fn serializes_ayon_hierarchy_and_agent_session_cleanly() {
        let item = WorkItem {
            tracker_id: "studio-fpt".into(),
            external_id: "Task:4821".into(),
            kind: WorkItemKind::DccTask,
            raw_type: Some("Task".into()),
            parent_id: None,
            parent_key: None,
            title: "sh010 lighting retake".into(),
            description: "Adjust rim light on hero character.".into(),
            raw_status: "rtk".into(),
            status_state: WorkStatusState::normalize("rtk", None),
            task_type: Some("lighting".into()),
            dcc_app: Some("unreal".into()),
            assignee: Some("artist-1".into()),
            priority: Some("high".into()),
            labels: vec!["ep01".into(), "retake".into()],
            url: None,
            folder: Some(WorkFolder {
                project: "hero_film".into(),
                folder_type: "Shot".into(),
                path: "/episodes/ep01/sh010".into(),
                external_id: Some("Shot:109".into()),
                parent_id: Some("Sequence:12".into()),
            }),
            products: vec![WorkProduct {
                name: "stagecutPreview".into(),
                product_type: "review".into(),
                latest_version: Some(WorkVersion {
                    version: 3,
                    hero: false,
                    raw_status: "rev".into(),
                    status_state: WorkStatusState::Review,
                    thumbnail_url: None,
                    representations: vec![WorkRepresentation {
                        name: "mp4".into(),
                        ext: "mp4".into(),
                        uri: "file:///reviews/sh010_v003.mp4".into(),
                        mime_type: Some("video/mp4".into()),
                        gateway_review_id: Some("rev_abc123".into()),
                    }],
                }),
            }],
            agent_session: Some(TrackerAgentSession {
                session_id: "ses_1".into(),
                super_run_id: Some("super_1".into()),
                agent_id: "unreal-specialist".into(),
                state: AgentSessionState::Working,
                updated_at: "2026-12-16T06:00:00Z".into(),
            }),
            updated_at_ms: 1_765_864_800_000,
            metadata: BTreeMap::new(),
        };
        let v = serde_json::to_value(&item).unwrap();
        assert_eq!(v["status_state"], "blocked");
        assert_eq!(v["folder"]["path"], "/episodes/ep01/sh010");
        assert_eq!(v["products"][0]["latest_version"]["version"], 3);
        assert_eq!(v["agent_session"]["state"], "working");
    }

    #[test]
    fn normalizes_jira_tapd_linear_and_cg_work_item_kinds() {
        assert_eq!(WorkItemKind::normalize("Epic", false), WorkItemKind::Epic);
        assert_eq!(WorkItemKind::normalize("Story", false), WorkItemKind::Story);
        assert_eq!(WorkItemKind::normalize("Task", false), WorkItemKind::Task);
        assert_eq!(WorkItemKind::normalize("Bug", false), WorkItemKind::Bug);
        assert_eq!(
            WorkItemKind::normalize("Sub-task", false),
            WorkItemKind::Subtask
        );
        assert_eq!(
            WorkItemKind::normalize("CustomChild", true),
            WorkItemKind::Subtask
        );
        assert_eq!(WorkItemKind::normalize("需求", false), WorkItemKind::Story);
        assert_eq!(WorkItemKind::normalize("任务", false), WorkItemKind::Task);
        assert_eq!(WorkItemKind::normalize("缺陷", false), WorkItemKind::Bug);
        assert_eq!(
            WorkItemKind::normalize("Note", false),
            WorkItemKind::ReviewNote
        );
        assert_eq!(
            WorkItemKind::normalize("Lighting", false),
            WorkItemKind::DccTask
        );
    }
}
