//! Deterministic DCC observation and reminder eligibility. No task dispatch.
use super::*;
use std::collections::BTreeSet;
use uuid::Uuid;

pub(super) struct Topology {
    signature: String,
    apps: Vec<String>,
    count: usize,
}

impl Topology {
    /// The adapter has already excluded stale and unavailable instances.
    pub(super) fn from_live(instances: &[Value]) -> Self {
        let mut parts = Vec::new();
        let mut apps = Vec::new();
        for instance in instances {
            let Some(app) = instance["dcc_type"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let app = app.to_ascii_lowercase();
            let mut docs: Vec<&str> = instance["documents"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter_map(|p| p.rsplit(['/', '\\']).next())
                .filter(|n| !n.is_empty())
                .collect();
            docs.sort_unstable();
            if docs.is_empty() {
                docs.push("untitled");
            }
            parts.push(format!("{app}:{}", docs.join(",")));
            apps.push(app);
        }
        parts.sort_unstable();
        apps.sort_unstable();
        apps.dedup();
        Self {
            signature: if parts.is_empty() {
                "none".into()
            } else {
                parts.join(" | ")
            },
            apps,
            count: parts.len(),
        }
    }

    pub(super) fn online(&self, target: Option<&str>) -> bool {
        online(&self.apps, target)
    }

    fn came_online(&self, target: Option<&str>, previous: &WorldSensorState) -> bool {
        // Older sensor files have counts but no typed list. Don't infer an
        // arrival from a change in display formatting during the upgrade.
        (previous.live_dcc_count == 0 || !previous.live_dcc_apps.is_empty())
            && self.online(target)
            && !online(&previous.live_dcc_apps, target)
    }
}

fn online(apps: &[String], target: Option<&str>) -> bool {
    apps.iter()
        .any(|app| target.is_none_or(|t| app.eq_ignore_ascii_case(t)))
}

fn task_key(item: &AutonomousTaskItem) -> String {
    // A deleted, edited or already run task cannot revive its old event.
    sha256_hex(
        &json!([
            item.id,
            item.created_at,
            item.trigger_kind,
            item.target_dcc,
            item.title,
            item.goal,
            item.due_at,
            item.last_run_id
        ])
        .to_string(),
    )
}

impl PendingDccDelta {
    pub(super) fn matches_task(
        &self,
        sensor: &WorldSensorState,
        task: &AutonomousTaskItem,
    ) -> bool {
        task.status == "pending"
            && (task.trigger_kind != "dcc_online"
                || online(&sensor.live_dcc_apps, task.target_dcc.as_deref()))
            && self.task_keys.contains(&task_key(task))
    }

    pub(super) fn relevant(
        &self,
        sensor: &WorldSensorState,
        tasks: &[AutonomousTaskItem],
        cfg: &ProactiveConfig,
    ) -> bool {
        cfg.enabled
            && cfg.auto_on_delta
            && self.baseline != sensor.live_dcc_signature
            && self.target_dcc == cfg.target_dcc
            && self
                .target_dcc
                .as_deref()
                .is_none_or(|target| online(&sensor.live_dcc_apps, Some(target)))
            && (self.task_keys.is_empty() || tasks.iter().any(|it| self.matches_task(sensor, it)))
    }
}

impl WorldSensorState {
    pub(super) fn observe(
        &mut self,
        live: &Topology,
        tasks: &[AutonomousTaskItem],
        cfg: &ProactiveConfig,
    ) {
        let changed = !self.checked_at.is_empty() && self.live_dcc_signature != live.signature;
        self.pending_autonomy_tasks = tasks.iter().filter(|it| it.status == "pending").count();

        if changed {
            self.last_delta = Some(format!(
                "dcc_topology: {} -> {}",
                self.live_dcc_signature, live.signature
            ));
        }
        if changed && cfg.enabled && cfg.auto_on_delta {
            self.capture_change(live, tasks, cfg);
        }
        self.checked_at = now();
        self.live_dcc_signature.clone_from(&live.signature);
        self.live_dcc_count = live.count;
        self.live_dcc_apps.clone_from(&live.apps);
        if self
            .pending_dcc_delta
            .as_ref()
            .is_some_and(|delta| !delta.relevant(self, tasks, cfg))
        {
            self.pending_dcc_delta = None;
        }
    }

    fn capture_change(
        &mut self,
        live: &Topology,
        tasks: &[AutonomousTaskItem],
        cfg: &ProactiveConfig,
    ) {
        let target = cfg.target_dcc.as_deref();
        if target.is_some() && !live.came_online(target, self) {
            return;
        }

        // An explicit subscription is independent of tasks waiting for other apps.
        let pending = tasks.iter().filter(|it| it.status == "pending");
        let waits_for_app = |it: &AutonomousTaskItem| {
            it.trigger_kind == "dcc_online"
                && (target.is_none() || it.target_dcc.as_deref() == target)
        };
        let waiting = pending.clone().any(waits_for_app);
        let task_keys: BTreeSet<_> = pending
            .filter(|it| {
                if waiting {
                    waits_for_app(it) && live.came_online(it.target_dcc.as_deref(), self)
                } else {
                    target.is_none()
                }
            })
            .map(task_key)
            .collect();
        if waiting && task_keys.is_empty() {
            return;
        }

        // Preserve the first baseline. Multiple arrivals can satisfy different
        // waits before the session goes idle, but need only one check-in.
        if let Some(delta) = &mut self.pending_dcc_delta {
            if waiting && !delta.task_keys.is_empty() {
                delta.task_keys.extend(task_keys);
            }
        } else {
            self.pending_dcc_delta = Some(PendingDccDelta {
                key: format!("dcc-delta:{}", Uuid::new_v4().simple()),
                baseline: self.live_dcc_signature.clone(),
                target_dcc: cfg.target_dcc.clone(),
                task_keys,
            });
        }
    }
}
