//! Session discovery uses the account-scoped managed roster, never the global
//! run list. A roster entry alone cannot establish a parent or a tool start.
use super::*;
use std::collections::{hash_map::Entry, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write;

const MAX_LIVE: usize = 64;
const MAX_SEEN: usize = 8192;

fn identifier(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|v| valid(v))
        .ok_or("invalid identifier")
}

#[derive(PartialEq)]
struct Identity {
    instance: String,
    account: String,
    subject: String,
}

impl Identity {
    async fn read(api: &Api) -> Result<Self> {
        let me = api.get("accounts/me").await?;
        if let Some(expected) = std::env::var_os("CUEMESH_SHAY_ACCOUNT") {
            let expected = expected
                .to_str()
                .filter(|s| valid(s))
                .ok_or("invalid account scope")?;
            if me["account_id"] != expected {
                return Err("account scope mismatch");
            }
        }
        if me["auth_method"] != "static_token"
            || !me["scopes"]
                .as_array()
                .is_some_and(|scopes| scopes.iter().any(|v| v == "*" || v == "account:read"))
        {
            return Err("access denied: authenticated read scope required");
        }
        let runtime = api.get("runtime").await?;
        if runtime["product"] != "CueMesh" || runtime["api_version"] != "v1" {
            return Err("unexpected service");
        }
        Ok(Self {
            instance: identifier(&runtime["instance_id"])?.into(),
            account: identifier(&me["account_id"])?.into(),
            subject: me["subject_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("missing subject")?
                .into(),
        })
    }
}

struct Scope {
    identity: Identity,
    session: String,
    created: DateTime<Utc>,
    agent: String,
    exact: Option<(String, u64)>,
}

impl Scope {
    async fn open(api: &Api, target: &str, following: bool) -> Result<Self> {
        let identity = Identity::read(api).await?;
        let (session, exact) = if following {
            (target.to_owned(), None)
        } else {
            let run = api.get(&format!("runs/{target}")).await?;
            if run["id"] != target || !active(&run) {
                return Err("parent must be running");
            }
            let attempt = run["attempts"].as_u64().ok_or("missing attempt")?;
            (
                identifier(&run["session_id"])?.to_owned(),
                Some((target.to_owned(), attempt)),
            )
        };
        let info = api.get(&format!("sessions/{session}")).await?;
        if info["id"] != session || info["status"] != "open" || !info["closed_at"].is_null() {
            return Err("session must be open");
        }
        Ok(Self {
            identity,
            session,
            created: timestamp(&info["created_at"])?,
            agent: info["agent_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("missing session agent")?
                .into(),
            exact,
        })
    }

    async fn alive(&self, api: &Api) -> Result<bool> {
        if Identity::read(api).await? != self.identity {
            return Err("service or account changed");
        }
        let Some(info) = api.lookup(&format!("sessions/{}", self.session)).await? else {
            // DELETE marks a session hidden and subsequent scoped reads return 404.
            return Ok(false);
        };
        if info["id"] != self.session
            || info["agent_id"] != self.agent
            || timestamp(&info["created_at"])? != self.created
        {
            return Err("session identity changed");
        }
        if info["status"] != "open" || !info["closed_at"].is_null() {
            return Ok(false);
        }
        if let Some((parent, attempt)) = &self.exact {
            let leader = api.get(&format!("runs/{parent}")).await?;
            return Ok(self.matches_leader(parent, *attempt, &leader));
        }
        Ok(true)
    }

    fn same_attempt(&self, id: &str, attempt: u64, leader: &Value) -> bool {
        leader["id"] == id
            && leader["session_id"] == self.session
            && leader["agent_id"] == self.agent
            && leader["attempts"] == attempt
            && attempt > 0
            && leader["kind"] == "prompt"
    }

    fn matches_leader(&self, id: &str, attempt: u64, leader: &Value) -> bool {
        self.same_attempt(id, attempt, leader) && active(leader)
    }
}

struct Delegation {
    parent: String,
    attempt: u64,
    linked: DateTime<Utc>,
    job: Job,
}

impl Delegation {
    async fn discover(
        api: &Api,
        scope: &Scope,
        member: &Value,
        since: DateTime<Utc>,
    ) -> Result<Option<Self>> {
        let id = identifier(&member["run_id"])?;
        let session = identifier(&member["session_id"])?;
        let tree = api.get(&format!("runs/{id}/children")).await?;
        let link = &tree["parent"];
        if tree["run_id"] != id
            || link["run_id"] != id
            || link["on_parent_cancel"] != "request_cancel"
            || session == scope.session
        {
            return Ok(None);
        }
        let linked = timestamp(&link["created_at"])?;
        let parent = identifier(&link["parent_run_id"])?;
        let age = Utc::now() - linked;
        if linked <= since
            || age < chrono::Duration::zero()
            || (scope.exact.is_some() && age.num_seconds() >= 10)
            || parent == id
            || scope.exact.as_ref().is_some_and(|(root, _)| root != parent)
        {
            return Ok(None);
        }
        let child = api.get(&format!("runs/{id}")).await?;
        if child["id"] != id
            || child["session_id"] != session
            || child["source"] != "subagent"
            || child["agent_id"] != member["agent_id"]
            || child["attempts"] != 1
            || !active(&child)
            || timestamp(&child["created_at"])? != linked
        {
            return Ok(None);
        }
        let leader = api.get(&format!("runs/{parent}")).await?;
        let attempt = leader["attempts"].as_u64().unwrap_or(0);
        if !scope.matches_leader(parent, attempt, &leader)
            || timestamp(&leader["created_at"])? > linked
            || scope
                .exact
                .as_ref()
                .is_some_and(|(_, expected)| *expected != attempt)
        {
            return Ok(None);
        }
        Ok(Some(Self {
            parent: parent.into(),
            attempt,
            linked,
            job: Job::new(session),
        }))
    }
}

struct Watch<'a> {
    scope: Scope,
    worker: &'a str,
    tool: &'a str,
    since: DateTime<Utc>,
    seen: HashSet<String>,
    jobs: HashMap<String, Delegation>,
}

impl Watch<'_> {
    async fn tick(&mut self, api: &Api, ipc: &mut Buddy) -> Result<bool> {
        if !self.scope.alive(api).await? {
            return Ok(false);
        }
        let roster = api
            .get(&format!("sessions/{}/subagents", self.scope.session))
            .await?;
        let mut members = HashMap::new();
        for member in children(&roster)? {
            if member["agent_id"] != self.worker || member["mode"] != "cuemesh-managed" {
                continue;
            }
            let id = identifier(&member["run_id"])?;
            if members.insert(id, member).is_some() {
                return Err("ambiguous delegation");
            }
            if member["status"] != "running" || self.seen.contains(id) {
                continue;
            }
            if self.seen.len() >= MAX_SEEN || self.jobs.len() >= MAX_LIVE {
                return Err("watch capacity exceeded");
            }
            // Remember refused and finished IDs as well. Never evict a tombstone
            // while the stream is alive or a replay could produce a new session.
            self.seen.insert(id.to_owned());
            if let Some(job) = Delegation::discover(api, &self.scope, member, self.since).await? {
                self.jobs.insert(id.to_owned(), job);
            }
        }

        let mut parents: HashMap<String, (Value, Value)> = HashMap::new();
        for (id, task) in &mut self.jobs {
            if task.job.retiring(ipc).await? {
                continue;
            }
            let Some(member) = members.get(id.as_str()) else {
                task.job.end(ipc).await?;
                continue;
            };
            let parent = &task.parent;
            let (leader, tree) = match parents.entry(parent.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let leader = api.get(&format!("runs/{parent}")).await?;
                    let tree = api.get(&format!("runs/{parent}/children")).await?;
                    if tree["run_id"] != *parent {
                        return Err("wrong parent");
                    }
                    entry.insert((leader, tree))
                }
            };
            let link = children(tree)?.iter().find(|item| {
                item["run_id"] == *id
                    && item["session_id"] == task.job.session
                    && item["agent_id"] == self.worker
                    && item["on_parent_cancel"] == "request_cancel"
            });
            let Some(link) = link else {
                task.job.end(ipc).await?;
                continue;
            };
            // Both runs can complete between two polls. A completed leader
            // may settle an already-visible child, never start a new one.
            let settling = task.job.visible()
                && leader["status"] == "completed"
                && matches!(link["status"].as_str(), Some("completed" | "failed"));
            if !self.scope.same_attempt(parent, task.attempt, leader)
                || (!active(leader) && !settling)
                || member["session_id"] != task.job.session
                || timestamp(&link["linked_at"])? != task.linked
                || (Utc::now() - task.linked).num_seconds() >= 3600
            {
                task.job.end(ipc).await?;
                continue;
            }
            // A terminal transition can land between roster and tree reads.
            // Wait for a consistent managed outcome before claiming success.
            if link["status"] == "completed" && member["status"] == "running" {
                continue;
            }
            task.job.step(api, ipc, id, self.tool, link, member).await?;
        }
        self.jobs.retain(|_, task| !task.job.closed);
        Ok(true)
    }
}

pub(super) async fn observe(
    api: &Api,
    target: &str,
    worker: &str,
    tool: &str,
    following: bool,
) -> Result<()> {
    let scope = Scope::open(api, target, following).await?;
    // A session observer and an exact observer must not double-report a job.
    let mut key = DefaultHasher::new();
    (api.port, &scope.identity.account, &scope.session).hash(&mut key);
    let _lock = ServerOptions::new()
        .first_pipe_instance(true)
        .create(format!(
            r"\\.\pipe\cuemesh-shay-watch-{:016x}",
            key.finish()
        ))
        .map_err(|_| "watch already active or unavailable")?;
    let roster = api
        .get(&format!("sessions/{}/subagents", scope.session))
        .await?;
    let mut seen = HashSet::new();
    for member in children(&roster)? {
        if member["agent_id"] == worker {
            seen.insert(identifier(&member["run_id"])?.to_owned());
        }
    }
    if seen.len() >= MAX_SEEN {
        return Err("watch capacity exceeded");
    }
    let mut ipc = timeout(Duration::from_secs(2), Buddy::connect())
        .await
        .map_err(|_| "IPC handshake timeout")??;
    if !scope.alive(api).await? {
        return Ok(());
    }
    let mut watch = Watch {
        scope,
        worker,
        tool,
        since: Utc::now(),
        seen,
        jobs: HashMap::new(),
    };
    let started = Instant::now();
    println!("READY watching new delegated work");
    std::io::stdout()
        .flush()
        .map_err(|_| "ready signal failed")?;
    while following || started.elapsed() < Duration::from_secs(3600) {
        if !timeout(Duration::from_secs(4), watch.tick(api, &mut ipc))
            .await
            .map_err(|_| "watch expired")??
        {
            break;
        }
        sleep(Duration::from_millis(300)).await;
    }
    for task in watch.jobs.values_mut() {
        timeout(Duration::from_millis(500), task.job.end(&mut ipc))
            .await
            .map_err(|_| "IPC timeout")??;
    }
    Ok(())
}
