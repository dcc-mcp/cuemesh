//! SEP-2640 (`io.modelcontextprotocol/skills`) progressive skill discovery and
//! MCP resource reading for CueMesh's unified `/mcp` endpoint.
//!
//! 3-Tier Progressive Disclosure:
//! 1. Discovery (`skills/list`): minimal frontmatter + SHA-256 file manifests.
//! 2. Activation (`skills/get`, `resources/read`): load `SKILL.md` on demand.
//! 3. Execution (`resources/directory/read`, `resources/read`): browse and fetch
//!    supporting references/scripts or `cuemesh://` / `artifact://` URIs.

use crate::{evolution_engine, superagent, AppState};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path, PathBuf};

pub(crate) const SKILLS_EXTENSION_ID: &str = "io.modelcontextprotocol/skills";
const MAX_SKILL_FILES: usize = 200;
const MAX_SKILL_DEPTH: usize = 6;
const DEFAULT_PAGE_SIZE: usize = 50;

#[derive(Debug, Clone, Serialize)]
pub(crate) struct SkillResourceEntry {
    pub uri: String,
    pub digest: String,
    pub size: u64,
}

#[derive(Debug, Clone)]
enum SkillBacking {
    LocalDir { root: PathBuf },
    Dynamic { body: String },
}

#[derive(Debug, Clone)]
struct DiscoveredSkill {
    id: String,
    uri: String,
    frontmatter: Value,
    resources: Option<Vec<SkillResourceEntry>>, // None => "dynamic" per SEP-2640
    source: String,
    backing: SkillBacking,
}

impl DiscoveredSkill {
    fn to_wire_json(&self) -> Value {
        let resources = match &self.resources {
            Some(items) => json!(items),
            None => json!("dynamic"),
        };
        json!({
            "uri": self.uri,
            "frontmatter": self.frontmatter,
            "resources": resources,
            "_meta": {
                "io.modelcontextprotocol.skills/source": self.source,
                "io.modelcontextprotocol.skills/skillId": self.id,
            }
        })
    }
}

async fn discover_all_skills(state: &AppState) -> Vec<DiscoveredSkill> {
    if !state.harness.kernel.is_enabled("skills-provider") {
        return Vec::new();
    }
    let mut skills: BTreeMap<String, DiscoveredSkill> = BTreeMap::new();

    // 1. Local Agent Skills directories (`<dir>/<skill-id>/SKILL.md`).
    for dir in state.harness.skill_dirs() {
        scan_skills_directory(&dir, &mut skills);
    }

    // 2. Dynamic Harness BGPD skill (`skill://cuemesh-harness/SKILL.md`).
    let topo = state.harness.kernel.topology();
    let behavior_lines: Vec<String> = topo
        .behaviors
        .iter()
        .map(|b| {
            format!(
                "- `{}` ({}, plugin=`{}`): {} | surfaces: {}",
                b.id,
                if b.active { "active" } else { "disabled" },
                b.plugin_id,
                b.summary,
                b.surfaces.join(", ")
            )
        })
        .collect();
    let harness_md = format!(
        "---\nname: cuemesh-harness\ndescription: Live Behavior-Guided Progressive Disclosure map of CueMesh profile '{}' (rev {}).\n---\n\n# CueMesh Harness ({profile} / rev {rev})\n\n## Active Behaviors\n{behaviors}\n\n## Introspection Resources\n- `cuemesh://harness/topology`\n- `cuemesh://harness/config`\n- `cuemesh://capabilities/live`\n- `cuemesh://evolution/summary`\n",
        topo.profile,
        topo.revision,
        profile = topo.profile,
        rev = topo.revision,
        behaviors = behavior_lines.join("\n")
    );
    skills.insert(
        "cuemesh-harness".into(),
        DiscoveredSkill {
            id: "cuemesh-harness".into(),
            uri: "skill://cuemesh-harness/SKILL.md".into(),
            frontmatter: json!({
                "name": "cuemesh-harness",
                "description": format!("Live Behavior-Guided Progressive Disclosure map of CueMesh profile '{}' (rev {}).", topo.profile, topo.revision),
                "profile": topo.profile,
                "revision": topo.revision,
            }),
            resources: None,
            source: "harness".into(),
            backing: SkillBacking::Dynamic { body: harness_md },
        },
    );

    // 3. Dynamic Gear Evolution skill (`skill://cuemesh-evolution/SKILL.md`).
    if state.harness.kernel.is_enabled("evolution-engine") {
        let evo = evolution_engine::summary_snapshot(state).await;
        let evo_md = format!(
            "---\nname: cuemesh-evolution\ndescription: Reviewed continuous self-improvement via Gear algorithms (ACE, GEPA, RRSI, OPRO, DarwinX, Curriculum).\n---\n\n# CueMesh Gear Evolution\n\nLive Snapshot:\n```json\n{}\n```\n\nUse `cuemesh_evolution` (read-only/preview) or `/api/v1/evolution/*` to diagnose verified failures, evaluate candidate strategy playbooks with holdout + DarwinX fresh checks, and promote or roll back explicitly.\n",
            serde_json::to_string_pretty(&evo).unwrap_or_else(|_| "{}".into())
        );
        skills.insert(
            "cuemesh-evolution".into(),
            DiscoveredSkill {
                id: "cuemesh-evolution".into(),
                uri: "skill://cuemesh-evolution/SKILL.md".into(),
                frontmatter: json!({
                    "name": "cuemesh-evolution",
                    "description": "Reviewed continuous self-improvement via Gear algorithms (ACE, GEPA, RRSI, OPRO, DarwinX, Curriculum).",
                    "strategyRevision": evo["strategyRevision"],
                    "curriculumCases": evo["curriculumCases"],
                }),
                resources: None,
                source: "evolution".into(),
                backing: SkillBacking::Dynamic { body: evo_md },
            },
        );
    }

    // 4. Declared team workflows projected as progressive skills.
    for wf in &state.directory.team().workflows {
        let id = format!("workflow-{}", wf.id);
        let uri = format!("skill://{id}/SKILL.md");
        let steps_md: Vec<String> = wf
            .steps
            .iter()
            .enumerate()
            .map(|(i, s)| format!("{}. `{}` (agent=`{}`): {}", i + 1, s.id, s.agent_id, s.label))
            .collect();
        let body = format!(
            "---\nname: {id}\ndescription: Declarative CueMesh workflow '{}' for {} ({} steps).\n---\n\n# {}\n\nApp: `{}`\nWorkflow ID: `{}`\n\n## Steps\n{}\n\n## Example Input\n```json\n{}\n```\n",
            wf.name,
            wf.app,
            wf.steps.len(),
            wf.name,
            wf.app,
            wf.id,
            steps_md.join("\n"),
            serde_json::to_string_pretty(&wf.example_input).unwrap_or_else(|_| "{}".into()),
        );
        skills.entry(id.clone()).or_insert(DiscoveredSkill {
            id: id.clone(),
            uri,
            frontmatter: json!({
                "name": id,
                "description": format!("Declarative CueMesh workflow '{}' for {} ({} steps).", wf.name, wf.app, wf.steps.len()),
                "app": wf.app,
                "workflow_id": wf.id,
            }),
            resources: None,
            source: "workflow".into(),
            backing: SkillBacking::Dynamic { body },
        });
    }

    // 5. Optional live DCC-MCP skills from connected DCC instances.
    // Only queried when BOTH `dcc-capabilities` plugin is enabled AND `include_live_dcc_skills` is true.
    let include_dcc = state.harness.kernel.is_enabled("dcc-capabilities")
        && state
            .harness
            .kernel
            .plugin_config("skills-provider")
            .and_then(|c| c["include_live_dcc_skills"].as_bool())
            .unwrap_or(false);
    if include_dcc {
        if let Ok(instances) = state.dcc_mcp_adapter.live_instances().await {
            for inst in instances.into_iter().take(8) {
                let Some(inst_id) = inst["instance_id"].as_str() else {
                    continue;
                };
                let app = inst["dcc_type"].as_str().unwrap_or("dcc");
                if let Ok(dcc_skills) = state.dcc_mcp_adapter.instance_skills(inst_id).await {
                    for sk in dcc_skills {
                        let Some(raw_name) = sk["name"].as_str() else {
                            continue;
                        };
                        let id = format!("dcc-{app}-{raw_name}");
                        let uri = format!("skill://{id}/SKILL.md");
                        let desc = sk["description"]
                            .as_str()
                            .unwrap_or("Live DCC-MCP progressive skill");
                        let body = format!(
                            "---\nname: {id}\ndescription: {desc}\n---\n\n# DCC Skill `{raw_name}` ({app})\n\nInstance: `{inst_id}`\nLoaded: `{}`\nTool count: `{}`\n\nInvoke via `cuemesh_delegate` with `dcc_target: {{\"app\":\"{app}\",\"instance_id\":\"{inst_id}\"}}`.\n",
                            sk["loaded"], sk["tool_count"]
                        );
                        skills.entry(id.clone()).or_insert(DiscoveredSkill {
                            id: id.clone(),
                            uri,
                            frontmatter: json!({
                                "name": id,
                                "description": desc,
                                "app": app,
                                "instance_id": inst_id,
                                "loaded": sk["loaded"],
                            }),
                            resources: None,
                            source: "dcc-mcp".into(),
                            backing: SkillBacking::Dynamic { body },
                        });
                    }
                }
            }
        }
    }

    // Keep local, harness, evolution, and workflow skills ahead of optional live DCC skills
    // so domain-specific skills never bury general platform or user-authored skills off page 1.
    let mut ordered: Vec<DiscoveredSkill> = skills.into_values().collect();
    ordered.sort_by(|a, b| {
        let rank = |src: &str| match src {
            "local" => 0u8,
            "harness" => 1,
            "evolution" => 2,
            "workflow" => 3,
            _ => 4,
        };
        rank(&a.source)
            .cmp(&rank(&b.source))
            .then_with(|| a.id.cmp(&b.id))
    });
    ordered
}

pub(crate) async fn skill_summaries(state: &AppState) -> Vec<Value> {
    discover_all_skills(state)
        .await
        .into_iter()
        .map(|s| {
            json!({
                "id": s.id,
                "uri": s.uri,
                "name": s.frontmatter["name"],
                "description": s.frontmatter["description"],
                "source": s.source,
            })
        })
        .collect()
}

pub(crate) async fn handle_skills_list(
    state: &AppState,
    params: &Value,
) -> Result<Value, (i64, String)> {
    if !state.harness.kernel.is_enabled("skills-provider") {
        return Err((-32601, "skills-provider plugin is disabled".into()));
    }
    let all = discover_all_skills(state).await;
    let offset = params
        .get("cursor")
        .and_then(Value::as_str)
        .and_then(|c| c.parse::<usize>().ok())
        .unwrap_or(0);
    let page: Vec<Value> = all
        .iter()
        .skip(offset)
        .take(DEFAULT_PAGE_SIZE)
        .map(DiscoveredSkill::to_wire_json)
        .collect();
    let mut result = json!({ "skills": page });
    if offset + DEFAULT_PAGE_SIZE < all.len() {
        result["nextCursor"] = json!((offset + DEFAULT_PAGE_SIZE).to_string());
    }
    Ok(result)
}

pub(crate) async fn handle_skills_get(
    state: &AppState,
    params: &Value,
) -> Result<Value, (i64, String)> {
    if !state.harness.kernel.is_enabled("skills-provider") {
        return Err((-32601, "skills-provider plugin is disabled".into()));
    }
    let uri = params
        .get("uri")
        .and_then(Value::as_str)
        .ok_or((-32602, "skills/get requires params.uri".into()))?;
    let all = discover_all_skills(state).await;
    let found = all
        .into_iter()
        .find(|s| s.uri == uri)
        .ok_or((-32002, format!("Skill not found: {uri}")))?;
    Ok(json!({ "skill": found.to_wire_json() }))
}

pub(crate) async fn handle_resources_list(state: &AppState) -> Result<Value, (i64, String)> {
    let mut resources = vec![
        json!({
            "uri": "cuemesh://harness/topology",
            "name": "CueMesh Harness Topology",
            "description": "Behavior-Guided Progressive Disclosure map of seams, plugins, and behaviors.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://harness/config",
            "name": "CueMesh Harness Config",
            "description": "DSH-style resolved profile plugin configuration tree.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://capabilities/live",
            "name": "CueMesh Live Capabilities",
            "description": "Live agents, DCC instances, DCC profiles, workflows, and evolution summary.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://evolution/summary",
            "name": "CueMesh Gear Evolution Summary",
            "description": "Active reviewed ExecutionPlaybook revision, Curriculum suite splits, and OPRO status.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://feed/hot-topics",
            "name": "CueMesh Subscribed Hot Topics",
            "description": "Deduplicated active-subscription hot topics sorted deterministically newest-first (excluding internal run noise).",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://feed/recent",
            "name": "CueMesh Recent Feed & Hot Topics",
            "description": "Latest entries from the CueMesh activity and subscribed hot-topic feed (newest-first).",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://subscriptions/list",
            "name": "CueMesh Saved Subscriptions",
            "description": "User-configured feed subscriptions and filters managed by CueMesh.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "cuemesh://inbox/unread",
            "name": "CueMesh Unread Inbox",
            "description": "Unread notifications, watcher alerts, and run outcomes in CueMesh inbox.",
            "mimeType": "application/json"
        }),
    ];

    for skill in discover_all_skills(state).await {
        resources.push(json!({
            "uri": skill.uri,
            "name": skill.frontmatter["name"],
            "description": skill.frontmatter["description"],
            "mimeType": "text/markdown",
        }));
    }

    if let Ok(store) = state.artifact_store() {
        let base_url = format!("http://{}", state.bind);
        if let Ok(items) = store.list(None, 20, &base_url) {
            for art in items {
                resources.push(json!({
                    "uri": format!("artifact://{}", art.id),
                    "name": art.title,
                    "mimeType": "text/html",
                }));
            }
        }
    }

    Ok(json!({ "resources": resources }))
}

pub(crate) async fn handle_resources_read(
    state: &AppState,
    params: &Value,
) -> Result<Value, (i64, String)> {
    let uri = params
        .get("uri")
        .and_then(Value::as_str)
        .ok_or((-32602, "resources/read requires params.uri".into()))?;

    match uri {
        "cuemesh://harness/topology" => {
            let text = serde_json::to_string_pretty(&state.harness.kernel.topology())
                .unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://harness/config" => {
            let text = serde_json::to_string_pretty(&state.harness.kernel.dump_config())
                .unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://capabilities/live" => {
            let snap = superagent::discover_snapshot(state)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let text = serde_json::to_string_pretty(&snap).unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://evolution/summary" => {
            let snap = evolution_engine::summary_snapshot(state).await;
            let text = serde_json::to_string_pretty(&snap).unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://feed/hot-topics" => {
            let items = superagent::collect_hot_topics(state, None, 20, false, "latest")
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let text = serde_json::to_string_pretty(&json!({
                "sort": "latest",
                "count": items.len(),
                "items": items
            }))
            .unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://feed/recent" => {
            let items = superagent::list_sorted_feed(state, None, 30, false, "latest")
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let text = serde_json::to_string_pretty(&json!({
                "sort": "latest",
                "items": items
            }))
            .unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://subscriptions/list" => {
            let items = state
                .store
                .subscriptions()
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let text = serde_json::to_string_pretty(&json!({ "items": items }))
                .unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        "cuemesh://inbox/unread" => {
            let page = state
                .store
                .inbox_page(cuemesh_persist::InboxFilter {
                    view: Some("unread".into()),
                    kind: None,
                    agent_id: None,
                    limit: 30,
                    before: None,
                })
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let text = serde_json::to_string_pretty(&page).unwrap_or_else(|_| "{}".into());
            return Ok(json!({
                "contents": [{ "uri": uri, "mimeType": "application/json", "text": text }]
            }));
        }
        _ => {}
    }

    if let Some(artifact_id) = uri.strip_prefix("artifact://") {
        let store = state
            .artifact_store()
            .map_err(|e| (-32000, e.to_string()))?;
        let base_url = format!("http://{}", state.bind);
        let manifest = store
            .read(artifact_id, None, true, &base_url)
            .map_err(|_| (-32002, format!("Artifact not found: {uri}")))?;
        let text = serde_json::to_string_pretty(&manifest).unwrap_or_else(|_| "{}".into());
        return Ok(json!({
            "contents": [{
                "uri": uri,
                "mimeType": "application/json",
                "text": text,
            }]
        }));
    }

    if let Some(rest) = uri.strip_prefix("skill://") {
        let (skill_id, rel_path) = rest
            .split_once('/')
            .ok_or((-32602, format!("Invalid skill URI: {uri}")))?;
        let all = discover_all_skills(state).await;
        let skill = all
            .into_iter()
            .find(|s| s.id == skill_id)
            .ok_or((-32002, format!("Skill not found: {skill_id}")))?;
        return match skill.backing {
            SkillBacking::Dynamic { body } => {
                if rel_path != "SKILL.md" {
                    return Err((-32002, format!("Dynamic skill has no resource '{rel_path}'")));
                }
                Ok(json!({
                    "contents": [{
                        "uri": uri,
                        "mimeType": "text/markdown",
                        "text": body,
                    }]
                }))
            }
            SkillBacking::LocalDir { root } => {
                let target = safe_join_skill_path(&root, rel_path)
                    .ok_or((-32602, format!("Invalid skill resource path: {rel_path}")))?;
                let bytes = fs::read(&target)
                    .map_err(|_| (-32002, format!("Skill resource not found: {uri}")))?;
                let mime = guess_mime(&target);
                let item = match String::from_utf8(bytes.clone()) {
                    Ok(text) => json!({ "uri": uri, "mimeType": mime, "text": text }),
                    Err(_) => json!({ "uri": uri, "mimeType": mime, "blob": STANDARD.encode(&bytes) }),
                };
                Ok(json!({ "contents": [item] }))
            }
        };
    }

    Err((-32002, format!("Resource not found: {uri}")))
}

pub(crate) async fn handle_directory_read(
    state: &AppState,
    params: &Value,
) -> Result<Value, (i64, String)> {
    if !state.harness.kernel.is_enabled("skills-provider") {
        return Err((-32601, "skills-provider plugin is disabled".into()));
    }
    let uri = params
        .get("uri")
        .and_then(Value::as_str)
        .ok_or((-32602, "resources/directory/read requires params.uri".into()))?;
    let rest = uri
        .strip_prefix("skill://")
        .ok_or((-32602, "resources/directory/read expects a skill:// URI".into()))?;
    let (skill_id, rel_dir) = match rest.split_once('/') {
        Some((id, sub)) => (id, sub.trim_end_matches('/')),
        None => (rest, ""),
    };
    let all = discover_all_skills(state).await;
    let skill = all
        .into_iter()
        .find(|s| s.id == skill_id)
        .ok_or((-32002, format!("Skill not found: {skill_id}")))?;
    let SkillBacking::LocalDir { root } = skill.backing else {
        return Ok(json!({
            "uri": uri,
            "entries": [{
                "uri": format!("skill://{skill_id}/SKILL.md"),
                "name": "SKILL.md",
                "kind": "file",
            }]
        }));
    };
    let dir_path = if rel_dir.is_empty() {
        root.clone()
    } else {
        safe_join_skill_path(&root, rel_dir)
            .ok_or((-32602, format!("Invalid skill directory path: {rel_dir}")))?
    };
    if !dir_path.is_dir() {
        return Err((-32002, format!("Directory not found: {uri}")));
    }
    let mut entries = Vec::new();
    let mut paths: Vec<PathBuf> = fs::read_dir(&dir_path)
        .map_err(|_| (-32002, format!("Could not read directory: {uri}")))?
        .flatten()
        .map(|e| e.path())
        .collect();
    paths.sort();
    for path in paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let Ok(rel) = path.strip_prefix(&root) else {
            continue;
        };
        let rel_posix = rel.to_string_lossy().replace('\\', "/");
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        if meta.is_dir() {
            entries.push(json!({
                "uri": format!("skill://{skill_id}/{rel_posix}/"),
                "name": name,
                "kind": "directory",
            }));
        } else if meta.is_file() {
            let digest = fs::read(&path)
                .ok()
                .map(|b| format!("sha256:{}", hex::encode(Sha256::digest(&b))));
            entries.push(json!({
                "uri": format!("skill://{skill_id}/{rel_posix}"),
                "name": name,
                "kind": "file",
                "size": meta.len(),
                "digest": digest,
            }));
        }
    }
    Ok(json!({ "uri": uri, "entries": entries }))
}

fn scan_skills_directory(dir: &Path, out: &mut BTreeMap<String, DiscoveredSkill>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let skill_dir = entry.path();
        if !skill_dir.is_dir() {
            continue;
        }
        let skill_md = skill_dir.join("SKILL.md");
        if !skill_md.is_file() {
            continue;
        }
        let Some(id) = skill_dir.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if id.is_empty()
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            continue;
        }
        let Ok(raw_md) = fs::read_to_string(&skill_md) else {
            continue;
        };
        let frontmatter = parse_frontmatter(id, &raw_md);
        let mut resources = Vec::new();
        if let Ok(canonical_root) = skill_dir.canonicalize() {
            collect_skill_files(&canonical_root, &canonical_root, id, 0, &mut resources);
            resources.sort_by(|a, b| a.uri.cmp(&b.uri));
            out.entry(id.to_string()).or_insert(DiscoveredSkill {
                id: id.to_string(),
                uri: format!("skill://{id}/SKILL.md"),
                frontmatter,
                resources: Some(resources),
                source: "local".into(),
                backing: SkillBacking::LocalDir {
                    root: canonical_root,
                },
            });
        }
    }
}

fn parse_frontmatter(fallback_name: &str, markdown: &str) -> Value {
    let normalized = markdown.replace("\r\n", "\n");
    if let Some(rest) = normalized.strip_prefix("---\n") {
        if let Some((yaml_block, _)) = rest.split_once("\n---") {
            if let Ok(mut parsed) = serde_yaml::from_str::<Value>(yaml_block) {
                if let Some(obj) = parsed.as_object_mut() {
                    obj.entry("name".to_string())
                        .or_insert_with(|| json!(fallback_name));
                    obj.entry("description".to_string())
                        .or_insert_with(|| json!(format!("CueMesh skill {fallback_name}")));
                    return parsed;
                }
            }
        }
    }
    json!({
        "name": fallback_name,
        "description": format!("CueMesh skill {fallback_name}"),
    })
}

fn collect_skill_files(
    root: &Path,
    current: &Path,
    skill_id: &str,
    depth: usize,
    out: &mut Vec<SkillResourceEntry>,
) {
    if depth > MAX_SKILL_DEPTH || out.len() >= MAX_SKILL_FILES {
        return;
    }
    let Ok(entries) = fs::read_dir(current) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        if out.len() >= MAX_SKILL_FILES {
            break;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_skill_files(root, &path, skill_id, depth + 1, out);
        } else if meta.is_file() {
            let Ok(rel) = path.strip_prefix(root) else {
                continue;
            };
            let rel_posix = rel.to_string_lossy().replace('\\', "/");
            if let Ok(bytes) = fs::read(&path) {
                let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
                out.push(SkillResourceEntry {
                    uri: format!("skill://{skill_id}/{rel_posix}"),
                    digest,
                    size: bytes.len() as u64,
                });
            }
        }
    }
}

fn safe_join_skill_path(root: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() || rel.contains('\0') {
        return None;
    }
    let rel_path = Path::new(rel);
    if rel_path.is_absolute() {
        return None;
    }
    for comp in rel_path.components() {
        match comp {
            Component::Normal(_) => {}
            _ => return None,
        }
    }
    let joined = root.join(rel_path);
    let canonical = joined.canonicalize().ok()?;
    canonical.starts_with(root).then_some(canonical)
}

fn guess_mime(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "md" => "text/markdown",
        "json" => "application/json",
        "yaml" | "yml" => "application/yaml",
        "py" => "text/x-python",
        "sh" | "ps1" => "text/plain",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "svg" => "image/svg+xml",
        _ => "text/plain",
    }
}
