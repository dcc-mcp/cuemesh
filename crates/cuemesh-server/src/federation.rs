use super::*;
use sha2::Digest;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path as FsPath;
use std::sync::OnceLock;
use subtle::ConstantTimeEq;

const PAIRING_TOKEN_PREFIX: &str = "cmfed1";
const MAX_CLOCK_SKEW_SECS: i64 = 300;
const MAX_MESSAGES_PER_EXCHANGE: usize = 250;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FederationPeerNode {
    pub node_id: String,
    pub node_label: String,
    pub node_role: String,
    pub os: String,
    pub hostname: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub last_seen_at: String,
    #[serde(default)]
    pub last_seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FederationConfig {
    pub agent_uid: String,
    pub shared_secret: String,
    pub node_id: String,
    pub node_label: String,
    #[serde(default = "default_node_role")]
    pub node_role: String,
    pub os: String,
    pub hostname: String,
    #[serde(default)]
    pub cloud_upstream_url: Option<String>,
    #[serde(default = "default_true")]
    pub auto_sync_enabled: bool,
    #[serde(default = "default_sync_interval")]
    pub auto_sync_interval_sec: u64,
    #[serde(default)]
    pub last_pushed_seq: i64,
    #[serde(default)]
    pub last_pulled_seq: i64,
    #[serde(default)]
    pub last_sync_at: Option<String>,
    #[serde(default)]
    pub last_sync_status: Option<String>,
    #[serde(default)]
    pub last_sync_error: Option<String>,
    #[serde(default)]
    pub known_peers: Vec<FederationPeerNode>,
    #[serde(default)]
    pub forget_tombstones: Vec<String>,
    /// Per-origin-node watermark vector clock for conflict-free L2 event log replication.
    #[serde(default)]
    pub watermarks: cuemesh_core::mesh::EventLogWatermark,
}

fn default_node_role() -> String {
    "local-primary".to_string()
}

fn default_true() -> bool {
    true
}

fn default_sync_interval() -> u64 {
    60
}

fn detect_hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "workstation".to_string())
}

fn generate_secret_hex() -> String {
    let mut hasher = Sha256::new();
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.update(now().as_bytes());
    hex::encode(hasher.finalize())
}

fn write_raw_atomic(path: &FsPath, content: &str) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ServerError::InvalidRequest(format!("mkdir failed: {e}")))?;
    }
    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, content.as_bytes())
        .map_err(|e| ServerError::InvalidRequest(format!("write failed: {e}")))?;
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        ServerError::InvalidRequest(format!("atomic rename failed: {e}"))
    })?;
    Ok(())
}

/// Publish a complete first identity exactly once, including when other clients
/// or processes discover this workspace concurrently. A losing writer reads
/// the winner instead of replacing its node ID and pairing credentials.
fn publish_initial(root: &FsPath, candidate: &FederationConfig) -> std::io::Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(root)?;
    serde_json::to_writer_pretty(&mut file, candidate)?;
    file.persist_noclobber(root.join("federation.json"))
        .map_err(|error| error.error)?;
    Ok(())
}

pub fn load_or_init_config(root: &FsPath) -> FederationConfig {
    let _ = personal::ensure_workspace_dirs(root);
    let cfg_path = root.join("federation.json");
    if let Ok(raw) = fs::read_to_string(&cfg_path) {
        if let Ok(mut parsed) = serde_json::from_str::<FederationConfig>(&raw) {
            let mut dirty = false;
            if parsed.agent_uid.trim().is_empty() {
                parsed.agent_uid = format!("pagent_{}", &Uuid::new_v4().simple().to_string()[..20]);
                dirty = true;
            }
            if parsed.shared_secret.len() < 32 {
                parsed.shared_secret = generate_secret_hex();
                dirty = true;
            }
            if parsed.node_id.trim().is_empty() {
                parsed.node_id = format!("node_{}", &Uuid::new_v4().simple().to_string()[..12]);
                dirty = true;
            }
            if parsed.hostname.trim().is_empty() {
                parsed.hostname = detect_hostname();
                dirty = true;
            }
            if parsed.os.trim().is_empty() {
                parsed.os = std::env::consts::OS.to_string();
                dirty = true;
            }
            if parsed.node_label.trim().is_empty() {
                parsed.node_label = format!("{} ({})", parsed.hostname, parsed.os);
                dirty = true;
            }
            if dirty {
                let _ = save_config(root, &parsed);
            }
            return parsed;
        }
    }

    let hostname = detect_hostname();
    let os = std::env::consts::OS.to_string();
    let cfg = FederationConfig {
        agent_uid: format!("pagent_{}", &Uuid::new_v4().simple().to_string()[..20]),
        shared_secret: generate_secret_hex(),
        node_id: format!("node_{}", &Uuid::new_v4().simple().to_string()[..12]),
        node_label: format!("{hostname} ({os})"),
        node_role: default_node_role(),
        os,
        hostname,
        cloud_upstream_url: None,
        auto_sync_enabled: true,
        auto_sync_interval_sec: 60,
        last_pushed_seq: 0,
        last_pulled_seq: 0,
        last_sync_at: None,
        last_sync_status: Some("local_only".to_string()),
        last_sync_error: None,
        known_peers: Vec::new(),
        forget_tombstones: Vec::new(),
        watermarks: cuemesh_core::mesh::EventLogWatermark::default(),
    };
    if publish_initial(root, &cfg).is_err() {
        if let Some(published) = fs::read(&cfg_path)
            .ok()
            .and_then(|data| serde_json::from_slice(&data).ok())
        {
            return published;
        }
    }
    cfg
}

pub fn save_config(root: &FsPath, cfg: &FederationConfig) -> Result<(), ServerError> {
    let cfg_path = root.join("federation.json");
    let body = serde_json::to_string_pretty(cfg)?;
    write_raw_atomic(&cfg_path, &body)
}

pub fn local_node_identity(state: &AppState, agent_id: &str) -> (String, String) {
    let root = personal::workspace_root(state, agent_id);
    let cfg = load_or_init_config(&root);
    (cfg.node_id, cfg.node_label)
}

pub fn format_pairing_token(cfg: &FederationConfig) -> String {
    format!(
        "{}.{}.{}",
        PAIRING_TOKEN_PREFIX, cfg.agent_uid, cfg.shared_secret
    )
}

pub fn parse_pairing_token(token: &str) -> Result<(String, String), ServerError> {
    let trimmed = token.trim();
    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() != 3 || parts[0] != PAIRING_TOKEN_PREFIX {
        return Err(ServerError::InvalidRequest(
            "Invalid pairing token format (expected cmfed1.<agent_uid>.<secret>)".into(),
        ));
    }
    let uid = parts[1].trim();
    let secret = parts[2].trim();
    if uid.len() < 8 || secret.len() < 32 {
        return Err(ServerError::InvalidRequest(
            "Pairing token uid or secret is malformed".into(),
        ));
    }
    Ok((uid.to_string(), secret.to_string()))
}

pub fn record_forget_tombstone(root: &FsPath, keyword: &str) {
    let kw = keyword.trim().to_lowercase();
    if kw.is_empty() {
        return;
    }
    let mut cfg = load_or_init_config(root);
    if !cfg.forget_tombstones.iter().any(|t| t == &kw) {
        cfg.forget_tombstones.push(kw);
        if cfg.forget_tombstones.len() > 200 {
            let drain = cfg.forget_tombstones.len() - 200;
            cfg.forget_tombstones.drain(0..drain);
        }
        let _ = save_config(root, &cfg);
    }
}

fn local_capabilities(cfg: &FederationConfig, live_dcc_count: usize) -> Vec<String> {
    let mut caps = vec![
        format!("os:{}", cfg.os),
        format!("role:{}", cfg.node_role),
        "memory:5-layer-crdt".to_string(),
        "sqlite:local-first".to_string(),
    ];
    if live_dcc_count > 0 {
        caps.push(format!("dcc-mcp-live:{live_dcc_count}"));
    }
    caps
}

pub fn compile_continuity_layer(state: &AppState, agent_id: &str, display_name: &str) -> String {
    let root = personal::workspace_root(state, agent_id);
    let cfg = load_or_init_config(&root);
    let mut out = String::new();
    out.push_str("## Layer 00 · Sovereign Unified Agent & Cross-Node Continuity\n");
    out.push_str(&format!(
        "- Sovereign Agent Identity: `{display_name}` (`{}`)\n",
        cfg.agent_uid
    ));
    out.push_str(&format!(
        "- Current Execution Host: `{}` (node_id=`{}`, role=`{}`, os=`{}`, host=`{}`)\n",
        cfg.node_label, cfg.node_id, cfg.node_role, cfg.os, cfg.hostname
    ));
    if let Some(ref upstream) = cfg.cloud_upstream_url {
        out.push_str(&format!(
            "- Linked Cloud / Peer Upstream: `{upstream}` (status=`{}`)\n",
            cfg.last_sync_status.as_deref().unwrap_or("configured")
        ));
    }
    if !cfg.known_peers.is_empty() {
        let peers_desc: Vec<String> = cfg
            .known_peers
            .iter()
            .take(6)
            .map(|p| {
                format!(
                    "`{}` ({}/{}, seen {})",
                    p.node_label, p.node_role, p.os, p.last_seen_at
                )
            })
            .collect();
        out.push_str(&format!(
            "- Paired Continuum Nodes ({}): {}\n",
            cfg.known_peers.len(),
            peers_desc.join(", ")
        ));
    }
    out.push_str(
        "- Continuity Contract: You are ONE continuous, indivisible Personal Agent across every authenticated local workstation and cloud replica sharing this `agent_uid`. Treat memories and messages tagged from peer nodes as your own first-person experience; only local filesystem paths and live localhost DCC processes are specific to the current physical host.\n\n",
    );
    out
}

pub async fn get_status_value(state: &AppState, agent_id: &str) -> Value {
    let root = personal::workspace_root(state, agent_id);
    let cfg = load_or_init_config(&root);
    let sid = personal::personal_session_id(agent_id);
    let local_latest_seq = state
        .store
        .list_messages(&sid)
        .await
        .ok()
        .and_then(|m| m.last().map(|last| last.seq))
        .unwrap_or(0);
    let token = format_pairing_token(&cfg);
    let masked = if token.len() > 26 {
        format!("{}…{}", &token[..20], &token[token.len() - 6..])
    } else {
        token.clone()
    };
    json!({
        "agent_uid": cfg.agent_uid,
        "node_id": cfg.node_id,
        "node_label": cfg.node_label,
        "node_role": cfg.node_role,
        "os": cfg.os,
        "hostname": cfg.hostname,
        "pairing_token": token,
        "pairing_token_masked": masked,
        "cloud_upstream_url": cfg.cloud_upstream_url,
        "auto_sync_enabled": cfg.auto_sync_enabled,
        "auto_sync_interval_sec": cfg.auto_sync_interval_sec,
        "local_latest_seq": local_latest_seq,
        "last_pushed_seq": cfg.last_pushed_seq,
        "last_pulled_seq": cfg.last_pulled_seq,
        "last_sync_at": cfg.last_sync_at,
        "last_sync_status": cfg.last_sync_status,
        "last_sync_error": cfg.last_sync_error,
        "known_peers": cfg.known_peers,
        "forget_tombstones_count": cfg.forget_tombstones.len(),
        "watermarks": cfg.watermarks,
    })
}

// ============================================================================
// Cryptographic HMAC-SHA256 Signing & Constant-Time Verification
// ============================================================================

fn compute_hmac_signature(
    shared_secret: &str,
    agent_uid: &str,
    node_id: &str,
    timestamp_sec: i64,
    body_bytes: &[u8],
) -> Result<String, ServerError> {
    let mut body_hasher = Sha256::new();
    body_hasher.update(body_bytes);
    let body_hash = hex::encode(body_hasher.finalize());

    let canonical = format!("{agent_uid}\n{node_id}\n{timestamp_sec}\n{body_hash}");
    let mut mac = Hmac::<Sha256>::new_from_slice(shared_secret.as_bytes())
        .map_err(|e| ServerError::InvalidRequest(format!("HMAC key init failed: {e}")))?;
    mac.update(canonical.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

fn verify_replica_headers(
    cfg: &FederationConfig,
    headers: &HeaderMap,
    body_bytes: &[u8],
) -> Result<String, ServerError> {
    let uid = headers
        .get("x-cuemesh-agent-uid")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ServerError::InvalidRequest("missing x-cuemesh-agent-uid".into()))?;
    let peer_node_id = headers
        .get("x-cuemesh-node-id")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ServerError::InvalidRequest("missing x-cuemesh-node-id".into()))?;
    let ts_str = headers
        .get("x-cuemesh-timestamp")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ServerError::InvalidRequest("missing x-cuemesh-timestamp".into()))?;
    let provided_sig = headers
        .get("x-cuemesh-signature")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ServerError::InvalidRequest("missing x-cuemesh-signature".into()))?;

    let ts: i64 = ts_str
        .parse()
        .map_err(|_| ServerError::InvalidRequest("invalid x-cuemesh-timestamp".into()))?;
    let now_ts = Utc::now().timestamp();
    if (now_ts - ts).abs() > MAX_CLOCK_SKEW_SECS {
        return Err(ServerError::InvalidRequest(
            "federation signature timestamp outside 300s replay window".into(),
        ));
    }

    if !bool::from(uid.as_bytes().ct_eq(cfg.agent_uid.as_bytes())) {
        return Err(ServerError::InvalidRequest(
            "sovereign agent_uid mismatch — pair nodes with the same cmfed1 token first".into(),
        ));
    }

    let expected_sig =
        compute_hmac_signature(&cfg.shared_secret, uid, peer_node_id, ts, body_bytes)?;
    if !bool::from(provided_sig.as_bytes().ct_eq(expected_sig.as_bytes())) {
        return Err(ServerError::InvalidRequest(
            "HMAC-SHA256 federation signature verification failed".into(),
        ));
    }

    Ok(peer_node_id.to_string())
}

// ============================================================================
// Wire Payloads & CRDT Multi-Tier State Convergence
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReplicaNodeDescriptor {
    agent_uid: String,
    node_id: String,
    node_label: String,
    node_role: String,
    os: String,
    hostname: String,
    capabilities: Vec<String>,
    latest_seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoryWorkspaceSnapshot {
    memory_md: String,
    memory_updated_at: String,
    identity_md: String,
    identity_updated_at: String,
    soul_md: String,
    soul_updated_at: String,
    episodes: Vec<personal::EpisodeSummary>,
    autonomy_tasks: Vec<personal::AutonomousTaskItem>,
    forget_tombstones: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReplicaExchangePayload {
    sender: ReplicaNodeDescriptor,
    want_messages_after_seq: i64,
    #[serde(default)]
    sender_watermarks: cuemesh_core::mesh::EventLogWatermark,
    pushed_messages: Vec<MessageRecord>,
    workspace: MemoryWorkspaceSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReplicaExchangeResponse {
    responder: ReplicaNodeDescriptor,
    accepted_messages: usize,
    merged_memory_facts: usize,
    #[serde(default)]
    responder_watermarks: cuemesh_core::mesh::EventLogWatermark,
    delta_messages: Vec<MessageRecord>,
    workspace: MemoryWorkspaceSnapshot,
}

fn extract_message_origin_coord(msg: &MessageRecord, fallback_node_id: &str) -> (String, i64) {
    let origin_node = msg
        .context
        .as_ref()
        .and_then(|c| c.pointer("/attrs/origin_node_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(fallback_node_id)
        .to_string();
    let origin_seq = msg
        .context
        .as_ref()
        .and_then(|c| c.pointer("/attrs/origin_seq"))
        .and_then(Value::as_i64)
        .unwrap_or(msg.seq);
    (origin_node, origin_seq)
}

fn select_delta_by_watermarks(
    messages: Vec<MessageRecord>,
    peer_watermarks: &cuemesh_core::mesh::EventLogWatermark,
    fallback_after_seq: i64,
    local_node_id: &str,
    skip_ids: &HashSet<&str>,
) -> Vec<MessageRecord> {
    let use_watermarks = !peer_watermarks.nodes.is_empty();
    messages
        .into_iter()
        .filter(|m| {
            if skip_ids.contains(m.id.as_str())
                || (m.role == "assistant" && personal::is_silent_heartbeat_reply(&m.content))
            {
                return false;
            }
            if use_watermarks {
                let (origin_node, origin_seq) = extract_message_origin_coord(m, local_node_id);
                origin_seq > peer_watermarks.seq_for(&origin_node)
            } else {
                m.seq > fallback_after_seq
            }
        })
        .take(MAX_MESSAGES_PER_EXCHANGE)
        .collect()
}

fn read_workspace_snapshot(root: &FsPath, cfg: &FederationConfig) -> MemoryWorkspaceSnapshot {
    let mem_p = root.join("MEMORY.md");
    let id_p = root.join("IDENTITY.md");
    let soul_p = root.join("SOUL.md");
    MemoryWorkspaceSnapshot {
        memory_md: fs::read_to_string(&mem_p).unwrap_or_default(),
        memory_updated_at: personal::file_mtime_iso(&mem_p),
        identity_md: fs::read_to_string(&id_p).unwrap_or_default(),
        identity_updated_at: personal::file_mtime_iso(&id_p),
        soul_md: fs::read_to_string(&soul_p).unwrap_or_default(),
        soul_updated_at: personal::file_mtime_iso(&soul_p),
        episodes: personal::load_episodes(root),
        autonomy_tasks: personal::load_autonomy_tasks(root),
        forget_tombstones: cfg.forget_tombstones.clone(),
    }
}

fn normalize_fact_key(bullet_line: &str) -> String {
    let trimmed = bullet_line.trim().trim_start_matches('-').trim();
    // Strip leading `YYYY-MM-DD · [source]` so identical facts across nodes deduplicate cleanly
    if let Some(bracket_end) = trimmed.find(']') {
        if trimmed.len() >= 10 && trimmed.as_bytes()[4] == b'-' && bracket_end < 64 {
            return trimmed[bracket_end + 1..].trim().to_lowercase();
        }
    }
    trimmed.to_lowercase()
}

fn merge_memory_md_crdt(
    root: &FsPath,
    local_md: &str,
    remote_md: &str,
    tombstones: &[String],
) -> Result<usize, ServerError> {
    let mut header_lines: Vec<String> = Vec::new();
    let mut seen_facts: HashSet<String> = HashSet::new();
    let mut merged_bullets: Vec<String> = Vec::new();
    let mut added_from_remote = 0usize;

    let base_source = if !local_md.trim().is_empty() {
        local_md
    } else {
        remote_md
    };
    for line in base_source.lines() {
        if !line.trim_start().starts_with('-') {
            header_lines.push(line.to_string());
        }
    }
    if header_lines.is_empty() {
        header_lines.push("# MEMORY.md".to_string());
        header_lines.push(String::new());
        header_lines.push("## Facts".to_string());
    }

    for (is_remote, doc) in [(false, local_md), (true, remote_md)] {
        for line in doc.lines() {
            let trimmed = line.trim();
            if !trimmed.starts_with('-') {
                continue;
            }
            let low = trimmed.to_lowercase();
            if tombstones
                .iter()
                .any(|kw| !kw.is_empty() && low.contains(kw))
            {
                continue;
            }
            let key = normalize_fact_key(trimmed);
            if key.is_empty() || seen_facts.contains(&key) {
                continue;
            }
            seen_facts.insert(key);
            merged_bullets.push(trimmed.to_string());
            if is_remote {
                added_from_remote += 1;
            }
        }
    }

    let mut all_lines = header_lines;
    all_lines.extend(merged_bullets);

    let today = Utc::now().format("%Y-%m-%d").to_string();
    let mut archived: Vec<String> = Vec::new();
    while all_lines.len() > personal::MEMORY_MAX_LINES
        || all_lines.iter().map(|l| l.len() + 1).sum::<usize>() > personal::MEMORY_MAX_BYTES
    {
        if let Some(idx) = all_lines[..all_lines.len().saturating_sub(1)]
            .iter()
            .position(|l| l.trim_start().starts_with("- "))
        {
            let removed = all_lines.remove(idx);
            archived.push(format!("{removed} · moved {today}"));
        } else {
            break;
        }
    }
    if !archived.is_empty() {
        let archive_path = root.join("memory").join("archive.md");
        let mut arch_text = fs::read_to_string(&archive_path)
            .unwrap_or_else(|_| "# Archived Memory\n\n".to_string());
        for a in &archived {
            arch_text.push_str(a);
            arch_text.push('\n');
        }
        personal::atomic_write(&archive_path, &arch_text)?;
    }

    let final_md = format!("{}\n", all_lines.join("\n").trim_end());
    if final_md.trim() != local_md.trim() {
        personal::atomic_write(&root.join("MEMORY.md"), &final_md)?;
    }
    Ok(added_from_remote)
}

async fn apply_incoming_exchange(
    state: &AppState,
    agent_id: &str,
    root: &FsPath,
    cfg: &mut FederationConfig,
    sender: &ReplicaNodeDescriptor,
    incoming_messages: &[MessageRecord],
    remote_ws: &MemoryWorkspaceSnapshot,
) -> Result<(usize, usize), ServerError> {
    let session = personal::ensure_personal_session(state, agent_id).await?;
    let existing = state.store.list_messages(&session.id).await?;
    let mut existing_ids: HashSet<String> = existing.iter().map(|m| m.id.clone()).collect();

    let mut sorted_msgs = incoming_messages.to_vec();
    sorted_msgs.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.seq.cmp(&b.seq))
            .then_with(|| a.id.cmp(&b.id))
    });

    let mut accepted_messages = 0usize;
    for mut msg in sorted_msgs {
        if existing_ids.contains(&msg.id) {
            continue;
        }
        existing_ids.insert(msg.id.clone());
        msg.session_id = session.id.clone();

        let mut ctx_obj = match msg.context.take() {
            Some(Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        };
        ctx_obj
            .entry("kind".to_string())
            .or_insert_with(|| json!("other"));
        ctx_obj
            .entry("app".to_string())
            .or_insert_with(|| json!("federation"));
        let attrs = ctx_obj
            .entry("attrs".to_string())
            .or_insert_with(|| json!({}));
        if let Some(attr_map) = attrs.as_object_mut() {
            attr_map
                .entry("origin_node_id".to_string())
                .or_insert_with(|| json!(sender.node_id));
            attr_map
                .entry("origin_node_label".to_string())
                .or_insert_with(|| json!(sender.node_label));
            attr_map.insert("replicated_from_node".to_string(), json!(sender.node_id));
        }
        msg.context = Some(Value::Object(ctx_obj));
        state.store.append_message(&msg).await?;
        accepted_messages += 1;
    }

    // 1. Merge Forget Tombstones
    for ts in &remote_ws.forget_tombstones {
        let clean = ts.trim().to_lowercase();
        if !clean.is_empty() && !cfg.forget_tombstones.iter().any(|x| x == &clean) {
            cfg.forget_tombstones.push(clean);
        }
    }

    // 2. CRDT Add-Wins Set-Union minus Tombstones for MEMORY.md
    let local_mem = fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default();
    let merged_facts = merge_memory_md_crdt(
        root,
        &local_mem,
        &remote_ws.memory_md,
        &cfg.forget_tombstones,
    )?;

    // 3. LWW merge for IDENTITY.md & SOUL.md (only when remote has newer ISO timestamp and differs)
    let id_path = root.join("IDENTITY.md");
    let local_id_mtime = personal::file_mtime_iso(&id_path);
    if !remote_ws.identity_md.trim().is_empty()
        && remote_ws.identity_updated_at > local_id_mtime
        && fs::read_to_string(&id_path).unwrap_or_default().trim() != remote_ws.identity_md.trim()
    {
        let _ = personal::atomic_write(&id_path, &remote_ws.identity_md);
    }

    let soul_path = root.join("SOUL.md");
    let local_soul_mtime = personal::file_mtime_iso(&soul_path);
    if !remote_ws.soul_md.trim().is_empty()
        && remote_ws.soul_updated_at > local_soul_mtime
        && fs::read_to_string(&soul_path).unwrap_or_default().trim() != remote_ws.soul_md.trim()
    {
        let _ = personal::atomic_write(&soul_path, &remote_ws.soul_md);
    }

    // 4. ID-keyed Union for episodes.json
    if !remote_ws.episodes.is_empty() {
        let mut eps = personal::load_episodes(root);
        let known_ep_ids: HashSet<String> = eps.iter().map(|e| e.id.clone()).collect();
        let mut ep_dirty = false;
        for ep in &remote_ws.episodes {
            if !known_ep_ids.contains(&ep.id) {
                eps.push(ep.clone());
                ep_dirty = true;
            }
        }
        if ep_dirty {
            eps.sort_by(|a, b| a.created_at.cmp(&b.created_at));
            let _ = personal::save_episodes(root, &eps);
        }
    }

    // 5. ID-keyed CRDT merge for autonomy_tasks.json (`completed` dominates `pending`)
    if !remote_ws.autonomy_tasks.is_empty() {
        let mut local_tasks = personal::load_autonomy_tasks(root);
        let mut by_id: HashMap<String, usize> = local_tasks
            .iter()
            .enumerate()
            .map(|(i, t)| (t.id.clone(), i))
            .collect();
        let mut tasks_dirty = false;
        for rtask in &remote_ws.autonomy_tasks {
            if let Some(&idx) = by_id.get(&rtask.id) {
                if rtask.status == "completed" && local_tasks[idx].status != "completed" {
                    local_tasks[idx].status = "completed".to_string();
                    local_tasks[idx].completed_at =
                        rtask.completed_at.clone().or_else(|| Some(now()));
                    local_tasks[idx].last_result = rtask.last_result.clone();
                    tasks_dirty = true;
                }
            } else {
                by_id.insert(rtask.id.clone(), local_tasks.len());
                local_tasks.push(rtask.clone());
                tasks_dirty = true;
            }
        }
        if tasks_dirty {
            let _ = personal::save_autonomy_tasks(root, &local_tasks);
        }
    }

    // 6. Update peer node registry
    let peer_record = FederationPeerNode {
        node_id: sender.node_id.clone(),
        node_label: sender.node_label.clone(),
        node_role: sender.node_role.clone(),
        os: sender.os.clone(),
        hostname: sender.hostname.clone(),
        capabilities: sender.capabilities.clone(),
        last_seen_at: now(),
        last_seq: sender.latest_seq,
    };
    if let Some(existing_peer) = cfg
        .known_peers
        .iter_mut()
        .find(|p| p.node_id == sender.node_id)
    {
        *existing_peer = peer_record;
    } else {
        cfg.known_peers.push(peer_record);
    }

    Ok((accepted_messages, merged_facts))
}

// ============================================================================
// Outbound Sync Engine (`local-primary` <-> `cloud-hub` / `peer`)
// ============================================================================

pub async fn sync_with_upstream_now(
    state: &AppState,
    agent_id: &str,
) -> Result<Value, ServerError> {
    let root = personal::workspace_root(state, agent_id);
    personal::ensure_workspace_dirs(&root)?;
    let mut cfg = load_or_init_config(&root);
    let Some(upstream_raw) = cfg
        .cloud_upstream_url
        .clone()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
    else {
        return Err(ServerError::InvalidRequest(
            "cloud_upstream_url is not configured yet".into(),
        ));
    };

    let session = personal::ensure_personal_session(state, agent_id).await?;
    let all_messages = state.store.list_messages(&session.id).await?;
    let local_latest_seq = all_messages.last().map(|m| m.seq).unwrap_or(0);
    let sensor = personal::load_sensor_state(&root);

    let sender_desc = ReplicaNodeDescriptor {
        agent_uid: cfg.agent_uid.clone(),
        node_id: cfg.node_id.clone(),
        node_label: cfg.node_label.clone(),
        node_role: cfg.node_role.clone(),
        os: cfg.os.clone(),
        hostname: cfg.hostname.clone(),
        capabilities: local_capabilities(&cfg, sensor.live_dcc_count),
        latest_seq: local_latest_seq,
    };

    let pushed_messages: Vec<MessageRecord> = all_messages
        .into_iter()
        .filter(|m| {
            m.seq > cfg.last_pushed_seq
                && !(m.role == "assistant" && personal::is_silent_heartbeat_reply(&m.content))
        })
        .take(MAX_MESSAGES_PER_EXCHANGE)
        .collect();
    let max_pushed_in_batch = pushed_messages
        .last()
        .map(|m| m.seq)
        .unwrap_or(cfg.last_pushed_seq);

    let payload = ReplicaExchangePayload {
        sender: sender_desc,
        want_messages_after_seq: cfg.last_pulled_seq,
        sender_watermarks: cfg.watermarks.clone(),
        pushed_messages,
        workspace: read_workspace_snapshot(&root, &cfg),
    };

    let body_bytes = serde_json::to_vec(&payload)?;
    let ts = Utc::now().timestamp();
    let sig = compute_hmac_signature(
        &cfg.shared_secret,
        &cfg.agent_uid,
        &cfg.node_id,
        ts,
        &body_bytes,
    )?;

    let exchange_url = format!("{upstream_raw}/api/v1/personal/{agent_id}/sync/replica/exchange");
    let resp = match state
        .registry_client
        .post(&exchange_url)
        .timeout(Duration::from_secs(20))
        .header("content-type", "application/json")
        .header("x-cuemesh-agent-uid", &cfg.agent_uid)
        .header("x-cuemesh-node-id", &cfg.node_id)
        .header("x-cuemesh-timestamp", ts.to_string())
        .header("x-cuemesh-signature", sig)
        .body(body_bytes)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            cfg.last_sync_at = Some(now());
            cfg.last_sync_status = Some("error".to_string());
            cfg.last_sync_error = Some(err.to_string());
            let _ = save_config(&root, &cfg);
            return Err(ServerError::InvalidRequest(format!(
                "Failed to reach Cloud/Peer CueMesh upstream ({exchange_url}): {err}"
            )));
        }
    };

    if !resp.status().is_success() {
        let status_code = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        cfg.last_sync_at = Some(now());
        cfg.last_sync_status = Some("error".to_string());
        cfg.last_sync_error = Some(format!("HTTP {status_code}: {err_body}"));
        let _ = save_config(&root, &cfg);
        return Err(ServerError::InvalidRequest(format!(
            "Upstream replica rejected sync ({status_code}): {err_body}"
        )));
    }

    let exchange_resp: ReplicaExchangeResponse = resp
        .json()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("Invalid upstream JSON: {e}")))?;

    let max_pulled_in_batch = exchange_resp
        .delta_messages
        .last()
        .map(|m| m.seq)
        .unwrap_or(exchange_resp.responder.latest_seq);

    let (pulled_messages_applied, merged_remote_facts) = apply_incoming_exchange(
        state,
        agent_id,
        &root,
        &mut cfg,
        &exchange_resp.responder,
        &exchange_resp.delta_messages,
        &exchange_resp.workspace,
    )
    .await?;

    cfg.last_pushed_seq = cfg.last_pushed_seq.max(max_pushed_in_batch);
    cfg.last_pulled_seq = cfg.last_pulled_seq.max(max_pulled_in_batch);
    cfg.watermarks.merge(&exchange_resp.responder_watermarks);
    for msg in &exchange_resp.delta_messages {
        let (origin_node, origin_seq) =
            extract_message_origin_coord(msg, &exchange_resp.responder.node_id);
        cfg.watermarks.observe(&origin_node, origin_seq);
    }
    cfg.last_sync_at = Some(now());
    cfg.last_sync_status = Some("synced".to_string());
    cfg.last_sync_error = None;
    save_config(&root, &cfg)?;

    personal::append_trace_event(
        &root,
        "federation",
        "federation.sync_completed",
        &format!(
            "Synced with '{}' ({}) · pushed_accepted={}, pulled_applied={}, merged_facts={}",
            exchange_resp.responder.node_label,
            exchange_resp.responder.node_id,
            exchange_resp.accepted_messages,
            pulled_messages_applied,
            merged_remote_facts
        ),
        json!({
            "peer_node_id": exchange_resp.responder.node_id,
            "peer_node_label": exchange_resp.responder.node_label,
            "pushed_accepted": exchange_resp.accepted_messages,
            "pulled_applied": pulled_messages_applied,
            "merged_remote_facts": merged_remote_facts,
            "upstream_merged_facts": exchange_resp.merged_memory_facts,
        }),
    );

    Ok(json!({
        "ok": true,
        "peer": {
            "node_id": exchange_resp.responder.node_id,
            "node_label": exchange_resp.responder.node_label,
            "node_role": exchange_resp.responder.node_role,
        },
        "pushed_accepted": exchange_resp.accepted_messages,
        "pulled_applied": pulled_messages_applied,
        "merged_remote_facts": merged_remote_facts,
        "status": get_status_value(state, agent_id).await,
    }))
}

static LAST_AUTO_SYNC_MAP: OnceLock<std::sync::Mutex<HashMap<String, i64>>> = OnceLock::new();

pub async fn tick_auto_sync(state: &AppState, agent_id: &str) {
    let root = personal::workspace_root(state, agent_id);
    let cfg = load_or_init_config(&root);
    if !cfg.auto_sync_enabled
        || cfg
            .cloud_upstream_url
            .as_deref()
            .is_none_or(|u| u.trim().is_empty())
    {
        return;
    }
    let interval = cfg.auto_sync_interval_sec.clamp(15, 3600) as i64;
    let now_sec = Utc::now().timestamp();
    {
        let mtx = LAST_AUTO_SYNC_MAP.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let mut guard = mtx.lock().unwrap();
        if let Some(&last_sec) = guard.get(agent_id) {
            if now_sec - last_sec < interval {
                return;
            }
        }
        guard.insert(agent_id.to_string(), now_sec);
    }
    let _ = sync_with_upstream_now(state, agent_id).await;
}

// ============================================================================
// HTTP Routes (`/api/v1/personal/{id}/sync/...`)
// ============================================================================

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/personal/{id}/sync/status", get(get_sync_status))
        .route("/api/v1/personal/{id}/sync/config", put(put_sync_config))
        .route("/api/v1/personal/{id}/sync/now", post(post_sync_now))
        .route(
            "/api/v1/personal/{id}/sync/peer/{target_node}",
            post(post_sync_peer_over_relay),
        )
        .route(
            "/api/v1/personal/{id}/sync/replica/handshake",
            post(post_replica_handshake),
        )
        .route(
            "/api/v1/personal/{id}/sync/replica/exchange",
            post(post_replica_exchange),
        )
}

async fn get_sync_status(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(get_status_value(&state, &agent_id).await))
}

#[derive(Deserialize)]
struct PutSyncConfigRequest {
    node_label: Option<String>,
    node_role: Option<String>,
    cloud_upstream_url: Option<String>,
    auto_sync_enabled: Option<bool>,
    auto_sync_interval_sec: Option<u64>,
    join_pairing_token: Option<String>,
    #[serde(default)]
    rotate_secret: bool,
}

async fn put_sync_config(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<PutSyncConfigRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = personal::workspace_root(&state, &agent_id);
    personal::ensure_workspace_dirs(&root)?;
    let mut cfg = load_or_init_config(&root);

    if let Some(ref token) = req
        .join_pairing_token
        .as_ref()
        .filter(|s| !s.trim().is_empty())
    {
        let (joined_uid, joined_secret) = parse_pairing_token(token)?;
        cfg.agent_uid = joined_uid;
        cfg.shared_secret = joined_secret;
        cfg.last_pushed_seq = 0;
        cfg.last_pulled_seq = 0;
        cfg.last_sync_status = Some("paired".to_string());
    } else if req.rotate_secret {
        cfg.shared_secret = generate_secret_hex();
    }

    if let Some(label) = req.node_label.map(|s| s.trim().to_string()) {
        if !label.is_empty() {
            cfg.node_label = label;
        }
    }
    if let Some(role) = req.node_role.map(|s| s.trim().to_string()) {
        if matches!(
            role.as_str(),
            "local-primary" | "cloud-hub" | "peer-workstation"
        ) {
            cfg.node_role = role;
        }
    }
    if let Some(url) = req.cloud_upstream_url {
        let trimmed = url.trim().trim_end_matches('/').to_string();
        if trimmed.is_empty() {
            cfg.cloud_upstream_url = None;
            cfg.last_sync_status = Some("local_only".to_string());
        } else {
            if cfg.cloud_upstream_url.as_deref() != Some(trimmed.as_str()) {
                cfg.last_pushed_seq = 0;
                cfg.last_pulled_seq = 0;
            }
            cfg.cloud_upstream_url = Some(trimmed);
            if cfg.last_sync_status.as_deref() == Some("local_only") {
                cfg.last_sync_status = Some("configured".to_string());
            }
        }
    }
    if let Some(en) = req.auto_sync_enabled {
        cfg.auto_sync_enabled = en;
    }
    if let Some(sec) = req.auto_sync_interval_sec {
        cfg.auto_sync_interval_sec = sec.clamp(15, 3600);
    }

    save_config(&root, &cfg)?;
    personal::append_trace_event(
        &root,
        "federation",
        "federation.config_updated",
        &format!(
            "Updated federation config: agent_uid={}, node={}, upstream={:?}",
            cfg.agent_uid, cfg.node_label, cfg.cloud_upstream_url
        ),
        json!({
            "agent_uid": cfg.agent_uid,
            "node_id": cfg.node_id,
            "node_label": cfg.node_label,
            "node_role": cfg.node_role,
            "cloud_upstream_url": cfg.cloud_upstream_url,
        }),
    );

    Ok(Json(json!({
        "ok": true,
        "status": get_status_value(&state, &agent_id).await,
    })))
}

async fn post_sync_now(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let result = sync_with_upstream_now(&state, &agent_id).await?;
    Ok(Json(result))
}

/// Trigger watermark L2 Event Log + L0 CRDT sync with a connected mesh peer directly
/// over the Cloud Relay reverse WebSocket tunnel (no public federation port required).
async fn post_sync_peer_over_relay(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, target_node)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    let tenant_id = crate::relay::mesh::extract_tenant_id(&headers, &state)?;
    let root = personal::workspace_root(&state, &agent_id);
    personal::ensure_workspace_dirs(&root)?;
    let mut cfg = load_or_init_config(&root);
    let session = personal::ensure_personal_session(&state, &agent_id).await?;
    let all_messages = state.store.list_messages(&session.id).await?;
    let local_latest_seq = all_messages.last().map(|m| m.seq).unwrap_or(0);
    let sensor = personal::load_sensor_state(&root);

    let empty_skips = HashSet::new();
    let pushed_messages = select_delta_by_watermarks(
        all_messages,
        &cuemesh_core::mesh::EventLogWatermark::default(),
        cfg.last_pushed_seq,
        &cfg.node_id,
        &empty_skips,
    );

    let payload = ReplicaExchangePayload {
        sender: ReplicaNodeDescriptor {
            agent_uid: cfg.agent_uid.clone(),
            node_id: cfg.node_id.clone(),
            node_label: cfg.node_label.clone(),
            node_role: cfg.node_role.clone(),
            os: cfg.os.clone(),
            hostname: cfg.hostname.clone(),
            capabilities: local_capabilities(&cfg, sensor.live_dcc_count),
            latest_seq: local_latest_seq,
        },
        want_messages_after_seq: cfg.last_pulled_seq,
        sender_watermarks: cfg.watermarks.clone(),
        pushed_messages,
        workspace: read_workspace_snapshot(&root, &cfg),
    };

    let path = format!("/api/v1/personal/{agent_id}/sync/replica/exchange");
    let (status, body) = state
        .relay_hub
        .resolve_target(&tenant_id, &target_node)
        .await
        .ok_or_else(|| ServerError::InvalidRequest("select a unique connected replica".into()))?
        .invoke_json(
            crate::relay::types::RelayRequestKind::Proxy,
            "POST",
            &path,
            json!(payload),
        )
        .await
        .map_err(ServerError::InvalidRequest)?;

    if status >= 400 {
        return Err(ServerError::InvalidRequest(format!(
            "Peer '{target_node}' rejected relay sync (HTTP {status}): {body}"
        )));
    }

    let exchange_resp: ReplicaExchangeResponse = serde_json::from_value(body)
        .map_err(|e| ServerError::InvalidRequest(format!("invalid peer exchange response: {e}")))?;

    let (pulled_applied, merged_facts) = apply_incoming_exchange(
        &state,
        &agent_id,
        &root,
        &mut cfg,
        &exchange_resp.responder,
        &exchange_resp.delta_messages,
        &exchange_resp.workspace,
    )
    .await?;

    cfg.watermarks.merge(&exchange_resp.responder_watermarks);
    for msg in &exchange_resp.delta_messages {
        let (origin_node, origin_seq) =
            extract_message_origin_coord(msg, &exchange_resp.responder.node_id);
        cfg.watermarks.observe(&origin_node, origin_seq);
    }
    cfg.last_sync_at = Some(now());
    cfg.last_sync_status = Some("synced_via_relay".to_string());
    cfg.last_sync_error = None;
    save_config(&root, &cfg)?;

    Ok(Json(json!({
        "ok": true,
        "transport": "cloud_relay",
        "target_node": target_node,
        "pushed_accepted": exchange_resp.accepted_messages,
        "pulled_applied": pulled_applied,
        "merged_remote_facts": merged_facts,
        "watermarks": cfg.watermarks,
    })))
}

async fn post_replica_handshake(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ServerError> {
    let root = personal::workspace_root(&state, &agent_id);
    let mut cfg = load_or_init_config(&root);
    let _peer_id = verify_replica_headers(&cfg, &headers, &body)?;
    if let Ok(sender) = serde_json::from_slice::<ReplicaNodeDescriptor>(&body) {
        let peer_record = FederationPeerNode {
            node_id: sender.node_id.clone(),
            node_label: sender.node_label,
            node_role: sender.node_role,
            os: sender.os,
            hostname: sender.hostname,
            capabilities: sender.capabilities,
            last_seen_at: now(),
            last_seq: sender.latest_seq,
        };
        if let Some(existing) = cfg
            .known_peers
            .iter_mut()
            .find(|p| p.node_id == sender.node_id)
        {
            *existing = peer_record;
        } else {
            cfg.known_peers.push(peer_record);
        }
        let _ = save_config(&root, &cfg);
    }
    let sid = personal::personal_session_id(&agent_id);
    let latest_seq = state
        .store
        .list_messages(&sid)
        .await
        .ok()
        .and_then(|m| m.last().map(|last| last.seq))
        .unwrap_or(0);
    let sensor = personal::load_sensor_state(&root);
    Ok(Json(json!({
        "ok": true,
        "responder": ReplicaNodeDescriptor {
            agent_uid: cfg.agent_uid.clone(),
            node_id: cfg.node_id.clone(),
            node_label: cfg.node_label.clone(),
            node_role: cfg.node_role.clone(),
            os: cfg.os.clone(),
            hostname: cfg.hostname.clone(),
            capabilities: local_capabilities(&cfg, sensor.live_dcc_count),
            latest_seq,
        }
    })))
}

async fn post_replica_exchange(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ReplicaExchangeResponse>, ServerError> {
    let root = personal::workspace_root(&state, &agent_id);
    personal::ensure_workspace_dirs(&root)?;
    let mut cfg = load_or_init_config(&root);
    verify_replica_headers(&cfg, &headers, &body)?;

    let incoming: ReplicaExchangePayload = serde_json::from_slice(&body)
        .map_err(|e| ServerError::InvalidRequest(format!("invalid exchange payload: {e}")))?;

    // Compute delta messages present on THIS replica BEFORE appending incoming messages so we don't echo them right back
    let session = personal::ensure_personal_session(&state, &agent_id).await?;
    let pre_existing_messages = state.store.list_messages(&session.id).await?;
    let incoming_ids: HashSet<&str> = incoming
        .pushed_messages
        .iter()
        .map(|m| m.id.as_str())
        .collect();
    let delta_messages = select_delta_by_watermarks(
        pre_existing_messages,
        &incoming.sender_watermarks,
        incoming.want_messages_after_seq,
        &cfg.node_id,
        &incoming_ids,
    );

    let (accepted_messages, merged_memory_facts) = apply_incoming_exchange(
        &state,
        &agent_id,
        &root,
        &mut cfg,
        &incoming.sender,
        &incoming.pushed_messages,
        &incoming.workspace,
    )
    .await?;

    cfg.watermarks.merge(&incoming.sender_watermarks);
    for msg in &incoming.pushed_messages {
        let (origin_node, origin_seq) = extract_message_origin_coord(msg, &incoming.sender.node_id);
        cfg.watermarks.observe(&origin_node, origin_seq);
    }
    cfg.last_sync_at = Some(now());
    cfg.last_sync_status = Some("synced".to_string());
    cfg.last_sync_error = None;
    save_config(&root, &cfg)?;

    let post_messages = state.store.list_messages(&session.id).await?;
    let latest_seq = post_messages.last().map(|m| m.seq).unwrap_or(0);
    let sensor = personal::load_sensor_state(&root);

    personal::append_trace_event(
        &root,
        "federation",
        "federation.replica_exchange_served",
        &format!(
            "Served replica exchange from '{}' ({}) · accepted={}, returned_delta={}",
            incoming.sender.node_label,
            incoming.sender.node_id,
            accepted_messages,
            delta_messages.len()
        ),
        json!({
            "sender_node_id": incoming.sender.node_id,
            "accepted_messages": accepted_messages,
            "merged_memory_facts": merged_memory_facts,
            "returned_delta_messages": delta_messages.len(),
        }),
    );

    Ok(Json(ReplicaExchangeResponse {
        responder: ReplicaNodeDescriptor {
            agent_uid: cfg.agent_uid.clone(),
            node_id: cfg.node_id.clone(),
            node_label: cfg.node_label.clone(),
            node_role: cfg.node_role.clone(),
            os: cfg.os.clone(),
            hostname: cfg.hostname.clone(),
            capabilities: local_capabilities(&cfg, sensor.live_dcc_count),
            latest_seq,
        },
        accepted_messages,
        merged_memory_facts,
        responder_watermarks: cfg.watermarks.clone(),
        delta_messages,
        workspace: read_workspace_snapshot(&root, &cfg),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_first_discovery_keeps_one_node_and_pairing_identity() {
        let root = tempfile::tempdir().unwrap();
        let gate = std::sync::Barrier::new(12);
        let observations = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..12)
                .map(|_| {
                    scope.spawn(|| {
                        gate.wait();
                        load_or_init_config(root.path())
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect::<Vec<_>>()
        });
        let active = load_or_init_config(root.path());
        for seen in observations {
            assert_eq!(seen.node_id, active.node_id);
            assert_eq!(seen.agent_uid, active.agent_uid);
            assert!(seen.shared_secret == active.shared_secret);
        }
    }

    #[test]
    fn pairing_token_roundtrip_and_hmac_verification() {
        let dir = std::env::temp_dir().join(format!(
            "cuemesh_federation_test_{}",
            Uuid::new_v4().simple()
        ));
        let cfg = load_or_init_config(&dir);
        let token = format_pairing_token(&cfg);
        let (uid, secret) = parse_pairing_token(&token).unwrap();
        assert_eq!(uid, cfg.agent_uid);
        assert_eq!(secret, cfg.shared_secret);

        let body = b"{\"hello\":\"continuum\"}";
        let ts = Utc::now().timestamp();
        let sig = compute_hmac_signature(
            &cfg.shared_secret,
            &cfg.agent_uid,
            "node_cloud_01",
            ts,
            body,
        )
        .unwrap();

        let mut headers = HeaderMap::new();
        headers.insert("x-cuemesh-agent-uid", cfg.agent_uid.parse().unwrap());
        headers.insert("x-cuemesh-node-id", "node_cloud_01".parse().unwrap());
        headers.insert("x-cuemesh-timestamp", ts.to_string().parse().unwrap());
        headers.insert("x-cuemesh-signature", sig.parse().unwrap());

        let verified_peer = verify_replica_headers(&cfg, &headers, body).unwrap();
        assert_eq!(verified_peer, "node_cloud_01");

        // Tampered body MUST fail constant-time HMAC check
        assert!(verify_replica_headers(&cfg, &headers, b"{\"hello\":\"tampered\"}").is_err());

        // CRDT memory merge respects forget tombstones
        let added = merge_memory_md_crdt(
            &dir,
            "# MEMORY.md\n\n## Facts\n- 2026-12-07 · [desktop] Keep centimeters as default unit\n- 2026-12-07 · [desktop] Obsolete secret alpha\n",
            "# MEMORY.md\n\n## Facts\n- 2026-12-07 · [cloud] Cloud render bucket is s3://studio-cache\n- 2026-12-07 · [cloud] Obsolete secret alpha\n",
            &["obsolete secret alpha".to_string()],
        )
        .unwrap();
        assert_eq!(added, 1);
        let merged = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
        assert!(merged.contains("centimeters"));
        assert!(merged.contains("s3://studio-cache"));
        assert!(!merged.contains("Obsolete secret alpha"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn watermark_l2_event_log_sync_across_nodes_and_fts5_recall() {
        let store = Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();

        let dir_pc3 =
            std::env::temp_dir().join(format!("cuemesh_watermark_pc3_{}", Uuid::new_v4().simple()));
        let manifest_dir = dir_pc3.join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: studio }\nagents:\n  - id: default\n    type: generic\n    name: Voxy\n",
        )
        .unwrap();

        let state = AppState::new(
            cuemesh_core::Directory::new(
                cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap(),
            ),
            store.clone(),
            "local",
            "127.0.0.1:7474",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest_dir);

        let root = personal::workspace_root(&state, "default");
        personal::ensure_workspace_dirs(&root).unwrap();
        let mut cfg = load_or_init_config(&root);
        cfg.node_id = "node_pc3".to_string();
        save_config(&root, &cfg).unwrap();

        // Simulate PC8 pushing two L2 event log messages with origin coordinates.
        let pc8_sender = ReplicaNodeDescriptor {
            agent_uid: cfg.agent_uid.clone(),
            node_id: "node_pc8".to_string(),
            node_label: "PC8 Workstation".to_string(),
            node_role: "worker".to_string(),
            os: "windows".to_string(),
            hostname: "STUDIO-PC8".to_string(),
            capabilities: vec!["dcc:blender".to_string()],
            latest_seq: 2,
        };
        let pushed = vec![
            MessageRecord {
                id: "pc8_m1".to_string(),
                session_id: "personal_default".to_string(),
                role: "user".to_string(),
                content: "PC8 rendered dragon_shot_042 with Cycles OptiX in 14 seconds."
                    .to_string(),
                seq: 1,
                created_at: "2026-12-08T01:00:00Z".to_string(),
                context: Some(json!({
                    "attrs": { "origin_node_id": "node_pc8", "origin_seq": 1 }
                })),
            },
            MessageRecord {
                id: "pc8_m2".to_string(),
                session_id: "personal_default".to_string(),
                role: "assistant".to_string(),
                content: "Archived dragon_shot_042 EXR frames to D:/renders/042/.".to_string(),
                seq: 2,
                created_at: "2026-12-08T01:01:00Z".to_string(),
                context: Some(json!({
                    "attrs": { "origin_node_id": "node_pc8", "origin_seq": 2 }
                })),
            },
        ];

        let snapshot = read_workspace_snapshot(&root, &cfg);
        let (accepted, _) = apply_incoming_exchange(
            &state,
            "default",
            &root,
            &mut cfg,
            &pc8_sender,
            &pushed,
            &snapshot,
        )
        .await
        .unwrap();
        assert_eq!(accepted, 2);

        for msg in &pushed {
            let (orig, oseq) = extract_message_origin_coord(msg, "node_pc8");
            cfg.watermarks.observe(&orig, oseq);
        }
        assert_eq!(cfg.watermarks.seq_for("node_pc8"), 2);

        // Verify delta selection skips messages already covered by watermark!
        let all_msgs = store.list_messages("personal_default").await.unwrap();
        let empty = HashSet::new();
        let delta = select_delta_by_watermarks(all_msgs, &cfg.watermarks, 0, "node_pc3", &empty);
        assert_eq!(delta.len(), 0);

        // Verify replicated L2 messages were AUTOMATICALLY indexed into local SQLite FTS5 L1 index!
        let fts_hits = store
            .search_messages_fts(Some("personal_default"), "dragon_shot_042", 10)
            .await
            .unwrap();
        assert_eq!(fts_hits.len(), 2);
        assert_eq!(fts_hits[0].origin_node_id.as_deref(), Some("node_pc8"));

        let _ = fs::remove_dir_all(&dir_pc3);
    }
}
