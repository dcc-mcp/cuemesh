//! Core lists tools and installed skills separately. Only the latter reports load state.
use super::{live_instance_app, scoped_dcc_instance, AdapterError, DccMcpAdapter};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

const PAGE_SIZE: usize = 50;
const MAX_PAGES: usize = 32;
pub const MAX_DCC_SKILL_NAME_LEN: usize = 128;

fn invalid_catalog() -> AdapterError {
    AdapterError::Failed("Inconsistent skill catalog for the selected DCC instance".into())
}

fn changed_instance() -> AdapterError {
    AdapterError::TargetChanged("The selected DCC instance changed while reading skills".into())
}

struct Target<'a> {
    id: &'a str,
    app: &'a str,
    registration: &'a Value,
}

impl<'a> Target<'a> {
    fn resolve(instances: &'a [Value], id: &'a str) -> Result<Self, AdapterError> {
        if !Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id) {
            return Err(AdapterError::Unsupported(
                "Invalid DCC instance identifier".into(),
            ));
        }
        match instances
            .iter()
            .filter(|row| row["instance_id"] == id)
            .count()
        {
            0 => return Err(changed_instance()),
            1 => {}
            _ => {
                return Err(AdapterError::Failed(
                    "DCC-MCP instance ID is ambiguous".into(),
                ));
            }
        }
        let app = live_instance_app(instances, id)?;
        let (registration, _) = scoped_dcc_instance(instances, app, id)?;
        Ok(Self {
            id,
            app,
            registration,
        })
    }

    async fn verify(&self, adapter: &DccMcpAdapter) -> Result<(), AdapterError> {
        let live = adapter.live_instances().await?;
        let current = Target::resolve(&live, self.id)?;
        for field in [
            "dcc_type",
            "instance_short",
            "host",
            "pid",
            "host_pid",
            "launch_id",
            "started_at",
            "mcp_url",
        ] {
            if self.registration[field] != current.registration[field] {
                return Err(changed_instance());
            }
        }
        if self.registration["lifecycle"]["host_pid"]
            != current.registration["lifecycle"]["host_pid"]
        {
            return Err(changed_instance());
        }
        Ok(())
    }

    async fn catalog(
        &self,
        adapter: &DccMcpAdapter,
    ) -> Result<BTreeMap<String, Value>, AdapterError> {
        let mut result = BTreeMap::new();
        let mut total = None;
        for _ in 0..MAX_PAGES {
            let page = adapter
                .gateway_json(
                    &adapter.base_url,
                    reqwest::Method::POST,
                    "/v1/list_skills",
                    Some(json!({
                        "instance_id": self.id, "dcc_type": self.app, "status": "all",
                        "offset": result.len(), "limit": PAGE_SIZE, "response_format": "json"
                    })),
                )
                .await?;
            let [owner] = page["instances"]
                .as_array()
                .ok_or_else(invalid_catalog)?
                .as_slice()
            else {
                return Err(invalid_catalog());
            };
            let offset = result.len();
            let count = page["total"].as_u64().ok_or_else(invalid_catalog)?;
            let rows = page["skills"].as_array().ok_or_else(invalid_catalog)?;
            if owner["instance_id"] != self.id
                || owner["dcc_type"] != self.app
                || owner["total"] != count
                || total.is_some_and(|n| n != count)
                || page["offset"] != offset
                || rows.len() > PAGE_SIZE
                || count > (PAGE_SIZE * MAX_PAGES) as u64
                || (offset + rows.len()) as u64 > count
            {
                return Err(invalid_catalog());
            }
            total = Some(count);
            for row in rows {
                if ["instance_id", "_instance_id"]
                    .iter()
                    .any(|key| row.get(*key).is_some_and(|value| value != self.id))
                    || row.get("dcc_type").is_some_and(|value| value != self.app)
                {
                    return Err(invalid_catalog());
                }
                let name = row["name"].as_str().ok_or_else(invalid_catalog)?;
                if name.is_empty()
                    || name.len() > MAX_DCC_SKILL_NAME_LEN
                    || name.trim() != name
                    || name.chars().any(char::is_control)
                    || result.contains_key(name)
                {
                    return Err(invalid_catalog());
                }
                let state = match (row["status"].as_str(), row["loaded"].as_bool()) {
                    (Some("loaded"), Some(true)) => "loaded",
                    (Some("discovered"), Some(false)) => "discovered",
                    _ => "unavailable",
                };
                let dependencies_ok = row["missing_dependencies"].is_null()
                    || row["missing_dependencies"]
                        .as_array()
                        .is_some_and(Vec::is_empty);
                // Do not forward paths, dependency diagnostics or arbitrary gateway fields.
                result.insert(
                    name.to_owned(),
                    json!({
                        "name": name, "tool_count": row["tool_count"].as_u64().unwrap_or(0),
                        "loaded": state == "loaded", "status": state,
                        "available": state != "unavailable" && dependencies_ok
                    }),
                );
            }
            let more = (result.len() as u64) < count;
            if page["truncated"] != more
                || (more && (rows.is_empty() || page["next_offset"] != result.len()))
                || (!more && !page["next_offset"].is_null())
            {
                return Err(invalid_catalog());
            }
            if !more {
                self.verify(adapter).await?;
                return Ok(result);
            }
        }
        Err(invalid_catalog())
    }
}

impl DccMcpAdapter {
    /// Validate the named capability at turn admission without loading anything.
    pub async fn confirm_instance_skill(
        &self,
        app: &str,
        id: &str,
        pid: u32,
        name: &str,
    ) -> Result<(), AdapterError> {
        let live = self.live_instances().await?;
        let target = Target::resolve(&live, id)?;
        if target.app != app || super::local_host_pid(target.registration) != Some(pid.into()) {
            return Err(changed_instance());
        }
        let skills = target.catalog(self).await?;
        if !skills
            .get(name)
            .is_some_and(|row| row["available"] == true && row["loaded"] == true)
        {
            return Err(AdapterError::Unsupported(
                "The named DCC skill is not loaded on this host".into(),
            ));
        }
        Ok(())
    }

    /// List installed DCC skills without activating any skill or tool group.
    pub async fn instance_skills(&self, id: &str) -> Result<Vec<Value>, AdapterError> {
        let live = self.live_instances().await?;
        let target = Target::resolve(&live, id)?;
        Ok(target.catalog(self).await?.into_values().collect())
    }

    /// An explicit selection only activates that skill. Tool authorization is separate.
    pub async fn activate_instance_skill(&self, id: &str, name: &str) -> Result<(), AdapterError> {
        let live = self.live_instances().await?;
        let target = Target::resolve(&live, id)?;
        let skills = target.catalog(self).await?;
        let selected = skills
            .get(name)
            .filter(|row| row["available"] == true)
            .ok_or_else(|| {
                AdapterError::Unsupported(
                    "Skill is unavailable on the selected DCC instance".into(),
                )
            })?;
        if selected["loaded"] == true {
            return Ok(());
        }
        let receipt = self.gateway_json(
            &self.base_url, reqwest::Method::POST, "/v1/load_skill",
            Some(json!({
                "instance_id": id, "dcc_type": target.app, "skill_name": name, "response_format": "json"
            })),
        ).await?;
        if receipt["instance_id"] != id
            || receipt["dcc_type"] != target.app
            || receipt["skill_name"] != name
            || receipt["loaded"] != true
            || receipt["partial"] != false
        {
            return Err(invalid_catalog());
        }
        let after = target.catalog(self).await?;
        if !after
            .get(name)
            .is_some_and(|row| row["loaded"] == true && row["available"] == true)
        {
            return Err(AdapterError::Failed(
                "The selected DCC skill was not confirmed after loading".into(),
            ));
        }
        Ok(())
    }
}
