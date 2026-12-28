//! Validate the live registration and the original gateway reply before
//! projecting diagnostics into agent-visible context.
use super::{
    dcc_receipt_matches, scoped_dcc_instance, verify_host_pid, AdapterError, DccMcpAdapter,
};
use serde_json::{json, Value};
use uuid::Uuid;

const REGISTRATION_FIELDS: [&str; 10] = [
    "/instance_short",
    "/host",
    "/port",
    "/pid",
    "/host_pid",
    "/lifecycle/host_pid",
    "/launch_id",
    "/started_at",
    "/mcp_url",
    "/discovery_mcp_url",
];

pub(super) struct Inspection<'a> {
    pub(super) registration: &'a Value,
    app: &'a str,
    id: &'a str,
    short: &'a str,
    pid: Option<u32>,
}

fn changed() -> AdapterError {
    AdapterError::TargetChanged(
        "DCC-MCP could not confirm the selected host. Refresh the DCC selection.".into(),
    )
}

fn revoked(value: &Value) -> bool {
    value["stale"] == true
        || value["revoked"] == true
        || matches!(value["status"].as_str(), Some("stale" | "revoked"))
}

fn route_component(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

impl<'a> Inspection<'a> {
    pub(super) fn resolve(
        rows: &'a [Value],
        app: &'a str,
        id: &'a str,
        pid: Option<u32>,
    ) -> Result<Self, AdapterError> {
        let (registration, short) = scoped_dcc_instance(rows, app, id)?;
        verify_host_pid(registration, pid)?;
        if let Some(pid) = pid {
            // Opaque legacy IDs have a gateway-issued prefix. Core UUIDs
            // use their first eight hex digits.
            let lifecycle = &registration["lifecycle"];
            if !route_component(app)
                || !route_component(short)
                || Uuid::parse_str(id)
                    .is_ok_and(|uuid| uuid.is_nil() || short != &uuid.simple().to_string()[..8])
                || rows.iter().filter(|row| row["instance_id"] == id).count() != 1
                || (!lifecycle["dcc_pid"].is_null() && lifecycle["dcc_pid"] != pid)
                || revoked(registration)
                || revoked(lifecycle)
                || revoked(&registration["instance_status"])
            {
                return Err(changed());
            }
        }
        Ok(Self {
            registration,
            app,
            id,
            short,
            pid,
        })
    }

    pub(super) fn check_binding(
        &self,
        adapter: &DccMcpAdapter,
        check: impl FnOnce(&Value) -> bool,
    ) -> Result<(), AdapterError> {
        let fields = REGISTRATION_FIELDS.map(|path| self.registration.pointer(path));
        let identity = json!([adapter.base_url(), self.app, self.id, self.pid, fields]);
        if !check(&identity) {
            return Err(changed());
        }
        Ok(())
    }

    async fn recheck(&self, adapter: &DccMcpAdapter) -> Result<(), AdapterError> {
        if self.pid.is_none() {
            return Ok(());
        }
        let rows = adapter.live_instances().await?;
        let current = Inspection::resolve(&rows, self.app, self.id, self.pid)?;
        for path in REGISTRATION_FIELDS {
            if self.registration.pointer(path) != current.registration.pointer(path) {
                return Err(changed());
            }
        }
        Ok(())
    }

    fn confirm(&self, reply: &Value) -> Result<(), AdapterError> {
        if !dcc_receipt_matches(reply, self.id) {
            return Err(changed());
        }
        let Some(pid) = self.pid else { return Ok(()) };
        // Core attributes calls via _meta.dcc. Hosts can also report their
        // identity directly or inside output. adapter_pid is a separate process.
        for value in [
            reply,
            &reply["_meta"]["dcc"],
            &reply["output"],
            &reply["output"]["_meta"]["dcc"],
        ] {
            let conflict = [
                "dcc_type",
                "instance_id",
                "instance_short",
                "launch_id",
                "started_at",
            ]
            .into_iter()
            .any(|field| {
                !self.registration[field].is_null()
                    && value
                        .get(field)
                        .is_some_and(|v| v != &self.registration[field])
            });
            if conflict
                || revoked(value)
                || value.get("host_pid").is_some_and(|v| v != pid)
                || (!value["dcc_name"].is_null() && value["dcc_name"] != self.app)
                || (!value["instance_uuid"].is_null() && value["instance_uuid"] != self.id)
                || (!value["dcc_pid"].is_null() && value["dcc_pid"] != pid)
            {
                return Err(changed());
            }
        }
        Ok(())
    }

    pub(super) async fn read(
        &self,
        adapter: &DccMcpAdapter,
        action: &str,
    ) -> Result<(String, Value), AdapterError> {
        let tool = format!("{}.{}.{action}", self.app, self.short);
        let reply = adapter
            .call_gateway_tool(&adapter.base_url, &tool, &json!({}))
            .await?;
        self.confirm(&reply)?;
        // A sidecar may return success=false for an unknown action. A
        // separate denial or a failed wrapped result must never trigger a read.
        let output = &reply["output"];
        if [&reply, output]
            .into_iter()
            .any(|part| part["isError"] == true || part["code"] == "policy-denied")
            || output["success"] == false
            || !output["error"].is_null()
            || (!reply["error"].is_null()
                && !reply["code"].is_null()
                && reply["code"] != reply["error"])
        {
            return Err(AdapterError::Failed("DCC-MCP inspection failed".into()));
        }
        self.recheck(adapter).await?;
        Ok((tool, reply))
    }
}
