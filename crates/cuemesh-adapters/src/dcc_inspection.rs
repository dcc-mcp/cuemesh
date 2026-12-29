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

enum Route<'a> {
    Legacy(&'a str),
    Full,
}

pub(super) struct Inspection<'a> {
    pub(super) registration: &'a Value,
    app: &'a str,
    id: &'a str,
    route: Route<'a>,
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

/// Core may wrap a sidecar result in an MCP CallToolResult. Preserve the
/// transport identity and the adapter's correlation ID. Never parse the free
/// text parts as evidence or turn a policy rejection into a fallback.
fn normalize_sidecar(mut reply: Value, app: &str, action: &str) -> Result<Value, AdapterError> {
    let Some(inner) = reply
        .get("structuredContent")
        .filter(|inner| inner.is_object())
    else {
        return Ok(reply);
    };
    let request = inner.get("request_id").and_then(Value::as_str);
    if request.is_some_and(|id| {
        id.trim().is_empty() || id.len() > 256 || reply.get("request_id").is_some_and(|v| v != id)
    }) {
        return Err(changed());
    }
    let absent = action == "dcc_diagnostics__get_instance_info"
        && reply["isError"] == true
        && inner["success"] == false
        && matches!(
            inner["error"].as_str(),
            Some("no-source-file" | "unknown-action")
        )
        && inner["context"]["action"] == action
        && inner["context"]["dcc_name"] == app
        && request.is_some_and(|id| inner["context"]["request_id"] == id)
        && ["output", "result", "code", "error", "success"]
            .iter()
            .all(|k| reply[*k].is_null())
        && ["output", "result", "code", "isError"]
            .iter()
            .all(|k| inner[*k].is_null());
    if absent {
        // Keep a negative receipt. inspect_resolved alone can choose the
        // predefined, read-only alternative after the live registration check.
        return Ok(json!({"_meta":reply["_meta"], "success":false,
                         "request_id":request, "error":inner["error"]}));
    }
    if inner["isError"] == true
        || inner["success"] == false
        || !inner["error"].is_null()
        || inner["code"] == "policy-denied"
        || inner["status"] == "error"
    {
        return Err(AdapterError::Failed("DCC-MCP inspection failed".into()));
    }
    if reply["isError"] == false && reply.get("output").is_none() {
        let id = request.map(str::to_owned);
        let output = reply["structuredContent"].take();
        let object = reply.as_object_mut().ok_or_else(changed)?;
        object.remove("structuredContent");
        object.insert("output".into(), output);
        if let Some(id) = id {
            object.insert("request_id".into(), Value::String(id));
        }
    }
    Ok(reply)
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
            route: Route::Legacy(short),
            pid,
        })
    }

    /// A direct workbench run talks to Core. The embedded legacy broker
    /// instead accepts a checked short slug and expands it on its own.
    pub(super) fn exact(mut self) -> Result<Self, AdapterError> {
        let row = self.registration;
        let lifecycle = &row["lifecycle"];
        let sidecar = lifecycle["role"] == "per-dcc-sidecar"
            || row["metadata"]["dcc_mcp_role"] == "per-dcc-sidecar"
            || lifecycle["host_bound"] == true
            || (!row["pid"].is_null() && lifecycle["sidecar_pid"] == row["pid"]);
        if self.pid.is_none()
            || !Uuid::parse_str(self.id).is_ok_and(|u| !u.is_nil() && u.to_string() == self.id)
            || (sidecar && row["host_pid"].is_null() && lifecycle["host_pid"].is_null())
            || ["mcp_url", "discovery_mcp_url"].iter().any(|field| {
                let value = &row[*field];
                !value.is_null() && value != "" && !value.as_str().is_some_and(local_route)
            })
        {
            return Err(changed());
        }
        self.route = Route::Full;
        Ok(self)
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
        let current =
            Inspection::resolve(&rows, self.app, self.id, self.pid).map_err(|err| match err {
                AdapterError::TargetChanged(_) => err,
                _ => changed(),
            })?;
        let current = if matches!(self.route, Route::Full) {
            current.exact()?
        } else {
            current
        };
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
            &reply["structuredContent"],
            &reply["structuredContent"]["_meta"]["dcc"],
            &reply["structuredContent"]["context"],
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
        self.read_with(adapter, action, &json!({})).await
    }

    async fn read_with(
        &self,
        adapter: &DccMcpAdapter,
        action: &str,
        arguments: &Value,
    ) -> Result<(String, Value), AdapterError> {
        let selector = match self.route {
            Route::Legacy(short) => short,
            Route::Full => self.id,
        };
        let tool = format!("{}.{selector}.{action}", self.app);
        let reply = adapter
            .call_gateway_tool(&adapter.base_url, &tool, arguments)
            .await?;
        self.confirm(&reply)?;
        let reply = normalize_sidecar(reply, self.app, action)?;
        if matches!(self.route, Route::Full) {
            // A successful HTTP response can still wrap a backend rejection.
            for part in [
                &reply["result"],
                &reply["output"]["result"],
                &reply["structuredContent"],
            ] {
                if part["isError"] == true
                    || part["success"] == false
                    || !part["error"].is_null()
                    || part
                        .pointer("/_meta/dcc/instance_id")
                        .is_some_and(|v| v != self.id)
                {
                    return Err(changed());
                }
            }
        }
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

fn local_route(raw: &str) -> bool {
    reqwest::Url::parse(raw).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some_and(|host| {
                host == "localhost"
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            })
            && url.port() != Some(0)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

/// The broker selects tools. A search result, label or model-supplied slug
/// never expands the set of actions that can be executed on a bound turn.
/// The first action is the implementation of the generic scene inventory.
pub fn instance_reads(app: &str) -> &'static [&'static str] {
    match app {
        "maya" => &["maya_scene__list_objects", "maya_scene__get_session_info"],
        "blender" => &[
            "blender_scene__list_objects",
            "blender_scene__get_session_info",
            "blender_camera__list_cameras",
            "blender_materials__list_materials",
        ],
        "houdini" => &[
            "houdini_scene__list_obj_nodes",
            "houdini_scene__get_scene_info",
        ],
        "3dsmax" => &[
            "3dsmax_scene__list_scene_nodes",
            "3dsmax_scene__get_scene_info",
        ],
        "unreal" => &["unreal_actors__list_actors", "unreal_level__get_level_info"],
        _ => &[],
    }
}

/// Both the batch parser and the final dispatch check this closed argument
/// schema. Nested selectors or script fields are never forwarded.
pub fn valid_instance_read(app: &str, action: &str, arguments: &Value) -> bool {
    let Some(args) = arguments.as_object() else {
        return false;
    };
    if action == "dcc_diagnostics__get_instance_info" {
        return args.is_empty();
    }
    if !instance_reads(app).contains(&action) {
        return false;
    }
    args.is_empty()
        || (action == "maya_scene__list_objects"
            && args.iter().all(|(key, value)| match key.as_str() {
                "object_type" => value.as_str().is_some_and(|kind| {
                    (1..=64).contains(&kind.len())
                        && kind.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                }),
                "dag" => value.is_boolean(),
                _ => false,
            }))
}

impl DccMcpAdapter {
    /// Resolve and verify the same registration used to construct the actual
    /// full-UUID request. No global search, activation, retry or focus fallback.
    pub async fn read_bound_instance(
        &self,
        app: &str,
        id: &str,
        pid: u32,
        action: &str,
        arguments: &Value,
        check: impl FnOnce(&Value) -> bool,
    ) -> Result<Value, AdapterError> {
        if !valid_instance_read(app, action, arguments) || !local_route(self.base_url()) {
            return Err(changed());
        }
        let rows = self.live_instances().await?;
        let target = Inspection::resolve(&rows, app, id, Some(pid))
            .map_err(|err| match err {
                AdapterError::TargetChanged(_) => err,
                _ => changed(),
            })?
            .exact()?;
        target.check_binding(self, check)?;
        if action == "dcc_diagnostics__get_instance_info" {
            return self.inspect_resolved(target, app, id).await;
        }
        let (_, reply) = target.read_with(self, action, arguments).await?;
        super::verify_dcc_receipt(&reply, id)?;
        if !reply["error"].is_null() {
            return Err(AdapterError::Failed("DCC-MCP read failed".into()));
        }
        Ok(reply)
    }
}
