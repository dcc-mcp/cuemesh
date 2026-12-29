//! Parse the entire batch before sending its first member. Each operation
//! uses the server's UUID, never the raw arguments or a gateway search hit.
use super::*;
use cuemesh_adapters::instance_reads;

const INSPECT: &str = "dcc_diagnostics__get_instance_info";

struct Read<'a> {
    action: &'a str,
    args: Value,
}

impl Target {
    fn read<'a>(&self, item: &'a Value) -> Result<Read<'a>, ServerError> {
        let fields = item.as_object().ok_or_else(invalid)?;
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "tool_slug" | "arguments" | "args" | "response_format"
            )
        }) || (fields.contains_key("arguments") && fields.contains_key("args"))
            || fields.get("response_format").is_some_and(|v| v != "json")
        {
            return Err(invalid());
        }
        let slug = item["tool_slug"].as_str().ok_or_else(invalid)?;
        let prefix = format!("{}.{}.", self.app, self.id);
        let action = slug.strip_prefix(&prefix).unwrap_or(slug);
        let args = fields
            .get("arguments")
            .or_else(|| fields.get("args"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !cuemesh_adapters::valid_instance_read(&self.app, action, &args) {
            return Err(invalid());
        }
        Ok(Read { action, args })
    }

    fn parse<'a>(&self, name: &str, args: &'a Value) -> Result<Vec<Read<'a>>, ServerError> {
        match name {
            "inspect_instance" if args.is_null() || args == &json!({}) => Ok(vec![Read {
                action: INSPECT,
                args: json!({}),
            }]),
            "list_scene_objects" if args.is_null() || args == &json!({}) => Ok(vec![Read {
                action: *instance_reads(&self.app).first().ok_or_else(invalid)?,
                args: studio::scene_arguments(&self.app),
            }]),
            "call" | "call_tools" if args.get("calls").is_some() => {
                let calls = args["calls"].as_array().ok_or_else(invalid)?;
                if !(1..=32).contains(&calls.len())
                    || args.as_object().ok_or_else(invalid)?.keys().any(|key| {
                        !matches!(key.as_str(), "calls" | "response_format" | "stop_on_error")
                    })
                    || args.get("response_format").is_some_and(|v| v != "json")
                    || args.get("stop_on_error").is_some_and(|v| v != true)
                {
                    return Err(invalid());
                }
                calls.iter().map(|item| self.read(item)).collect()
            }
            "call" | "call_tool" => Ok(vec![self.read(args)?]),
            _ => Err(invalid()),
        }
    }
}

impl Binding {
    pub(crate) async fn read(
        &self,
        state: &AppState,
        task: &TaskRecord,
        name: &str,
        args: &Value,
        active: impl Fn() -> bool,
    ) -> Result<Value, ServerError> {
        let Target { app, id, pid } = &self.target;
        if name == "list_skills" && (args.is_null() || args == &json!({})) {
            self.check_run(state, task).await?;
            self.verify(state).await?;
            if !active() {
                return Err(ServerError::Forbidden);
            }
            let skills = state
                .dcc_mcp_adapter
                .instance_skills(id)
                .await
                .map_err(|_| ServerError::DccTargetChanged)?;
            self.verify(state).await?;
            self.check_run(state, task).await?;
            return Ok(json!(skills));
        }
        let reads = self.target.parse(name, args)?;
        let mut results = Vec::with_capacity(reads.len());
        for read in reads {
            self.check_run(state, task).await?;
            let mut reply = state
                .dcc_mcp_adapter
                .read_bound_instance(app, id, *pid, read.action, &read.args, |identity| {
                    active() && digest(identity) == self.launch
                })
                .await
                .map_err(|err| match err {
                    AdapterError::TargetChanged(_) => ServerError::DccTargetChanged,
                    _ => ServerError::BadGateway("DCC-MCP could not confirm this read".into()),
                })?;
            self.check_run(state, task).await?;
            if name == "list_scene_objects" {
                let mut scene = studio::scene_view(app, reply.get("output").unwrap_or(&reply))?;
                if let Some(request_id) = reply.get("request_id") {
                    scene["request_id"] = request_id.clone();
                }
                return Ok(scene);
            }
            // Only report a tool after the original reply identified this host.
            if read.action != INSPECT {
                // Discard transport metadata and duplicate MCP text; retain
                // structured results and the gateway's actual correlation ID.
                if let Some(object) = reply.as_object_mut() {
                    object.retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "success"
                                | "request_id"
                                | "output"
                                | "context"
                                | "data"
                                | "structuredContent"
                                | "result"
                        )
                    });
                }
            }
            results.push(reply);
        }
        if args.get("calls").is_some() {
            Ok(json!({"results": results, "instance_id":id}))
        } else {
            results.pop().ok_or_else(invalid)
        }
    }
}
