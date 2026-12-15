//! CodeBuddy's advertised default-effort toggle can resolve to a concrete level.
//! Keep this dialect out of the shared HTTP and stdio confirmation contracts.
use super::*;
use session_runtime::{ExactConfirmation, OptionConfirmation, SetAcpOption};

pub(super) struct CodeBuddy;

impl runtime_options::Adapter for CodeBuddy {
    fn matches(
        &self,
        agent: &cuemesh_manifest::AgentManifest,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> bool {
        let command = entry
            .command
            .as_ref()
            .and_then(|command| command.first())
            .and_then(|program| std::path::Path::new(program).file_stem())
            .and_then(|stem| stem.to_str());
        session_runtime::managed_stdio(entry)
            && (agent.agent_type == AgentType::WorkBuddy
                || command.is_some_and(|name| {
                    ["codebuddy", "codebuddy-code", "workbuddy-code"]
                        .iter()
                        .any(|alias| name.eq_ignore_ascii_case(alias))
                }))
    }

    fn options<'a>(
        &'a self,
        context: runtime_options::Context<'a>,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, ServerError>> {
        Box::pin(session_runtime::stdio_options(context))
    }

    fn confirmation(&self) -> Arc<dyn OptionConfirmation> {
        Arc::new(Self)
    }
}

fn effective_default<'a>(options: &'a [Value], selection: &SetAcpOption) -> Option<&'a str> {
    if selection.value != "enabled" {
        return None;
    }
    options.iter().find(|option| {
        option["id"] == selection.config_id
            && option["type"] == "select"
            && option["category"] == "thought_level"
    })?["currentValue"]
        .as_str()
        .filter(|value| {
            matches!(
                *value,
                "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
            )
        })
}

impl OptionConfirmation for CodeBuddy {
    fn selected(&self, options: &[Value], selection: &SetAcpOption) -> bool {
        ExactConfirmation.selected(options, selection)
            || effective_default(options, selection).is_some()
    }

    fn confirmed(
        &self,
        options: &[Value],
        selection: &SetAcpOption,
        reply: &Value,
        notification: Option<&[Value]>,
    ) -> bool {
        if ExactConfirmation.confirmed(options, selection, reply, notification) {
            return true;
        }
        if reply.get("error").is_some() {
            return false;
        }
        let Some(effective) = effective_default(options, selection) else {
            return false;
        };
        // Both observations must belong to this receive window. A cached prior
        // notification, a foreign session or a response alone is insufficient.
        reply["result"]["configOptions"]
            .as_array()
            .and_then(|options| effective_default(options, selection))
            == Some(effective)
            && notification.and_then(|options| effective_default(options, selection))
                == Some(effective)
    }
}
