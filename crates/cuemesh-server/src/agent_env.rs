//! The environment that CueMesh passes to agent and runtime processes.
//!
//! Agents inherit the service environment so that their own credentials and
//! tooling keep working. CueMesh withholds its own credentials, so a tool call
//! that prints the environment cannot expose them, and its lifecycle bindings,
//! so a nested CueMesh does not claim this service's owner or supervisor.

use tokio::process::Command;

const SERVICE_VARIABLES: [&str; 10] = [
    "CUEMESH_TOKEN",
    "CUEMESH_DATABASE_URL",
    "CUEMESH_OWNER_PID",
    "CUEMESH_SUPERVISOR_PID",
    "CUEMESH_FEISHU_APP_SECRET",
    "CUEMESH_FEISHU_ENCRYPT_KEY",
    "CUEMESH_FEISHU_VERIFICATION_TOKEN",
    "CUEMESH_WECOM_SECRET",
    "CUEMESH_MONICA_TOKEN",
    "DCC_MCP_DESKTOP_CUEMESH_TOKEN",
];

const SERVICE_PREFIXES: [&str; 1] = ["CUEMESH_WEBHOOK_"];

fn withheld(name: &str) -> bool {
    let name = name.to_ascii_uppercase();
    SERVICE_VARIABLES.contains(&name.as_str())
        || SERVICE_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub(crate) fn withhold_service_environment(command: &mut Command) {
    for name in SERVICE_VARIABLES {
        command.env_remove(name);
    }
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(withheld) {
            command.env_remove(name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::withheld;

    #[test]
    fn service_credentials_and_bindings_are_withheld() {
        for name in [
            "CUEMESH_TOKEN",
            "cuemesh_database_url",
            "CUEMESH_OWNER_PID",
            "CUEMESH_WEBHOOK_GITHUB",
            "DCC_MCP_DESKTOP_CUEMESH_TOKEN",
        ] {
            assert!(withheld(name), "{name}");
        }
    }

    #[test]
    fn agent_configuration_is_passed_through() {
        for name in [
            "CUEMESH_WORKSPACE",
            "CUEMESH_HOME",
            "CUEMESH_DCC_MCP_URL",
            "PROVIDER_API_KEY",
            "PATH",
            "MY_PLUGIN_TOKEN",
        ] {
            assert!(!withheld(name), "{name}");
        }
    }
}
