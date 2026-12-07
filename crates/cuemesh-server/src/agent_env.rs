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

/// Ensure official installed `dccmcp` CLI directories (such as `%LOCALAPPDATA%\dcc-mcp\bin`
/// and `~/.local/bin`) are present on the spawned agent's `PATH`.
pub(crate) fn augment_dccmcp_path(command: &mut Command) {
    let mut extra_dirs: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
        let dir1 = std::path::PathBuf::from(&local_app)
            .join("dcc-mcp")
            .join("bin");
        if dir1.is_dir() {
            extra_dirs.push(dir1);
        }
        let dir2 = std::path::PathBuf::from(&local_app).join("dcc-mcp Desktop");
        if dir2.is_dir() {
            extra_dirs.push(dir2);
        }
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        let local_bin = std::path::PathBuf::from(home).join(".local").join("bin");
        if local_bin.is_dir() {
            extra_dirs.push(local_bin);
        }
    }
    if extra_dirs.is_empty() {
        return;
    }
    let current = std::env::var_os("PATH").unwrap_or_default();
    let mut paths: Vec<std::path::PathBuf> = std::env::split_paths(&current).collect();
    let mut changed = false;
    for dir in extra_dirs {
        if !paths.iter().any(|p| p == &dir) {
            paths.insert(0, dir);
            changed = true;
        }
    }
    if changed {
        if let Ok(joined) = std::env::join_paths(paths) {
            command.env("PATH", joined);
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
