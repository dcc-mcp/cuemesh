//! Read only the local account's explicit permission defaults. A preference
//! never proves authorization and cannot be used as a native readback.
use super::{NormalizedPolicy, PolicyProvider};
use crate::AppState;
use cuemesh_core::platform::{AuthMethod, Principal};
use cuemesh_manifest::AgentManifest;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, io::Read, path::PathBuf};

const LIMIT: u64 = 1024 * 1024;

#[derive(Debug, Serialize, PartialEq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum Preference {
    Unset,
    Configured { values: NormalizedPolicy },
    Unsupported,
    Unavailable,
}

#[derive(Default, Deserialize)]
struct CodexPermissions {
    sandbox_mode: Option<String>,
    approval_policy: Option<String>,
    default_permissions: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
struct Codex {
    #[serde(flatten)]
    defaults: CodexPermissions,
    profile: Option<String>,
    #[serde(default)]
    profiles: HashMap<String, CodexPermissions>,
}

#[derive(Deserialize)]
struct Claude {
    permissions: Option<ClaudePermissions>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClaudePermissions {
    default_mode: Option<String>,
    disable_bypass_permissions_mode: Option<String>,
}

fn codex(raw: &str) -> Preference {
    let Ok(mut config) = toml::from_str::<Codex>(raw) else {
        return Preference::Unavailable;
    };
    let mut prefs = config.defaults;
    if let Some(profile) = config.profile {
        let Some(selected) = config.profiles.remove(&profile) else {
            return Preference::Unsupported;
        };
        prefs.sandbox_mode = selected.sandbox_mode.or(prefs.sandbox_mode);
        prefs.approval_policy = selected.approval_policy.or(prefs.approval_policy);
        prefs.default_permissions = selected.default_permissions.or(prefs.default_permissions);
    }
    if prefs.default_permissions.is_some() {
        return Preference::Unsupported;
    }
    if prefs.sandbox_mode.is_none() && prefs.approval_policy.is_none() {
        return Preference::Unset;
    }
    let sandbox = prefs
        .sandbox_mode
        .as_deref()
        .unwrap_or(super::CODEX_DEFAULT_SANDBOX);
    // A standalone unrestricted sandbox is a request for local review.
    // Never infer that the operator also configured approval_policy = never.
    if sandbox == "danger-full-access" && prefs.approval_policy.is_none() {
        return Preference::Configured {
            values: NormalizedPolicy {
                sandbox: Some(sandbox.to_owned()),
                ..Default::default()
            },
        };
    }
    let approval = prefs
        .approval_policy
        .as_deref()
        .unwrap_or(super::CODEX_DEFAULT_APPROVAL_POLICY);
    if !matches!(
        (sandbox, approval),
        (
            "read-only" | "workspace-write",
            "untrusted" | "on-failure" | "on-request" | "never"
        ) | ("danger-full-access", "never")
    ) {
        return Preference::Unsupported;
    }
    Preference::Configured {
        values: NormalizedPolicy {
            sandbox: Some(sandbox.to_owned()),
            approval_policy: Some(approval.to_owned()),
            ..Default::default()
        },
    }
}

fn claude(raw: &str) -> Preference {
    cli_permissions(raw, PolicyProvider::ClaudeCli)
}

fn workbuddy(raw: &str) -> Preference {
    cli_permissions(raw, PolicyProvider::WorkbuddyCode)
}

fn cli_permissions(raw: &str, provider: PolicyProvider) -> Preference {
    let Ok(config) = serde_json::from_str::<Claude>(raw) else {
        return Preference::Unavailable;
    };
    let Some(prefs) = config.permissions else {
        return Preference::Unset;
    };
    let Some(mode) = prefs.default_mode else {
        return Preference::Unset;
    };
    let supported = if provider == PolicyProvider::WorkbuddyCode {
        super::acp::WORKBUDDY
    } else {
        super::CLAUDE_PERMISSION_MODES
    };
    if !supported.contains(&mode.as_str())
        || (matches!(mode.as_str(), "bypassPermissions" | "fullAccess")
            && prefs.disable_bypass_permissions_mode.as_deref() == Some("disable"))
    {
        return Preference::Unsupported;
    }
    Preference::Configured {
        values: NormalizedPolicy {
            permission_mode: Some(mode),
            ..Default::default()
        },
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Antigravity {
    agent_mode: Option<String>,
    tool_permission: Option<String>,
}

fn antigravity(raw: &str) -> Preference {
    let Ok(prefs) = serde_json::from_str::<Antigravity>(raw) else {
        return Preference::Unavailable;
    };
    let mode = match (
        prefs.agent_mode.as_deref(),
        prefs.tool_permission.as_deref(),
    ) {
        (None, None) => return Preference::Unset,
        (_, Some("always-proceed" | "always")) => return Preference::Unsupported,
        (Some("plan"), _) => "plan",
        (Some("auto"), _) => "auto",
        (Some("accept-edits"), _) => "accept-edits",
        (None | Some("" | "default"), None | Some("request-review" | "proceed-in-sandbox")) => {
            "default"
        }
        _ => return Preference::Unsupported,
    };
    Preference::Configured {
        values: NormalizedPolicy {
            permission_mode: Some(mode.to_owned()),
            ..Default::default()
        },
    }
}

fn read(provider: PolicyProvider, directory: Option<PathBuf>) -> Preference {
    let Some(dir) = directory.filter(|path| path.is_absolute()) else {
        return Preference::Unavailable;
    };
    let (name, parse): (&str, fn(&str) -> Preference) = match provider {
        PolicyProvider::CodexAppServer => ("config.toml", codex),
        PolicyProvider::ClaudeCli => ("settings.json", claude),
        PolicyProvider::AntigravityAcp => ("settings.json", antigravity),
        PolicyProvider::WorkbuddyCode => ("settings.json", workbuddy),
        _ => return Preference::Unsupported,
    };
    let file = dir.join(name);
    match file.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Preference::Unset,
        Ok(meta) if meta.is_file() && meta.len() <= LIMIT => {}
        _ => return Preference::Unavailable,
    }
    let mut raw = String::new();
    match std::fs::File::open(file).and_then(|file| file.take(LIMIT + 1).read_to_string(&mut raw)) {
        Ok(size) if size as u64 <= LIMIT => parse(raw.trim_start_matches('\u{feff}')),
        _ => Preference::Unavailable,
    }
}

fn overrides_home(env: &serde_json::Value, variable: &str) -> bool {
    env.as_object().is_none_or(|entries| {
        entries.keys().any(|name| {
            let key = name.trim();
            key.eq_ignore_ascii_case(variable)
                || key.eq_ignore_ascii_case("HOME")
                || key.eq_ignore_ascii_case("USERPROFILE")
        })
    })
}

pub(super) async fn inspect(
    state: &AppState,
    principal: &Principal,
    agent: &AgentManifest,
    provider: PolicyProvider,
) -> Option<Preference> {
    let mut owner = Principal::local_owner();
    if principal.auth_method == AuthMethod::StaticToken {
        owner.auth_method = AuthMethod::StaticToken;
    }
    if principal != &owner || !super::local_policy_environment(state) {
        return None;
    }
    let (variable, subdir) = match provider {
        PolicyProvider::CodexAppServer => ("CODEX_HOME", ".codex"),
        PolicyProvider::ClaudeCli => ("CLAUDE_CONFIG_DIR", ".claude"),
        PolicyProvider::AntigravityAcp => ("GEMINI_CLI_HOME", ".gemini/antigravity-cli"),
        PolicyProvider::WorkbuddyCode => ("CODEBUDDY_CONFIG_DIR", ".codebuddy"),
        _ => return None,
    };
    let entry = agent.entrypoints.get("acp")?;
    if entry.endpoint.is_some() || entry.command.as_ref().is_none_or(|cmd| cmd.is_empty()) {
        return None;
    }
    // Never read a path supplied by a manifest or replace explicit entrypoint restrictions.
    if ["sandbox", "approval_policy", "permission_mode"]
        .iter()
        .any(|key| entry.extra.contains_key(*key))
        || entry
            .extra
            .get("env")
            .is_some_and(|env| overrides_home(env, variable))
        || entry.command.as_ref().is_some_and(|args| {
            args.iter().any(|arg| {
                matches!(
                    arg.split('=').next(),
                    Some(
                        "--gemini-dir"
                            | "--gemini_dir"
                            | "--app-data-dir"
                            | "--app_data_dir"
                            | "--cli_dir_name"
                            | "--settings"
                            | "--setting-sources"
                            | "--dangerously-skip-permissions"
                            | "--profile"
                            | "-p"
                    )
                )
            })
        })
    {
        return Some(Preference::Unsupported);
    }
    let directory = std::env::var_os(variable)
        .map(|raw| {
            if provider == PolicyProvider::AntigravityAcp {
                PathBuf::from(raw).join(subdir)
            } else {
                PathBuf::from(raw)
            }
        })
        .or_else(|| std::env::home_dir().map(|home| home.join(subdir)));
    Some(
        tokio::task::spawn_blocking(move || read(provider, directory))
            .await
            .unwrap_or(Preference::Unavailable),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_cannot_redirect_the_native_permission_source() {
        for variable in [
            "CODEX_HOME",
            "CLAUDE_CONFIG_DIR",
            "CODEBUDDY_CONFIG_DIR",
            "GEMINI_CLI_HOME",
        ] {
            for key in [
                format!(" {variable} "),
                variable.to_lowercase(),
                " HOME ".to_owned(),
                "UserProfile".to_owned(),
            ] {
                assert!(overrides_home(
                    &serde_json::json!({(key):"untrusted"}),
                    variable
                ));
            }
            assert!(!overrides_home(&serde_json::json!({"LANG":"en"}), variable));
            assert!(overrides_home(&serde_json::json!([]), variable));
        }
    }

    #[test]
    fn native_acp_preferences_do_not_cross_provider_dialects() {
        assert_eq!(antigravity("{}"), Preference::Unset);
        assert_eq!(workbuddy("{}"), Preference::Unset);
        assert_eq!(
            antigravity(r#"{"agentMode":"acceptEdits"}"#),
            Preference::Unsupported
        );
        assert_eq!(
            workbuddy(r#"{"permissions":{"defaultMode":"accept-edits"}}"#),
            Preference::Unsupported
        );
        for mode in ["default", "plan", "accept-edits", "auto"] {
            let raw = serde_json::json!({"agentMode":mode,"ignored":"unused"});
            let pref = serde_json::to_value(antigravity(&raw.to_string())).unwrap();
            assert_eq!(pref["values"], serde_json::json!({"permission_mode":mode}));
        }
        for mode in super::super::acp::WORKBUDDY {
            let raw = serde_json::json!({"permissions":{"defaultMode":mode}});
            let pref = serde_json::to_value(workbuddy(&raw.to_string())).unwrap();
            assert_eq!(pref["values"], serde_json::json!({"permission_mode":mode}));
        }
    }

    #[test]
    fn projects_only_explicit_permissions_and_keeps_profile_precedence() {
        assert_eq!(codex("model = 'sample'"), Preference::Unset);
        assert_eq!(codex("profile='missing'"), Preference::Unsupported);
        assert_eq!(
            codex("approval_policy = 'unsupported'"),
            Preference::Unsupported
        );
        assert_eq!(
            codex("default_permissions = 'custom'"),
            Preference::Unsupported
        );
        assert_eq!(codex("invalid TOML"), Preference::Unavailable);
        for approval in super::super::CODEX_APPROVAL_POLICIES {
            for sandbox in super::super::SCOPED_NON_INTERACTIVE_SANDBOXES {
                let prefs = codex(&format!(
                    "sandbox_mode='{sandbox}'\napproval_policy='{approval}'"
                ));
                let value = serde_json::to_value(prefs).unwrap();
                assert_eq!(value["values"]["approval_policy"], *approval);
                assert_eq!(value["values"]["sandbox"], *sandbox);
            }
        }
        let p = codex("profile='work'\nsandbox_mode='read-only'\napproval_policy='on-request'\n[profiles.work]\nmodel='private-example'\nsandbox_mode='workspace-write'");
        let value = serde_json::to_value(p).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"state":"configured","values":{"sandbox":"workspace-write","approval_policy":"on-request"}})
        );
        let full = codex("sandbox_mode='danger-full-access'\napproval_policy='never'");
        assert!(matches!(full, Preference::Configured { .. }));
        let partial = codex("sandbox_mode='danger-full-access'");
        assert_eq!(
            serde_json::to_value(partial).unwrap(),
            serde_json::json!({"state":"configured","values":{"sandbox":"danger-full-access"}})
        );
        assert_eq!(
            codex("sandbox_mode='danger-full-access'\napproval_policy='on-request'"),
            Preference::Unsupported
        );
    }

    #[test]
    fn claude_defaults_cannot_promote_unknown_or_managed_modes() {
        for mode in ["default", "acceptEdits", "plan", "bypassPermissions"] {
            let prefs = serde_json::json!({"env":{"example":"private-example"},"permissions":{"defaultMode":mode}});
            let result = serde_json::to_value(claude(&prefs.to_string())).unwrap();
            assert_eq!(
                result,
                serde_json::json!({"state":"configured","values":{"permission_mode":mode}})
            );
        }
        assert_eq!(claude("{}"), Preference::Unset);
        assert_eq!(claude("invalid"), Preference::Unavailable);
        assert_eq!(
            claude(r#"{"permissions":{"defaultMode":"auto"}}"#),
            Preference::Unsupported
        );
        assert_eq!(
            claude(
                r#"{"permissions":{"defaultMode":"bypassPermissions","disableBypassPermissionsMode":"disable"}}"#
            ),
            Preference::Unsupported
        );
    }

    #[test]
    fn only_bounded_regular_preference_files_are_read() {
        let home = tempfile::tempdir().unwrap();
        for (provider, file, contents) in [
            (
                PolicyProvider::ClaudeCli,
                "settings.json",
                r#"{"permissions":{"defaultMode":"plan"}}"#,
            ),
            (
                PolicyProvider::CodexAppServer,
                "config.toml",
                "sandbox_mode='read-only'",
            ),
        ] {
            let inspect = || read(provider, Some(home.path().to_owned()));
            let path = home.path().join(file);
            assert_eq!(inspect(), Preference::Unset);
            std::fs::write(&path, format!("\u{feff}{contents}")).unwrap();
            assert!(matches!(inspect(), Preference::Configured { .. }));
            std::fs::write(&path, " ".repeat(LIMIT as usize + 1)).unwrap();
            assert_eq!(inspect(), Preference::Unavailable);
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
            assert_eq!(inspect(), Preference::Unavailable);
        }
        assert_eq!(
            read(PolicyProvider::GenericAcp, Some(home.path().to_owned())),
            Preference::Unsupported
        );
        assert_eq!(
            read(PolicyProvider::ClaudeCli, Some(PathBuf::from("relative"))),
            Preference::Unavailable
        );
    }
}
