//! Permission dialects of the local ACP clients. Product names and remote
//! endpoint labels alone are never evidence of a compatible local protocol.
use super::{PolicyProvider, ServerError};
use cuemesh_manifest::Entrypoint;

pub(super) const ANTIGRAVITY: &[&str] = &["default", "accept-edits", "plan", "auto", "fullAccess"];
pub(super) const WORKBUDDY: &[&str] = &[
    "default",
    "acceptEdits",
    "plan",
    "dontAsk",
    "auto",
    "bypassPermissions",
    "fullAccess",
];

impl PolicyProvider {
    pub(crate) fn managed_acp(self) -> bool {
        matches!(self, Self::AntigravityAcp | Self::WorkbuddyCode)
    }

    pub(crate) fn bounded_acp_mode(self, value: &str) -> bool {
        matches!(
            self.acp_mode(value),
            Ok("default" | "acceptEdits" | "accept-edits" | "plan" | "dontAsk" | "auto")
        )
    }

    /// Native modes are not a total order. Only an equivalent choice or
    /// a read-only plan can override a saved, bounded selection for one turn.
    pub(crate) fn permits_acp_override(self, base: &str, requested: &str) -> bool {
        self.bounded_acp_mode(base)
            && self.bounded_acp_mode(requested)
            && (self.acp_mode(requested).ok() == Some("plan")
                || self.acp_mode(base).ok() == self.acp_mode(requested).ok())
    }

    pub(super) fn local_acp(entry: &Entrypoint) -> Option<Self> {
        if entry.endpoint.is_some() {
            return None;
        }
        let (program, args) = entry.command.as_ref()?.split_first()?;
        let name = std::path::Path::new(program)
            .file_stem()?
            .to_str()?
            .to_ascii_lowercase();
        match entry.extra.get("protocol").and_then(|p| p.as_str()) {
            Some("antigravity-acp") => Some(Self::AntigravityAcp),
            Some("workbuddy-code") => Some(Self::WorkbuddyCode),
            None | Some("acp" | "codebuddy-acp") => match name.as_str() {
                "agy" if args.first().is_some_and(|arg| arg == "acp") => Some(Self::AntigravityAcp),
                "codebuddy" | "codebuddy-code" | "workbuddy-code"
                    if args.iter().any(|arg| arg == "--acp") =>
                {
                    Some(Self::WorkbuddyCode)
                }
                _ => None,
            },
            _ => None,
        }
    }

    pub(crate) fn acp_mode(self, raw: &str) -> Result<&'static str, ServerError> {
        use PolicyProvider::{AntigravityAcp, WorkbuddyCode};
        let value = match (self, raw) {
            (AntigravityAcp | WorkbuddyCode, "approval" | "default") => "default",
            (AntigravityAcp | WorkbuddyCode, "read-only" | "plan") => "plan",
            (AntigravityAcp, "workspace-write" | "accept-edits") => "accept-edits",
            (WorkbuddyCode, "workspace-write" | "acceptEdits") => "acceptEdits",
            (WorkbuddyCode, "dontAsk") => "dontAsk",
            (AntigravityAcp | WorkbuddyCode, "auto") => "auto",
            (AntigravityAcp | WorkbuddyCode, "fullAccess") => "fullAccess",
            (WorkbuddyCode, "bypassPermissions") => "bypassPermissions",
            _ => {
                return Err(ServerError::InvalidRequest(
                    "Unsupported native ACP permission mode".into(),
                ))
            }
        };
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn recognition_requires_a_local_permission_dialect() {
        for (config, expected) in [
            (
                json!({"command":["agy","acp"]}),
                PolicyProvider::AntigravityAcp,
            ),
            (
                json!({"command":["codebuddy.cmd","--acp"]}),
                PolicyProvider::WorkbuddyCode,
            ),
            (
                json!({"command":["other","--acp"]}),
                PolicyProvider::GenericAcp,
            ),
            (
                json!({"command":["agy","version"]}),
                PolicyProvider::GenericAcp,
            ),
            (
                json!({"protocol":"workbuddy-http-acp","command":["codebuddy","--acp"]}),
                PolicyProvider::GenericAcp,
            ),
            (
                json!({"protocol":"workbuddy-code","endpoint":"https://example.invalid"}),
                PolicyProvider::GenericAcp,
            ),
        ] {
            let entry: Entrypoint = serde_json::from_value(config).unwrap();
            assert_eq!(PolicyProvider::for_entrypoint(&entry), expected);
        }
        assert_eq!(
            PolicyProvider::AntigravityAcp
                .acp_mode("workspace-write")
                .unwrap(),
            "accept-edits"
        );
        assert_eq!(
            PolicyProvider::WorkbuddyCode
                .acp_mode("workspace-write")
                .unwrap(),
            "acceptEdits"
        );
        assert!(PolicyProvider::AntigravityAcp
            .acp_mode("bypassPermissions")
            .is_err());
        assert!(PolicyProvider::GenericAcp.acp_mode("fullAccess").is_err());
    }
}
