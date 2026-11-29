use serde::Serialize;
use std::env;
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Serialize)]
pub(super) struct InstalledCommand {
    id: &'static str,
    name: &'static str,
    command: &'static str,
}

pub(super) fn installed_commands() -> Vec<InstalledCommand> {
    [
        ("claude-code", "Claude Code", "claude"),
        ("codex", "Codex", "codex"),
        ("workbuddy", "WorkBuddy / CodeBuddy", "codebuddy"),
        ("gemini-cli", "Gemini CLI", "gemini"),
        ("opencode", "OpenCode", "opencode"),
        ("dsh", "DSH", "dsh"),
        ("monica", "Monica", "monica"),
        ("multica", "Multica", "multica"),
        ("cursor", "Cursor", "cursor"),
        ("kimi-cli", "Kimi CLI", "kimi"),
        ("qwen-code", "Qwen Code", "qwen"),
        ("goose", "Goose", "goose"),
        ("github-copilot", "GitHub Copilot", "copilot"),
        ("hermes-agent", "Hermes Agent", "hermes"),
        ("kiro-cli", "Kiro CLI", "kiro-cli"),
        ("openclaw", "OpenClaw", "openclaw"),
        ("pi", "Pi", "pi"),
        ("magpie", "Magpie Gateway", "magpie"),
    ]
    .into_iter()
    .filter_map(|(id, name, command)| {
        find_command(command).map(|_| InstalledCommand { id, name, command })
    })
    .collect()
}

pub(super) fn find_command(program: &str) -> Option<PathBuf> {
    let path = Path::new(program);
    if path.is_absolute() || path.components().count() != 1 {
        return executable(path).then(|| path.to_owned());
    }
    let search_path = env::var_os("PATH")?;
    env::split_paths(&search_path)
        .filter(|directory| !directory.as_os_str().is_empty())
        .find_map(|directory| {
            let candidate = directory.join(path);
            #[cfg(windows)]
            if path.extension().is_none() {
                return ["exe", "cmd", "bat", "com"]
                    .into_iter()
                    .map(|extension| candidate.with_extension(extension))
                    .find(|candidate| executable(candidate));
            }
            executable(&candidate).then_some(candidate)
        })
}

pub(super) fn find_claude_command(program: &str) -> Option<PathBuf> {
    #[cfg(windows)]
    if program.eq_ignore_ascii_case("claude") {
        if let Some(native) = find_command("claude.exe") {
            return Some(native);
        }
        let shim = find_command(program)?;
        // npm puts its Windows launcher beside the installed native payload.
        let native = shim
            .parent()?
            .join("node_modules")
            .join("@anthropic-ai")
            .join("claude-code")
            .join("bin")
            .join("claude.exe");
        if executable(&native) {
            return Some(native);
        }
        return Some(shim);
    }
    find_command(program)
}

#[derive(serde::Deserialize)]
struct ClaudeSettings {
    #[serde(rename = "modelPicker")]
    model_picker: ClaudeModelPicker,
}

#[derive(serde::Deserialize)]
struct ClaudeModelPicker {
    options: Vec<ClaudeModel>,
}

#[derive(serde::Deserialize)]
pub(super) struct ClaudeModel {
    pub model: String,
    pub label: Option<String>,
}

pub(super) fn claude_models() -> Vec<ClaudeModel> {
    let config = env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            env::var_os(home).map(|path| PathBuf::from(path).join(".claude"))
        });
    let Some(file) = config.and_then(|path| std::fs::File::open(path.join("settings.json")).ok())
    else {
        return Vec::new();
    };
    const MAX_BYTES: usize = 1024 * 1024;
    let mut bytes = Vec::new();
    if file
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > MAX_BYTES
    {
        return Vec::new();
    }
    serde_json::from_slice::<ClaudeSettings>(&bytes)
        .map(|settings| settings.model_picker.options)
        .unwrap_or_default()
}

fn executable(path: &Path) -> bool {
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    true
}
