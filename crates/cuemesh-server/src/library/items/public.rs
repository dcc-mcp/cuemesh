//! Only public labels reach search, serialization and locators. Paths describe
//! a registered output. They never become a filesystem operation or a URL.
use crate::{context_recall, stream_privacy, AppState};

pub(super) struct Labels<'a> {
    state: &'a AppState,
    privacy: stream_privacy::Stream<'a>,
}

impl<'a> Labels<'a> {
    pub fn new(state: &'a AppState) -> Self {
        Self {
            state,
            privacy: stream_privacy::Stream::new(state),
        }
    }

    fn clean(&self, text: &str) -> bool {
        let lower = text.to_ascii_lowercase();
        ![
            "cm_device_",
            "cmgw_",
            "cm_sub_",
            "cm_acct_",
            "sk-proj-",
            "sk-ant-",
            "read_token",
            "refresh_token",
            "session_token",
            "api-key",
            "api key",
            "apikey",
            "token ",
            "cookie ",
            "signature ",
            "ghp_",
            "gho_",
            "ghu_",
            "ghs_",
            "github_pat_",
            "xoxb-",
            "xoxp-",
            "xoxa-",
            "bearer ",
            "private key",
            "api_key",
            "access_token",
            "password",
            "authorization",
            "credential",
            "secret",
        ]
        .iter()
        .any(|marker| lower.contains(marker))
            && !lower
                .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
                .any(|s| s.starts_with("sk-") && s.len() > 12)
            && !text
                .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
                .any(|s| s.starts_with("AIza") && s.len() >= 16)
            && !text.split(|c: char| !c.is_ascii_alphanumeric()).any(|s| {
                s.starts_with("AKIA")
                    && s.len() >= 16
                    && s.bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
            && self.privacy.complete(text) == text
            && context_recall::bounded(text, 1024).0 == text
            && self.state.account_secrets.read().is_ok_and(|secrets| {
                !secrets
                    .values()
                    .any(|s| !s.is_empty() && text.contains(s.as_str()))
            })
    }

    pub fn id(&self, id: &str) -> bool {
        (1..=128).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            && context_recall::valid_id(id)
            && self.clean(id)
    }

    pub fn title(&self, raw: &str, fallback: &str) -> String {
        let text = raw.trim();
        if text.is_empty()
            || text.len() > 640
            || text.chars().count() > 160
            || !text
                .chars()
                .all(|c| c.is_alphanumeric() || " ._()-+,!&[]—–".contains(c))
            || !self.clean(text)
        {
            fallback.to_owned()
        } else {
            text.to_owned()
        }
    }

    pub fn project(&self, path: &str) -> bool {
        // Only the stored, independently validated directory may reach the
        // project inspector. Reject remote and device namespaces first.
        let directory = std::path::Path::new(path);
        path.len() <= 1024
            && directory.is_absolute()
            && directory.file_name().is_some()
            && !path.replace('\\', "/").starts_with("//")
            && !path.contains(['?', '#', '%', '@', '=', '"', '<', '>', '|'])
            && !path.chars().any(char::is_control)
            && !path.split(['/', '\\']).any(|part| {
                matches!(
                    part.to_ascii_lowercase().as_str(),
                    "." | ".." | ".git" | ".ssh" | ".aws" | ".env"
                )
            })
            && self.clean(path)
    }

    pub fn output(&self, raw: &str, project: Option<&str>) -> Option<String> {
        if raw.len() > 1536 {
            return None;
        }
        let studio = raw.strip_prefix("/artifacts/");
        let normalized;
        let relative = if let Some(tail) = studio {
            tail
        } else {
            let root = project?;
            // Absolute paths are usable only when the entire stored root
            // matches at a separator boundary. Never echo the absolute form.
            normalized = raw.replace('\\', "/");
            let root = root.replace('\\', "/");
            if normalized.starts_with('/') || normalized.contains(':') {
                let root = root.trim_end_matches('/');
                let prefix = normalized.get(..root.len())?;
                if prefix != root && !(cfg!(windows) && prefix.eq_ignore_ascii_case(root)) {
                    return None;
                }
                normalized.get(root.len()..)?.strip_prefix('/')?
            } else {
                normalized.as_str()
            }
        };
        if relative.len() > 512 || !relative.split('/').all(safe_segment) || !self.clean(relative) {
            return None;
        }
        let name = relative.rsplit('/').next()?;
        let (_, ext) = name.rsplit_once('.')?;
        const EXTENSIONS: &[&str] = &[
            "png", "jpg", "jpeg", "gif", "webp", "avif", "bmp", "tif", "tiff", "exr", "svg", "hdr",
            "tga", "mp4", "webm", "mov", "m4v", "mkv", "avi", "wav", "mp3", "m4a", "ogg", "aac",
            "flac", "glb", "gltf", "usd", "usda", "usdc", "usdz", "fbx", "obj", "blend", "ma",
            "mb", "hip", "hiplc", "max", "pdf", "md", "markdown", "txt", "rtf", "csv", "tsv",
            "docx", "pptx", "xlsx", "srt", "html", "htm", "rs", "ts", "tsx", "js", "jsx", "py",
            "json", "yaml", "yml", "toml", "css", "sh", "ps1", "cpp", "c", "h", "hpp", "cs", "go",
            "java", "sql", "xml", "lua", "mel", "zip", "tar", "gz", "tgz", "bz2", "xz", "zst",
            "7z", "rar", "otiod",
        ];
        if !EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()) {
            return None;
        }
        Some(if studio.is_some() { raw } else { relative }.to_owned())
    }
}

fn safe_segment(part: &str) -> bool {
    if part.is_empty()
        || part.len() > 200
        || part.starts_with(['.', ' '])
        || part.ends_with(['.', ' '])
        || !part
            .chars()
            .all(|c| c.is_alphanumeric() || " ._-()".contains(c))
    {
        return false;
    }
    let stem = part
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_lowercase();
    !matches!(
        stem.as_str(),
        "con"
            | "prn"
            | "aux"
            | "nul"
            | "com"
            | "lpt"
            | "id_rsa"
            | "id_ed25519"
            | "token"
            | "tokens"
    ) && !["com", "lpt"].iter().any(|&prefix| {
        stem.strip_prefix(prefix)
            .is_some_and(|s| s.len() == 1 && s.as_bytes()[0].is_ascii_digit())
    })
}
