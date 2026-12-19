//! Read-only gateway projection of the default personal GitHub connection.

use super::{
    config_path, current_epoch_secs, decrypt_secret, effective_api_base, effective_web_base,
    github_env_token, vault_token_matches_origin, GitHubConfigFile, DEFAULT_GITHUB_API_BASE,
    DEFAULT_GITHUB_WEB_BASE,
};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command};

const DEADLINE: Duration = Duration::from_secs(12);
const PROJECTION: &str = "map({number,title,state})";

// Only consider installed binaries on absolute PATH entries. Never launch a
// gh.cmd shim or implicitly search the current working directory.
pub(super) fn gh_path() -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(if cfg!(windows) { "gh.exe" } else { "gh" }))
        .find(|path| path.is_file())
}

fn endpoint(repo: &str) -> Result<String, StatusCode> {
    let (owner, name) = repo.split_once('/').ok_or(StatusCode::BAD_REQUEST)?;
    if owner.is_empty()
        || owner.len() > 39
        || owner.starts_with('-')
        || owner.ends_with('-')
        || !owner
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        || matches!(name, "" | "." | "..")
        || name.len() > 100
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(format!("/repos/{repo}/pulls?state=open&per_page=20"))
}

// No HTTP refresh, interactive login, or fallback to another account on
// decryption failure. Only an absent vault credential permits ambient auth.
fn local_token(
    dir: &Path,
    cfg: &GitHubConfigFile,
    env_token: impl FnOnce() -> Option<String>,
) -> Result<Option<String>, StatusCode> {
    if cfg.encrypted_token.is_empty() && cfg.auth_mode == "none" {
        return Ok(env_token());
    }
    if !vault_token_matches_origin(cfg, DEFAULT_GITHUB_API_BASE)
        || cfg
            .token_api_base
            .as_deref()
            .is_none_or(|base| base.trim().is_empty())
        || (cfg.token_expires_at > 0 && cfg.token_expires_at <= current_epoch_secs())
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    decrypt_secret(dir, &cfg.encrypted_token)
        .map(Some)
        .ok_or(StatusCode::UNAUTHORIZED)
}

pub(super) async fn pulls(dir: &Path, repo: &str) -> Result<Value, StatusCode> {
    let path = endpoint(repo)?;
    tokio::time::timeout(DEADLINE, async {
        // A damaged or unreadable config must not select an ambient account.
        let cfg: GitHubConfigFile = match tokio::fs::read(config_path(dir)).await {
            Ok(data) => {
                serde_json::from_slice(&data).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => GitHubConfigFile::default(),
            Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
        };
        if effective_api_base(&cfg) != DEFAULT_GITHUB_API_BASE
            || effective_web_base(&cfg) != DEFAULT_GITHUB_WEB_BASE
        {
            return Err(StatusCode::FORBIDDEN);
        }
        let token = local_token(dir, &cfg, github_env_token)?;
        let gh = gh_path().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
        fetch(&path, token, |args| {
            let mut cmd = Command::new(&gh);
            cmd.args(args);
            cmd
        })
        .await
    })
    .await
    .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
}

async fn run_gh(mut cmd: Command, token: Option<&str>, limit: u64) -> Result<Vec<u8>, StatusCode> {
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .env_remove("GH_DEBUG")
        .env_remove("GH_TOKEN")
        .env_remove("GITHUB_TOKEN")
        .env_remove("GH_ENTERPRISE_TOKEN")
        .env_remove("GITHUB_ENTERPRISE_TOKEN")
        .env("GH_HOST", "github.com")
        .env("GH_PROMPT_DISABLED", "1")
        .env("GH_NO_UPDATE_NOTIFIER", "1")
        .env("GH_NO_EXTENSION_UPDATE_NOTIFIER", "1");
    if let Some(value) = token {
        cmd.env("GH_TOKEN", value);
    }
    #[cfg(windows)]
    cmd.creation_flags(super::CREATE_NO_WINDOW);
    let mut child = cmd.spawn().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut bytes = Vec::new();
    child
        .stdout
        .take()
        .ok_or(StatusCode::BAD_GATEWAY)?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if bytes.len() as u64 > limit {
        return Err(StatusCode::BAD_GATEWAY);
    }
    if !child
        .wait()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?
        .success()
    {
        return Err(if token.is_none() {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::BAD_GATEWAY
        });
    }
    Ok(bytes)
}

async fn fetch(
    path: &str,
    token: Option<String>,
    command: impl Fn(&[&str]) -> Command,
) -> Result<Value, StatusCode> {
    let token = match token {
        Some(token) => token,
        None => {
            let auth = command(&["auth", "token", "--hostname", "github.com"]);
            String::from_utf8(run_gh(auth, None, 4096).await?)
                .map_err(|_| StatusCode::UNAUTHORIZED)?
        }
    };
    let token = token.trim();
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let api = command(&[
        "api",
        "--hostname",
        "github.com",
        "--method",
        "GET",
        path,
        "--jq",
        PROJECTION,
    ]);
    let bytes = run_gh(api, Some(token), 64 * 1024).await?;
    project(&bytes, token)
}

fn project(bytes: &[u8], token: &str) -> Result<Value, StatusCode> {
    #[derive(Deserialize)]
    struct Pull {
        number: u64,
        title: String,
        state: String,
    }
    let pulls: Vec<Pull> = serde_json::from_slice(bytes).map_err(|_| StatusCode::BAD_GATEWAY)?;
    let mut items = Vec::new();
    for pull in pulls.into_iter().take(20) {
        if pull.number == 0 || pull.state != "open" {
            return Err(StatusCode::BAD_GATEWAY);
        }
        let title = crate::redact_secrets(&pull.title.replace(token, "[REDACTED]"));
        items.push(json!({"number": pull.number, "title": title, "state": "open"}));
    }
    Ok(json!({"items": items}))
}

#[cfg(test)]
mod tests {
    use super::*;

    // The command factory checks the exact argument vector. Its subprocess
    // checks the environment without changing the test runner's PATH or login.
    fn fake_gh(expected_token: &str, stdout: &str) -> Command {
        #[cfg(windows)]
        let mut cmd = {
            let mut cmd = Command::new("powershell.exe");
            cmd.args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                r#"
                if ($env:GITHUB_TOKEN -or $env:GH_HOST -ne 'github.com' -or
                    [string]$env:GH_TOKEN -cne [string]$env:EXPECTED_TOKEN) { exit 12 }
                [Console]::Out.Write($env:FAKE_OUTPUT)
            "#,
            ]);
            cmd
        };
        #[cfg(not(windows))]
        let mut cmd = {
            let mut cmd = Command::new("/bin/sh");
            cmd.args([
                "-c",
                r#"
                test -z "$GITHUB_TOKEN" && test "$GH_HOST" = github.com &&
                    test "$GH_TOKEN" = "$EXPECTED_TOKEN" || exit 12
                printf '%s' "$FAKE_OUTPUT"
            "#,
            ]);
            cmd
        };
        cmd.env("EXPECTED_TOKEN", expected_token)
            .env("FAKE_OUTPUT", stdout);
        cmd
    }

    #[test]
    fn only_owner_and_repo_can_enter_the_endpoint() {
        for repo in [
            "",
            "..",
            "/a",
            "a/",
            "-o/r",
            "a/.",
            "a/..",
            "a/b/c",
            "a/b%2fc",
            "a/b?x",
            "a/b#x",
            r"a/b\c",
            "a/b&x",
            "a/b\n",
            "a/{repo}",
            "a/b --help",
        ] {
            assert_eq!(endpoint(repo), Err(StatusCode::BAD_REQUEST));
        }
        assert_eq!(
            endpoint("demo-org/.github").unwrap(),
            "/repos/demo-org/.github/pulls?state=open&per_page=20"
        );
    }

    #[test]
    fn bound_vault_precedes_env_and_cannot_silently_switch_accounts() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = GitHubConfigFile::default();
        let ambient = || Some("fixture-env".to_owned());
        assert!(local_token(dir.path(), &cfg, ambient).unwrap() == ambient());
        cfg.auth_mode = "github_app_device".into();
        cfg.encrypted_token = super::super::encrypt_secret(dir.path(), "fixture-vault").unwrap();
        cfg.token_api_base = Some(DEFAULT_GITHUB_API_BASE.into());
        assert!(
            local_token(dir.path(), &cfg, ambient).unwrap().as_deref() == Some("fixture-vault")
        );
        cfg.token_expires_at = 1;
        assert!(matches!(
            local_token(dir.path(), &cfg, ambient),
            Err(StatusCode::UNAUTHORIZED)
        ));
        cfg.token_expires_at = 0;
        for base in [None, Some("https://elsewhere.invalid".into())] {
            cfg.token_api_base = base;
            assert!(matches!(
                local_token(dir.path(), &cfg, ambient),
                Err(StatusCode::UNAUTHORIZED)
            ));
        }
    }

    #[tokio::test]
    async fn pinned_cli_auth_and_open_pulls_are_projected() {
        let path = endpoint("demo-org/one").unwrap();
        let result = fetch(&path, None, |args| match args {
            ["auth", "token", "--hostname", "github.com"] => fake_gh("", "fixture-cli\r\n"),
            ["api", "--hostname", "github.com", "--method", "GET",
                "/repos/demo-org/one/pulls?state=open&per_page=20", "--jq", "map({number,title,state})"] =>
                fake_gh("fixture-cli", r#"[{"number":1,"title":"test fixture-cli","body":"private","state":"open"}]"#),
            _ => panic!("unexpected gh command"),
        }).await.unwrap();
        assert_eq!(
            result,
            json!({"items":[{"number":1,"title":"test [REDACTED]","state":"open"}]})
        );
    }

    #[tokio::test]
    async fn supplied_token_skips_cli_auth_and_failures_are_opaque() {
        let path = endpoint("demo/repo").unwrap();
        let result = fetch(&path, Some("fixture-env".into()), |args| {
            assert_eq!(args[0], "api");
            fake_gh("fixture-env", "private error")
        })
        .await;
        assert_eq!(result, Err(StatusCode::BAD_GATEWAY));
        assert_eq!(
            run_gh(fake_gh("", "oversized"), None, 3).await,
            Err(StatusCode::BAD_GATEWAY)
        );
        assert_eq!(
            run_gh(fake_gh("mismatch", "private"), None, 32).await,
            Err(StatusCode::UNAUTHORIZED)
        );
    }

    #[test]
    fn caps_items_and_rejects_unexpected_responses() {
        let item = json!({"number": 42, "title": "ok", "state": "open"});
        let bytes = serde_json::to_vec(&vec![item; 21]).unwrap();
        let result = project(&bytes, "fixture").unwrap();
        assert_eq!(result["items"].as_array().unwrap().len(), 20);
        for response in [
            r#"[{"number":1,"title":"oops","state":"closed"}]"#,
            "[{}]",
            "{}",
        ] {
            assert_eq!(
                project(response.as_bytes(), "fixture"),
                Err(StatusCode::BAD_GATEWAY)
            );
        }
    }
}
