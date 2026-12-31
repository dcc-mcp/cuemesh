//! Provider errors can echo arbitrary prompt text, command arguments and paths.
//! Only fixed diagnostics may cross the run, event or replay boundary.
use serde_json::Value;

pub(crate) fn codex_info(value: &Value) -> Option<&'static str> {
    // A tagged error can have a payload. Only the known discriminant is public.
    let tag = value.as_str().or_else(|| {
        let fields = value.as_object()?;
        if fields.len() != 1 {
            return None;
        }
        fields.keys().next().map(String::as_str)
    })?;
    [
        "usageLimitExceeded",
        "rateLimitExceeded",
        "quotaExceeded",
        "unauthorized",
        "badRequest",
        "contextWindowExceeded",
        "serverOverloaded",
        "httpConnectionFailed",
        "responseStreamConnectionFailed",
        "responseStreamDisconnected",
        "internalServerError",
    ]
    .into_iter()
    .find(|known| tag.eq_ignore_ascii_case(known))
}

pub(crate) fn login_required(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("login required")
        || lower.contains("please run /login")
        || lower.contains("invalid api key")
        || lower.contains("refused the bot api key")
        || lower.contains("authentication failed")
        || lower.contains("unauthorized")
        || lower.contains("http 401")
        || lower.contains("http 403")
}

pub(crate) fn quota_exhausted(detail: &str, codex_error_info: Option<&str>) -> bool {
    if let Some(info) = codex_error_info {
        let info_lower = info.to_ascii_lowercase();
        if info_lower.contains("usagelimit")
            || info_lower.contains("ratelimit")
            || info_lower.contains("quota")
        {
            return true;
        }
    }
    let lower = detail.to_ascii_lowercase();
    lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("quota exceeded")
        || lower.contains("quota exhausted")
        || lower.contains("usage limit")
        || lower.contains("out of quota")
        || lower.contains("insufficient_quota")
        || lower.contains("http 429")
}

pub(crate) fn diagnostic(message: &str, info: Option<&str>) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if quota_exhausted(message, info) {
        "Provider rate limit exceeded"
    } else if login_required(message)
        || info == Some("unauthorized")
        || lower.contains("failed to authenticate")
        || lower.contains("authentication required")
        || lower.contains("oauth session expired")
        || lower.contains("please sign in")
    {
        "Provider authentication failed"
    } else if lower.contains("model_not_found")
        || lower.contains("model is not supported")
        || lower.contains("did not start with the selected model")
    {
        "model_not_found"
    } else if lower.contains("invalid_request_error") {
        "invalid_request_error"
    } else if info == Some("badRequest")
        || lower.contains("http 400")
        || lower.contains("status 400")
        || lower.contains("request_validation_error")
        || lower.contains("bad_request")
    {
        "HTTP 400"
    } else if lower.contains("no conversation found")
        || lower.contains("conversation not found")
        || lower.contains("session not found")
        || lower.contains("resume_target_not_found")
    {
        "Session not found"
    } else if info == Some("serverOverloaded")
        || lower.contains("http 503")
        || lower.contains("returned 503")
        || lower.contains("status 503")
        || lower.contains("service unavailable")
    {
        "HTTP 503"
    } else if lower.contains("http 502")
        || lower.contains("returned 502")
        || lower.contains("status 502")
        || lower.contains("bad gateway")
    {
        "HTTP 502"
    } else if lower.contains("http 504")
        || lower.contains("returned 504")
        || lower.contains("status 504")
        || lower.contains("gateway timeout")
    {
        "HTTP 504"
    } else if info == Some("internalServerError")
        || lower.contains("http 500")
        || lower.contains("returned 500")
        || lower.contains("status 500")
        || lower.contains("internal server error")
    {
        "HTTP 500"
    } else if lower.contains("timed out") || lower.contains("timeout") {
        "Provider request timed out"
    } else if lower.contains("permission denied") {
        "Provider permission denied"
    } else if info.is_none() {
        policy_conflict(&lower).unwrap_or("Provider turn failed")
    } else {
        "Provider turn failed"
    }
}

fn policy_conflict(lower: &str) -> Option<&'static str> {
    if lower.contains("session policy revision changed before dispatch") {
        Some("Session policy revision changed before dispatch; retry with updated policy")
    } else if lower.contains("session policy revision is stale") {
        Some("Session policy revision is stale; reload before retrying")
    } else if lower.contains("stale policy revision") {
        Some("Stale policy revision; reload before retrying")
    } else if lower.contains("coding runtime or originating policy changed before dispatch") {
        Some("Coding runtime or originating policy changed before dispatch")
    } else {
        None
    }
}

/// Fixed-string readback projection. Never echoes arbitrary input text—even
/// when a message contains a local category keyword—so filenames, paths,
/// cmdlet pipelines, bearer tokens, and unknown legacy payloads cannot leak.
pub(crate) fn project_readback(message: &str) -> &'static str {
    match message {
        "goal_limit:deadline" => return "goal_limit:deadline",
        "goal_limit:max_runs" => return "goal_limit:max_runs",
        "goal_limit:max_total_tokens" => return "goal_limit:max_total_tokens",
        "goal_limit:max_cost_micros" => return "goal_limit:max_cost_micros",
        "goal_limit:goal_closed" => return "goal_limit:goal_closed",
        "The selected DCC process changed. Please choose it again." => {
            return "The selected DCC process changed. Please choose it again.";
        }
        _ => {}
    }
    let lower = message.to_ascii_lowercase();
    if lower == "goal_limit" || lower.starts_with("goal_limit:") {
        return "goal_limit";
    }
    // Exact local categories whose canonical strings begin with "Provider " / "upstream "
    // must match before the generic upstream short-circuit so repeated projection is idempotent.
    if lower.contains("did not confirm") {
        return "Provider did not confirm the requested model";
    }
    if lower.contains("rejected by ssrf policy") {
        return "upstream redirect rejected by SSRF policy";
    }
    if let Some(conflict) = policy_conflict(&lower) {
        return conflict;
    }
    // Explicit upstream / validation / resource-missing markers take precedence.
    if lower.starts_with("codex ")
        || lower.starts_with("provider ")
        || lower.starts_with("upstream ")
        || lower.contains("invalid_request_error")
        || lower.contains("request_validation_error")
        || lower.contains("bad_request")
        || lower.contains("http 400")
        || lower.contains("status 400")
    {
        return diagnostic(message, None);
    }
    if lower.contains("not_found_error")
        || lower.contains("resource_missing")
        || lower.contains("resource not found")
    {
        return "Resource not found";
    }
    // Audited local structured categories (fixed strings only, never echo tail).
    if lower.contains("changed after admission") {
        return "deployment contract: project location or repository changed after admission";
    }
    if lower.contains("deployment contract") {
        if lower.contains("runtime is disabled") {
            return "deployment contract: runtime is disabled";
        }
        if lower.contains("project directory was redirected") {
            return "deployment contract: project directory was redirected";
        }
        if lower.contains("missing bound directory") {
            return "deployment contract: missing bound directory";
        }
        if lower.contains("missing admission for this attempt") {
            return "deployment contract: missing admission for this attempt";
        }
        if lower.contains("missing runtime admission") {
            return "deployment contract: missing runtime admission";
        }
        if lower.contains("missing runtime task binding") {
            return "deployment contract: missing runtime task binding";
        }
        if lower.contains("missing or invalid startup mode or owner") {
            return "deployment contract: missing or invalid startup mode or owner";
        }
        if lower.contains("missing runtime entrypoint") {
            return "deployment contract: missing runtime entrypoint";
        }
        if lower.contains("missing mcp catalog entry") {
            return "deployment contract: missing MCP catalog entry";
        }
        if lower.contains("missing dcc admission") {
            return "deployment contract: missing DCC admission";
        }
        if lower.contains("missing workflow target") {
            return "deployment contract: missing workflow target";
        }
        if lower.contains("missing workflow") {
            return "deployment contract: missing workflow";
        }
        if lower.contains("invalid attempt data") {
            return "deployment contract: invalid attempt data";
        }
        return "deployment contract";
    }
    if lower.contains("checkpoint runtime") {
        return "checkpoint runtime changed";
    }
    if lower.contains("selected project") {
        return "selected project is unavailable";
    }
    if lower.contains("inside the account workspace") {
        return "must be an existing directory inside the account workspace, without '..'";
    }
    if lower.contains("needs_token") {
        return "needs_token";
    }
    if lower.contains("did not confirm") {
        return "Provider did not confirm the requested model";
    }
    if lower.contains("rejected by ssrf policy") {
        return "upstream redirect rejected by SSRF policy";
    }
    if lower.contains("429 ") && lower.contains(" model-api") {
        if lower.contains("429 user model-api") {
            return "429 user model-api";
        }
        if lower.contains("429 account model-api") {
            return "429 account model-api";
        }
        if lower.contains("429 workspace model-api") {
            return "429 workspace model-api";
        }
        if lower.contains("429 agent model-api") {
            return "429 agent model-api";
        }
        if lower.contains("429 global model-api") {
            return "429 global model-api";
        }
        return "Provider rate limit exceeded";
    }
    if lower.contains("target binding") || lower.contains("target changed") {
        return "target binding changed";
    }
    if lower.contains("access revoked")
        || lower.contains("grant revoked")
        || lower.contains("grant was revoked")
        || lower.contains("policy revoked")
        || lower.contains("has been revoked")
        || lower.contains("was revoked")
    {
        return "access revoked";
    }
    if lower.contains("runtime is disabled")
        || lower.contains("runtime disabled")
        || lower.contains("is disabled")
    {
        return "runtime is disabled";
    }
    diagnostic(message, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn diagnostics_never_interpolate_provider_text_or_tag_payloads() {
        for (cause, expected) in [
            ("status 400 invalid_request_error", "invalid_request_error"),
            ("OAuth session expired", "Provider authentication failed"),
            ("usage limit", "Provider rate limit exceeded"),
            ("model_not_found", "model_not_found"),
            (
                "No conversation found with session ID: claude-missing",
                "Session not found",
            ),
            ("HTTP 502 bad gateway", "HTTP 502"),
            ("upstream gateway returned 503", "HTTP 503"),
            ("timeout", "Provider request timed out"),
            ("unrecognized", "Provider turn failed"),
        ] {
            let message = format!("{cause} · sample.asset · command --private-input");
            assert_eq!(diagnostic(&message, None), expected);
        }
        let quota = codex_info(&json!({"UsageLimitExceeded":{"message":"private"}}));
        assert_eq!(quota, Some("usageLimitExceeded"));
        assert_eq!(diagnostic("private", quota), "Provider rate limit exceeded");
        assert_eq!(codex_info(&json!("arbitrary provider text")), None);
        assert_eq!(
            codex_info(&json!({"badRequest": {}, "unexpected":{}})),
            None
        );
    }
}
