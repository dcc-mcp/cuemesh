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
    {
        "HTTP 400"
    } else if lower.contains("no conversation found")
        || lower.contains("conversation not found")
        || lower.contains("session not found")
    {
        "Session not found"
    } else if lower.contains("http 500")
        || lower.contains("http 502")
        || lower.contains("http 503")
        || lower.contains("http 504")
        || lower.contains("bad gateway")
        || lower.contains("service unavailable")
    {
        "Provider service error"
    } else if lower.contains("timed out") || lower.contains("timeout") {
        "Provider request timed out"
    } else if lower.contains("permission denied") {
        "Provider permission denied"
    } else {
        "Provider turn failed"
    }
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
            ("HTTP 502 bad gateway", "Provider service error"),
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
