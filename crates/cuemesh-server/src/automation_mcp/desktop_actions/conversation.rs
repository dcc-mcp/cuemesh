//! A display setting must reach the mounted conversation before we report success.
//! Accept only aggregate counters and closed status codes, never transcript text.
use serde_json::Value;

pub(super) const INSPECT: &str = "inspect_conversation";
pub(super) const SET: &str = "set_conversation_display";
pub(super) const DISPLAYS: &[&str] = &["hidden", "minimal", "steps_only", "expanded"];

fn member(value: &Value, allowed: &[&str]) -> bool {
    value.as_str().is_some_and(|name| allowed.contains(&name))
}

fn exact(value: &Value, keys: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|map| map.len() == keys.len() && keys.iter().all(|key| map.contains_key(*key)))
}

fn access(value: &Value) -> bool {
    if !exact(value, &["state", "reason", "agentCanGrant"]) || value["agentCanGrant"] != false {
        return false;
    }
    match value["state"].as_str() {
        Some("needs_local_review" | "confirmed") => value["reason"].is_null(),
        Some("checking") => value["reason"] == "checking",
        Some("unavailable") => member(
            &value["reason"],
            &[
                "draft",
                "continuous",
                "inCall",
                "busy",
                "readFailed",
                "readOnly",
                "revoked",
                "provider",
                "hostRequired",
                "localConnection",
                "localOwner",
                "localChat",
                "registration",
                "background",
                "hostProfile",
                "stale",
                "unverified",
                "runtime",
                "pending",
                "engineOverride",
            ],
        ),
        _ => false,
    }
}

pub(super) fn confirms(action: &str, expected: Option<&str>, result: &Value) -> bool {
    if !exact(
        result,
        &["display", "explicit", "persisted", "render", "fullAccess"],
    ) || !member(&result["display"], DISPLAYS)
        || !result["explicit"].is_boolean()
        || !result["persisted"].is_boolean()
        || !access(&result["fullAccess"])
    {
        return false;
    }
    let render = &result["render"];
    if !exact(
        render,
        &[
            "state",
            "turns",
            "traces",
            "groups",
            "expanded",
            "summaries",
        ],
    ) || !member(
        &render["state"],
        &[
            "applied",
            "not_mounted",
            "mismatch",
            "pending",
            "unavailable",
        ],
    ) || !["turns", "traces", "groups", "expanded", "summaries"]
        .iter()
        .all(|key| render[*key].as_u64().is_some_and(|n| n <= 1_000_000))
        || render["expanded"].as_u64() > render["groups"].as_u64()
    {
        return false;
    }
    if render["state"] == "applied" {
        if (result["display"] == "hidden" || result["display"] == "steps_only")
            && render["summaries"] != 0
        {
            return false;
        }
        if (result["display"] == "hidden" && render["traces"] != 0)
            || (render["traces"] == 0 && (render["groups"] != 0 || render["summaries"] != 0))
        {
            return false;
        }
    }
    action == INSPECT
        || (action == SET
            && expected.is_some()
            && result["display"].as_str() == expected
            && result["explicit"] == true
            && result["persisted"] == true
            && render["state"] == "applied")
}
