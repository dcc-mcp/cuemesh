//! Personal tabs can request local review. Neither a decision nor a grant
//! can be supplied through the automation endpoint.
use super::{
    contract::{plain, Fields},
    json, Value,
};

pub(super) const OPERATIONS: &[Fields] = &[
    Fields::new("list", &[], &[]),
    Fields::new("validate", &["manifest"], &["scope"]),
    Fields::new("preview", &["manifest"], &["scope"]),
    Fields::new("install", &["manifest"], &["scope"]),
    Fields::new("reorder", &["id", "order"], &["scope"]),
    Fields::new("disable", &["id"], &["scope"]),
    Fields::new("remove", &["id"], &["scope"]),
    Fields::new("rollback", &[], &["scope"]),
];
pub(super) const SCOPES: &[&str] = &["profile", "project"];
const MODES: &[&str] = &["muse", "studio", "grok-bots"];
const VIEWS: &[&str] = &["review", "activity"];
const SOURCES: &[&str] = &["approvals", "runs"];
const TRIGGERS: &[&str] = &["approval_requested", "run_finished"];
const ID_PATTERN: &str = r"^personal\.[a-z][a-z0-9_-]{0,47}$";
const MAX_ORDER: u64 = 9999;
const MAX_TITLE: usize = 48;

pub(super) fn validate(params: &Value) -> bool {
    let Some(op) = OPERATIONS
        .iter()
        .find(|op| Some(op.id) == params["operation"].as_str())
    else {
        return false;
    };
    op.accepts(params, "operation")
        && params
            .get("scope")
            .is_none_or(|v| v.as_str().is_some_and(|s| SCOPES.contains(&s)))
        && params.get("manifest").is_none_or(valid_manifest)
        && params.get("id").is_none_or(valid_id)
        && params.get("order").is_none_or(valid_order)
}

fn valid_id(value: &Value) -> bool {
    value
        .as_str()
        .and_then(|s| s.strip_prefix("personal."))
        .is_some_and(|slug| {
            slug.len() <= 48
                && slug.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                && slug.bytes().all(|c| {
                    c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'_' | b'-')
                })
        })
}

fn valid_order(value: &Value) -> bool {
    value.as_u64().is_some_and(|n| n <= MAX_ORDER)
}

fn valid_title(title: &str) -> bool {
    !title.is_empty()
        && title.chars().count() <= MAX_TITLE
        && !title.starts_with(char::is_whitespace)
        && !title.starts_with('\u{feff}')
        && !title.chars().any(|c| {
            c.is_control()
                || matches!(c, '<' | '>' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
        && plain(title)
}

fn selection(value: &Value, allowed: &[&str], min: usize) -> bool {
    value.as_array().is_some_and(|items| {
        (min..=allowed.len()).contains(&items.len())
            && items.iter().enumerate().all(|(index, item)| {
                item.as_str().is_some_and(|s| allowed.contains(&s))
                    && !items[..index].contains(item)
            })
    })
}

fn valid_manifest(manifest: &Value) -> bool {
    let placement = &manifest["placement"];
    let sources = &manifest["dataSources"];
    let triggers = manifest.get("triggers");
    let view = manifest["view"].as_str();
    if !manifest.as_object().is_some_and(|obj| {
        obj.keys().all(|k| {
            matches!(
                k.as_str(),
                "version" | "id" | "title" | "view" | "placement" | "dataSources" | "triggers"
            )
        })
    }) || manifest["version"].as_u64() != Some(1)
        || !valid_id(&manifest["id"])
        || !manifest["title"].as_str().is_some_and(valid_title)
        || !view.is_some_and(|v| VIEWS.contains(&v))
        || !placement.as_object().is_some_and(|obj| obj.len() == 2)
        || !valid_order(&placement["order"])
        || !selection(&placement["modes"], MODES, 1)
        || !selection(sources, SOURCES, 1)
        || triggers.is_some_and(|events| !selection(events, TRIGGERS, 0))
    {
        return false;
    }
    let includes = |array: &Value, name: &str| {
        array
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == name))
    };
    (view != Some("review") && !includes(&manifest["triggers"], "approval_requested")
        || includes(sources, "approvals"))
        && (view != Some("activity") && !includes(&manifest["triggers"], "run_finished")
            || includes(sources, "runs"))
}

pub(super) fn order_schema() -> Value {
    json!({"type":"integer", "minimum":0, "maximum":MAX_ORDER})
}

pub(super) fn id_schema() -> Value {
    json!({"type":"string", "pattern":ID_PATTERN})
}

pub(super) fn manifest_schema() -> Value {
    let list = |choices: &[&str], min: usize| {
        json!({
            "type":"array", "items":{"type":"string","enum":choices},
            "minItems":min, "maxItems":choices.len(), "uniqueItems":true
        })
    };
    let requires = |field: &str, value: &str, source: &str| {
        let condition = if field == "view" {
            json!({"const":value})
        } else {
            json!({"contains":{"const":value}})
        };
        json!({
            "if":{"required":[field],"properties":{(field):condition}},
            "then":{"properties":{"dataSources":{"contains":{"const":source}}}}
        })
    };
    json!({
        "type":"object","additionalProperties":false,
        "required":["version","id","title","view","placement","dataSources"],
        "properties":{
            "version":{"type":"integer","const":1}, "id":id_schema(),
            "title":{"type":"string","minLength":1,"maxLength":MAX_TITLE,
                "pattern":r"^[^\s<>\x00-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069][^<>\x00-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069]*$"},
            "view":{"type":"string","enum":VIEWS},
            "placement":{"type":"object","additionalProperties":false,"required":["modes","order"],
                "properties":{"modes":list(MODES,1),"order":order_schema()}},
            "dataSources":list(SOURCES,1),"triggers":list(TRIGGERS,0)
        },
        "allOf":[requires("view","review","approvals"), requires("view","activity","runs"),
                 requires("triggers","approval_requested","approvals"), requires("triggers","run_finished","runs")]
    })
}
