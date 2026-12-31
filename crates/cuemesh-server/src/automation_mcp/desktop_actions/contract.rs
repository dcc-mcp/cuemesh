//! The flat MCP arguments have one discriminator. Use the same field lists for
//! the advertised schema and for dispatch, including clients that skip schemas.
use super::{conversation, home_art, invalid, json, sidebar, surface_bridge, ServerError, Value};

pub(super) const SCOPED: &[&str] = &[
    "get_collaboration_state",
    "list_collaboration_items",
    "open_collaboration_item",
    "query_library",
    "open_library_item",
    "manage_sidebar",
    "inspect_diagram",
    conversation::INSPECT,
    conversation::SET,
    home_art::ACTION,
];

pub(super) const COLLABORATION_KINDS: &[&str] = &["task", "review", "inbox"];
pub(super) const LIBRARY_KINDS: &[&str] = &[
    "video", "image", "audio", "document", "space", "model3d", "code", "archive",
];
pub(super) const TARGETS: &[&str] = &["preview", "origin"];
pub(super) const SURFACES: &[&str] = &["chat", "report"];
pub(super) const MAX_OFFSET: u64 = (1_u64 << 53) - 1;
pub(super) const NAVIGATION_ALIASES: &[&str] =
    &["collaboration", "work", "trackers", "inbox", "library"];

pub(super) struct Fields {
    pub id: &'static str,
    pub required: &'static [&'static str],
    pub optional: &'static [&'static str],
}

impl Fields {
    pub const fn new(
        id: &'static str,
        required: &'static [&'static str],
        optional: &'static [&'static str],
    ) -> Self {
        Self {
            id,
            required,
            optional,
        }
    }

    pub fn accepts(&self, params: &Value, discriminator: &str) -> bool {
        params.as_object().is_some_and(|obj| {
            self.required.iter().all(|key| obj.contains_key(*key))
                && obj.keys().all(|key| {
                    key == discriminator
                        || self.required.contains(&key.as_str())
                        || self.optional.contains(&key.as_str())
                })
        })
    }

    pub fn branch(&self, discriminator: &str) -> Value {
        let mut allowed = vec!["action"];
        if discriminator != "action" {
            allowed.push(discriminator);
        }
        allowed.extend(self.required);
        allowed.extend(self.optional);
        let mut required = vec![discriminator];
        required.extend(self.required);
        json!({
            "properties": {(discriminator): {"const": self.id}},
            "required": required, "propertyNames": {"enum": allowed}
        })
    }
}

pub(super) const ACTIONS: &[Fields] = &[
    Fields::new("open_url", &["url"], &["title"]),
    Fields::new("open_file", &["file_path"], &["title"]),
    Fields::new("open_report", &["markdown"], &["title"]),
    Fields::new("open_artifact", &[], &["title", "artifact_id"]),
    Fields::new(
        "open_session_tab",
        &["session_id"],
        &["title", "pane", "activate", "preserve_call"],
    ),
    Fields::new("navigate_view", &["view"], &[]),
    Fields::new("toggle_right_pane", &[], &["open"]),
    Fields::new("toggle_sidebar", &[], &["open"]),
    Fields::new("collapse_side_panels", &[], &["left", "right"]),
    Fields::new("get_appearance", &[], &[]),
    Fields::new("set_appearance", &["theme"], &[]),
    Fields::new("switch_workspace_mode", &["mode"], &[]),
    Fields::new("refresh_feed", &[], &["query"]),
    Fields::new("set_hotspot_like", &["id", "liked"], &[]),
    Fields::new("set_hotspot_read", &["id", "read"], &[]),
    Fields::new("get_collaboration_state", &[], &["source", "project"]),
    Fields::new(
        "list_collaboration_items",
        &[],
        &["source", "project", "kind", "limit", "offset"],
    ),
    Fields::new("open_collaboration_item", &["id"], &["source", "project"]),
    Fields::new(
        "query_library",
        &[],
        &[
            "project", "threadId", "kind", "query", "from", "to", "limit", "offset",
        ],
    ),
    Fields::new("open_library_item", &["id"], &["target"]),
    Fields::new(
        "manage_sidebar",
        &["operation"],
        &["scope", "manifest", "id", "order"],
    ),
    Fields::new("inspect_diagram", &["surface"], &[]),
    Fields::new(conversation::INSPECT, &[], &[]),
    Fields::new(conversation::SET, &["display", "expected_display"], &[]),
    Fields::new(home_art::ACTION, &["operation"], home_art::DESIGN),
];

pub(super) struct Request {
    pub action: &'static str,
    pub params: Value,
}

impl Request {
    pub fn parse(mut args: Value) -> Result<Self, ServerError> {
        let action = args.as_object_mut().and_then(|obj| obj.remove("action"));
        let spec = ACTIONS
            .iter()
            .find(|spec| Some(spec.id) == action.as_ref().and_then(Value::as_str))
            .ok_or_else(|| invalid("Unsupported control_desktop_ui action"))?;
        if !spec.accepts(&args, "action") {
            return Err(invalid("Missing or unexpected desktop action field"));
        }
        let valid = match spec.id {
            "manage_sidebar" => sidebar::validate(&args),
            home_art::ACTION => home_art::validate(&args),
            action if SCOPED.contains(&action) => valid_filters(action, &args),
            _ => args.as_object().is_some_and(|obj| {
                obj.iter().all(|(key, value)| match key.as_str() {
                    "open" | "left" | "right" | "read" | "liked" | "activate" | "preserve_call" => {
                        value.is_boolean()
                    }
                    "pane" => matches!(value.as_str(), Some("main" | "right")),
                    _ => value.is_string(),
                })
            }),
        };
        if !valid {
            return Err(invalid("Invalid desktop action parameters"));
        }
        Ok(Self {
            action: spec.id,
            params: args,
        })
    }

    pub fn normalized(self) -> Result<Value, ServerError> {
        if SCOPED.contains(&self.action)
            || (self.action == "navigate_view"
                && self.params["view"]
                    .as_str()
                    .is_some_and(|v| NAVIGATION_ALIASES.contains(&v)))
        {
            return Ok(self.params);
        }
        surface_bridge::validate_surface_action(self.action, self.params)
    }
}

pub(super) fn plain(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    ![
        "token=",
        "password=",
        "secret=",
        "api_key=",
        "apikey=",
        "authorization:",
        "bearer ",
    ]
    .iter()
    .any(|key| lower.contains(key))
}

fn valid_filters(action: &str, params: &Value) -> bool {
    let mut from = None;
    let mut to = None;
    let Some(fields) = params.as_object() else {
        return false;
    };
    for (field, value) in fields {
        let key = field.as_str();
        if matches!(key, "limit" | "offset") {
            let bound = if key == "limit" {
                1..=100
            } else {
                0..=MAX_OFFSET
            };
            if !value.as_u64().is_some_and(|n| bound.contains(&n)) {
                return false;
            }
            continue;
        }
        let Some(text) = value.as_str() else {
            return false;
        };
        let max_len = if key == "project" { 4096 } else { 256 };
        if text.is_empty()
            || text != text.trim()
            || text.encode_utf16().count() > max_len
            || text.chars().any(|c| c.is_ascii_control())
            || !plain(text)
        {
            return false;
        }
        let allowed = match key {
            "kind" if action == "query_library" => LIBRARY_KINDS,
            "kind" => COLLABORATION_KINDS,
            "target" => TARGETS,
            "surface" => SURFACES,
            "display" | "expected_display" => conversation::DISPLAYS,
            "from" | "to" => {
                let Some(time) = timestamp(text) else {
                    return false;
                };
                if key == "from" {
                    from = Some(time)
                } else {
                    to = Some(time)
                }
                continue;
            }
            _ => continue,
        };
        if !allowed.contains(&text) {
            return false;
        }
    }
    !matches!((from, to), (Some(start), Some(end)) if start >= end)
}

// Desktop accepts an ISO day or a zoned timestamp, down to minute precision.
// Compare instants at Date.parse's millisecond precision, including offsets.
fn timestamp(text: &str) -> Option<i64> {
    use chrono::{DateTime, NaiveDate};
    if !text.is_ascii()
        || text.as_bytes().get(4) != Some(&b'-')
        || text.as_bytes().get(7) != Some(&b'-')
    {
        return None;
    }
    if text.len() == 10 {
        return Some(
            NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .ok()?
                .and_hms_opt(0, 0, 0)?
                .and_utc()
                .timestamp_millis(),
        );
    }
    let (date, time) = text.split_once('T')?;
    if date.len() != 10 || time.as_bytes().get(2) != Some(&b':') {
        return None;
    }
    let zone = time.find(['Z', '+', '-'])?;
    let suffix = &time[zone..];
    if suffix != "Z" && (suffix.len() != 6 || suffix.as_bytes()[3] != b':') {
        return None;
    }
    let with_seconds;
    let input = if zone == 5 {
        with_seconds = format!("{date}T{}:00{suffix}", &time[..zone]);
        &with_seconds
    } else {
        text
    };
    let time = DateTime::parse_from_rfc3339(input).ok()?;
    (time.timestamp_subsec_millis() < 1000).then(|| time.timestamp_millis())
}
