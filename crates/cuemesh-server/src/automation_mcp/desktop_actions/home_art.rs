//! Desktop owns the local day and the window's current scene. The agent
//! can only arrange a fixed vocabulary of decorative elements.
use super::{contract::Fields, Value};
use chrono::NaiveDate;

pub(super) const ACTION: &str = "compose_home_art";
pub(super) const DESIGN: &[&str] = &["date", "scene", "palette", "layout", "accents"];
pub(super) const OPERATIONS: &[Fields] = &[
    Fields::new("inspect", &[], &[]),
    Fields::new("compose", DESIGN, &[]),
];
pub(super) const SCENES: &[&str] = &[
    "winter",
    "lunar",
    "cinema",
    "sky",
    "design",
    "sound",
    "computing",
    "studio",
];
pub(super) const PALETTES: &[&str] = &["ice", "jade", "ochre", "vermilion"];
pub(super) const LAYOUTS: &[&str] = &["arc", "pair", "cascade"];
pub(super) const ACCENTS: &[&str] = &[
    "crystal", "lantern", "blossom", "star", "leaf", "cloud", "orbit", "ribbon", "frame",
];
pub(super) const MAX_ACCENTS: usize = 3;

fn valid_design(value: &Value) -> bool {
    let Some(date) = value["date"].as_str() else {
        return false;
    };
    let Some(accents) = value["accents"].as_array() else {
        return false;
    };
    date.len() == 10
        && !date.starts_with("0000")
        && NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok_and(|day| day.to_string() == date)
        && [
            ("scene", SCENES),
            ("palette", PALETTES),
            ("layout", LAYOUTS),
        ]
        .into_iter()
        .all(|(key, allowed)| value[key].as_str().is_some_and(|s| allowed.contains(&s)))
        && (1..=MAX_ACCENTS).contains(&accents.len())
        && accents.iter().enumerate().all(|(i, accent)| {
            accent.as_str().is_some_and(|s| ACCENTS.contains(&s)) && !accents[..i].contains(accent)
        })
}

pub(super) fn validate(params: &Value) -> bool {
    OPERATIONS.iter().any(|op| {
        params["operation"] == op.id
            && op.accepts(params, "operation")
            && (op.id == "inspect" || valid_design(params))
    })
}

/// Check the original receipt before general redaction can hide an extra field.
pub(super) fn confirms(params: &Value, result: &Value) -> bool {
    result
        .as_object()
        .is_some_and(|fields| fields.len() == DESIGN.len() + 2)
        && result["status"] == "ok"
        && result["authored"].is_boolean()
        && valid_design(result)
        && (params["operation"] == "inspect"
            || (result["authored"] == true && DESIGN.iter().all(|&key| params[key] == result[key])))
}
