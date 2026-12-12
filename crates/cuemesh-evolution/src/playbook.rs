use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

const MAX_RULES: usize = 32;

/// A literal secondary search term or a catalog ID, never executable text.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    pub trigger: String,
    pub alternative: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
pub enum Edit {
    Add {
        id: String,
        trigger: String,
        alternative: String,
    },
    Replace {
        id: String,
        trigger: String,
        alternative: String,
    },
    Remove {
        id: String,
    },
}

impl Edit {
    pub fn id(&self) -> &str {
        match self {
            Self::Add { id, .. } | Self::Replace { id, .. } | Self::Remove { id } => id,
        }
    }

    pub fn terms(&self) -> Option<(&str, &str)> {
        match self {
            Self::Add {
                trigger,
                alternative,
                ..
            }
            | Self::Replace {
                trigger,
                alternative,
                ..
            } => Some((trigger, alternative)),
            Self::Remove { .. } => None,
        }
    }
}

#[derive(Debug, Error)]
#[error("invalid, duplicate or conflicting vocabulary edit")]
pub struct InvalidEdit;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<Rule>")]
pub struct Playbook(Vec<Rule>);

impl TryFrom<Vec<Rule>> for Playbook {
    type Error = InvalidEdit;

    fn try_from(rules: Vec<Rule>) -> Result<Self, Self::Error> {
        let edits = rules
            .into_iter()
            .map(
                |Rule {
                     id,
                     trigger,
                     alternative,
                 }| Edit::Add {
                    id,
                    trigger,
                    alternative,
                },
            )
            .collect::<Vec<_>>();
        Self::default().apply(&edits)
    }
}

impl Playbook {
    pub fn rules(&self) -> &[Rule] {
        &self.0
    }

    pub fn apply(&self, changes: &[Edit]) -> Result<Self, InvalidEdit> {
        let mut rules = self.0.clone();
        let mut touched = BTreeSet::new();
        for edit in changes {
            let id = edit.id();
            if !touched.insert(id)
                || id.is_empty()
                || id.len() > 48
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(InvalidEdit);
            }
            let previous = rules.iter().position(|r| r.id == id);
            if matches!(edit, Edit::Add { .. }) != previous.is_none() {
                return Err(InvalidEdit);
            }
            if let Some(index) = previous {
                rules.remove(index);
            }
            if let Some((trigger, alternative)) = edit.terms() {
                let trigger = phrase(trigger)?;
                let alternative = if !alternative.is_empty()
                    && alternative.len() <= 96
                    && alternative.starts_with(|c: char| c.is_ascii_alphabetic())
                    && alternative
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                {
                    alternative.to_owned()
                } else {
                    phrase(alternative)?
                };
                if trigger == alternative.to_lowercase() {
                    return Err(InvalidEdit);
                }
                rules.push(Rule {
                    id: id.into(),
                    trigger,
                    alternative,
                });
            }
        }
        rules.sort_by(|a, b| a.id.cmp(&b.id));
        if rules.len() > MAX_RULES
            || rules
                .iter()
                .map(|r| &r.trigger)
                .collect::<BTreeSet<_>>()
                .len()
                != rules.len()
        {
            return Err(InvalidEdit);
        }
        Ok(Self(rules))
    }

    /// Longest phrase first, stable ID as tie breaker. Never expand identifiers
    /// or recursively feed the alternative back through the playbook.
    pub fn alternative(&self, query: &str) -> Option<&str> {
        if self.0.is_empty()
            || query.chars().any(char::is_numeric)
            || query.contains(['_', '/', '\\', '@', ':'])
        {
            return None;
        }
        let query = query.to_lowercase();
        self.0
            .iter()
            .filter(|rule| matches_phrase(&query, &rule.trigger))
            .max_by_key(|rule| rule.trigger.chars().count())
            .map(|rule| rule.alternative.as_str())
    }
}

fn phrase(text: &str) -> Result<String, InvalidEdit> {
    let value = text.to_lowercase();
    if value.trim() != value
        || value.len() > 96
        || value.chars().count() < 2
        || value.contains("  ")
        || value.split_whitespace().count() > 8
        || !value.chars().all(|c| c.is_alphabetic() || c == ' ')
    {
        return Err(InvalidEdit);
    }
    Ok(value)
}

fn matches_phrase(query: &str, phrase: &str) -> bool {
    let ascii = |b: Option<&u8>| b.is_some_and(u8::is_ascii_alphabetic);
    query.match_indices(phrase).any(|(pos, _)| {
        !(ascii(phrase.as_bytes().first()) && ascii(query.as_bytes()[..pos].last())
            || ascii(phrase.as_bytes().last()) && ascii(query.as_bytes().get(pos + phrase.len())))
    })
}

/// Propose a phrase only from user-provided search corrections. Prefer a
/// unique longest match across every wording, including whole ASCII words.
pub fn shared_phrase(queries: &[&str]) -> Option<String> {
    if !(2..=96).contains(&queries.len()) || queries.iter().any(|q| q.len() > 256) {
        return None;
    }
    let normalized: BTreeSet<_> = queries.iter().map(|q| q.trim().to_lowercase()).collect();
    if normalized.len() < 2 {
        return None;
    }
    let shortest = normalized.iter().min_by_key(|s| s.len())?;
    let mut boundaries: Vec<_> = shortest.char_indices().map(|(i, _)| i).collect();
    boundaries.push(shortest.len());
    for length in (2..boundaries.len().min(97)).rev() {
        let mut matches = BTreeSet::new();
        for pair in boundaries.windows(length + 1) {
            let term = &shortest[pair[0]..pair[length]];
            if phrase(term).is_ok() && normalized.iter().all(|s| matches_phrase(s, term)) {
                matches.insert(term);
            }
        }
        if !matches.is_empty() {
            return (matches.len() == 1).then(|| matches.first().unwrap().to_string());
        }
    }
    None
}
