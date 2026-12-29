//! Product-neutral Bot role template catalog contract at the extension boundary.
//! A template supplies informational role guidance only; it never grants MCP
//! servers, skills, channels, elevated permissions, or runtime execution.

use cuemesh_manifest::profile::validate_plugin_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use thiserror::Error;

pub const BOT_TEMPLATE_CONTRACT_V1: &str = "cuemesh.bot-templates.v1";
pub const MAX_BOT_TEMPLATE_CATEGORIES: usize = 32;
pub const MAX_BOT_TEMPLATES: usize = 64;
pub const MAX_BOT_TEMPLATE_ID_BYTES: usize = 128;
pub const MAX_BOT_TEMPLATE_INSTRUCTIONS_BYTES: usize = 16_384;
pub const MAX_BOT_TEMPLATE_HINTS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotTemplateCategory {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_zh: Option<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description_zh: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotTemplateDescriptor {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub version: u32,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_zh: Option<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description_zh: Option<String>,
    pub instructions: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capability_hints: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub example_task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_evidence: Option<String>,
}

/// Deserialize an extension-supplied Bot template catalog once at the boundary.
/// A parsed catalog is structurally valid, not authorized or bound to any Bot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BotTemplateCatalog {
    provider: String,
    revision: u64,
    categories: Vec<BotTemplateCategory>,
    templates: Vec<BotTemplateDescriptor>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BotTemplateCatalogEnvelope {
    #[serde(rename = "contract")]
    _contract: String,
    provider: String,
    revision: u64,
    #[serde(default)]
    categories: Vec<BotTemplateCategory>,
    #[serde(default)]
    templates: Vec<BotTemplateDescriptor>,
}

#[derive(Debug, Error)]
pub enum BotTemplateCatalogError {
    #[error("invalid bot template catalog: {0}")]
    Invalid(#[from] serde_json::Error),
    #[error("incompatible bot template contract: {0}")]
    Incompatible(String),
    #[error("invalid provider identifier or catalog revision")]
    InvalidProvider,
    #[error("too many categories (max {MAX_BOT_TEMPLATE_CATEGORIES})")]
    TooManyCategories,
    #[error("too many templates (max {MAX_BOT_TEMPLATES})")]
    TooManyTemplates,
    #[error("invalid or duplicate category identifier: {0}")]
    InvalidCategory(String),
    #[error("invalid, duplicate, or oversized template definition: {0}")]
    InvalidTemplate(String),
}

fn non_empty(value: &str) -> bool {
    !value.trim().is_empty()
}

impl BotTemplateCatalog {
    pub fn parse(value: Value) -> Result<Self, BotTemplateCatalogError> {
        if let Some(contract) = value.get("contract").and_then(Value::as_str) {
            if contract != BOT_TEMPLATE_CONTRACT_V1 {
                return Err(BotTemplateCatalogError::Incompatible(contract.into()));
            }
        }
        let envelope: BotTemplateCatalogEnvelope = serde_json::from_value(value)?;
        if validate_plugin_id(&envelope.provider).is_err() || envelope.revision == 0 {
            return Err(BotTemplateCatalogError::InvalidProvider);
        }
        if envelope.categories.len() > MAX_BOT_TEMPLATE_CATEGORIES {
            return Err(BotTemplateCatalogError::TooManyCategories);
        }
        if envelope.templates.len() > MAX_BOT_TEMPLATES {
            return Err(BotTemplateCatalogError::TooManyTemplates);
        }
        let mut category_ids = BTreeSet::new();
        for category in &envelope.categories {
            if category.id.len() > MAX_BOT_TEMPLATE_ID_BYTES
                || validate_plugin_id(&category.id).is_err()
                || !category_ids.insert(category.id.as_str())
                || !non_empty(&category.name)
                || !non_empty(&category.description)
            {
                return Err(BotTemplateCatalogError::InvalidCategory(
                    category.id.clone(),
                ));
            }
        }
        let mut template_ids = BTreeSet::new();
        for template in &envelope.templates {
            if template.id.len() > MAX_BOT_TEMPLATE_ID_BYTES
                || validate_plugin_id(&template.id).is_err()
                || !template_ids.insert(template.id.as_str())
                || template.version == 0
                || !non_empty(&template.name)
                || !non_empty(&template.description)
                || !non_empty(&template.instructions)
                || template.instructions.len() > MAX_BOT_TEMPLATE_INSTRUCTIONS_BYTES
                || template.capability_hints.len() > MAX_BOT_TEMPLATE_HINTS
                || template
                    .capability_hints
                    .iter()
                    .any(|hint| !non_empty(hint))
            {
                return Err(BotTemplateCatalogError::InvalidTemplate(
                    template.id.clone(),
                ));
            }
            if let Some(category) = template.category.as_deref() {
                if !category_ids.contains(category) {
                    return Err(BotTemplateCatalogError::InvalidTemplate(
                        template.id.clone(),
                    ));
                }
            }
        }
        Ok(Self {
            provider: envelope.provider,
            revision: envelope.revision,
            categories: envelope.categories,
            templates: envelope.templates,
        })
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn categories(&self) -> &[BotTemplateCategory] {
        &self.categories
    }

    pub fn templates(&self) -> &[BotTemplateDescriptor] {
        &self.templates
    }

    pub fn template(&self, id: &str) -> Option<&BotTemplateDescriptor> {
        self.templates.iter().find(|template| template.id == id)
    }

    pub fn into_wire(self) -> Value {
        serde_json::json!({
            "contract": BOT_TEMPLATE_CONTRACT_V1,
            "provider": self.provider,
            "revision": self.revision,
            "categories": self.categories,
            "templates": self.templates,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample(provider: &str, category: &str, template: &str) -> Value {
        json!({
            "contract": BOT_TEMPLATE_CONTRACT_V1,
            "provider": provider,
            "revision": 1,
            "categories": [{
                "id": category,
                "name": "Operations",
                "description": "Operational review guidance."
            }],
            "templates": [{
                "id": template,
                "category": category,
                "version": 1,
                "name": "Triage Helper",
                "description": "Summarize incoming items.",
                "instructions": "Summarize items without modifying source data.",
                "capability_hints": ["Read-only inspection"],
                "example_task": "Summarize open items.",
                "expected_evidence": "Summary note"
            }]
        })
    }

    #[test]
    fn parses_arbitrary_non_product_catalog_and_round_trips() {
        let value = sample("acme.ops", "ops", "triage");
        let parsed = BotTemplateCatalog::parse(value.clone()).unwrap();
        assert_eq!(parsed.provider(), "acme.ops");
        assert_eq!(parsed.revision(), 1);
        assert!(parsed.template("triage").is_some());
        assert_eq!(parsed.into_wire(), value);
    }

    #[test]
    fn documented_example_is_a_valid_contract_fixture() {
        let doc = include_str!("../../../docs/extension-bot-template-contract.md");
        let wire = doc
            .split_once("```json\n")
            .unwrap()
            .1
            .split_once("\n```")
            .unwrap()
            .0;
        let wire: Value = serde_json::from_str(wire).unwrap();
        let parsed = BotTemplateCatalog::parse(wire.clone()).unwrap();
        assert!(parsed.template("triage-helper").is_some());
        assert_eq!(parsed.into_wire(), wire);
    }

    #[test]
    fn refuses_incompatible_contract_and_injected_grants() {
        let mut old = sample("acme.ops", "ops", "triage");
        old["contract"] = json!("cuemesh.bot-templates.v0");
        assert!(matches!(
            BotTemplateCatalog::parse(old),
            Err(BotTemplateCatalogError::Incompatible(_))
        ));
        let mut forged = sample("acme.ops", "ops", "triage");
        forged["templates"][0]["skills"] = json!(["admin"]);
        assert!(matches!(
            BotTemplateCatalog::parse(forged),
            Err(BotTemplateCatalogError::Invalid(_))
        ));
    }

    #[test]
    fn rejects_unknown_category_duplicate_ids_and_zero_revision() {
        let mut missing_category = sample("acme.ops", "ops", "triage");
        missing_category["templates"][0]["category"] = json!("missing");
        assert!(matches!(
            BotTemplateCatalog::parse(missing_category),
            Err(BotTemplateCatalogError::InvalidTemplate(_))
        ));
        let mut duplicate = sample("acme.ops", "ops", "triage");
        let first = duplicate["templates"][0].clone();
        duplicate["templates"].as_array_mut().unwrap().push(first);
        assert!(matches!(
            BotTemplateCatalog::parse(duplicate),
            Err(BotTemplateCatalogError::InvalidTemplate(_))
        ));
        let mut zero_rev = sample("acme.ops", "ops", "triage");
        zero_rev["revision"] = json!(0);
        assert!(matches!(
            BotTemplateCatalog::parse(zero_rev),
            Err(BotTemplateCatalogError::InvalidProvider)
        ));
    }
}
