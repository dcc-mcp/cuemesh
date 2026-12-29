# Bot role template extension contract

CueMesh core owns the versioned template contract, registration/discovery via
the existing `HarnessKernel`, profile creation, permissions, and lifecycle —
not product-specific default roles or category lists. First-party apps and
third-party extensions register their own catalogs through the same contract
and existing harness plugin seam.

```json
{
  "contract": "cuemesh.bot-templates.v1",
  "provider": "acme.roles",
  "revision": 1,
  "categories": [
    {
      "id": "operations",
      "name": "Operations",
      "description": "Operational triage and review templates."
    }
  ],
  "templates": [
    {
      "id": "triage-helper",
      "category": "operations",
      "version": 1,
      "name": "Triage Helper",
      "description": "Summarize incoming items without modifying source data.",
      "instructions": "Inspect authorized inputs and deliver a concise summary. Never infer tool or write access from this role.",
      "capability_hints": ["Read-only inspection"],
      "example_task": "Summarize open items for review.",
      "expected_evidence": "Summary note"
    }
  ]
}
```

- `contract` must match `"cuemesh.bot-templates.v1"` exactly. Unknown or older
  versions are rejected without fallback.
- Mount the JSON object as the `config` of a plugin in the existing
  `HarnessKernel` with `id` equal to `provider`. Do not create a separate
  manifest registry.
- `categories` and `templates` are strictly informational. Unknown fields
  (including permission, skill, MCP, channel, or credential keys) are rejected
  by `cuemesh_core::bot_template_contract::BotTemplateCatalog::parse`.
- `list_bot_runtimes` returns `template_catalog` aggregated from enabled,
  policy-permitted `HarnessKernel` providers. An empty registry is valid and
  returns empty `catalogs`, `categories`, and `templates` arrays.
- `create_bot` accepts optional `profession_id` and `template_provider`.
  When multiple providers define the same template ID, callers must supply
  `template_provider` explicitly. Creating a Bot copies `description` and
  `instructions` onto the saved profile and records `template_provider` and
  `template_version` provenance; it never grants tools, skills, channels, or
  elevated permissions, and never starts a run.
- Disabling, updating, or unmounting a catalog plugin affects future discovery
  and creation only. Previously persisted Bot profiles remain independent and
  retain their copied instructions, tags, and restricted capabilities.
- Operator policy (`tool_providers.<provider>`) controls read discovery and
  write creation independently of the catalog itself.
