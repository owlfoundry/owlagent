use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum ImportProduct {
    ClaudeCode,
    Cursor,
    Codex,
    Markdown,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ImportScope {
    User,
    Project,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ImportSubagents {
    pub product: ImportProduct,
    pub scope: ImportScope,
    pub project_id: Option<String>,
    #[serde(default)]
    pub inherit_runtime: bool,
    pub enroll_in: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ApplySubagentImport {
    pub source: ImportSubagents,
    pub preview_digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ImportedSubagent {
    pub id: String,
    pub target_digest: Option<String>,
    pub definition_digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubagentImportPreview {
    pub items: Vec<ImportedSubagent>,
    pub preview_digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct InstallContentPlugin {
    pub repository: String,
    #[serde(rename = "ref")]
    pub git_ref: Option<String>,
    pub plugin_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ContentPlugin {
    pub id: String,
    pub repository: String,
    pub commit: String,
    pub enabled: bool,
}
