use crate::AcpOptionValue;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AcpPreset {
    Antigravity,
    ClaudeCode,
    Codex,
    GeminiCli,
    GithubCopilot,
    Opencode,
    Goose,
    KimiCli,
    Custom,
}

impl AcpPreset {
    pub const ALL: [Self; 9] = [
        Self::Antigravity,
        Self::ClaudeCode,
        Self::Codex,
        Self::GeminiCli,
        Self::GithubCopilot,
        Self::Opencode,
        Self::Goose,
        Self::KimiCli,
        Self::Custom,
    ];
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AcpPresetStatus {
    pub preset: AcpPreset,
    pub installed: bool,
    pub detected_path: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AcpAuthMethod {
    pub id: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AcpProbe {
    pub available: bool,
    pub config_options: Vec<Value>,
    pub auth_methods: Vec<AcpAuthMethod>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AcpOptions {
    pub config_version: u64,
    pub overrides: BTreeMap<String, AcpOptionValue>,
    pub config_options: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AcpOptionsUpdate {
    pub expected_config_version: u64,
    pub options: BTreeMap<String, AcpOptionValue>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AcpSessionSetup {
    pub expected_config_version: u64,
    pub config_patch: Option<crate::ConfigPatch>,
    pub workspace_roots: Vec<String>,
    pub system_prompt_append: Option<String>,
    pub acp_ancestry: Option<Vec<String>>,
    #[serde(default)]
    pub options: BTreeMap<String, AcpOptionValue>,
}
