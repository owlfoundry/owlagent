use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use utoipa::ToSchema;

#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct ThreadConfig {
    #[serde(default)]
    pub agent_runtime: AgentRuntime,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspace_roots: Vec<String>,
    pub default_model_id: Option<String>,
    pub environment_profile_id: String,
    pub browser_bindings: Vec<String>,
    pub mcp_servers: Option<Vec<String>>,
    #[serde(default)]
    pub acp_options: BTreeMap<String, AcpOptionValue>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentRuntime {
    #[default]
    Native,
    Acp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum AcpOptionValue {
    Select(String),
    Boolean(bool),
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct MetadataPatch {
    pub expected_metadata_version: u64,
    pub title: Option<String>,
    pub archived: Option<bool>,
    pub starred: Option<bool>,
    pub pinned: Option<bool>,
}
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ConfigPatch {
    pub expected_config_version: u64,
    pub agent_id: Option<String>,
    pub default_model_id: Option<String>,
    pub environment_profile_id: Option<String>,
    pub browser_bindings: Option<Vec<String>>,
    pub mcp_servers: Option<Vec<String>>,
    /// Clear the Thread override and resume inheriting the model.
    #[serde(default)]
    pub clear_default_model: bool,
    /// Clear the Thread override and resume inheriting MCP servers.
    #[serde(default)]
    pub clear_mcp_servers: bool,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct HeadFence {
    pub expected_cut_id: Option<String>,
    pub writer_epoch: u64,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ForkThread {
    #[serde(flatten)]
    pub head: HeadFence,
    pub workspace: Option<crate::SessionWorkspace>,
    pub system_prompt_append: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub acp_options: std::collections::BTreeMap<String, crate::AcpOptionValue>,
    pub acp_ancestry: Option<Vec<String>>,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Lookup {
    pub thread_ids: Vec<String>,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ResolveCwd {
    pub cwd: String,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Source {
    pub content: String,
    pub digest: String,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct PutSource {
    pub content: String,
    pub expected_source_digest: Option<String>,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Steer {
    pub submission_id: String,
    pub input_id: String,
    pub parts: Vec<Value>,
    pub mode: SteerMode,
    pub draft: Option<DraftCapture>,
}
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SteerMode {
    BestEffortPreempt,
    Queued,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Approval {
    pub expected_cut_id: Option<String>,
    pub expected_approval_revision: u64,
    pub decision: Decision,
}
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Approve,
    Deny,
    Cancel,
    Answer(Value),
    Batch(BTreeMap<String, bool>),
}
#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DraftCapture {
    pub draft_id: String,
    pub update_base64: String,
    pub options_update_base64: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DraftTransfer {
    pub scope_key: String,
    pub draft_id: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct DraftSummary {
    pub scope_key: String,
    pub thread_id: Option<String>,
    pub draft_id: String,
    pub unsent_since: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct NewDraftMetadata {
    pub draft_id: String,
    pub preview_text: String,
    pub attachment_count: u8,
    pub unsent_since: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Prediction {
    pub continuation_id: String,
    pub text: String,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct Attachment {
    pub attachment_id: String,
    pub size: usize,
    pub filename: Option<String>,
    pub media_type: Option<String>,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ComputerCheckpoint {
    pub expected_cut_id: Option<String>,
    pub writer_epoch: u64,
    pub checkpoint: Value,
    pub display: Value,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct KeyInput {
    pub api_key: String,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Callback {
    pub url: String,
}
#[derive(Serialize, Deserialize, ToSchema)]
pub struct Login {
    pub flow: String,
    pub client_id: Option<String>,
    pub client_secret_ref: Option<String>,
}
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ModelRequest {
    pub provider_id: Option<String>,
    #[serde(alias = "model_id")]
    pub model_spec: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountPatch {
    pub label: Option<String>,
    pub enabled: Option<bool>,
}
