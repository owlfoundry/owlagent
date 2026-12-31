use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ThreadConfig {
    #[serde(default)]
    pub agent_runtime: AgentRuntime,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspace_roots: Vec<String>,
    pub default_model_id: Option<String>,
    pub environment_profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mount_alias: Option<String>,
    pub browser_bindings: Vec<String>,
    pub mcp_servers: Option<Vec<String>>,
    #[serde(default)]
    pub acp_options: BTreeMap<String, AcpOptionValue>,
    #[serde(default)]
    pub model_controls: crate::ModelControls,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AgentRuntime {
    #[default]
    Native,
    Acp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum AcpOptionValue {
    Select(String),
    Boolean(bool),
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MetadataPatch {
    pub expected_metadata_version: u64,
    pub title: Option<String>,
    pub archived: Option<bool>,
    pub starred: Option<bool>,
    pub pinned: Option<bool>,
}
#[derive(Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent clear operations on the wire"
)]
pub struct ConfigPatch {
    pub expected_config_version: u64,
    /// Move an independent root to a configured Project (standalone config PATCH only).
    pub project_id: Option<String>,
    #[serde(default)]
    pub clear_project: bool,
    /// Replace host-local workspace roots; an empty list clears the override.
    pub workspace_roots: Option<Vec<String>>,
    pub agent_id: Option<String>,
    pub default_model_id: Option<String>,
    pub environment_profile_id: Option<String>,
    pub default_mount_alias: Option<String>,
    #[serde(default)]
    pub clear_default_mount: bool,
    pub browser_bindings: Option<Vec<String>>,
    pub mcp_servers: Option<Vec<String>>,
    /// Clear the Thread override and resume inheriting the model.
    #[serde(default)]
    pub clear_default_model: bool,
    /// Clear the Thread override and resume inheriting MCP servers.
    #[serde(default)]
    pub clear_mcp_servers: bool,
    pub model_controls: Option<crate::ModelControls>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HeadFence {
    pub expected_cut_id: Option<String>,
    pub writer_epoch: u64,
    pub history_revision: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EditMessage {
    pub head: HeadFence,
    pub turn_key: String,
    pub expected_active_run_id: Option<String>,
    #[serde(flatten)]
    pub start: crate::StartRun,
}
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CompactThread {
    pub instruction: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "compact_cut"
    )]
    pub expected_cut_id: Option<Option<String>>,
    pub writer_epoch: Option<u64>,
}

#[expect(clippy::option_option, reason = "an explicit empty head is a fence")]
fn compact_cut<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(input).map(Some)
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(try_from = "ForkRequest")]
pub struct ForkThread {
    pub head: HeadFence,
    pub from_cut_id: Option<String>,
    pub workspace: Option<crate::SessionWorkspace>,
    pub system_prompt_append: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub acp_options: BTreeMap<String, AcpOptionValue>,
    pub acp_ancestry: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct ForkRequest {
    head: Option<HeadFence>,
    expected_cut_id: Option<String>,
    writer_epoch: Option<u64>,
    history_revision: Option<u64>,
    from_cut_id: Option<String>,
    workspace: Option<crate::SessionWorkspace>,
    system_prompt_append: Option<String>,
    #[serde(default)]
    acp_options: BTreeMap<String, AcpOptionValue>,
    acp_ancestry: Option<Vec<String>>,
}

impl TryFrom<ForkRequest> for ForkThread {
    type Error = &'static str;
    fn try_from(input: ForkRequest) -> Result<Self, Self::Error> {
        let head = match (input.head, input.writer_epoch) {
            (Some(head), None)
                if input.expected_cut_id.is_none() && input.history_revision.is_none() =>
            {
                head
            }
            (None, Some(writer_epoch)) => HeadFence {
                expected_cut_id: input.expected_cut_id,
                writer_epoch,
                history_revision: input.history_revision,
            },
            _ => return Err("supply exactly one head fence"),
        };
        Ok(Self {
            head,
            from_cut_id: input.from_cut_id,
            workspace: input.workspace,
            system_prompt_append: input.system_prompt_append,
            acp_options: input.acp_options,
            acp_ancestry: input.acp_ancestry,
        })
    }
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Lookup {
    pub thread_ids: Vec<String>,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ResolveCwd {
    pub cwd: String,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Source {
    pub content: String,
    pub digest: String,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PutSource {
    pub content: String,
    pub expected_source_digest: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Steer {
    pub submission_id: String,
    pub input_id: String,
    pub parts: Vec<Value>,
    pub mode: SteerMode,
    pub draft: Option<DraftCapture>,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SteerMode {
    BestEffortPreempt,
    Queued,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Approval {
    pub expected_cut_id: Option<String>,
    pub expected_approval_revision: u64,
    pub decision: Option<Decision>,
    pub entries: Option<Vec<ApprovalEntry>>,
    pub extend_seconds: Option<u32>,
}
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ApprovalEntry {
    pub request_id: String,
    pub decision: ApprovalChoice,
    pub edited_arguments: Option<Value>,
    pub deny_reason: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ApprovalChoice {
    Approve,
    Deny,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Approve,
    Deny,
    Cancel,
    Answer(Value),
    Batch(BTreeMap<String, bool>),
}
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DraftCapture {
    pub draft_id: String,
    pub update_base64: String,
    pub options_update_base64: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DraftTransfer {
    pub scope_key: String,
    pub draft_id: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DraftSummary {
    pub scope_key: String,
    pub thread_id: Option<String>,
    pub draft_id: String,
    pub unsent_since: String,
    #[serde(default)]
    pub preview_text: String,
    #[serde(default)]
    pub attachment_count: u8,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NewDraftMetadata {
    pub draft_id: String,
    pub preview_text: String,
    pub attachment_count: u8,
    pub unsent_since: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Prediction {
    pub continuation_id: String,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Attachment {
    pub attachment_id: String,
    pub size: usize,
    pub filename: Option<String>,
    pub media_type: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MessageAttachment {
    /// Unicode scalar offset in the displayed text, relative to this item.
    pub text_offset: usize,
    #[serde(flatten)]
    pub attachment: Attachment,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BrowserTakeover {
    pub expected_control_epoch: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BrowserHandback {
    pub expected_control_epoch: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(max_length = 4096))]
    pub note: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SandboxCheck {
    pub project_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ComputerClear {
    pub expected_cut_id: Option<String>,
    pub writer_epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ComputerCheckpoint {
    pub expected_cut_id: Option<String>,
    pub writer_epoch: u64,
    pub checkpoint: Value,
    pub display: Value,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct KeyInput {
    pub api_key: String,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Callback {
    pub url: String,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Login {
    pub flow: String,
    pub client_id: Option<String>,
    pub client_secret_ref: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ModelRequest {
    pub provider_id: Option<String>,
    #[serde(alias = "model_id")]
    pub model_spec: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AccountPatch {
    pub label: Option<String>,
    pub enabled: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillInfo {
    pub id: String,
    pub name: String,
    pub description: String,
    pub source: String,
    pub revision: String,
    pub shadowed_sources: Vec<String>,
}

/// An exact UTF-8 byte range in one original text part, including the dollar sign.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SkillMention {
    pub part: usize,
    pub start: usize,
    pub end: usize,
    pub id: String,
    pub source: String,
    pub revision: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateWorker {
    pub expected_metadata_version: i64,
    pub title: Option<String>,
    pub agent_id: Option<String>,
    pub model_id: Option<String>,
    pub prompt: Option<String>,
}
