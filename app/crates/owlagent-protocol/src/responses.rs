//! Typed envelopes around SDK-owned items and provider-specific challenges.
use super::{AgentRuntime, McpServer, Project};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ModelAuthStatus {
    Authenticated,
    Unauthenticated,
    Unknown,
}

#[derive(Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Selectors {
    #[serde(default)]
    pub default_model_id: Option<String>,
    #[serde(default)]
    pub default_agent_id: Option<String>,
    #[serde(default)]
    pub default_environment_profile_id: Option<String>,
    pub projects: Vec<Project>,
    pub agents: Vec<AgentSummary>,
    pub providers: Vec<ProviderSummary>,
    pub model_presets: Vec<ModelPresetSummary>,
    pub mcp_servers: Vec<McpServer>,
    pub dictation_incremental: bool,
    pub devices: Vec<String>,
    pub environment_profiles: Vec<String>,
    pub browsers: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AgentSummary {
    pub id: String,
    pub name: String,
    pub runtime: AgentRuntime,
    pub default_model: Option<String>,
    pub preset: Option<super::AcpPreset>,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProviderSummary {
    pub id: String,
    pub ready: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelPresetSummary {
    pub id: String,
    pub name: String,
    pub route: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelDiscovery {
    pub models: Vec<DiscoveredModel>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DiscoveredModel {
    pub id: String,
    pub display_name: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DisplayHead {
    pub run_id: String,
    pub history_revision: u64,
    pub run_ordinal: u64,
    pub watermark: u64,
    pub active_tail: Vec<Value>,
    pub sealed_page_digests: Vec<String>,
    #[serde(default)]
    pub items: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TurnAnchor {
    pub run_id: String,
    pub ordinal: u64,
    pub input_excerpt: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DisplayWindow {
    #[serde(default)]
    pub history_revision: u64,
    #[serde(default)]
    pub turns: Vec<TurnAnchor>,
    pub context_percent: Option<u64>,
    pub runs: Vec<DisplayHead>,
    pub before: Option<u64>,
}

/// A display position is valid only in the history generation that produced it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct DisplayCursor {
    pub before: u64,
    pub history_revision: u64,
}

impl DisplayWindow {
    #[must_use]
    pub fn cursor(&self) -> Option<DisplayCursor> {
        self.before.map(|before| DisplayCursor {
            before,
            history_revision: self.history_revision,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DisplayPage {
    pub page_index: usize,
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub digest_sha256: String,
    pub items: Vec<Value>,
    pub content_bindings: Vec<Value>,
}

/// Native admission and ACP wire acknowledgment carry different evidence.
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum SteeringReceipt {
    Native {
        input: Value,
        submission_id: String,
        mode: String,
        action: String,
        position: u64,
    },
    Acp {
        submission_id: String,
        /// Peer acknowledgment, or a local `accepted: false` for a refusal before dispatch.
        acp_acknowledgement: Value,
    },
}

/// Classifies receipt evidence for transcript and composer updates. Only acceptance consumes input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SteeringOutcome {
    Accepted,
    Rejected,
    Uncertain,
}

impl SteeringReceipt {
    #[must_use]
    pub fn outcome(&self) -> SteeringOutcome {
        let Self::Acp {
            acp_acknowledgement: ack,
            ..
        } = self
        else {
            return SteeringOutcome::Accepted;
        };
        match ack
            .get("outcome")
            .or_else(|| ack.get("status"))
            .and_then(Value::as_str)
        {
            Some("injected") => SteeringOutcome::Accepted,
            Some("promptRequired") => SteeringOutcome::Rejected,
            None if ack["accepted"] == true => SteeringOutcome::Accepted,
            None if ack["accepted"] == false => SteeringOutcome::Rejected,
            _ => SteeringOutcome::Uncertain,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionKind {
    Codex,
    Chatgpt,
    Copilot,
    Grok,
    GoogleAiPlan,
}

impl SubscriptionKind {
    #[must_use]
    pub const fn storage_kind(self) -> &'static str {
        match self {
            Self::Codex => "codex_subscription",
            Self::Chatgpt => "chatgpt_subscription",
            Self::Copilot => "copilot_subscription",
            Self::Grok => "grok_subscription",
            Self::GoogleAiPlan => "google_ai_plan",
        }
    }

    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "codex" | "codex_subscription" => Self::Codex,
            "chatgpt" | "chatgpt_subscription" => Self::Chatgpt,
            "copilot" | "copilot_subscription" => Self::Copilot,
            "grok" | "grok_subscription" => Self::Grok,
            "google_ai_plan" => Self::GoogleAiPlan,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AccountOrigin {
    #[default]
    Native,
    ImportedCli,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AccountHealth {
    Healthy,
    Cooldown,
    ReauthRequired,
    Disabled,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Account {
    pub account_id: String,
    pub provider: SubscriptionKind,
    pub subject: String,
    pub label: String,
    pub enabled: bool,
    pub source: AccountOrigin,
    pub health: AccountHealth,
    pub cooldown_until: Option<String>,
    pub login_revision: u64,
    pub updated_at: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Accounts {
    pub accounts: Vec<Account>,
    pub keys: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LoginChallenge {
    pub session_id: String,
    pub expires_in: u64,
    pub authorization_url: Option<String>,
    pub user_code: Option<String>,
    pub verification_uri: Option<String>,
    pub verification_uri_complete: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LoginStatus {
    pub status: String,
    pub account_id: Option<String>,
    pub mcp_server_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EnvdStatus {
    pub running: bool,
    pub device_id: Option<String>,
    pub remote: Vec<String>,
    #[serde(default)]
    pub installed: bool,
    pub installed_version: Option<String>,
    #[serde(default)]
    pub required_version: String,
    #[serde(default)]
    pub binary_source: EnvdBinarySource,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum EnvdBinarySource {
    #[default]
    Managed,
    Configured,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BranchPoints {
    pub head: crate::HeadFence,
    pub points: Vec<BranchPoint>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BranchPoint {
    pub turn_key: String,
    pub input_run_id: String,
    pub parent_cut_id: Option<String>,
    pub from_cut_id: Option<String>,
    pub editable: bool,
    pub forkable: bool,
    pub reason: Option<String>,
    pub authored_parts: Vec<Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ThreadContext {
    pub as_of_run: Option<String>,
    pub as_of_cut: Option<String>,
    pub method: Option<String>,
    pub input_tokens: Option<u64>,
    pub context_limit: Option<u64>,
    pub remaining_tokens: Option<u64>,
    pub groups: Vec<ContextGroupUsage>,
    pub unmeasured_media: Vec<String>,
    pub stale: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ContextGroupUsage {
    pub key: String,
    pub characters: u64,
    pub visible_reasoning_characters: Option<u64>,
    pub items: BTreeMap<String, Value>,
    pub omitted_items: u32,
    pub unmeasured_media: BTreeMap<String, u64>,
}
