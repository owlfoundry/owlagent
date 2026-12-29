//! Typed envelopes around SDK-owned items and provider-specific challenges.
use super::Project;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Default, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Selectors {
    #[serde(default)]
    pub default_model_id: Option<String>,
    #[serde(default)]
    pub default_environment_profile_id: Option<String>,
    #[serde(default)]
    pub agent_models: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub model_names: std::collections::BTreeMap<String, String>,
    pub projects: Vec<Project>,
    pub agents: Vec<String>,
    pub models: Vec<String>,
    pub mcp: Vec<String>,
    pub devices: Vec<String>,
    pub subscription_groups: Vec<String>,
    pub environment_profiles: Vec<String>,
    pub browsers: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub struct DisplayHead {
    pub run_id: String,
    pub run_ordinal: u64,
    pub watermark: u64,
    pub active_tail: Vec<Value>,
    pub sealed_page_digests: Vec<String>,
    #[serde(default)]
    pub items: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
pub struct DisplayWindow {
    pub context_percent: Option<u64>,
    pub runs: Vec<DisplayHead>,
    pub before: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub struct DisplayPage {
    pub page_index: usize,
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub digest_sha256: String,
    pub items: Vec<Value>,
    pub content_bindings: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
pub struct SteeringReceipt {
    pub input: Value,
    pub submission_id: String,
    pub mode: String,
    pub action: String,
    pub position: u64,
}

#[derive(Serialize, Deserialize)]
pub struct Account {
    pub account_id: String,
    pub provider: String,
    pub status: String,
}

#[derive(Serialize, Deserialize)]
pub struct Accounts {
    pub accounts: Vec<Account>,
    pub keys: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub struct LoginChallenge {
    pub session_id: String,
    pub expires_in: u64,
    pub authorization_url: Option<String>,
    pub user_code: Option<String>,
    pub verification_uri: Option<String>,
    pub verification_uri_complete: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct LoginStatus {
    pub status: String,
    pub account_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct EnvdStatus {
    pub running: bool,
    pub device_id: Option<String>,
    pub remote: Vec<String>,
}
