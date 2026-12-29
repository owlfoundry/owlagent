use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpTrust {
    Global,
    Trusted,
    Untrusted,
    UntrustedChanged,
    Shadowed,
}

#[derive(Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpTransportKind {
    Stdio,
    Http,
}

#[derive(Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpHealth {
    Unknown,
    Ready,
    Unavailable,
}

#[derive(Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpOAuthStatus {
    NotConfigured,
    LoginRequired,
    Authorized,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct McpOAuthLogin {
    pub flow: String,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct McpServer {
    pub id: String,
    pub name: Option<String>,
    pub transport: McpTransportKind,
    pub trust: McpTrust,
    pub config_sha256: String,
    pub protocol_version: Option<String>,
    pub health: McpHealth,
    pub oauth: McpOAuthStatus,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct McpProbe {
    pub ok: bool,
    pub protocol_version: Option<String>,
    pub tools: Vec<String>,
    pub skills_supported: bool,
    pub tasks_supported: bool,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct McpTrustRequest {
    pub expected_sha256: String,
}

#[derive(Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InteractionAction {
    Accept,
    Decline,
    Cancel,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionResponse {
    pub action: InteractionAction,
    pub content: Option<serde_json::Value>,
}
