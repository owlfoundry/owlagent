use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpAppCallKey {
    pub response_id: String,
    pub ordinal: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpAppReference {
    pub app_id: String,
    pub run_id: String,
    pub server_id: String,
    pub tool_name: String,
    pub created_at: String,
    pub call_key: McpAppCallKey,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpAppList {
    pub enabled: bool,
    pub apps: Vec<McpAppReference>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpTrust {
    Global,
    Trusted,
    Untrusted,
    UntrustedChanged,
    Shadowed,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpTransportKind {
    Stdio,
    Http,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpHealth {
    Unknown,
    Ready,
    Unavailable,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpOAuthStatus {
    NotConfigured,
    LoginRequired,
    Authorized,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct McpOAuthLogin {
    pub flow: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum McpPreview {
    Stdio {
        project_root: String,
        command: String,
        args: Vec<String>,
        cwd: String,
    },
    Http {
        project_root: String,
        url: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpServer {
    pub id: String,
    pub name: Option<String>,
    pub transport: McpTransportKind,
    pub trust: McpTrust,
    pub config_sha256: String,
    /// Project declaration preview. Environment variables and headers are omitted.
    pub preview: Option<McpPreview>,
    pub protocol_version: Option<String>,
    pub health: McpHealth,
    pub oauth: McpOAuthStatus,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpProbe {
    pub ok: bool,
    pub protocol_version: Option<String>,
    pub tools: Vec<String>,
    pub skills_supported: bool,
    pub tasks_supported: bool,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct McpTrustRequest {
    pub expected_sha256: String,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InteractionAction {
    Accept,
    Decline,
    Cancel,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct InteractionResponse {
    pub action: InteractionAction,
    pub content: Option<serde_json::Value>,
}
