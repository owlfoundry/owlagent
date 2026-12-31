use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CopilotSource {
    Native,
    CopilotCliFile,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CopilotSelection {
    pub source: CopilotSource,
    pub account_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CopilotAccountSource {
    pub source: CopilotSource,
    pub account_id: String,
    pub login: String,
    pub available: bool,
    /// Opaque confirmation token for explicit shared-file sign-out.
    pub file_revision: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CopilotSources {
    pub selection: Option<CopilotSelection>,
    pub accounts: Vec<CopilotAccountSource>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CopilotSharedSignOut {
    pub account_id: String,
    pub expected_file_revision: String,
    pub confirm: bool,
}
