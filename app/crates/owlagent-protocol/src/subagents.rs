use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubagentSource {
    Declared,
    Dynamic,
    Builtin,
    Markdown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubagentItem {
    pub execution_id: String,
    pub thread_id: String,
    pub run_id: String,
    pub status: String,
    pub source: SubagentSource,
    pub definition_digest: Option<String>,
    pub role_label: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubagentPage {
    pub items: Vec<SubagentItem>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestSubagentItem {
    pub thread_id: String,
    pub status: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestSubagentPage {
    pub items: Vec<GuestSubagentItem>,
    pub next_cursor: Option<String>,
}
