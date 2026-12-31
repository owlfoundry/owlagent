use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MemoryScope {
    pub scope: String,
    pub observation_thread_id: Option<String>,
    pub last_outcome: Option<String>,
    pub last_run_id: Option<String>,
    pub next_attempt_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MemoryFile {
    pub path: String,
    pub version: String,
    pub size: u64,
    pub description: Option<String>,
    pub text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MemoryRevision {
    pub seq: i64,
    pub path: String,
    pub version: Option<String>,
    pub prior_version: Option<String>,
    pub content: Option<String>,
    pub operation: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MemoryRevisionPage {
    pub items: Vec<MemoryRevision>,
    pub next_cursor: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MemoryWrite {
    pub path: String,
    /// An omitted or null version requires that the file does not exist.
    pub expected_version: Option<String>,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MemoryRestore {
    pub path: String,
    pub revision: i64,
    pub expected_version: Option<String>,
}
