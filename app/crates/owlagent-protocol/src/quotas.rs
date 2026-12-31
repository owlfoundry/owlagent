use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum QuotaSource {
    Codex,
    Copilot,
    Antigravity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum QuotaStatus {
    Available,
    Stale,
    Unavailable,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct QuotaBucket {
    pub name: String,
    pub remaining_fraction: Option<f64>,
    pub reset_at: Option<String>,
    pub entitlement: Option<f64>,
    pub remaining: Option<f64>,
    pub unlimited: Option<bool>,
    pub overage_permitted: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct QuotaSnapshot {
    pub plan: Option<String>,
    pub buckets: Vec<QuotaBucket>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct QuotaEntry {
    pub source: QuotaSource,
    pub account_id: Option<String>,
    pub agent_id: Option<String>,
    pub status: QuotaStatus,
    /// Unix seconds. An unsuccessful check updates `checked_at`, not `observed_at`.
    pub checked_at: Option<i64>,
    pub observed_at: Option<i64>,
    pub snapshot: Option<QuotaSnapshot>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct QuotaList {
    pub items: Vec<QuotaEntry>,
}
