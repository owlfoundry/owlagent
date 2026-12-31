use serde::{Deserialize, Serialize};

/// Account-wide update authority. A single record fences the executable and the owner data root.
pub const UPDATE_AUTHORITY_DIR: &str = ".owlagent/update-authority";

#[derive(Serialize, Deserialize)]
pub struct ActiveUpdate {
    pub txn: String,
    pub root: std::path::PathBuf,
    pub exe: std::path::PathBuf,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum UpdateSource {
    #[default]
    Auto,
    Mirror,
    Github,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UpdateSelection {
    #[serde(default)]
    pub source: UpdateSource,
    pub version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StartUpdate {
    pub expected_instance_id: String,
    pub confirm: bool,
    #[serde(flatten)]
    pub selection: UpdateSelection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UpdateCheck {
    pub installed_version: String,
    pub version: String,
    pub source: UpdateSource,
    pub available: bool,
    pub check_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UpdateAccepted {
    pub txn_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum UpdatePhase {
    Prepared,
    Stopping,
    Swapping,
    Trial,
    RollingBack,
    Committed,
    RollbackCommitted,
    Aborted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UpdateStatus {
    pub txn_id: String,
    pub phase: UpdatePhase,
    pub version: Option<String>,
    pub error: Option<String>,
    pub recovery_required: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchMode {
    Detached,
    Supervised,
    #[default]
    Foreground,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Supervisor {
    Detached,
    SystemdUser,
    Launchd,
    WindowsTask,
    SystemdSystem,
}

#[cfg(feature = "openapi")]
#[utoipa::path(get, path = "/api/v1/update",
    params(("source" = Option<UpdateSource>, Query), ("version" = Option<String>, Query)),
    responses((status = 200, body = UpdateCheck), (status = 502), (status = 503)))]
pub fn check_update() {}

#[cfg(feature = "openapi")]
#[utoipa::path(post, path = "/api/v1/update", request_body = StartUpdate,
    responses((status = 202, body = UpdateAccepted), (status = 403), (status = 409), (status = 503)))]
pub fn start_update() {}

#[cfg(feature = "openapi")]
#[utoipa::path(get, path = "/api/v1/update/{txn_id}", params(("txn_id" = String, Path)),
    responses((status = 200, body = UpdateStatus), (status = 404), (status = 503)))]
pub fn update_status() {}
