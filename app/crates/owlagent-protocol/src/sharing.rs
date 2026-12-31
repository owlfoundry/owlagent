//! Guest contracts are allowlisted separately from owner DTOs.
use serde::{Deserialize, Deserializer, Serialize};

use crate::{ThreadKind, ThreadRole};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ShareScope {
    Thread,
    Project,
}

impl ShareScope {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Thread => "thread",
            Self::Project => "project",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SharePermission {
    View,
    Prompt,
}

impl SharePermission {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::View => "view",
            Self::Prompt => "prompt",
        }
    }
}

#[expect(
    clippy::option_option,
    reason = "omission, explicit null and bounded lifetime are distinct"
)]
fn present<'de, D>(d: D) -> Result<Option<Option<u16>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<u16>::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateShare {
    pub scope: ShareScope,
    pub target_id: String,
    pub permission: SharePermission,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub lifetime_hours: Option<Option<u16>>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct EditShare {
    pub permission: SharePermission,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ShareGrant {
    pub share_id: String,
    pub scope: ShareScope,
    pub target_id: String,
    pub permission: SharePermission,
    pub created_at: String,
    pub expires_at: Option<String>,
    pub revoked_at: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ShareCreated {
    pub grant: ShareGrant,
    pub key: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareExchange {
    pub key: String,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestAccess {
    pub grant: ShareGrant,
    pub title: Option<String>,
    pub target_role: Option<ThreadRole>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestCreateThread {
    pub thread_id: Option<String>,
    pub title: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestStartRun {
    pub parts: Vec<serde_json::Value>,
    pub draft: Option<GuestCapture>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestCapture {
    pub draft_id: String,
    pub update_base64: String,
}

impl From<GuestCapture> for crate::DraftCapture {
    fn from(capture: GuestCapture) -> Self {
        Self {
            draft_id: capture.draft_id,
            update_base64: capture.update_base64,
            options_update_base64: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestSteer {
    pub submission_id: String,
    pub input_id: String,
    pub parts: Vec<serde_json::Value>,
    pub mode: crate::SteerMode,
    pub draft: Option<GuestCapture>,
}

impl From<GuestSteer> for crate::Steer {
    fn from(steer: GuestSteer) -> Self {
        Self {
            submission_id: steer.submission_id,
            input_id: steer.input_id,
            parts: steer.parts,
            mode: steer.mode,
            draft: steer.draft.map(Into::into),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestThread {
    pub thread_id: String,
    pub title: Option<String>,
    pub project_id: Option<String>,
    pub coordinator_thread_id: Option<String>,
    pub kind: ThreadKind,
    pub role: ThreadRole,
    pub archived: bool,
    pub created_at: String,
    pub touched_at: String,
    pub agent_id: Option<String>,
    pub model_id: Option<String>,
    pub last_primary_input_tokens: Option<u64>,
    pub context_limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_prompt: Option<crate::PendingPrompt>,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestRun {
    pub run_id: String,
    pub thread_id: String,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuestItem {
    Message {
        ordinal: u64,
        role: String,
        text: String,
        #[serde(default)]
        attachments: Vec<crate::MessageAttachment>,
        status: String,
    },
    Tool {
        ordinal: u64,
        tool: String,
        status: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestDisplayRun {
    pub run_id: String,
    pub ordinal: u64,
    pub watermark: u64,
    pub items: Vec<GuestItem>,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GuestDisplay {
    pub history_revision: u64,
    pub before: Option<u64>,
    pub runs: Vec<GuestDisplayRun>,
}
