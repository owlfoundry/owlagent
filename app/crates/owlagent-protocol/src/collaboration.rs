use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ThreadKind {
    Root,
    AsyncChild,
    Bot,
    Computer,
}

impl ThreadKind {
    /// Child detail remains owner-readable; bot and computer runtimes use dedicated surfaces.
    #[must_use]
    pub const fn human_visible(self) -> bool {
        matches!(self, Self::Root | Self::AsyncChild)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ThreadRole {
    #[default]
    Ordinary,
    Coordinator,
    Worker,
}

impl ThreadRole {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CoordinationRole {
    Ordinary,
    Coordinator,
}

impl From<CoordinationRole> for ThreadRole {
    fn from(role: CoordinationRole) -> Self {
        match role {
            CoordinationRole::Ordinary => Self::Ordinary,
            CoordinationRole::Coordinator => Self::Coordinator,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CoordinationPatch {
    pub expected_metadata_version: u64,
    pub role: Option<CoordinationRole>,
    pub auto_followup: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GoalView {
    /// First Run of a Goal whose verification rounds are owned by an ACP prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_run_id: Option<String>,
    pub objective: String,
    #[serde(default)]
    pub goal_id: Option<String>,
    #[serde(default = "first_revision")]
    pub revision: u64,
    #[serde(default)]
    pub delivered_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_baseline: Option<String>,
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    pub iteration: u32,
    pub max_iterations: u32,
    pub status: GoalStatus,
    pub needs_restore_audit: bool,
}

fn first_revision() -> u64 {
    1
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct EditGoal {
    pub expected_goal_id: String,
    pub expected_revision: Option<u64>,
    pub objective: String,
    pub notify: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GoalEditResult {
    pub goal: Option<GoalView>,
    pub code: Option<String>,
    pub notified: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CancelGoal {
    pub expected_continuation_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Running,
    Waiting,
    Verified,
    Blocked,
    UnverifiedStop,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LinkKind {
    Worktree,
    Url,
}

impl LinkKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worktree => "worktree",
            Self::Url => "url",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LinkResource {
    pub kind: LinkKind,
    pub target: String,
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ThreadLinks {
    pub links: Vec<ThreadLink>,
    pub worktree_mode_available: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ThreadLink {
    pub link_id: String,
    pub thread_id: String,
    #[serde(flatten)]
    pub resource: LinkResource,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<LinkStatusSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LinkStatusSnapshot {
    pub state: LinkState,
    pub observed_at: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LinkState {
    Open,
    Draft,
    Closed,
    Merged,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InboxKind {
    Result,
    Milestone,
    NeedsHuman,
}

impl InboxKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Result => "result",
            Self::Milestone => "milestone",
            Self::NeedsHuman => "needs_human",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PostInbox {
    pub kind: InboxKind,
    pub title: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct InboxItem {
    pub item_id: String,
    pub thread_id: String,
    pub project_id: Option<String>,
    pub run_id: Option<String>,
    #[serde(flatten)]
    pub entry: PostInbox,
    pub read_at: Option<String>,
    pub done_at: Option<String>,
    pub section: InboxSection,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InboxState {
    #[default]
    Open,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InboxSection {
    NeedsHuman,
    Updates,
}

impl InboxSection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NeedsHuman => "needs_human",
            Self::Updates => "updates",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct InboxBulk {
    pub section: Option<InboxSection>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ThreadReadFence {
    pub read_state_version: u64,
    pub completion_version: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct InboxCounts {
    pub open: u64,
    pub unread: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SummaryCounts {
    pub threads_unread: u64,
    pub inbox_open: u64,
    pub inbox_unread: u64,
    pub needs_human: InboxCounts,
    pub updates: InboxCounts,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Summary {
    pub counts: SummaryCounts,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Inbox {
    pub unread_count: u64,
    pub items: Vec<InboxItem>,
    pub before: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MailboxMode {
    Queued,
    Steered,
    Run,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MailboxDelivery {
    pub mode: MailboxMode,
    pub run_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SidePrompt {
    #[serde(default)]
    pub question: String,
    pub side_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub acp_ancestry: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SideCancel {
    pub side_id: Option<String>,
    pub turn_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SideAdmission {
    pub side_id: String,
    pub turn_id: Option<String>,
    pub forked_continuation_id: Option<String>,
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SideEvent {
    Admission(SideAdmission),
    Text { delta: String },
    Done,
    Cancelled,
    Failed { message: String },
}
