use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ThreadRole {
    #[default]
    Ordinary,
    Coordinator,
    Worker,
    AsyncChild,
}

impl ThreadRole {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
            Self::AsyncChild => "async_child",
        }
    }
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CoordinationPatch {
    pub role: Option<ThreadRole>,
    pub auto_followup: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct GoalView {
    /// First Run of a Goal whose verification rounds are owned by an ACP prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_run_id: Option<String>,
    pub objective: String,
    pub iteration: u32,
    pub max_iterations: u32,
    pub status: GoalStatus,
    pub needs_restore_audit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Running,
    Waiting,
    Verified,
    Blocked,
    UnverifiedStop,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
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

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LinkResource {
    pub kind: LinkKind,
    pub target: String,
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ThreadLink {
    pub link_id: String,
    pub thread_id: String,
    #[serde(flatten)]
    pub resource: LinkResource,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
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

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PostInbox {
    pub kind: InboxKind,
    pub title: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InboxItem {
    pub item_id: String,
    pub thread_id: String,
    pub project_id: Option<String>,
    pub run_id: Option<String>,
    #[serde(flatten)]
    pub entry: PostInbox,
    pub read_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Inbox {
    pub unread_count: u64,
    pub items: Vec<InboxItem>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MailboxMode {
    Queued,
    Steered,
    Run,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct MailboxDelivery {
    pub mode: MailboxMode,
    pub run_id: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct SidePrompt {
    pub question: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub acp_ancestry: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct SideCancel {
    pub request_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SideEvent {
    Text { delta: String },
    Done,
    Cancelled,
    Failed { message: String },
}
