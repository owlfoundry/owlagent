//! Owner automation, notifications, and dictation wire values.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScheduleRule {
    Cron {
        expression: String,
        timezone: String,
    },
    Interval {
        seconds: u32,
    },
    Once {
        at: i64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScheduleTarget {
    Thread {
        thread_id: String,
    },
    NewThread {
        project_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ScheduleInput {
    pub name: String,
    pub prompt: String,
    pub target: ScheduleTarget,
    pub rule: ScheduleRule,
    #[serde(default = "yes")]
    pub enabled: bool,
    pub expires_at: Option<i64>,
    pub max_runs: Option<u32>,
    #[serde(default = "lateness_default")]
    pub max_lateness_seconds: u32,
}
fn yes() -> bool {
    true
}
fn lateness_default() -> u32 {
    3600
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ScheduleUpdate {
    pub version: u64,
    pub schedule: ScheduleInput,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Schedule {
    pub schedule_id: String,
    pub version: u64,
    pub schedule: ScheduleInput,
    pub next_at: Option<i64>,
    pub run_count: u32,
    pub created_by_thread_id: Option<String>,
    pub paused_reason: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct ScheduleListQuery {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ScheduleSummary {
    pub schedule_id: String,
    pub version: u64,
    pub name: String,
    pub enabled: bool,
    pub rule: ScheduleRule,
    pub target: ScheduleTarget,
    pub next_run_at: Option<i64>,
    pub prompt_preview: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SchedulePage {
    pub schedules: Vec<ScheduleSummary>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum OccurrenceStatus {
    Dispatching,
    Running,
    Succeeded,
    Failed,
    Interrupted,
    Skipped,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ScheduleOccurrence {
    pub occurrence_id: String,
    pub schedule_id: String,
    pub scheduled_at: i64,
    pub status: OccurrenceStatus,
    pub outcome: Option<String>,
    pub thread_id: Option<String>,
    pub run_id: Option<String>,
    pub unread: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct ScheduleRunQuery {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ScheduleRunPage {
    pub items: Vec<ScheduleOccurrence>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SchedulePreview {
    pub rule: ScheduleRule,
    pub after: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BotStatus {
    pub enabled: bool,
    pub paused: bool,
    pub introduced: bool,
    pub unread: u32,
    pub queued: u32,
    pub last_heartbeat_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BotMessage {
    pub message_id: String,
    pub role: BotMessageRole,
    pub run_id: Option<String>,
    pub text: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<crate::MessageAttachment>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum BotMessageRole {
    User,
    Assistant,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BotMessagePage {
    pub messages: Vec<BotMessage>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BotInputReceipt {
    pub input_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct BotNote {
    pub thread_id: String,
    pub text: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct BotText {
    pub text: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct BotSend {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<BotMessagePart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<crate::DraftCapture>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged, deny_unknown_fields)]
pub enum BotMessagePart {
    Text(String),
    TextObject(BotText),
    Attachment { attachment_id: String },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PushScope {
    All,
    Bot,
    Inbox,
}
impl PushScope {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Bot => "bot",
            Self::Inbox => "inbox",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum PushLocale {
    #[serde(rename = "en")]
    En,
    #[serde(rename = "zh-CN")]
    ZhCn,
}
impl PushLocale {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::ZhCn => "zh-CN",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PushSubscriptionInput {
    pub browser_id: String,
    pub endpoint: String,
    pub p256dh: String,
    pub auth: String,
    pub scope: PushScope,
    pub locale: PushLocale,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PushConfiguration {
    pub public_key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PushSubscriptionId {
    pub subscription_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DictationRequest {
    pub wav_base64: String,
    pub thread_id: Option<String>,
    pub project_id: Option<String>,
    pub locale: Option<String>,
    #[serde(flatten)]
    pub reference: DictationReference,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DictationReference {
    pub context: Option<String>,
    #[cfg_attr(feature = "openapi", schema(max_length = 100_000))]
    pub draft_before: Option<String>,
    #[cfg_attr(feature = "openapi", schema(max_length = 100_000))]
    pub draft_selection: Option<String>,
    #[cfg_attr(feature = "openapi", schema(max_length = 100_000))]
    pub draft_after: Option<String>,
    #[cfg_attr(feature = "openapi", schema(max_length = 1024))]
    pub title: Option<String>,
    #[cfg_attr(feature = "openapi", schema(max_length = 500_000))]
    pub nearby_prose: Option<String>,
    #[cfg_attr(feature = "openapi", schema(maximum = 10_000))]
    pub context_words: Option<usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DictationChunkRequest {
    #[cfg_attr(feature = "openapi", schema(max_length = 2_500_000))]
    pub wav_base64: String,
    pub thread_id: Option<String>,
    pub project_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DictationFinalizeRequest {
    #[cfg_attr(feature = "openapi", schema(max_length = 500_000))]
    pub transcript: String,
    pub thread_id: Option<String>,
    pub project_id: Option<String>,
    pub locale: Option<String>,
    #[serde(flatten)]
    pub reference: DictationReference,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DictationChunkResponse {
    pub text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DictationWarning {
    CleanupFailed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DictationResponse {
    pub text: String,
    pub warning: Option<DictationWarning>,
}
