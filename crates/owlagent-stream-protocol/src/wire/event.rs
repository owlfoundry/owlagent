//! The 31 standard AG-UI event discriminators.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::input::{Message, MessageContent, RunAgentInput};
use super::{BaseEvent, JsonObject, Metadata, NonNullJson, TokenCount, present};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all_fields = "camelCase")]
#[expect(
    clippy::large_enum_variant,
    reason = "one detached wire frame at a time"
)]
pub enum Event {
    #[serde(rename = "TEXT_MESSAGE_START")]
    TextMessageStart {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        role: Option<TextMessageRole>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        name: Option<String>,
    },
    #[serde(rename = "TEXT_MESSAGE_CONTENT")]
    TextMessageContent {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        delta: String,
    },
    #[serde(rename = "TEXT_MESSAGE_END")]
    TextMessageEnd {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
    },
    #[serde(rename = "TEXT_MESSAGE_CHUNK")]
    TextMessageChunk {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        message_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        role: Option<TextMessageRole>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        delta: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        name: Option<String>,
    },
    #[serde(rename = "TOOL_CALL_START")]
    ToolCallStart {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        tool_call_id: String,
        tool_call_name: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_message_id: Option<String>,
    },
    #[serde(rename = "TOOL_CALL_ARGS")]
    ToolCallArgs {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        tool_call_id: String,
        delta: String,
    },
    #[serde(rename = "TOOL_CALL_END")]
    ToolCallEnd {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        tool_call_id: String,
    },
    #[serde(rename = "TOOL_CALL_CHUNK")]
    ToolCallChunk {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        tool_call_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        tool_call_name: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_message_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        delta: Option<String>,
    },
    #[serde(rename = "TOOL_CALL_RESULT")]
    ToolCallResult {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        tool_call_id: String,
        content: MessageContent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        role: Option<ToolMarker>,
    },
    #[serde(rename = "STATE_SNAPSHOT")]
    StateSnapshot {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        snapshot: Value,
    },
    #[serde(rename = "STATE_DELTA")]
    StateDelta {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        delta: Vec<PatchOperation>,
    },
    #[serde(rename = "MESSAGES_SNAPSHOT")]
    MessagesSnapshot {
        #[serde(flatten)]
        header: BaseEvent,
        messages: Vec<Message>,
    },
    #[serde(rename = "ACTIVITY_SNAPSHOT")]
    ActivitySnapshot {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        activity_type: String,
        content: JsonObject,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        replace: Option<bool>,
    },
    #[serde(rename = "ACTIVITY_DELTA")]
    ActivityDelta {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        activity_type: String,
        patch: Vec<PatchOperation>,
    },
    #[serde(rename = "RAW")]
    Raw {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        event: Value,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        source: Option<String>,
    },
    #[serde(rename = "CUSTOM")]
    Custom {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        name: String,
        value: Value,
    },
    #[serde(rename = "RUN_STARTED")]
    RunStarted {
        #[serde(flatten)]
        header: BaseEvent,
        thread_id: String,
        run_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        protocol_version: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_run_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        input: Option<RunAgentInput>,
    },
    #[serde(rename = "RUN_FINISHED")]
    RunFinished {
        #[serde(flatten)]
        header: BaseEvent,
        thread_id: String,
        run_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        result: Option<NonNullJson>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        outcome: Option<RunFinishedOutcome>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        usage: Option<Vec<TokenUsage>>,
    },
    #[serde(rename = "RUN_ERROR")]
    RunError {
        #[serde(flatten)]
        header: BaseEvent,
        message: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        code: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        usage: Option<Vec<TokenUsage>>,
    },
    #[serde(rename = "STEP_STARTED")]
    StepStarted {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        step_name: String,
    },
    #[serde(rename = "STEP_FINISHED")]
    StepFinished {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        step_name: String,
    },
    #[serde(rename = "REASONING_START")]
    ReasoningStart {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
    },
    #[serde(rename = "REASONING_MESSAGE_START")]
    ReasoningMessageStart {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        role: ReasoningMarker,
    },
    #[serde(rename = "REASONING_MESSAGE_CONTENT")]
    ReasoningMessageContent {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
        delta: String,
    },
    #[serde(rename = "REASONING_MESSAGE_END")]
    ReasoningMessageEnd {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
    },
    #[serde(rename = "REASONING_MESSAGE_CHUNK")]
    ReasoningMessageChunk {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        message_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        delta: Option<String>,
    },
    #[serde(rename = "REASONING_END")]
    ReasoningEnd {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        message_id: String,
    },
    #[serde(rename = "REASONING_ENCRYPTED_VALUE")]
    ReasoningEncryptedValue {
        #[serde(flatten)]
        header: BaseEvent,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        subagent_run_id: Option<String>,
        subtype: ReasoningEncryptedValueSubtype,
        entity_id: String,
        encrypted_value: String,
    },
    #[serde(rename = "SUBAGENT_STARTED")]
    SubagentStarted {
        #[serde(flatten)]
        header: BaseEvent,
        subagent_run_id: String,
        name: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        description: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_subagent_run_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_tool_call_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        parent_message_id: Option<String>,
    },
    #[serde(rename = "SUBAGENT_FINISHED")]
    SubagentFinished {
        #[serde(flatten)]
        header: BaseEvent,
        subagent_run_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        result: Option<NonNullJson>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        outcome: Option<SubagentFinishedOutcome>,
    },
    #[serde(rename = "SUBAGENT_ERROR")]
    SubagentError {
        #[serde(flatten)]
        header: BaseEvent,
        subagent_run_id: String,
        message: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        code: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReasoningMarker {
    #[serde(rename = "reasoning")]
    Reasoning,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolMarker {
    #[serde(rename = "tool")]
    Tool,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TextMessageRole {
    #[serde(rename = "developer")]
    Developer,
    #[serde(rename = "system")]
    System,
    #[default]
    #[serde(rename = "assistant")]
    Assistant,
    #[serde(rename = "user")]
    User,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReasoningEncryptedValueSubtype {
    #[serde(rename = "tool-call")]
    ToolCall,
    #[serde(rename = "message")]
    Message,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all_fields = "camelCase")]
pub enum RunFinishedOutcome {
    #[serde(rename = "success")]
    Success {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        pending_tool_call_ids: Option<Vec<String>>,
    },
    #[serde(rename = "interrupt")]
    Interrupt { interrupts: Vec<Interrupt> },
    #[serde(rename = "cancelled")]
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all_fields = "camelCase")]
pub enum SubagentFinishedOutcome {
    #[serde(rename = "success")]
    Success,
    #[serde(rename = "suspended")]
    Suspended {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present"
        )]
        interrupt_ids: Option<Vec<String>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all_fields = "camelCase")]
pub enum PatchOperation {
    #[serde(rename = "add")]
    Add {
        path: json_patch::jsonptr::PointerBuf,
        value: Value,
        #[serde(flatten)]
        additional: JsonObject,
    },
    #[serde(rename = "remove")]
    Remove {
        path: json_patch::jsonptr::PointerBuf,
        #[serde(flatten)]
        additional: JsonObject,
    },
    #[serde(rename = "replace")]
    Replace {
        path: json_patch::jsonptr::PointerBuf,
        value: Value,
        #[serde(flatten)]
        additional: JsonObject,
    },
    #[serde(rename = "move")]
    Move {
        from: json_patch::jsonptr::PointerBuf,
        path: json_patch::jsonptr::PointerBuf,
        #[serde(flatten)]
        additional: JsonObject,
    },
    #[serde(rename = "copy")]
    Copy {
        from: json_patch::jsonptr::PointerBuf,
        path: json_patch::jsonptr::PointerBuf,
        #[serde(flatten)]
        additional: JsonObject,
    },
    #[serde(rename = "test")]
    Test {
        path: json_patch::jsonptr::PointerBuf,
        value: Value,
        #[serde(flatten)]
        additional: JsonObject,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Interrupt {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub subagent_run_id: Option<String>,
    pub id: String,
    pub reason: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub message: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub tool_call_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub response_schema: Option<JsonObject>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub expires_at: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub metadata: Option<Metadata>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsage {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub provider: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub input_tokens: Option<TokenCount>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub output_tokens: Option<TokenCount>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub total_tokens: Option<TokenCount>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub reasoning_tokens: Option<TokenCount>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub cached_input_tokens: Option<TokenCount>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub cache_write_input_tokens: Option<TokenCount>,
}

impl Event {
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::TextMessageStart { .. } => "TEXT_MESSAGE_START",
            Self::TextMessageContent { .. } => "TEXT_MESSAGE_CONTENT",
            Self::TextMessageEnd { .. } => "TEXT_MESSAGE_END",
            Self::TextMessageChunk { .. } => "TEXT_MESSAGE_CHUNK",
            Self::ToolCallStart { .. } => "TOOL_CALL_START",
            Self::ToolCallArgs { .. } => "TOOL_CALL_ARGS",
            Self::ToolCallEnd { .. } => "TOOL_CALL_END",
            Self::ToolCallChunk { .. } => "TOOL_CALL_CHUNK",
            Self::ToolCallResult { .. } => "TOOL_CALL_RESULT",
            Self::StateSnapshot { .. } => "STATE_SNAPSHOT",
            Self::StateDelta { .. } => "STATE_DELTA",
            Self::MessagesSnapshot { .. } => "MESSAGES_SNAPSHOT",
            Self::ActivitySnapshot { .. } => "ACTIVITY_SNAPSHOT",
            Self::ActivityDelta { .. } => "ACTIVITY_DELTA",
            Self::Raw { .. } => "RAW",
            Self::Custom { .. } => "CUSTOM",
            Self::RunStarted { .. } => "RUN_STARTED",
            Self::RunFinished { .. } => "RUN_FINISHED",
            Self::RunError { .. } => "RUN_ERROR",
            Self::StepStarted { .. } => "STEP_STARTED",
            Self::StepFinished { .. } => "STEP_FINISHED",
            Self::ReasoningStart { .. } => "REASONING_START",
            Self::ReasoningMessageStart { .. } => "REASONING_MESSAGE_START",
            Self::ReasoningMessageContent { .. } => "REASONING_MESSAGE_CONTENT",
            Self::ReasoningMessageEnd { .. } => "REASONING_MESSAGE_END",
            Self::ReasoningMessageChunk { .. } => "REASONING_MESSAGE_CHUNK",
            Self::ReasoningEnd { .. } => "REASONING_END",
            Self::ReasoningEncryptedValue { .. } => "REASONING_ENCRYPTED_VALUE",
            Self::SubagentStarted { .. } => "SUBAGENT_STARTED",
            Self::SubagentFinished { .. } => "SUBAGENT_FINISHED",
            Self::SubagentError { .. } => "SUBAGENT_ERROR",
        }
    }
    #[must_use]
    pub const fn base(&self) -> &BaseEvent {
        match self {
            Self::TextMessageStart { header, .. }
            | Self::TextMessageContent { header, .. }
            | Self::TextMessageEnd { header, .. }
            | Self::TextMessageChunk { header, .. }
            | Self::ToolCallStart { header, .. }
            | Self::ToolCallArgs { header, .. }
            | Self::ToolCallEnd { header, .. }
            | Self::ToolCallChunk { header, .. }
            | Self::ToolCallResult { header, .. }
            | Self::StateSnapshot { header, .. }
            | Self::StateDelta { header, .. }
            | Self::MessagesSnapshot { header, .. }
            | Self::ActivitySnapshot { header, .. }
            | Self::ActivityDelta { header, .. }
            | Self::Raw { header, .. }
            | Self::Custom { header, .. }
            | Self::RunStarted { header, .. }
            | Self::RunFinished { header, .. }
            | Self::RunError { header, .. }
            | Self::StepStarted { header, .. }
            | Self::StepFinished { header, .. }
            | Self::ReasoningStart { header, .. }
            | Self::ReasoningMessageStart { header, .. }
            | Self::ReasoningMessageContent { header, .. }
            | Self::ReasoningMessageEnd { header, .. }
            | Self::ReasoningMessageChunk { header, .. }
            | Self::ReasoningEnd { header, .. }
            | Self::ReasoningEncryptedValue { header, .. }
            | Self::SubagentStarted { header, .. }
            | Self::SubagentFinished { header, .. }
            | Self::SubagentError { header, .. } => header,
        }
    }
    #[must_use]
    pub fn owner(&self) -> Option<&str> {
        match self {
            Self::TextMessageStart {
                subagent_run_id, ..
            }
            | Self::TextMessageContent {
                subagent_run_id, ..
            }
            | Self::TextMessageEnd {
                subagent_run_id, ..
            }
            | Self::TextMessageChunk {
                subagent_run_id, ..
            }
            | Self::ToolCallStart {
                subagent_run_id, ..
            }
            | Self::ToolCallArgs {
                subagent_run_id, ..
            }
            | Self::ToolCallEnd {
                subagent_run_id, ..
            }
            | Self::ToolCallChunk {
                subagent_run_id, ..
            }
            | Self::ToolCallResult {
                subagent_run_id, ..
            }
            | Self::StateSnapshot {
                subagent_run_id, ..
            }
            | Self::StateDelta {
                subagent_run_id, ..
            }
            | Self::ActivitySnapshot {
                subagent_run_id, ..
            }
            | Self::ActivityDelta {
                subagent_run_id, ..
            }
            | Self::Raw {
                subagent_run_id, ..
            }
            | Self::Custom {
                subagent_run_id, ..
            }
            | Self::StepStarted {
                subagent_run_id, ..
            }
            | Self::StepFinished {
                subagent_run_id, ..
            }
            | Self::ReasoningStart {
                subagent_run_id, ..
            }
            | Self::ReasoningMessageStart {
                subagent_run_id, ..
            }
            | Self::ReasoningMessageContent {
                subagent_run_id, ..
            }
            | Self::ReasoningMessageEnd {
                subagent_run_id, ..
            }
            | Self::ReasoningMessageChunk {
                subagent_run_id, ..
            }
            | Self::ReasoningEnd {
                subagent_run_id, ..
            }
            | Self::ReasoningEncryptedValue {
                subagent_run_id, ..
            } => subagent_run_id.as_deref(),
            Self::SubagentStarted {
                subagent_run_id, ..
            }
            | Self::SubagentFinished {
                subagent_run_id, ..
            }
            | Self::SubagentError {
                subagent_run_id, ..
            } => Some(subagent_run_id),
            _ => None,
        }
    }
}

pub(crate) const EVENT_TYPES: &[&str] = &[
    "TEXT_MESSAGE_START",
    "TEXT_MESSAGE_CONTENT",
    "TEXT_MESSAGE_END",
    "TEXT_MESSAGE_CHUNK",
    "TOOL_CALL_START",
    "TOOL_CALL_ARGS",
    "TOOL_CALL_END",
    "TOOL_CALL_CHUNK",
    "TOOL_CALL_RESULT",
    "STATE_SNAPSHOT",
    "STATE_DELTA",
    "MESSAGES_SNAPSHOT",
    "ACTIVITY_SNAPSHOT",
    "ACTIVITY_DELTA",
    "RAW",
    "CUSTOM",
    "RUN_STARTED",
    "RUN_FINISHED",
    "RUN_ERROR",
    "STEP_STARTED",
    "STEP_FINISHED",
    "REASONING_START",
    "REASONING_MESSAGE_START",
    "REASONING_MESSAGE_CONTENT",
    "REASONING_MESSAGE_END",
    "REASONING_MESSAGE_CHUNK",
    "REASONING_END",
    "REASONING_ENCRYPTED_VALUE",
    "SUBAGENT_STARTED",
    "SUBAGENT_FINISHED",
    "SUBAGENT_ERROR",
];
