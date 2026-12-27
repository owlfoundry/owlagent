use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    BytesValue, CallKey, EffectDisposition, ExecutionId, InputKey, ObjectRef, OperationId,
    ResponseId, SafeFailure,
};

/// Opaque optional metadata. Canonical fields and part kinds remain closed vocabularies.
pub type Annotations = BTreeMap<String, Value>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Message {
    Request(ModelRequest),
    Response(ModelResponse),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelRequest {
    pub parts: Vec<RequestPart>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InstructionSource {
    Definition,
    Capability(String),
    Toolset(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryPromptSource {
    Validator,
    Policy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuationSource {
    Driver,
    Transformation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RequestPart {
    /// Persistent instructions. Per-request rendering belongs to the projection boundary.
    Instructions {
        source: InstructionSource,
        scope: String,
        content: Vec<Content>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: Annotations,
    },
    UserInput {
        input: InputKey,
        content: Vec<Content>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: Annotations,
    },
    ToolReturn(ToolReturnPart),
    RetryPrompt {
        call: Option<CallKey>,
        source: RetryPromptSource,
        content: Vec<Content>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: Annotations,
    },
    Continuation {
        source: ContinuationSource,
        reason: String,
        context: Vec<Content>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: Annotations,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelResponse {
    pub id: ResponseId,
    pub provider_response_id: Option<String>,
    pub status: ResponseStatus,
    pub parts: Vec<ResponsePart>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseStatus {
    Accepted,
    InterruptedPrefix,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningTextKind {
    #[default]
    Summary,
    Raw,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponsePart {
    Content(Content),
    PrivateReasoning(PrivateReasoningPart),
    ThoughtSignature(ThoughtSignaturePart),
    OpaqueReplayArtifact(OpaqueReplayArtifact),
    PublicEncryptedReasoning(PublicEncryptedReasoning),
    Reasoning {
        kind: ReasoningTextKind,
        text: String,
        provenance: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: Annotations,
    },
    ToolCall(ToolCallPart),
    OutputCall(OutputCallPart),
    NativeToolCall(NativeToolCallPart),
    NativeToolResult(NativeToolResultPart),
}

/// Exact compatible replay identity. Populate only with safe binding identities, never credentials.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderOrigin {
    pub adapter: String,
    pub api_family: String,
    pub endpoint_or_deployment: String,
    pub account: Option<String>,
    pub model: Option<String>,
    pub session: Option<String>,
}

impl ProviderOrigin {
    /// Equality includes every scoped field. Incomplete origins cannot authorize replay.
    #[must_use]
    pub fn is_compatible_with(&self, other: &Self) -> bool {
        self.is_known() && self == other
    }

    pub(crate) fn is_known(&self) -> bool {
        !self.adapter.is_empty()
            && !self.api_family.is_empty()
            && !self.endpoint_or_deployment.is_empty()
    }
}

/// Half-open indices into the original response's ordered parts.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartRange {
    pub start: u32,
    pub end: u32,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateReasoningPart {
    pub origin: ProviderOrigin,
    pub payload: BytesValue,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThoughtSignaturePart {
    pub origin: ProviderOrigin,
    pub associated_parts: PartRange,
    pub signature: BytesValue,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpaqueReplayArtifact {
    pub origin: ProviderOrigin,
    pub kind: String,
    pub associated_parts: PartRange,
    pub payload: BytesValue,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

macro_rules! redact_debug {
    ($($type:ident),+ $(,)?) => {$ (
        impl fmt::Debug for $type {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($type)).finish_non_exhaustive()
            }
        }
    )+};
}

redact_debug!(
    PrivateReasoningPart,
    ThoughtSignaturePart,
    OpaqueReplayArtifact
);

/// An adapter explicitly designated this exact encrypted value for disclosure.
/// Audience authorization remains a separate projection decision.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicEncryptedReasoning {
    pub origin: ProviderOrigin,
    pub disclosure_designation: String,
    pub encrypted_value: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CallArguments {
    Json(Value),
    InvalidRaw(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCallPart {
    pub key: CallKey,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub arguments: Option<CallArguments>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputCallPart {
    pub key: CallKey,
    pub provider_call_id: Option<String>,
    pub output_name: String,
    pub arguments: Option<CallArguments>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeToolCallPart {
    pub key: CallKey,
    pub origin: ProviderOrigin,
    pub provider_call_id: String,
    pub kind: String,
    pub payload: Value,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeToolResultPart {
    pub call_key: CallKey,
    pub origin: ProviderOrigin,
    pub provider_call_id: String,
    pub payload: Value,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Content {
    Text(String),
    Structured {
        role: String,
        value: Value,
    },
    Image {
        media_type: String,
        source: MediaSource,
        detail: Option<String>,
    },
    Audio {
        media_type: String,
        source: MediaSource,
        format: Option<String>,
        channels: Option<u16>,
    },
    Video {
        media_type: String,
        source: MediaSource,
        timing: Option<MediaTiming>,
    },
    Document {
        media_type: String,
        source: MediaSource,
        display_name: Option<String>,
    },
    ProviderFile {
        origin: ProviderOrigin,
        file_id: String,
        media_type: Option<String>,
        display_name: Option<String>,
    },
    Object {
        reference: ObjectRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
    },
    Speech {
        transcript: String,
        timing: Option<MediaTiming>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaSource {
    Bytes(BytesValue),
    Url(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaTiming {
    pub start_ms: u64,
    pub end_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolReturnPart {
    pub call: CallKey,
    pub disposition: CallDisposition,
    pub content: Vec<Content>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CallDisposition {
    Returned,
    Failed(SafeFailure),
    Denied {
        reason: String,
    },
    Skipped {
        reason: String,
    },
    Retained {
        execution_id: ExecutionId,
    },
    Interrupted {
        effect: EffectDisposition,
        operations: Vec<OperationId>,
    },
    Output(OutputSettlement),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum OutputSettlement {
    Selected,
    Unused,
    Suppressed,
    Failed(SafeFailure),
}
