mod assembler;

use std::fmt;

use bytes::Bytes;
use owlagent_core::{
    Content, ContributionKey, MediaTiming, ModelAttemptId, ModelCallId, PartRange, PriceContext,
    ProviderOrigin, RawUsageReport, RunId, SafeFailure, UsageAccumulatorState, UsageUpdate,
    UsageUpdateMode,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) use assembler::protocol;
pub use assembler::{DetachedAssemblerState, NativeEffectEvidence, StreamAssembler};

use crate::{GenerationBinding, projection::ContinuationProjection};

/// Provider-local part identity. It is independent of the normalized call ordinal.
pub type PartId = u32;

pub(crate) const REASONING_ITEM: &str = "provider_reasoning_item";
pub(crate) const REASONING_RAW_INDEX: &str = "provider_reasoning_raw_index";
pub(crate) const REASONING_SUMMARY_INDEX: &str = "provider_reasoning_summary_index";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PartKind {
    Text,
    /// An atomic canonical structured or media value, or a streamed JSON value with this role.
    Structured {
        role: String,
    },
    Media,
    Speech {
        timing: Option<MediaTiming>,
    },
    PrivateReasoning,
    PrivateReasoningItem {
        item: u32,
    },
    ThoughtSignature {
        associated_parts: PartRange,
    },
    OpaqueReplayArtifact {
        kind: String,
        associated_parts: PartRange,
    },
    PublicEncryptedReasoning {
        disclosure_designation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item: Option<u32>,
    },
    ReasoningSummary {
        provenance: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary_index: Option<u32>,
    },
    ReasoningRaw {
        provenance: String,
        item: u32,
        content_index: u32,
    },
    FunctionCall {
        name: String,
        provider_call_id: Option<String>,
    },
    OutputCall {
        name: String,
        provider_call_id: Option<String>,
    },
    NativeCall {
        kind: String,
        provider_call_id: String,
    },
    NativeResult {
        call: PartId,
        provider_call_id: String,
    },
}

impl PartKind {
    pub(crate) const fn is_call(&self) -> bool {
        matches!(
            self,
            Self::FunctionCall { .. } | Self::OutputCall { .. } | Self::NativeCall { .. }
        )
    }
}

/// Opaque private input to the assembler. The public stream exposes neither bytes nor a locator.
#[derive(Clone, Eq, PartialEq)]
pub struct ReplayBytes(Option<Bytes>, Option<Value>);

pub(crate) const REPLAY_BINDING: &str = "owlagent.provider_replay_binding";

impl ReplayBytes {
    #[must_use]
    pub fn new(bytes: Bytes) -> Self {
        Self(Some(bytes), None)
    }

    pub(crate) fn with_binding(bytes: Bytes, binding: Value) -> Self {
        Self(Some(bytes), Some(binding))
    }

    pub(crate) const REDACTED: Self = Self(None, None);
}

impl fmt::Debug for ReplayBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayBytes").finish_non_exhaustive()
    }
}

impl Serialize for ReplayBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum PartDelta {
    Text(String),
    Json(String),
    Arguments(String),
    Private(ReplayBytes),
    /// Complete media or one fragment with the same inline media metadata.
    Media(Content),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum PartValue {
    Text(String),
    /// Original malformed JSON from a completed native output.
    InvalidOutputJson(String),
    Json(Value),
    Content(Content),
    Arguments(String),
    Private(ReplayBytes),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    ToolRequest,
    OutputLimit,
    ContextExhausted,
    Filtered,
    Failure,
}

impl FinishReason {
    pub(crate) const fn truncated(self) -> bool {
        matches!(
            self,
            Self::OutputLimit | Self::ContextExhausted | Self::Filtered
        )
    }

    /// Maps explicit context-limit evidence before applying a generic provider length result.
    #[must_use]
    pub const fn with_context_limit(self, context_exhausted: bool) -> Self {
        if context_exhausted {
            Self::ContextExhausted
        } else {
            self
        }
    }
}

/// Exact provider state required to continue. Locators are private continuation input.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SuspensionRequirements {
    pub predecessor: String,
    pub continuation: String,
}

impl fmt::Debug for SuspensionRequirements {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SuspensionRequirements")
            .finish_non_exhaustive()
    }
}

/// A detached continuation, including open parts and the usage cursor. All handles stay with the Host.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProviderSuspension {
    pub(crate) assembler: DetachedAssemblerState,
    pub(crate) requirements: SuspensionRequirements,
    pub(crate) projection: ContinuationProjection,
    pub(crate) origin: ProviderOrigin,
    pub(crate) call_id: ModelCallId,
    pub(crate) contribution: ContributionKey,
    pub(crate) binding: GenerationBinding,
    pub(crate) usage: UsageAccumulatorState,
    pub(crate) native_effects: Vec<NativeEffectEvidence>,
    pub(crate) provider_response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) served_id: Option<String>,
    #[serde(default, skip_serializing_if = "PriceContext::is_empty")]
    pub(crate) price_context: PriceContext,
}

impl ProviderSuspension {
    #[must_use]
    pub fn assembler(&self) -> &DetachedAssemblerState {
        &self.assembler
    }
    #[must_use]
    pub fn requirements(&self) -> &SuspensionRequirements {
        &self.requirements
    }
    #[must_use]
    pub fn origin(&self) -> &ProviderOrigin {
        &self.origin
    }
    #[must_use]
    pub fn call_id(&self) -> &ModelCallId {
        &self.call_id
    }
    #[must_use]
    pub fn contribution(&self) -> &ContributionKey {
        &self.contribution
    }
    #[must_use]
    pub fn attempt(&self) -> &ModelAttemptId {
        &self.binding.attempt
    }
    #[must_use]
    pub fn run(&self) -> &RunId {
        &self.binding.run
    }
    #[must_use]
    pub fn usage(&self) -> &UsageAccumulatorState {
        &self.usage
    }
}

/// Request-local provider metadata. Absent fields leave previously observed values intact.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProviderMetadataUpdate {
    pub served_id: Option<String>,
    pub provider_response_id: Option<String>,
    #[serde(default, skip_serializing_if = "PriceContext::is_empty")]
    pub price_context: PriceContext,
}

impl ProviderMetadataUpdate {
    #[must_use]
    pub fn service_tier(&self) -> Option<&str> {
        self.price_context.service_tier()
    }
}

/// Upstream supplies suspension requirements; the exposed stream reports only the suspension.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ModelStreamEvent<S = ()> {
    PartStart {
        id: PartId,
        kind: PartKind,
    },
    PartDelta {
        id: PartId,
        delta: PartDelta,
    },
    PartEnd {
        id: PartId,
        value: Option<PartValue>,
    },
    Usage(UsageUpdate),
    /// Report a wire frame's metadata and usage together before its content events.
    Metadata {
        update: ProviderMetadataUpdate,
        usage: Option<Box<UsageUpdate>>,
        /// Native effects already observed in this frame, carried into the accounting guard.
        #[serde(skip)]
        native_effects: Vec<NativeEffectEvidence>,
    },
    Finished {
        reason: FinishReason,
        safe_detail: Option<String>,
    },
    Suspended(#[serde(skip_serializing)] S),
    Interrupted(SafeFailure),
}

/// Events emitted by an adapter before stream validation and redaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProviderEvent {
    PartStart {
        id: PartId,
        kind: PartKind,
    },
    PartDelta {
        id: PartId,
        delta: PartDelta,
    },
    PartEnd {
        id: PartId,
        value: Option<PartValue>,
    },
    Usage(UsageUpdate),
    Metadata {
        update: ProviderMetadataUpdate,
        usage: Option<Box<UsageUpdate>>,
        native_effects: Vec<NativeEffectEvidence>,
    },
    Finished {
        reason: FinishReason,
        safe_detail: Option<String>,
    },
    Suspended(SuspensionRequirements),
    Interrupted(SafeFailure),
    InterruptedWithCause {
        failure: SafeFailure,
        cause: crate::PrimaryFailureCause,
    },
}

/// Normalizes provider counter semantics once, before aggregation.
#[must_use]
pub fn normalize_usage(
    position: u64,
    mode: UsageUpdateMode,
    report: &RawUsageReport,
) -> UsageUpdate {
    UsageUpdate {
        position,
        mode,
        usage: report.normalize(),
    }
}
