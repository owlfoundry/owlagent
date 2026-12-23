mod assembler;

use std::fmt;

use bytes::Bytes;
use owlagent_core::{
    Content, ContributionKey, MediaTiming, ModelAttemptId, ModelCallId, PartRange, ProviderOrigin,
    RawUsageReport, RunId, SafeFailure, UsageAccumulatorState, UsageUpdate, UsageUpdateMode,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) use assembler::protocol;
pub use assembler::{DetachedAssemblerState, NativeEffectEvidence, StreamAssembler};

use crate::{GenerationBinding, projection::ContinuationProjection};

/// Provider-local part identity. It is independent of the normalized call ordinal.
pub type PartId = u32;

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
    ThoughtSignature {
        associated_parts: PartRange,
    },
    OpaqueReplayArtifact {
        kind: String,
        associated_parts: PartRange,
    },
    PublicEncryptedReasoning {
        disclosure_designation: String,
    },
    ReasoningSummary {
        provenance: String,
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

/// Opaque private input to the assembler. The public stream exposes neither bytes nor a locator.
#[derive(Clone, Eq, PartialEq)]
pub struct ReplayBytes(Option<Bytes>);

impl ReplayBytes {
    #[must_use]
    pub fn new(bytes: Bytes) -> Self {
        Self(Some(bytes))
    }

    pub(crate) const REDACTED: Self = Self(None);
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
    Finished {
        reason: FinishReason,
        safe_detail: Option<String>,
    },
    Suspended(#[serde(skip_serializing)] S),
    Interrupted(SafeFailure),
}

pub type ProviderEvent = ModelStreamEvent<SuspensionRequirements>;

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
