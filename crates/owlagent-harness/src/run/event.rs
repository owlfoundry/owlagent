use owlagent_core::{
    CallArguments, CallDisposition, CallKey, CanonicalHistory, Content, InputKey, ModelAttemptId,
    ModelCallId, ObjectRef, ResponseId, RunId, ThreadId, UsageSnapshot,
};
use owlagent_model::{NewGenerationReason, Transport};
use time::OffsetDateTime;

use super::{BudgetUsage, RunOutcome};
use crate::{
    capability::PostRunSession,
    usage::{PendingUsage, UsageDisplay},
};

/// Fresh semantic input. Its history scope comes exclusively from the live Run binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunInput {
    pub key: InputKey,
    pub content: Vec<Content>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventHeader {
    pub thread_id: ThreadId,
    pub run_id: RunId,
    pub sequence: u64,
    pub occurred_at: OffsetDateTime,
}

/// Identity of a provisional provider part; provider call labels never identify canonical slots.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ModelPartKey {
    pub attempt: ModelAttemptId,
    pub response: ResponseId,
    pub part: owlagent_model::PartId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicPartKind {
    Text,
    Reasoning,
    ToolArguments,
}

/// The advertised delivery path, separate from approval, actual replies and execution state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicCallRoute {
    Harness,
    Output,
    Frontend,
    BlockingExternal,
    RetainedExternal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicCall {
    pub key: CallKey,
    pub name: String,
    pub arguments: Option<CallArguments>,
    pub route: PublicCallRoute,
}

/// Displayable reply material. Never carries inline media bytes or storage locators.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PublicResultPart {
    Text(String),
    Structured(serde_json::Value),
    Object(ObjectRef),
    ImageOmitted,
    MediaOmitted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicReply {
    pub call: CallKey,
    pub disposition: Option<CallDisposition>,
    pub content: Vec<PublicResultPart>,
}

impl From<&owlagent_core::CallReply> for PublicReply {
    fn from(reply: &owlagent_core::CallReply) -> Self {
        let (disposition, content) = match reply {
            owlagent_core::CallReply::Return(part) => {
                (Some(part.disposition.clone()), &part.content)
            }
            owlagent_core::CallReply::Retry { content, .. } => (None, content),
        };
        Self {
            call: reply.call().clone(),
            disposition,
            content: content
                .iter()
                .map(|part| match part {
                    Content::Text(text)
                    | Content::Speech {
                        transcript: text, ..
                    } => PublicResultPart::Text(text.clone()),
                    Content::Structured { value, .. } => {
                        PublicResultPart::Structured(value.clone())
                    }
                    Content::Object(reference) => PublicResultPart::Object(reference.clone()),
                    Content::Image { .. } => PublicResultPart::ImageOmitted,
                    _ => PublicResultPart::MediaOmitted,
                })
                .collect(),
        }
    }
}

/// Safe observations. Canonical replay parts and provider payload metadata stay in the driver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HarnessObservation {
    RunStarted,
    /// Child observations have their own header while the enclosing event is sequenced by the root.
    Child {
        parent_run: RunId,
        header: EventHeader,
        observation: Box<HarnessObservation>,
    },
    ChildStarted {
        name: String,
    },
    ChildPrestartFailed {
        name: String,
        disposition: Box<super::RunDisposition>,
        execution_obligations: Vec<crate::tools::ExecutionObligation>,
    },
    ChildFinished {
        disposition: super::RunDisposition,
        execution_obligations: Vec<crate::tools::ExecutionObligation>,
    },
    SteeringAccepted(crate::steering::SteeringReceipt),
    ModelRequest {
        attempt: ModelAttemptId,
        call_id: ModelCallId,
        transport: Option<Transport>,
    },
    StepStarted {
        ordinal: u64,
    },
    StepFinished {
        ordinal: u64,
    },
    ModelPartStarted {
        key: ModelPartKey,
        kind: PublicPartKind,
    },
    ModelTextDelta {
        attempt: ModelAttemptId,
        response: ResponseId,
        part: owlagent_model::PartId,
        text: String,
    },
    ModelPartDelta {
        key: ModelPartKey,
        delta: String,
    },
    ToolArgumentsProgress {
        key: ModelPartKey,
        bytes: usize,
    },
    ModelPartFinished {
        key: ModelPartKey,
    },
    ModelAttemptFinished {
        attempt: ModelAttemptId,
        response: ResponseId,
    },
    CallsAccepted {
        response: ResponseId,
        calls: Vec<PublicCall>,
    },
    /// Unanswered calls from the authenticated deferred cut, before settlement.
    DeferredCallsResumed {
        origin_run: RunId,
        response: ResponseId,
        calls: Vec<PublicCall>,
    },
    CallReplied(Box<PublicReply>),
    ModelResponse {
        response: ResponseId,
        accepted: bool,
    },
    Recovery {
        retry: u32,
        limit: u32,
        reason: NewGenerationReason,
        delay: std::time::Duration,
    },
    MemoryContext {
        response: ResponseId,
        mounts: Vec<MemoryDelivery>,
        truncated: bool,
    },
    MemoryRecall {
        response: ResponseId,
        mounts: Vec<MemoryDelivery>,
        truncated: bool,
    },
    SummaryCompleted,
    PatchDisposition {
        patch_id: String,
        disposition: PatchStatus,
    },
    RecoveryLoss {
        removed_messages: usize,
        retired_responses: usize,
    },
    UsageReport(UsageDisplay),
    #[cfg(feature = "realtime")]
    LiveOutput(crate::realtime::LiveOutput),
    BrowserHumanControl {
        browser_key: String,
        call: CallKey,
        phase: BrowserHumanControlPhase,
    },
}

pub use crate::capability::memory::MemoryStatus;

/// Safe projection evidence: paths or IDs and content digests, never memory text.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct MemoryDelivery {
    pub mount: String,
    pub status: MemoryStatus,
    pub cursor: Option<String>,
    pub digests: std::collections::BTreeMap<String, String>,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BrowserHumanControlPhase {
    Waiting,
    Resumed,
    Yielded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PatchStatus {
    Applied,
    AlreadyApplied,
    Deferred,
    Stale,
    Rejected,
}

impl From<&crate::checkpoint::PatchDisposition> for PatchStatus {
    fn from(disposition: &crate::checkpoint::PatchDisposition) -> Self {
        use crate::checkpoint::PatchDisposition;
        match disposition {
            PatchDisposition::Applied(_) => Self::Applied,
            PatchDisposition::AlreadyApplied(_) => Self::AlreadyApplied,
            PatchDisposition::Deferred => Self::Deferred,
            PatchDisposition::Stale => Self::Stale,
            PatchDisposition::Rejected => Self::Rejected,
        }
    }
}

pub enum HarnessRunEvent<O> {
    Observation {
        header: EventHeader,
        observation: HarnessObservation,
    },
    Result(Box<HarnessRunResultEvent<O>>),
}

pub struct HarnessRunResultEvent<O> {
    pub header: EventHeader,
    pub result: HarnessRunResult<O>,
}

pub struct HarnessRunResult<O> {
    pub outcome: RunOutcome,
    pub output: Option<O>,
    pub public_view: Option<serde_json::Value>,
    pub history: CanonicalHistory,
    pub usage: BudgetUsage,
    pub usage_snapshot: UsageSnapshot,
    pub pending: PendingUsage,
    pub execution_obligations: Vec<crate::tools::ExecutionObligation>,
    pub checkpoint: crate::checkpoint::CheckpointHandle,
    pub steering: crate::steering::SteeringHandle,
    pub unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pub post_run: Option<PostRunSession>,
    pub deferred: Option<crate::tools::DeferredToolRequests>,
}
