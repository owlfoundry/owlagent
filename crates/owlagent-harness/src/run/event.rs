use owlagent_core::{
    CallArguments, CallDisposition, CallKey, CanonicalHistory, Content, InputId, InputKey,
    InputSource, ModelAttemptId, ModelCallId, ObjectRef, ResponseId, RunId, SafeFailure, ThreadId,
    UsageSnapshot,
};
use owlagent_model::{NewGenerationReason, Transport};
use time::OffsetDateTime;

use super::{BudgetUsage, RunDisposition, RunOutcome};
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

impl RunInput {
    /// Start a fresh text invocation with a unique local input key.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::keyed_text("local", uuid::Uuid::new_v4().to_string(), text)
    }

    /// Create text input with a stable source and ID for Host-side deduplication.
    #[must_use]
    pub fn keyed_text(
        source: impl Into<String>,
        id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self::keyed(source, id, vec![Content::Text(text.into())])
    }

    /// Preserve the caller's stable source and ID for Host-side deduplication.
    #[must_use]
    pub fn keyed(source: impl Into<String>, id: impl Into<String>, content: Vec<Content>) -> Self {
        Self {
            key: InputKey {
                source: InputSource::new(source),
                input_id: InputId::new(id),
            },
            content,
        }
    }
}

impl From<&str> for RunInput {
    fn from(text: &str) -> Self {
        Self::text(text)
    }
}

impl From<String> for RunInput {
    fn from(text: String) -> Self {
        Self::text(text)
    }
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

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OmittedMediaKind {
    Image,
    Audio,
    Video,
    Document,
    ProviderFile,
}

/// Displayable reply material. Never carries inline media bytes or storage locators.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PublicResultPart {
    Text(String),
    Structured(serde_json::Value),
    Object {
        reference: ObjectRef,
        media_type: Option<String>,
        display_name: Option<String>,
    },
    MediaOmitted {
        kind: OmittedMediaKind,
        media_type: Option<String>,
        display_name: Option<String>,
    },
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
                    Content::Object {
                        reference,
                        media_type,
                        display_name,
                    } => PublicResultPart::Object {
                        reference: reference.clone(),
                        media_type: media_type.clone(),
                        display_name: display_name.clone(),
                    },
                    Content::Image { media_type, .. }
                    | Content::Audio { media_type, .. }
                    | Content::Video { media_type, .. } => {
                        let kind = match part {
                            Content::Image { .. } => OmittedMediaKind::Image,
                            Content::Audio { .. } => OmittedMediaKind::Audio,
                            _ => OmittedMediaKind::Video,
                        };
                        PublicResultPart::MediaOmitted {
                            kind,
                            media_type: Some(media_type.clone()),
                            display_name: None,
                        }
                    }
                    Content::Document {
                        media_type,
                        display_name,
                        ..
                    } => PublicResultPart::MediaOmitted {
                        kind: OmittedMediaKind::Document,
                        media_type: Some(media_type.clone()),
                        display_name: display_name.clone(),
                    },
                    Content::ProviderFile {
                        media_type,
                        display_name,
                        ..
                    } => PublicResultPart::MediaOmitted {
                        kind: OmittedMediaKind::ProviderFile,
                        media_type: media_type.clone(),
                        display_name: display_name.clone(),
                    },
                })
                .collect(),
        }
    }
}

/// Safe observations. Canonical replay parts and provider payload metadata stay in the driver.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RunObservation {
    RunStarted,
    /// Child observations have their own header while the enclosing event is sequenced by the root.
    Child {
        parent_run: RunId,
        header: EventHeader,
        observation: Box<RunObservation>,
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

pub enum RunEvent<O> {
    Observation {
        header: EventHeader,
        observation: RunObservation,
    },
    Result(Box<RunResultEvent<O>>),
}

pub struct RunResultEvent<O> {
    pub header: EventHeader,
    pub result: RunResult<O>,
}

pub struct RunResult<O> {
    pub outcome: RunOutcome,
    pub output: Option<O>,
    pub public_view: Option<serde_json::Value>,
    pub public_history: CanonicalHistory,
    pub usage: BudgetUsage,
    pub usage_snapshot: UsageSnapshot,
    pub pending_usage: PendingUsage,
    pub execution_obligations: Vec<crate::tools::ExecutionObligation>,
    pub checkpoint: crate::checkpoint::CheckpointHandle,
    pub steering: crate::steering::SteeringHandle,
    pub unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pub post_run: Option<PostRunSession>,
    pub deferred: Option<crate::tools::DeferredToolRequests>,
    /// Separate, opt-in private model context; not part of the public observation stream.
    pub settled_text_prefix: Option<super::SettledTextPrefix>,
}

/// The settled disposition and its typed output or continuation evidence.
#[non_exhaustive]
pub enum RunResultView<'a, O> {
    Completed(Option<&'a O>),
    Deferred(&'a crate::tools::DeferredToolRequests),
    ProviderSuspended,
    Failed(&'a SafeFailure),
    Cancelled,
}

impl<O> RunResult<O> {
    #[must_use]
    pub fn view(&self) -> RunResultView<'_, O> {
        match self.outcome.disposition() {
            RunDisposition::Completed => RunResultView::Completed(self.output.as_ref()),
            RunDisposition::Suspended => self
                .deferred
                .as_ref()
                .map_or(RunResultView::ProviderSuspended, RunResultView::Deferred),
            RunDisposition::Failed(error) => RunResultView::Failed(error),
            RunDisposition::Cancelled => RunResultView::Cancelled,
        }
    }

    /// Extract a completed business value. A completed live session can have no output.
    /// # Errors
    /// Returns the full terminal result when it did not produce a completed business value.
    pub fn into_output(mut self) -> Result<O, IntoOutputError<O>> {
        if matches!(self.outcome.disposition(), RunDisposition::Completed)
            && let Some(output) = self.output.take()
        {
            return Ok(output);
        }
        Err(IntoOutputError(Box::new(self)))
    }
}

/// A settled Run that did not return a completed business value.
pub struct IntoOutputError<O>(Box<RunResult<O>>);

impl<O> IntoOutputError<O> {
    #[must_use]
    pub fn result(&self) -> &RunResult<O> {
        &self.0
    }

    #[must_use]
    pub fn into_result(self) -> RunResult<O> {
        *self.0
    }

    #[must_use]
    pub fn failure(&self) -> Option<&SafeFailure> {
        match self.0.outcome.disposition() {
            RunDisposition::Failed(error) => Some(error),
            _ => None,
        }
    }
}

impl<O> std::fmt::Debug for IntoOutputError<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntoOutputError")
            .field("disposition", self.0.outcome.disposition())
            .finish_non_exhaustive()
    }
}

impl<O> std::fmt::Display for IntoOutputError<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.view() {
            RunResultView::Completed(_) => {
                f.write_str("The Run completed without a business value.")
            }
            RunResultView::Deferred(_) => f.write_str("The Run awaits deferred tool work."),
            RunResultView::ProviderSuspended => f.write_str("The model suspended the Run."),
            RunResultView::Failed(error) => std::fmt::Display::fmt(error, f),
            RunResultView::Cancelled => f.write_str("The Run was cancelled."),
        }
    }
}

impl<O> std::error::Error for IntoOutputError<O> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.failure().map(|error| error as _)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyed_text_preserves_caller_identity_and_content() {
        let input = RunInput::keyed_text("web", "message-1", "hello");
        assert_eq!(
            input,
            RunInput::keyed("web", "message-1", vec![Content::Text("hello".into())])
        );
        let local = RunInput::text("hello");
        assert_eq!(local.key.source, InputSource::new("local"));
        assert_ne!(RunInput::text("hello").key, local.key);
    }
}
