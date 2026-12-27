//! Canonical, executor-independent OwlAgent values and validators.
//!
//! Hosts and adapters supply scoped identities and evidence. These values preserve that evidence
//! for history, accounting and replay without dispatching work or granting authority.

/// A sendable, type-erased future returned by asynchronous SDK boundaries.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

mod error;
mod history;
mod id;
mod message;
mod network;
mod pricing;
mod usage;

pub use error::{
    EffectDisposition, ErrorKind, FailureCorrelation, RetryHint, SafeFailure, TerminalEffectOutcome,
};
pub use history::{
    CallBatch, CallReply, CallSlot, CallSlotKind, CanonicalHistory, FrontierEvidence, HistoryError,
    HistoryFrontier, PendingSlot, PendingSlotKind, UnansweredCall, validate_batch_for_request,
    validate_history,
};
pub use id::{
    BatchId, BlobIntegrity, BlobRef, BytesValue, CallKey, ContributionKey, CutId, ExecutionId,
    HistoryScope, InputId, InputKey, InputSource, LineageId, ModelAttemptId, ModelCallId,
    ModelCallIdError, ObjectRef, OccurrenceId, OperationId, ResponseId, RunId, SubmissionId,
    TargetOccurrence, ThreadId, UsageId, UsageRecordId,
};
pub use message::{
    Annotations, CallArguments, CallDisposition, Content, ContinuationSource, InstructionSource,
    MediaSource, MediaTiming, Message, ModelRequest, ModelResponse, NativeToolCallPart,
    NativeToolResultPart, OpaqueReplayArtifact, OutputCallPart, OutputSettlement, PartRange,
    PrivateReasoningPart, ProviderOrigin, PublicEncryptedReasoning, ReasoningTextKind, RequestPart,
    ResponsePart, ResponseStatus, RetryPromptSource, ThoughtSignaturePart, ToolCallPart,
    ToolReturnPart,
};
pub use network::{AddressDenied, PrivateNetworkAccess};
pub use pricing::{
    CostCatalog, CostCatalogSource, CurrencyCode, CurrencyCodeError, DecimalValueError,
    DimensionTariff, HostTariffCatalog, ModelCostInput, ModelCostQuote, NonNegativeDecimal,
    PriceContext, PriceContextError, PricingBand, PricingDecline, PricingMatcher,
    PricingProvenance, PricingRuleFamily, PricingTier, RoundingMode, RoundingPolicy,
    RoundingPrecisionError, RoundingStage, ServiceTier, evaluate_cost, evaluate_cost_rules,
};
pub use usage::{
    ContextBreakdown, ContextGroup, ContextGroupUsage, ContextItemUsage, ContextMeasurementError,
    ContextMeasurementMethod, ContextOccurrence, ContextTextKind, MAX_USAGE_RECORDS,
    MAX_USAGE_SNAPSHOT_BYTES, ModalityUsage, ModelUsageRecord, ModelUsageSource, RawUsageReport,
    RequestUsage, SubsetInclusion, UnmeasuredMedia, Usage, UsageAccumulator, UsageAccumulatorState,
    UsageCounter, UsageIntersections, UsageIssue, UsageIssueKind, UsageMergeError, UsageScope,
    UsageSnapshot, UsageUpdate, UsageUpdateMode, text_characters,
};
