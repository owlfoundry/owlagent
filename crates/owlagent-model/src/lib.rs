//! Model and provider boundaries for OwlAgent.
//!
//! A Model prepares and streams one route-bound generation under Host admission.

mod admission;
pub mod interface;
mod profile;
mod projection;
mod stream;

/// In-memory Models and deterministic stream and schema fixtures.
#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use admission::{
    AdmissionGuard, AdmittedGeneration, BudgetDisposition, ContinuationRebindProof,
    DispatchEvidence, GenerationAdmission, GenerationAdmissionRequest, GenerationBinding,
    GenerationEvidence, GenerationLimits, GenerationPath, NewGenerationReason, PendingGeneration,
    PreDispatchReuseProof, RequestBudget, UsageWriterFence,
};
pub use interface::{
    CancellationToken, DispatchError, DispatchFailure, DispatchObservation, DispatchRequest,
    DispatchStream, EstablishError, LocatorTarget, MediaTarget, Model, ModelFuture, ModelStream,
    ModelStreamOutcome, ModelStreamRequest, PartTarget, PrimaryFailureCause, PrimaryFailureKind,
    ProviderEventStream, Rejection, ResponseCandidate, ReuseAuthorization, StreamDisposition,
    StreamMetadata, Transport, establish,
};
pub use profile::{
    ModelCapabilities, ModelProfile, ModelProfileOverride, ModelRoute, ModelSelector, Provider,
    ProviderCatalog, RouteAuthorization, RunModelResolver, Support,
};
pub use projection::{
    CacheTtl, Deferral, HeaderPolicy, InstructionOverlay, InstructionStability, OutputRequirement,
    PreparedModelRequest, ProjectionOptions, PromptCacheConfig, PromptCacheRetention,
    ReplayRequirements, RequestSettings, ToolAddition, ToolChoice, ToolKind, ToolSchemaSpec,
    ToolSearch, TransientInstruction, prepare,
};
pub use recovery::{FreshPlan, GenerationProjector, ModelFallback, SelfHealingModel};
pub use stream::{
    DetachedAssemblerState, FinishReason, Metadata, ModelStreamEvent, NativeEffectEvidence,
    PartDelta, PartId, PartKind, PartValue, ProviderEvent, ProviderSuspension, ReplayBytes,
    StreamAssembler, SuspensionRequirements, normalize_usage,
};

fn failure(
    kind: owlagent_core::ErrorKind,
    code: &str,
    message: &str,
) -> owlagent_core::SafeFailure {
    owlagent_core::SafeFailure {
        kind,
        code: code.into(),
        message: message.into(),
        correlation: None,
        retry_hint: None,
        effect: None,
    }
}

/// Boundary for provider-specific HTTP and SSE adapters.
pub mod adapters;
#[cfg(feature = "realtime")]
pub use adapters::openai::realtime;

/// Boundary for `SelfHealingModel` and provider-specific recovery.
pub mod recovery;

/// Boundary for optional provider OAuth integration.
#[cfg(feature = "oauth")]
pub mod oauth;
