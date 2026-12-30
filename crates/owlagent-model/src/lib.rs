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
    CancellationToken, DispatchDisposition, DispatchError, DispatchObservation, DispatchRequest,
    DispatchStream, EstablishError, LocatorTarget, MediaTarget, Model, ModelFuture, ModelStream,
    ModelStreamOutcome, ModelStreamRequest, PartTarget, PrimaryFailureCause, PrimaryFailureKind,
    ProviderEventStream, Rejection, ResponseCandidate, ReuseAuthorization, StreamDisposition,
    StreamMetadata, Transport, establish,
};
mod binding;
pub use binding::{EgressPolicy, ModelAdapter, ModelBinding};

pub use profile::{
    ModelCapabilities, ModelProfile, ModelProfileOverride, ModelRoute, ModelSelector, Provider,
    ProviderCatalog, RouteAuthorization, RunModelResolver, Support,
};
pub use projection::{
    CacheTtl, Deferral, HeaderPolicy, InstructionOverlay, InstructionStability, OutputRequirement,
    PreparedModelRequest, ProjectionOptions, PromptCacheConfig, PromptCacheRetention,
    ProviderFileAuthorizer, ReasoningMode, ReplayRequirements, RequestSettings, Strictness,
    ToolAddition, ToolChoice, ToolDefinition, ToolSearch, TransientInstruction, prepare,
    validate_media_url,
};
pub use recovery::{FallbackPolicy, RecoveryPolicy, RecoveryProposal, SelfHealingPolicy};
pub use stream::{
    DetachedAssemblerState, FinishReason, ModelStreamEvent, NativeEffectEvidence, PartDelta,
    PartId, PartKind, PartValue, ProviderEvent, ProviderMetadataUpdate, ProviderSuspension,
    ReplayBytes, StreamAssembler, SuspensionRequirements, normalize_usage,
};

use owlagent_core::{ErrorKind, SafeFailure};

fn failure(kind: ErrorKind, code: &str, message: &str) -> SafeFailure {
    SafeFailure::new(kind, code, message)
}

/// Boundary for provider-specific HTTP and SSE adapters.
pub mod adapters;
mod discovery;
pub use discovery::{
    ApiProvider, ConnectionError, DiscoveredModel, DiscoveryOptions, ProbeOptions, discover_models,
    probe_connection,
};
#[cfg(feature = "realtime")]
pub mod realtime;

/// Side-effect-free generation recovery policies.
pub mod recovery;

/// Boundary for optional provider OAuth integration.
#[cfg(feature = "oauth")]
pub mod oauth;
