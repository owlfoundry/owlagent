//! Host contracts for effect authorization, execution ownership, and Thread ordering.

#[cfg(feature = "codeact")]
pub use crate::capability::codeact::CodeActToolPolicy;

pub(crate) mod adapter;
pub use adapter::{ToolAdapter, ToolTransport};
pub use registration::ValidatedInvocation;
mod client;
pub(crate) mod deferred;
pub(crate) mod effect;
mod execution_capability;
mod interaction;
mod layer;
mod local_runtime;
pub use execution_capability::ToolExecutionCapability;
pub use local_runtime::{
    BlobBackedExecutionRecordStore, ExecutionAction, ExecutionAuthorizer, ExecutionRecordHead,
    ExecutionRecordPointer, ExecutionRecordStore, ExternalContractResolver,
    InMemoryExecutionRecordStore, LocalExecutionLimits, LocalExecutionSummary,
    LocalToolExecutionRuntime,
};
pub(crate) mod objects;
pub(crate) mod ordering;
pub(crate) mod permissions;
pub(crate) mod registration;
pub use layer::{BoundToolset, Inventory, TargetHandle, ToolsetLayer};
pub(crate) mod review;
pub(crate) mod runtime;
pub(crate) mod search;
pub(crate) mod surface;
pub use surface::{
    PreparedSurface, collect_host_toolset_instructions,
    collect_host_toolset_instructions_from_declarations,
};
mod typed;

pub use typed::{IntoToolOutput, Json, ToolCallContext};

pub use client::{ClientTool, ClientToolsCapability, ClientToolsInput};
pub use deferred::{
    AcceptedFeedback, ApprovalDecision, ApprovalProposal, ApprovalReason, DeferWhen, DeferredBatch,
    DeferredBinding, DeferredFeedback, DeferredRequest, DeferredRequestKind, DeferredRoute,
    DeferredTarget, DeferredToolEntry, DeferredToolRequests, DeferredToolResume,
    DeferredVerification, ExternalContract, ExternalDelivery, ExternalRequest, ExternalResult,
    ReplayEligibility,
};
pub use effect::{
    EffectEvidence, EffectGate, EffectIntent, EffectOwner, EffectPermit, EffectTarget, GateDecision,
};
pub use interaction::UserInteractionCapability;
pub use objects::{
    ObjectExport, ObjectExportAuthority, ObjectExportResolver, ObjectRefTools,
    ObjectReferencePublisher,
};
pub(crate) use ordering::CatalogBlocker;
pub use ordering::{
    AdmissionKey, CatalogDependency, DependencyDecision, ExecutionEntry, ExecutionObligation,
    ExecutionOwner, ExecutionState, OperationEvidence, OrderingPolicy, ThreadOrdering,
};
pub use permissions::{PermissionMode, ToolPermissions};
pub use registration::{
    DefinitionAuthority, ObjectFields, Tool, ToolDeclaration, ToolGroup, ToolOverride,
    ToolPresentation, ToolSource, Toolset,
};
pub(crate) use review::Assessment;
pub use review::{ModelToolReviewer, ReviewAction, ReviewPolicy, ReviewRule, Risk};
pub use review::{ReviewRequest, ToolReviewer};
pub use runtime::{
    AdmissionDecision, AdmissionRequest, AdmissionStatus, CloseStatus, ExecutionControl,
    ExecutionLease, ExecutionStatus, ExternalAdmission, Foreground, OwnedInvocation,
    ReleaseReceipt, RetainedResult, ToolExecutionRuntime,
};
