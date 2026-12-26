//! Host contracts for effect authorization, execution ownership, and Thread ordering.

#[cfg(feature = "codeact")]
pub use crate::capability::codeact::CodeActToolPolicy;

mod client;
pub(crate) mod deferred;
pub(crate) mod effect;
mod interaction;
pub(crate) mod objects;
pub(crate) mod ordering;
pub(crate) mod permissions;
pub(crate) mod registration;
pub(crate) mod review;
pub(crate) mod runtime;
pub(crate) mod search;
pub(crate) mod surface;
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
    ObjectFields, Tool, ToolDeclaration, ToolGroup, ToolOverride, ToolPresentation, ToolSource,
    Toolset,
};
pub(crate) use review::{Assessment, ReviewRequest};
pub use review::{ReviewAction, ReviewPolicy, ReviewRule, Risk, ToolReviewer};
pub use runtime::{
    AdmissionDecision, AdmissionRequest, AdmissionStatus, CloseStatus, ExecutionControl,
    ExecutionLease, ExecutionStatus, ExternalAdmission, Foreground, OwnedInvocation,
    ReleaseReceipt, RetainedResult, ToolExecutionRuntime,
};
