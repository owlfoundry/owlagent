//! Host contracts for effect authorization, execution ownership, and Thread ordering.

pub(crate) mod effect;
pub(crate) mod objects;
pub(crate) mod ordering;
pub(crate) mod permissions;
pub(crate) mod registration;
pub(crate) mod review;
pub(crate) mod runtime;
pub(crate) mod search;
pub(crate) mod surface;

pub use effect::{
    EffectEvidence, EffectGate, EffectIntent, EffectOwner, EffectPermit, EffectTarget, GateDecision,
};
pub use objects::{ObjectExport, ObjectExportAuthority, ObjectExportResolver, ObjectRefTools};
pub use ordering::{
    AdmissionKey, DependencyDecision, ExecutionEntry, ExecutionObligation, ExecutionOwner,
    ExecutionState, OperationEvidence, OrderingPolicy, ThreadOrdering,
};
pub use permissions::{PermissionMode, ToolPermissions};
pub use registration::{
    ObjectFields, Tool, ToolDeclaration, ToolGroup, ToolOverride, ToolPresentation, ToolSource,
    Toolset,
};
pub use review::{
    Assessment, ReviewAction, ReviewPolicy, ReviewRequest, ReviewRule, Risk, ToolReviewer,
};
pub use runtime::{
    Admission, AdmissionDecision, AdmissionStatus, CloseStatus, ExecutionControl, ExecutionLease,
    ExecutionStatus, Foreground, OwnedInvocation, ReleaseReceipt, RetainedResult,
    ToolExecutionRuntime,
};
