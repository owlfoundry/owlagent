//! Host contracts for effect authorization, execution ownership, and Thread ordering.

pub(crate) mod effect;
pub(crate) mod ordering;
pub(crate) mod runtime;

pub use effect::{
    EffectEvidence, EffectGate, EffectIntent, EffectOwner, EffectPermit, EffectTarget, GateDecision,
};
pub use ordering::{
    AdmissionKey, DependencyDecision, ExecutionEntry, ExecutionObligation, ExecutionOwner,
    ExecutionState, OperationEvidence, OrderingPolicy, ThreadOrdering,
};
pub use runtime::{
    Admission, AdmissionDecision, AdmissionStatus, CloseStatus, ExecutionControl, ExecutionLease,
    ExecutionStatus, Foreground, OwnedInvocation, ReleaseReceipt, RetainedResult,
    ToolExecutionRuntime,
};
