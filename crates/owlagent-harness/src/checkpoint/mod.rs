//! Detached Run frontiers and Host-owned checkpoint publication.

pub(crate) mod blobs;
pub(crate) mod restore;
mod sink;
mod state;
mod withdrawal;

pub use restore::{
    ContinuationBinding, ReattachedGeneration, RestoreAuthority, RestorePendingInput,
    RestoreRequest,
};
pub use sink::{
    BoundarySink, CheckpointHandle, CheckpointStatus, DeferredClaim, Publication,
    PublicationReceipt, PublicationSelection,
};
pub use state::{
    BoundaryKind, CheckpointCandidate, CheckpointCompatibility, EffectFrontier, Frontier,
    HarnessState, NextModel, PendingInput, PortableState,
};
pub use withdrawal::{WithdrawalCandidate, WithdrawalProof};

pub(crate) use state::{Format, state_failure};
