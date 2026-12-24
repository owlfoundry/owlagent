//! Capability declarations, portable state, and independent post-Run work.

#[cfg(feature = "browser")]
pub mod browser;
mod lifecycle;
pub mod media;
pub mod objects;
pub use objects::ObjectStoreCapability;
mod post_run;
mod state;

pub use lifecycle::{
    Capability, CapabilityBinding, CapabilityId, CapabilityRequirements, ResourceRequirement,
};
pub use post_run::{
    PostRunContext, PostRunIssue, PostRunOutcome, PostRunParticipant, PostRunSession, SettledFacts,
};
pub use state::{CapabilityState, Namespace, StateCodec, StateEnvelopeError};

pub(crate) use lifecycle::FrozenCapability;
pub(crate) use post_run::PostRunParticipants;

pub(crate) use state::FrozenCodec;
