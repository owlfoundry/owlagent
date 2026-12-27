//! Capability declarations, portable state, and independent post-Run work.

#[cfg(feature = "browser")]
pub mod browser;
pub mod builtin;
pub use builtin::*;
#[cfg(feature = "codeact")]
pub mod codeact;
#[cfg(feature = "codeact")]
pub use codeact::{CodeActCapability, CodeActRuntime};
pub(crate) mod chain;
pub mod file_memory;
pub use chain::*;
mod lifecycle;
pub(crate) mod memory;
pub mod record_memory;
pub use memory::MemoryAccess;
pub mod media;
pub mod objects;
pub use objects::ObjectStoreCapability;
mod post_run;
mod state;

#[cfg(feature = "browser")]
pub use lifecycle::BrowserRequirement;
pub use lifecycle::{
    Binding, BoundCapability, Capability, CapabilityId, CapabilityRequirements, Ordering, Position,
    ResourceRequirement, Services, TypedCapabilityInput,
};
pub use post_run::{
    PostRunContext, PostRunIssue, PostRunOutcome, PostRunParticipant, PostRunSession, SettledFacts,
};
pub use state::{CapabilityState, Namespace, StateCodec, StateEnvelopeError};

pub(crate) use lifecycle::FrozenCapability;
pub(crate) use post_run::PostRunParticipants;

pub(crate) use state::FrozenCodec;
