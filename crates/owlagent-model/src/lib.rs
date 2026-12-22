//! Model and provider boundaries for OwlAgent.
//!
//! This scaffold reserves the model surface without choosing a provider or a transport stack.

/// Boundary for `Model`, `Provider`, profiles, and request, response, and stream contracts.
pub mod interface {}

/// Boundary for provider-specific HTTP and SSE adapters.
pub mod adapters {}

/// Boundary for `SelfHealingModel` and provider-specific recovery.
pub mod recovery {}

/// Boundary for optional provider OAuth integration.
#[cfg(feature = "oauth")]
pub mod oauth {}
