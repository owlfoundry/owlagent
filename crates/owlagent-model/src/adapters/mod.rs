//! First-party provider adapters and Host-scoped connection configuration.

mod auth;
mod endpoint;
mod http;
mod sse;
mod ws;

pub mod openai;

pub use auth::{AuthSource, CallbackAuth, ScopedHeaders, StaticApiKey};
pub use endpoint::{AuthorizedTarget, EndpointPolicy, TransportLimits};
