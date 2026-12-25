//! First-party provider adapters and Host-scoped connection configuration.

mod auth;
pub(crate) mod endpoint;
mod generate;
mod history;
mod http;
mod output;
mod replay;
mod sse;
#[cfg(feature = "oauth")]
mod unauthorized;
mod ws;

pub mod anthropic;
pub mod google;
pub mod openai;

pub use auth::{AuthSource, CallbackAuth, ScopedHeaders, StaticApiKey};
pub use endpoint::{AuthorizedTarget, EndpointPolicy, TransportLimits};
#[doc(hidden)]
pub use endpoint::{GuardedResolver, check_literal, is_address_denied};
