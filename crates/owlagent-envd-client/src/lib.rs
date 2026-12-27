//! Client boundary for the `a13n-envd` Environment Interface Protocol (EIP v1).
//!
//! EIP supplies the wire contract; transports are client bindings of that contract.

/// Reviewed EIP protocol generation targeted by this crate.
pub const EIP_VERSION: u8 = 1;

pub mod eipd;
pub mod esf1;
pub mod inventory;
pub mod protocol;
mod schema;
pub mod session;
pub mod transport;
pub mod tunnel;

pub use protocol::{
    EgressDestinations, EgressSecret, EgressSecretStatus, EgressStatus, EgressUpdateParams,
};
