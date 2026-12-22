//! Client boundary for the `a13n-envd` Environment Interface Protocol (EIP v1).
//!
//! EIP supplies the wire contract; transports are client bindings of that contract.

/// Reviewed EIP protocol generation targeted by this crate.
pub const EIP_VERSION: u8 = 1;

/// Boundary for EIP request and response types.
pub mod protocol {}

/// Boundaries for HTTP, reverse WebSocket, and stdio client bindings.
pub mod transport {}
