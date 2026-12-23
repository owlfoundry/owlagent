//! Database-free storage boundaries for OwlAgent.
//!
//! Hosts choose persistence. State, immutable objects, and memory have separate owners.

use std::{future::Future, pin::Pin};

mod error;
pub use error::StoreError;

/// One asynchronous store operation, usable through a trait object on the Host's executor.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

/// Boundary for `StateBlobStore`, externalized binary content, and inline subagent snapshots.
pub mod state;

/// Boundary for `ObjectStore`, `owlagent-object://obj_*`, and object reference transport.
pub mod object;

/// Boundaries for `FileMemoryStore` and `RecordMemoryStore`.
pub mod memory {}

/// Portable in-memory and local-directory reference stores.
pub mod reference;
