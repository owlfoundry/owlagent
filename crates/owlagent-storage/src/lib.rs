//! Database-free storage boundaries for OwlAgent.
//!
//! Hosts choose persistence. State, immutable objects, and memory have separate owners.

/// Boundary for `StateStore`, externalized binary content, and inline subagent snapshots.
pub mod state {}

/// Boundary for `ObjectStore`, `owlagent-object://obj_*`, and object reference transport.
pub mod object {}

/// Boundaries for `FileMemoryStore` and `RecordMemoryStore`.
pub mod memory {}

/// Boundary for portable in-memory and local reference stores.
pub mod reference {}
