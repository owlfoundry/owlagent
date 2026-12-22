//! Process-local AG-UI 1.0 observations for the OwlAgent harness.
//!
//! This crate owns display projection. Hosts supply persistence and network transport.

/// Namespace reserved for OwlAgent-specific AG-UI `CUSTOM` event names.
pub const CUSTOM_EVENT_PREFIX: &str = "owlagent.";

/// Boundary for `HarnessAguiObserver` and `HarnessAguiStreamObserver`.
pub mod observer {}

/// Boundary for `DisplayFold`, incremental display item patches, and atomic `resume()`.
pub mod display {}
