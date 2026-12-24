//! Process-local AG-UI 1.0 observations for the OwlAgent harness.
//!
//! This crate owns display projection. Hosts supply persistence and network transport.

/// Namespace reserved for OwlAgent-specific AG-UI `CUSTOM` event names.
pub const CUSTOM_EVENT_PREFIX: &str = "owlagent.";

/// Boundary for `HarnessAguiObserver` and `HarnessAguiStreamObserver`.
pub mod observer {}

/// Transient AG-UI `CUSTOM` event data for an authorized desktop viewer.
#[cfg(feature = "realtime")]
pub struct OverlayCustomEvent<'a> {
    pub name: &'static str,
    pub value: &'a owlagent_harness::realtime::OverlaySnapshot,
}

#[cfg(feature = "realtime")]
#[must_use]
pub const fn overlay_custom_event(
    value: &owlagent_harness::realtime::OverlaySnapshot,
) -> OverlayCustomEvent<'_> {
    OverlayCustomEvent {
        name: "owlagent.desktop.overlay",
        value,
    }
}

/// Boundary for `DisplayFold`, incremental display item patches, and atomic `resume()`.
pub mod display {}
