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

/// AG-UI custom projection of an external ACP observation. The adapter owns
/// this namespace; neither the event name nor AG-UI metadata goes on ACP wire.
#[cfg(feature = "acp")]
pub struct AcpCustomEvent<'a> {
    pub name: &'static str,
    pub value: &'a owlagent_harness::subagents::acp::Observation,
}

#[cfg(feature = "acp")]
#[must_use]
pub const fn acp_custom_event(
    value: &owlagent_harness::subagents::acp::Observation,
) -> AcpCustomEvent<'_> {
    AcpCustomEvent {
        name: "owlagent.acp.observation",
        value,
    }
}

#[cfg(feature = "acp")]
pub const ACP_MESSAGE_METADATA_KEY: &str = "owlagent.acp";
