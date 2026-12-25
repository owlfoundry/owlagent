//! Process-local AG-UI 1.0 observations for the OwlAgent harness.
//!
//! This crate owns wire projection. Hosts supply audience policy, persistence and transport.

#[cfg(feature = "acp")]
pub mod acp;
pub mod consumer;
pub mod extension;
pub mod fragment;
pub mod observer;
pub mod processor;
mod transaction;
pub mod wire;

pub use observer::{AguiObservationError, HarnessAguiObserver, HarnessAguiStreamObserver};
pub use processor::AguiEventProcessor;

/// Namespace reserved for OwlAgent-specific AG-UI `CUSTOM` event names.
pub const CUSTOM_EVENT_PREFIX: &str = "owlagent.";

/// Transient AG-UI `CUSTOM` event for an authorized desktop viewer.
///
/// # Errors
/// Returns an error if the overlay cannot be serialized.
#[cfg(feature = "realtime")]
pub fn overlay_custom_event(
    value: &owlagent_harness::realtime::OverlaySnapshot,
) -> Result<wire::Event, serde_json::Error> {
    Ok(wire::Event::Custom {
        name: "owlagent.desktop.overlay".into(),
        value: serde_json::to_value(value)?,
        header: wire::BaseEvent::default(),
        subagent_run_id: None,
    })
}

/// Reserved boundary for the incremental display fold and continuation.
pub mod display {}

#[cfg(feature = "acp")]
pub const ACP_MESSAGE_METADATA_KEY: &str = "owlagent.acp";
