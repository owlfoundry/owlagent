//! One realtime Run's transient desktop and overlay surfaces.

pub(crate) mod desktop;
mod overlay;

pub use crate::run::realtime::{LiveHandle, LiveOutput, LiveSession};

pub use desktop::{
    ComputerBatch, DesktopController, DesktopGrant, DesktopMode, DesktopShare, FrameDelivery,
    InputBatch, InputReportSubscription, InputStep, LiveDesktopConfig,
};
pub use overlay::{
    OverlayCapability, OverlayItem, OverlaySnapshot, OverlaySubscription, OverlayTarget,
    OverlayUpdate, OverlayView, OverlayViewer, Point,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DesktopError {
    #[error("desktop_denied")]
    Denied,
    #[error("desktop_unsupported")]
    Unsupported,
    #[error("stale_mount")]
    StaleMount,
    #[error("desktop_frame_required")]
    FrameRequired,
    #[error("desktop_input_blocked")]
    InputBlocked,
    #[error("desktop_input_unknown")]
    InputUnknown,
    #[error("desktop_invalid_input")]
    InvalidInput,
    #[error("desktop_invalid_frame")]
    InvalidFrame,
    #[error("desktop_invalid_overlay")]
    InvalidOverlay,
    #[error("desktop_closed")]
    Closed,
}

impl From<crate::environment::EnvironmentError> for DesktopError {
    fn from(value: crate::environment::EnvironmentError) -> Self {
        use crate::environment::EnvironmentError as Error;
        match value {
            Error::Denied => Self::Denied,
            Error::Unsupported => Self::Unsupported,
            Error::Selection | Error::Stale => Self::StaleMount,
            Error::Cancelled => Self::Closed,
            _ => Self::InputBlocked,
        }
    }
}

#[cfg(test)]
mod tests;
