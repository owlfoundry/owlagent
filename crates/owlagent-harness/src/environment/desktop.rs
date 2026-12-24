//! Native desktop ports. Providers attest frame geometry and own native observation handles.

use bytes::Bytes;
use owlagent_model::{CancellationToken, ModelFuture};

use super::{Action, EnvironmentError, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScreenCapture {
    pub max_fps: u8,
    pub max_long_edge: u16,
    pub suppress_unchanged: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisplayGeometry {
    pub display: String,
    pub origin: [i32; 2],
    pub extent: [u32; 2],
    pub image_size: [u32; 2],
}

pub struct DesktopFrame {
    pub jpeg: Bytes,
    pub geometry: DisplayGeometry,
}

pub trait ScreenStream: Send {
    fn next(&mut self, cancel: CancellationToken) -> ModelFuture<'_, Result<Option<DesktopFrame>>>;
    fn close(&mut self) -> ModelFuture<'_, Result<()>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComputerObservation {
    pub id: String,
    pub geometry: DisplayGeometry,
}

pub enum NativeInput {
    /// A point in the delivered image, mapped through the provider's verified native geometry.
    Move {
        x: u32,
        y: u32,
    },
    Click {
        x: u32,
        y: u32,
    },
    Key {
        key: String,
    },
    Text {
        text: String,
    },
}

impl NativeInput {
    pub(crate) const fn action(&self) -> Action {
        match self {
            Self::Move { .. } | Self::Click { .. } => Action::DesktopPointer,
            Self::Key { .. } | Self::Text { .. } => Action::DesktopKeyboard,
        }
    }
}

pub(crate) type Dispatch<'a> = dyn FnMut() -> Result<()> + 'a;

/// One synchronous dispatch boundary for native input. Await provider capacity before committing.
pub struct InputPermit<'a>(pub(crate) &'a (dyn Fn(&mut Dispatch<'_>) -> Result<()> + Sync));

impl InputPermit<'_> {
    /// # Errors
    /// A stale/denied target or a native dispatch failure.
    pub fn commit(self, mut send: impl FnMut() -> Result<()>) -> Result<()> {
        (self.0)(&mut send)
    }
}

impl DisplayGeometry {
    pub(crate) fn verify(&self, display: &str) -> Result<()> {
        if self.display != display || self.extent.contains(&0) || self.image_size.contains(&0) {
            return Err(EnvironmentError::Stale);
        }
        Ok(())
    }
}
