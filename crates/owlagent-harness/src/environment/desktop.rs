//! Native desktop ports. Providers attest frame geometry and own native observation handles.

use bytes::Bytes;
#[cfg(feature = "realtime")]
use owlagent_core::BoxFuture;
use owlagent_core::{OperationId, TerminalEffectOutcome};
#[cfg(feature = "realtime")]
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};

use super::{Action, EnvironmentError, Result};

#[cfg(feature = "realtime")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScreenCapture {
    pub max_fps: u8,
    pub max_long_edge: u16,
    pub suppress_unchanged: bool,
}

#[cfg(feature = "realtime")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisplayGeometry {
    pub display: String,
    pub evidence: FrameGeometry,
    pub image_size: [u32; 2],
}

#[cfg(feature = "realtime")]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FrameGeometry {
    Native {
        geometry: NativeGeometry,
    },
    #[cfg(feature = "envd")]
    Envd {
        proof: EnvdFrameProof,
    },
}

#[cfg(feature = "realtime")]
impl FrameGeometry {
    /// Attach evidence from a native desktop provider.
    #[must_use]
    pub const fn native(geometry: NativeGeometry) -> Self {
        Self::Native { geometry }
    }
}

/// This proof is minted only for an ESF1 frame owned by the Envd screen adapter.
#[cfg(all(feature = "realtime", feature = "envd"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct EnvdFrameProof(#[serde(skip)] pub(super) ());

#[cfg(feature = "realtime")]
pub struct DesktopFrame {
    pub jpeg: Bytes,
    pub geometry: DisplayGeometry,
}

#[cfg(feature = "realtime")]
pub trait ScreenStream: Send {
    fn next(&mut self, cancel: CancellationToken) -> BoxFuture<'_, Result<Option<DesktopFrame>>>;
    fn close(&mut self) -> BoxFuture<'_, Result<()>>;
}

type CommitFence = dyn FnMut(&mut dyn FnMut() -> Result<bool>) -> Result<bool> + Send;

/// Owned one-shot admission fence, moved to the provider's actual send boundary.
pub struct InputPermit(Option<Box<CommitFence>>);

impl InputPermit {
    pub(crate) fn new(
        fence: impl FnMut(&mut dyn FnMut() -> Result<bool>) -> Result<bool> + Send + 'static,
    ) -> Self {
        Self(Some(Box::new(fence)))
    }

    /// # Errors
    /// Returns refusal from the fence or an error from `send`.
    pub fn commit(mut self, mut send: impl FnMut() -> Result<()>) -> Result<()> {
        let mut result = Ok(());
        self.try_commit(|| {
            result = send();
            Ok(true)
        })?;
        result
    }

    // Pipe writers can discover backpressure only when trying the first write.
    // Pending does not consume the fence; recheck all authority on the next poll.
    pub(crate) fn try_commit(&mut self, mut send: impl FnMut() -> Result<bool>) -> Result<bool> {
        let fence = self.0.as_mut().ok_or(super::EnvironmentError::Denied)?;
        let result = fence(&mut send);
        if !matches!(result, Ok(false)) {
            self.0 = None;
        }
        result
    }
}

#[cfg(feature = "realtime")]
impl DisplayGeometry {
    pub(crate) fn verify(&self, display: &str) -> Result<()> {
        let valid = match self.evidence {
            FrameGeometry::Native { geometry } => !geometry.extent.contains(&0),
            #[cfg(feature = "envd")]
            FrameGeometry::Envd { .. } => true,
        };
        if self.display != display || !valid || self.image_size.contains(&0) {
            return Err(EnvironmentError::Stale);
        }
        Ok(())
    }
}

/// Coordinate space declared by the picture the caller received. Providers take image pixels.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateSpace {
    #[default]
    Pixels,
    #[serde(rename = "normalized_1000")]
    Normalized1000,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Point {
    pub x: u32,
    pub y: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Region {
    pub left: u32,
    pub top: u32,
    pub right: u32,
    pub bottom: u32,
}

impl CoordinateSpace {
    /// Convert a validated point to the original image's pixel indices.
    ///
    /// # Errors
    /// Rejects out-of-range coordinates and empty images.
    pub fn point(self, point: Point, [width, height]: [u32; 2]) -> Result<Point> {
        let axis = |coordinate: u32, size: u32| match self {
            Self::Pixels if coordinate < size => Ok(coordinate),
            Self::Normalized1000 if size > 0 && coordinate <= 1000 => {
                Ok(scaled(coordinate, size, false).min(size - 1))
            }
            _ => Err(EnvironmentError::InvalidArguments),
        };
        Ok(Point {
            x: axis(point.x, width)?,
            y: axis(point.y, height)?,
        })
    }

    /// Convert a nonempty half-open box in the original image. Upper edges round up.
    ///
    /// # Errors
    /// Rejects reversed, empty and out-of-range boxes.
    pub fn region(self, region: Region, [width, height]: [u32; 2]) -> Result<Region> {
        let bounds = |low: u32, high: u32, size: u32| {
            if low >= high || size == 0 {
                return Err(EnvironmentError::InvalidArguments);
            }
            match self {
                Self::Pixels if high <= size => Ok((low, high)),
                Self::Normalized1000 if high <= 1000 => {
                    Ok((scaled(low, size, false), scaled(high, size, true)))
                }
                _ => Err(EnvironmentError::InvalidArguments),
            }
        };
        let (left, right) = bounds(region.left, region.right, width)?;
        let (top, bottom) = bounds(region.top, region.bottom, height)?;
        Ok(Region {
            left,
            top,
            right,
            bottom,
        })
    }
}

fn scaled(value: u32, size: u32, up: bool) -> u32 {
    let numerator = u64::from(value) * u64::from(size);
    let scaled = if up {
        numerator.div_ceil(1000)
    } else {
        numerator / 1000
    };
    u32::try_from(scaled).expect("bounded by image dimension")
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Button {
    #[default]
    Left,
    Right,
    Middle,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScrollUnit {
    #[default]
    Pixels,
    Steps,
}

impl ScrollUnit {
    #[must_use]
    pub const fn limit(self) -> i32 {
        match self {
            Self::Pixels => 10_000,
            Self::Steps => 100,
        }
    }
}

pub const MAX_TEXT_BYTES: usize = 16_384;
pub const DEFAULT_DIMENSION: u16 = 1280;
pub const KEYS: &[&str] = &[
    "a",
    "b",
    "c",
    "d",
    "e",
    "f",
    "g",
    "h",
    "i",
    "j",
    "k",
    "l",
    "m",
    "n",
    "o",
    "p",
    "q",
    "r",
    "s",
    "t",
    "u",
    "v",
    "w",
    "x",
    "y",
    "z",
    "0",
    "1",
    "2",
    "3",
    "4",
    "5",
    "6",
    "7",
    "8",
    "9",
    "=",
    "-",
    "[",
    "]",
    "'",
    ";",
    "\\",
    ",",
    "/",
    ".",
    "`",
    "meta",
    "control",
    "alt",
    "shift",
    "enter",
    "tab",
    "escape",
    "space",
    "backspace",
    "delete",
    "left",
    "right",
    "up",
    "down",
    "home",
    "end",
    "page_up",
    "page_down",
    "f1",
    "f2",
    "f3",
    "f4",
    "f5",
    "f6",
    "f7",
    "f8",
    "f9",
    "f10",
    "f11",
    "f12",
];

/// A single native action. Pointer variants use a separate provider-owned anchor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputerInput {
    Click {
        point: Point,
        button: Button,
        count: u8,
    },
    Move {
        point: Point,
    },
    Drag {
        start: Point,
        end: Point,
        button: Button,
        duration_ms: u16,
    },
    Scroll {
        point: Point,
        delta_x: i32,
        delta_y: i32,
        unit: ScrollUnit,
    },
    TypeText {
        text: String,
    },
    PressKeys {
        keys: Vec<String>,
    },
}

impl ComputerInput {
    #[must_use]
    pub const fn action(&self) -> Action {
        match self {
            Self::Click { .. } => Action::ComputerClick,
            Self::Move { .. } => Action::ComputerMove,
            Self::Drag { .. } => Action::ComputerDrag,
            Self::Scroll { .. } => Action::ComputerScroll,
            Self::TypeText { .. } => Action::ComputerTypeText,
            Self::PressKeys { .. } => Action::ComputerPressKeys,
        }
    }

    #[must_use]
    pub const fn needs_anchor(&self) -> bool {
        !matches!(self, Self::TypeText { .. } | Self::PressKeys { .. })
    }

    /// # Errors
    /// Rejects coordinates outside the image's advertised bounds.
    pub fn into_pixels(mut self, coordinates: CoordinateSpace, size: [u32; 2]) -> Result<Self> {
        let convert = |point: &mut Point| -> Result<()> {
            *point = coordinates.point(*point, size)?;
            Ok(())
        };
        match &mut self {
            Self::Click { point, .. } | Self::Move { point } | Self::Scroll { point, .. } => {
                convert(point)?;
            }
            Self::Drag { start, end, .. } => {
                convert(start)?;
                convert(end)?;
            }
            Self::TypeText { .. } | Self::PressKeys { .. } => {}
        }
        Ok(self)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ComputerDisplay {
    pub target_id: String,
    pub name: String,
    pub width: u32,
    pub height: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ComputerDescription {
    pub targets: Vec<ComputerDisplay>,
    pub observe_ready: bool,
    pub input_ready: bool,
    pub scroll_units: Vec<ScrollUnit>,
}

/// A native handle scoped to one provider execution, never serialized to the model.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComputerAnchor {
    pub id: String,
    pub target_id: String,
    pub image_size: [u32; 2],
    pub native: Option<NativeGeometry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct NativeGeometry {
    pub origin: [i32; 2],
    pub extent: [u32; 2],
}

pub struct ComputerImage {
    pub jpeg: Bytes,
    pub size: [u32; 2],
}

pub struct ObservedComputer {
    pub anchor: ComputerAnchor,
    pub image: ComputerImage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputerEffect {
    NotExecuted,
    Executed,
    Partial,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ComputerReceipt {
    pub operation_id: OperationId,
    pub outcome: TerminalEffectOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ComputerActionResult {
    pub receipt: ComputerReceipt,
    pub effect: ComputerEffect,
    pub input_cleanup_complete: bool,
}

impl ComputerActionResult {
    #[must_use]
    pub fn succeeded(&self) -> bool {
        self.receipt.outcome == TerminalEffectOutcome::Succeeded
            && self.effect == ComputerEffect::Executed
            && self.input_cleanup_complete
    }

    #[must_use]
    pub fn input_uncertain(&self) -> bool {
        !self.input_cleanup_complete
            || matches!(
                self.effect,
                ComputerEffect::Partial | ComputerEffect::Unknown
            )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ClipboardRead {
    Text { text: String },
    NoContent,
    NoText,
}

// Verify the JPEG envelope and dimensions without decoding or buffering its pixels.
pub(crate) fn jpeg_size(data: &[u8]) -> Option<[u32; 2]> {
    let mut data = data.strip_prefix(&[0xff, 0xd8])?;
    let mut dimensions = None;
    let mut scanned = false;
    loop {
        data = data.strip_prefix(&[0xff])?;
        while let Some(rest) = data.strip_prefix(&[0xff]) {
            data = rest;
        }
        let (&marker, segment) = data.split_first()?;
        if marker == 0xd9 {
            return (scanned && segment.is_empty())
                .then_some(dimensions)
                .flatten();
        }
        if matches!(marker, 0x00 | 0xd0..=0xd8) {
            return None;
        }
        let length = usize::from(u16::from_be_bytes(segment.get(..2)?.try_into().ok()?));
        let (body, rest) = segment.split_at_checked(length)?;
        if length < 2 {
            return None;
        }
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
            let h = u16::from_be_bytes(body.get(3..5)?.try_into().ok()?);
            let w = u16::from_be_bytes(body.get(5..7)?.try_into().ok()?);
            let components = usize::from(*body.get(7)?);
            if h == 0
                || w == 0
                || components == 0
                || length != 8 + 3 * components
                || dimensions.is_some()
            {
                return None;
            }
            dimensions = Some([w.into(), h.into()]);
        }
        data = rest;
        if marker == 0xda {
            dimensions?;
            let components = usize::from(*body.get(2)?);
            if components == 0 || length != 6 + 2 * components {
                return None;
            }
            let mut has_data = false;
            loop {
                let next = data.iter().position(|byte| *byte == 0xff)?;
                has_data |= next != 0;
                data = &data[next..];
                match *data.get(1)? {
                    0x00 | 0xd0..=0xd7 => {
                        has_data |= data[1] == 0x00;
                        data = &data[2..];
                    }
                    0xff => data = &data[1..],
                    _ if has_data => break,
                    _ => return None,
                }
            }
            scanned = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jpeg_requires_a_complete_scan_after_the_frame_header() {
        let image = include_bytes!("tests/fixtures/desktop.jpg");
        assert_eq!(jpeg_size(image), Some([20, 10]));
        let header_only = b"\xff\xd8\xff\xc0\x00\x0b\x08\x00\x0a\x00\x14\x01\x01\x11\x00\xff\xd9";
        assert_eq!(jpeg_size(header_only), None);
        assert_eq!(jpeg_size(&image[..image.len() - 2]), None);
    }

    #[test]
    fn normalized_corners_and_half_open_regions_use_each_image_axis() {
        let space = CoordinateSpace::Normalized1000;
        let size = [1279, 719];
        for (x, y, px, py) in [
            (0, 0, 0, 0),
            (1000, 0, 1278, 0),
            (0, 1000, 0, 718),
            (1000, 1000, 1278, 718),
        ] {
            assert_eq!(
                space.point(Point { x, y }, size).unwrap(),
                Point { x: px, y: py }
            );
        }
        assert!(space.point(Point { x: 1001, y: 0 }, size).is_err());
        assert!(
            CoordinateSpace::Pixels
                .point(Point { x: 1279, y: 0 }, size)
                .is_err()
        );
        assert_eq!(
            space
                .region(
                    Region {
                        left: 1,
                        top: 1,
                        right: 1000,
                        bottom: 1000
                    },
                    size
                )
                .unwrap(),
            Region {
                left: 1,
                top: 0,
                right: 1279,
                bottom: 719
            }
        );
        assert_eq!(
            space
                .region(
                    Region {
                        left: 1,
                        top: 1,
                        right: 2,
                        bottom: 2
                    },
                    [3, 4]
                )
                .unwrap(),
            Region {
                left: 0,
                top: 0,
                right: 1,
                bottom: 1
            }
        );
        assert!(
            space
                .region(
                    Region {
                        left: 1,
                        top: 1,
                        right: 1,
                        bottom: 2
                    },
                    size
                )
                .is_err()
        );
    }
}
