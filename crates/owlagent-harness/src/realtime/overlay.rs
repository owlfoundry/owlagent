use std::{sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;

use super::{DesktopError, desktop::DesktopController};

const TTL_MS: u32 = 3000;
const MAX_ITEMS: usize = 16;

/// A share generation, scoped to a single live session.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct OverlayTarget(Uuid);

impl From<OverlayTarget> for String {
    fn from(target: OverlayTarget) -> Self {
        target.0.to_string()
    }
}

impl TryFrom<String> for OverlayTarget {
    type Error = uuid::Error;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Uuid::parse_str(&value).map(Self)
    }
}

impl OverlayTarget {
    pub(super) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Point {
    pub x: u16,
    pub y: u16,
}

impl Point {
    pub(super) fn valid(self) -> bool {
        self.x <= 1000 && self.y <= 1000
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum OverlayItem {
    Box { from: Point, to: Point },
    Ellipse { from: Point, to: Point },
    Arrow { from: Point, to: Point },
    Point { at: Point },
    Label { at: Point, text: String },
}

impl OverlayItem {
    fn valid(&self) -> bool {
        match self {
            Self::Box { from, to } | Self::Ellipse { from, to } | Self::Arrow { from, to } => {
                from.valid() && to.valid()
            }
            Self::Point { at } => at.valid(),
            Self::Label { at, text } => {
                at.valid()
                    && !text.is_empty()
                    && text.len() <= 512
                    && !text.chars().any(char::is_control)
            }
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OverlayUpdate {
    pub items: Vec<OverlayItem>,
    #[serde(default)]
    pub virtual_cursor: Option<Point>,
}

impl OverlayUpdate {
    pub(super) fn validate(&self) -> Result<(), DesktopError> {
        if self.items.len() > MAX_ITEMS
            || self.items.iter().any(|item| !item.valid())
            || self.virtual_cursor.is_some_and(|cursor| !cursor.valid())
        {
            return Err(DesktopError::InvalidOverlay);
        }
        Ok(())
    }
}

/// Full replacement in `normalized_1000` coordinates. Clear is an empty replacement.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OverlaySnapshot {
    pub revision: u64,
    pub target: OverlayTarget,
    pub items: Vec<OverlayItem>,
    pub virtual_cursor: Option<Point>,
    #[serde(default = "default_ttl")]
    pub ttl_ms: u32,
}

const fn default_ttl() -> u32 {
    TTL_MS
}

impl OverlaySnapshot {
    pub(super) fn new(revision: u64, target: OverlayTarget, update: OverlayUpdate) -> Self {
        Self {
            revision,
            target,
            items: update.items,
            virtual_cursor: update.virtual_cursor,
            ttl_ms: TTL_MS,
        }
    }

    fn is_clear(&self) -> bool {
        self.items.is_empty() && self.virtual_cursor.is_none()
    }
}

#[derive(Clone)]
pub struct OverlayCapability(pub(super) DesktopController);

impl OverlayCapability {
    /// Replace the transient overlay for this session's current share.
    ///
    /// # Errors
    /// The share changed, is closed, or the update is invalid.
    pub fn overlay_set(
        &self,
        target: OverlayTarget,
        update: OverlayUpdate,
    ) -> Result<u64, DesktopError> {
        self.0.overlay_set(target, None, update)
    }
}

/// Authorize each projection to the particular viewer captured by the Host's closure.
pub type OverlayViewer = dyn Fn(OverlayTarget) -> bool + Send + Sync;

pub struct OverlaySubscription {
    pub(super) snapshots: watch::Receiver<Arc<OverlaySnapshot>>,
    pub(super) authorize: Arc<OverlayViewer>,
}

impl OverlaySubscription {
    #[must_use]
    pub fn latest(&mut self) -> Option<Arc<OverlaySnapshot>> {
        let snapshot = self.snapshots.borrow_and_update().clone();
        (self.authorize)(snapshot.target).then_some(snapshot)
    }

    /// Await a new snapshot. A revoked viewer receives no value.
    pub async fn changed(&mut self) -> Option<Arc<OverlaySnapshot>> {
        self.snapshots.changed().await.ok()?;
        self.latest()
    }
}

/// Viewer-local fold; expiry never lowers the revision watermark.
#[derive(Default)]
pub struct OverlayView {
    target: Option<OverlayTarget>,
    revision: Option<u64>,
    visible: Option<(Instant, Arc<OverlaySnapshot>)>,
}

impl OverlayView {
    pub fn select(&mut self, target: OverlayTarget) {
        if self.target != Some(target) {
            *self = Self {
                target: Some(target),
                ..Self::default()
            };
        }
    }

    pub fn apply(&mut self, snapshot: Arc<OverlaySnapshot>) -> bool {
        if self.target != Some(snapshot.target)
            || self.revision.is_some_and(|seen| snapshot.revision <= seen)
        {
            return false;
        }
        self.revision = Some(snapshot.revision);
        self.visible = (!snapshot.is_clear()).then(|| {
            let expires = Instant::now() + Duration::from_millis(u64::from(snapshot.ttl_ms));
            (expires, snapshot)
        });
        true
    }

    pub fn visible(&mut self) -> Option<&OverlaySnapshot> {
        if self
            .visible
            .as_ref()
            .is_some_and(|(expires, _)| *expires <= Instant::now())
        {
            self.visible = None;
        }
        self.visible.as_ref().map(|(_, snapshot)| snapshot.as_ref())
    }
}
