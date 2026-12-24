use std::{
    fmt,
    future::pending,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use owlagent_model::{CancellationToken, realtime::InputReceipt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, timeout},
};
use uuid::Uuid;

use crate::{
    environment::{
        Action, DesktopExecution, DesktopLease, Environment, EnvironmentError, MountId,
        desktop::{DisplayGeometry, InputPermit, NativeInput, ScreenCapture, ScreenStream},
    },
    tools::EffectTarget,
};

use super::{
    DesktopError, OverlayCapability, OverlaySnapshot, OverlaySubscription, OverlayTarget,
    OverlayUpdate, OverlayViewer, Point,
};

const ANCHOR_TTL: Duration = Duration::from_secs(90);
const FRAME_INTERVAL: Duration = Duration::from_secs(1);
const PORT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_JPEG: usize = 8 * 1024 * 1024;
const CAPTURE: ScreenCapture = ScreenCapture {
    max_fps: 1,
    max_long_edge: 1280,
    suppress_unchanged: true,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DesktopMode {
    Guide,
    Control,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DesktopShare {
    pub mount: MountId,
    pub display: String,
}

pub type DesktopGrant = dyn Fn(&DesktopShare, Action) -> bool + Send + Sync;
pub type FrameDelivery = dyn Fn(OverlayTarget, Option<&DesktopShare>) -> bool + Send + Sync;

/// Consumed by one live session. Native access requires an explicit display grant.
pub struct LiveDesktopConfig {
    mode: DesktopMode,
    share: Option<DesktopShare>,
    grant: Option<Arc<DesktopGrant>>,
    frame_delivery: Option<Arc<FrameDelivery>>,
}

impl LiveDesktopConfig {
    #[must_use]
    pub const fn new(mode: DesktopMode) -> Self {
        Self {
            mode,
            share: None,
            grant: None,
            frame_delivery: None,
        }
    }

    #[must_use]
    pub fn native_share(mut self, share: DesktopShare, grant: Arc<DesktopGrant>) -> Self {
        self.share = Some(share);
        self.grant = Some(grant);
        self
    }

    #[must_use]
    pub fn frame_delivery(mut self, check: Arc<FrameDelivery>) -> Self {
        self.frame_delivery = Some(check);
        self
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputBatch {
    pub observation_id: String,
    pub steps: Vec<InputStep>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum InputStep {
    Move { at: Point },
    Click { at: Point },
    Key { key: String },
    Text { text: String },
}

impl fmt::Debug for InputBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InputBatch")
            .field("steps", &self.steps)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for InputStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Move { at } => f.debug_struct("Move").field("at", at).finish(),
            Self::Click { at } => f.debug_struct("Click").field("at", at).finish(),
            Self::Key { .. } => f.write_str("Key([REDACTED])"),
            Self::Text { .. } => f.write_str("Text([REDACTED])"),
        }
    }
}

impl InputStep {
    fn prepare(self, size: [u32; 2]) -> Result<NativeInput, DesktopError> {
        fn axis(value: u16, size: u32) -> u32 {
            u32::try_from((u64::from(value) * u64::from(size) / 1000).min(u64::from(size - 1)))
                .expect("inside image axis")
        }
        let (point, click) = match self {
            Self::Move { at } => (at, false),
            Self::Click { at } => (at, true),
            Self::Key { key }
                if !key.is_empty() && key.len() <= 64 && !key.chars().any(char::is_control) =>
            {
                return Ok(NativeInput::Key { key });
            }
            Self::Text { text }
                if !text.is_empty() && text.len() <= 4096 && !text.contains('\0') =>
            {
                return Ok(NativeInput::Text { text });
            }
            _ => return Err(DesktopError::InvalidInput),
        };
        if !point.valid() {
            return Err(DesktopError::InvalidInput);
        }

        let [x, y] = [axis(point.x, size[0]), axis(point.y, size[1])];
        Ok(if click {
            NativeInput::Click { x, y }
        } else {
            NativeInput::Move { x, y }
        })
    }
}

/// Indexes are zero based. A possibly dispatched step is never counted as completed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ComputerBatch {
    pub completed_steps: usize,
    pub stopped_before_step: Option<usize>,
    pub uncertain_step: Option<usize>,
    pub input_cleanup_complete: bool,
    pub reason: Option<&'static str>,
}

/// Latest input settlement, copied out without holding a watch read lock.
pub struct InputReportSubscription(watch::Receiver<Option<ComputerBatch>>);

impl InputReportSubscription {
    #[must_use]
    pub fn latest(&mut self) -> Option<ComputerBatch> {
        self.0.borrow_and_update().clone()
    }

    pub async fn changed(&mut self) -> Option<ComputerBatch> {
        self.0.changed().await.ok()?;
        self.latest()
    }
}

#[derive(Clone)]
pub struct DesktopController(Arc<Desktop>);

struct Desktop {
    mode: DesktopMode,
    grant: Option<Arc<DesktopGrant>>,
    frame_delivery: Option<Arc<FrameDelivery>>,
    state: Mutex<State>,
    frames: Notify,
    selection: watch::Sender<OverlayTarget>,
    overlays: watch::Sender<Arc<OverlaySnapshot>>,
    reports: watch::Sender<Option<ComputerBatch>>,
    batch: tokio::sync::Mutex<()>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Stamp {
    target: OverlayTarget,
    epoch: u64,
}

#[derive(Clone)]
struct Basis {
    lease: Arc<DesktopLease>,
    execution: DesktopExecution,
    stream: Uuid,
    geometry: DisplayGeometry,
}

/// The trusted frame basis at response admission. Its revision never revives after a gap
/// or after a transition to a different layout, stream, execution or trust level.
#[derive(Clone)]
pub(crate) struct InputBasis {
    stamp: Stamp,
    revision: u64,
    basis: Basis,
}

impl InputBasis {
    pub(crate) fn effect_target(&self, surface: String) -> EffectTarget {
        let execution = &self.basis.execution;
        EffectTarget {
            surface,
            provider: Some(execution.target.namespace.clone()),
            device: Some(execution.target.target.clone()),
            generation: Some(execution.target.generation.clone()),
            session: Some(format!(
                "{}:{}:{}",
                execution.mount.uuid(),
                execution.sequence,
                self.basis.geometry.display
            )),
        }
    }

    pub(crate) fn effect_operands(&self, batch: &Value) -> Value {
        let execution = &self.basis.execution;
        let geometry = &self.basis.geometry;
        json!({"batch": batch, "desktop": {
            "mount": execution.mount.uuid().to_string(), "execution_sequence": execution.sequence, "target": execution.target,
            "stream": self.basis.stream.to_string(), "control_epoch": self.stamp.epoch, "basis_revision": self.revision,
            "display": geometry.display, "origin": geometry.origin, "extent": geometry.extent, "image_size": geometry.image_size,
        }})
    }
}

fn same_basis(left: Option<&Basis>, right: Option<&Basis>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => {
            a.stream == b.stream && a.execution == b.execution && a.geometry == b.geometry
        }
        (None, None) => true,
        _ => false,
    }
}

pub(crate) struct FrameOffer {
    pub jpeg: Bytes,
    pub stamp: Stamp,
    basis_revision: u64,
    basis: Option<Basis>,
    digest: [u8; 32],
}

struct Pending {
    frame: FrameOffer,
    receipt: InputReceipt,
    deadline: Instant,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "transfer progress is independent from native control and its cleanup barrier"
)]
struct State {
    stamp: Stamp,
    share: Option<DesktopShare>,
    stream: Option<Uuid>,
    paused: bool,
    closed: bool,
    blocked: bool,
    revision: u64,
    queued: Option<FrameOffer>,
    sending: bool,
    sending_basis: Option<Basis>,
    pending: Option<Pending>,
    delivered: Option<Basis>,
    basis_revision: u64,
    capture_floor: u64,
    last_send: Option<Instant>,
    last_digest: Option<[u8; 32]>,
}

impl State {
    fn capture_matches(&self, stamp: Stamp, basis: Option<&Basis>) -> bool {
        stamp == self.stamp && basis.is_none_or(|basis| self.stream == Some(basis.stream))
    }

    fn fence_incompatible_layout(&mut self, basis: Option<&Basis>) {
        let Some(basis) = basis else { return };
        let pending = self
            .pending
            .as_ref()
            .and_then(|pending| pending.frame.basis.as_ref());
        let queued = self.queued.as_ref().and_then(|frame| frame.basis.as_ref());
        if self
            .delivered
            .iter()
            .chain(&self.sending_basis)
            .chain(pending)
            .chain(queued)
            .any(|current| !same_basis(Some(current), Some(basis)))
        {
            self.reset_input();
        }
    }

    fn reset_input(&mut self) {
        self.queued = None;
        self.pending = None;
        self.sending_basis = None;
        self.invalidate_delivery();
        self.capture_floor = self.basis_revision;
    }

    fn invalidate_delivery(&mut self) {
        self.basis_revision = self
            .basis_revision
            .checked_add(1)
            .expect("desktop basis revision");
        self.delivered = None;
        self.last_digest = None;
    }

    fn delivery_gap(&mut self) {
        self.pending = None;
        self.invalidate_delivery();
        // The sent frame and all earlier response pins are invalid. The latest unsent
        // capture can still establish a new basis, but only on the current share and stream.
        if let Some(frame) = self.queued.as_mut()
            && frame.stamp == self.stamp
            && frame
                .basis
                .as_ref()
                .is_none_or(|basis| self.stream == Some(basis.stream))
        {
            frame.basis_revision = self.basis_revision;
        }
    }

    fn next_epoch(&mut self) {
        self.stamp.epoch = self
            .stamp
            .epoch
            .checked_add(1)
            .expect("desktop control epoch");
        self.reset_input();
    }

    fn require(&self, pin: &InputBasis) -> Result<(), DesktopError> {
        if self.closed
            || self.paused
            || self.blocked
            || self.stamp != pin.stamp
            || self.basis_revision != pin.revision
            || self.stream != Some(pin.basis.stream)
            || self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.deadline <= Instant::now())
        {
            return Err(DesktopError::StaleMount);
        }
        if !same_basis(self.delivered.as_ref(), Some(&pin.basis)) {
            return Err(DesktopError::StaleMount);
        }
        Ok(())
    }
}

impl DesktopController {
    pub(crate) fn new(config: LiveDesktopConfig) -> Self {
        let target = OverlayTarget::new();
        Self(Arc::new(Desktop {
            mode: config.mode,
            grant: config.grant,
            frame_delivery: config.frame_delivery,
            state: Mutex::new(State {
                stamp: Stamp { target, epoch: 0 },
                share: config.share,
                stream: None,
                paused: false,
                closed: false,
                blocked: false,
                revision: 0,
                queued: None,
                sending: false,
                sending_basis: None,
                pending: None,
                delivered: None,
                basis_revision: 0,
                capture_floor: 0,
                last_send: None,
                last_digest: None,
            }),
            frames: Notify::new(),
            selection: watch::channel(target).0,
            overlays: watch::channel(Arc::new(OverlaySnapshot::new(
                0,
                target,
                OverlayUpdate::default(),
            )))
            .0,
            reports: watch::channel(None).0,
            batch: tokio::sync::Mutex::new(()),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().expect("live desktop state")
    }

    #[must_use]
    pub fn target(&self) -> OverlayTarget {
        self.state().stamp.target
    }

    #[must_use]
    pub fn overlay(&self) -> OverlayCapability {
        OverlayCapability(self.clone())
    }

    #[must_use]
    pub fn subscribe_overlays(&self, authorize: Arc<OverlayViewer>) -> OverlaySubscription {
        OverlaySubscription {
            snapshots: self.0.overlays.subscribe(),
            authorize,
        }
    }

    /// Observe input settlement independently of model result delivery.
    #[must_use]
    pub fn subscribe_input_reports(&self) -> InputReportSubscription {
        InputReportSubscription(self.0.reports.subscribe())
    }

    /// Observe input settlement through a raw watch receiver. Drop any watch
    /// reference before calling other APIs or awaiting; prefer owned reports from
    /// [`Self::subscribe_input_reports`].
    #[must_use]
    pub fn input_reports(&self) -> watch::Receiver<Option<ComputerBatch>> {
        self.0.reports.subscribe()
    }

    pub(crate) fn stamp(&self) -> Stamp {
        self.state().stamp
    }

    pub(crate) fn response_basis(&self) -> (Stamp, Option<InputBasis>) {
        let mut state = self.state();
        Self::expire_pending(&mut state);
        let basis = state
            .delivered
            .clone()
            .map(|basis| InputBasis {
                stamp: state.stamp,
                revision: state.basis_revision,
                basis,
            })
            .filter(|pin| state.require(pin).is_ok());
        (state.stamp, basis)
    }

    fn granted(&self, share: &DesktopShare, action: Action) -> bool {
        self.0
            .grant
            .as_ref()
            .is_some_and(|grant| grant(share, action))
    }

    pub(crate) fn control_offered(&self, environment: &Environment) -> bool {
        let share = self.state().share.clone();
        self.0.mode == DesktopMode::Control
            && share.as_ref().is_some_and(|share| {
                [Action::DesktopObserve].into_iter().all(|action| {
                    self.granted(share, action)
                        && environment.desktop_available(share.mount, action)
                }) && [Action::DesktopPointer, Action::DesktopKeyboard]
                    .into_iter()
                    .any(|action| {
                        self.granted(share, action)
                            && environment.desktop_available(share.mount, action)
                    })
            })
    }

    /// Replace the share and revoke its input synchronously. Resume requires a new frame.
    pub fn select_share(&self, share: Option<DesktopShare>) {
        let mut state = self.state();
        if state.closed {
            return;
        }
        state.next_epoch();
        state.stamp.target = OverlayTarget::new();
        state.share = share;
        state.stream = None;
        self.publish(&mut state, OverlayUpdate::default());
        self.0.selection.send_replace(state.stamp.target);
    }

    /// Revoke queued input before any asynchronous playback interruption.
    pub fn pause(&self) {
        let mut state = self.state();
        if !state.closed {
            state.paused = true;
            state.next_epoch();
            self.publish(&mut state, OverlayUpdate::default());
        }
    }

    pub fn resume_control(&self) {
        let mut state = self.state();
        if !state.closed && state.paused && !state.blocked {
            state.next_epoch();
            state.paused = false;
            // Reopen so native providers that suppress unchanged frames offer a fresh basis.
            self.0.selection.send_replace(state.stamp.target);
        }
    }

    /// Host confirmation that the uncertain effect and held native inputs have been inspected.
    /// Does not re-enable control or install a frame/anchor.
    pub fn reconcile_input(&self) {
        // `blocked` is installed after settlement (or when its owner is lost),
        // before the report. The publisher can still own the admission permit.
        let mut state = self.state();
        if !state.closed && state.blocked {
            state.blocked = false;
            state.next_epoch();
        }
    }

    pub(crate) fn close(&self) {
        let mut state = self.state();
        if !state.closed {
            state.closed = true;
            state.next_epoch();
            self.publish(&mut state, OverlayUpdate::default());
            self.0.selection.send_replace(state.stamp.target);
        }
    }

    pub(super) fn overlay_set(
        &self,
        target: OverlayTarget,
        stamp: Option<Stamp>,
        update: OverlayUpdate,
    ) -> Result<u64, DesktopError> {
        update.validate()?;
        let mut state = self.state();
        if state.closed {
            return Err(DesktopError::Closed);
        }
        if target != state.stamp.target || stamp.is_some_and(|stamp| stamp != state.stamp) {
            return Err(DesktopError::StaleMount);
        }
        Ok(self.publish(&mut state, update))
    }

    pub(crate) fn overlay_for(
        &self,
        stamp: Stamp,
        update: OverlayUpdate,
    ) -> Result<u64, DesktopError> {
        self.overlay_set(stamp.target, Some(stamp), update)
    }

    fn publish(&self, state: &mut State, update: OverlayUpdate) -> u64 {
        state.revision = state
            .revision
            .checked_add(1)
            .expect("desktop overlay revision");
        self.0.overlays.send_replace(Arc::new(OverlaySnapshot::new(
            state.revision,
            state.stamp.target,
            update,
        )));
        state.revision
    }

    /// Offer an image for guidance. Caller-supplied image sizes cannot authorize native input.
    ///
    /// # Errors
    /// The session is closed or the frame exceeds the image contract.
    pub fn offer_frame(&self, jpeg: Bytes, w: u32, h: u32) -> Result<bool, DesktopError> {
        self.offer(self.stamp(), jpeg, [w, h], None)
    }

    fn offer(
        &self,
        stamp: Stamp,
        jpeg: Bytes,
        size: [u32; 2],
        basis: Option<Basis>,
    ) -> Result<bool, DesktopError> {
        if size.contains(&0)
            || size.into_iter().max().unwrap_or_default() > u32::from(CAPTURE.max_long_edge)
            || jpeg.len() > MAX_JPEG
            || jpeg_size(&jpeg) != Some(size)
        {
            return Err(DesktopError::InvalidFrame);
        }
        let Some(revision) = self.begin_capture(stamp, basis.as_ref())? else {
            return Ok(false);
        };
        let digest = Sha256::digest(&jpeg).into();
        self.commit_capture(FrameOffer {
            jpeg,
            stamp,
            basis_revision: revision,
            basis,
            digest,
        })
    }

    fn begin_capture(
        &self,
        stamp: Stamp,
        basis: Option<&Basis>,
    ) -> Result<Option<u64>, DesktopError> {
        let mut state = self.state();
        if state.closed {
            return Err(DesktopError::Closed);
        }
        if !state.capture_matches(stamp, basis) {
            return Ok(None);
        }
        // Fence the previous layout as soon as the new capture is observed, before hashing.
        state.fence_incompatible_layout(basis);
        Ok(Some(state.basis_revision))
    }

    fn commit_capture(&self, mut frame: FrameOffer) -> Result<bool, DesktopError> {
        let mut state = self.state();
        if state.closed {
            return Err(DesktopError::Closed);
        }
        // A delivery gap fences old receipts, not the latest unsent capture from this stream.
        if !state.capture_matches(frame.stamp, frame.basis.as_ref())
            || frame.basis_revision < state.capture_floor
        {
            return Ok(false);
        }
        Self::expire_pending(&mut state);
        let basis = frame.basis.as_ref();
        state.fence_incompatible_layout(basis);
        let unchanged = if let Some(pending) = &state.pending {
            pending.frame.digest == frame.digest && same_basis(basis, pending.frame.basis.as_ref())
        } else {
            state.last_digest == Some(frame.digest) && same_basis(basis, state.delivered.as_ref())
        };
        if unchanged {
            state.queued = None;
            return Ok(false);
        }
        frame.basis_revision = state.basis_revision;
        state.queued = Some(frame);
        self.0.frames.notify_one();
        Ok(true)
    }

    fn expire_pending(state: &mut State) {
        if state
            .pending
            .as_ref()
            .is_some_and(|pending| pending.deadline <= Instant::now())
        {
            state.delivery_gap();
        }
    }

    pub(crate) async fn next_frame(&self) -> FrameOffer {
        loop {
            let changed = self.0.frames.notified();
            let deadline = {
                let mut state = self.state();
                Self::expire_pending(&mut state);
                if state.sending || state.closed || state.queued.is_none() {
                    None
                } else if let Some(pending) = &state.pending {
                    Some(pending.deadline)
                } else if let Some(next) = state
                    .last_send
                    .map(|last| last + FRAME_INTERVAL)
                    .filter(|next| *next > Instant::now())
                {
                    Some(next)
                } else if let Some(frame) = state.queued.take() {
                    state.sending = true;
                    state.sending_basis.clone_from(&frame.basis);
                    return frame;
                } else {
                    None
                }
            };
            tokio::select! {
                () = changed => (),
                () = async { match deadline { Some(deadline) => tokio::time::sleep_until(deadline).await, None => pending().await } } => (),
            }
        }
    }

    pub(crate) fn commit_frame(
        &self,
        environment: Option<&Environment>,
        frame: FrameOffer,
        receipt: &InputReceipt,
        write: &mut dyn FnMut() -> bool,
    ) {
        let share = self.state().share.clone();
        if !self
            .0
            .frame_delivery
            .as_ref()
            .is_none_or(|check| check(frame.stamp.target, share.as_ref()))
            || frame.basis.as_ref().is_some_and(|basis| {
                !share
                    .as_ref()
                    .is_some_and(|share| self.granted(share, Action::DesktopObserve))
                    || !environment.is_some_and(|env| {
                        env.verify_desktop(&basis.execution, Action::DesktopObserve)
                            .is_ok()
                    })
            })
        {
            return;
        }
        let mut state = self.state();
        if state.stamp != frame.stamp
            || state.basis_revision != frame.basis_revision
            || state.closed
            || !state.sending
            || frame
                .basis
                .as_ref()
                .is_some_and(|basis| state.stream != Some(basis.stream))
        {
            return;
        }
        if write() {
            let now = Instant::now();
            state.last_send = Some(now);
            if state.delivered.is_some()
                && !same_basis(frame.basis.as_ref(), state.delivered.as_ref())
            {
                state.invalidate_delivery();
            }
            state.pending = Some(Pending {
                frame,
                receipt: receipt.clone(),
                deadline: now + PORT_TIMEOUT,
            });
        }
    }

    pub(crate) fn frame_finished(&self, stamp: Stamp, uncertain: bool) {
        let mut state = self.state();
        state.sending = false;
        state.sending_basis = None;
        if uncertain && state.stamp == stamp {
            state.delivery_gap();
        }
        self.0.frames.notify_one();
    }

    pub(crate) fn acknowledge(&self, receipt: &InputReceipt) {
        let mut state = self.state();
        Self::expire_pending(&mut state);
        if state.pending.as_ref().is_some_and(|pending| {
            pending.receipt == *receipt && pending.frame.stamp == state.stamp
        }) && let Some(pending) = state.pending.take()
        {
            if state.queued.as_ref().is_some_and(|queued| {
                queued.digest == pending.frame.digest
                    && same_basis(queued.basis.as_ref(), pending.frame.basis.as_ref())
            }) {
                state.queued = None;
            }
            state.last_digest = Some(pending.frame.digest);
            state.delivered = pending
                .frame
                .basis
                .filter(|basis| state.stream == Some(basis.stream));
            self.0.frames.notify_one();
        }
    }

    pub(crate) async fn screen(
        &self,
        environment: Option<Environment>,
        cancel: CancellationToken,
    ) -> Result<(), DesktopError> {
        let mut selection = self.0.selection.subscribe();
        loop {
            let target = *selection.borrow_and_update();
            let (closed, share) = {
                let state = self.state();
                (state.closed, state.share.clone())
            };
            if closed {
                return Ok(());
            }
            if let Some(share) = share {
                let environment = environment.as_ref().ok_or(DesktopError::Unsupported)?;
                if !self.granted(&share, Action::DesktopObserve) {
                    return Err(DesktopError::Denied);
                }
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(()),
                    _ = selection.changed() => continue,
                    result = self.open_screen(environment, &share, &cancel) => result,
                };
                let (lease, mut stream) = result?;
                let stream_id = Uuid::new_v4();
                let changed = {
                    let mut state = self.state();
                    let changed = state.closed || state.stamp.target != target;
                    if !changed {
                        state.stream = Some(stream_id);
                    }
                    changed
                };
                let result = if changed {
                    Ok(())
                } else {
                    loop {
                        let stamp = self.stamp();
                        let frame = tokio::select! {
                            biased;
                            () = cancel.cancelled() => break Ok(()),
                            _ = selection.changed() => break Ok(()),
                            frame = stream.next(cancel.clone()) => frame,
                        };
                        match frame {
                            Ok(Some(frame)) => {
                                let outcome =
                                    frame.geometry.verify(&share.display).and_then(|()| {
                                        environment.verify_desktop(
                                            &lease.evidence(),
                                            Action::DesktopObserve,
                                        )
                                    });
                                if let Err(error) = outcome {
                                    break Err(error.into());
                                }
                                if !self.granted(&share, Action::DesktopObserve) {
                                    break Err(DesktopError::Denied);
                                }
                                let size = frame.geometry.image_size;
                                let basis = Basis {
                                    lease: lease.clone(),
                                    execution: lease.evidence(),
                                    stream: stream_id,
                                    geometry: frame.geometry,
                                };
                                if let Err(error) = self.offer(stamp, frame.jpeg, size, Some(basis))
                                {
                                    break Err(error);
                                }
                            }
                            Ok(None) => break Err(DesktopError::Unsupported),
                            Err(error) => break Err(error.into()),
                        }
                    }
                };
                {
                    let mut state = self.state();
                    if state.stream == Some(stream_id) {
                        state.stream = None;
                        state.reset_input();
                    }
                }
                timeout(PORT_TIMEOUT, stream.close())
                    .await
                    .map_err(|_| DesktopError::InputBlocked)??;
                result?;
                if cancel.is_cancelled() {
                    return Ok(());
                }
            } else {
                tokio::select! {
                    () = cancel.cancelled() => return Ok(()),
                    _ = selection.changed() => (),
                }
            }
        }
    }

    async fn open_screen(
        &self,
        environment: &Environment,
        share: &DesktopShare,
        cancel: &CancellationToken,
    ) -> Result<(Arc<DesktopLease>, Box<dyn ScreenStream>), DesktopError> {
        let lease = Arc::new(environment.open_desktop(share.mount, cancel).await?);
        if !self.granted(share, Action::DesktopObserve) {
            return Err(DesktopError::Denied);
        }
        let stream = timeout(
            PORT_TIMEOUT,
            lease
                .execution()
                .open_screen_stream(&share.display, CAPTURE, cancel.clone()),
        )
        .await
        .map_err(|_| DesktopError::Unsupported)??;
        Ok((lease, stream))
    }

    pub(crate) async fn batch(
        &self,
        environment: Environment,
        pin: Option<InputBasis>,
        request: InputBatch,
        cancel: CancellationToken,
        authorize: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<ComputerBatch, DesktopError> {
        if self.0.mode != DesktopMode::Control || !authorize() {
            return Err(DesktopError::Denied);
        }
        if request.observation_id != "live" || !(1..=8).contains(&request.steps.len()) {
            return Err(DesktopError::InvalidInput);
        }
        let (pin, share) = {
            let state = self.state();
            if state.blocked {
                return Err(DesktopError::InputBlocked);
            }
            let pin = pin.ok_or(DesktopError::FrameRequired)?;
            state.require(&pin)?;
            (pin, state.share.clone().ok_or(DesktopError::Denied)?)
        };
        let owner = self.clone();
        let cancel = cancel.child_token();
        let _fence = cancel.clone().drop_guard();
        // Own the native obligation beyond the execution owner's bounded drain. Dropping the
        // caller stops new dispatch immediately, but must never drop a dispatched step's cleanup.
        tokio::spawn(async move {
            let _active = owner
                .0
                .batch
                .try_lock()
                .map_err(|_| DesktopError::InputBlocked)?;
            owner
                .run_batch(
                    &environment,
                    &share,
                    &pin,
                    request,
                    cancel,
                    authorize.as_ref(),
                )
                .await
        })
        .await
        .map_err(|_| {
            // Losing the owner does not prove that native input never crossed its permit.
            self.block_input();
            DesktopError::InputUnknown
        })?
    }

    fn block_input(&self) {
        let mut state = self.state();
        if !state.blocked {
            state.blocked = true;
            state.paused = true;
            state.next_epoch();
            self.publish(&mut state, OverlayUpdate::default());
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "native dispatch and its cleanup operate on the same pinned batch"
    )]
    async fn run_batch(
        &self,
        environment: &Environment,
        share: &DesktopShare,
        pin: &InputBasis,
        request: InputBatch,
        cancel: CancellationToken,
        authorize: &(dyn Fn() -> bool + Sync),
    ) -> Result<ComputerBatch, DesktopError> {
        let basis = &pin.basis;
        let inputs = request
            .steps
            .into_iter()
            .map(|step| step.prepare(basis.geometry.image_size))
            .collect::<Result<Vec<_>, _>>()?;
        self.check(environment, share, Action::DesktopObserve, pin)?;
        for input in &inputs {
            self.check(environment, share, input.action(), pin)?;
        }
        if cancel.is_cancelled() || !authorize() {
            return Err(DesktopError::Denied);
        }
        let provider = basis.lease.execution();
        let observation = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(DesktopError::StaleMount),
            result = timeout(PORT_TIMEOUT, provider.computer_observe(&share.display, cancel.clone())) =>
                result.map_err(|_| DesktopError::StaleMount)??,
        };
        if observation.geometry != basis.geometry || observation.id.is_empty() {
            self.invalidate_basis(pin);
            return Err(DesktopError::StaleMount);
        }
        let anchor = Instant::now();
        let mut report = ComputerBatch {
            completed_steps: 0,
            stopped_before_step: None,
            uncertain_step: None,
            input_cleanup_complete: true,
            reason: None,
        };
        let batch_guard = BatchGuard {
            desktop: self,
            dispatched: AtomicBool::new(false),
        };
        for (index, input) in inputs.iter().enumerate() {
            let dispatched = AtomicBool::new(false);
            let commit = |send: &mut crate::environment::desktop::Dispatch<'_>| {
                if cancel.is_cancelled() || anchor.elapsed() >= ANCHOR_TTL {
                    return Err(EnvironmentError::Stale);
                }
                if !authorize()
                    || !self.granted(share, input.action())
                    || !self.granted(share, Action::DesktopObserve)
                {
                    return Err(EnvironmentError::Denied);
                }
                environment.verify_desktop(&basis.execution, Action::DesktopObserve)?;
                environment.verify_desktop(&basis.execution, input.action())?;
                let state = self.state();
                state.require(pin).map_err(|_| EnvironmentError::Stale)?;
                dispatched.store(true, Ordering::Relaxed);
                batch_guard.dispatched.store(true, Ordering::Relaxed);
                send()
            };
            let result = if cancel.is_cancelled() || !authorize() {
                Ok(Err(EnvironmentError::Denied))
            } else if let Err(error) = self.check(environment, share, input.action(), pin) {
                Ok(Err(match error {
                    DesktopError::Denied => EnvironmentError::Denied,
                    _ => EnvironmentError::Stale,
                }))
            } else {
                timeout(
                    PORT_TIMEOUT,
                    provider.computer_step(
                        &observation,
                        input,
                        InputPermit(&commit),
                        cancel.clone(),
                    ),
                )
                .await
            };
            let sent = dispatched.load(Ordering::Relaxed);
            match (result, sent) {
                (Ok(Ok(())), true) => report.completed_steps += 1,
                (Ok(Err(EnvironmentError::EffectFailed)), true) => {
                    report.reason = Some("desktop_step_failed");
                    report.stopped_before_step =
                        Some(index + 1).filter(|next| *next < inputs.len());
                    break;
                }
                (_, true) => {
                    report.uncertain_step = Some(index);
                    report.reason = Some("desktop_input_unknown");
                    report.stopped_before_step =
                        Some(index + 1).filter(|next| *next < inputs.len());
                    break;
                }
                (outcome, false) => {
                    report.stopped_before_step = Some(index);
                    report.reason = Some(match outcome {
                        Ok(Err(EnvironmentError::Denied)) => "desktop_denied",
                        Ok(Err(EnvironmentError::Unsupported)) => "desktop_unsupported",
                        _ => {
                            self.invalidate_basis(pin);
                            "stale_mount"
                        }
                    });
                    break;
                }
            }
        }
        if batch_guard.dispatched.load(Ordering::Relaxed) {
            report.input_cleanup_complete = matches!(
                timeout(PORT_TIMEOUT, provider.computer_cleanup(&observation)).await,
                Ok(Ok(()))
            );
        }
        if report.uncertain_step.is_some() || !report.input_cleanup_complete {
            self.block_input();
        }
        batch_guard.dispatched.store(false, Ordering::Relaxed);
        // Hold the admission permit through ordered publication. Reconciliation
        // only uses the already settled state, so a woken observer can act now.
        self.0.reports.send_replace(Some(report.clone()));
        Ok(report)
    }

    fn invalidate_basis(&self, pin: &InputBasis) {
        let mut state = self.state();
        if state.stamp == pin.stamp && state.basis_revision == pin.revision {
            state.reset_input();
        }
    }

    fn check(
        &self,
        environment: &Environment,
        share: &DesktopShare,
        action: Action,
        pin: &InputBasis,
    ) -> Result<(), DesktopError> {
        if !self.granted(share, action) {
            return Err(DesktopError::Denied);
        }
        environment.verify_desktop(&pin.basis.execution, action)?;
        self.state().require(pin)
    }
}

// Bound the actual JPEG dimensions without decoding or buffering its pixels.
fn jpeg_size(data: &[u8]) -> Option<[u32; 2]> {
    let mut data = data.strip_prefix(&[0xff, 0xd8])?;
    loop {
        data = data.strip_prefix(&[0xff])?;
        while let Some(rest) = data.strip_prefix(&[0xff]) {
            data = rest;
        }
        let (&marker, segment) = data.split_first()?;
        if matches!(marker, 0x00 | 0xd0..=0xda) {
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
            return Some([w.into(), h.into()]);
        }
        data = rest;
    }
}

struct BatchGuard<'a> {
    desktop: &'a DesktopController,
    dispatched: AtomicBool,
}

impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        if self.dispatched.load(Ordering::Relaxed) {
            self.desktop.block_input();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observing_a_new_layout_fences_old_input_ack_and_queued_frame_before_hashing() {
        let (catalog, share) = crate::realtime::tests::native_capture_fixture();
        let (owner, _) = catalog.bind();
        owner.stage(&std::collections::BTreeMap::new()).unwrap();
        owner.activate();
        let lease = Arc::new(
            owner
                .view()
                .open_desktop(share.mount, &CancellationToken::new())
                .await
                .unwrap(),
        );
        let desktop = DesktopController::new(
            LiveDesktopConfig::new(DesktopMode::Control).native_share(share, Arc::new(|_, _| true)),
        );
        let stamp = desktop.stamp();
        let old_basis = Basis {
            execution: lease.evidence(),
            lease,
            stream: Uuid::new_v4(),
            geometry: DisplayGeometry {
                display: "main".into(),
                origin: [0, 0],
                extent: [2000, 1000],
                image_size: [20, 10],
            },
        };
        let mut new_basis = old_basis.clone();
        new_basis.geometry.origin = [100, 0];
        let old_ack = InputReceipt::Item("old-layout".into());
        {
            let mut state = desktop.state();
            state.stream = Some(old_basis.stream);
            state.delivered = Some(old_basis.clone());
            state.pending = Some(Pending {
                frame: FrameOffer {
                    jpeg: Bytes::new(),
                    stamp,
                    basis_revision: state.basis_revision,
                    basis: Some(old_basis),
                    digest: [1; 32],
                },
                receipt: old_ack.clone(),
                deadline: Instant::now() + PORT_TIMEOUT,
            });
        }
        let pin = desktop.response_basis().1.unwrap();
        assert_eq!(desktop.state().require(&pin), Ok(()));

        let revision = desktop
            .begin_capture(stamp, Some(&new_basis))
            .unwrap()
            .unwrap();
        // No hash or capture commit has run yet. The old permit and ACK must already be stale.
        assert_eq!(desktop.state().require(&pin), Err(DesktopError::StaleMount));
        desktop.acknowledge(&old_ack);
        assert!(desktop.response_basis().1.is_none());
        assert_eq!(desktop.state().require(&pin), Err(DesktopError::StaleMount));

        assert!(
            desktop
                .commit_capture(FrameOffer {
                    jpeg: Bytes::new(),
                    stamp,
                    basis_revision: revision,
                    basis: Some(new_basis),
                    digest: [2; 32],
                })
                .unwrap()
        );
        assert!(desktop.response_basis().1.is_none());

        // An ACK gap can leave an old-layout frame queued with no delivered, sending, or
        // pending basis. Once the layout changes again, the sender must not take that frame.
        desktop.state().delivery_gap();
        assert!(desktop.state().queued.is_some());
        assert!(
            desktop
                .begin_capture(stamp, Some(&pin.basis))
                .unwrap()
                .is_some()
        );
        assert!(desktop.state().queued.is_none());
        drop(pin);
        desktop.close();
        owner.freeze();
        assert_eq!(
            owner.close(Instant::now() + Duration::from_secs(1)).await,
            []
        );
    }

    #[test]
    fn in_flight_capture_survives_delivery_gap_but_not_a_basis_reset() {
        let desktop = DesktopController::new(LiveDesktopConfig::new(DesktopMode::Guide));
        let capture = |desktop: &DesktopController| {
            let state = desktop.state();
            FrameOffer {
                jpeg: Bytes::new(),
                stamp: state.stamp,
                basis_revision: state.basis_revision,
                basis: None,
                digest: [1; 32],
            }
        };
        let during_gap = capture(&desktop);
        desktop.state().delivery_gap();
        assert!(desktop.commit_capture(during_gap).unwrap());
        {
            let state = desktop.state();
            assert_eq!(
                state.queued.as_ref().unwrap().basis_revision,
                state.basis_revision
            );
        }
        let before_reset = capture(&desktop);
        desktop.state().reset_input();
        assert!(!desktop.commit_capture(before_reset).unwrap());
        assert!(desktop.state().queued.is_none());
    }
}
