use std::{
    future::pending,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use bytes::Bytes;
use owlagent_core::{EffectDisposition, OperationId};
use owlagent_model::{CancellationToken, realtime::InputReceipt};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, timeout},
};
use uuid::Uuid;

use crate::environment::{
    Action, DesktopExecution, DesktopLease, Environment, EnvironmentError, MountId,
    desktop::{
        ComputerActionResult, ComputerAnchor, DisplayGeometry, FrameGeometry, ScreenCapture,
        ScreenStream,
    },
};

use super::{
    DesktopError, OverlayHandle, OverlaySnapshot, OverlaySubscription, OverlayTarget,
    OverlayUpdate, OverlayViewer,
};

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
    control_capable: bool,
    share: Option<DesktopShare>,
    grant: Option<Arc<DesktopGrant>>,
    frame_delivery: Option<Arc<FrameDelivery>>,
}

impl LiveDesktopConfig {
    #[must_use]
    pub const fn new(mode: DesktopMode) -> Self {
        Self {
            mode,
            control_capable: matches!(mode, DesktopMode::Control),
            share: None,
            grant: None,
            frame_delivery: None,
        }
    }

    /// Allow the prepared socket to declare native input tools even when it starts in Guide.
    #[must_use]
    pub const fn with_control_capable(mut self, capable: bool) -> Self {
        self.control_capable = capable;
        self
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

/// Settlement of one input on a Live Desktop, independent of model result delivery.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct InputSettlement {
    pub operation_id: OperationId,
    pub effect: EffectDisposition,
    pub result: Option<ComputerActionResult>,
}

/// Latest input settlement, copied out without holding a watch read lock.
pub struct InputReportSubscription(watch::Receiver<Option<InputSettlement>>);

impl InputReportSubscription {
    #[must_use]
    pub fn latest(&mut self) -> Option<InputSettlement> {
        self.0.borrow_and_update().clone()
    }

    pub async fn changed(&mut self) -> Option<InputSettlement> {
        self.0.changed().await.ok()?;
        self.latest()
    }
}

/// A JPEG admitted for the model on the same target as the overlay stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedDesktopFrame {
    pub target: OverlayTarget,
    pub display: Option<String>,
    pub image_size: [u32; 2],
    pub sequence: u64,
    pub jpeg: Bytes,
}

#[derive(Clone)]
pub struct DesktopController(Arc<Desktop>);

struct Desktop {
    control_capable: bool,
    modes: watch::Sender<DesktopMode>,
    grant: Option<Arc<DesktopGrant>>,
    frame_delivery: Option<Arc<FrameDelivery>>,
    state: Mutex<State>,
    frames: Notify,
    selection: watch::Sender<OverlayTarget>,
    overlays: watch::Sender<Arc<OverlaySnapshot>>,
    observed: watch::Sender<Option<ObservedDesktopFrame>>,
    reports: watch::Sender<Option<InputSettlement>>,
    input: Arc<tokio::sync::Mutex<()>>,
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

/// Frozen response authority. A frame basis is optional and only the `live` reference uses it.
#[derive(Clone)]
pub(crate) struct ControlScope {
    controller: DesktopController,
    pub(crate) stamp: Stamp,
    pub(crate) share: Option<DesktopShare>,
    pub(crate) revoked: CancellationToken,
    basis: Option<InputBasis>,
}

impl ControlScope {
    pub(crate) fn update_overlay(&self, update: OverlayUpdate) -> Result<u64, DesktopError> {
        if self.revoked.is_cancelled() {
            return Err(DesktopError::StaleMount);
        }
        self.controller.overlay_for(self.stamp, update)
    }

    pub(crate) fn evidence(&self, live_anchor: bool) -> Value {
        let basis = live_anchor.then_some(self.basis.as_ref()).flatten();
        json!({"control_epoch":self.stamp.epoch,"target": self.share.as_ref().map(|share| &share.display),
            "basis":basis.map(|pin| json!({"stream":pin.basis.stream.to_string(),"revision":pin.revision,
                "sequence":pin.basis.execution.sequence,"geometry":pin.basis.geometry.evidence,"image_size":pin.basis.geometry.image_size}))})
    }

    pub(crate) fn check(&self, action: Action, live_anchor: bool) -> Result<(), DesktopError> {
        let share = self.share.as_ref().ok_or(DesktopError::Denied)?;
        if !self.controller.granted(share, action)
            || (live_anchor && !self.controller.granted(share, Action::ComputerObserve))
        {
            return Err(DesktopError::Denied);
        }
        self.check_state(&self.controller.state(), action, live_anchor)
    }

    fn check_state(
        &self,
        state: &State,
        action: Action,
        live_anchor: bool,
    ) -> Result<(), DesktopError> {
        if state.closed
            || !state.connected
            || self.revoked.is_cancelled()
            || state.stamp != self.stamp
            || state.share != self.share
        {
            return Err(DesktopError::StaleMount);
        }
        if action.is_computer_mutation() {
            if state.mode != DesktopMode::Control {
                return Err(DesktopError::Denied);
            }
            if state.blocked || state.paused {
                return Err(DesktopError::InputBlocked);
            }
            if state.awaiting_first_frame {
                return Err(DesktopError::FrameRequired);
            }
        }
        if live_anchor {
            state.require(self.basis.as_ref().ok_or(DesktopError::FrameRequired)?)?;
        }
        Ok(())
    }

    pub(crate) fn commit<T>(
        &self,
        action: Action,
        live_anchor: bool,
        send: impl FnOnce() -> Result<T, EnvironmentError>,
    ) -> Result<T, EnvironmentError> {
        let state = self.controller.state();
        self.check_state(&state, action, live_anchor)
            .map_err(|_| EnvironmentError::Stale)?;
        send()
    }

    pub(crate) fn input_queue(&self) -> Arc<tokio::sync::Mutex<()>> {
        self.controller.0.input.clone()
    }

    pub(crate) async fn fresh_anchor(
        &self,
        environment: &Environment,
        cancel: CancellationToken,
    ) -> Result<ComputerAnchor, DesktopError> {
        let pin = self.basis.as_ref().ok_or(DesktopError::FrameRequired)?;
        let basis = &pin.basis;
        self.check(Action::ComputerObserve, true)?;
        environment.verify_desktop(&basis.execution, Action::ComputerObserve)?;
        let image = basis
            .lease
            .execution()
            .observe_computer(Some(&basis.geometry.display), CAPTURE.max_long_edge, cancel)
            .await?;
        self.check(Action::ComputerObserve, true)?;
        environment.verify_desktop(&basis.execution, Action::ComputerObserve)?;
        let matches_proof = match basis.geometry.evidence {
            FrameGeometry::Native { geometry } => image.anchor.native == Some(geometry),
            #[cfg(feature = "envd")]
            FrameGeometry::Envd { .. } => image.anchor.native.is_none(),
        };
        if image.anchor.id.is_empty()
            || !matches_proof
            || image.anchor.image_size != basis.geometry.image_size
            || image.anchor.target_id != basis.geometry.display
            || image.image.size != image.anchor.image_size
            || crate::environment::desktop::jpeg_size(&image.image.jpeg) != Some(image.image.size)
        {
            self.controller.invalidate_basis(pin);
            return Err(DesktopError::StaleMount);
        }
        Ok(image.anchor)
    }

    pub(crate) fn verify_basis_execution(
        &self,
        environment: &Environment,
        action: Action,
    ) -> Result<(), EnvironmentError> {
        let pin = self.basis.as_ref().ok_or(EnvironmentError::Stale)?;
        environment.verify_desktop(&pin.basis.execution, Action::ComputerObserve)?;
        environment.verify_desktop(&pin.basis.execution, action)
    }

    pub(crate) fn report(&self, settlement: InputSettlement, freeze: bool) {
        if freeze {
            self.controller.block_input();
        }
        self.controller.0.reports.send_replace(Some(settlement));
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
    image_size: [u32; 2],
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
    mode: DesktopMode,
    connected: bool,
    awaiting_first_frame: bool,
    stamp: Stamp,
    epoch_token: CancellationToken,
    share: Option<DesktopShare>,
    stream: Option<Uuid>,
    paused: bool,
    closed: bool,
    blocked: bool,
    revision: u64,
    observed_sequence: u64,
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
        self.epoch_token.cancel();
        self.epoch_token = CancellationToken::new();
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
        let mode = if config.control_capable {
            config.mode
        } else {
            DesktopMode::Guide
        };
        Self(Arc::new(Desktop {
            control_capable: config.control_capable,
            modes: watch::channel(mode).0,
            grant: config.grant,
            frame_delivery: config.frame_delivery,
            state: Mutex::new(State {
                mode,
                connected: true,
                awaiting_first_frame: false,
                stamp: Stamp { target, epoch: 0 },
                epoch_token: CancellationToken::new(),
                share: config.share,
                stream: None,
                paused: false,
                closed: false,
                blocked: false,
                revision: 0,
                observed_sequence: 0,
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
            observed: watch::channel(None).0,
            reports: watch::channel(None).0,
            input: Arc::new(tokio::sync::Mutex::new(())),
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
    pub fn overlay(&self) -> OverlayHandle {
        OverlayHandle(self.clone())
    }

    #[must_use]
    pub fn subscribe_overlays(&self, authorize: Arc<OverlayViewer>) -> OverlaySubscription {
        OverlaySubscription {
            snapshots: self.0.overlays.subscribe(),
            authorize,
        }
    }

    /// Subscribe to the same paced frame delivery used by the model. The Host owns
    /// viewer authorization. Clone a frame and release the watch borrow before awaiting
    /// or calling controller methods. Slow subscribers may miss intermediate frames.
    #[must_use]
    pub fn subscribe_frames(&self) -> watch::Receiver<Option<ObservedDesktopFrame>> {
        self.0.observed.subscribe()
    }

    /// Observe input settlement independently of model result delivery.
    #[must_use]
    pub fn subscribe_input_reports(&self) -> InputReportSubscription {
        InputReportSubscription(self.0.reports.subscribe())
    }

    /// Observe input settlement through a raw watch receiver. Drop any watch
    /// reference before calling other APIs or awaiting; prefer owned reports from
    /// [`Self::subscribe_input_reports`].
    #[cfg(test)]
    fn input_reports(&self) -> watch::Receiver<Option<InputSettlement>> {
        self.0.reports.subscribe()
    }

    pub(crate) fn stamp(&self) -> Stamp {
        self.state().stamp
    }

    fn granted(&self, share: &DesktopShare, action: Action) -> bool {
        self.0
            .grant
            .as_ref()
            .is_some_and(|grant| grant(share, action))
    }

    pub(crate) fn offers(&self, environment: &Environment, action: Action) -> bool {
        let share = self.state().share.clone();
        // Mutation declarations describe statically available input, not today's grant.
        // Invocation still rechecks the grant, current mode and mount authority.
        let mutation = action.is_computer_mutation();
        share.as_ref().is_some_and(|share| {
            (if mutation {
                self.0.control_capable
            } else {
                self.granted(share, action)
            }) && environment.desktop_available(share.mount, action, !mutation)
        })
    }

    pub(crate) fn scope(&self) -> ControlScope {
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
            .filter(|basis| state.require(basis).is_ok());
        ControlScope {
            controller: self.clone(),
            stamp: state.stamp,
            share: state.share.clone(),
            revoked: state.epoch_token.clone(),
            basis,
        }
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
        self.0.observed.send_replace(None);
        self.publish(&mut state, OverlayUpdate::default());
        self.0.selection.send_replace(state.stamp.target);
    }

    /// The current control authority; reconnect never upgrades a downgraded controller.
    #[must_use]
    pub fn mode(&self) -> DesktopMode {
        self.state().mode
    }

    /// Change the mode without changing the socket declaration. Input still requires
    /// the current grant, mount, receipt, and (where applicable) a valid frame basis.
    ///
    /// # Errors
    /// Returns `Closed` after shutdown or `Denied` when native input was not prepared.
    pub fn set_mode(&self, mode: DesktopMode) -> Result<(), DesktopError> {
        let mut state = self.state();
        if state.closed {
            return Err(DesktopError::Closed);
        }
        if state.mode == mode {
            return Ok(());
        }
        if mode == DesktopMode::Control
            && (!self.0.control_capable || state.share.is_none() || self.0.grant.is_none())
        {
            return Err(DesktopError::Denied);
        }
        state.mode = mode;
        state.next_epoch();
        self.publish(&mut state, OverlayUpdate::default());
        self.0.selection.send_replace(state.stamp.target);
        self.0.modes.send_replace(mode);
        Ok(())
    }

    /// Revoke current automation input authority and continue in Guide.
    pub fn yield_control(&self) {
        let _ = self.set_mode(DesktopMode::Guide);
    }

    /// Observe mode changes independently of model delivery and display history.
    #[must_use]
    pub fn subscribe_mode(&self) -> watch::Receiver<DesktopMode> {
        self.0.modes.subscribe()
    }

    pub(crate) fn transport_reset(&self, reset: owlagent_model::realtime::RealtimeTransportReset) {
        use owlagent_model::realtime::RealtimeTransportReset;
        let mut state = self.state();
        if state.closed {
            return;
        }
        state.next_epoch();
        state.awaiting_first_frame = true;
        self.0.observed.send_replace(None);
        let mut downgraded = false;
        state.connected = match reset {
            RealtimeTransportReset::Disconnected => false,
            RealtimeTransportReset::Reconnected { state_restored } => {
                if !state_restored && state.mode == DesktopMode::Control {
                    state.mode = DesktopMode::Guide;
                    downgraded = true;
                }
                true
            }
        };
        self.publish(&mut state, OverlayUpdate::default());
        self.0.selection.send_replace(state.stamp.target);
        if downgraded {
            self.0.modes.send_replace(DesktopMode::Guide);
        }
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
            let downgraded = !state.connected && state.mode == DesktopMode::Control;
            if downgraded {
                state.mode = DesktopMode::Guide;
            }
            state.next_epoch();
            self.0.observed.send_replace(None);
            self.publish(&mut state, OverlayUpdate::default());
            self.0.selection.send_replace(state.stamp.target);
            if downgraded {
                self.0.modes.send_replace(DesktopMode::Guide);
            }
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
            || crate::environment::desktop::jpeg_size(&jpeg) != Some(size)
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
            image_size: size,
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
                if state.sending || state.closed || !state.connected || state.queued.is_none() {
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
                    .is_some_and(|share| self.granted(share, Action::ComputerObserve))
                    || !environment.is_some_and(|env| {
                        env.verify_desktop(&basis.execution, Action::ComputerObserve)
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
            state.observed_sequence = state
                .observed_sequence
                .checked_add(1)
                .expect("desktop frame sequence");
            self.0.observed.send_replace(Some(ObservedDesktopFrame {
                target: frame.stamp.target,
                display: frame
                    .basis
                    .as_ref()
                    .map(|basis| basis.geometry.display.clone()),
                image_size: frame.image_size,
                sequence: state.observed_sequence,
                jpeg: frame.jpeg.clone(),
            }));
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
            state.awaiting_first_frame = false;
            state.delivered = pending
                .frame
                .basis
                .filter(|basis| state.stream == Some(basis.stream));
            self.0.frames.notify_one();
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep stream replacement and cleanup on one screen owner"
    )]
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
            if let Some((share, environment)) = share
                .zip(environment.as_ref())
                .filter(|(share, _)| self.granted(share, Action::ComputerObserve))
            {
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(()),
                    _ = selection.changed() => continue,
                    result = self.open_screen(environment, &share, &cancel) => result,
                };
                let Ok((lease, mut stream)) = result else {
                    // The native share can still admit keyboard, clipboard and cached
                    // reference operations. Only the reserved `live` basis needs this stream.
                    tokio::select! {
                        () = cancel.cancelled() => return Ok(()),
                        _ = selection.changed() => continue,
                    }
                };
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
                                            Action::ComputerObserve,
                                        )
                                    });
                                if let Err(error) = outcome {
                                    break Err(error.into());
                                }
                                if !self.granted(&share, Action::ComputerObserve) {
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
                        self.0.observed.send_replace(None);
                    }
                }
                timeout(PORT_TIMEOUT, stream.close())
                    .await
                    .map_err(|_| DesktopError::InputBlocked)??;
                if result.is_err() {
                    tokio::select! {
                        () = cancel.cancelled() => return Ok(()),
                        _ = selection.changed() => (),
                    }
                }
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
        if !self.granted(share, Action::ComputerObserve) {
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

    fn block_input(&self) {
        let mut state = self.state();
        if !state.blocked {
            state.blocked = true;
            state.paused = true;
            state.next_epoch();
            self.publish(&mut state, OverlayUpdate::default());
        }
    }

    fn invalidate_basis(&self, pin: &InputBasis) {
        let mut state = self.state();
        if state.stamp == pin.stamp && state.basis_revision == pin.revision {
            state.reset_input();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn prepared_guide_advertises_input_and_shares_only_paced_model_frames() {
        let (catalog, share) = crate::realtime::tests::native_capture_fixture();
        let (owner, _) = catalog.bind();
        owner.stage(&std::collections::BTreeMap::new()).unwrap();
        owner.activate();
        let environment = owner.view();
        let desktop = DesktopController::new(
            LiveDesktopConfig::new(DesktopMode::Guide)
                .with_control_capable(true)
                .native_share(
                    share,
                    Arc::new(|_, action| action == Action::ComputerObserve),
                ),
        );
        let mutation = Action::ComputerClick;
        assert!(desktop.offers(&environment, mutation));
        assert_eq!(
            desktop.scope().check(mutation, false),
            Err(DesktopError::Denied)
        );
        desktop.set_mode(DesktopMode::Control).unwrap();
        let control = desktop.scope();
        desktop
            .overlay_for(
                control.stamp,
                OverlayUpdate {
                    virtual_cursor: Some(super::super::Point { x: 100, y: 100 }),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(desktop.0.overlays.borrow().virtual_cursor.is_some());
        desktop.yield_control();
        assert_eq!(desktop.mode(), DesktopMode::Guide);
        assert!(control.revoked.is_cancelled());
        assert!(desktop.0.overlays.borrow().virtual_cursor.is_none());

        // Drive synthetic capture bytes through the real model dispatch queue.
        let mut observed = desktop.subscribe_frames();
        for sequence in 1u8..=2 {
            let jpeg = Bytes::from(vec![sequence]);
            let stamp = desktop.stamp();
            let basis_revision = desktop.begin_capture(stamp, None).unwrap().unwrap();
            assert!(
                desktop
                    .commit_capture(FrameOffer {
                        jpeg: jpeg.clone(),
                        stamp,
                        image_size: [20, 10],
                        basis_revision,
                        basis: None,
                        digest: [sequence; 32],
                    })
                    .unwrap()
            );
            let started = Instant::now();
            let frame = desktop.next_frame().await;
            if sequence == 2 {
                assert_eq!(started.elapsed(), FRAME_INTERVAL);
            }
            let receipt = InputReceipt::Item(sequence.to_string());
            desktop.commit_frame(None, frame, &receipt, &mut || true);
            let snapshot = observed.borrow_and_update().clone().unwrap();
            assert_eq!(snapshot.jpeg, jpeg);
            assert_eq!(snapshot.sequence, u64::from(sequence));
            assert_eq!(snapshot.target, desktop.0.overlays.borrow().target);
            desktop.acknowledge(&receipt);
            desktop.frame_finished(stamp, false);
        }
        desktop.close();
        assert!(observed.borrow().is_none());
        owner.freeze();
        assert_eq!(
            owner.close(Instant::now() + Duration::from_secs(1)).await,
            []
        );
    }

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
        assert!(desktop.input_reports().borrow().is_none());
        let stamp = desktop.stamp();
        let old_basis = Basis {
            execution: lease.evidence(),
            lease,
            stream: Uuid::new_v4(),
            geometry: DisplayGeometry {
                display: "main".into(),
                evidence: crate::environment::desktop::FrameGeometry::Native {
                    geometry: crate::environment::desktop::NativeGeometry {
                        origin: [0, 0],
                        extent: [2000, 1000],
                    },
                },
                image_size: [20, 10],
            },
        };
        let mut new_basis = old_basis.clone();
        new_basis.geometry.evidence = crate::environment::desktop::FrameGeometry::Native {
            geometry: crate::environment::desktop::NativeGeometry {
                origin: [100, 0],
                extent: [2000, 1000],
            },
        };
        let old_ack = InputReceipt::Item("old-layout".into());
        {
            let mut state = desktop.state();
            state.stream = Some(old_basis.stream);
            state.delivered = Some(old_basis.clone());
            state.pending = Some(Pending {
                frame: FrameOffer {
                    jpeg: Bytes::new(),
                    stamp,
                    image_size: [20, 10],
                    basis_revision: state.basis_revision,
                    basis: Some(old_basis),
                    digest: [1; 32],
                },
                receipt: old_ack.clone(),
                deadline: Instant::now() + PORT_TIMEOUT,
            });
        }
        let pin = desktop.scope().basis.unwrap();
        assert_eq!(desktop.state().require(&pin), Ok(()));

        let revision = desktop
            .begin_capture(stamp, Some(&new_basis))
            .unwrap()
            .unwrap();
        // No hash or capture commit has run yet. The old permit and ACK must already be stale.
        assert_eq!(desktop.state().require(&pin), Err(DesktopError::StaleMount));
        desktop.acknowledge(&old_ack);
        assert!(desktop.scope().basis.is_none());
        assert_eq!(desktop.state().require(&pin), Err(DesktopError::StaleMount));

        assert!(
            desktop
                .commit_capture(FrameOffer {
                    jpeg: Bytes::new(),
                    stamp,
                    image_size: [20, 10],
                    basis_revision: revision,
                    basis: Some(new_basis),
                    digest: [2; 32],
                })
                .unwrap()
        );
        assert!(desktop.scope().basis.is_none());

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
                image_size: [20, 10],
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
