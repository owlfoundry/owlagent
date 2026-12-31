//! Shared demultiplexing and atomic writer pump for WS and trusted pipes.

use std::{
    collections::{HashMap, VecDeque},
    future::{Future, pending},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::{
    sync::{Notify, oneshot, watch},
    time::{self, Instant},
};
use tokio_tungstenite::tungstenite::http::HeaderValue;

use super::{
    Carrier, Config, Data, Dispatch, RESOURCE_SLOTS, ReverseAttachment, TRANSFER_SLOTS,
    TransferOptions, TransportError, acquisition,
};
use crate::{
    eipd::{Frame, FrameError, Kind, ResetStatus, Selectors, TransferError, TransferState, WINDOW},
    inventory::{Admission, MethodSpec},
    protocol::{Limits, Outbound, Response, Route, RoutedResponse, SessionId},
};

pub(super) enum Wire {
    Control(Bytes),
    Binary(Bytes),
    Ping(Bytes),
    Pong(Bytes),
}

const DATA_BATCH_BYTES: usize = 64 * 1024;
const INITIAL_WINDOW_BATCHES: usize = 2;
const MIN_WINDOW_BATCHES: usize = 1;
const MAX_WINDOW_BATCHES: usize = 16;
const EXPAND_QUEUE_DELAY: Duration = Duration::from_millis(20);
const SHRINK_QUEUE_DELAY: Duration = Duration::from_millis(35);
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const PONG_TIMEOUT: Duration = Duration::from_secs(60);

struct InFlightPing {
    nonce: [u8; 8],
    sent_at: Instant,
    deadline: Option<Instant>,
    solo: bool,
    data_bytes: usize,
}

struct MinRtt {
    current: Duration,
    window_started: Instant,
    window_min: Duration,
}

impl MinRtt {
    fn new(now: Instant, rtt: Duration) -> Self {
        Self {
            current: rtt,
            window_started: now,
            window_min: Duration::MAX,
        }
    }

    fn observe(&mut self, now: Instant, rtt: Duration, solo: bool) {
        if rtt <= self.current {
            *self = Self::new(now, rtt);
        } else if solo {
            self.window_min = self.window_min.min(rtt);
            if now - self.window_started >= MIN_RTT_WINDOW {
                *self = Self::new(now, self.window_min);
            }
        }
    }
}

struct WsBackpressure {
    in_flight: VecDeque<InFlightPing>,
    window_batches: usize,
    batch_bytes: usize,
    inflight_data_bytes: usize,
    data_waiting_for_window: bool,
    sequence: u64,
    min_rtt: Option<MinRtt>,
    next_keepalive: Instant,
}

impl Default for WsBackpressure {
    fn default() -> Self {
        Self {
            in_flight: VecDeque::new(),
            window_batches: INITIAL_WINDOW_BATCHES,
            batch_bytes: 0,
            inflight_data_bytes: 0,
            data_waiting_for_window: false,
            sequence: 0,
            min_rtt: None,
            next_keepalive: Instant::now() + PING_INTERVAL,
        }
    }
}

impl WsBackpressure {
    fn window_bytes(&self) -> usize {
        self.window_batches * DATA_BATCH_BYTES
    }

    fn can_send_data(&self) -> bool {
        self.inflight_data_bytes + self.batch_bytes < self.window_bytes()
    }

    fn can_send_frame(&self, frame_bytes: usize) -> bool {
        let outstanding = self.inflight_data_bytes + self.batch_bytes;
        // A negotiated frame larger than the current window can go only by itself.
        outstanding == 0 || outstanding + frame_bytes <= self.window_bytes()
    }

    fn next_ping(&mut self) -> Option<Bytes> {
        (self.batch_bytes >= DATA_BATCH_BYTES
            || self
                .keepalive_deadline()
                .is_some_and(|at| Instant::now() >= at))
        .then(|| self.ping())
    }

    fn keepalive_deadline(&self) -> Option<Instant> {
        self.in_flight.is_empty().then_some(self.next_keepalive)
    }

    fn ping(&mut self) -> Bytes {
        self.sequence += 1;
        Bytes::copy_from_slice(&self.sequence.to_be_bytes())
    }

    fn sent_ping(&mut self, nonce: [u8; 8], now: Instant) {
        self.next_keepalive = now + PING_INTERVAL;
        let data_bytes = std::mem::take(&mut self.batch_bytes);
        self.inflight_data_bytes += data_bytes;
        self.in_flight.push_back(InFlightPing {
            nonce,
            sent_at: now,
            deadline: None,
            solo: self.in_flight.is_empty(),
            data_bytes,
        });
    }

    fn flushed_ping(&mut self, nonce: [u8; 8], now: Instant) {
        // The only write in progress is the newest Ping, unless it already got a Pong.
        if let Some(ping) = self.in_flight.back_mut().filter(|ping| ping.nonce == nonce) {
            ping.deadline = Some(now + PONG_TIMEOUT);
        }
    }

    fn acknowledge(&mut self, nonce: &[u8], now: Instant) {
        let Some(index) = self.in_flight.iter().position(|ping| ping.nonce == nonce) else {
            return;
        };
        let window_full = !self.can_send_data() || self.data_waiting_for_window;
        self.data_waiting_for_window = false;
        let ping = &self.in_flight[index];
        let rtt = now.saturating_duration_since(ping.sent_at);
        // Only the Pong's own Ping supplies an RTT; earlier Pings get a cumulative ACK.
        if let Some(minimum) = &mut self.min_rtt {
            minimum.observe(now, rtt, ping.solo);
        } else {
            self.min_rtt = Some(MinRtt::new(now, rtt));
        }
        self.inflight_data_bytes -= self
            .in_flight
            .drain(..=index)
            .map(|ping| ping.data_bytes)
            .sum::<usize>();
        if let Some(minimum) = &self.min_rtt {
            let queue_delay = rtt.saturating_sub(minimum.current);
            if queue_delay > SHRINK_QUEUE_DELAY {
                self.window_batches = (self.window_batches / 2).max(MIN_WINDOW_BATCHES);
            } else if window_full && queue_delay < EXPAND_QUEUE_DELAY {
                self.window_batches = (self.window_batches + 1).min(MAX_WINDOW_BATCHES);
            }
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.in_flight.front().and_then(|ping| ping.deadline)
    }
}

struct Pending {
    method: &'static MethodSpec,
    limit: usize,
    response: oneshot::Sender<Result<Response, TransportError>>,
    dispatched: bool,
    owner: Option<Arc<AtomicBool>>,
}

struct Entry {
    active: Arc<AtomicBool>,
    limit: usize,
    wire: TransferState,
    incoming: VecDeque<(Bytes, u64)>,
    outgoing: VecDeque<DataPacket>,
    published: u64,
    reset: Cleanup,
    failure: Option<TransportError>,
    dropped: bool,
}

struct DataPacket {
    body: Bytes,
    boundary: Option<u64>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Cleanup {
    Open,
    Pending,
    Confirmed,
    Unconfirmed,
}

impl Entry {
    fn enqueue(&mut self, frame: &Frame) -> Result<(), TransportError> {
        if self.outgoing.len() >= WINDOW + 2 {
            return Err(TransportError::Transfer);
        }
        let body = frame
            .encode(self.limit)
            .map_err(|_| TransportError::Transfer)?;
        let boundary =
            (frame.kind == Kind::Chunk).then(|| frame.offset + frame.payload.len() as u64);
        self.outgoing.push_back(DataPacket { body, boundary });
        Ok(())
    }

    fn reset(&mut self, reason: ResetStatus) {
        if self.reset != Cleanup::Open {
            return;
        }
        self.reset = Cleanup::Pending;
        self.active.store(false, Ordering::Release);
        self.incoming.clear();
        self.outgoing.clear();
        let frame = self.wire.reset(reason);
        if self.enqueue(&frame).is_err() {
            self.failure = Some(TransportError::CleanupUnconfirmed);
        }
    }

    fn receive(&mut self, frame: &Frame) {
        if self.reset != Cleanup::Open {
            if frame.kind == Kind::Reset {
                self.reset = cleanup_status(frame);
                self.outgoing.clear();
                if self.reset == Cleanup::Unconfirmed {
                    self.failure = Some(TransportError::CleanupUnconfirmed);
                }
            }
            return;
        }
        if frame.payload.len() + frame.selectors.overhead() > self.limit
            || frame.kind == Kind::Credit && frame.offset > self.published
            || self.wire.receive(frame).is_err()
        {
            self.failure = Some(TransportError::Transfer);
            self.reset(ResetStatus::Protocol);
            return;
        }
        match frame.kind {
            Kind::Chunk => self
                .incoming
                .push_back((frame.payload.clone(), self.wire.total())),
            Kind::Reset => {
                self.active.store(false, Ordering::Release);
                self.incoming.clear();
                self.outgoing.clear();
                self.failure = Some(TransportError::Transfer);
                self.reset = cleanup_status(frame);
            }
            _ => (),
        }
    }
}

fn cleanup_status(frame: &Frame) -> Cleanup {
    if frame.reset == Some(ResetStatus::Internal) {
        Cleanup::Unconfirmed
    } else {
        Cleanup::Confirmed
    }
}

struct ControlPacket {
    route: Route,
    body: Bytes,
    dispatch: Dispatch,
}
enum Outgoing {
    Control(ControlPacket),
    Unfenced(Wire),
}

type ScopeQueue = (Option<SessionId>, VecDeque<ControlPacket>);

#[derive(Default)]
struct FairControl(VecDeque<ScopeQueue>);

impl FairControl {
    fn push(&mut self, packet: ControlPacket) {
        if let Some((_, queue)) = self
            .0
            .iter_mut()
            .find(|(id, _)| *id == packet.route.session)
        {
            queue.push_back(packet);
        } else {
            self.0
                .push_back((packet.route.session.clone(), VecDeque::from([packet])));
        }
    }

    fn pop(&mut self) -> Option<ControlPacket> {
        let (scope, mut queue) = self.0.pop_front()?;
        let packet = queue.pop_front();
        if !queue.is_empty() {
            self.0.push_back((scope, queue));
        }
        packet
    }

    fn remove(&mut self, route: &Route) -> bool {
        let Some(index) = self.0.iter().position(|(scope, _)| *scope == route.session) else {
            return false;
        };
        let queue = &mut self.0[index].1;
        let before = queue.len();
        queue.retain(|packet| packet.route != *route);
        let removed = queue.len() != before;
        if queue.is_empty() {
            self.0.remove(index);
        }
        removed
    }
}

const RETIREMENT_SLOTS: usize = 256;

fn remember<T: PartialEq>(history: &mut VecDeque<T>, key: T) {
    if history.contains(&key) {
        return;
    }
    if history.len() == RETIREMENT_SLOTS {
        history.pop_front();
    }
    history.push_back(key);
}

#[derive(Default)]
struct State {
    failed: bool,
    pending: HashMap<Route, Pending>,
    control: [FairControl; 4],
    transfers: HashMap<Selectors, Entry>,
    round_robin: VecDeque<Selectors>,
    sessions: HashMap<SessionId, Arc<AtomicBool>>,
    retired_requests: VecDeque<Route>,
    completed_requests: VecDeque<Route>,
    retired_transfers: VecDeque<(Selectors, Cleanup)>,
    cursor: usize,
    pending_pong: Option<Bytes>,
    backpressure: Option<WsBackpressure>,
}

impl State {
    fn next(&mut self) -> Option<Outgoing> {
        // Preserve weighted progress for control and eligible data.
        const ORDER: [usize; 8] = [0, 1, 4, 2, 1, 3, 4, 3];
        if let Some(payload) = self.pending_pong.take() {
            return Some(Outgoing::Unfenced(Wire::Pong(payload)));
        }
        if let Some(nonce) = self
            .backpressure
            .as_mut()
            .and_then(WsBackpressure::next_ping)
        {
            return Some(Outgoing::Unfenced(Wire::Ping(nonce)));
        }
        for _ in ORDER {
            let class = ORDER[self.cursor];
            self.cursor = (self.cursor + 1) % ORDER.len();
            let frame = match class {
                0..=3 => self.control[class].pop().map(Outgoing::Control),
                _ => self.next_data().map_or_else(
                    || {
                        let pressure = self.backpressure.as_mut()?;
                        // Fence a partial batch if the next frame would cross the byte budget.
                        (pressure.data_waiting_for_window && pressure.batch_bytes != 0)
                            .then(|| Outgoing::Unfenced(Wire::Ping(pressure.ping())))
                    },
                    |body| Some(Outgoing::Unfenced(Wire::Binary(body))),
                ),
            };
            if frame.is_some() {
                return frame;
            }
        }
        None
    }

    fn retire_request(&mut self, route: &Route, error: TransportError) {
        let _ = self.control.iter_mut().any(|lane| lane.remove(route));
        if let Some(entry) = self.pending.remove(route) {
            remember(&mut self.retired_requests, route.clone());
            let failure = if entry.dispatched {
                error
            } else {
                TransportError::NotAdmitted
            };
            let _ = entry.response.send(Err(failure));
        }
    }

    fn retire_session(&mut self, session: &SessionId) {
        self.fence_session(session, false);
    }

    fn fence_session(&mut self, session: &SessionId, settle_dispatched: bool) {
        if let Some(active) = self.sessions.remove(session) {
            active.store(false, Ordering::Release);
        }
        let requests = self
            .pending
            .iter()
            .filter(|(route, request)| {
                route.session.as_ref() == Some(session)
                    && !(settle_dispatched && request.dispatched)
            })
            .map(|(route, _)| route.clone())
            .collect::<Vec<_>>();
        for route in requests {
            self.retire_request(&route, TransportError::Disconnected);
        }
        self.completed_requests.retain(|route| {
            if route.session.as_ref() != Some(session) {
                return true;
            }
            remember(&mut self.retired_requests, route.clone());
            false
        });
        let transfers = self
            .transfers
            .keys()
            .filter(|key| key.session() == session.as_str())
            .cloned()
            .collect::<Vec<_>>();
        for selectors in transfers {
            self.remove(&selectors);
        }
    }

    fn next_data(&mut self) -> Option<Bytes> {
        for _ in 0..self.round_robin.len() {
            let selectors = self.round_robin.pop_front()?;
            let Some(entry) = self.transfers.get_mut(&selectors) else {
                continue;
            };
            if let Some(packet) = entry.outgoing.front()
                && let Some(pressure) = &mut self.backpressure
                && (!pressure.can_send_data() || !pressure.can_send_frame(packet.body.len()))
            {
                // Retry the same transfer when credit arrives, even if smaller frames queue behind it.
                self.round_robin.push_front(selectors);
                pressure.data_waiting_for_window = true;
                return None;
            }
            self.round_robin.push_back(selectors);
            if let Some(packet) = entry.outgoing.pop_front() {
                if let Some(boundary) = packet.boundary {
                    entry.published = boundary;
                }
                return Some(packet.body);
            }
        }
        None
    }

    fn retired_transfer(&self, selectors: &Selectors) -> Option<Cleanup> {
        self.retired_transfers
            .iter()
            .find_map(|(key, cleanup)| (key == selectors).then_some(*cleanup))
    }

    fn remove(&mut self, selectors: &Selectors) {
        if let Some(entry) = self.transfers.remove(selectors) {
            entry.active.store(false, Ordering::Release);
            remember(
                &mut self.retired_transfers,
                (selectors.clone(), entry.reset),
            );
        }
        self.round_robin.retain(|key| key != selectors);
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Notify,
    stopped: watch::Sender<bool>,
}

impl Shared {
    fn stop(&self) {
        let mut state = self.state.lock().expect("EIP pump state");
        for active in state.sessions.values() {
            active.store(false, Ordering::Release);
        }
        for entry in state.transfers.values() {
            entry.active.store(false, Ordering::Release);
        }
        *state = State {
            failed: true,
            ..State::default()
        };
        self.stopped.send_replace(true);
        self.changed.notify_waiters();
    }

    fn pong_deadline(&self) -> Option<Instant> {
        self.state
            .lock()
            .expect("EIP pump state")
            .backpressure
            .as_ref()
            .and_then(WsBackpressure::deadline)
    }

    async fn wait_for_missing_pong(&self) {
        loop {
            let changed = self.changed.notified();
            let deadline = self.pong_deadline();
            tokio::select! {
                () = changed => (),
                () = async {
                    if let Some(deadline) = deadline { time::sleep_until(deadline).await; } else { pending().await }
                } => {
                    if self.pong_deadline().is_some_and(|deadline| time::Instant::now() >= deadline) {
                        return;
                    }
                }
            }
        }
    }

    async fn write_unfenced(
        &self,
        writer: &mut impl WriteWire,
        packet: Wire,
        deadline: Duration,
        websocket: bool,
    ) -> Result<(), TransportError> {
        let nonce = match &packet {
            Wire::Ping(body) => Some(body[..].try_into().expect("8-byte Ping nonce")),
            _ => None,
        };
        let binary_bytes = match &packet {
            Wire::Binary(body) if websocket => body.len(),
            _ => 0,
        };
        let mut begin = |send: &mut dyn FnMut() -> bool| {
            let sent = send();
            // Register before flush: the read half can receive the Pong while flush is pending.
            if sent && let Some(nonce) = nonce {
                let mut state = self.state.lock().expect("EIP pump state");
                let backpressure = state
                    .backpressure
                    .as_mut()
                    .ok_or(TransportError::Disconnected)?;
                backpressure.sent_ping(nonce, Instant::now());
            }
            Ok(sent)
        };
        time::timeout(deadline, writer.write(packet, &mut begin))
            .await
            .map_err(|_| TransportError::Disconnected)??;
        if nonce.is_some() || binary_bytes != 0 {
            let mut state = self.state.lock().expect("EIP pump state");
            if let Some(backpressure) = &mut state.backpressure {
                if let Some(nonce) = nonce {
                    backpressure.flushed_ping(nonce, Instant::now());
                    self.changed.notify_waiters();
                } else {
                    backpressure.batch_bytes += binary_bytes;
                }
            }
        }
        Ok(())
    }

    fn receive(&self, packet: Wire, limits: Limits) -> Result<(), TransportError> {
        match packet {
            Wire::Control(body) => {
                let routed = RoutedResponse::route(&body, limits.response)
                    .map_err(TransportError::InvalidResponse)?;
                self.receive_control(routed.route.clone(), |method, limit| {
                    routed
                        .decode(method, limit)
                        .map_err(TransportError::InvalidResponse)
                });
            }
            Wire::Binary(body) => {
                let decoded = Frame::decode(&body, limits.frame);
                let mut state = self.state.lock().expect("EIP pump state");
                let selectors = match &decoded {
                    Ok(frame) => &frame.selectors,
                    Err(FrameError::Malformed(selectors)) => selectors,
                    Err(FrameError::Unrouteable) => return Err(TransportError::Disconnected),
                };
                if let Some(entry) = state.transfers.get_mut(selectors) {
                    if let Ok(frame) = &decoded {
                        entry.receive(frame);
                    } else {
                        entry.failure = Some(TransportError::Transfer);
                        entry.reset(ResetStatus::Protocol);
                    }
                    if entry.dropped && entry.reset == Cleanup::Confirmed {
                        state.remove(selectors);
                    }
                } else if state.retired_transfer(selectors).is_none() {
                    let session = SessionId::new(selectors.session())
                        .map_err(|_| TransportError::Disconnected)?;
                    if state.sessions.contains_key(&session) {
                        state.retire_session(&session);
                    }
                }
            }
            Wire::Ping(payload) => {
                self.state.lock().expect("EIP pump state").pending_pong = Some(payload);
            }
            Wire::Pong(nonce) => {
                let mut state = self.state.lock().expect("EIP pump state");
                if let Some(backpressure) = &mut state.backpressure {
                    let now = Instant::now();
                    if backpressure
                        .deadline()
                        .is_some_and(|deadline| now >= deadline)
                    {
                        return Err(TransportError::Disconnected);
                    }
                    backpressure.acknowledge(&nonce, now);
                }
            }
        }
        self.changed.notify_waiters();
        Ok(())
    }

    fn receive_control(
        &self,
        route: Route,
        decode: impl FnOnce(&'static MethodSpec, usize) -> Result<Response, TransportError>,
    ) {
        let (method, limit) = {
            let mut state = self.state.lock().expect("EIP pump state");
            match state.pending.get(&route) {
                Some(pending) if pending.dispatched => (pending.method, pending.limit),
                Some(_) => {
                    state.retire_request(&route, TransportError::NotAdmitted);
                    if let Some(session) = &route.session {
                        state.retire_session(session);
                    }
                    return;
                }
                None => {
                    if !state.retired_requests.contains(&route)
                        && let Some(session) = &route.session
                        && state.sessions.contains_key(session)
                    {
                        state.retire_session(session);
                    }
                    return;
                }
            }
        };
        let response = decode(method, limit);
        let mut state = self.state.lock().expect("EIP pump state");
        // A takeover or timeout can retire this exact request during decoding.
        let Some(pending) = state.pending.remove(&route) else {
            return;
        };
        if let Some(session) = &route.session {
            let current = state.sessions.get(session);
            let old_owner = pending
                .owner
                .as_ref()
                .is_some_and(|owner| current.is_none_or(|active| !Arc::ptr_eq(owner, active)));
            if old_owner {
                remember(&mut state.retired_requests, route);
            } else if response.is_err() {
                let session = session.clone();
                remember(&mut state.retired_requests, route);
                state.retire_session(&session);
            } else {
                remember(&mut state.completed_requests, route);
            }
        }
        let _ = pending.response.send(response);
    }
}

pub(super) trait ReadWire: Send + 'static {
    fn read(&mut self) -> impl Future<Output = Result<Wire, TransportError>> + Send;
}

pub(super) type FirstWrite<'a> =
    dyn FnMut(&mut dyn FnMut() -> bool) -> Result<bool, TransportError> + Send + 'a;

pub(super) trait WriteWire: Send + 'static {
    fn write(
        &mut self,
        packet: Wire,
        begin: &mut FirstWrite<'_>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;
}

pub(super) struct Framed {
    shared: Arc<Shared>,
    deadline: Duration,
    credential: Option<HeaderValue>,
}

impl Framed {
    pub(super) fn start(
        mut reader: impl ReadWire,
        mut writer: impl WriteWire,
        config: Config,
        reverse_credential: Option<HeaderValue>,
    ) -> Result<Self, TransportError> {
        let limits = config.checked()?;
        let websocket = reverse_credential.is_some();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                backpressure: websocket.then(WsBackpressure::default),
                ..State::default()
            }),
            ..Shared::default()
        });
        let read_state = shared.clone();
        let write_state = shared.clone();
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| TransportError::Configuration)?;
        runtime.spawn(async move {
            let read = async {
                loop {
                    read_state.receive(reader.read().await?, limits)?;
                }
                #[allow(unreachable_code)]
                Ok::<(), TransportError>(())
            };
            let write = async {
                loop {
                    let changed = write_state.changed.notified();
                    let (packet, keepalive) = {
                        let mut state = write_state.state.lock().expect("EIP pump state");
                        if state.failed {
                            return Err::<(), _>(TransportError::Disconnected);
                        }
                        let packet = state.next();
                        let keepalive = state.backpressure.as_ref().and_then(WsBackpressure::keepalive_deadline);
                        (packet, keepalive)
                    };
                    match packet {
                        Some(Outgoing::Control(ControlPacket {
                            route,
                            body,
                            mut dispatch,
                        })) => {
                            let mut begin = |send: &mut dyn FnMut() -> bool| {
                                let mut state = write_state.state.lock().expect("EIP pump state");
                                let pending = state
                                    .pending
                                    .get_mut(&route)
                                    .ok_or(TransportError::NotAdmitted)?;
                                let sent = dispatch.commit(send)?;
                                pending.dispatched = sent;
                                Ok(sent)
                            };
                            let result = tokio::time::timeout(
                                config.deadline,
                                writer.write(Wire::Control(body), &mut begin),
                            )
                            .await
                            .map_err(|_| TransportError::Disconnected)?;
                            if matches!(result, Err(TransportError::NotAdmitted)) {
                                write_state
                                    .state
                                    .lock()
                                    .expect("EIP pump state")
                                    .retire_request(&route, TransportError::NotAdmitted);
                            } else {
                                result?;
                            }
                        }
                        Some(Outgoing::Unfenced(packet)) => {
                            write_state
                                .write_unfenced(&mut writer, packet, config.deadline, websocket)
                                .await?;
                        }
                        None => tokio::select! {
                            () = changed => (),
                            () = async {
                                if let Some(at) = keepalive { time::sleep_until(at).await; } else { pending().await }
                            } => (),
                        },
                    }
                }
            };
            tokio::select! {
                () = read_state.wait_for_missing_pong(), if websocket => (),
                _ = read => (),
                _ = write => (),
            }
            read_state.stop();
        });
        Ok(Self {
            shared,
            deadline: config.deadline,
            credential: reverse_credential,
        })
    }
}

impl Drop for Framed {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

impl Carrier for Framed {
    fn control(
        &self,
        request: Outbound,
        dispatch: Dispatch,
    ) -> BoxFuture<'static, Result<Response, TransportError>> {
        let shared = self.shared.clone();
        let deadline = if acquisition(request.method) {
            self.deadline.saturating_mul(2)
        } else {
            self.deadline
        };
        Box::pin(async move {
            let (tx, mut rx) = oneshot::channel();
            let route = request.route;
            {
                let mut state = shared.state.lock().expect("EIP pump state");
                if state.failed || !dispatch.allowed() {
                    return Err(TransportError::NotAdmitted);
                }
                let class = match request.method.admission {
                    Admission::Keepalive => 0,
                    Admission::Control => 1,
                    Admission::Reconcile => 2,
                    Admission::Ordinary => 3,
                };
                state.pending.insert(
                    route.clone(),
                    Pending {
                        method: request.method,
                        limit: request.response_limit,
                        response: tx,
                        dispatched: false,
                        owner: dispatch.session.clone(),
                    },
                );
                state.control[class].push(ControlPacket {
                    route: route.clone(),
                    body: request.body,
                    dispatch,
                });
            }
            shared.changed.notify_waiters();
            if let Ok(response) = tokio::time::timeout(deadline, &mut rx).await {
                return response.map_err(|_| TransportError::Disconnected)?;
            }
            shared
                .state
                .lock()
                .expect("EIP pump state")
                .retire_request(&route, TransportError::Disconnected);
            rx.await.map_err(|_| TransportError::Disconnected)?
        })
    }

    fn register_session(&self, session: SessionId, active: Arc<AtomicBool>) {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if state.failed {
            active.store(false, Ordering::Release);
        } else {
            state.sessions.insert(session, active);
        }
    }

    fn open(
        &self,
        options: TransferOptions,
        _claimed: bool,
    ) -> BoxFuture<'_, Result<Box<dyn Data>, TransportError>> {
        Box::pin(async move {
            let live = options.live;
            let mut data = self
                .claim_transfer(options, false)?
                .ok_or(TransportError::Busy)?;
            data.progress(|entry| Ok(entry.wire.attached().then_some(())), true)
                .await?;
            data.live = live;
            Ok(Box::new(data) as Box<dyn Data>)
        })
    }

    fn discard_unclaimed(
        &self,
        options: TransferOptions,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            if let Some(mut data) = self.claim_transfer(options, true)? {
                data.abandon().await?;
            }
            Ok(())
        })
    }

    fn detach(&self, session: &SessionId) {
        self.shared
            .state
            .lock()
            .expect("EIP pump state")
            .retire_session(session);
        self.shared.changed.notify_waiters();
    }

    fn fence(&self, session: &SessionId) {
        self.shared
            .state
            .lock()
            .expect("EIP pump state")
            .fence_session(session, true);
        self.shared.changed.notify_waiters();
    }

    fn fixed_identity(&self) -> bool {
        true
    }

    fn reverse_attachment(&self) -> Option<ReverseAttachment> {
        Some(ReverseAttachment {
            credential: self.credential.clone()?,
            stopped: self.shared.stopped.subscribe(),
        })
    }
}

impl Framed {
    fn claim_transfer(
        &self,
        options: TransferOptions,
        discard: bool,
    ) -> Result<Option<FramedData>, TransportError> {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if state.failed || !options.session_active.load(Ordering::Acquire) {
            return Err(TransportError::Attachment);
        }
        if let Some(cleanup) = state.retired_transfer(&options.selectors) {
            return match (discard, cleanup) {
                (true, Cleanup::Confirmed) => Ok(None),
                (true, Cleanup::Pending | Cleanup::Unconfirmed) => {
                    Err(TransportError::CleanupUnconfirmed)
                }
                _ => Err(TransportError::Busy),
            };
        }
        let active = if let Some(entry) = state.transfers.get_mut(&options.selectors) {
            // A cancelled attach already queued RESET. Take over waiting for that same reply.
            if !discard || !entry.dropped {
                return Err(TransportError::Busy);
            }
            entry.dropped = false;
            entry.active.clone()
        } else {
            let limit = TRANSFER_SLOTS + if discard { RESOURCE_SLOTS } else { 0 };
            if state.transfers.len() >= limit {
                return Err(TransportError::Busy);
            }
            let active = Arc::new(AtomicBool::new(!discard));
            let mut entry = Entry {
                active: active.clone(),
                limit: options.limit,
                wire: TransferState::new(options.selectors.clone(), options.direction),
                incoming: VecDeque::new(),
                outgoing: VecDeque::new(),
                published: 0,
                reset: Cleanup::Open,
                failure: None,
                dropped: false,
            };
            if discard {
                entry.reset(ResetStatus::Cancelled);
            } else {
                let attach = entry.wire.attach().map_err(|_| TransportError::Transfer)?;
                entry.enqueue(&attach)?;
            }
            state.round_robin.push_back(options.selectors.clone());
            state.transfers.insert(options.selectors.clone(), entry);
            self.shared.changed.notify_waiters();
            active
        };
        Ok(Some(FramedData {
            shared: self.shared.clone(),
            selectors: options.selectors,
            active,
            deadline: self.deadline,
            live: false,
            credit: None,
            done: false,
        }))
    }
}

struct FramedData {
    shared: Arc<Shared>,
    selectors: Selectors,
    active: Arc<AtomicBool>,
    deadline: Duration,
    live: bool,
    credit: Option<u64>,
    done: bool,
}

impl FramedData {
    async fn wait<T>(
        &mut self,
        mut check: impl FnMut(&mut Entry) -> Result<Option<T>, TransportError>,
    ) -> Result<T, TransportError> {
        loop {
            let changed = self.shared.changed.notified();
            let answer = {
                let mut state = self.shared.state.lock().expect("EIP pump state");
                let entry = state
                    .transfers
                    .get_mut(&self.selectors)
                    .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
                    .ok_or(TransportError::Disconnected)?;
                if let Some(error) = &entry.failure {
                    return Err(error.clone());
                }
                if entry.reset != Cleanup::Open {
                    return Err(TransportError::Transfer);
                }
                check(entry)?
            };
            if let Some(answer) = answer {
                self.shared.changed.notify_waiters();
                return Ok(answer);
            }
            changed.await;
        }
    }

    async fn progress<T>(
        &mut self,
        check: impl FnMut(&mut Entry) -> Result<Option<T>, TransportError>,
        bounded: bool,
    ) -> Result<T, TransportError> {
        if !bounded {
            return self.wait(check).await;
        }
        if let Ok(result) = tokio::time::timeout(self.deadline, self.wait(check)).await {
            return result;
        }
        self.reset();
        Err(TransportError::Transfer)
    }

    fn reset(&self) {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if let Some(entry) = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
        {
            entry.reset(ResetStatus::Cancelled);
        }
        self.shared.changed.notify_waiters();
    }
}

impl Data for FramedData {
    fn completion(&self) -> Arc<AtomicBool> {
        self.active.clone()
    }

    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, TransportError>> {
        Box::pin(async move {
            if self.credit.is_some() {
                return Err(TransportError::Transfer);
            }
            let next = self
                .progress(
                    |entry| {
                        Ok(entry
                            .incoming
                            .pop_front()
                            .map(Some)
                            .or_else(|| entry.wire.ended().then_some(None)))
                    },
                    !self.live,
                )
                .await?;
            Ok(next.map(|(bytes, end)| {
                self.credit = Some(end);
                bytes
            }))
        })
    }

    fn consumed(&mut self) -> Result<(), TransportError> {
        let end = self.credit.take().ok_or(TransportError::Transfer)?;
        let mut state = self.shared.state.lock().expect("EIP pump state");
        let entry = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
            .ok_or(TransportError::Disconnected)?;
        if let Some(error) = &entry.failure {
            return Err(error.clone());
        }
        let frame = entry
            .wire
            .credit(end)
            .map_err(|_| TransportError::Transfer)?;
        entry.enqueue(&frame)?;
        self.shared.changed.notify_waiters();
        Ok(())
    }

    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.progress(
                |entry| match entry.wire.send_chunk(chunk.clone()) {
                    Ok(frame) => {
                        entry.enqueue(&frame)?;
                        Ok(Some(()))
                    }
                    Err(TransferError::NoCredit) => Ok(None),
                    Err(_) => Err(TransportError::Transfer),
                },
                true,
            )
            .await
        })
    }

    fn seal(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.progress(
                |entry| match entry.wire.send_end() {
                    Ok(frame) => {
                        entry.enqueue(&frame)?;
                        Ok(Some(()))
                    }
                    Err(TransferError::NoCredit) => Ok(None),
                    Err(_) => Err(TransportError::Transfer),
                },
                true,
            )
            .await?;
            self.progress(|entry| Ok(entry.wire.ended().then_some(())), true)
                .await
        })
    }

    fn abandon(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.reset();
            loop {
                let changed = self.shared.changed.notified();
                {
                    let state = self.shared.state.lock().expect("EIP pump state");
                    let entry = state
                        .transfers
                        .get(&self.selectors)
                        .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
                        .ok_or(TransportError::CleanupUnconfirmed)?;
                    if entry.reset == Cleanup::Confirmed {
                        break;
                    }
                    if entry.reset == Cleanup::Unconfirmed
                        || matches!(entry.failure, Some(TransportError::CleanupUnconfirmed))
                    {
                        return Err(TransportError::CleanupUnconfirmed);
                    }
                }
                changed.await;
            }
            self.finish();
            Ok(())
        })
    }

    fn finish(&mut self) {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if state
            .transfers
            .get(&self.selectors)
            .is_some_and(|entry| Arc::ptr_eq(&entry.active, &self.active))
        {
            state.remove(&self.selectors);
        }
        self.done = true;
        self.shared.changed.notify_waiters();
    }
}

impl Drop for FramedData {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        self.reset();
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if let Some(entry) = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
        {
            entry.dropped = true;
            if entry.reset == Cleanup::Confirmed {
                state.remove(&self.selectors);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use serde_json::{Value, json};

    use super::*;
    use crate::{
        inventory::{Direction, method},
        protocol::{ProtocolError, RequestId},
    };

    fn issue_ping(backpressure: &mut WsBackpressure, now: Instant) -> [u8; 8] {
        backpressure.batch_bytes += DATA_BATCH_BYTES;
        let nonce = backpressure.next_ping().unwrap()[..].try_into().unwrap();
        backpressure.sent_ping(nonce, now);
        backpressure.flushed_ping(nonce, now);
        nonce
    }

    #[tokio::test(start_paused = true)]
    async fn idle_ping_uses_the_same_pong_deadline_as_data_fences() {
        let mut pressure = WsBackpressure::default();
        assert!(pressure.next_ping().is_none());
        time::advance(Duration::from_secs(20)).await;
        let nonce = pressure.next_ping().unwrap()[..].try_into().unwrap();
        let sent = Instant::now();
        pressure.sent_ping(nonce, sent);
        pressure.flushed_ping(nonce, sent);
        assert_eq!(pressure.deadline(), Some(sent + Duration::from_secs(60)));
        assert!(pressure.keepalive_deadline().is_none());
        time::advance(Duration::from_secs(40)).await;
        assert!(pressure.next_ping().is_none());
        pressure.acknowledge(&nonce, Instant::now());
        assert!(pressure.deadline().is_none());
        assert!(pressure.next_ping().is_some());
    }

    #[test]
    fn pong_deadline_starts_after_flush_and_early_ack_is_retained() {
        let mut pressure = WsBackpressure::default();
        let now = Instant::now();
        let early = 1_u64.to_be_bytes();
        pressure.sent_ping(early, now);
        assert_eq!(pressure.deadline(), None);
        pressure.acknowledge(&early, now + Duration::from_millis(10));
        pressure.flushed_ping(early, now + Duration::from_millis(15));
        assert!(pressure.in_flight.is_empty());
        assert_eq!(pressure.deadline(), None);

        let next = 2_u64.to_be_bytes();
        pressure.sent_ping(next, now + Duration::from_secs(1));
        assert_eq!(pressure.deadline(), None);
        let flushed = now + Duration::from_secs(11);
        pressure.flushed_ping(next, flushed);
        assert_eq!(pressure.deadline(), Some(flushed + PONG_TIMEOUT));
    }

    #[test]
    fn pong_coalesces_in_slot_zero_before_pending_ping_and_rpc() {
        let shared = Shared::default();
        let limits = Config::default().limits;
        {
            let mut state = shared.state.lock().unwrap();
            state.backpressure = Some(WsBackpressure {
                batch_bytes: DATA_BATCH_BYTES,
                ..WsBackpressure::default()
            });
            state.control[0].push(ControlPacket {
                route: Route {
                    id: RequestId::Integer(1),
                    session: None,
                },
                body: Bytes::new(),
                dispatch: Dispatch {
                    session: None,
                    transfer: None,
                    guard: None,
                },
            });
        }
        for payload in [b"older", b"newer"] {
            shared
                .receive(Wire::Ping(Bytes::from_static(payload)), limits)
                .unwrap();
        }
        let mut state = shared.state.lock().unwrap();
        assert!(
            matches!(state.next(), Some(Outgoing::Unfenced(Wire::Pong(payload))) if payload == b"newer"[..])
        );
        assert!(
            matches!(state.next(), Some(Outgoing::Unfenced(Wire::Ping(nonce))) if nonce == 1_u64.to_be_bytes()[..])
        );
        state
            .backpressure
            .as_mut()
            .unwrap()
            .sent_ping(1_u64.to_be_bytes(), Instant::now());
        assert!(matches!(state.next(), Some(Outgoing::Control(_))));
        assert!(state.next().is_none());
    }

    #[test]
    fn cumulative_pong_moves_deadline_and_bounds_window_adjustments() {
        let mut pressure = WsBackpressure::default();
        let start = Instant::now();
        pressure.batch_bytes = DATA_BATCH_BYTES - 1;
        assert!(pressure.next_ping().is_none());
        pressure.batch_bytes = 0;
        let first = issue_ping(&mut pressure, start);
        let second_at = start + Duration::from_millis(1);
        let second = issue_ping(&mut pressure, second_at);
        assert_eq!(second, 2_u64.to_be_bytes());
        assert!(!pressure.can_send_data());
        assert_eq!(pressure.deadline(), Some(start + PONG_TIMEOUT));
        pressure.acknowledge(b"unknown!", start + Duration::from_millis(8));
        assert!(!pressure.can_send_data());
        let mut now = start + Duration::from_millis(10);
        pressure.acknowledge(&first, now);
        assert_eq!(pressure.deadline(), Some(second_at + PONG_TIMEOUT));
        assert_eq!(pressure.window_batches, INITIAL_WINDOW_BATCHES + 1);
        pressure.acknowledge(&second, now);
        assert_eq!(pressure.deadline(), None);

        for _ in 0..MAX_WINDOW_BATCHES {
            let last = (0..pressure.window_batches)
                .map(|_| issue_ping(&mut pressure, now))
                .last()
                .unwrap();
            assert!(!pressure.can_send_data());
            now += Duration::from_millis(10);
            pressure.acknowledge(&last, now);
            assert_eq!(
                pressure.deadline(),
                None,
                "latest Pong covers all older Pings"
            );
        }
        assert_eq!(pressure.window_batches, MAX_WINDOW_BATCHES);
        for expected in [8, 4, 2, 1, 1] {
            // Use a non-solo sample when possible and keep the baseline younger than 10s.
            let _ = issue_ping(&mut pressure, now);
            let last = if pressure.can_send_data() {
                issue_ping(&mut pressure, now)
            } else {
                pressure.in_flight[0].nonce
            };
            now += Duration::from_millis(46);
            pressure.acknowledge(&last, now);
            assert_eq!(pressure.window_batches, expected);
        }
    }

    #[test]
    fn coalesced_pongs_seed_and_lower_the_rtt_baseline_but_only_solo_pongs_raise_it() {
        let mut pressure = WsBackpressure::default();
        let start = Instant::now();
        let first = issue_ping(&mut pressure, start);
        let next = issue_ping(&mut pressure, start);
        let initial = Duration::from_millis(12);
        pressure.acknowledge(&next, start + initial);
        assert!(pressure.in_flight.is_empty());
        assert_eq!(pressure.inflight_data_bytes, 0);
        assert_eq!(pressure.min_rtt.as_ref().unwrap().current, initial);
        assert_eq!(pressure.window_batches, INITIAL_WINDOW_BATCHES + 1);

        let start = start + Duration::from_secs(1);
        let _ = issue_ping(&mut pressure, start);
        let next = issue_ping(&mut pressure, start);
        let fast = Duration::from_millis(10);
        pressure.acknowledge(&next, start + fast);
        pressure.acknowledge(&first, start + Duration::from_millis(1));
        assert_eq!(pressure.min_rtt.as_ref().unwrap().current, fast);

        let now = start + MIN_RTT_WINDOW + Duration::from_secs(1);
        let _ = issue_ping(&mut pressure, now);
        let next = issue_ping(&mut pressure, now);
        let slow = Duration::from_millis(50);
        pressure.acknowledge(&next, now + slow);
        assert_eq!(pressure.min_rtt.as_ref().unwrap().current, fast);
        assert_eq!(pressure.window_batches, MIN_WINDOW_BATCHES);
        let solo = issue_ping(&mut pressure, now + slow);
        pressure.acknowledge(&solo, now + slow * 2);
        assert_eq!(pressure.min_rtt.as_ref().unwrap().current, slow);
    }

    #[test]
    fn web_socket_window_accounts_for_frame_sizes_and_fences_partial_batches() {
        let mut state = State {
            backpressure: Some(WsBackpressure {
                window_batches: MAX_WINDOW_BATCHES,
                ..WsBackpressure::default()
            }),
            ..State::default()
        };
        let max = MAX_WINDOW_BATCHES * DATA_BATCH_BYTES;
        let half_batch = DATA_BATCH_BYTES / 2;
        let large = max - DATA_BATCH_BYTES;
        let selectors = Selectors::new("session", "writer").unwrap();
        state.round_robin.push_back(selectors.clone());
        state.transfers.insert(
            selectors.clone(),
            Entry {
                active: Arc::new(AtomicBool::new(true)),
                limit: max,
                wire: TransferState::new(selectors, Direction::ClientToServer),
                incoming: VecDeque::new(),
                outgoing: [large, 2 * DATA_BATCH_BYTES, half_batch, max]
                    .into_iter()
                    .map(|len| DataPacket {
                        body: Bytes::from(vec![0; len]),
                        boundary: None,
                    })
                    .collect(),
                published: 0,
                reset: Cleanup::Open,
                failure: None,
                dropped: false,
            },
        );
        let now = Instant::now();
        let data = |state: &mut State, expected: usize| {
            let Some(Outgoing::Unfenced(Wire::Binary(frame))) = state.next() else {
                panic!("expected next binary frame");
            };
            assert_eq!(frame.len(), expected);
            let pressure = state.backpressure.as_mut().unwrap();
            pressure.batch_bytes += frame.len();
            assert!(pressure.batch_bytes + pressure.inflight_data_bytes <= max);
        };
        let ping = |state: &mut State| {
            let Some(Outgoing::Unfenced(Wire::Ping(nonce))) = state.next() else {
                panic!("expected a Ping fence");
            };
            let nonce = nonce[..].try_into().unwrap();
            let pressure = state.backpressure.as_mut().unwrap();
            pressure.sent_ping(nonce, now);
            pressure.flushed_ping(nonce, now);
            nonce
        };

        data(&mut state, large);
        let first = ping(&mut state);
        assert!(
            state.next().is_none(),
            "the next large frame would exceed 1 MiB"
        );
        state
            .backpressure
            .as_mut()
            .unwrap()
            .acknowledge(&first, now + Duration::from_millis(10));
        data(&mut state, 2 * DATA_BATCH_BYTES);
        let _ = ping(&mut state);
        data(&mut state, half_batch);
        let partial = ping(&mut state);
        assert!(
            state.next().is_none(),
            "a full-size frame needs an empty byte window"
        );
        let pressure = state.backpressure.as_mut().unwrap();
        assert_eq!(
            pressure.inflight_data_bytes,
            2 * DATA_BATCH_BYTES + half_batch
        );
        pressure.acknowledge(&partial, now + Duration::from_millis(10));
        assert_eq!(pressure.inflight_data_bytes, 0);
        data(&mut state, max);
        let _ = ping(&mut state);
        assert_eq!(
            state.backpressure.as_ref().unwrap().inflight_data_bytes,
            max
        );
    }

    fn pending_keepalive(
        shared: &Shared,
        session: &SessionId,
        id: i64,
        limit: usize,
    ) -> oneshot::Receiver<Result<Response, TransportError>> {
        let (response, receiver) = oneshot::channel();
        let route = Route {
            id: RequestId::Integer(id),
            session: Some(session.clone()),
        };
        let mut state = shared.state.lock().unwrap();
        let owner = state.sessions.get(session).cloned();
        state.pending.insert(
            route,
            Pending {
                method: method("session.keepalive").unwrap(),
                limit,
                response,
                dispatched: true,
                owner,
            },
        );
        receiver
    }

    fn reply(session: &SessionId, id: i64, result: &Value) -> Bytes {
        Bytes::from(
            json!({"jsonrpc":"2.0", "id":id, "eip_session":session.as_str(), "result":result})
                .to_string(),
        )
    }

    #[tokio::test]
    async fn discard_uses_reserved_capacity_or_observes_the_already_confirmed_reset() {
        let config = Config::default();
        let framed = Framed {
            shared: Arc::new(Shared::default()),
            deadline: config.deadline,
            credential: None,
        };
        let session = SessionId::new("session").unwrap();
        let active = Arc::new(AtomicBool::new(true));
        framed.register_session(session, active.clone());
        let options = |handle: &str| TransferOptions {
            selectors: Selectors::new("session", handle).unwrap(),
            session_active: active.clone(),
            direction: Direction::ServerToClient,
            live: false,
            limit: config.limits.frame,
        };
        let next = || {
            let body = framed.shared.state.lock().unwrap().next_data().unwrap();
            Frame::decode(&body, config.limits.frame).unwrap()
        };
        let acknowledge = |frame: &Frame| {
            framed
                .shared
                .receive(
                    Wire::Binary(frame.encode(config.limits.frame).unwrap()),
                    config.limits,
                )
                .unwrap();
        };
        let attach = framed
            .claim_transfer(options("attached"), false)
            .unwrap()
            .unwrap();
        assert_eq!(next().kind, Kind::Attach);
        drop(attach);
        let reset = next();
        assert_eq!(reset.kind, Kind::Reset);
        acknowledge(&reset);
        framed.discard_unclaimed(options("attached")).await.unwrap();
        assert!(framed.shared.state.lock().unwrap().next_data().is_none());

        let busy = (0..TRANSFER_SLOTS)
            .map(|i| {
                let transfer = framed
                    .claim_transfer(options(&format!("reader-{i}")), false)
                    .unwrap()
                    .unwrap();
                assert_eq!(next().kind, Kind::Attach);
                transfer
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            framed.claim_transfer(options("unclaimed"), false),
            Err(TransportError::Busy)
        ));
        let mut discard = framed
            .claim_transfer(options("unclaimed"), true)
            .unwrap()
            .unwrap();
        let reset = next();
        assert_eq!(reset.kind, Kind::Reset);
        assert_eq!(reset.selectors.handle(), "unclaimed");
        acknowledge(&reset);
        discard.abandon().await.unwrap();
        assert!(framed.shared.state.lock().unwrap().next_data().is_none());
        assert!(busy.iter().all(Data::active));
    }

    #[test]
    fn invalid_response_retires_only_the_attachment_that_still_owns_its_request() {
        let config = Config::default();
        let limits = config.limits;
        let framed = Framed {
            shared: Arc::new(Shared::default()),
            deadline: config.deadline,
            credential: None,
        };
        let session = SessionId::new("session").unwrap();
        let previous = Arc::new(AtomicBool::new(true));
        framed.register_session(session.clone(), previous.clone());
        let old_request = pending_keepalive(&framed.shared, &session, 1, limits.response);
        let barrier = Barrier::new(2);
        let (current, current_request, transfer) = thread::scope(|scope| {
            scope.spawn(|| {
                let body = reply(&session, 1, &json!({}));
                let routed = RoutedResponse::route(&body, limits.response).unwrap();
                framed
                    .shared
                    .receive_control(routed.route.clone(), |method, limit| {
                        barrier.wait();
                        barrier.wait();
                        routed
                            .decode(method, limit)
                            .map_err(TransportError::InvalidResponse)
                    });
            });
            barrier.wait();
            // Successful session.attach settlement detaches the previous token, then registers the new one.
            framed.detach(&session);
            let current = Arc::new(AtomicBool::new(true));
            framed.register_session(session.clone(), current.clone());
            let current_request = pending_keepalive(&framed.shared, &session, 2, limits.response);
            let transfer = framed.claim_transfer(
                TransferOptions {
                    selectors: Selectors::new(session.as_str(), "current-reader").unwrap(),
                    session_active: current.clone(),
                    direction: Direction::ServerToClient,
                    live: false,
                    limit: limits.frame,
                },
                false,
            );
            barrier.wait();
            (current, current_request, transfer.unwrap().unwrap())
        });
        assert!(!previous.load(Ordering::Acquire));
        assert!(matches!(
            old_request.blocking_recv().unwrap(),
            Err(TransportError::Disconnected)
        ));
        assert!(current.load(Ordering::Acquire));
        assert!(transfer.active());
        framed
            .shared
            .receive(
                Wire::Control(reply(&session, 2, &json!({"alive":true}))),
                limits,
            )
            .unwrap();
        assert!(
            matches!(current_request.blocking_recv().unwrap(), Ok(Response::Result(value)) if value == json!({"alive":true}))
        );

        let current_bad = pending_keepalive(&framed.shared, &session, 3, limits.response);
        framed
            .shared
            .receive(Wire::Control(reply(&session, 3, &json!({}))), limits)
            .unwrap();
        assert!(matches!(
            current_bad.blocking_recv().unwrap(),
            Err(TransportError::InvalidResponse(ProtocolError::Payload))
        ));
        assert!(!current.load(Ordering::Acquire));
        assert!(!transfer.active());
    }
}
