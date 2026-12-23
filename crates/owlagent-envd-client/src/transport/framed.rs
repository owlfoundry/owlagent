//! Shared demultiplexing and atomic writer pump for WS and trusted pipes.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::{Notify, oneshot};

use super::{Carrier, Config, Data, Error, TRANSFER_SLOTS, TransferOptions};
use crate::{
    eipd::{Frame, FrameError, Kind, ResetStatus, Selectors, TransferError, TransferState, WINDOW},
    inventory::{Admission, MethodSpec},
    protocol::{Limits, Outbound, Response, Route, RoutedResponse, SessionId},
};

pub(super) enum Wire {
    Control(Bytes),
    Binary(Bytes),
    Ping,
    Pong,
}

struct Pending {
    method: &'static MethodSpec,
    limit: usize,
    response: oneshot::Sender<Result<Response, Error>>,
    detached: bool,
}

struct Entry {
    token: u64,
    limit: usize,
    wire: TransferState,
    incoming: VecDeque<(Bytes, u64)>,
    outgoing: VecDeque<DataPacket>,
    published: u64,
    reset: Cleanup,
    failure: Option<Error>,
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
    fn enqueue(&mut self, frame: &Frame) -> Result<(), Error> {
        if self.outgoing.len() >= WINDOW + 2 {
            return Err(Error::Transfer);
        }
        let body = frame.encode(self.limit).map_err(|_| Error::Transfer)?;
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
        self.incoming.clear();
        self.outgoing.clear();
        let frame = self.wire.reset(reason);
        if self.enqueue(&frame).is_err() {
            self.failure = Some(Error::CleanupUnconfirmed);
        }
    }

    fn receive(&mut self, frame: Frame) {
        if self.reset != Cleanup::Open {
            if frame.kind == Kind::Reset {
                self.reset = cleanup_status(&frame);
                if self.reset == Cleanup::Unconfirmed {
                    self.failure = Some(Error::CleanupUnconfirmed);
                }
            }
            return;
        }
        if frame.payload.len() + frame.selectors.overhead() > self.limit
            || frame.kind == Kind::Credit && frame.offset > self.published
            || self.wire.receive(&frame).is_err()
        {
            self.failure = Some(Error::Transfer);
            self.reset(ResetStatus::Protocol);
            return;
        }
        match frame.kind {
            Kind::Chunk => self.incoming.push_back((frame.payload, self.wire.total())),
            Kind::Reset => {
                self.incoming.clear();
                self.outgoing.clear();
                self.failure = Some(Error::Transfer);
                self.reset = cleanup_status(&frame);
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

type ScopeQueue = (Option<SessionId>, VecDeque<(Route, Bytes)>);

#[derive(Default)]
struct FairControl(VecDeque<ScopeQueue>);

impl FairControl {
    fn push(&mut self, route: Route, body: Bytes) {
        if let Some((_, queue)) = self.0.iter_mut().find(|(id, _)| *id == route.session) {
            queue.push_back((route, body));
        } else {
            self.0
                .push_back((route.session.clone(), VecDeque::from([(route, body)])));
        }
    }

    fn pop(&mut self) -> Option<Bytes> {
        let (scope, mut queue) = self.0.pop_front()?;
        let body = queue.pop_front();
        if !queue.is_empty() {
            self.0.push_back((scope, queue));
        }
        body.map(|(_, bytes)| bytes)
    }

    fn discard(&mut self, session: &SessionId) -> impl Iterator<Item = Route> {
        let purged = self
            .0
            .iter()
            .position(|(key, _)| key.as_ref() == Some(session))
            .and_then(|index| self.0.remove(index));
        purged
            .into_iter()
            .flat_map(|(_, queue)| queue.into_iter().map(|(route, _)| route))
    }
}

#[derive(Default)]
struct State {
    failed: bool,
    pending: HashMap<Route, Pending>,
    control: [FairControl; 4],
    transfers: HashMap<Selectors, Entry>,
    round_robin: VecDeque<Selectors>,
    next_token: u64,
    cursor: usize,
    pong: bool,
}

impl State {
    fn next(&mut self) -> Option<Wire> {
        // Give every class bounded progress. A credit-starved transfer never enters this pump.
        const ORDER: [usize; 9] = [0, 1, 4, 2, 1, 3, 4, 3, 5];
        for _ in ORDER {
            let class = ORDER[self.cursor];
            self.cursor = (self.cursor + 1) % ORDER.len();
            let frame = match class {
                0..=3 => self.control[class].pop().map(Wire::Control),
                4 => self.next_data().map(Wire::Binary),
                _ => std::mem::take(&mut self.pong).then_some(Wire::Ping),
            };
            if frame.is_some() {
                return frame;
            }
        }
        None
    }

    fn next_data(&mut self) -> Option<Bytes> {
        for _ in 0..self.round_robin.len() {
            let selectors = self.round_robin.pop_front()?;
            let Some(entry) = self.transfers.get_mut(&selectors) else {
                continue;
            };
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

    fn remove(&mut self, selectors: &Selectors) {
        self.transfers.remove(selectors);
        self.round_robin.retain(|key| key != selectors);
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Notify,
}

impl Shared {
    fn stop(&self) {
        let mut state = self.state.lock().expect("EIP pump state");
        *state = State {
            failed: true,
            ..State::default()
        };
        self.changed.notify_waiters();
    }

    fn receive(&self, packet: Wire, limits: Limits) -> Result<(), Error> {
        match packet {
            Wire::Control(body) => {
                let routed = RoutedResponse::route(&body, limits.response)
                    .map_err(Error::InvalidResponse)?;
                let pending = self
                    .state
                    .lock()
                    .expect("EIP pump state")
                    .pending
                    .remove(&routed.route)
                    .ok_or(Error::Disconnected)?;
                let response = if pending.detached {
                    Err(Error::Disconnected)
                } else {
                    routed
                        .decode(pending.method, pending.limit)
                        .map_err(Error::InvalidResponse)
                };
                let _ = pending.response.send(response);
            }
            Wire::Binary(body) => {
                let decoded = Frame::decode(&body, limits.frame);
                let mut state = self.state.lock().expect("EIP pump state");
                match decoded {
                    Ok(frame) => {
                        let selectors = frame.selectors.clone();
                        let entry = state
                            .transfers
                            .get_mut(&selectors)
                            .ok_or(Error::Disconnected)?;
                        entry.receive(frame);
                        if entry.dropped && entry.reset == Cleanup::Confirmed {
                            state.remove(&selectors);
                        }
                    }
                    Err(FrameError::Malformed(selectors)) => {
                        let entry = state
                            .transfers
                            .get_mut(&selectors)
                            .ok_or(Error::Disconnected)?;
                        entry.failure = Some(Error::Transfer);
                        entry.reset(ResetStatus::Protocol);
                    }
                    Err(FrameError::Unrouteable) => return Err(Error::Disconnected),
                }
            }
            Wire::Ping => {
                self.state.lock().expect("EIP pump state").pong = true;
            }
            Wire::Pong => (),
        }
        self.changed.notify_waiters();
        Ok(())
    }
}

pub(super) trait ReadWire: Send + 'static {
    fn read(&mut self) -> impl Future<Output = Result<Wire, Error>> + Send;
}

pub(super) trait WriteWire: Send + 'static {
    fn write(&mut self, packet: Wire) -> impl Future<Output = Result<(), Error>> + Send;
}

pub(super) struct Framed {
    shared: Arc<Shared>,
}

impl Framed {
    pub(super) fn start(
        mut reader: impl ReadWire,
        mut writer: impl WriteWire,
        config: Config,
    ) -> Result<Self, Error> {
        let limits = config.checked()?;
        let shared = Arc::new(Shared::default());
        let read_state = shared.clone();
        let write_state = shared.clone();
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        runtime.spawn(async move {
            let read = async {
                loop {
                    read_state.receive(reader.read().await?, limits)?;
                }
                #[allow(unreachable_code)]
                Ok::<(), Error>(())
            };
            let write = async {
                loop {
                    let changed = write_state.changed.notified();
                    let packet = {
                        let mut state = write_state.state.lock().expect("EIP pump state");
                        if state.failed {
                            return Err::<(), _>(Error::Disconnected);
                        }
                        state.next()
                    };
                    if let Some(packet) = packet {
                        tokio::time::timeout(config.deadline, writer.write(packet))
                            .await
                            .map_err(|_| Error::Disconnected)??;
                    } else {
                        changed.await;
                    }
                }
            };
            tokio::select! { _ = read => (), _ = write => () }
            read_state.stop();
        });
        Ok(Self { shared })
    }
}

impl Drop for Framed {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

impl Carrier for Framed {
    fn control(&self, request: Outbound) -> BoxFuture<'static, Result<Response, Error>> {
        let shared = self.shared.clone();
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            {
                let mut state = shared.state.lock().expect("EIP pump state");
                if state.failed {
                    return Err(Error::NotAdmitted);
                }
                let class = match request.method.admission {
                    Admission::Keepalive => 0,
                    Admission::Control => 1,
                    Admission::Reconcile => 2,
                    Admission::Ordinary => 3,
                };
                state.pending.insert(
                    request.route.clone(),
                    Pending {
                        method: request.method,
                        limit: request.response_limit,
                        response: tx,
                        detached: false,
                    },
                );
                state.control[class].push(request.route, request.body);
            }
            shared.changed.notify_waiters();
            rx.await.map_err(|_| Error::Disconnected)?
        })
    }

    fn open(&self, options: TransferOptions) -> BoxFuture<'_, Result<Box<dyn Data>, Error>> {
        Box::pin(async move {
            let token = {
                let mut state = self.shared.state.lock().expect("EIP pump state");
                if state.failed {
                    return Err(Error::NotAdmitted);
                }
                if !options
                    .session_active
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(Error::Attachment);
                }
                if state.transfers.len() >= TRANSFER_SLOTS
                    || state.transfers.contains_key(&options.selectors)
                {
                    return Err(Error::Busy);
                }
                let token = state.next_token;
                state.next_token = token.checked_add(1).ok_or(Error::Busy)?;
                let mut wire = TransferState::new(options.selectors.clone(), options.direction);
                let attach = wire
                    .attach()
                    .map_err(|_| Error::Transfer)?
                    .encode(options.limit)
                    .map_err(|_| Error::Transfer)?;
                state.round_robin.push_back(options.selectors.clone());
                state.transfers.insert(
                    options.selectors.clone(),
                    Entry {
                        token,
                        limit: options.limit,
                        wire,
                        incoming: VecDeque::new(),
                        outgoing: VecDeque::from([DataPacket {
                            body: attach,
                            boundary: None,
                        }]),
                        published: 0,
                        reset: Cleanup::Open,
                        failure: None,
                        dropped: false,
                    },
                );
                token
            };
            let mut data = FramedData {
                shared: self.shared.clone(),
                selectors: options.selectors,
                token,
                credit: None,
                done: false,
            };
            self.shared.changed.notify_waiters();
            data.wait(|entry| Ok(entry.wire.attached().then_some(())))
                .await?;
            Ok(Box::new(data) as Box<dyn Data>)
        })
    }

    fn detach(&self, session: &SessionId) {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        state
            .transfers
            .retain(|key, _| key.session() != session.as_str());
        state
            .round_robin
            .retain(|key| key.session() != session.as_str());
        let State {
            control, pending, ..
        } = &mut *state;
        for route in control.iter_mut().flat_map(|queue| queue.discard(session)) {
            if let Some(entry) = pending.remove(&route) {
                let _ = entry.response.send(Err(Error::NotAdmitted));
            }
        }
        for (route, entry) in pending.iter_mut() {
            if route.session.as_ref() == Some(session) {
                entry.detached = true;
            }
        }
        self.shared.changed.notify_waiters();
    }
}

struct FramedData {
    shared: Arc<Shared>,
    selectors: Selectors,
    token: u64,
    credit: Option<u64>,
    done: bool,
}

impl FramedData {
    async fn wait<T>(
        &mut self,
        mut check: impl FnMut(&mut Entry) -> Result<Option<T>, Error>,
    ) -> Result<T, Error> {
        loop {
            let changed = self.shared.changed.notified();
            let answer = {
                let mut state = self.shared.state.lock().expect("EIP pump state");
                let entry = state
                    .transfers
                    .get_mut(&self.selectors)
                    .filter(|entry| entry.token == self.token)
                    .ok_or(Error::Disconnected)?;
                if let Some(error) = &entry.failure {
                    return Err(error.clone());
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

    fn reset(&self) {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if let Some(entry) = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| entry.token == self.token)
        {
            entry.reset(ResetStatus::Cancelled);
        }
        self.shared.changed.notify_waiters();
    }
}

impl Data for FramedData {
    fn active(&self) -> bool {
        self.shared
            .state
            .lock()
            .expect("EIP pump state")
            .transfers
            .get(&self.selectors)
            .is_some_and(|entry| entry.token == self.token && entry.failure.is_none())
    }

    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, Error>> {
        Box::pin(async move {
            if self.credit.is_some() {
                return Err(Error::Transfer);
            }
            let next = self
                .wait(|entry| {
                    Ok(entry
                        .incoming
                        .pop_front()
                        .map(Some)
                        .or_else(|| entry.wire.ended().then_some(None)))
                })
                .await?;
            Ok(next.map(|(bytes, end)| {
                self.credit = Some(end);
                bytes
            }))
        })
    }

    fn consumed(&mut self) -> Result<(), Error> {
        let end = self.credit.take().ok_or(Error::Transfer)?;
        let mut state = self.shared.state.lock().expect("EIP pump state");
        let entry = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| entry.token == self.token)
            .ok_or(Error::Disconnected)?;
        if let Some(error) = &entry.failure {
            return Err(error.clone());
        }
        let frame = entry.wire.credit(end).map_err(|_| Error::Transfer)?;
        entry.enqueue(&frame)?;
        self.shared.changed.notify_waiters();
        Ok(())
    }

    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.wait(|entry| match entry.wire.send_chunk(chunk.clone()) {
                Ok(frame) => {
                    entry.enqueue(&frame)?;
                    Ok(Some(()))
                }
                Err(TransferError::NoCredit) => Ok(None),
                Err(_) => Err(Error::Transfer),
            })
            .await
        })
    }

    fn seal(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.wait(|entry| match entry.wire.send_end() {
                Ok(frame) => {
                    entry.enqueue(&frame)?;
                    Ok(Some(()))
                }
                Err(TransferError::NoCredit) => Ok(None),
                Err(_) => Err(Error::Transfer),
            })
            .await?;
            self.wait(|entry| Ok(entry.wire.ended().then_some(())))
                .await
        })
    }

    fn abandon(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.reset();
            loop {
                let changed = self.shared.changed.notified();
                {
                    let state = self.shared.state.lock().expect("EIP pump state");
                    let entry = state
                        .transfers
                        .get(&self.selectors)
                        .filter(|entry| entry.token == self.token)
                        .ok_or(Error::CleanupUnconfirmed)?;
                    if entry.reset == Cleanup::Confirmed {
                        break;
                    }
                    if entry.reset == Cleanup::Unconfirmed
                        || matches!(entry.failure, Some(Error::CleanupUnconfirmed))
                    {
                        return Err(Error::CleanupUnconfirmed);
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
            .is_some_and(|entry| entry.token == self.token)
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
            .filter(|entry| entry.token == self.token)
        {
            entry.dropped = true;
            if entry.reset == Cleanup::Confirmed {
                state.remove(&self.selectors);
            }
        }
    }
}
