//! Shared demultiplexing and atomic writer pump for WS and trusted pipes.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::{Notify, oneshot};

use super::{
    Carrier, Config, Data, Dispatch, Error, RESOURCE_SLOTS, TRANSFER_SLOTS, TransferOptions,
    acquisition,
};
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
    dispatched: bool,
}

struct Entry {
    active: Arc<AtomicBool>,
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
        self.active.store(false, Ordering::Release);
        self.incoming.clear();
        self.outgoing.clear();
        let frame = self.wire.reset(reason);
        if self.enqueue(&frame).is_err() {
            self.failure = Some(Error::CleanupUnconfirmed);
        }
    }

    fn receive(&mut self, frame: &Frame) {
        if self.reset != Cleanup::Open {
            if frame.kind == Kind::Reset {
                self.reset = cleanup_status(frame);
                self.outgoing.clear();
                if self.reset == Cleanup::Unconfirmed {
                    self.failure = Some(Error::CleanupUnconfirmed);
                }
            }
            return;
        }
        if frame.payload.len() + frame.selectors.overhead() > self.limit
            || frame.kind == Kind::Credit && frame.offset > self.published
            || self.wire.receive(frame).is_err()
        {
            self.failure = Some(Error::Transfer);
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
                self.failure = Some(Error::Transfer);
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
    retired_transfers: VecDeque<Selectors>,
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
                0..=3 => self.next_control(class),
                4 => self.next_data().map(Wire::Binary),
                _ => std::mem::take(&mut self.pong).then_some(Wire::Ping),
            };
            if frame.is_some() {
                return frame;
            }
        }
        None
    }

    fn next_control(&mut self, class: usize) -> Option<Wire> {
        while let Some(packet) = self.control[class].pop() {
            if packet.dispatch.allowed()
                && let Some(pending) = self.pending.get_mut(&packet.route)
            {
                pending.dispatched = true;
                return Some(Wire::Control(packet.body));
            }
            self.retire_request(&packet.route, Error::NotAdmitted);
        }
        None
    }

    fn retire_request(&mut self, route: &Route, error: Error) {
        let queued = self.control.iter_mut().any(|lane| lane.remove(route));
        if let Some(entry) = self.pending.remove(route) {
            remember(&mut self.retired_requests, route.clone());
            let failure = if queued { Error::NotAdmitted } else { error };
            let _ = entry.response.send(Err(failure));
        }
    }

    fn retire_session(&mut self, session: &SessionId) {
        if let Some(active) = self.sessions.remove(session) {
            active.store(false, Ordering::Release);
        }
        let requests = self
            .pending
            .keys()
            .filter(|route| route.session.as_ref() == Some(session))
            .cloned()
            .collect::<Vec<_>>();
        for route in requests {
            self.retire_request(&route, Error::Disconnected);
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
        if let Some(entry) = self.transfers.remove(selectors) {
            entry.active.store(false, Ordering::Release);
            remember(&mut self.retired_transfers, selectors.clone());
        }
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
        self.changed.notify_waiters();
    }

    fn receive(&self, packet: Wire, limits: Limits) -> Result<(), Error> {
        match packet {
            Wire::Control(body) => {
                let routed = RoutedResponse::route(&body, limits.response)
                    .map_err(Error::InvalidResponse)?;
                self.receive_control(routed.route.clone(), |method, limit| {
                    routed.decode(method, limit).map_err(Error::InvalidResponse)
                });
            }
            Wire::Binary(body) => {
                let decoded = Frame::decode(&body, limits.frame);
                let mut state = self.state.lock().expect("EIP pump state");
                let selectors = match &decoded {
                    Ok(frame) => &frame.selectors,
                    Err(FrameError::Malformed(selectors)) => selectors,
                    Err(FrameError::Unrouteable) => return Err(Error::Disconnected),
                };
                if let Some(entry) = state.transfers.get_mut(selectors) {
                    if let Ok(frame) = &decoded {
                        entry.receive(frame);
                    } else {
                        entry.failure = Some(Error::Transfer);
                        entry.reset(ResetStatus::Protocol);
                    }
                    if entry.dropped && entry.reset == Cleanup::Confirmed {
                        state.remove(selectors);
                    }
                } else if !state.retired_transfers.contains(selectors) {
                    let session =
                        SessionId::new(selectors.session()).map_err(|_| Error::Disconnected)?;
                    if state.sessions.contains_key(&session) {
                        state.retire_session(&session);
                    }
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

    fn receive_control(
        &self,
        route: Route,
        decode: impl FnOnce(&'static MethodSpec, usize) -> Result<Response, Error>,
    ) {
        let (method, limit) = {
            let mut state = self.state.lock().expect("EIP pump state");
            match state.pending.get(&route) {
                Some(pending) if pending.dispatched => (pending.method, pending.limit),
                Some(_) => {
                    state.retire_request(&route, Error::NotAdmitted);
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
        let failed_session = route
            .session
            .as_ref()
            .filter(|_| response.is_err())
            .cloned();
        if route.session.is_some() {
            remember(&mut state.completed_requests, route);
        }
        if let Some(session) = failed_session {
            state.retire_session(&session);
        }
        let _ = pending.response.send(response);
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
    deadline: Duration,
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
        Ok(Self {
            shared,
            deadline: config.deadline,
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
    ) -> BoxFuture<'static, Result<Response, Error>> {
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
                    return Err(Error::NotAdmitted);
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
                return response.map_err(|_| Error::Disconnected)?;
            }
            shared
                .state
                .lock()
                .expect("EIP pump state")
                .retire_request(&route, Error::Disconnected);
            rx.await.map_err(|_| Error::Disconnected)?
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

    fn open(&self, options: TransferOptions) -> BoxFuture<'_, Result<Box<dyn Data>, Error>> {
        Box::pin(async move {
            let live = options.live;
            let mut data = self.install(options, false)?;
            data.progress(|entry| Ok(entry.wire.attached().then_some(())), true)
                .await?;
            data.live = live;
            Ok(Box::new(data) as Box<dyn Data>)
        })
    }

    fn discard_unclaimed(&self, options: TransferOptions) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let mut data = self.install(options, true)?;
            data.abandon().await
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
}

impl Framed {
    fn install(&self, options: TransferOptions, discard: bool) -> Result<FramedData, Error> {
        let mut state = self.shared.state.lock().expect("EIP pump state");
        if state.failed || !options.session_active.load(Ordering::Acquire) {
            return Err(Error::Attachment);
        }
        let limit = TRANSFER_SLOTS + if discard { RESOURCE_SLOTS } else { 0 };
        if state.transfers.len() >= limit
            || state.transfers.contains_key(&options.selectors)
            || state.retired_transfers.contains(&options.selectors)
        {
            return Err(Error::Busy);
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
            let attach = entry.wire.attach().map_err(|_| Error::Transfer)?;
            entry.enqueue(&attach)?;
        }
        state.round_robin.push_back(options.selectors.clone());
        state.transfers.insert(options.selectors.clone(), entry);
        self.shared.changed.notify_waiters();
        Ok(FramedData {
            shared: self.shared.clone(),
            selectors: options.selectors,
            active,
            deadline: self.deadline,
            live: false,
            credit: None,
            done: false,
        })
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
        mut check: impl FnMut(&mut Entry) -> Result<Option<T>, Error>,
    ) -> Result<T, Error> {
        loop {
            let changed = self.shared.changed.notified();
            let answer = {
                let mut state = self.shared.state.lock().expect("EIP pump state");
                let entry = state
                    .transfers
                    .get_mut(&self.selectors)
                    .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
                    .ok_or(Error::Disconnected)?;
                if let Some(error) = &entry.failure {
                    return Err(error.clone());
                }
                if entry.reset != Cleanup::Open {
                    return Err(Error::Transfer);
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
        check: impl FnMut(&mut Entry) -> Result<Option<T>, Error>,
        bounded: bool,
    ) -> Result<T, Error> {
        if !bounded {
            return self.wait(check).await;
        }
        if let Ok(result) = tokio::time::timeout(self.deadline, self.wait(check)).await {
            return result;
        }
        self.reset();
        Err(Error::Transfer)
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

    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, Error>> {
        Box::pin(async move {
            if self.credit.is_some() {
                return Err(Error::Transfer);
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

    fn consumed(&mut self) -> Result<(), Error> {
        let end = self.credit.take().ok_or(Error::Transfer)?;
        let mut state = self.shared.state.lock().expect("EIP pump state");
        let entry = state
            .transfers
            .get_mut(&self.selectors)
            .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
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
            self.progress(
                |entry| match entry.wire.send_chunk(chunk.clone()) {
                    Ok(frame) => {
                        entry.enqueue(&frame)?;
                        Ok(Some(()))
                    }
                    Err(TransferError::NoCredit) => Ok(None),
                    Err(_) => Err(Error::Transfer),
                },
                true,
            )
            .await
        })
    }

    fn seal(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.progress(
                |entry| match entry.wire.send_end() {
                    Ok(frame) => {
                        entry.enqueue(&frame)?;
                        Ok(Some(()))
                    }
                    Err(TransferError::NoCredit) => Ok(None),
                    Err(_) => Err(Error::Transfer),
                },
                true,
            )
            .await?;
            self.progress(|entry| Ok(entry.wire.ended().then_some(())), true)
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
                        .filter(|entry| Arc::ptr_eq(&entry.active, &self.active))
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

    fn pending_keepalive(
        shared: &Shared,
        session: &SessionId,
        id: i64,
        limit: usize,
    ) -> oneshot::Receiver<Result<Response, Error>> {
        let (response, receiver) = oneshot::channel();
        let route = Route {
            id: RequestId::Integer(id),
            session: Some(session.clone()),
        };
        shared.state.lock().unwrap().pending.insert(
            route,
            Pending {
                method: method("session.keepalive").unwrap(),
                limit,
                response,
                dispatched: true,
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

    #[test]
    fn invalid_response_retires_only_the_attachment_that_still_owns_its_request() {
        let config = Config::default();
        let limits = config.limits;
        let framed = Framed {
            shared: Arc::new(Shared::default()),
            deadline: config.deadline,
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
                        routed.decode(method, limit).map_err(Error::InvalidResponse)
                    });
            });
            barrier.wait();
            // Successful session.attach settlement detaches the previous token, then registers the new one.
            framed.detach(&session);
            let current = Arc::new(AtomicBool::new(true));
            framed.register_session(session.clone(), current.clone());
            let current_request = pending_keepalive(&framed.shared, &session, 2, limits.response);
            let transfer = framed.install(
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
            (current, current_request, transfer.unwrap())
        });
        assert!(!previous.load(Ordering::Acquire));
        assert!(matches!(
            old_request.blocking_recv().unwrap(),
            Err(Error::Disconnected)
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
            Err(Error::InvalidResponse(ProtocolError::Payload))
        ));
        assert!(!current.load(Ordering::Acquire));
        assert!(!transfer.active());
    }
}
