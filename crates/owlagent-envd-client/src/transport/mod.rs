//! Fixed-attachment EIP carriers and shared transfer completion semantics.

mod framed;
pub mod http;
pub mod stdio;
pub mod ws;

use std::{
    collections::{HashMap, HashSet},
    fmt,
    num::NonZeroU64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use owlagent_core::OperationId;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::{
    eipd::Selectors,
    esf1::{self, ScreenFrame},
    inventory::{self, Admission, Capabilities, CapabilityError, Direction, Scope},
    protocol::{
        Effect, Limits, Outbound, ProtocolError, RemoteError, Request, RequestId, Response,
        Session, SessionId,
    },
};

const ORDINARY_SLOTS: usize = 32;
const CONTROL_SLOTS: usize = 8;
const TRANSFER_SLOTS: usize = 16;
const SESSION_SLOTS: usize = 64;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("request rejected locally: {0}")]
    Local(ProtocolError),
    #[error("EIP carrier capacity exhausted")]
    Busy,
    #[error("invalid EIP endpoint or credential configuration")]
    Configuration,
    #[error("invalid or conflicting EIP attachment state")]
    Attachment,
    #[error("EIP carrier failed before request admission")]
    NotAdmitted,
    #[error("EIP carrier rejected the request before dispatch")]
    Rejected,
    #[error("EIP carrier or delivery failed; effect unknown")]
    Disconnected,
    #[error("EIP carrier received an invalid correlated response: {0}")]
    InvalidResponse(ProtocolError),
    #[error("{0}")]
    Remote(Box<RemoteError>),
    #[error("EIP transfer failed")]
    Transfer,
    #[error("EIP transfer completion does not match received content")]
    Integrity,
    #[error("EIP transfer cleanup was not confirmed")]
    CleanupUnconfirmed,
}

impl Error {
    #[must_use]
    pub fn effect(&self) -> Effect {
        match self {
            Self::Remote(error) => error.effect(),
            Self::Local(_)
            | Self::Busy
            | Self::Configuration
            | Self::Attachment
            | Self::NotAdmitted
            | Self::Rejected => Effect::NotDispatched,
            _ => Effect::UnknownEffect,
        }
    }
}

impl From<ProtocolError> for Error {
    fn from(error: ProtocolError) -> Self {
        Self::Local(error)
    }
}

impl From<CapabilityError> for Error {
    fn from(error: CapabilityError) -> Self {
        match error {
            CapabilityError::Duplicate => Self::InvalidResponse(ProtocolError::Payload),
            CapabilityError::Unknown => Self::Local(ProtocolError::UnknownMethod),
            CapabilityError::Unsupported => Self::Local(ProtocolError::UnsupportedMethod),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Local ceilings intersected with any proxy and remote ceilings.
    pub limits: Limits,
    pub proxy_limits: Option<Limits>,
    /// HTTP request or framed write deadline. A control timeout does not free correlation.
    pub deadline: Duration,
}

impl Config {
    fn checked(self) -> Result<Limits, Error> {
        if self.deadline.is_zero() {
            return Err(Error::Configuration);
        }
        Ok(self
            .proxy_limits
            .map_or(self.limits, |proxy| self.limits.intersect(proxy))
            .initial()?)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            limits: Limits {
                request: 1 << 20,
                response: 1 << 20,
                frame: 1 << 17,
            },
            proxy_limits: None,
            deadline: Duration::from_secs(30),
        }
    }
}

trait Carrier: Send + Sync {
    fn control(&self, request: Outbound) -> BoxFuture<'static, Result<Response, Error>>;
    fn open(&self, options: TransferOptions) -> BoxFuture<'_, Result<Box<dyn Data>, Error>>;
    fn detach(&self, session: &SessionId);
}

trait Data: Send {
    fn active(&self) -> bool;
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, Error>>;
    fn consumed(&mut self) -> Result<(), Error>;
    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), Error>>;
    fn seal(&mut self) -> BoxFuture<'_, Result<(), Error>>;
    fn abandon(&mut self) -> BoxFuture<'_, Result<(), Error>>;
    fn finish(&mut self);
}

struct TransferOptions {
    selectors: Selectors,
    session_active: Arc<AtomicBool>,
    direction: Direction,
    live: bool,
    limit: usize,
}

struct Descriptor {
    device: String,
    generation: NonZeroU64,
    limits: Limits,
    methods: Capabilities,
}

impl Descriptor {
    fn parse(value: &Value) -> Result<Self, Error> {
        let invalid = Error::InvalidResponse(ProtocolError::Payload);
        let advertised = value["available_methods"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str);
        Ok(Self {
            device: value["device_id"]
                .as_str()
                .ok_or_else(|| invalid.clone())?
                .to_owned(),
            generation: value["generation"]
                .as_u64()
                .and_then(NonZeroU64::new)
                .ok_or(invalid)?,
            limits: Limits::descriptor(&value["limits"]).map_err(Error::InvalidResponse)?,
            methods: Capabilities::advertised(advertised)?,
        })
    }
}

struct SessionDescriptor {
    epoch: NonZeroU64,
    active: Arc<AtomicBool>,
    descriptor: Descriptor,
}

#[derive(Default)]
struct Binding {
    initializing: bool,
    device: Option<Descriptor>,
    sessions: HashMap<SessionId, SessionDescriptor>,
    opening: usize,
    switching: HashSet<SessionId>,
}

struct Lanes {
    ordinary: Arc<Semaphore>,
    control: Arc<Semaphore>,
    keepalive: Arc<Semaphore>,
    reconcile: Arc<Semaphore>,
    scopes: Arc<Mutex<Vec<ScopedLane>>>,
}

impl Lanes {
    fn new() -> Self {
        Self {
            ordinary: Arc::new(Semaphore::new(ORDINARY_SLOTS)),
            control: Arc::new(Semaphore::new(CONTROL_SLOTS)),
            keepalive: Arc::new(Semaphore::new(2)),
            reconcile: Arc::new(Semaphore::new(4)),
            scopes: Arc::default(),
        }
    }

    fn admit(&self, lane: Admission, scope: Option<SessionId>) -> Result<AdmissionPermit, Error> {
        let key = (scope, lane);
        let mut scopes = self.scopes.lock().expect("EIP scope admission");
        let ceiling = match lane {
            Admission::Ordinary => 8,
            Admission::Keepalive => 1,
            _ => 4,
        };
        if scopes.iter().filter(|active| **active == key).count() == ceiling {
            return Err(Error::Busy);
        }
        let slots = match lane {
            Admission::Ordinary => &self.ordinary,
            Admission::Control => &self.control,
            Admission::Keepalive => &self.keepalive,
            Admission::Reconcile => &self.reconcile,
        };
        let permit = slots
            .clone()
            .try_acquire_owned()
            .or_else(|err| {
                if lane == Admission::Reconcile {
                    self.ordinary.clone().try_acquire_owned()
                } else {
                    Err(err)
                }
            })
            .map_err(|_| Error::Busy)?;
        scopes.push(key.clone());
        Ok(AdmissionPermit {
            scopes: self.scopes.clone(),
            key,
            _permit: permit,
        })
    }
}

type ScopedLane = (Option<SessionId>, Admission);

struct AdmissionPermit {
    scopes: Arc<Mutex<Vec<ScopedLane>>>,
    key: ScopedLane,
    _permit: OwnedSemaphorePermit,
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        let mut scopes = self.scopes.lock().expect("EIP scope admission");
        if let Some(index) = scopes.iter().position(|key| *key == self.key) {
            scopes.swap_remove(index);
        }
    }
}

struct Inner {
    carrier: Box<dyn Carrier>,
    binding: Mutex<Binding>,
    limits: Limits,
    deadline: Duration,
    lanes: Lanes,
    next_id: AtomicI64,
}

/// One admitted carrier attachment. Clones share its request IDs and limits.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    fn new(carrier: impl Carrier + 'static, config: Config) -> Result<Self, Error> {
        Ok(Self(Arc::new(Inner {
            carrier: Box::new(carrier),
            binding: Mutex::default(),
            limits: config.checked()?,
            deadline: config.deadline,
            lanes: Lanes::new(),
            next_id: AtomicI64::new(1),
        })))
    }

    /// Call a known method with the next unique request ID on this attachment. A dropped
    /// call or deadline releases only the waiter, never the pending correlation.
    ///
    /// # Errors
    /// Reports local admission failures, transport uncertainty, or a typed remote rejection.
    pub async fn call<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
    ) -> Result<Value, Error> {
        let method = inventory::method(name).ok_or(ProtocolError::UnknownMethod)?;
        if (method.scope == Scope::Session) != session.is_some() {
            return Err(Error::Attachment);
        }
        let id = self
            .0
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::NotAdmitted)?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let permit = self
            .0
            .lanes
            .admit(method.admission, session.map(|session| session.id.clone()))?;
        let outbound = self.prepare(session, name, params, id)?;
        let method = outbound.method.name;
        let session = session.cloned();
        let (tx, rx) = oneshot::channel();
        let context = Lifecycle {
            name: method,
            session,
            expected_device: outbound.expected_device.clone(),
            required_methods: outbound.required_methods.clone(),
        };
        let inner = Arc::downgrade(&self.0);
        let call = self.0.carrier.control(outbound);
        runtime.spawn(async move {
            let result = call.await;
            let result = inner
                .upgrade()
                .ok_or(Error::Disconnected)
                .and_then(|inner| Self(inner).settle(context, result));
            drop(permit);
            let _ = tx.send(result);
        });
        tokio::time::timeout(self.0.deadline, rx)
            .await
            .map_err(|_| Error::Disconnected)?
            .map_err(|_| Error::Disconnected)?
    }

    fn control_limits(
        &self,
        binding: &Binding,
        session: Option<&Session>,
        name: &str,
    ) -> Result<Limits, Error> {
        if name == "initialize" {
            return if binding.initializing {
                Err(Error::Attachment)
            } else {
                Ok(self.0.limits)
            };
        }
        let device = binding.device.as_ref().ok_or(Error::Attachment)?;
        device.methods.require(name)?;
        let mut limits = self.0.limits.intersect(device.limits);
        if let Some(session) = session {
            if binding.switching.contains(&session.id) {
                return Err(Error::Busy);
            }
            match binding.sessions.get(&session.id) {
                Some(bound) if name == "session.attach" && session.owner_epoch > bound.epoch => {
                    limits = limits.intersect(bound.descriptor.limits);
                }
                Some(bound)
                    if name != "session.attach"
                        && session.owner_epoch == bound.epoch
                        && bound.active.load(Ordering::Acquire) =>
                {
                    bound.descriptor.methods.require(name)?;
                    limits = limits.intersect(bound.descriptor.limits);
                }
                None if name == "session.attach" => (),
                _ => return Err(Error::Attachment),
            }
        }
        if (name == "session.open"
            || name == "session.attach"
                && session.is_some_and(|s| !binding.sessions.contains_key(&s.id)))
            && binding.opening + binding.switching.len() + binding.sessions.len() >= SESSION_SLOTS
        {
            return Err(Error::Busy);
        }
        Ok(limits)
    }

    fn prepare<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
        id: i64,
    ) -> Result<Outbound, Error> {
        let limits = {
            let binding = self.0.binding.lock().expect("EIP binding lock");
            self.control_limits(&binding, session, name)?
        };
        // A user-supplied serializer must not run under the carrier binding lock.
        let outbound = Request {
            id: RequestId::Integer(id),
            method: name,
            session,
            params,
        }
        .outbound(limits)?;
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if self.control_limits(&binding, session, name)? != limits {
            return Err(Error::Attachment);
        }
        match name {
            "initialize" => binding.initializing = true,
            "session.open" => {
                let device = binding.device.as_ref().ok_or(Error::Attachment)?;
                if outbound.expected_device.as_deref() != Some(device.device.as_str())
                    || outbound.expected_generation != Some(device.generation.get())
                {
                    return Err(Error::Attachment);
                }
                for method in &outbound.required_methods {
                    device.methods.require(method)?;
                }
                binding.opening += 1;
            }
            "session.attach" => {
                let session = session.ok_or(Error::Attachment)?;
                binding.switching.insert(session.id.clone());
            }
            _ => (),
        }
        Ok(outbound)
    }

    fn settle(
        &self,
        context: Lifecycle,
        response: Result<Response, Error>,
    ) -> Result<Value, Error> {
        let Lifecycle {
            name,
            session,
            expected_device,
            required_methods,
        } = context;
        let session = session.as_ref();
        if !matches!(
            name,
            "initialize" | "session.open" | "session.attach" | "session.detach" | "session.close"
        ) {
            return result(response);
        }
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if name == "session.open" {
            binding.opening -= 1;
        }
        if name == "session.attach"
            && let Some(session) = session
        {
            binding.switching.remove(&session.id);
            if let Some(previous) = binding.sessions.get_mut(&session.id)
                && !response
                    .as_ref()
                    .is_err_and(|error| error.effect() == Effect::NotDispatched)
                && !matches!(response, Ok(Response::Error(ref error)) if error.effect() == Effect::NotDispatched)
            {
                // A possibly accepted takeover fences local I/O under the prior epoch.
                previous.active.store(false, Ordering::Release);
                previous.epoch = session.owner_epoch;
                self.0.carrier.detach(&session.id);
            }
        }
        let value = result(response)?;
        match name {
            "initialize" => {
                let descriptor = Descriptor::parse(&value["descriptor"])?;
                if expected_device
                    .as_ref()
                    .is_some_and(|expected| expected != &descriptor.device)
                {
                    return Err(Error::InvalidResponse(ProtocolError::Payload));
                }
                self.0
                    .limits
                    .intersect(descriptor.limits)
                    .initial()
                    .map_err(Error::InvalidResponse)?;
                binding.device = Some(descriptor);
            }
            "session.open" | "session.attach" => {
                let selector = value["descriptor"]["session_id"]
                    .as_str()
                    .ok_or(Error::Disconnected)?;
                let id = SessionId::new(selector).map_err(Error::InvalidResponse)?;
                let epoch = value["descriptor"]["owner_epoch"]
                    .as_u64()
                    .and_then(NonZeroU64::new)
                    .ok_or(Error::Disconnected)?;
                let descriptor = Descriptor::parse(&value["descriptor"])?;
                let device = binding.device.as_ref().ok_or(Error::Disconnected)?;
                if descriptor.device != device.device
                    || descriptor.generation != device.generation
                    || session
                        .is_some_and(|expected| expected.id != id || expected.owner_epoch != epoch)
                    || session.is_none() && binding.sessions.contains_key(&id)
                {
                    return Err(Error::Disconnected);
                }
                let effective = device.methods.intersect(&descriptor.methods);
                for method in &required_methods {
                    if effective.require(method).is_err() {
                        return Err(Error::InvalidResponse(ProtocolError::UnsupportedMethod));
                    }
                }
                binding.sessions.insert(
                    id,
                    SessionDescriptor {
                        epoch,
                        descriptor,
                        active: Arc::new(AtomicBool::new(true)),
                    },
                );
            }
            _ => {
                if let Some(session) = session
                    && binding
                        .sessions
                        .get(&session.id)
                        .is_some_and(|bound| bound.epoch == session.owner_epoch)
                {
                    if let Some(removed) = binding.sessions.remove(&session.id) {
                        removed.active.store(false, Ordering::Release);
                    }
                    self.0.carrier.detach(&session.id);
                }
            }
        }
        Ok(value)
    }

    fn transfer_options(
        &self,
        session: &Session,
        handle: &str,
        direction: Direction,
        live: bool,
    ) -> Result<TransferOptions, Error> {
        let binding = self.0.binding.lock().expect("EIP binding lock");
        let device = binding.device.as_ref().ok_or(Error::Attachment)?;
        if binding.switching.contains(&session.id) {
            return Err(Error::Busy);
        }
        let bound = binding
            .sessions
            .get(&session.id)
            .filter(|bound| {
                bound.epoch == session.owner_epoch && bound.active.load(Ordering::Acquire)
            })
            .ok_or(Error::Attachment)?;
        let limits = self
            .0
            .limits
            .intersect(device.limits)
            .intersect(bound.descriptor.limits);
        let selectors =
            Selectors::new(session.id.as_str(), handle).map_err(|_| Error::Attachment)?;
        if selectors.overhead() >= limits.frame {
            return Err(Error::Attachment);
        }
        Ok(TransferOptions {
            selectors,
            session_active: bound.active.clone(),
            direction,
            live,
            limit: limits.frame,
        })
    }

    /// # Errors
    /// Rejects an uninitialized attachment, stale Session, exhausted capacity or failed reader attachment.
    pub async fn open_reader(
        &self,
        session: &Session,
        handle: &str,
        kind: ReaderKind,
    ) -> Result<Reader, Error> {
        let parser = if let ReaderKind::Screen { max_dimension } = kind {
            Some(esf1::Parser::new(max_dimension).map_err(|_| Error::Attachment)?)
        } else {
            None
        };
        let options =
            self.transfer_options(session, handle, Direction::ServerToClient, parser.is_some())?;
        let data = tokio::time::timeout(self.0.deadline, self.0.carrier.open(options))
            .await
            .map_err(|_| Error::Disconnected)??;
        Ok(Reader {
            data,
            client: self.clone(),
            session: session.clone(),
            handle: handle.to_owned(),
            kind,
            parser,
            pending: Bytes::new(),
            hash: Sha256::new(),
            total: 0,
            ended: false,
        })
    }

    /// # Errors
    /// Rejects an uninitialized attachment, stale Session, exhausted capacity or failed writer attachment.
    pub async fn open_writer(&self, session: &Session, handle: &str) -> Result<Writer, Error> {
        let options = self.transfer_options(session, handle, Direction::ClientToServer, false)?;
        let chunk_limit = options.limit - options.selectors.overhead();
        let data = tokio::time::timeout(self.0.deadline, self.0.carrier.open(options))
            .await
            .map_err(|_| Error::Disconnected)??;
        Ok(Writer {
            data,
            client: self.clone(),
            session: session.clone(),
            handle: handle.to_owned(),
            chunk_limit,
            hash: Sha256::new(),
            total: 0,
        })
    }
}

struct Lifecycle {
    name: &'static str,
    session: Option<Session>,
    expected_device: Option<String>,
    required_methods: Vec<String>,
}

fn result(response: Result<Response, Error>) -> Result<Value, Error> {
    match response? {
        Response::Result(value) => Ok(value),
        Response::Error(error) => Err(Error::Remote(error)),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderKind {
    File,
    Observation { size_bytes: u64 },
    Screen { max_dimension: u32 },
}

pub struct Reader {
    data: Box<dyn Data>,
    client: Client,
    session: Session,
    handle: String,
    kind: ReaderKind,
    parser: Option<esf1::Parser>,
    pending: Bytes,
    hash: Sha256,
    total: u64,
    ended: bool,
}

impl Reader {
    /// # Errors
    /// Rejects live readers and invalid or failed finite deliveries.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, Error> {
        if self.parser.is_some() {
            return Err(Error::Attachment);
        }
        if self.ended {
            return Ok(None);
        }
        let Some(bytes) = self.data.next().await? else {
            self.ended = true;
            return Ok(None);
        };
        self.total = self
            .total
            .checked_add(bytes.len() as u64)
            .ok_or(Error::Integrity)?;
        self.hash.update(&bytes);
        self.data.consumed()?;
        Ok(Some(bytes))
    }

    /// # Errors
    /// Rejects malformed screen records and partial streams, or use on a finite reader.
    pub async fn next_frame(&mut self) -> Result<Option<ScreenFrame>, Error> {
        if !self.data.active() {
            self.parser = None;
            self.pending = Bytes::new();
            return Err(Error::Disconnected);
        }
        let parser = self.parser.as_mut().ok_or(Error::Attachment)?;
        if self.ended {
            return Ok(None);
        }
        loop {
            if self.pending.is_empty() {
                let Some(next) = self.data.next().await? else {
                    parser.finish().map_err(|_| Error::Transfer)?;
                    self.ended = true;
                    return Ok(None);
                };
                self.pending = next;
            }
            let mut input = self.pending.as_ref();
            let next = parser.push(&mut input);
            let consumed = self.pending.len() - input.len();
            self.pending = self.pending.slice(consumed..);
            if let Ok(next) = next {
                if self.pending.is_empty() {
                    self.data.consumed()?;
                }
                if next.is_some() {
                    return Ok(next);
                }
            } else {
                let _ = tokio::time::timeout(self.client.0.deadline, self.data.abandon()).await;
                return Err(Error::Transfer);
            }
        }
    }

    /// Accept a fully drained finite reader, or stop a live screen reader.
    ///
    /// # Errors
    /// Rejects undrained finite delivery, a failed close, or a byte-count/digest mismatch.
    pub async fn close(mut self, operation: &OperationId) -> Result<(), Error> {
        if self.parser.is_none() && !self.ended {
            return Err(Error::Transfer);
        }
        let method = match self.kind {
            ReaderKind::File => "file.close_reader",
            ReaderKind::Observation { .. } => "computer.close_observation",
            ReaderKind::Screen { .. } => "computer.close_screen_stream",
        };
        let value = self
            .client
            .call(
                Some(&self.session),
                method,
                json!({"context": {"operation_id": operation}, "reader": &self.handle}),
            )
            .await?;
        if self.parser.is_some() {
            if value["closed"] != true {
                return Err(Error::CleanupUnconfirmed);
            }
            self.data.finish();
            return Ok(());
        }
        // A typed finite close confirms the reader was released, independently of integrity.
        self.data.finish();
        let completion = &value["completion"];
        let digest = hex::encode(self.hash.finalize());
        if completion["produced_bytes"].as_u64() != Some(self.total)
            || completion["digest"]["algorithm"] != "sha256"
            || completion["digest"]["value"] != digest
            || matches!(self.kind, ReaderKind::Observation { size_bytes } if size_bytes != self.total)
        {
            return Err(Error::Integrity);
        }
        Ok(())
    }

    /// # Errors
    /// Reports a transfer whose cancellation or cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), Error> {
        tokio::time::timeout(self.client.0.deadline, self.data.abandon())
            .await
            .map_err(|_| Error::CleanupUnconfirmed)?
    }
}

pub struct Writer {
    data: Box<dyn Data>,
    client: Client,
    session: Session,
    handle: String,
    chunk_limit: usize,
    hash: Sha256,
    total: u64,
}

impl Writer {
    /// # Errors
    /// Rejects invalid chunks and failed deliveries. Drop or abandon a failed writer.
    pub async fn send(&mut self, bytes: Bytes) -> Result<(), Error> {
        if bytes.is_empty() || bytes.len() > self.chunk_limit {
            return Err(Error::Local(ProtocolError::TooLarge));
        }
        let total = self
            .total
            .checked_add(bytes.len() as u64)
            .ok_or(Error::Integrity)?;
        self.data.send(bytes.clone()).await?;
        self.hash.update(bytes);
        self.total = total;
        Ok(())
    }

    /// # Errors
    /// Reports an unconfirmed or failed seal. Successful sealing never publishes the destination.
    pub async fn seal(mut self) -> Result<SealedWriter, Error> {
        tokio::time::timeout(self.client.0.deadline, self.data.seal())
            .await
            .map_err(|_| Error::Disconnected)??;
        Ok(SealedWriter(self))
    }

    /// # Errors
    /// Reports a transfer whose cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), Error> {
        tokio::time::timeout(self.client.0.deadline, self.data.abandon())
            .await
            .map_err(|_| Error::CleanupUnconfirmed)?
    }
}

pub struct SealedWriter(Writer);

impl SealedWriter {
    /// Explicitly publish a sealed candidate. No automatic commit or replay is performed.
    ///
    /// # Errors
    /// Reports call rejection or an unknown effect; RESET cannot cancel an accepted commit.
    pub async fn commit(mut self, operation: &OperationId) -> Result<Value, Error> {
        let value = self.0.client.call(Some(&self.0.session), "file.commit_writer", json!({"context": {"operation_id": operation},
            "writer": &self.0.handle, "transferred_bytes": self.0.total,
            "transfer_digest": {"algorithm": "sha256", "value": hex::encode(self.0.hash.clone().finalize())} })).await?;
        self.0.data.finish();
        Ok(value)
    }

    /// # Errors
    /// Reports a candidate whose cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), Error> {
        tokio::time::timeout(self.0.client.0.deadline, self.0.data.abandon())
            .await
            .map_err(|_| Error::CleanupUnconfirmed)?
    }
}
