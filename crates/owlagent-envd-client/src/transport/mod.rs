//! Fixed-attachment EIP carriers and shared transfer completion semantics.

mod framed;
pub mod http;
pub mod stdio;
pub mod ws;

use std::{
    collections::{HashMap, HashSet, VecDeque},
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
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio_tungstenite::tungstenite::http::HeaderValue;

use crate::{
    eipd::Selectors,
    esf1::{self, ScreenFrame},
    inventory::{
        self, Admission, Capabilities, CapabilityError, Direction, MethodSpec, Scope,
        TransferAction,
    },
    protocol::{
        Effect, Limits, Outbound, ProtocolError, Receipt, RemoteError, Request, RequestId,
        Response, Session, SessionId,
    },
};

const ORDINARY_SLOTS: usize = 32;
const CONTROL_SLOTS: usize = 8;
const TRANSFER_SLOTS: usize = 16;
const SESSION_SLOTS: usize = 64;
const RESOURCE_SLOTS: usize = 16;
const RESOURCE_HISTORY: usize = 256;

#[derive(Clone, Debug, thiserror::Error)]
pub enum TransportError {
    #[error("request rejected locally: {0}")]
    Local(ProtocolError),
    #[error("EIP carrier capacity exhausted")]
    Busy,
    #[error("invalid EIP endpoint or credential configuration")]
    Configuration,
    #[error("direct connection address denied")]
    AddressDenied,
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
    #[error(
        "EIP commit completion does not match the sealed candidate; publication may have occurred"
    )]
    CommitIntegrity(Box<Receipt>),
    #[error("EIP transfer cleanup was not confirmed")]
    CleanupUnconfirmed,
}

impl TransportError {
    #[must_use]
    pub fn effect(&self) -> Effect {
        match self {
            Self::Remote(error) => error.effect(),
            Self::Local(_)
            | Self::Busy
            | Self::Configuration
            | Self::AddressDenied
            | Self::Attachment
            | Self::NotAdmitted
            | Self::Rejected => Effect::NotDispatched,
            _ => Effect::UnknownEffect,
        }
    }
}

impl From<ProtocolError> for TransportError {
    fn from(error: ProtocolError) -> Self {
        Self::Local(error)
    }
}

impl From<CapabilityError> for TransportError {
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
    /// Request and finite transfer progress deadline. Resource acquisitions retain a bounded
    /// late-reply window for cleanup after the caller's deadline.
    pub deadline: Duration,
}

impl Config {
    fn checked(self) -> Result<Limits, TransportError> {
        if self.deadline.is_zero() {
            return Err(TransportError::Configuration);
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
    fn control(
        &self,
        request: Outbound,
        dispatch: Dispatch,
    ) -> BoxFuture<'static, Result<Response, TransportError>>;
    fn register_session(&self, _session: SessionId, _active: Arc<AtomicBool>) {}
    fn open(
        &self,
        options: TransferOptions,
        claimed: bool,
    ) -> BoxFuture<'_, Result<Box<dyn Data>, TransportError>>;
    fn discard_unclaimed(
        &self,
        options: TransferOptions,
    ) -> BoxFuture<'_, Result<(), TransportError>>;
    fn detach(&self, session: &SessionId);
    fn fence(&self, session: &SessionId) {
        self.detach(session);
    }
    fn reverse_attachment(&self) -> Option<ReverseAttachment> {
        None
    }
    fn fixed_identity(&self) -> bool {
        false
    }
}

pub(crate) struct ReverseAttachment {
    pub credential: HeaderValue,
    pub stopped: watch::Receiver<bool>,
}

trait Data: Send {
    fn completion(&self) -> Arc<AtomicBool>;
    fn active(&self) -> bool {
        self.completion().load(Ordering::Acquire)
    }
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, TransportError>>;
    fn consumed(&mut self) -> Result<(), TransportError>;
    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), TransportError>>;
    fn seal(&mut self) -> BoxFuture<'_, Result<(), TransportError>>;
    fn abandon(&mut self) -> BoxFuture<'_, Result<(), TransportError>>;
    fn finish(&mut self);
}

/// Synchronous admission at the carrier's send boundary. Under the current Host fence,
/// call `send` once, or leave it uncalled to refuse admission. A `false` return from
/// `send` means the carrier is backpressured and the next attempt will recheck authority.
/// The guard itself must not wait, perform I/O, or reenter the carrier.
pub type DispatchGuard = Box<dyn FnMut(&mut dyn FnMut() -> bool) + Send>;

#[derive(Default)]
struct Dispatch {
    session: Option<Arc<AtomicBool>>,
    transfer: Option<Arc<AtomicBool>>,
    guard: Option<DispatchGuard>,
}

impl Dispatch {
    fn allowed(&self) -> bool {
        [&self.session, &self.transfer]
            .into_iter()
            .flatten()
            .all(|active| active.load(Ordering::Acquire))
    }

    fn commit(&mut self, send: &mut dyn FnMut() -> bool) -> Result<bool, TransportError> {
        if !self.allowed() {
            return Err(TransportError::NotAdmitted);
        }
        let Some(guard) = self.guard.as_mut() else {
            return Ok(send());
        };
        let mut attempt = None;
        guard(&mut || {
            if attempt.is_some() {
                return false;
            }
            let wrote = send();
            attempt = Some(wrote);
            wrote
        });
        if attempt != Some(false) {
            self.guard = None;
        }
        attempt.ok_or(TransportError::NotAdmitted)
    }
}

fn acquisition(method: &MethodSpec) -> bool {
    matches!(method.name, "session.open" | "session.attach")
        || method
            .transfer
            .is_some_and(|(action, _)| action == TransferAction::Open)
}

struct TransferContext {
    active: Arc<AtomicBool>,
    frame_limit: usize,
}

impl TransferContext {
    fn options(
        self,
        session: &SessionId,
        handle: &str,
        direction: Direction,
        live: bool,
    ) -> Result<TransferOptions, ProtocolError> {
        let selectors =
            Selectors::new(session.as_str(), handle).map_err(|_| ProtocolError::Payload)?;
        Ok(TransferOptions {
            selectors,
            session_active: self.active,
            direction,
            live,
            limit: self.frame_limit,
        })
    }
}

struct TransferOptions {
    selectors: Selectors,
    session_active: Arc<AtomicBool>,
    direction: Direction,
    live: bool,
    limit: usize,
}

impl TransferOptions {
    fn fits_data(&self) -> bool {
        self.selectors.overhead() < self.limit
    }
}

struct Descriptor {
    device: String,
    generation: NonZeroU64,
    limits: Limits,
    methods: Capabilities,
}

impl Descriptor {
    fn parse(value: &Value, cleanup_only_on_duplicate: bool) -> Result<Self, TransportError> {
        let invalid = TransportError::InvalidResponse(ProtocolError::Payload);
        let advertised = value["available_methods"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str);
        let methods = match Capabilities::advertised(advertised.clone()) {
            Ok(methods) => methods,
            Err(error) if !cleanup_only_on_duplicate => return Err(error.into()),
            // Never admit business work on an invalid descriptor, but retain a route for the
            // cleanup methods the peer explicitly advertised for this verified lease.
            Err(_) => Capabilities::advertised(
                ["session.close", "session.detach"]
                    .into_iter()
                    .filter(|name| advertised.clone().any(|advertised| advertised == *name)),
            )?,
        };
        Ok(Self {
            device: value["device_id"]
                .as_str()
                .ok_or_else(|| invalid.clone())?
                .to_owned(),
            generation: value["generation"]
                .as_u64()
                .and_then(NonZeroU64::new)
                .ok_or(invalid)?,
            limits: Limits::descriptor(&value["limits"])
                .map_err(TransportError::InvalidResponse)?,
            methods,
        })
    }
}

struct SessionDescriptor {
    epoch: NonZeroU64,
    active: Arc<AtomicBool>,
    descriptor: Descriptor,
    ready: bool,
}

struct FencedSession {
    id: SessionId,
    epoch: NonZeroU64,
    limits: Option<Limits>,
}

struct IssuedTransfer {
    selectors: Selectors,
    epoch: NonZeroU64,
    source: &'static str,
}

#[derive(Default)]
struct Binding {
    initializing: bool,
    managed: Option<Capabilities>,
    device: Option<Descriptor>,
    sessions: HashMap<SessionId, SessionDescriptor>,
    opening: usize,
    switching: HashSet<SessionId>,
    issued_handles: VecDeque<IssuedTransfer>,
    issued_sessions: VecDeque<Session>,
    fenced_sessions: VecDeque<FencedSession>,
}

impl Binding {
    fn prune_fenced(&mut self) {
        self.sessions.retain(|id, bound| {
            if bound.active.load(Ordering::Acquire) {
                return true;
            }
            Self::remember_fence(
                &mut self.fenced_sessions,
                id,
                bound.epoch,
                Some(bound.descriptor.limits),
            );
            false
        });
    }

    fn remember_fence(
        history: &mut VecDeque<FencedSession>,
        id: &SessionId,
        epoch: NonZeroU64,
        limits: Option<Limits>,
    ) {
        let previous = history
            .iter()
            .position(|fenced| fenced.id == *id)
            .and_then(|index| history.remove(index));
        if history.len() == RESOURCE_HISTORY {
            history.pop_front();
        }
        history.push_back(FencedSession {
            id: id.clone(),
            epoch,
            limits: limits.or_else(|| previous.and_then(|fenced| fenced.limits)),
        });
    }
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

    fn admit(
        &self,
        lane: Admission,
        scope: Option<SessionId>,
    ) -> Result<AdmissionPermit, TransportError> {
        let key = (scope, lane);
        let mut scopes = self.scopes.lock().expect("EIP scope admission");
        let ceiling = match lane {
            Admission::Ordinary => 8,
            Admission::Keepalive => 1,
            _ => 4,
        };
        if scopes.iter().filter(|active| **active == key).count() == ceiling {
            return Err(TransportError::Busy);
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
            .map_err(|_| TransportError::Busy)?;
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
    resources: Arc<Semaphore>,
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
    fn new(carrier: impl Carrier + 'static, config: Config) -> Result<Self, TransportError> {
        Ok(Self(Arc::new(Inner {
            carrier: Box::new(carrier),
            binding: Mutex::default(),
            limits: config.checked()?,
            deadline: config.deadline,
            lanes: Lanes::new(),
            resources: Arc::new(Semaphore::new(RESOURCE_SLOTS)),
            next_id: AtomicI64::new(1),
        })))
    }

    /// Call a known method with the next unique request ID on this attachment.
    /// Finite reader acceptance and writer publication require the corresponding transfer handle.
    /// Cancellation releases the waiter, never reassigns the request ID, and cleans
    /// up verified resources delivered inside the late-reply window.
    ///
    /// # Errors
    /// Reports local admission failures, transport uncertainty, or a typed remote rejection.
    pub async fn call<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
    ) -> Result<Value, TransportError> {
        self.call_with_completion(session, name, params, None, false, None)
            .await
    }

    pub(crate) fn manage(&self, methods: Capabilities) -> Result<(), TransportError> {
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if binding.managed.is_some() || binding.initializing {
            return Err(TransportError::Attachment);
        }
        binding.managed = Some(methods);
        Ok(())
    }

    pub(crate) fn reverse_attachment(&self) -> Option<ReverseAttachment> {
        self.0.carrier.reverse_attachment()
    }

    pub(crate) fn fixed_identity(&self) -> bool {
        self.0.carrier.fixed_identity()
    }

    pub(crate) fn limits(&self) -> Limits {
        self.0.limits
    }

    pub(crate) fn deadline(&self) -> Duration {
        self.0.deadline
    }

    pub(crate) fn fence(&self, session: &Session) {
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if let Some(bound) = binding.sessions.get(&session.id)
            && bound.epoch == session.owner_epoch
        {
            bound.active.store(false, Ordering::Release);
            self.0.carrier.fence(&session.id);
            binding.prune_fenced();
        }
    }

    pub(crate) fn fence_on_drop<'a>(&'a self, session: &'a Session) -> ScopeFence<'a> {
        ScopeFence {
            client: self,
            session,
        }
    }

    pub(crate) fn fence_for_attach(&self, session: &Session, limits: Limits) {
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if let Some(bound) = binding.sessions.get(&session.id)
            && bound.epoch <= session.owner_epoch
        {
            bound.active.store(false, Ordering::Release);
            self.0.carrier.fence(&session.id);
            binding.prune_fenced();
        }
        if !binding
            .fenced_sessions
            .iter()
            .any(|fenced| fenced.id == session.id && fenced.epoch > session.owner_epoch)
        {
            Binding::remember_fence(
                &mut binding.fenced_sessions,
                &session.id,
                session.owner_epoch,
                Some(limits),
            );
        }
    }

    pub(crate) fn ready(&self, session: &Session) -> Result<(), TransportError> {
        let mut binding = self.0.binding.lock().expect("EIP binding lock");
        if binding.switching.contains(&session.id) {
            return Err(TransportError::Attachment);
        }
        let bound = binding
            .sessions
            .get_mut(&session.id)
            .filter(|bound| {
                bound.epoch == session.owner_epoch && bound.active.load(Ordering::Acquire)
            })
            .ok_or(TransportError::Attachment)?;
        bound.ready = true;
        Ok(())
    }

    pub(crate) async fn managed_call<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
    ) -> Result<Value, TransportError> {
        self.call_with_completion(session, name, params, None, true, None)
            .await
    }

    pub(crate) async fn guarded_call<P: Serialize>(
        &self,
        session: &Session,
        name: &str,
        params: P,
        guard: DispatchGuard,
    ) -> Result<Value, TransportError> {
        self.call_with_completion(Some(session), name, params, None, true, Some(guard))
            .await
    }

    fn request_id(&self) -> Result<i64, TransportError> {
        self.0
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| TransportError::NotAdmitted)
    }

    async fn call_with_completion<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
        transfer: Option<Arc<AtomicBool>>,
        managed: bool,
        guard: Option<DispatchGuard>,
    ) -> Result<Value, TransportError> {
        if matches!(
            name,
            "file.commit_writer" | "file.close_reader" | "computer.close_observation"
        ) && transfer.is_none()
        {
            return Err(TransportError::NotAdmitted);
        }
        let method = inventory::method(name).ok_or(ProtocolError::UnknownMethod)?;
        if (method.scope == Scope::Session) != session.is_some() {
            return Err(TransportError::Attachment);
        }
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| TransportError::Configuration)?;
        let permit = self
            .0
            .lanes
            .admit(method.admission, session.map(|session| session.id.clone()))?;
        let reserve = if acquisition(method) {
            Some(
                self.0
                    .resources
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| TransportError::Busy)?,
            )
        } else {
            None
        };
        let (outbound, mut dispatch, context) =
            self.prepare(session, name, params, self.request_id()?, managed)?;
        dispatch.transfer = transfer;
        dispatch.guard = guard;
        let owner = reserve.is_some().then(|| self.clone());
        let inner = Arc::downgrade(&self.0);
        let call = self.0.carrier.control(outbound, dispatch);
        let (tx, rx) = oneshot::channel();
        let until = tokio::time::Instant::now() + self.0.deadline;
        let cleanup_runtime = runtime.clone();
        runtime.spawn(async move {
            tokio::pin!(call);
            let result = tokio::select! {
                result = &mut call => { drop(permit); result }
                () = tokio::time::sleep_until(until) => { drop(permit); call.await }
            };
            let result = owner
                .or_else(|| inner.upgrade().map(Self))
                .ok_or(TransportError::Disconnected)
                .and_then(|client| {
                    client.deliver(method, context, result, reserve, cleanup_runtime)
                });
            let _ = tx.send(result);
        });
        let delivery = tokio::time::timeout_at(until, rx)
            .await
            .map_err(|_| TransportError::Disconnected)?
            .map_err(|_| TransportError::Disconnected)??;
        Ok(delivery.claim())
    }

    fn deliver(
        &self,
        method: &MethodSpec,
        mut context: Lifecycle,
        result: Result<Response, TransportError>,
        reserve: Option<OwnedSemaphorePermit>,
        runtime: tokio::runtime::Handle,
    ) -> Result<Delivery, TransportError> {
        let session = context.session.clone();
        let transfer = context.transfer.take();
        let value = self.settle(context, result)?;
        let cleanup = if let Some(permit) = reserve {
            let resource = self.acquired(method, session, transfer, &value)?;
            let failure = match &resource {
                Acquired::Transfer(options) if !options.session_active.load(Ordering::Acquire) => {
                    Some(TransportError::Disconnected)
                }
                Acquired::Transfer(options) if !options.fits_data() => {
                    // Cleanup may still fit (RESET has no payload; HTTP uses DELETE).
                    Some(TransportError::InvalidResponse(ProtocolError::Budget))
                }
                _ => None,
            };
            let guard = Unclaimed {
                client: self.clone(),
                runtime,
                resource: Some((resource, permit)),
            };
            if let Some(error) = failure {
                return Err(error);
            }
            Some(guard)
        } else {
            None
        };
        Ok(Delivery { value, cleanup })
    }

    fn acquired(
        &self,
        method: &MethodSpec,
        session: Option<Session>,
        transfer: Option<TransferContext>,
        value: &Value,
    ) -> Result<Acquired, TransportError> {
        match method.name {
            "session.open" => Ok(Acquired::Scope {
                session: session_from(value)?,
                close: "session.close",
            }),
            "session.attach" => Ok(Acquired::Scope {
                session: session.ok_or(TransportError::Disconnected)?,
                close: "session.detach",
            }),
            _ => {
                let Some((TransferAction::Open, direction)) = method.transfer else {
                    return Err(TransportError::Disconnected);
                };
                let session = session.ok_or(TransportError::Disconnected)?;
                let field = match direction {
                    Direction::ClientToServer => "writer",
                    Direction::ServerToClient => "reader",
                };
                let handle = value[field]
                    .as_str()
                    .ok_or(TransportError::InvalidResponse(ProtocolError::Payload))?;
                // The reply belongs to the original admission, even during a pending takeover.
                let options = transfer
                    .ok_or(TransportError::Disconnected)?
                    .options(
                        &session.id,
                        handle,
                        direction,
                        method.name == "computer.open_screen_stream",
                    )
                    .map_err(TransportError::InvalidResponse)?;
                let mut binding = self.0.binding.lock().expect("EIP binding lock");
                if binding
                    .issued_handles
                    .iter()
                    .any(|issued| issued.selectors == options.selectors)
                {
                    return Err(TransportError::InvalidResponse(ProtocolError::Payload));
                }
                if binding.issued_handles.len() == RESOURCE_HISTORY {
                    binding.issued_handles.pop_front();
                }
                binding.issued_handles.push_back(IssuedTransfer {
                    selectors: options.selectors.clone(),
                    epoch: session.owner_epoch,
                    source: method.name,
                });
                Ok(Acquired::Transfer(options))
            }
        }
    }

    async fn clean_unclaimed(&self, resource: Acquired) {
        match resource {
            Acquired::Scope { session, close } => {
                let _fence = self.fence_on_drop(&session);
                // Cleanup has its own reservation; ordinary/control saturation must not block it.
                let Ok(id) = self.request_id() else {
                    return;
                };
                let managed = self
                    .0
                    .binding
                    .lock()
                    .expect("EIP binding lock")
                    .managed
                    .is_some();
                let Ok((outbound, dispatch, context)) =
                    self.prepare(Some(&session), close, json!({}), id, managed)
                else {
                    return;
                };
                let reply = self.0.carrier.control(outbound, dispatch).await;
                let _ = self.settle(context, reply);
            }
            Acquired::Transfer(options) => {
                let _ = tokio::time::timeout(
                    self.0.deadline,
                    self.0.carrier.discard_unclaimed(options),
                )
                .await;
            }
        }
    }

    fn control_limits(
        &self,
        binding: &mut Binding,
        session: Option<&Session>,
        name: &str,
        managed: bool,
    ) -> Result<Limits, TransportError> {
        if managed != binding.managed.is_some() {
            return Err(TransportError::Attachment);
        }
        // Carrier fencing releases the local slot without confirming any remote cleanup.
        binding.prune_fenced();
        if name == "initialize" {
            return if binding.initializing {
                Err(TransportError::Attachment)
            } else {
                Ok(self.0.limits)
            };
        }
        let device = binding.device.as_ref().ok_or(TransportError::Attachment)?;
        device.methods.require(name)?;
        if let Some(host) = &binding.managed {
            host.require(name)?;
        }
        let mut limits = self.0.limits.intersect(device.limits);
        if let Some(session) = session {
            if binding.switching.contains(&session.id) {
                return Err(TransportError::Busy);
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
                    if managed
                        && !bound.ready
                        && !matches!(
                            name,
                            "environment.readiness"
                                | "session.keepalive"
                                | "session.detach"
                                | "session.close"
                        )
                    {
                        return Err(TransportError::Attachment);
                    }
                    bound.descriptor.methods.require(name)?;
                    limits = limits.intersect(bound.descriptor.limits);
                }
                None if name == "session.attach" => {
                    if let Some(fenced) = binding
                        .fenced_sessions
                        .iter()
                        .find(|fenced| fenced.id == session.id)
                    {
                        if fenced.epoch >= session.owner_epoch {
                            return Err(TransportError::Attachment);
                        }
                        if let Some(previous_limits) = fenced.limits {
                            limits = limits.intersect(previous_limits);
                        }
                    }
                }
                _ => return Err(TransportError::Attachment),
            }
        }
        if (name == "session.open"
            || name == "session.attach"
                && session.is_some_and(|s| !binding.sessions.contains_key(&s.id)))
            && binding.opening
                + binding.sessions.len()
                + binding
                    .switching
                    .iter()
                    .filter(|id| !binding.sessions.contains_key(*id))
                    .count()
                >= SESSION_SLOTS
        {
            return Err(TransportError::Busy);
        }
        Ok(limits)
    }

    fn prepare<P: Serialize>(
        &self,
        session: Option<&Session>,
        name: &str,
        params: P,
        id: i64,
        managed: bool,
    ) -> Result<(Outbound, Dispatch, Lifecycle), TransportError> {
        let limits = {
            let mut binding = self.0.binding.lock().expect("EIP binding lock");
            self.control_limits(&mut binding, session, name, managed)?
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
        if self.control_limits(&mut binding, session, name, managed)? != limits {
            return Err(TransportError::Attachment);
        }
        match name {
            "initialize" => binding.initializing = true,
            "session.open" => {
                let device = binding.device.as_ref().ok_or(TransportError::Attachment)?;
                if outbound.expected_device.as_deref() != Some(device.device.as_str())
                    || outbound.expected_generation != Some(device.generation.get())
                {
                    return Err(TransportError::Attachment);
                }
                for method in &outbound.required_methods {
                    device.methods.require(method)?;
                    if let Some(host) = &binding.managed {
                        host.require(method)?;
                    }
                }
                binding.opening += 1;
            }
            "session.attach" => {
                let session = session.ok_or(TransportError::Attachment)?;
                binding.switching.insert(session.id.clone());
            }
            _ => (),
        }
        let active = session
            .filter(|_| name != "session.attach")
            .and_then(|session| binding.sessions.get(&session.id))
            .map(|scope| scope.active.clone());
        let transfer = active.as_ref().and_then(|active| {
            outbound
                .method
                .transfer
                .is_some_and(|(action, _)| action == TransferAction::Open)
                .then(|| TransferContext {
                    active: active.clone(),
                    frame_limit: limits.frame,
                })
        });
        let context = Lifecycle::new(&outbound, session, transfer);
        Ok((
            outbound,
            Dispatch {
                session: active,
                ..Dispatch::default()
            },
            context,
        ))
    }

    fn settle(
        &self,
        context: Lifecycle,
        response: Result<Response, TransportError>,
    ) -> Result<Value, TransportError> {
        let Lifecycle {
            name,
            session,
            expected_device,
            required_methods,
            ..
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
            if !response
                .as_ref()
                .is_err_and(|error| error.effect() == Effect::NotDispatched)
                && !matches!(response, Ok(Response::Error(ref error)) if error.effect() == Effect::NotDispatched)
            {
                // Preserve the reserved epoch even if the prior token was already pruned.
                let previous_limits = binding.sessions.remove(&session.id).map(|previous| {
                    previous.active.store(false, Ordering::Release);
                    self.0.carrier.detach(&session.id);
                    previous.descriptor.limits
                });
                Binding::remember_fence(
                    &mut binding.fenced_sessions,
                    &session.id,
                    session.owner_epoch,
                    previous_limits,
                );
            }
        }
        let value = result(response)?;
        match name {
            "initialize" => {
                let descriptor = Descriptor::parse(&value["descriptor"], false)?;
                if expected_device
                    .as_ref()
                    .is_some_and(|expected| expected != &descriptor.device)
                {
                    return Err(TransportError::InvalidResponse(ProtocolError::Payload));
                }
                self.0
                    .limits
                    .intersect(descriptor.limits)
                    .initial()
                    .map_err(TransportError::InvalidResponse)?;
                binding.device = Some(descriptor);
            }
            "session.open" | "session.attach" => {
                self.bind_session(&mut binding, session, &required_methods, &value)?;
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

    fn bind_session(
        &self,
        binding: &mut Binding,
        session: Option<&Session>,
        required_methods: &[String],
        value: &Value,
    ) -> Result<(), TransportError> {
        let Session {
            id,
            owner_epoch: epoch,
        } = session_from(value)?;
        let descriptor = Descriptor::parse(&value["descriptor"], binding.managed.is_some())?;
        let device = binding
            .device
            .as_ref()
            .ok_or(TransportError::Disconnected)?;
        if descriptor.device != device.device
            || descriptor.generation != device.generation
            || session.is_some_and(|expected| expected.id != id || expected.owner_epoch != epoch)
            || session.is_none() && binding.managed.is_some() && epoch.get() != 1
            || session.is_none()
                && (binding.sessions.contains_key(&id)
                    || binding.fenced_sessions.iter().any(|fenced| fenced.id == id))
        {
            return Err(TransportError::Disconnected);
        }
        let effective = device.methods.intersect(&descriptor.methods);
        // Managed policy and readiness checks run after routing binds the identity.
        // This leaves a verified scope available for cleanup on policy rejection.
        for method in required_methods
            .iter()
            .filter(|_| binding.managed.is_none())
        {
            if effective.require(method).is_err() {
                return Err(TransportError::InvalidResponse(
                    ProtocolError::UnsupportedMethod,
                ));
            }
        }
        record_resource(
            &mut binding.issued_sessions,
            Session {
                id: id.clone(),
                owner_epoch: epoch,
            },
        )?;
        binding.fenced_sessions.retain(|fenced| fenced.id != id);
        let active = Arc::new(AtomicBool::new(true));
        self.0.carrier.register_session(id.clone(), active.clone());
        binding.sessions.insert(
            id,
            SessionDescriptor {
                epoch,
                active,
                descriptor,
                ready: false,
            },
        );
        Ok(())
    }

    fn transfer_options(
        &self,
        session: &Session,
        handle: &str,
        direction: Direction,
        live: bool,
        managed: bool,
    ) -> Result<TransferOptions, TransportError> {
        let binding = self.0.binding.lock().expect("EIP binding lock");
        if managed != binding.managed.is_some() {
            return Err(TransportError::Attachment);
        }
        let device = binding.device.as_ref().ok_or(TransportError::Attachment)?;
        if binding.switching.contains(&session.id) {
            return Err(TransportError::Busy);
        }
        let bound = binding
            .sessions
            .get(&session.id)
            .filter(|bound| {
                bound.epoch == session.owner_epoch
                    && bound.active.load(Ordering::Acquire)
                    && (!managed || bound.ready)
            })
            .ok_or(TransportError::Attachment)?;
        let limits = self
            .0
            .limits
            .intersect(device.limits)
            .intersect(bound.descriptor.limits);
        TransferContext {
            active: bound.active.clone(),
            frame_limit: limits.frame,
        }
        .options(&session.id, handle, direction, live)
        .map_err(|_| TransportError::Attachment)
    }

    fn reader_source(
        &self,
        session: &Session,
        options: &TransferOptions,
    ) -> Result<&'static str, TransportError> {
        self.0
            .binding
            .lock()
            .expect("EIP binding lock")
            .issued_handles
            .iter()
            .find(|issued| {
                issued.epoch == session.owner_epoch && issued.selectors == options.selectors
            })
            .and_then(|issued| {
                let method = inventory::method(issued.source)?;
                (method.transfer == Some((TransferAction::Open, Direction::ServerToClient)))
                    .then_some(issued.source)
            })
            .ok_or(TransportError::Attachment)
    }

    pub(crate) async fn discard_reader(
        &self,
        session: &Session,
        handle: &str,
        methods: &Capabilities,
    ) -> Result<(), TransportError> {
        let mut options =
            self.transfer_options(session, handle, Direction::ServerToClient, false, true)?;
        let source = self.reader_source(session, &options)?;
        methods.require(source)?;
        options.live = source == "computer.open_screen_stream";
        // Abandonment uses RESET or HTTP DELETE, including after an unsuccessful attach.
        // A typed finite close requires EOF and must not be used to accept partial bytes.
        tokio::time::timeout(self.0.deadline, self.0.carrier.discard_unclaimed(options))
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?
    }

    /// # Errors
    /// Rejects an uninitialized attachment, stale Session, exhausted capacity or failed reader attachment.
    pub async fn open_reader(
        &self,
        session: &Session,
        handle: &str,
        kind: ReaderKind,
    ) -> Result<Reader, TransportError> {
        self.reader(session, handle, kind, None, false).await
    }

    pub(crate) async fn reader(
        &self,
        session: &Session,
        handle: &str,
        kind: ReaderKind,
        owner: Option<&crate::session::ReadySession>,
        claimed: bool,
    ) -> Result<Reader, TransportError> {
        let parser = if let ReaderKind::Screen { max_dimension } = kind {
            Some(esf1::Parser::new(max_dimension).map_err(|_| TransportError::Attachment)?)
        } else {
            None
        };
        let options = self.transfer_options(
            session,
            handle,
            Direction::ServerToClient,
            parser.is_some(),
            owner.is_some(),
        )?;
        if !options.fits_data()
            || owner.is_some() && self.reader_source(session, &options)? != kind.open_method()
        {
            return Err(TransportError::Attachment);
        }
        let data = tokio::time::timeout(self.0.deadline, self.0.carrier.open(options, claimed))
            .await
            .map_err(|_| TransportError::Disconnected)??;
        Ok(Reader {
            data,
            client: self.clone(),
            session: session.clone(),
            handle: handle.to_owned(),
            kind,
            owner: owner.cloned(),
            parser,
            pending: Bytes::new(),
            hash: Sha256::new(),
            total: 0,
            ended: false,
        })
    }

    /// # Errors
    /// Rejects an uninitialized attachment, stale Session, exhausted capacity or failed writer attachment.
    pub async fn open_writer(
        &self,
        session: &Session,
        handle: &str,
    ) -> Result<Writer, TransportError> {
        self.writer(session, handle, None).await
    }

    pub(crate) async fn writer(
        &self,
        session: &Session,
        handle: &str,
        owner: Option<&crate::session::ReadySession>,
    ) -> Result<Writer, TransportError> {
        let options = self.transfer_options(
            session,
            handle,
            Direction::ClientToServer,
            false,
            owner.is_some(),
        )?;
        if !options.fits_data() {
            return Err(TransportError::Attachment);
        }
        let chunk_limit = options.limit - options.selectors.overhead();
        let data = tokio::time::timeout(self.0.deadline, self.0.carrier.open(options, false))
            .await
            .map_err(|_| TransportError::Disconnected)??;
        Ok(Writer {
            data,
            client: self.clone(),
            session: session.clone(),
            handle: handle.to_owned(),
            chunk_limit,
            owner: owner.cloned(),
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
    transfer: Option<TransferContext>,
}

impl Lifecycle {
    fn new(
        outbound: &Outbound,
        session: Option<&Session>,
        transfer: Option<TransferContext>,
    ) -> Self {
        Self {
            name: outbound.method.name,
            session: session.cloned(),
            expected_device: outbound.expected_device.clone(),
            required_methods: outbound.required_methods.clone(),
            transfer,
        }
    }
}

pub(crate) fn session_from(value: &Value) -> Result<Session, TransportError> {
    let descriptor = &value["descriptor"];
    let id = descriptor["session_id"]
        .as_str()
        .ok_or(TransportError::InvalidResponse(ProtocolError::Payload))?;
    let owner_epoch = descriptor["owner_epoch"]
        .as_u64()
        .and_then(NonZeroU64::new)
        .ok_or(TransportError::InvalidResponse(ProtocolError::Payload))?;
    Ok(Session {
        id: SessionId::new(id).map_err(TransportError::InvalidResponse)?,
        owner_epoch,
    })
}

struct Delivery {
    value: Value,
    cleanup: Option<Unclaimed>,
}

impl Delivery {
    fn claim(mut self) -> Value {
        if let Some(cleanup) = self.cleanup.as_mut() {
            cleanup.resource = None;
        }
        self.value
    }
}

enum Acquired {
    Scope {
        session: Session,
        close: &'static str,
    },
    Transfer(TransferOptions),
}

fn record_resource<T: PartialEq>(
    history: &mut VecDeque<T>,
    resource: T,
) -> Result<(), TransportError> {
    if history.contains(&resource) {
        return Err(TransportError::InvalidResponse(ProtocolError::Payload));
    }
    if history.len() == RESOURCE_HISTORY {
        history.pop_front();
    }
    history.push_back(resource);
    Ok(())
}

/// Releases only the local route for an unpublished scope. Remote cleanup and
/// transfer settlement still depend on their own evidence.
pub(crate) struct ScopeFence<'a> {
    client: &'a Client,
    session: &'a Session,
}

impl Drop for ScopeFence<'_> {
    fn drop(&mut self) {
        self.client.fence(self.session);
    }
}

struct Unclaimed {
    client: Client,
    runtime: tokio::runtime::Handle,
    resource: Option<(Acquired, OwnedSemaphorePermit)>,
}

impl Drop for Unclaimed {
    fn drop(&mut self) {
        if let Some((resource, permit)) = self.resource.take() {
            let client = self.client.clone();
            self.runtime.spawn(async move {
                client.clean_unclaimed(resource).await;
                drop(permit);
            });
        }
    }
}

fn result(response: Result<Response, TransportError>) -> Result<Value, TransportError> {
    match response? {
        Response::Result(value) => Ok(value),
        Response::Error(error) => Err(TransportError::Remote(error)),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderKind {
    File,
    Observation { size_bytes: u64 },
    Zoom { size_bytes: u64 },
    Screen { max_dimension: u32 },
}

impl ReaderKind {
    pub(crate) const fn open_method(self) -> &'static str {
        match self {
            Self::File => "file.open_reader",
            Self::Observation { .. } => "computer.observe",
            Self::Zoom { .. } => "computer.zoom",
            Self::Screen { .. } => "computer.open_screen_stream",
        }
    }

    pub(crate) const fn close_method(self) -> &'static str {
        match self {
            Self::File => "file.close_reader",
            Self::Observation { .. } | Self::Zoom { .. } => "computer.close_observation",
            Self::Screen { .. } => "computer.close_screen_stream",
        }
    }
}

pub struct Reader {
    data: Box<dyn Data>,
    client: Client,
    session: Session,
    handle: String,
    kind: ReaderKind,
    owner: Option<crate::session::ReadySession>,
    parser: Option<esf1::Parser>,
    pending: Bytes,
    hash: Sha256,
    total: u64,
    ended: bool,
}

impl Reader {
    /// # Errors
    /// Rejects live readers and invalid or failed finite deliveries.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, TransportError> {
        if self.parser.is_some() {
            return Err(TransportError::Attachment);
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
            .ok_or(TransportError::Integrity)?;
        self.hash.update(&bytes);
        self.data.consumed()?;
        Ok(Some(bytes))
    }

    /// # Errors
    /// Rejects malformed screen records and partial streams, or use on a finite reader.
    pub async fn next_frame(&mut self) -> Result<Option<ScreenFrame>, TransportError> {
        if !self.data.active() {
            self.parser = None;
            self.pending = Bytes::new();
            return Err(TransportError::Disconnected);
        }
        let parser = self.parser.as_mut().ok_or(TransportError::Attachment)?;
        if self.ended {
            return Ok(None);
        }
        loop {
            if self.pending.is_empty() {
                let Some(next) = self.data.next().await? else {
                    parser.finish().map_err(|_| TransportError::Transfer)?;
                    self.ended = true;
                    return Ok(None);
                };
                self.pending = next;
            }
            let next = parser.push_bytes(&mut self.pending);
            if let Ok(next) = next {
                if self.pending.is_empty() {
                    self.data.consumed()?;
                }
                if next.is_some() {
                    return Ok(next);
                }
            } else {
                let _ = tokio::time::timeout(self.client.0.deadline, self.data.abandon()).await;
                return Err(TransportError::Transfer);
            }
        }
    }

    /// Accept a fully drained finite reader, or stop a live screen reader.
    ///
    /// # Errors
    /// Rejects undrained finite delivery, a failed close, or a byte-count/digest mismatch.
    pub async fn close(mut self, operation: &OperationId) -> Result<(), TransportError> {
        if self.parser.is_none() && !self.ended {
            return Err(TransportError::Transfer);
        }
        let method = self.kind.close_method();
        let value = self
            .client
            .call_with_completion(
                Some(&self.session),
                method,
                json!({"context": {"operation_id": operation}, "reader": &self.handle}),
                self.parser.is_none().then(|| self.data.completion()),
                self.owner.is_some(),
                None,
            )
            .await?;
        if self.parser.is_some() {
            if value["closed"] != true {
                return Err(TransportError::CleanupUnconfirmed);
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
            || matches!(self.kind, ReaderKind::Observation { size_bytes } | ReaderKind::Zoom { size_bytes } if size_bytes != self.total)
        {
            return Err(TransportError::Integrity);
        }
        Ok(())
    }

    /// # Errors
    /// Reports a transfer whose cancellation or cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), TransportError> {
        tokio::time::timeout(self.client.0.deadline, self.data.abandon())
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?
    }
}

pub struct Writer {
    data: Box<dyn Data>,
    client: Client,
    session: Session,
    handle: String,
    chunk_limit: usize,
    owner: Option<crate::session::ReadySession>,
    hash: Sha256,
    total: u64,
}

impl Writer {
    #[must_use]
    pub fn chunk_limit(&self) -> usize {
        self.chunk_limit
    }

    /// # Errors
    /// Rejects invalid chunks and failed deliveries. Drop or abandon a failed writer.
    pub async fn send(&mut self, bytes: Bytes) -> Result<(), TransportError> {
        if bytes.is_empty() || bytes.len() > self.chunk_limit {
            return Err(TransportError::Local(ProtocolError::TooLarge));
        }
        let total = self
            .total
            .checked_add(bytes.len() as u64)
            .ok_or(TransportError::Integrity)?;
        self.data.send(bytes.clone()).await?;
        self.hash.update(bytes);
        self.total = total;
        Ok(())
    }

    /// # Errors
    /// Reports an unconfirmed or failed seal. Successful sealing never publishes the destination.
    pub async fn seal(mut self) -> Result<SealedWriter, TransportError> {
        match tokio::time::timeout(self.client.0.deadline, self.data.seal()).await {
            Ok(Ok(())) => Ok(SealedWriter(self)),
            result if self.owner.is_some() => {
                self.abandon().await?;
                Err(result
                    .unwrap_or(Err(TransportError::Disconnected))
                    .expect_err("failed seal"))
            }
            result => Err(result
                .unwrap_or(Err(TransportError::Disconnected))
                .expect_err("failed seal")),
        }
    }

    /// # Errors
    /// Reports a transfer whose cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), TransportError> {
        tokio::time::timeout(self.client.0.deadline, self.data.abandon())
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?
    }
}

pub struct SealedWriter(Writer);

impl SealedWriter {
    fn params(&self, operation: &OperationId) -> Value {
        json!({"context": {"operation_id": operation}, "writer": &self.0.handle,
            "transferred_bytes": self.0.total,
            "transfer_digest": {"algorithm": "sha256", "value": hex::encode(self.0.hash.clone().finalize())}})
    }

    /// # Errors
    /// Rejects malformed commit operands before publication.
    pub fn request_digest(&self, operation: &OperationId) -> Result<String, TransportError> {
        Ok(crate::protocol::request_digest(
            "file.commit_writer",
            self.params(operation),
        )?)
    }

    /// Explicitly publish a sealed candidate. No automatic commit or replay is performed.
    ///
    /// # Errors
    /// Reports call rejection or an unknown effect; RESET cannot cancel an accepted commit.
    pub async fn commit(mut self, operation: &OperationId) -> Result<Value, TransportError> {
        let params = self.params(operation);
        let value = self
            .0
            .client
            .call_with_completion(
                Some(&self.0.session),
                "file.commit_writer",
                &params,
                Some(self.0.data.completion()),
                self.0.owner.is_some(),
                None,
            )
            .await?;
        self.0.data.finish();
        if value["transferred_bytes"] != params["transferred_bytes"]
            || value["transfer_digest"] != params["transfer_digest"]
        {
            let receipt = serde_json::from_value(value["receipt"].clone())
                .map_err(|_| TransportError::InvalidResponse(ProtocolError::Payload))?;
            return Err(TransportError::CommitIntegrity(Box::new(receipt)));
        }
        Ok(value)
    }

    /// # Errors
    /// Reports a candidate whose cleanup could not be confirmed.
    pub async fn abandon(mut self) -> Result<(), TransportError> {
        tokio::time::timeout(self.0.client.0.deadline, self.0.data.abandon())
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?
    }
}
