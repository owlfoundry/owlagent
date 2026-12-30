//! Managed EIP ownership. The Host owns recovery records; the carrier owns delivery.

use std::{
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use futures_util::future::BoxFuture;
use owlagent_core::OperationId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::watch,
    time::{self, Instant},
};

use crate::{
    inventory::{Capabilities, Scope, method},
    protocol::{
        Effect, EgressStatus, EgressUpdateParams, EgressUpdateResult, ErrorKind, Limits,
        MIN_RESPONSE_BYTES, ProtocolError, Receipt, ReceiptOutcome, ReceiptStage, Session,
    },
    transport::{self, Client, DispatchGuard, Reader, ReaderKind, Writer, session_from},
};

const READINESS: &str = "environment.readiness";
const KEEPALIVE: &str = "session.keepalive";
const ATTACH: &str = "session.attach";
const DETACH: &str = "session.detach";
const CLOSE: &str = "session.close";
const SESSION_METHODS: [&str; 4] = [READINESS, KEEPALIVE, CLOSE, DETACH];

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    Transport(#[from] transport::TransportError),
    #[error("EIP target or Session policy did not match the authorized binding")]
    Policy,
    #[error("EIP acquisition or epoch reservation was not confirmed by the Host")]
    Reservation,
    #[error("EIP Session acquisition is unresolved")]
    Unresolved,
    #[error("original EIP Session is absent")]
    Absent,
    #[error("EIP Session cleanup was not confirmed")]
    Cleanup,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeviceIdentity {
    pub id: String,
    pub generation: NonZeroU64,
}

#[derive(Clone)]
pub struct Device {
    pub(crate) client: Client,
    pub(crate) browser_registry: Arc<crate::tunnel::Registry>,
    identity: DeviceIdentity,
    native: Arc<Value>,
    methods: Capabilities,
    limits: Limits,
}

impl Device {
    /// Initialize a new authenticated carrier for one Host-authorized Device incarnation.
    ///
    /// # Errors
    /// Rejects a used carrier or incompatible Device, methods or limits.
    pub async fn initialize(
        client: Client,
        expected: DeviceIdentity,
        host: Capabilities,
    ) -> Result<Self, SessionError> {
        let device = Self::initialize_on(client, Some(&expected.id), host).await?;
        if device.identity != expected {
            return Err(SessionError::Policy);
        }
        Ok(device)
    }

    /// Initialize a new carrier in a trusted registration workflow, without an expected Device ID.
    ///
    /// # Errors
    /// Rejects a used carrier or an incompatible Device descriptor.
    pub async fn register(client: Client, host: Capabilities) -> Result<Self, SessionError> {
        Self::initialize_on(client, None, host).await
    }

    async fn initialize_on(
        client: Client,
        expected: Option<&str>,
        host: Capabilities,
    ) -> Result<Self, SessionError> {
        client.manage(host.clone())?;
        let mut params =
            json!({"client": {"name": "owlagent", "version": env!("CARGO_PKG_VERSION")}});
        if let Some(id) = expected {
            params["expected_device_id"] = json!(id);
        }
        let mut result = client.managed_call(None, "initialize", params).await?;
        let native = result["descriptor"].take();
        let identity = DeviceIdentity {
            id: text(&native, "device_id")?.to_owned(),
            generation: native["generation"]
                .as_u64()
                .and_then(NonZeroU64::new)
                .ok_or(SessionError::Policy)?,
        };
        let limits = effective_limits(client.limits(), &native)?;
        let methods = advertised(&native)?.intersect(&host);
        Ok(Self {
            client,
            browser_registry: Arc::default(),
            identity,
            native: Arc::new(native),
            methods,
            limits,
        })
    }

    #[must_use]
    pub fn identity(&self) -> &DeviceIdentity {
        &self.identity
    }

    #[must_use]
    pub fn native_descriptor(&self) -> &Value {
        &self.native
    }

    #[must_use]
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Inspect the current Device descriptor without opening a Session.
    ///
    /// # Errors
    /// Returns a carrier error or rejects a descriptor from another incarnation.
    pub async fn describe(&self) -> Result<Value, SessionError> {
        let mut result = self
            .client
            .managed_call(None, "device.describe", json!({}))
            .await?;
        let descriptor = result["descriptor"].take();
        if !self.matches_result(&descriptor) {
            return Err(SessionError::Policy);
        }
        Ok(descriptor)
    }

    /// Read the Device metrics report, which may not yet include a sample.
    ///
    /// # Errors
    /// Returns a carrier error or rejects a report from another incarnation.
    pub async fn metrics(&self) -> Result<Value, SessionError> {
        let result = self
            .client
            .managed_call(None, "device.metrics", self.device_selector())
            .await?;
        if !self.matches_result(&result) {
            return Err(SessionError::Policy);
        }
        Ok(result)
    }

    /// Read one page of an EIP directory on the authorized Device.
    ///
    /// # Errors
    /// The carrier rejects invalid paths, limits or unsupported discovery. Envd checks
    /// the expected incarnation before listing; the EIP result contains no second identity.
    pub async fn list_directory(
        &self,
        path: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Value, SessionError> {
        let mut params = self.device_selector();
        params["path"] = json!(path);
        params["offset"] = json!(offset);
        params["limit"] = json!(limit);
        Ok(self
            .client
            .managed_call(None, "directory.list", params)
            .await?)
    }

    fn device_selector(&self) -> Value {
        json!({"expected_device_id": self.identity.id, "expected_generation": self.identity.generation})
    }

    /// # Errors
    /// Rejects a Session method or a browser method on a non-reverse carrier.
    pub(crate) async fn device_call(
        &self,
        name: &str,
        params: Value,
    ) -> Result<Value, transport::TransportError> {
        let spec = self.methods.require(name)?;
        if spec.scope != Scope::Device
            || !name.starts_with("browser.")
            || self.client.reverse_attachment().is_none()
        {
            return Err(transport::TransportError::Attachment);
        }
        self.client.managed_call(None, name, params).await
    }

    /// Acquire an authorized Session or recover an exact original one. `previous_owner` (if
    /// local but on a different carrier) identifies the old lease to fence before reserving.
    ///
    /// # Errors
    /// A stale binding, incompatible policy, unconfirmed Host CAS or readiness failure prevents
    /// publication. Lost acquisition replies are never retried.
    pub async fn acquire(
        &self,
        policy: &SessionPolicy,
        mut recovery: Recovery,
        mode: Acquire,
        previous_owner: Option<&ReadySession>,
    ) -> Result<ReadySession, SessionError> {
        policy.check(self)?;
        if let Some(bound) = recovery.state.identity()
            && bound != &self.identity
        {
            return Err(SessionError::Policy);
        }
        match &recovery.state {
            Acquisition::Opening { .. } => return Err(SessionError::Unresolved),
            Acquisition::Bound(original) => {
                let original = original.clone();
                match self
                    .attach(policy, &mut recovery, original, previous_owner)
                    .await
                {
                    Err(SessionError::Absent) if mode == Acquire::Ordinary => (),
                    lease => return lease,
                }
            }
            Acquisition::Vacant | Acquisition::Retired { .. } if mode == Acquire::Exact => {
                return Err(SessionError::Absent);
            }
            Acquisition::Vacant | Acquisition::Retired { .. } => (),
        }
        self.open(policy, recovery).await
    }

    async fn open(
        &self,
        policy: &SessionPolicy,
        mut recovery: Recovery,
    ) -> Result<ReadySession, SessionError> {
        let mut required = policy.required_methods.clone();
        for name in SESSION_METHODS {
            if !required.iter().any(|required| required == name) {
                required.push(name.to_owned());
            }
        }
        let params = json!({"expected_device_id": self.identity.id,
            "expected_generation": self.identity.generation, "configuration": policy.configuration,
            "required_methods": required});
        recovery
            .change(Acquisition::Opening {
                device: self.identity.clone(),
                attempt: fresh_operation(),
            })
            .await?;
        let response = self.client.managed_call(None, "session.open", params).await;
        let mut response = match response {
            Ok(response) => response,
            Err(error) => {
                if error.effect() == Effect::NotDispatched && self.matches_error(&error) {
                    recovery.retire(&self.identity).await?;
                }
                return Err(error.into());
            }
        };
        let session = session_from(&response)?;
        let mut scope = ScopeLease::new(self.clone(), session, Cleanup::Close)?;
        let result = async {
            let evidence = SessionEvidence::new(self, response["descriptor"].take())?;
            let verified = policy.verify(self, &evidence)?;
            recovery
                .change(Acquisition::Bound(evidence.clone()))
                .await?;
            self.publish(verified, &evidence, &mut scope, recovery.clone())
                .await
        }
        .await;
        if result.is_err() {
            scope.close().await?;
            if !matches!(result, Err(SessionError::Reservation)) {
                recovery.retire(&self.identity).await?;
            }
        }
        result
    }

    async fn attach(
        &self,
        policy: &SessionPolicy,
        recovery: &mut Recovery,
        original: SessionEvidence,
        previous_owner: Option<&ReadySession>,
    ) -> Result<ReadySession, SessionError> {
        policy.verify(self, &original)?;
        let prior = original.selector()?;
        if let Some(owner) = previous_owner {
            if owner.device().identity() != &self.identity
                || owner.selector().id != prior.id
                || owner.selector().owner_epoch > prior.owner_epoch
            {
                return Err(SessionError::Policy);
            }
            owner.fence();
        }
        self.client.fence_for_attach(
            &prior,
            Limits::descriptor(&original.native["limits"])
                .map_err(transport::TransportError::from)?,
        );
        let epoch = prior
            .owner_epoch
            .get()
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(SessionError::Reservation)?;
        let mut reserved = original.clone();
        reserved.epoch = epoch;
        recovery.change(Acquisition::Bound(reserved)).await?;
        let proposed = Session {
            id: prior.id,
            owner_epoch: epoch,
        };
        let mut response = match self
            .client
            .managed_call(Some(&proposed), ATTACH, json!({}))
            .await
        {
            Ok(value) => value,
            Err(error) if self.proves_absence(&proposed, &error) => {
                recovery.retire(&self.identity).await?;
                return Err(SessionError::Absent);
            }
            Err(error) => return Err(error.into()),
        };
        let mut scope = ScopeLease::new(self.clone(), proposed, Cleanup::Detach)?;
        let result = async {
            let evidence = SessionEvidence::new(self, response["descriptor"].take())?;
            evidence.verify_attach(&original)?;
            let verified = policy.verify(self, &evidence)?;
            // Store narrowed native evidence without resetting the reserved high-water mark.
            recovery
                .change(Acquisition::Bound(evidence.clone()))
                .await?;
            self.publish(verified, &evidence, &mut scope, recovery.clone())
                .await
        }
        .await;
        if result.is_err() {
            scope.close().await?;
        }
        result
    }

    async fn publish(
        &self,
        (methods, limits): (Capabilities, Limits),
        evidence: &SessionEvidence,
        scope: &mut ScopeLease,
        recovery: Recovery,
    ) -> Result<ReadySession, SessionError> {
        let session = scope.session.as_ref().ok_or(SessionError::Policy)?;
        let ready = self
            .client
            .managed_call(
                Some(session),
                READINESS,
                json!({"context": {"operation_id": fresh_operation()}}),
            )
            .await?;
        if ready["ready"] != true
            || !self.matches_result(&ready)
            || ready["session_id"] != session.id.as_str()
        {
            return Err(SessionError::Policy);
        }
        self.client.ready(session)?;
        let lease = Lease {
            device: self.clone(),
            selector: session.clone(),
            evidence: evidence.clone(),
            methods,
            limits,
            state: AtomicU8::new(LeaseState::Active as u8),
            stopped: watch::Sender::new(false),
            recovery,
            runtime: scope.runtime.clone(),
        };
        scope.session = None;
        let ready = ReadySession(Arc::new(lease));
        ready.keepalive();
        Ok(ready)
    }

    pub(crate) fn matches_result(&self, value: &Value) -> bool {
        value["device_id"] == self.identity.id.as_str()
            && value["generation"].as_u64() == Some(self.identity.generation.get())
    }

    fn matches_error(&self, error: &transport::TransportError) -> bool {
        let transport::TransportError::Remote(error) = error else {
            return true;
        };
        match (&error.device_id, error.generation) {
            (Some(id), Some(generation)) => {
                *id == self.identity.id && generation == self.identity.generation.get()
            }
            (None, None) => self.client.fixed_identity(),
            _ => false,
        }
    }

    fn proves_absence(&self, session: &Session, error: &transport::TransportError) -> bool {
        matches!(error, transport::TransportError::Remote(remote) if matches!(remote.kind, ErrorKind::SessionExpired | ErrorKind::SessionNotFound)
            && remote.session_id.as_deref().is_none_or(|id| id == session.id.as_str()))
            && self.matches_error(error)
    }
}

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, SessionError> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(SessionError::Policy)
}

fn advertised(value: &Value) -> Result<Capabilities, SessionError> {
    let methods = value["available_methods"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str);
    Capabilities::advertised(methods).map_err(|error| transport::TransportError::from(error).into())
}

fn effective_limits(ceiling: Limits, descriptor: &Value) -> Result<Limits, SessionError> {
    Limits::descriptor(&descriptor["limits"])
        .map(|native| ceiling.intersect(native))
        .and_then(|limits| {
            if limits.response < MIN_RESPONSE_BYTES {
                Err(ProtocolError::Budget)
            } else {
                Ok(limits)
            }
        })
        .map_err(|error| transport::TransportError::InvalidResponse(error).into())
}

#[must_use]
pub fn fresh_operation() -> OperationId {
    OperationId::new(uuid::Uuid::new_v4().to_string())
}

pub type SessionCheck = dyn Fn(&Value) -> bool + Send + Sync;

/// Host policy for acquiring one fixed native working directory and boundary.
#[derive(Clone)]
pub struct SessionPolicy {
    /// EIP `SessionConfiguration`. An omitted working directory uses Envd's prepared default.
    pub configuration: Value,
    pub path_style: String,
    pub required_methods: Vec<String>,
    /// Additional required observed policy, profile, limits or execution features.
    pub check: Arc<SessionCheck>,
}

impl SessionPolicy {
    fn check(&self, device: &Device) -> Result<(), SessionError> {
        if !matches!(self.path_style.as_str(), "posix" | "windows")
            || !self.configuration.is_object()
            || self
                .configuration
                .get("working_directory")
                .is_some_and(|cwd| {
                    !cwd.as_str()
                        .is_some_and(|cwd| is_eip_working_directory(&self.path_style, cwd))
                })
        {
            return Err(SessionError::Policy);
        }
        Capabilities::advertised(self.required_methods.iter().map(String::as_str))
            .map_err(transport::TransportError::from)?;
        for name in self
            .required_methods
            .iter()
            .map(String::as_str)
            .chain(SESSION_METHODS)
        {
            if method(name).is_none_or(|spec| spec.scope != Scope::Session)
                || device.methods.require(name).is_err()
            {
                return Err(SessionError::Policy);
            }
        }
        Ok(())
    }

    fn verify(
        &self,
        device: &Device,
        evidence: &SessionEvidence,
    ) -> Result<(Capabilities, Limits), SessionError> {
        let native = &evidence.native;
        let config = &self.configuration;
        let boundary = &native["boundary"];
        if !is_eip_working_directory(&self.path_style, text(native, "working_directory")?)
            || config
                .get("working_directory")
                .is_some_and(|cwd| cwd != &native["working_directory"])
            || native["path_style"] != self.path_style
            || config["commands"] == false
                && (native["available_methods"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .any(|name| {
                        name.starts_with("process.")
                            || name.starts_with("output.")
                            || name.starts_with("shell.")
                    })
                    || native["shell_profiles"]
                        .as_array()
                        .is_some_and(|profiles| !profiles.is_empty()))
            || !config["sandbox"].is_null() && !contains(&boundary["sandbox"], &config["sandbox"])
            || !config["egress_mode"].is_null() && boundary["egress"] != config["egress_mode"]
            || !config["lifecycle"].is_null()
                && !contains(&native["lifecycle"], &config["lifecycle"])
            || config["isolation"]["mode"] == "vm"
                && !contains(&boundary["vm"], &config["isolation"])
            || config["isolation"]["mode"] == "native" && !boundary["vm"].is_null()
            || !config["egress"].is_null()
                && native["egress"]["destinations"] != config["egress"]["destinations"]
            || !(self.check)(native)
        {
            return Err(SessionError::Policy);
        }
        let effective = device.methods.intersect(&advertised(native)?);
        for name in self
            .required_methods
            .iter()
            .map(String::as_str)
            .chain(SESSION_METHODS)
        {
            effective
                .require(name)
                .map_err(transport::TransportError::from)?;
        }
        Ok((effective, effective_limits(device.limits, native)?))
    }
}

/// Validates a canonical absolute EIP path suitable for a working directory.
#[must_use]
pub fn is_eip_working_directory(style: &str, path: &str) -> bool {
    let Some(path) = path.strip_prefix('/') else {
        return false;
    };
    if path.contains('\0') {
        return false;
    }
    if style == "posix" && path.is_empty() {
        return true;
    }
    let mut parts = path.split('/');
    let valid = |part: &str| !matches!(part, "" | "." | "..");
    match style {
        "posix" => parts.all(valid),
        "windows" if !path.contains('\\') => {
            if matches!(path.as_bytes(), [letter, b':'] if letter.is_ascii_alphabetic()) {
                return false;
            }
            match parts.next() {
                Some("UNC") => {
                    if !parts.next().is_some_and(valid) || !parts.next().is_some_and(valid) {
                        return false;
                    }
                }
                Some(drive) if matches!(drive.as_bytes(), [letter, b':'] if letter.is_ascii_alphabetic()) =>
                    {}
                _ => return false,
            }
            match parts.next() {
                None => true,
                Some("") => parts.next().is_none(),
                Some(part) => valid(part) && parts.all(valid),
            }
        }
        _ => false,
    }
}

fn contains(actual: &Value, expected: &Value) -> bool {
    match expected {
        Value::Object(fields) => {
            actual.is_object()
                && fields
                    .iter()
                    .all(|(key, value)| contains(&actual[key], value))
        }
        _ => actual == expected,
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SessionEvidence {
    device: DeviceIdentity,
    epoch: NonZeroU64,
    native: Arc<Value>,
}

impl SessionEvidence {
    fn new(device: &Device, native: Value) -> Result<Self, SessionError> {
        if !device.matches_result(&native) {
            return Err(SessionError::Policy);
        }
        let epoch = native["owner_epoch"]
            .as_u64()
            .and_then(NonZeroU64::new)
            .ok_or(SessionError::Policy)?;
        Ok(Self {
            device: device.identity.clone(),
            epoch,
            native: Arc::new(native),
        })
    }

    #[must_use]
    pub fn descriptor(&self) -> &Value {
        &self.native
    }

    #[must_use]
    pub fn owner_epoch(&self) -> NonZeroU64 {
        self.epoch
    }

    fn selector(&self) -> Result<Session, SessionError> {
        Ok(Session {
            id: crate::protocol::SessionId::new(text(&self.native, "session_id")?)
                .map_err(transport::TransportError::from)?,
            owner_epoch: self.epoch,
        })
    }

    fn verify_attach(&self, original: &Self) -> Result<(), SessionError> {
        let fields = [
            "device_id",
            "generation",
            "session_id",
            "working_directory",
            "path_style",
            "boundary",
            "egress",
            "system_info",
            "shell_profiles",
            "execution_features",
            "lifecycle",
        ];
        let limits = self.native["limits"]
            .as_object()
            .ok_or(SessionError::Policy)?;
        if fields
            .iter()
            .any(|field| self.native[field] != original.native[field])
            || !limits.iter().all(|(name, value)| {
                value
                    .as_u64()
                    .zip(original.native["limits"][name].as_u64())
                    .is_some_and(|(new, old)| new <= old)
            })
            || !advertised(&self.native)?.is_subset(&advertised(&original.native)?)
        {
            return Err(SessionError::Policy);
        }
        Ok(())
    }
}

/// Trusted Host recovery record, distinct from an Environment's portable state.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum Acquisition {
    Vacant,
    Opening {
        device: DeviceIdentity,
        attempt: OperationId,
    },
    Bound(SessionEvidence),
    /// A verified absence or explicit, authorized Host retirement.
    Retired {
        device: DeviceIdentity,
        revision: OperationId,
    },
}

impl Acquisition {
    fn identity(&self) -> Option<&DeviceIdentity> {
        match self {
            Self::Vacant => None,
            Self::Opening { device, .. } | Self::Retired { device, .. } => Some(device),
            Self::Bound(evidence) => Some(&evidence.device),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Acquire {
    Ordinary,
    Exact,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cleanup {
    Close,
    Detach,
}

impl Cleanup {
    fn method(self) -> &'static str {
        match self {
            Self::Close => CLOSE,
            Self::Detach => DETACH,
        }
    }
    fn field(self) -> &'static str {
        match self {
            Self::Close => "closed",
            Self::Detach => "detached",
        }
    }
}

/// Atomic durable compare-and-exchange for one fixed Host binding. A false response includes
/// stale authority, conflicting writers and unconfirmed writes; no subsequent wire action is sent.
pub trait AcquisitionStore: Send + Sync {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool>;
}

#[derive(Clone)]
pub struct Recovery {
    pub state: Acquisition,
    pub close: Cleanup,
    pub store: Arc<dyn AcquisitionStore>,
}

impl Recovery {
    async fn change(&mut self, next: Acquisition) -> Result<(), SessionError> {
        if !self
            .store
            .compare_exchange(self.state.clone(), next.clone())
            .await
        {
            return Err(SessionError::Reservation);
        }
        self.state = next;
        Ok(())
    }

    async fn retire(&mut self, device: &DeviceIdentity) -> Result<(), SessionError> {
        self.change(Acquisition::Retired {
            device: device.clone(),
            revision: fresh_operation(),
        })
        .await
    }
}

struct ScopeLease {
    device: Device,
    session: Option<Session>,
    kind: Cleanup,
    runtime: Handle,
}

impl ScopeLease {
    fn new(device: Device, session: Session, kind: Cleanup) -> Result<Self, SessionError> {
        let runtime =
            Handle::try_current().map_err(|_| transport::TransportError::Configuration)?;
        Ok(Self {
            device,
            session: Some(session),
            kind,
            runtime,
        })
    }

    async fn close(&mut self) -> Result<(), SessionError> {
        let Some(session) = self.session.take() else {
            return Ok(());
        };
        close_scope(&self.device, &session, self.kind).await
    }
}

impl Drop for ScopeLease {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let device = self.device.clone();
            let kind = self.kind;
            self.runtime.spawn(async move {
                let _ = close_scope(&device, &session, kind).await;
            });
        }
    }
}

async fn close_scope(
    device: &Device,
    session: &Session,
    kind: Cleanup,
) -> Result<(), SessionError> {
    let _fence = device.client.fence_on_drop(session);
    let result = device
        .client
        .managed_call(Some(session), kind.method(), json!({}))
        .await;
    match result {
        Ok(value) if value[kind.field()] == true => Ok(()),
        Err(error) if kind == Cleanup::Close && device.proves_absence(session, &error) => Ok(()),
        _ => Err(SessionError::Cleanup),
    }
}

struct Lease {
    device: Device,
    selector: Session,
    evidence: SessionEvidence,
    methods: Capabilities,
    limits: Limits,
    state: AtomicU8,
    stopped: watch::Sender<bool>,
    recovery: Recovery,
    runtime: Handle,
}

#[derive(Clone, Copy)]
enum LeaseState {
    Active,
    Transferred,
    Closing,
    Cleaned,
    Lost,
}

impl Lease {
    fn active(&self) -> bool {
        self.state.load(Ordering::Acquire) == LeaseState::Active as u8
    }

    fn stop(&self, next: LeaseState) -> bool {
        if self
            .state
            .compare_exchange(
                LeaseState::Active as u8,
                next as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }
        self.stopped.send_replace(true);
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.stop(LeaseState::Closing) {
            let device = self.device.clone();
            let session = self.selector.clone();
            let recovery = self.recovery.clone();
            self.runtime.spawn(async move {
                let _ = close_ready(device, session, recovery).await;
            });
        }
    }
}

async fn close_ready(
    device: Device,
    session: Session,
    mut recovery: Recovery,
) -> Result<(), SessionError> {
    close_scope(&device, &session, recovery.close).await?;
    if recovery.close == Cleanup::Close {
        recovery.retire(&device.identity).await?;
    }
    Ok(())
}

/// A lease over one exact, verified Session. Borrowers share readiness and keepalive.
#[derive(Clone)]
pub struct ReadySession(Arc<Lease>);

impl ReadySession {
    #[must_use]
    pub fn device(&self) -> &Device {
        &self.0.device
    }

    #[must_use]
    pub fn selector(&self) -> &Session {
        &self.0.selector
    }

    #[must_use]
    pub fn evidence(&self) -> &SessionEvidence {
        &self.0.evidence
    }

    #[must_use]
    pub fn methods(&self) -> &Capabilities {
        &self.0.methods
    }

    #[must_use]
    pub fn limits(&self) -> Limits {
        self.0.limits
    }

    /// Stop new control/transfer use and old-owner cleanup. Already dispatched calls can settle.
    pub fn fence(&self) {
        self.0.stop(LeaseState::Transferred);
        self.device().client.fence(self.selector());
    }

    fn stop(&self, next: LeaseState) {
        if self.0.stop(next) {
            self.device().client.fence(self.selector());
        }
    }

    fn keepalive(&self) {
        let idle_ms = self.0.evidence.native["lifecycle"]["idle_timeout_ms"]
            .as_u64()
            .unwrap_or(1);
        let idle = Duration::from_millis(idle_ms);
        let interval = (idle / 3).max(Duration::from_micros(1));
        let device = self.device().clone();
        let selector = self.selector().clone();
        let mut stopped = self.0.stopped.subscribe();
        let owner = Arc::downgrade(&self.0);
        self.0.runtime.spawn(async move {
            let mut until = Instant::now() + idle;
            let mut delay = interval;
            loop {
                let sent = tokio::select! {
                    () = time::sleep(delay) => Instant::now(),
                    _ = stopped.changed() => break,
                };
                let result = tokio::select! {
                    result = time::timeout_at(until, device.client.managed_call(Some(&selector), KEEPALIVE, json!({}))) => result,
                    _ = stopped.changed() => break,
                };
                match result {
                    Ok(Ok(value)) if value["alive"] == true => {
                        until = sent + idle;
                        delay = (sent + interval).saturating_duration_since(Instant::now());
                    }
                    Ok(Err(transport::TransportError::Busy)) if Instant::now() < until => { delay = (interval / 3).max(Duration::from_micros(1)); }
                    _ => {
                        if let Some(owner) = owner.upgrade() { Self(owner).stop(LeaseState::Lost); }
                        break;
                    }
                }
            }
        });
    }

    /// Close the owned scope or detach its recoverable lease.
    ///
    /// # Errors
    /// Reports inability to confirm cleanup or persist verified retirement.
    pub async fn close(&self) -> Result<(), SessionError> {
        // Recoverable transfers and other borrowers keep the old epoch alive until they drain.
        if self.0.active()
            && self.0.recovery.close == Cleanup::Detach
            && Arc::strong_count(&self.0) != 1
        {
            return Err(SessionError::Cleanup);
        }
        if !self.0.stop(LeaseState::Closing) {
            let state = self.0.state.load(Ordering::Acquire);
            return if state == LeaseState::Cleaned as u8 || state == LeaseState::Transferred as u8 {
                Ok(())
            } else {
                Err(SessionError::Cleanup)
            };
        }
        // Start cleanup once even if the caller stops awaiting confirmation.
        let owner = self.0.clone();
        self.0
            .runtime
            .spawn(async move {
                let result = close_ready(
                    owner.device.clone(),
                    owner.selector.clone(),
                    owner.recovery.clone(),
                )
                .await;
                let state = if result.is_ok() {
                    LeaseState::Cleaned
                } else {
                    LeaseState::Lost
                };
                owner.state.store(state as u8, Ordering::Release);
                result
            })
            .await
            .map_err(|_| SessionError::Cleanup)?
    }

    /// # Errors
    /// Rejects a retired lease, Session lifecycle control or an unsupported method.
    pub async fn call<P: Serialize>(
        &self,
        name: &str,
        params: P,
    ) -> Result<Value, transport::TransportError> {
        self.methods().require(name)?;
        if !self.0.active() || name.starts_with("session.") {
            return Err(transport::TransportError::Attachment);
        }
        self.device()
            .client
            .managed_call(Some(self.selector()), name, params)
            .await
    }

    /// Update this Session's egress policy and secrets at the expected revision.
    ///
    /// # Errors
    /// Reports invalid parameters, lease or capability rejection, revision conflict,
    /// and delivery failure. A lost response does not prove the update was rejected.
    pub async fn update_egress(
        &self,
        params: &EgressUpdateParams,
    ) -> Result<EgressStatus, transport::TransportError> {
        let result = self.call("egress.update", params).await?;
        serde_json::from_value::<EgressUpdateResult>(result)
            .map(|result| result.egress)
            .map_err(|_| transport::TransportError::InvalidResponse(ProtocolError::Payload))
    }

    /// Dispatch a terminal-evidence Computer mutation under a synchronous Host fence.
    /// # Errors
    /// Reports unsupported methods, refusal before dispatch, or transport/receipt failure.
    pub async fn call_computer_mutation<P: Serialize>(
        &self,
        name: &str,
        params: P,
        guard: DispatchGuard,
    ) -> Result<Value, transport::TransportError> {
        self.methods().require(name)?;
        if !self.0.active()
            || !name.starts_with("computer.")
            || !method(name).is_some_and(|method| {
                method.replay_class == crate::inventory::ReplayClass::TerminalEvidence
            })
        {
            return Err(transport::TransportError::NotAdmitted);
        }
        self.device()
            .client
            .guarded_call(self.selector(), name, params, guard)
            .await
    }

    /// # Errors
    /// Rejects a retired lease or failed native reader attachment.
    pub async fn reader(
        &self,
        handle: &str,
        kind: ReaderKind,
    ) -> Result<Reader, transport::TransportError> {
        self.methods().require(kind.open_method())?;
        self.methods().require(kind.close_method())?;
        if !self.0.active() {
            return Err(transport::TransportError::Attachment);
        }
        self.device()
            .client
            .reader(self.selector(), handle, kind, Some(self), false)
            .await
    }

    /// Attach a reader while the caller retains ownership of cleanup until success.
    /// On failure or cancellation, the caller must await [`Self::discard_reader`].
    ///
    /// # Errors
    /// Rejects a retired lease or failed native reader attachment.
    pub async fn attach_claimed_reader(
        &self,
        handle: &str,
        kind: ReaderKind,
    ) -> Result<Reader, transport::TransportError> {
        self.methods().require(kind.open_method())?;
        self.methods().require(kind.close_method())?;
        if !self.0.active() {
            return Err(transport::TransportError::Attachment);
        }
        self.device()
            .client
            .reader(self.selector(), handle, kind, Some(self), true)
            .await
    }

    /// Discard an issued file, image or screen reader when data attachment did not succeed.
    ///
    /// # Errors
    /// Reports an inactive Session, unrecognized handle or unconfirmed native cleanup.
    pub async fn discard_reader(&self, handle: &str) -> Result<(), transport::TransportError> {
        if !self.0.active() {
            return Err(transport::TransportError::Attachment);
        }
        self.device()
            .client
            .discard_reader(self.selector(), handle, self.methods())
            .await
    }

    /// # Errors
    /// Rejects a retired lease or failed native writer attachment.
    pub async fn writer(&self, handle: &str) -> Result<Writer, transport::TransportError> {
        self.methods().require("file.open_writer")?;
        if !self.0.active() {
            return Err(transport::TransportError::Attachment);
        }
        self.device()
            .client
            .writer(self.selector(), handle, Some(self))
            .await
    }

    /// # Errors
    /// Rejects a receipt that does not identify the original method, operands and Session.
    pub fn verify_receipt(
        &self,
        receipt: &Receipt,
        original: &OriginalOperation<'_>,
    ) -> Result<(), transport::TransportError> {
        let identity = self.device().identity();
        if receipt.device_id != identity.id
            || receipt.generation != identity.generation.get()
            || receipt.session_id != self.selector().id.as_str()
            || receipt.operation_id != *original.id
            || receipt.method != original.method
            || original
                .digest
                .is_some_and(|digest| digest != receipt.request_digest)
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Query native evidence for exactly the original operation. The query uses a new identity.
    ///
    /// # Errors
    /// Reports unavailable or conflicting native evidence without replaying the operation.
    pub async fn receipt(
        &self,
        original: &OriginalOperation<'_>,
    ) -> Result<Receipt, transport::TransportError> {
        let result = self.call("receipt.get", json!({"context": {"operation_id": fresh_operation()}, "operation_id": original.id})).await?;
        let receipt = Receipt::deserialize(&result["receipt"]).map_err(|_| invalid())?;
        self.verify_receipt(&receipt, original)?;
        Ok(receipt)
    }

    /// Reconcile a lost start using only evidence on this same Session. Never starts a command.
    ///
    /// # Errors
    /// Returns a matching terminal error or unresolved effect when evidence expires or conflicts.
    pub async fn resolve_start(
        &self,
        original: &OriginalOperation<'_>,
    ) -> Result<Value, transport::TransportError> {
        if original.method != "process.start" {
            return Err(transport::TransportError::Attachment);
        }
        let until = Instant::now() + self.device().client.deadline();
        time::timeout_at(until, self.resolve_start_until(original))
            .await
            .unwrap_or(Err(transport::TransportError::Disconnected))
    }

    async fn resolve_start_until(
        &self,
        original: &OriginalOperation<'_>,
    ) -> Result<Value, transport::TransportError> {
        loop {
            let resolved = self
                .call("process.resolve_start", json!({
                    "context": {"operation_id": fresh_operation()}, "target_operation_id": original.id
                }))
                .await;
            let queried = self.receipt(original).await;
            match resolved {
                Ok(value) => {
                    let direct: Receipt =
                        serde_json::from_value(value["receipt"].clone()).map_err(|_| invalid())?;
                    self.verify_receipt(&direct, original)?;
                    let queried = queried.map_err(|_| transport::TransportError::Disconnected)?;
                    let process = &value["process"];
                    if start_succeeded(&direct)
                        && start_succeeded(&queried)
                        && queried.request_digest == direct.request_digest
                        && self.device().matches_result(process)
                        && process["session_id"] == self.selector().id.as_str()
                    {
                        return Ok(value);
                    }
                    return Err(invalid());
                }
                Err(transport::TransportError::Remote(error))
                    if error.kind == ErrorKind::OperationInProgress =>
                {
                    if matches!(queried, Err(transport::TransportError::InvalidResponse(_))) {
                        return Err(invalid());
                    }
                    time::sleep(Duration::from_millis(20)).await;
                }
                Err(transport::TransportError::Remote(error)) => {
                    if let Some(evidence) = &error.receipt {
                        self.verify_receipt(evidence, original)?;
                        let terminal_failure = matches!(
                            evidence.outcome,
                            Some(
                                ReceiptOutcome::Failed
                                    | ReceiptOutcome::Cancelled
                                    | ReceiptOutcome::TimedOut
                            )
                        );
                        let confirmed_failure = queried.as_ref().is_ok_and(|queried| {
                            evidence.request_digest == queried.request_digest
                                && evidence.stage == queried.stage
                                && evidence.outcome == queried.outcome
                                && terminal_failure
                                && (evidence.stage == ReceiptStage::Completed
                                    || error.dispatch_stage
                                        == crate::protocol::DispatchStage::PreDispatch
                                        && evidence.stage == ReceiptStage::Accepted)
                        });
                        let correlated_resource = original.digest.is_some()
                            && evidence.stage != ReceiptStage::Accepted
                            && error.dispatch_stage != crate::protocol::DispatchStage::PreDispatch
                            && error.process.as_ref().is_some_and(|process| {
                                self.device().matches_result(process)
                                    && process["session_id"] == self.selector().id.as_str()
                            })
                            && match &queried {
                                Ok(queried) => {
                                    evidence.stage == queried.stage
                                        && evidence.outcome == queried.outcome
                                }
                                Err(transport::TransportError::InvalidResponse(_)) => false,
                                Err(_) => true,
                            };
                        if confirmed_failure || correlated_resource {
                            return Err(transport::TransportError::Remote(error));
                        }
                    }
                    return Err(transport::TransportError::Disconnected);
                }
                Err(_) => return Err(transport::TransportError::Disconnected),
            }
        }
    }
}

fn start_succeeded(receipt: &Receipt) -> bool {
    match receipt.stage {
        ReceiptStage::ExecConfirmed => receipt
            .outcome
            .is_none_or(|o| o == ReceiptOutcome::Succeeded),
        ReceiptStage::Completed => receipt.outcome == Some(ReceiptOutcome::Succeeded),
        _ => false,
    }
}

pub struct OriginalOperation<'a> {
    pub id: &'a OperationId,
    pub method: &'a str,
    pub digest: Option<&'a str>,
}

pub(crate) fn invalid() -> transport::TransportError {
    transport::TransportError::InvalidResponse(ProtocolError::Payload)
}
