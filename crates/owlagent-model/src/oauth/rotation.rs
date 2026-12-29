use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime},
};

use owlagent_core::SafeFailure;
use tokio::sync::watch;
use uuid::Uuid;

use crate::{CancellationToken, ModelFuture, interface::cancelled};

use super::{
    CredentialScope, CredentialSet, OAuthError, RefreshExchange, RefreshFailure, Replacement,
    TokenEndpoint,
};

/// Store operation was not confirmed. An error on a write does not imply rollback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreError;

/// Process-local SDK mode. Hosts must share one owner; load/save is not a cross-process CAS.
pub trait SingleOwnerStore: Send + Sync + 'static {
    fn load<'a>(
        &'a self,
        scope: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<CredentialSet, StoreError>>;
    fn save<'a>(
        &'a self,
        credentials: &'a CredentialSet,
    ) -> ModelFuture<'a, Result<(), StoreError>>;
}

/// Explicit Host authorization without an exchange capability.
pub trait AccessGrantSource: Send + Sync + 'static {
    fn load<'a>(
        &'a self,
        scope: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<CredentialSet, StoreError>>;
}

/// Version of an authoritative store state. Revisions must change on every transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Version {
    pub generation: u64,
    pub revision: Uuid,
}

/// Exact durable exchange fence. All fields participate in the resolving CAS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub scope: CredentialScope,
    pub generation: u64,
    pub operation: Uuid,
    pub reserved_revision: Uuid,
}

/// Durable authority returned by a linearizable read.
#[derive(Clone, Debug)]
pub enum AtomicRecord {
    Current {
        credentials: CredentialSet,
        revision: Uuid,
        /// Publication operation, or `None` for an independently installed login.
        publication: Option<Uuid>,
    },
    Reserved(Reservation),
    Retired {
        scope: CredentialScope,
        generation: u64,
    },
}

/// Atomic transition out of a reservation. Never mutate or release another operation's fence.
#[derive(Debug)]
pub enum Resolution {
    Publish(Arc<CredentialSet>),
    ReleaseNotDispatched,
    Retire,
}

/// Host-owned, durable CAS for one rotating refresh-token identity.
///
/// `Ok(true)` acknowledges a committed transition; `Ok(false)` is a comparison
/// miss. `reserve` compares scope, generation *and* current revision and durably
/// writes the supplied fence. `resolve` compares all four reservation fields and
/// changes the record and revision in one transaction; publication records the
/// complete set and `reservation.operation`. Release preserves the old credential
/// set at a new revision. A reservation has no TTL or automatic takeover.
pub trait AtomicStore: Send + Sync + 'static {
    fn read<'a>(
        &'a self,
        scope: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<AtomicRecord, StoreError>>;
    fn reserve<'a>(
        &'a self,
        expected: Version,
        reservation: &'a Reservation,
    ) -> ModelFuture<'a, Result<bool, StoreError>>;
    fn resolve<'a>(
        &'a self,
        reservation: &'a Reservation,
        resolution: Resolution,
    ) -> ModelFuture<'a, Result<bool, StoreError>>;
}

enum Exchange {
    Subscription(super::subscription::Grant),
    Standard {
        endpoint: TokenEndpoint,
        client: Arc<dyn RefreshExchange>,
    },
}

enum Mode {
    Sdk(Arc<dyn SingleOwnerStore>, Exchange),
    Atomic(Arc<dyn AtomicStore>, Exchange),
    Access(Arc<dyn AccessGrantSource>),
}

/// Process-local single-flight owner of one stable credential scope.
/// Waiter cancellation never cancels the elected exchange; the owner's deadline
/// bounds it independently of any model request's lifetime.
pub struct RotationOwner {
    scope: CredentialScope,
    socket_scope: Uuid,
    timeout: Duration,
    mode: Mode,
    state: Mutex<State>,
}

type GrantResult = Result<Arc<CredentialSet>, OAuthError>;

#[derive(Default)]
struct State {
    flight: Option<watch::Receiver<Option<GrantResult>>>,
    settled: Option<GrantResult>,
    current: Option<Arc<CredentialSet>>,
    generation_floor: u64,
    retired_through: Option<u64>,
    access_rejected: Option<u64>,
    sdk_dirty: Option<Arc<CredentialSet>>,
    sdk_blocked: Option<OAuthError>,
    publication: Option<(Uuid, Arc<CredentialSet>)>,
}

impl RotationOwner {
    pub(super) fn subscription(
        scope: CredentialScope,
        store: super::subscription::Store,
        grant: super::subscription::Grant,
    ) -> Result<Arc<Self>, OAuthError> {
        use super::subscription::Store;
        let exchange = Exchange::Subscription(grant);
        let mode = match store {
            Store::Sdk(s) => Mode::Sdk(s, exchange),
            Store::Atomic(s) => Mode::Atomic(s, exchange),
        };
        Self::new(scope, Duration::from_secs(30), mode)
    }

    /// # Errors
    /// Rejects an incomplete scope, zero/invalid deadline, or a foreign token endpoint.
    pub fn single_owner(
        scope: CredentialScope,
        store: Arc<dyn SingleOwnerStore>,
        endpoint: TokenEndpoint,
        exchange: Arc<dyn RefreshExchange>,
        timeout: Duration,
    ) -> Result<Arc<Self>, OAuthError> {
        if endpoint.scope() != &scope {
            return Err(OAuthError::TargetDenied);
        }
        Self::new(
            scope,
            timeout,
            Mode::Sdk(
                store,
                Exchange::Standard {
                    endpoint,
                    client: exchange,
                },
            ),
        )
    }

    /// # Errors
    /// Rejects an incomplete scope, zero/invalid deadline, or a foreign token endpoint.
    pub fn atomic(
        scope: CredentialScope,
        store: Arc<dyn AtomicStore>,
        endpoint: TokenEndpoint,
        exchange: Arc<dyn RefreshExchange>,
        timeout: Duration,
    ) -> Result<Arc<Self>, OAuthError> {
        if endpoint.scope() != &scope {
            return Err(OAuthError::TargetDenied);
        }
        Self::new(
            scope,
            timeout,
            Mode::Atomic(
                store,
                Exchange::Standard {
                    endpoint,
                    client: exchange,
                },
            ),
        )
    }

    /// # Errors
    /// Rejects an incomplete scope or a zero/invalid deadline.
    pub fn access_only(
        scope: CredentialScope,
        source: Arc<dyn AccessGrantSource>,
        timeout: Duration,
    ) -> Result<Arc<Self>, OAuthError> {
        Self::new(scope, timeout, Mode::Access(source))
    }

    fn new(scope: CredentialScope, timeout: Duration, mode: Mode) -> Result<Arc<Self>, OAuthError> {
        if !scope.valid()
            || timeout.is_zero()
            || tokio::time::Instant::now().checked_add(timeout).is_none()
        {
            return Err(OAuthError::Incompatible);
        }
        Ok(Arc::new(Self {
            scope,
            socket_scope: Uuid::new_v4(),
            timeout,
            mode,
            state: Mutex::default(),
        }))
    }

    #[must_use]
    pub const fn scope(&self) -> &CredentialScope {
        &self.scope
    }

    pub(super) fn is_subscription(&self) -> bool {
        matches!(
            self.mode,
            Mode::Sdk(_, Exchange::Subscription(_)) | Mode::Atomic(_, Exchange::Subscription(_))
        )
    }
    pub(super) fn socket_scope(&self) -> String {
        self.socket_scope.to_string()
    }

    pub(super) fn note_access_rejection(&self, generation: u64) {
        let mut state = self.state();
        if matches!(self.mode, Mode::Access(_))
            || state
                .current
                .as_ref()
                .is_some_and(|set| set.generation == generation && set.refresh_token.is_none())
        {
            state.access_rejected = state.access_rejected.max(Some(generation));
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("no Host code or I/O under rotation lock")
    }

    pub(super) async fn grant(
        self: &Arc<Self>,
        rejected: Option<u64>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSet>, SafeFailure> {
        loop {
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            let mut flight = self.flight(rejected);
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(cancelled()),
                result = flight.wait_for(Option::is_some) => result.map_err(|_| OAuthError::Reconcile)?.as_ref().expect("predicate checked").clone(),
            }?;
            if let Some(grant) = self.deliver(rejected)? {
                return Ok(grant);
            }
        }
    }

    fn deliver(&self, rejected: Option<u64>) -> Result<Option<Arc<CredentialSet>>, OAuthError> {
        let state = self.state();
        // A slow waiter can wake after another flight started or settled. Only
        // the latest verified grant is eligible, not the watch's snapshot.
        if state.flight.is_some() {
            return Ok(None);
        }
        let grant = state
            .settled
            .as_ref()
            .expect("flight settled")
            .as_ref()
            .map_err(|error| *error)?;
        if let Some(blocked) = state.sdk_blocked {
            return Err(blocked);
        }
        if state
            .retired_through
            .is_some_and(|retired| grant.generation <= retired)
        {
            return Err(OAuthError::Reauthenticate);
        }
        if grant.generation != state.generation_floor || state.publication.is_some() {
            return Err(OAuthError::Reconcile);
        }
        if usable(grant, rejected.max(state.access_rejected)) {
            return Ok(Some(grant.clone()));
        }
        // A newer but unusable grant cannot turn this rejected generation's
        // replay into an expiry-driven exchange of its successor.
        if rejected.is_some_and(|generation| grant.generation > generation) {
            return Err(OAuthError::Reauthenticate);
        }
        Ok(None)
    }

    fn flight(self: &Arc<Self>, rejected: Option<u64>) -> watch::Receiver<Option<GrantResult>> {
        let mut state = self.state();
        if let Some(flight) = &state.flight {
            return flight.clone();
        }
        let (send, receive) = watch::channel(None);
        state.flight = Some(receive.clone());
        let flight = CompleteFlight {
            owner: self.clone(),
            send: Some(send),
        };
        drop(state);
        tokio::spawn(async move {
            let result = tokio::time::timeout(flight.owner.timeout, flight.owner.rotate(rejected))
                .await
                .unwrap_or_else(|_| Err(flight.owner.unfinished()));
            flight.complete(result);
        });
        receive
    }

    fn unfinished(&self) -> OAuthError {
        if self.state().sdk_dirty.is_some() {
            OAuthError::Persistence
        } else {
            OAuthError::Reconcile
        }
    }

    async fn rotate(&self, rejected: Option<u64>) -> GrantResult {
        match &self.mode {
            Mode::Sdk(store, exchange) => self.sdk(store.as_ref(), exchange, rejected).await,
            Mode::Atomic(store, exchange) => {
                self.atomic_rotate(store.as_ref(), exchange, rejected).await
            }
            Mode::Access(source) => {
                let grant = source
                    .load(&self.scope)
                    .await
                    .map_err(|_| OAuthError::Persistence)?;
                if grant.refresh_token.is_some() {
                    return Err(OAuthError::Incompatible);
                }
                let grant = self.adopt(grant)?;
                if !usable(&grant, rejected.max(self.state().access_rejected)) {
                    return Err(OAuthError::Reauthenticate);
                }
                Ok(grant)
            }
        }
    }

    fn check_version(&self, credentials: &CredentialSet) -> Result<(), OAuthError> {
        if let Mode::Sdk(_, Exchange::Subscription(grant))
        | Mode::Atomic(_, Exchange::Subscription(grant)) = &self.mode
        {
            grant.validate(credentials)?;
        }
        let state = self.state();
        if credentials.scope != self.scope
            || credentials.generation < state.generation_floor
            || state
                .retired_through
                .is_some_and(|retired| credentials.generation <= retired)
            || state.current.as_ref().is_some_and(|current| {
                credentials.generation < current.generation
                    || (credentials.generation == current.generation
                        && credentials != current.as_ref())
            })
        {
            return Err(OAuthError::Incompatible);
        }
        Ok(())
    }

    fn adopt(&self, credentials: CredentialSet) -> GrantResult {
        self.check_version(&credentials)?;
        let current = Arc::new(credentials);
        let mut state = self.state();
        if state
            .current
            .as_ref()
            .is_none_or(|old| current.generation > old.generation)
        {
            state.sdk_blocked = None;
        }
        state.generation_floor = current.generation;
        state.current = Some(current.clone());
        Ok(current)
    }

    async fn sdk(
        &self,
        store: &dyn SingleOwnerStore,
        exchange: &Exchange,
        rejected: Option<u64>,
    ) -> GrantResult {
        if matches!(exchange, Exchange::Subscription(_)) {
            let state = self.state();
            if let Some(current) = &state.current
                && state.sdk_dirty.is_none()
                && state.sdk_blocked.is_none()
                && usable(current, rejected)
            {
                return Ok(current.clone());
            }
        }
        let loaded = store
            .load(&self.scope)
            .await
            .map_err(|_| OAuthError::Persistence)?;
        self.check_version(&loaded)?;
        let dirty = self.state().sdk_dirty.clone();
        if let Some(dirty) = dirty {
            if loaded.generation == dirty.generation && &loaded != dirty.as_ref() {
                return Err(OAuthError::Incompatible);
            }
            if loaded.generation < dirty.generation {
                store
                    .save(&dirty)
                    .await
                    .map_err(|_| OAuthError::Persistence)?;
                self.state().sdk_dirty = None;
                return self.adopt_usable((*dirty).clone(), rejected);
            }
            self.state().sdk_dirty = None;
            return self.adopt_usable(loaded, rejected);
        }
        let current = self.adopt(loaded)?;
        if let Some(blocked) = self.state().sdk_blocked {
            return Err(blocked);
        }
        if usable(&current, rejected) {
            return Ok(current);
        }
        let next_generation = prepare_exchange(&current, rejected)?;
        self.state().sdk_blocked = Some(OAuthError::Reconcile);
        let replacement = match exchange.run(&current).await {
            Ok(value) => next_set(&current, next_generation, value)?,
            Err(RefreshFailure::RefreshNotDispatched) => {
                self.state().sdk_blocked = None;
                return Err(OAuthError::NotDispatched);
            }
            Err(RefreshFailure::AddressDenied) => {
                self.state().sdk_blocked = Some(OAuthError::TargetDenied);
                return Err(OAuthError::TargetDenied);
            }
            Err(RefreshFailure::ReconsentRequired) => {
                self.state().sdk_blocked = Some(OAuthError::ReconsentRequired);
                return Err(OAuthError::ReconsentRequired);
            }
            Err(RefreshFailure::Rejected) => {
                self.state().sdk_blocked = Some(OAuthError::Reauthenticate);
                return Err(OAuthError::Reauthenticate);
            }
            Err(RefreshFailure::Incompatible) => {
                self.state().sdk_blocked = Some(OAuthError::Incompatible);
                return Err(OAuthError::Incompatible);
            }
            Err(RefreshFailure::Uncertain) => return Err(OAuthError::Reconcile),
        };
        self.state().sdk_dirty = Some(Arc::new(replacement.clone()));
        store
            .save(&replacement)
            .await
            .map_err(|_| OAuthError::Persistence)?;
        self.state().sdk_dirty = None;
        self.adopt_usable(replacement, rejected)
    }

    fn adopt_usable(&self, credentials: CredentialSet, rejected: Option<u64>) -> GrantResult {
        let credentials = self.adopt(credentials)?;
        if usable(&credentials, rejected) {
            Ok(credentials)
        } else {
            Err(OAuthError::Reauthenticate)
        }
    }

    async fn atomic_rotate(
        &self,
        store: &dyn AtomicStore,
        exchange: &Exchange,
        rejected: Option<u64>,
    ) -> GrantResult {
        loop {
            let record = self.read(store).await?;
            let (credentials, revision) = match record {
                AtomicRecord::Current {
                    credentials,
                    revision,
                    ..
                } => (credentials, revision),
                AtomicRecord::Reserved(_) => {
                    // Only an authoritative transition wakes competitors; elapsed time
                    // bounds this wait but cannot release the reservation.
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                AtomicRecord::Retired { .. } => return Err(OAuthError::Reauthenticate),
            };
            let current = self.adopt(credentials)?;
            if usable(&current, rejected.max(self.state().access_rejected)) {
                return Ok(current);
            }
            let next_generation = prepare_exchange(&current, rejected)?;
            let fence = Reservation {
                scope: self.scope.clone(),
                generation: current.generation,
                operation: Uuid::new_v4(),
                reserved_revision: Uuid::new_v4(),
            };
            let expected = Version {
                generation: current.generation,
                revision,
            };
            match store.reserve(expected, &fence).await {
                Ok(true) => (),
                Ok(false) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(StoreError) => return Err(OAuthError::Reconcile),
            }
            return self
                .resolve(store, exchange, &current, next_generation, fence, rejected)
                .await;
        }
    }

    async fn read(&self, store: &dyn AtomicStore) -> Result<AtomicRecord, OAuthError> {
        let record = store
            .read(&self.scope)
            .await
            .map_err(|_| OAuthError::Reconcile)?;
        match &record {
            AtomicRecord::Current {
                credentials,
                publication,
                ..
            } => {
                self.check_version(credentials)?;
                let mut state = self.state();
                if let Some((operation, proposal)) = &state.publication {
                    if credentials.generation < proposal.generation
                        || (credentials.generation == proposal.generation
                            && (*publication != Some(*operation)
                                || credentials != proposal.as_ref()))
                    {
                        return Err(OAuthError::Reconcile);
                    }
                    state.publication = None;
                }
            }
            AtomicRecord::Reserved(Reservation {
                scope, generation, ..
            })
            | AtomicRecord::Retired { scope, generation } => {
                let mut state = self.state();
                if scope != &self.scope || *generation < state.generation_floor {
                    return Err(OAuthError::Incompatible);
                }
                state.generation_floor = *generation;
                if matches!(record, AtomicRecord::Retired { .. }) {
                    state.retired_through = Some(*generation);
                }
            }
        }
        Ok(record)
    }

    async fn resolve(
        &self,
        store: &dyn AtomicStore,
        exchange: &Exchange,
        current: &CredentialSet,
        next_generation: u64,
        fence: Reservation,
        rejected: Option<u64>,
    ) -> GrantResult {
        let (resolution, terminal) = match exchange.run(current).await {
            Ok(value) => {
                let next = Arc::new(next_set(current, next_generation, value)?);
                self.state().publication = Some((fence.operation, next.clone()));
                (Resolution::Publish(next), OAuthError::Reconcile)
            }
            Err(RefreshFailure::RefreshNotDispatched) => {
                (Resolution::ReleaseNotDispatched, OAuthError::NotDispatched)
            }
            Err(RefreshFailure::AddressDenied) => {
                (Resolution::ReleaseNotDispatched, OAuthError::TargetDenied)
            }
            Err(RefreshFailure::ReconsentRequired) => {
                (Resolution::Retire, OAuthError::ReconsentRequired)
            }
            Err(RefreshFailure::Rejected) => (Resolution::Retire, OAuthError::Reauthenticate),
            // A reply from a foreign identity cannot establish whether the old
            // grant was consumed. Keep its durable reservation in place.
            Err(RefreshFailure::Incompatible) => return Err(OAuthError::Incompatible),
            Err(RefreshFailure::Uncertain) => return Err(OAuthError::Reconcile),
        };
        let published = match &resolution {
            Resolution::Publish(credentials) => Some(credentials.clone()),
            _ => None,
        };
        match store.resolve(&fence, resolution).await {
            Ok(true) => {
                if let Some(credentials) = published {
                    self.state().publication = None;
                    return self.adopt_usable((*credentials).clone(), rejected);
                }
                if matches!(
                    terminal,
                    OAuthError::Reauthenticate | OAuthError::ReconsentRequired
                ) {
                    self.state().retired_through = Some(fence.generation);
                }
                return Err(terminal);
            }
            // A definitive CAS miss is not a lost acknowledgement. The next
            // authoritative grant may come from an independent login.
            Ok(false) if published.is_some() => self.state().publication = None,
            Ok(false) | Err(StoreError) => (),
        }
        match self.read(store).await? {
            AtomicRecord::Current { credentials, .. }
                if credentials.generation > current.generation =>
            {
                self.adopt_usable(credentials, rejected)
            }
            AtomicRecord::Retired { generation, .. }
                if generation >= current.generation && published.is_none() =>
            {
                Err(OAuthError::Reauthenticate)
            }
            _ => Err(OAuthError::Reconcile),
        }
    }
}

impl Exchange {
    async fn run(
        &self,
        current: &CredentialSet,
    ) -> Result<(Replacement, super::GrantDetails), RefreshFailure> {
        match self {
            Self::Standard { client, endpoint } => Ok((
                client.exchange(endpoint, current).await?,
                current.details.clone(),
            )),
            Self::Subscription(grant) => grant.refresh(current).await,
        }
    }
}

fn usable(credentials: &CredentialSet, rejected: Option<u64>) -> bool {
    credentials.expires_at > SystemTime::now()
        && rejected.is_none_or(|generation| credentials.generation > generation)
}

fn prepare_exchange(credentials: &CredentialSet, rejected: Option<u64>) -> Result<u64, OAuthError> {
    if let Some(rejected) = rejected {
        match credentials.generation.cmp(&rejected) {
            std::cmp::Ordering::Greater => return Err(OAuthError::Reauthenticate),
            std::cmp::Ordering::Less => return Err(OAuthError::Incompatible),
            std::cmp::Ordering::Equal => (),
        }
    }
    if credentials.refresh_token.is_none() {
        return Err(OAuthError::Reauthenticate);
    }
    credentials
        .generation
        .checked_add(1)
        .ok_or(OAuthError::Incompatible)
}

fn next_set(
    current: &CredentialSet,
    generation: u64,
    (value, details): (Replacement, super::GrantDetails),
) -> Result<CredentialSet, OAuthError> {
    CredentialSet::new(
        current.scope.clone(),
        generation,
        value.expires_at,
        value.access_token,
        value
            .refresh_token
            .or_else(|| current.refresh_token.clone()),
    )
    .map(|mut set| {
        set.details = details;
        set
    })
    .map_err(|_| OAuthError::Reconcile)
}

struct CompleteFlight {
    owner: Arc<RotationOwner>,
    send: Option<watch::Sender<Option<GrantResult>>>,
}

impl CompleteFlight {
    fn complete(mut self, result: GrantResult) {
        self.settle(result);
    }

    fn settle(&mut self, result: GrantResult) {
        if let Some(send) = self.send.take() {
            let mut state = self.owner.state();
            state.settled = Some(result.clone());
            send.send_replace(Some(result));
            state.flight = None;
        }
    }
}

impl Drop for CompleteFlight {
    fn drop(&mut self) {
        if self.send.is_some() {
            self.settle(Err(self.owner.unfinished()));
        }
    }
}
