//! A single-process execution owner with an optional durable record head.

use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures_util::FutureExt as _;
use owlagent_core::{
    BlobRef, BoxFuture, CallDisposition, CallReply, Content, EffectDisposition, ExecutionId, RunId,
    SafeFailure, TerminalEffectOutcome,
};
use owlagent_model::CancellationToken;
use owlagent_storage::state::{PinId, StateBlobStore};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot, watch};

use super::{
    AdmissionDecision, AdmissionKey, AdmissionRequest, AdmissionStatus, CloseStatus,
    ExecutionControl, ExecutionLease, ExecutionStatus, ExternalAdmission, ExternalContract,
    ExternalResult, Foreground, OrderingPolicy, OwnedInvocation, ReleaseReceipt, RetainedResult,
    ToolExecutionRuntime,
};
use crate::{checkpoint::EffectFrontier, failure, run::RunIdentity};

const SNAPSHOT_VERSION: u8 = 1;

/// Atomic storage for the private snapshot of one exclusive runtime. Failure of `save`
/// means the previous snapshot remains authoritative. Resolve ambiguous publication before
/// returning to the runtime. A live runtime must be retired before another opens the same store.
pub trait ExecutionRecordStore: Send + Sync {
    fn load(&self) -> BoxFuture<'_, Result<Option<Bytes>, SafeFailure>>;
    fn save(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), SafeFailure>>;
}

#[derive(Default)]
pub struct InMemoryExecutionRecordStore(Mutex<Option<Bytes>>);

impl ExecutionRecordStore for InMemoryExecutionRecordStore {
    fn load(&self) -> BoxFuture<'_, Result<Option<Bytes>, SafeFailure>> {
        Box::pin(async { Ok(self.0.lock().map_err(|_| unavailable())?.clone()) })
    }
    fn save(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            *self.0.lock().map_err(|_| unavailable())? = Some(bytes);
            Ok(())
        })
    }
}

/// Host-persisted pointer to one immutable private record snapshot and its owned pin.
#[derive(Clone, Serialize, Deserialize)]
pub struct ExecutionRecordPointer {
    pub reference: BlobRef,
    pub pin: PinId,
}

/// Host publication boundary for one runtime's snapshot head. An error from `publish`
/// means the new pointer did not become authoritative; reconcile uncertain writes first.
pub trait ExecutionRecordHead: Send + Sync {
    fn current(&self) -> BoxFuture<'_, Result<Option<ExecutionRecordPointer>, SafeFailure>>;
    fn publish(&self, pointer: ExecutionRecordPointer) -> BoxFuture<'_, Result<(), SafeFailure>>;
}

pub struct BlobBackedExecutionRecordStore {
    blobs: Arc<dyn StateBlobStore>,
    head: Arc<dyn ExecutionRecordHead>,
}

impl BlobBackedExecutionRecordStore {
    #[must_use]
    pub fn new(blobs: Arc<dyn StateBlobStore>, head: Arc<dyn ExecutionRecordHead>) -> Self {
        Self { blobs, head }
    }
}

impl ExecutionRecordStore for BlobBackedExecutionRecordStore {
    fn load(&self) -> BoxFuture<'_, Result<Option<Bytes>, SafeFailure>> {
        Box::pin(async {
            let Some(pointer) = self.head.current().await? else {
                return Ok(None);
            };
            self.blobs
                .load(&pointer.reference)
                .await
                .map(Some)
                .map_err(|_| unavailable())
        })
    }

    fn save(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            let old = self.head.current().await?;
            let pin = PinId::new(format!("execution-record-{}", uuid::Uuid::new_v4()));
            let reference = self
                .blobs
                .put(&pin, bytes)
                .await
                .map_err(|_| unavailable())?;
            let published = self
                .head
                .publish(ExecutionRecordPointer {
                    reference,
                    pin: pin.clone(),
                })
                .await;
            if published.is_err() {
                let _ = self.blobs.release_pin(&pin).await;
            } else if let Some(old) = old {
                let _ = self.blobs.release_pin(&old.pin).await;
            }
            published
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionAction {
    Admit,
    Reconcile,
    Inspect,
    Wait,
    Result,
    Cancel,
    Release,
    Answer,
}

pub type ExecutionAuthorizer =
    dyn Fn(&RunIdentity, &EffectFrontier, ExecutionAction) -> bool + Send + Sync;
pub type ExternalContractResolver =
    dyn Fn(&EffectFrontier, &str) -> Option<ExternalContract> + Send + Sync;

#[derive(Clone, Debug)]
pub struct LocalExecutionLimits {
    pub active: usize,
    pub external: usize,
    pub terminal: usize,
    pub terminal_ttl: Duration,
    pub lease_duration: Duration,
}

impl Default for LocalExecutionLimits {
    fn default() -> Self {
        Self {
            active: 128,
            external: 128,
            terminal: 512,
            terminal_ttl: Duration::from_secs(3600),
            lease_duration: Duration::from_secs(3600),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LocalExecutionSummary {
    pub execution: ExecutionId,
    pub status: ExecutionStatus,
}

#[derive(Clone, Serialize, Deserialize)]
struct External {
    expires_at: OffsetDateTime,
    version: String,
    max_result_bytes: usize,
}

#[derive(Clone, Serialize, Deserialize)]
enum Release {
    Ready,
    Receipt(ExecutionStatus),
    Unavailable(ExecutionStatus),
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    execution: ExecutionId,
    key: AdmissionKey,
    origin_run: RunId,
    principal: String,
    policy: OrderingPolicy,
    effect: Arc<EffectFrontier>,
    external: Option<External>,
    status: ExecutionStatus,
    terminal_at: Option<OffsetDateTime>,
    reply: Option<Arc<CallReply>>,
    release: Option<Release>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    delivery_acknowledged: bool,
    #[serde(skip)]
    serialized: SerializedRecord,
}

#[derive(Default)]
struct SerializedRecord(OnceLock<Box<RawValue>>);

impl Clone for SerializedRecord {
    fn clone(&self) -> Self {
        // Copy-on-write mutations never clone retained output bytes just to invalidate them.
        Self::default()
    }
}

impl Record {
    fn new(request: &AdmissionRequest, external: Option<External>) -> Self {
        Self {
            execution: ExecutionId::new(format!("exec-{}", uuid::Uuid::new_v4())),
            key: request.key.clone(),
            origin_run: request.origin.run_id.clone(),
            principal: request.origin.principal.clone(),
            policy: request.policy,
            effect: request.effect.clone(),
            status: if external.is_some() {
                ExecutionStatus::Queued
            } else {
                ExecutionStatus::Running
            },
            release: external
                .as_ref()
                .map(|_| Release::Receipt(ExecutionStatus::Queued)),
            external,
            terminal_at: None,
            reply: None,
            delivery_acknowledged: false,
            serialized: SerializedRecord::default(),
        }
    }

    fn edit(shared: &mut Arc<Self>) -> &mut Self {
        let record = Arc::make_mut(shared);
        record.serialized.0.take();
        record
    }

    fn encoded(&self) -> Result<&RawValue, serde_json::Error> {
        if self.serialized.0.get().is_none() {
            let _ = self
                .serialized
                .0
                .set(serde_json::value::to_raw_value(self)?);
        }
        Ok(self.serialized.0.get().expect("cached encoding"))
    }

    fn matches(&self, admission: &AdmissionRequest) -> bool {
        self.principal == admission.origin.principal
            && self.origin_run == admission.origin.run_id
            && self.policy == admission.policy
            && self.effect == admission.effect
    }
    fn finish(&mut self, status: ExecutionStatus, reply: Option<Arc<CallReply>>) {
        self.status = status;
        self.reply = reply;
        self.terminal_at = Some(OffsetDateTime::now_utc());
    }
    fn allows(
        &self,
        caller: &RunIdentity,
        authorize: &ExecutionAuthorizer,
        action: ExecutionAction,
    ) -> bool {
        caller.history == self.key.scope
            && caller.principal == self.principal
            && authorize(caller, &self.effect, action)
    }
    fn foreground(&self, release: &Release) -> Foreground {
        match release {
            Release::Ready => self
                .reply
                .clone()
                .map_or(Foreground::Unavailable(self.status), Foreground::Ready),
            Release::Receipt(status) => Foreground::Released(ReleaseReceipt {
                execution: self.execution.clone(),
                status_at_release: *status,
            }),
            Release::Unavailable(status) => Foreground::Unavailable(*status),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Snapshot {
    version: u8,
    records: BTreeMap<ExecutionId, Arc<Record>>,
}

impl Snapshot {
    fn encode(&self) -> Result<Vec<u8>, serde_json::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            version: u8,
            records: BTreeMap<&'a ExecutionId, &'a RawValue>,
        }
        let records = self
            .records
            .iter()
            .map(|(id, record)| Ok((id, record.encoded()?)))
            .collect::<Result<_, serde_json::Error>>()?;
        serde_json::to_vec(&Wire {
            version: self.version,
            records,
        })
    }
}

struct Owner {
    cancel: CancellationToken,
    current: Arc<AtomicBool>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.current.store(false, Ordering::Release);
        self.cancel.cancel();
    }
}

struct Actor {
    records: Snapshot,
    owners: BTreeMap<ExecutionId, Owner>,
    external_contracts: BTreeMap<ExecutionId, ExternalContract>,
    store: Arc<dyn ExecutionRecordStore>,
    authorize: Arc<ExecutionAuthorizer>,
    resolve: Arc<ExternalContractResolver>,
    limits: LocalExecutionLimits,
    closing: CancellationToken,
    changed: watch::Sender<Vec<ExecutionId>>,
}

type Command = Box<dyn for<'a> FnOnce(&'a mut Actor) -> BoxFuture<'a, ()> + Send>;

/// Owns Tool work already admitted by a Run. It never synthesizes a Run writer fence,
/// replays a recovered invocation, or grants target access based on an execution ID.
#[derive(Clone)]
pub struct LocalToolExecutionRuntime {
    commands: mpsc::Sender<Command>,
    closing: CancellationToken,
    retiring: CancellationToken,
    stopped: CancellationToken,
    changed: watch::Receiver<Vec<ExecutionId>>,
}

impl LocalToolExecutionRuntime {
    /// Open the runtime on the current Tokio executor. Verify that any previous actor
    /// using this store has stopped (for example, with [`Self::retire`]).
    /// Live native records recover as lost;
    /// outstanding external requests can be answered with a matching Host contract.
    ///
    /// # Errors
    /// Rejects invalid limits, unreadable state, or a snapshot from a different version.
    pub async fn open(
        store: Arc<dyn ExecutionRecordStore>,
        limits: LocalExecutionLimits,
        authorize: Arc<ExecutionAuthorizer>,
        resolve: Arc<ExternalContractResolver>,
    ) -> Result<Self, SafeFailure> {
        if limits.active == 0
            || limits.external == 0
            || limits.terminal == 0
            || limits.terminal_ttl.is_zero()
            || limits.lease_duration.is_zero()
            || Instant::now().checked_add(limits.lease_duration).is_none()
        {
            return Err(unavailable());
        }
        let (changed, updates) = watch::channel(Vec::new());
        let closing = CancellationToken::new();
        let mut actor = Actor {
            records: match store.load().await? {
                Some(data) => serde_json::from_slice(&data).map_err(|_| unavailable())?,
                None => Snapshot {
                    version: SNAPSHOT_VERSION,
                    records: BTreeMap::new(),
                },
            },
            owners: BTreeMap::new(),
            external_contracts: BTreeMap::new(),
            store,
            authorize,
            resolve,
            limits,
            closing: closing.clone(),
            changed,
        };
        if actor.records.version != SNAPSHOT_VERSION {
            return Err(unavailable());
        }
        let mut repaired = actor.records.clone();
        for record in repaired.records.values_mut() {
            if pending(record.status) && record.external.is_none() {
                Record::edit(record).finish(ExecutionStatus::Lost, None);
            }
        }
        actor.reap(&mut repaired);
        if !repaired.records.is_empty() || !actor.records.records.is_empty() {
            actor.publish(repaired).await?;
        }
        let (commands, mut queue) = mpsc::channel::<Command>(128);
        let retiring = CancellationToken::new();
        let stopped = CancellationToken::new();
        let stop = retiring.clone();
        let stopped_actor = stopped.clone().drop_guard();
        tokio::spawn(async move {
            let _stopped = stopped_actor;
            loop {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => break,
                    command = queue.recv() => match command {
                        Some(command) => command(&mut actor).await,
                        None => break,
                    },
                }
            }
        });
        Ok(Self {
            commands,
            closing,
            retiring,
            stopped,
            changed: updates,
        })
    }

    /// Open a runtime without process-restart persistence.
    ///
    /// # Errors
    /// Rejects invalid limits.
    pub async fn in_memory(
        limits: LocalExecutionLimits,
        authorize: Arc<ExecutionAuthorizer>,
    ) -> Result<Self, SafeFailure> {
        Self::open(
            Arc::new(InMemoryExecutionRecordStore::default()),
            limits,
            authorize,
            Arc::new(|_, _| None),
        )
        .await
    }

    /// Drain native work and stop this actor, invalidating all clones. A successful
    /// return permits the Host to reopen the record store. [`Self::close`] alone
    /// leaves control of retained records and external answers available.
    /// If the deadline elapses, the Host can retry retirement without replaying work.
    pub async fn retire(&self, deadline: Instant) -> bool {
        if !self.retiring.is_cancelled() {
            if self.close(deadline).await != CloseStatus::Closed && !self.retiring.is_cancelled() {
                return false;
            }
            self.retiring.cancel();
        }
        tokio::time::timeout_at(deadline.into(), self.stopped.cancelled())
            .await
            .is_ok()
    }

    async fn call<T: Send + 'static>(
        &self,
        work: impl for<'a> FnOnce(&'a mut Actor) -> BoxFuture<'a, T> + Send + 'static,
    ) -> Result<T, SafeFailure> {
        let (send, receive) = oneshot::channel();
        self.commands
            .send(Box::new(move |actor| {
                Box::pin(async move {
                    let result = work(actor).await;
                    let _ = send.send(result);
                })
            }))
            .await
            .map_err(|_| unavailable())?;
        receive.await.map_err(|_| unavailable())
    }

    /// Snapshot of currently authorized pending work in the caller's Thread, bounded by `limit`.
    ///
    /// # Errors
    /// Reports an unavailable owner or record store.
    pub async fn pending(
        &self,
        caller: &RunIdentity,
        limit: usize,
    ) -> Result<Vec<LocalExecutionSummary>, SafeFailure> {
        let caller = caller.clone();
        self.call(move |actor| {
            Box::pin(async move {
                actor.refresh().await?;
                Ok(actor
                    .records
                    .records
                    .values()
                    .filter(|r| {
                        pending(r.status)
                            && r.allows(&caller, &*actor.authorize, ExecutionAction::Inspect)
                    })
                    .take(limit.min(50))
                    .map(|r| LocalExecutionSummary {
                        execution: r.execution.clone(),
                        status: r.status,
                    })
                    .collect())
            })
        })
        .await?
    }

    /// Adjudicate an answer against cancellation and expiry on the original record.
    ///
    /// # Errors
    /// Rejects unauthorized, expired, or invalid answers, and unavailable contracts.
    pub async fn answer_external(
        &self,
        control: &ExecutionControl,
        result: ExternalResult,
        authorize_attachment: impl Fn(&Content) -> bool + Send + 'static,
    ) -> Result<ExecutionStatus, SafeFailure> {
        let control = control.clone();
        self.call(move |actor| Box::pin(async move {
            actor.refresh().await?;
            let record = actor.get(&control, ExecutionAction::Answer)?;
            let external = record.external.as_ref().ok_or_else(unavailable)?;
            if !pending(record.status) { return Ok(record.status); }
            let contract = actor.external_contracts.get(&record.execution).cloned()
                .or_else(|| (actor.resolve)(&record.effect, &external.version))
                .filter(|contract| contract.version == external.version).ok_or_else(unavailable)?;
            let request = ExternalAdmission {
                admission: AdmissionRequest {
                    key: record.key.clone(),
                    origin: RunIdentity { history: record.key.scope.clone(), run_id: record.origin_run.clone(), principal: record.principal.clone() },
                    policy: record.policy, effect: record.effect.clone(),
                },
                expires_at: external.expires_at, contract, max_result_bytes: external.max_result_bytes,
            };
            let reply = request.result(result, authorize_attachment)?;
            let status = if OffsetDateTime::now_utc() >= request.expires_at { ExecutionStatus::Expired }
                else if matches!(&reply, CallReply::Return(reply) if matches!(reply.disposition, CallDisposition::Failed(_))) { ExecutionStatus::Failed }
                else { ExecutionStatus::Succeeded };
            actor.finish(&control.execution, status, (status != ExecutionStatus::Expired).then(|| Arc::new(reply))).await?;
            Ok(status)
        })).await?
    }
}

impl Actor {
    async fn publish(&mut self, snapshot: Snapshot) -> Result<(), SafeFailure> {
        let data = snapshot.encode().map_err(|_| unavailable())?;
        self.store.save(Bytes::from(data)).await?;
        self.records = snapshot;
        self.external_contracts.retain(|id, _| {
            self.records
                .records
                .get(id)
                .is_some_and(|r| pending(r.status))
        });
        self.changed.send_modify(|_| {});
        Ok(())
    }

    fn reap(&self, snapshot: &mut Snapshot) -> bool {
        let now = OffsetDateTime::now_utc();
        let mut changed = false;
        let mut retained = Vec::new();
        let mut expired = Vec::new();
        for (id, record) in &mut snapshot.records {
            if pending(record.status)
                && record
                    .external
                    .as_ref()
                    .is_some_and(|external| now >= external.expires_at)
            {
                Record::edit(record).finish(ExecutionStatus::Expired, None);
                changed = true;
            }
            if let Some(ended) = record.terminal_at {
                if record.status == ExecutionStatus::Expired {
                    expired.push((ended, id.clone()));
                } else {
                    retained.push((ended, id.clone()));
                }
            }
        }
        retained.sort_unstable();
        let over = retained.len().saturating_sub(self.limits.terminal);
        for (index, (ended, id)) in retained.into_iter().enumerate() {
            if index < over
                || Duration::try_from(now - ended).is_ok_and(|age| age >= self.limits.terminal_ttl)
            {
                let original = Record::edit(snapshot.records.get_mut(&id).expect("indexed record"));
                original.status = ExecutionStatus::Expired;
                original.reply = None;
                expired.push((ended, id));
                changed = true;
            }
        }
        expired.sort_unstable();
        let over = expired.len().saturating_sub(self.limits.terminal);
        for (_, id) in expired.into_iter().take(over) {
            snapshot.records.remove(&id);
            changed = true;
        }
        changed
    }

    async fn refresh(&mut self) -> Result<(), SafeFailure> {
        let mut updated = self.records.clone();
        if self.reap(&mut updated) {
            self.publish(updated).await?;
        }
        Ok(())
    }

    async fn finish(
        &mut self,
        id: &ExecutionId,
        status: ExecutionStatus,
        reply: Option<Arc<CallReply>>,
    ) -> Result<(), SafeFailure> {
        let mut updated = self.records.clone();
        Record::edit(updated.records.get_mut(id).ok_or_else(unavailable)?).finish(status, reply);
        self.reap(&mut updated);
        self.publish(updated).await
    }

    fn get(
        &self,
        control: &ExecutionControl,
        action: ExecutionAction,
    ) -> Result<&Record, SafeFailure> {
        self.records
            .records
            .get(&control.execution)
            .filter(|record| record.allows(&control.caller, &*self.authorize, action))
            .map(Arc::as_ref)
            .ok_or_else(unavailable)
    }

    fn authorize_admit(&self, request: &AdmissionRequest, external: bool) -> bool {
        let capacity = if external {
            self.limits.external
        } else {
            self.limits.active
        };
        !self.closing.is_cancelled()
            && request.key.scope == request.origin.history
            && request.origin.validate().is_ok()
            && request.key.owner == request.effect.owner
            && matches!(request.effect.owner, super::EffectOwner::External { .. }) == external
            && request.effect.valid()
            && (self.authorize)(&request.origin, &request.effect, ExecutionAction::Admit)
            && self
                .records
                .records
                .values()
                .filter(|record| pending(record.status) && record.external.is_some() == external)
                .count()
                < capacity
    }

    fn admission(&self, key: &AdmissionKey) -> Option<&Record> {
        self.records
            .records
            .values()
            .find(|record| &record.key == key)
            .map(Arc::as_ref)
    }

    async fn insert(&mut self, record: Record) -> Result<(), SafeFailure> {
        let mut updated = self.records.clone();
        updated
            .records
            .insert(record.execution.clone(), Arc::new(record));
        self.reap(&mut updated);
        self.publish(updated).await
    }
}

fn pending(status: ExecutionStatus) -> bool {
    matches!(status, ExecutionStatus::Queued | ExecutionStatus::Running)
}

fn unavailable() -> SafeFailure {
    failure(
        owlagent_core::ErrorKind::ToolOrExecution,
        "local_execution_unavailable",
        "The requested execution is unavailable.",
    )
}

impl ToolExecutionRuntime for LocalToolExecutionRuntime {
    fn supports_external(&self) -> bool {
        true
    }

    fn admit_external<'a>(
        &'a self,
        request: &'a ExternalAdmission,
    ) -> BoxFuture<'a, AdmissionStatus> {
        Box::pin(async move {
            let request = request.clone();
            self.call(move |actor| {
                Box::pin(async move {
                    let admission = &request.admission;
                    if let Some(record) = actor.admission(&admission.key) {
                        return if record.matches(admission)
                            && record.allows(
                                &admission.origin,
                                &*actor.authorize,
                                ExecutionAction::Reconcile,
                            )
                            && record.external.as_ref().is_some_and(|record| {
                                record.expires_at == request.expires_at
                                    && record.version == request.contract.version
                                    && record.max_result_bytes == request.max_result_bytes
                            }) {
                            AdmissionStatus::Accepted(record.execution.clone())
                        } else {
                            AdmissionStatus::Unknown
                        };
                    }
                    if actor.refresh().await.is_err()
                        || !actor.authorize_admit(admission, true)
                        || OffsetDateTime::now_utc() >= request.expires_at
                    {
                        return AdmissionStatus::Refused;
                    }
                    let record = Record::new(
                        admission,
                        Some(External {
                            expires_at: request.expires_at,
                            version: request.contract.version.clone(),
                            max_result_bytes: request.max_result_bytes,
                        }),
                    );
                    let execution = record.execution.clone();
                    if actor.insert(record).await.is_err() {
                        return AdmissionStatus::Refused;
                    }
                    actor
                        .external_contracts
                        .insert(execution.clone(), request.contract);
                    AdmissionStatus::Accepted(execution)
                })
            })
            .await
            .unwrap_or(AdmissionStatus::Unknown)
        })
    }

    fn reconcile_external<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        Box::pin(self.reconcile_kind(caller, admission, true))
    }

    fn admit<'a>(
        &'a self,
        admission: &'a AdmissionRequest,
        invocation: OwnedInvocation,
    ) -> BoxFuture<'a, AdmissionDecision> {
        Box::pin(async move {
            let Ok(permit) = self.commands.reserve().await else {
                return AdmissionDecision::Refused(invocation);
            };
            let runtime = self.clone();
            let admission = admission.clone();
            let (send, receive) = oneshot::channel();
            permit.send(Box::new(move |actor| {
                Box::pin(async move {
                    if actor.admission(&admission.key).is_some() {
                        // The original may already have dispatched; reconcile its record.
                        let _ = send.send(AdmissionDecision::Uncertain);
                        return;
                    }
                    if actor.refresh().await.is_err() || !actor.authorize_admit(&admission, false) {
                        let _ = send.send(AdmissionDecision::Refused(invocation));
                        return;
                    }
                    let record = Record::new(&admission, None);
                    let execution = record.execution.clone();
                    let cancel = actor.closing.child_token();
                    actor.changed.send_modify(|ids| ids.push(execution.clone()));
                    if actor.insert(record).await.is_err() {
                        actor
                            .changed
                            .send_modify(|ids| ids.retain(|id| id != &execution));
                        let _ = send.send(AdmissionDecision::Refused(invocation));
                        return;
                    }
                    let deadline = Instant::now() + actor.limits.lease_duration;
                    let current = Arc::new(AtomicBool::new(true));
                    let lease = Arc::new(ExecutionLease::new(
                        execution.clone(),
                        cancel.clone(),
                        Some(deadline),
                        {
                            let current = current.clone();
                            move || current.load(Ordering::Acquire)
                        },
                    ));
                    actor.owners.insert(
                        execution.clone(),
                        Owner {
                            cancel: cancel.clone(),
                            current,
                        },
                    );
                    tokio::spawn(run_owned(
                        runtime,
                        execution.clone(),
                        invocation,
                        lease,
                        cancel,
                        deadline,
                    ));
                    let _ = send.send(AdmissionDecision::Accepted(execution));
                })
            }));
            receive.await.unwrap_or(AdmissionDecision::Uncertain)
        })
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        Box::pin(self.reconcile_kind(caller, admission, false))
    }

    fn inspect<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            self.observe(control, ExecutionAction::Inspect)
                .await
                .map(|(status, _)| status)
        })
    }

    fn wait<'a>(
        &'a self,
        control: &'a ExecutionControl,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            let mut changes = self.changed.clone();
            let mut last = None;
            loop {
                let (status, expiry) = match tokio::time::timeout_at(
                    deadline.into(),
                    self.observe(control, ExecutionAction::Wait),
                )
                .await
                {
                    Ok(observed) => observed?,
                    Err(_) => return last.ok_or_else(unavailable),
                };
                last = Some(status);
                let now = Instant::now();
                if !pending(status) || now >= deadline {
                    return Ok(status);
                }
                let when = expiry
                    .and_then(|expiry| Duration::try_from(expiry - OffsetDateTime::now_utc()).ok())
                    .and_then(|after| now.checked_add(after))
                    .unwrap_or(deadline)
                    .min(deadline);
                let _ = tokio::time::timeout_at(when.into(), changes.changed()).await;
            }
        })
    }

    fn result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<RetainedResult, SafeFailure>> {
        Box::pin(async move {
            let control = control.clone();
            self.call(move |actor| {
                Box::pin(async move {
                    actor.refresh().await?;
                    let record = actor.get(&control, ExecutionAction::Result)?;
                    Ok(if let Some(reply) = &record.reply {
                        RetainedResult::Ready(reply.clone())
                    } else if pending(record.status) {
                        RetainedResult::Pending(record.status)
                    } else if record.status == ExecutionStatus::Expired {
                        RetainedResult::Expired
                    } else {
                        RetainedResult::Lost
                    })
                })
            })
            .await?
        })
    }

    fn cancel<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            let control = control.clone();
            self.call(move |actor| {
                Box::pin(async move {
                    actor.refresh().await?;
                    let record = actor.get(&control, ExecutionAction::Cancel)?;
                    if !pending(record.status) {
                        return Ok(record.status);
                    }
                    if record.external.is_some() {
                        actor
                            .finish(&control.execution, ExecutionStatus::Cancelled, None)
                            .await?;
                        return Ok(ExecutionStatus::Cancelled);
                    }
                    if let Some(owner) = actor.owners.get(&control.execution) {
                        owner.cancel.cancel();
                    }
                    Ok(record.status)
                })
            })
            .await?
        })
    }

    fn release_or_result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<Foreground, SafeFailure>> {
        Box::pin(async move {
            let control = control.clone();
            self.call(move |actor| {
                Box::pin(async move {
                    actor.refresh().await?;
                    let record = actor.get(&control, ExecutionAction::Release)?;
                    if let Some(release) = &record.release {
                        return Ok(record.foreground(release));
                    }
                    let release = if record.reply.is_some() {
                        Release::Ready
                    } else if pending(record.status) {
                        Release::Receipt(record.status)
                    } else {
                        Release::Unavailable(record.status)
                    };
                    let result = record.foreground(&release);
                    let mut updated = actor.records.clone();
                    Record::edit(
                        updated
                            .records
                            .get_mut(&control.execution)
                            .expect("authorized record"),
                    )
                    .release = Some(release);
                    actor.publish(updated).await?;
                    Ok(result)
                })
            })
            .await?
        })
    }

    fn acknowledge_delivery(&self, execution_id: &str) -> BoxFuture<'_, Result<(), SafeFailure>> {
        let id = ExecutionId::new(execution_id);
        Box::pin(async move {
            self.call(move |actor| {
                Box::pin(async move {
                    let record = actor.records.records.get(&id).ok_or_else(unavailable)?;
                    if record.delivery_acknowledged {
                        return Ok(());
                    }
                    if record.reply.is_none() {
                        return Err(unavailable());
                    }
                    let mut updated = actor.records.clone();
                    Record::edit(updated.records.get_mut(&id).expect("known record"))
                        .delivery_acknowledged = true;
                    actor.publish(updated).await
                })
            })
            .await?
        })
    }

    fn close(&self, deadline: Instant) -> BoxFuture<'_, CloseStatus> {
        Box::pin(async move {
            self.closing.cancel();
            if self.stopped.is_cancelled() {
                return CloseStatus::Closed;
            }
            let drain = async {
                let mut updates = self.changed.clone();
                loop {
                    // The queued barrier also waits for an in-flight admission save.
                    let idle = self
                        .call(|actor| Box::pin(async { actor.owners.is_empty() }))
                        .await?;
                    if idle {
                        return Ok::<_, SafeFailure>(CloseStatus::Closed);
                    }
                    updates.changed().await.map_err(|_| unavailable())?;
                }
            };
            if let Ok(Ok(status)) = tokio::time::timeout_at(deadline.into(), drain).await {
                status
            } else {
                CloseStatus::Draining(self.changed.borrow().clone())
            }
        })
    }
}

impl LocalToolExecutionRuntime {
    async fn observe(
        &self,
        control: &ExecutionControl,
        action: ExecutionAction,
    ) -> Result<(ExecutionStatus, Option<OffsetDateTime>), SafeFailure> {
        let control = control.clone();
        self.call(move |actor| {
            Box::pin(async move {
                actor.refresh().await?;
                let record = actor.get(&control, action)?;
                Ok((
                    record.status,
                    record.external.as_ref().map(|external| external.expires_at),
                ))
            })
        })
        .await?
    }

    async fn reconcile_kind(
        &self,
        caller: &RunIdentity,
        admission: &AdmissionRequest,
        external: bool,
    ) -> Result<AdmissionStatus, SafeFailure> {
        let (caller, admission) = (caller.clone(), admission.clone());
        self.call(move |actor| {
            Box::pin(async move {
                if caller.history != admission.key.scope
                    || caller.principal != admission.origin.principal
                    || !(actor.authorize)(&caller, &admission.effect, ExecutionAction::Reconcile)
                {
                    return Err(unavailable());
                }
                Ok(match actor.admission(&admission.key) {
                    Some(record)
                        if record.matches(&admission) && record.external.is_some() == external =>
                    {
                        AdmissionStatus::Accepted(record.execution.clone())
                    }
                    // An absent record may have been evicted. Never use absence to authorize a replay.
                    None | Some(_) => AdmissionStatus::Unknown,
                })
            })
        })
        .await?
    }
}

async fn run_owned(
    runtime: LocalToolExecutionRuntime,
    execution: ExecutionId,
    invocation: OwnedInvocation,
    lease: Arc<ExecutionLease>,
    cancel: CancellationToken,
    deadline: Instant,
) {
    let task = AssertUnwindSafe(async move { invocation.execute(lease).await }).catch_unwind();
    tokio::pin!(task);
    let result = tokio::select! {
        result = &mut task => result,
        () = tokio::time::sleep_until(deadline.into()) => {
            cancel.cancel();
            task.await
        }
    };
    let _ = runtime
        .call(move |actor| {
            Box::pin(async move {
                let stopped = cancel.is_cancelled();
                let (status, reply) = match result {
                    Ok(evidence) => {
                        let status = match evidence.disposition {
                            EffectDisposition::Terminal {
                                outcome: TerminalEffectOutcome::Succeeded,
                            } => ExecutionStatus::Succeeded,
                            EffectDisposition::Terminal {
                                outcome: TerminalEffectOutcome::Cancelled,
                            } => ExecutionStatus::Cancelled,
                            EffectDisposition::NotDispatched if stopped => {
                                ExecutionStatus::Cancelled
                            }
                            EffectDisposition::NotDispatched
                            | EffectDisposition::Terminal { .. } => ExecutionStatus::Failed,
                            _ => ExecutionStatus::Lost,
                        };
                        (status, evidence.reply)
                    }
                    Err(_) => (ExecutionStatus::Lost, None),
                };
                if actor.finish(&execution, status, reply).await.is_err() {
                    // The worker is gone. Keep the admitted key fenced, including after restart.
                    if let Some(record) = actor.records.records.get_mut(&execution) {
                        Record::edit(record).finish(ExecutionStatus::Lost, None);
                    }
                }
                actor.owners.remove(&execution);
                actor
                    .changed
                    .send_replace(actor.owners.keys().cloned().collect());
            })
        })
        .await;
}

#[cfg(test)]
mod tests;
