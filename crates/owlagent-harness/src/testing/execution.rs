use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    CallReply, EffectDisposition, ErrorKind, ExecutionId, HistoryScope, ModelResponse, OperationId,
    SafeFailure, ThreadId,
};
use owlagent_model::CancellationToken;
use tokio::sync::{Notify, watch};

use crate::{
    checkpoint::EffectFrontier,
    failure,
    run::{
        RunBindings, RunIdentity,
        execution::{EffectSupervision, PreparedBatch, PreparedInvocation},
    },
    tools::{
        AdmissionDecision, AdmissionKey, AdmissionRequest, AdmissionStatus, CloseStatus,
        EffectEvidence, EffectGate, EffectIntent, EffectPermit, EffectTarget, ExecutionControl,
        ExecutionLease, ExecutionStatus, ExternalAdmission, ExternalResult, Foreground,
        GateDecision, OrderingPolicy, OwnedInvocation, ReleaseReceipt, RetainedResult,
        ThreadOrdering, ToolExecutionRuntime,
    },
};

/// Implements the runtime record's non-awaiting ready/release transition. The Host owns the
/// enclosing record and must serialize calls and check the lease before publishing completion.
#[derive(Default)]
struct ForegroundRecord {
    receipt: Option<ReleaseReceipt>,
    ready: Option<Arc<CallReply>>,
}

impl ForegroundRecord {
    fn complete(&mut self, reply: Arc<CallReply>) {
        self.ready.get_or_insert(reply);
    }

    fn ready(&self) -> Option<Arc<CallReply>> {
        self.ready.clone()
    }

    fn release(&mut self, execution: &ExecutionId, status: ExecutionStatus) -> Foreground {
        if let Some(receipt) = &self.receipt {
            return Foreground::Released(receipt.clone());
        }
        if let Some(reply) = &self.ready {
            return Foreground::Ready(reply.clone());
        }
        if !matches!(status, ExecutionStatus::Queued | ExecutionStatus::Running) {
            return Foreground::Unavailable(status);
        }
        let receipt = ReleaseReceipt {
            execution: execution.clone(),
            status_at_release: status,
        };
        self.receipt = Some(receipt.clone());
        Foreground::Released(receipt)
    }
}

/// An already prepared fixture target. This does not expose a model tool surface.
pub struct TestInvocation(PreparedInvocation);

impl TestInvocation {
    #[must_use]
    pub fn new(
        effect: EffectFrontier,
        ordering: OrderingPolicy,
        dispatch: impl FnOnce(
            Arc<EffectFrontier>,
            CancellationToken,
        ) -> BoxFuture<'static, EffectEvidence>
        + Send
        + 'static,
        cleanup: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) -> Self {
        Self(PreparedInvocation {
            supervision: EffectSupervision::Ordinary,
            #[cfg(feature = "browser")]
            browser_wait: None,
            effect,
            ordering,
            transferable: false,
            wait_mode: crate::run::execution::WaitMode::Owner,
            release_at: None,
            enclosing: None,
            materialize: Box::new(move || {
                Box::pin(async move {
                    let dispatch: super::super::run::execution::Dispatch =
                        Box::new(move |context| dispatch(context.effect, context.cancellation));
                    Ok(dispatch)
                })
            }),
            observe_during_cleanup: false,
            #[cfg(feature = "mcp")]
            mcp_release: None,
            cleanup: Box::new(|| {
                Box::pin(async move {
                    cleanup().await;
                    true
                })
            }),
            authorize: Box::new(|| true),
            authorize_objects: None,
        })
    }

    /// Reuse a verified enclosing execution's original lease without another admission.
    #[must_use]
    pub fn nested(mut self, lease: Arc<ExecutionLease>) -> Self {
        if let crate::tools::EffectOwner::Tool { execution, .. } = &mut self.0.effect.owner {
            *execution = lease.execution().cloned();
        }
        self.0.enclosing = Some(lease);
        self
    }

    /// Let the bound runtime take the invocation and release its foreground wait at this time.
    #[must_use]
    pub const fn retain(mut self, release_at: Instant) -> Self {
        self.0.transferable = true;
        self.0.release_at = Some(release_at);
        self
    }

    /// Require the foreground owner to wait for durable MCP supervision before releasing.
    #[cfg(feature = "mcp")]
    #[must_use]
    pub fn with_mcp_readiness(mut self, readiness: watch::Receiver<bool>) -> Self {
        self.0.supervision = EffectSupervision::Mcp;
        self.0.mcp_release = Some(readiness);
        self
    }
}

/// Attach a prepared, possibly non-tool batch to the normal lazy Run driver.
#[must_use]
pub fn prepared_execution(
    mut bindings: RunBindings<'_>,
    response: Option<ModelResponse>,
    invocations: Vec<TestInvocation>,
) -> RunBindings<'_> {
    bindings.prepared_fixture = Some(PreparedBatch {
        response,
        invocations: invocations.into_iter().map(|fixture| fixture.0).collect(),
    });
    bindings
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateFault {
    Refuse,
    LoseAcknowledgement,
    ExpiredPermit,
    #[cfg(test)]
    ShortPermit,
    PauseBeforeClaim,
    Pause,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmitFault {
    Refuse,
    LoseAcknowledgement,
    Unresolved,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionEvent {
    Gate(OperationId),
    Record(OperationId),
    GateReconcile(OperationId),
    Admit,
    AdmitReconcile,
    AdmitExternal,
    ReconcileExternal,
    Complete(ExecutionId),
    ReleaseAttempt,
    Cancel(ExecutionId),
    Close,
}

#[derive(Default)]
struct GateState {
    fault: Option<GateFault>,
    cancel_on_permit: Option<CancellationToken>,
    claims: BTreeMap<(HistoryScope, EffectTarget, OperationId), GateClaim>,
}

struct GateClaim {
    intent: EffectIntent,
    evidence: EffectEvidence,
}

struct RuntimeEntry {
    admission: AdmissionRequest,
    execution: ExecutionId,
    cancellation: CancellationToken,
    cancelled: bool,
    lease: Arc<AtomicBool>,
    owner_lease: Option<Arc<ExecutionLease>>,
    external: Option<ExternalAdmission>,
    status: ExecutionStatus,
    foreground: ForegroundRecord,
}

#[derive(Default)]
struct RuntimeState {
    records: BTreeMap<AdmissionKey, RuntimeEntry>,
    fault: Option<AdmitFault>,
    unavailable_result: Option<bool>,
    unavailable_wait: Option<bool>,
    conceal_admission: bool,
    closed: bool,
}

/// Process-local conformance Host with controllable acknowledgement and lease failures.
#[derive(Clone)]
pub struct TestExecution {
    gates: Arc<Mutex<GateState>>,
    runtime: Arc<Mutex<RuntimeState>>,
    ordering: Arc<Mutex<BTreeMap<ThreadId, Arc<ThreadOrdering>>>>,
    events: Arc<Mutex<Vec<ExecutionEvent>>>,
    changed: watch::Sender<()>,
    gate_paused: Arc<Notify>,
    gate_resume: Arc<Notify>,
}

impl Default for TestExecution {
    fn default() -> Self {
        Self {
            gates: Arc::default(),
            runtime: Arc::default(),
            ordering: Arc::default(),
            events: Arc::default(),
            changed: watch::channel(()).0,
            gate_paused: Arc::default(),
            gate_resume: Arc::default(),
        }
    }
}

impl TestExecution {
    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    #[must_use]
    pub fn ordering(&self, thread: &ThreadId) -> Arc<ThreadOrdering> {
        self.ordering
            .lock()
            .expect("test threads")
            .entry(thread.clone())
            .or_insert_with(|| Arc::new(ThreadOrdering::new(thread.clone(), Arc::new(|_, _| true))))
            .clone()
    }

    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn fault_gate(&self, fault: GateFault) {
        self.gates.lock().expect("test gate").fault = Some(fault);
    }

    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn fault_admit(&self, fault: AdmitFault) {
        self.runtime.lock().expect("test runtime").fault = Some(fault);
    }

    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn reveal_admissions(&self) {
        self.runtime.lock().expect("test runtime").conceal_admission = false;
    }

    /// Cancel in the same poll that issues the next valid permit.
    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn cancel_on_permit(&self, token: CancellationToken) {
        self.gates.lock().expect("test gate").cancel_on_permit = Some(token);
    }

    /// Make the next retained result lookup unknown or stall it until the caller stops observing.
    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn miss_next_result(&self, stall: bool) {
        self.runtime
            .lock()
            .expect("test runtime")
            .unavailable_result = Some(stall);
    }

    /// Make the next managed foreground wait fail immediately or once it observes terminal status.
    ///
    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn fault_wait(&self, after_terminal: bool) {
        self.runtime.lock().expect("test runtime").unavailable_wait = Some(after_terminal);
    }

    pub async fn wait_for_gate(&self) {
        self.gate_paused.notified().await;
    }
    pub fn resume_gate(&self) {
        self.gate_resume.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn gate_records(&self) -> Vec<(EffectIntent, EffectEvidence)> {
        self.gates
            .lock()
            .expect("test gate")
            .claims
            .values()
            .map(|claim| (claim.intent.clone(), claim.evidence.clone()))
            .collect()
    }

    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    #[must_use]
    pub fn events(&self) -> Vec<ExecutionEvent> {
        self.events.lock().expect("test events").clone()
    }

    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn lose_leases(&self) {
        for entry in self.runtime.lock().expect("test runtime").records.values() {
            entry.lease.store(false, Ordering::Release);
        }
    }

    /// Lose supervision while the original scope may still have crossed its send boundary.
    ///
    /// # Panics
    /// If an earlier panic poisoned the fixture records.
    pub fn lose_supervision(&self) {
        for entry in self
            .runtime
            .lock()
            .expect("test runtime")
            .records
            .values_mut()
        {
            if entry.external.is_none() && pending(entry.status) {
                entry.lease.store(false, Ordering::Release);
                entry.status = ExecutionStatus::Lost;
            }
        }
        self.changed.send_replace(());
    }

    /// Get the fixture's exact enclosing lease for a prepared nested target.
    ///
    /// # Errors
    /// If the caller cannot control the original execution.
    pub fn original_lease(
        &self,
        control: &ExecutionControl,
    ) -> Result<Arc<ExecutionLease>, SafeFailure> {
        self.control(control, |entry| entry.owner_lease.clone())?
            .ok_or_else(test_conflict)
    }

    /// Submit an answer to the original external execution. Answer and cancel share this
    /// record's single terminal transition; reading a terminal result does not consume it.
    ///
    /// # Errors
    /// Rejects invalid answers and callers without access to the original external record.
    pub fn answer_external(
        &self,
        control: &ExecutionControl,
        result: ExternalResult,
    ) -> Result<ExecutionStatus, SafeFailure> {
        let result = self
            .control(control, |entry| entry.external.clone())?
            .ok_or_else(test_conflict)?
            .result(result, |attachment| {
                !matches!(attachment, owlagent_core::Content::Object { .. })
            })?;
        self.control(control, |entry| {
            if pending(entry.status) {
                entry.status = if matches!(result, CallReply::Return(ref reply) if matches!(reply.disposition, owlagent_core::CallDisposition::Failed(_))) {
                    ExecutionStatus::Failed
                } else { ExecutionStatus::Succeeded };
                entry.foreground.complete(Arc::new(result));
                self.event(ExecutionEvent::Complete(entry.execution.clone()));
                self.changed.send_replace(());
            }
            entry.status
        })
    }

    fn event(&self, event: ExecutionEvent) {
        self.events.lock().expect("test events").push(event);
    }

    pub(crate) fn attach<'a>(
        self: &Arc<Self>,
        bindings: RunBindings<'a>,
        retained: bool,
    ) -> RunBindings<'a> {
        let ordering = self.ordering(&bindings.identity.history.thread_id);
        let bindings = bindings
            .with_thread_ordering(ordering)
            .with_effect_gate(self.clone());
        if retained {
            bindings.with_tool_execution_runtime(self.clone())
        } else {
            bindings
        }
    }
}

impl EffectGate for TestExecution {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            let key = gate_key(intent);
            self.event(ExecutionEvent::Gate(intent.effect.operation.clone()));
            let pause_before_claim = {
                let mut gate = self.gates.lock().expect("test gate");
                if gate.fault == Some(GateFault::PauseBeforeClaim) {
                    gate.fault.take();
                    true
                } else {
                    false
                }
            };
            if pause_before_claim {
                self.gate_paused.notify_one();
                self.gate_resume.notified().await;
            }
            let (fault, cancel) = {
                let mut gate = self.gates.lock().expect("test gate");
                if let Some(claim) = gate.claims.get(&key) {
                    if claim.intent.effect != intent.effect {
                        return Err(test_conflict());
                    }
                    return Ok(GateDecision::Existing(claim.evidence.clone()));
                }
                let fault = gate.fault.take();
                let refused = fault == Some(GateFault::Refuse);
                gate.claims.insert(
                    key,
                    GateClaim {
                        intent: intent.clone(),
                        evidence: EffectEvidence::operation(if refused {
                            EffectDisposition::NotDispatched
                        } else {
                            EffectDisposition::UnknownEffect
                        }),
                    },
                );
                (fault, gate.cancel_on_permit.take())
            };
            match fault {
                Some(GateFault::Refuse) => return Ok(GateDecision::Refused),
                Some(GateFault::LoseAcknowledgement) => return Ok(GateDecision::Unknown),
                Some(GateFault::Pause) => {
                    self.gate_paused.notify_one();
                    self.gate_resume.notified().await;
                }
                _ => (),
            }
            let now = tokio::time::Instant::now().into_std();
            let expires = match fault {
                Some(GateFault::ExpiredPermit) => now,
                #[cfg(test)]
                Some(GateFault::ShortPermit) => now + Duration::from_millis(250),
                _ => now + Duration::from_secs(30),
            };
            if let Some(token) = cancel {
                token.cancel();
            }
            Ok(GateDecision::Permit(EffectPermit::issue(
                intent.clone(),
                expires,
                || true,
            )))
        })
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.event(ExecutionEvent::Record(intent.effect.operation.clone()));
            let mut gate = self.gates.lock().expect("test gate");
            let claim = gate
                .claims
                .get_mut(&gate_key(intent))
                .ok_or_else(test_conflict)?;
            if claim.intent != *intent {
                return Err(test_conflict());
            }
            if let Some(id) = intent.effect.owner.execution() {
                let runtime = self.runtime.lock().expect("test runtime");
                if runtime
                    .records
                    .values()
                    .find(|record| &record.execution == id)
                    .is_none_or(|entry| !entry.lease.load(Ordering::Acquire))
                {
                    return Err(test_conflict());
                }
            }
            claim.evidence = evidence;
            Ok(())
        })
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        Box::pin(async move {
            if caller.history != intent.run.history {
                return Err(test_conflict());
            }
            self.event(ExecutionEvent::GateReconcile(
                intent.effect.operation.clone(),
            ));
            match self
                .gates
                .lock()
                .expect("test gate")
                .claims
                .get(&gate_key(intent))
            {
                Some(claim) if claim.intent == *intent => Ok(claim.evidence.clone()),
                Some(_) => Err(test_conflict()),
                // This fixture has its original complete in-memory gate records.
                None => Ok(EffectEvidence::operation(EffectDisposition::NotDispatched)),
            }
        })
    }
}

impl ToolExecutionRuntime for TestExecution {
    fn supports_external(&self) -> bool {
        true
    }

    fn admit_external<'a>(
        &'a self,
        request: &'a ExternalAdmission,
    ) -> BoxFuture<'a, AdmissionStatus> {
        Box::pin(async move {
            self.event(ExecutionEvent::AdmitExternal);
            let admission = &request.admission;
            let mut runtime = self.runtime.lock().expect("test runtime");
            if let Some(record) = runtime.records.get(&admission.key) {
                return if record.external.is_some() && record.admission == *admission {
                    AdmissionStatus::Accepted(record.execution.clone())
                } else {
                    AdmissionStatus::Unknown
                };
            }
            let fault = runtime.fault.take();
            if runtime.closed
                || fault == Some(AdmitFault::Refuse)
                || time::OffsetDateTime::now_utc() >= request.expires_at
            {
                return AdmissionStatus::Refused;
            }
            let execution = ExecutionId::new(format!("exec-{}", uuid::Uuid::new_v4()));
            let mut foreground = ForegroundRecord::default();
            foreground.release(&execution, ExecutionStatus::Queued);
            runtime.records.insert(
                admission.key.clone(),
                RuntimeEntry {
                    admission: admission.clone(),
                    execution: execution.clone(),
                    cancelled: false,
                    cancellation: CancellationToken::new(),
                    lease: Arc::new(AtomicBool::new(false)),
                    owner_lease: None,
                    external: Some(request.clone()),
                    status: ExecutionStatus::Queued,
                    foreground,
                },
            );
            runtime.conceal_admission |= fault == Some(AdmitFault::Unresolved);
            self.changed.send_replace(());
            if fault.is_some() {
                AdmissionStatus::Unknown
            } else {
                AdmissionStatus::Accepted(execution)
            }
        })
    }

    fn reconcile_external<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        self.event(ExecutionEvent::ReconcileExternal);
        ToolExecutionRuntime::reconcile(self, caller, admission)
    }

    fn admit<'a>(
        &'a self,
        admission: &'a AdmissionRequest,
        invocation: OwnedInvocation,
    ) -> BoxFuture<'a, AdmissionDecision> {
        Box::pin(async move {
            self.event(ExecutionEvent::Admit);
            let (execution, fault, lease) = {
                let mut runtime = self.runtime.lock().expect("test runtime");
                let fault = runtime.fault.take();
                if runtime.closed
                    || fault == Some(AdmitFault::Refuse)
                    || runtime.records.contains_key(&admission.key)
                {
                    return AdmissionDecision::Refused(invocation);
                }
                let execution = ExecutionId::new(format!("exec-{}", uuid::Uuid::new_v4()));
                let cancellation = CancellationToken::new();
                let live = Arc::new(AtomicBool::new(true));
                let lease = Arc::new(ExecutionLease::new(
                    execution.clone(),
                    cancellation.clone(),
                    None,
                    {
                        let live = live.clone();
                        move || live.load(Ordering::Acquire)
                    },
                ));
                runtime.records.insert(
                    admission.key.clone(),
                    RuntimeEntry {
                        admission: admission.clone(),
                        execution: execution.clone(),
                        cancellation,
                        cancelled: false,
                        lease: live,
                        owner_lease: Some(lease.clone()),
                        external: None,
                        status: ExecutionStatus::Queued,
                        foreground: ForegroundRecord::default(),
                    },
                );
                runtime.conceal_admission |= fault == Some(AdmitFault::Unresolved);
                (execution, fault, lease)
            };
            let host = self.clone();
            let key = admission.key.clone();
            tokio::spawn(async move {
                host.runtime
                    .lock()
                    .expect("test runtime")
                    .records
                    .get_mut(&key)
                    .expect("accepted")
                    .status = ExecutionStatus::Running;
                let evidence = invocation.execute(lease).await;
                {
                    let mut runtime = host.runtime.lock().expect("test runtime");
                    let entry = runtime.records.get_mut(&key).expect("accepted");
                    entry.status = if entry.lease.load(Ordering::Acquire) {
                        if let Some(reply) = evidence.reply {
                            entry.foreground.complete(reply);
                        }
                        match evidence.disposition {
                            EffectDisposition::Terminal {
                                outcome: owlagent_core::TerminalEffectOutcome::Succeeded,
                            } => ExecutionStatus::Succeeded,
                            EffectDisposition::Terminal {
                                outcome: owlagent_core::TerminalEffectOutcome::Cancelled,
                            } => ExecutionStatus::Cancelled,
                            EffectDisposition::NotDispatched if entry.cancelled => {
                                ExecutionStatus::Cancelled
                            }
                            EffectDisposition::Terminal { .. }
                            | EffectDisposition::NotDispatched => ExecutionStatus::Failed,
                            _ => ExecutionStatus::Lost,
                        }
                    } else {
                        ExecutionStatus::Lost
                    };
                    host.event(ExecutionEvent::Complete(entry.execution.clone()));
                }
                host.changed.send_replace(());
            });
            if fault.is_some() {
                AdmissionDecision::Uncertain
            } else {
                AdmissionDecision::Accepted(execution)
            }
        })
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        Box::pin(async move {
            self.event(ExecutionEvent::AdmitReconcile);
            let runtime = self.runtime.lock().expect("test runtime");
            if caller.history != admission.key.scope {
                return Err(test_conflict());
            }
            if runtime.conceal_admission {
                return Ok(AdmissionStatus::Unknown);
            }
            match runtime.records.get(&admission.key) {
                Some(entry) if entry.admission.effect == admission.effect => {
                    Ok(AdmissionStatus::Accepted(entry.execution.clone()))
                }
                Some(_) => Err(test_conflict()),
                None => Ok(AdmissionStatus::Refused),
            }
        })
    }

    fn inspect<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move { self.control(control, |entry| entry.status) })
    }

    fn wait<'a>(
        &'a self,
        control: &'a ExecutionControl,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            let fault = self
                .runtime
                .lock()
                .expect("test runtime")
                .unavailable_wait
                .take();
            if fault == Some(false) {
                return Err(test_conflict());
            }
            let mut changed = self.changed.subscribe();
            loop {
                let status = self.inspect(control).await?;
                if !pending(status) {
                    return if fault == Some(true) {
                        Err(test_conflict())
                    } else {
                        Ok(status)
                    };
                }
                if tokio::time::timeout_at(deadline.into(), changed.changed())
                    .await
                    .is_err()
                {
                    return self.inspect(control).await;
                }
            }
        })
    }

    fn result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<RetainedResult, SafeFailure>> {
        Box::pin(async move {
            let fault = self
                .runtime
                .lock()
                .expect("test runtime")
                .unavailable_result
                .take();
            match fault {
                Some(true) => return std::future::pending().await,
                Some(false) => return Ok(RetainedResult::Unknown),
                None => (),
            }
            self.control(control, |entry| {
                if let Some(reply) = entry.foreground.ready() {
                    return RetainedResult::Ready(reply);
                }
                match entry.status {
                    ExecutionStatus::Queued | ExecutionStatus::Running => {
                        RetainedResult::Pending(entry.status)
                    }
                    ExecutionStatus::Expired => RetainedResult::Expired,
                    ExecutionStatus::Unknown => RetainedResult::Unknown,
                    _ => RetainedResult::Lost,
                }
            })
        })
    }

    fn cancel<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            self.control(control, |entry| {
                self.signal(entry);
                entry.status
            })
        })
    }

    fn release_or_result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<Foreground, SafeFailure>> {
        Box::pin(async move {
            self.event(ExecutionEvent::ReleaseAttempt);
            self.control(control, |entry| {
                entry.foreground.release(&entry.execution, entry.status)
            })
        })
    }

    fn close(&self, deadline: Instant) -> BoxFuture<'_, CloseStatus> {
        Box::pin(async move {
            let mut changed = self.changed.subscribe();
            loop {
                let draining = {
                    let mut runtime = self.runtime.lock().expect("test runtime");
                    if !runtime.closed {
                        runtime.closed = true;
                        self.event(ExecutionEvent::Close);
                        for entry in runtime
                            .records
                            .values_mut()
                            .filter(|entry| entry.external.is_none())
                        {
                            self.signal(entry);
                        }
                    }
                    runtime
                        .records
                        .values()
                        .filter(|entry| entry.external.is_none() && pending(entry.status))
                        .map(|entry| entry.execution.clone())
                        .collect::<Vec<_>>()
                };
                if draining.is_empty() {
                    return CloseStatus::Closed;
                }
                if tokio::time::timeout_at(deadline.into(), changed.changed())
                    .await
                    .is_err()
                {
                    return CloseStatus::Draining(draining);
                }
            }
        })
    }
}

impl TestExecution {
    fn control<T>(
        &self,
        control: &ExecutionControl,
        f: impl FnOnce(&mut RuntimeEntry) -> T,
    ) -> Result<T, SafeFailure> {
        let mut runtime = self.runtime.lock().expect("test runtime");
        let entry = runtime
            .records
            .values_mut()
            .find(|entry| {
                entry.execution == control.execution
                    && entry.admission.key.scope == control.caller.history
                    && entry.admission.origin.principal == control.caller.principal
            })
            .ok_or_else(test_conflict)?;
        if pending(entry.status)
            && entry
                .external
                .as_ref()
                .is_some_and(|external| time::OffsetDateTime::now_utc() >= external.expires_at)
        {
            entry.status = ExecutionStatus::Expired;
            self.changed.send_replace(());
        }
        Ok(f(entry))
    }

    fn signal(&self, entry: &mut RuntimeEntry) {
        if pending(entry.status) && !entry.cancelled {
            entry.cancelled = true;
            self.event(ExecutionEvent::Cancel(entry.execution.clone()));
            if entry.external.is_some() {
                entry.status = ExecutionStatus::Cancelled;
                self.changed.send_replace(());
            } else {
                entry.cancellation.cancel();
            }
        }
    }
}

fn pending(status: ExecutionStatus) -> bool {
    matches!(status, ExecutionStatus::Queued | ExecutionStatus::Running)
}

fn gate_key(intent: &EffectIntent) -> (HistoryScope, EffectTarget, OperationId) {
    (
        intent.run.history.clone(),
        intent.effect.target.clone(),
        intent.effect.operation.clone(),
    )
}

fn test_conflict() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "test_execution_conflict",
        "The test Host could not verify the execution correlation.",
    )
}
