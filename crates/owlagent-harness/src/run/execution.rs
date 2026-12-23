use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::{
    CallBatch, CallDisposition, CallKey, CallReply, CallSlotKind, EffectDisposition, ErrorKind,
    FrontierEvidence, Message, ModelRequest, ModelResponse, OperationId, RequestPart, SafeFailure,
    ToolReturnPart, UnansweredCall,
};
use owlagent_model::{CancellationToken, ModelFuture};
use tokio::sync::oneshot;

use super::{
    EnteredRun, RunAuthority, RunIdentity, RunUse,
    bindings::{LiveRun, check_running, interrupted},
    driver::RunDriver,
};
use crate::{
    checkpoint::{BoundaryKind, EffectFrontier, Frontier, state_failure},
    failure,
    tools::{
        Admission, AdmissionDecision, AdmissionKey, AdmissionStatus, EffectEvidence, EffectGate,
        EffectIntent, EffectOwner, ExecutionControl, ExecutionLease, ExecutionState, Foreground,
        GateDecision, OrderingPolicy, OwnedInvocation, ThreadOrdering,
        ordering::{ExecutionOwner, Reservation, settled},
    },
};

const OWNER_DRAIN: Duration = Duration::from_secs(1);
const OWNER_CONTACT: Duration = Duration::from_secs(5);

pub(crate) type Dispatch = Box<
    dyn FnOnce(Arc<EffectFrontier>, CancellationToken) -> ModelFuture<'static, EffectEvidence>
        + Send,
>;
pub(crate) type Cleanup = Box<dyn FnOnce() -> ModelFuture<'static, ()> + Send>;

/// The already authorized and validated real target. Construction is confined to tool
/// preparation (or the conformance fixture), never a new registry or public dispatch surface.
pub(crate) struct PreparedInvocation {
    pub(crate) effect: EffectFrontier,
    pub(crate) ordering: OrderingPolicy,
    pub(crate) transferable: bool,
    pub(crate) release_at: Option<Instant>,
    pub(crate) enclosing: Option<Arc<ExecutionLease>>,
    pub(crate) dispatch: Dispatch,
    pub(crate) cleanup: Cleanup,
}

pub(crate) struct PreparedBatch {
    pub(crate) response: Option<ModelResponse>,
    pub(crate) invocations: Vec<PreparedInvocation>,
}

struct OperationTask {
    gate: Arc<dyn EffectGate>,
    ordering: Arc<ThreadOrdering>,
    position: u64,
    authority: Arc<RunAuthority>,
    dispatch: Dispatch,
    cleanup: Cleanup,
}

impl RunDriver {
    pub(super) async fn prepared_fixture(
        &mut self,
        run: &mut EnteredRun,
        batch: PreparedBatch,
    ) -> Result<(), SafeFailure> {
        if let Some(response) = batch.response {
            let slots = CallBatch::from_response(self.identity.history.clone(), &response)
                .map_err(|_| state_failure("prepared_history_invalid"))?;
            if slots
                .slots()
                .iter()
                .any(|slot| slot.kind != CallSlotKind::Function)
            {
                return Err(state_failure("prepared_history_invalid"));
            }
            if !slots.slots().is_empty() {
                self.history_evidence = Some(FrontierEvidence::Interrupted {
                    scope: self.identity.history.clone(),
                    response_id: response.id.clone(),
                    completed_replies: Vec::new(),
                    unanswered: slots
                        .slots()
                        .iter()
                        .map(|slot| UnansweredCall {
                            key: slot.key.clone(),
                            effect: None,
                            operations: Vec::new(),
                        })
                        .collect(),
                });
            }
            self.history.messages.push(Message::Response(response));
        }
        let mut pending = batch.invocations.into_iter().peekable();
        while let Some(invocation) = pending.next() {
            let call = invocation.effect.owner.call().cloned();
            let result = Box::pin(self.execute_prepared(run, invocation)).await;
            match result {
                Ok(evidence) => {
                    if let Some(call) = call {
                        let has_followup = pending
                            .peek()
                            .is_some_and(|next| next.effect.owner.call() == Some(&call));
                        let released = evidence.reply.as_deref().is_some_and(|reply| {
                            matches!(
                                reply,
                                CallReply::Return(ToolReturnPart {
                                    disposition: CallDisposition::Retained { .. },
                                    ..
                                })
                            )
                        });
                        if released || !settled(evidence.disposition) {
                            while pending
                                .peek()
                                .is_some_and(|next| next.effect.owner.call() == Some(&call))
                            {
                                drain(pending.next().expect("peeked invocation").cleanup).await;
                            }
                        }
                        if !has_followup || released || !settled(evidence.disposition) {
                            self.resolve_slot(&call, evidence)?;
                        }
                    }
                }
                Err(error) => {
                    for invocation in pending {
                        let _ = tokio::time::timeout(OWNER_DRAIN, (invocation.cleanup)()).await;
                    }
                    return Err(error);
                }
            }
        }
        self.complete_reply_group(run.live());
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep admission, ownership and cut activation in one auditable order"
    )]
    pub(super) fn execute_prepared<'a>(
        &'a mut self,
        run: &'a EnteredRun,
        invocation: PreparedInvocation,
    ) -> impl Future<Output = Result<EffectEvidence, SafeFailure>> + Send + 'a {
        let live = run.live();
        let state = run.state();
        async move {
            let PreparedInvocation {
                effect,
                ordering: policy,
                transferable,
                release_at,
                enclosing,
                dispatch,
                cleanup,
            } = invocation;
            if !self.effect_slot_open(&effect)
                || enclosing.as_ref().and_then(|lease| lease.execution())
                    != effect.owner.execution()
            {
                drain(cleanup).await;
                return Err(state_failure("prepared_history_invalid"));
            }
            let Some(ordering) = live.execution.ordering.clone() else {
                drain(cleanup).await;
                return Err(execution_failure("execution_ordering_required"));
            };
            let mut admission = admission(&live.identity, policy, Arc::new(effect));
            let position = match ordering.reserve(&admission) {
                Err(error) => {
                    drain(cleanup).await;
                    return Err(error);
                }
                Ok(Reservation::Existing(position)) => {
                    drain(cleanup).await;
                    self.note_operation(&admission.effect, None)?;
                    return Ok(previous_evidence(&ordering, position, &admission.effect));
                }
                Ok(Reservation::New(position)) => position,
            };
            let gate = match wait_for_gate_binding(live, &ordering, &admission.effect, position)
                .await
            {
                Ok(gate) => gate,
                Err(error) => {
                    drain(cleanup).await;
                    ordering.record(
                        position,
                        &admission.effect.operation,
                        &EffectEvidence::operation(EffectDisposition::NotDispatched),
                        false,
                    );
                    self.note_operation(&admission.effect, Some(EffectDisposition::NotDispatched))?;
                    return Err(error);
                }
            };
            let (start, activation) = oneshot::channel();
            let task = OperationTask {
                gate,
                ordering: ordering.clone(),
                position,
                authority: live.authority.clone(),
                dispatch,
                cleanup,
            };
            let scope =
                OwnedInvocation::new(move |lease| Box::pin(task.execute(activation, lease)));
            let runtime = live.execution.runtime.as_deref().filter(|_| {
                transferable
                    && release_at.is_some()
                    && policy != OrderingPolicy::Control
                    && matches!(
                        admission.effect.owner,
                        EffectOwner::Tool {
                            execution: None,
                            ..
                        }
                    )
            });
            let owner = select_owner(live, &ordering, position, &admission, scope, runtime).await;
            let evidence = match owner {
                Owner::Refused(scope) => {
                    drop(start);
                    if let Some(scope) = scope {
                        poll_foreground(scope, live, enclosing).await
                    } else {
                        EffectEvidence::operation(EffectDisposition::NotDispatched)
                    }
                }
                Owner::Uncertain => {
                    drop(start);
                    EffectEvidence::operation(EffectDisposition::UnknownEffect)
                }
                owner => {
                    if let Owner::Runtime(control) = &owner
                        && let EffectOwner::Tool { execution, .. } =
                            &mut Arc::make_mut(&mut admission.effect).owner
                    {
                        *execution = Some(control.execution.clone());
                    }
                    let protected = self
                        .activate_effect(live, state, &admission.effect, start)
                        .await;
                    let evidence = match owner {
                        Owner::Run(scope) => poll_foreground(scope, live, enclosing).await,
                        Owner::Runtime(control) => {
                            protected?;
                            return Ok(wait_runtime(
                                runtime.expect("accepted runtime"),
                                live,
                                &ordering,
                                position,
                                &admission.effect,
                                control,
                                release_at.expect("transfer has a foreground wait policy"),
                            )
                            .await);
                        }
                        _ => unreachable!("refusals have no dispatch authority"),
                    };
                    if let Err(error) = protected {
                        ordering.record(position, &admission.effect.operation, &evidence, false);
                        self.note_operation(&admission.effect, Some(evidence.disposition))?;
                        return Err(error);
                    }
                    evidence
                }
            };
            ordering.record(position, &admission.effect.operation, &evidence, false);
            self.note_operation(&admission.effect, Some(evidence.disposition))?;
            Ok(evidence)
        }
    }

    async fn activate_effect(
        &mut self,
        live: &LiveRun,
        state: &crate::capability::CapabilityState,
        effect: &Arc<EffectFrontier>,
        start: oneshot::Sender<EffectIntent>,
    ) -> Result<(), SafeFailure> {
        self.note_operation(effect, None)?;
        let cut = Frontier::BeforeEffect {
            effect: Box::new((**effect).clone()),
        };
        let receipt = self.save(live, state, cut).await?;
        if live
            .configuration
            .requires_boundary(BoundaryKind::BeforeEffect)
            && receipt.is_none()
        {
            return Err(state_failure("checkpoint_before_effect_unconfirmed"));
        }
        check_running(&live.cancellation, live.configuration.limits().deadline)?;
        let _ = start.send(EffectIntent {
            run: live.identity.clone(),
            effect: effect.clone(),
        });
        Ok(())
    }

    fn effect_slot_open(&self, effect: &EffectFrontier) -> bool {
        match (effect.owner.call(), &self.history_evidence) {
            (Some(call), Some(FrontierEvidence::Interrupted { unanswered, .. })) => {
                unanswered.iter().any(|slot| &slot.key == call)
            }
            (None, None) => true,
            _ => false,
        }
    }

    fn note_operation(
        &mut self,
        effect: &EffectFrontier,
        disposition: Option<EffectDisposition>,
    ) -> Result<(), SafeFailure> {
        if let Some(call) = effect.owner.call() {
            let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &mut self.history_evidence
            else {
                return Err(state_failure("prepared_history_invalid"));
            };
            let slot = unanswered
                .iter_mut()
                .find(|slot| &slot.key == call)
                .ok_or_else(|| state_failure("prepared_history_invalid"))?;
            if !slot.operations.contains(&effect.operation) {
                slot.operations.push(effect.operation.clone());
            }
            if disposition.is_some() {
                slot.effect = disposition;
            }
        }
        Ok(())
    }

    fn resolve_slot(
        &mut self,
        call: &CallKey,
        evidence: EffectEvidence,
    ) -> Result<(), SafeFailure> {
        let Some(FrontierEvidence::Interrupted {
            completed_replies,
            unanswered,
            ..
        }) = &mut self.history_evidence
        else {
            return Err(state_failure("prepared_history_invalid"));
        };
        let index = unanswered
            .iter()
            .position(|slot| &slot.key == call)
            .ok_or_else(|| state_failure("prepared_history_invalid"))?;
        let slot = unanswered.remove(index);
        let reply = evidence.reply.map_or_else(
            || interrupted_reply(slot.key, evidence.disposition, slot.operations),
            Arc::unwrap_or_clone,
        );
        completed_replies.push(reply);
        completed_replies.sort_unstable_by_key(|reply| reply.call().ordinal);
        Ok(())
    }

    /// Close one original reply group before new input or request preparation. A reply already
    /// sealed in the cut (especially an immutable receipt) takes precedence over later results.
    pub(super) fn complete_reply_group(&mut self, live: &LiveRun) {
        let Some(FrontierEvidence::Interrupted { .. }) = &self.history_evidence else {
            return;
        };
        let Some(FrontierEvidence::Interrupted {
            mut completed_replies,
            unanswered,
            ..
        }) = self.history_evidence.take()
        else {
            unreachable!()
        };
        let ordering = live.execution.ordering.as_deref();
        let state = ordering.map_or_else(ExecutionState::default, ThreadOrdering::snapshot);
        for slot in unanswered {
            let mut operations = slot.operations;
            let mut verified = BTreeMap::new();
            let mut reply = None;
            let mut receipt = None;
            for entry in state.entries.iter().filter(|entry| {
                entry.admission.scope == self.identity.history
                    && entry.admission.owner.call() == Some(&slot.key)
                    && recovery_authorized(live, entry)
            }) {
                let (entry, known) = ordering
                    .expect("snapshot has an ordering authority")
                    .duplicate(entry.position);
                for operation in &entry.operations {
                    if !operations.contains(&operation.operation) {
                        operations.push(operation.operation.clone());
                    }
                    verified.insert(
                        operation.operation.clone(),
                        operation
                            .disposition
                            .unwrap_or(EffectDisposition::UnknownEffect),
                    );
                }
                if known.is_some() {
                    reply = known;
                }
                if let Some(known) = entry.receipt {
                    receipt = Some(known);
                }
            }
            let fallback = slot.effect.unwrap_or(EffectDisposition::UnknownEffect);
            let effect = if operations.is_empty() {
                slot.effect.unwrap_or(EffectDisposition::NotDispatched)
            } else {
                operations
                    .iter()
                    .fold(EffectDisposition::NotDispatched, |effect, operation| {
                        combine(effect, verified.get(operation).copied().unwrap_or(fallback))
                    })
            };
            let reply = if let Some(receipt) = receipt {
                released_reply(Some(&slot.key), receipt, effect).reply
            } else if settled(effect) {
                reply
            } else {
                None
            };
            completed_replies.push(reply.map_or_else(
                || interrupted_reply(slot.key, effect, operations),
                Arc::unwrap_or_clone,
            ));
        }
        completed_replies.sort_unstable_by_key(|reply| reply.call().ordinal);
        if !completed_replies.is_empty() {
            self.history.messages.push(Message::Request(ModelRequest {
                parts: completed_replies.into_iter().map(request_part).collect(),
                annotations: BTreeMap::new(),
            }));
        }
    }

    pub(super) async fn recover_execution(
        &mut self,
        live: &LiveRun,
        frontier: &Frontier,
        saved: ExecutionState,
    ) -> Result<(), SafeFailure> {
        if let Some(ordering) = live.execution.ordering.as_deref() {
            ordering.merge(saved)?;
            let state = ordering.snapshot();
            let exact = match frontier {
                Frontier::BeforeEffect { effect } => Some(effect.as_ref()),
                _ => None,
            };
            let resolve = async {
                for entry in state.entries.iter().filter(|entry| {
                    entry.admission.scope == live.identity.history
                        && recovery_authorized(live, entry)
                }) {
                    let exact = exact.filter(|effect| {
                        entry.admission.owner == effect.owner.admission_owner()
                            && entry
                                .operations
                                .iter()
                                .any(|record| record.operation == effect.operation)
                    });
                    if entry.owner != ExecutionOwner::Settled || exact.is_some() {
                        reconcile_entry(live, ordering, entry, exact).await?;
                    }
                }
                Ok::<_, SafeFailure>(())
            };
            // An unavailable observation is not proof of absence. The merged obligations survive
            // even when recovery exhausts its observation budget.
            tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
                result = tokio::time::timeout(OWNER_CONTACT, resolve) => { if let Ok(result) = result { result?; } },
            }
        }
        self.complete_reply_group(live);
        Ok(())
    }
}

fn recovery_authorized(live: &LiveRun, entry: &crate::tools::ExecutionEntry) -> bool {
    entry.operations.iter().all(|record| {
        (live.authority)(
            &live.identity,
            RunUse::Reconcile {
                admission: &entry.admission,
                operation: &record.operation,
            },
        )
    })
}

async fn reconcile_entry(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    entry: &crate::tools::ExecutionEntry,
    exact: Option<&EffectFrontier>,
) -> Result<(), SafeFailure> {
    let origin = RunIdentity {
        history: entry.admission.scope.clone(),
        run_id: entry.producing_run.clone(),
        principal: entry.principal.clone(),
    };
    let original = if let Some(effect) = exact {
        let mut effect = effect.clone();
        // Root admission predates runtime ownership; nested occurrences already know the ID.
        if entry.parent.is_none() {
            effect.owner = effect.owner.admission_owner();
        }
        let original = admission(&origin, entry.policy, Arc::new(effect));
        ordering.restore_admission(original.clone())?;
        Some(original)
    } else {
        ordering.original(&entry.admission)
    };
    let operation = &entry.operations[0].operation;
    let (execution, has_owner) = reconcile_runtime(live, ordering, entry, original.as_ref()).await;
    if let Some(gate) = live.execution.gate.as_deref() {
        let effect = exact
            .map(|effect| Arc::new(effect.clone()))
            .or_else(|| original.map(|original| original.effect));
        if let Some(mut effect) = effect {
            if exact.is_none()
                && let EffectOwner::Tool {
                    execution: binding, ..
                } = &mut Arc::make_mut(&mut effect).owner
            {
                *binding = execution;
            }
            let intent = EffectIntent {
                run: origin,
                effect,
            };
            if let Ok(evidence) = gate.reconcile(&live.identity, &intent).await {
                let evidence = evidence.checked(&intent.effect.owner);
                ordering.record(entry.position, operation, &evidence, has_owner);
            }
        }
    }
    Ok(())
}

async fn reconcile_runtime(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    entry: &crate::tools::ExecutionEntry,
    original: Option<&Admission>,
) -> (Option<owlagent_core::ExecutionId>, bool) {
    use crate::tools::RetainedResult;
    let operation = &entry.operations[0].operation;
    let mut execution = entry.execution.clone();
    let mut has_owner = matches!(
        entry.owner,
        ExecutionOwner::Runtime | ExecutionOwner::Admitting | ExecutionOwner::AdmissionUnknown
    );
    if let Some(runtime) = live
        .execution
        .runtime
        .as_deref()
        .filter(|_| entry.parent.is_none() && has_owner)
    {
        if entry.owner == ExecutionOwner::AdmissionUnknown
            && execution.is_none()
            && let Some(original) = original
        {
            match runtime.reconcile(&live.identity, original).await {
                Ok(AdmissionStatus::Accepted(id)) => {
                    ordering.accept(entry.position, id.clone());
                    execution = Some(id);
                }
                Ok(AdmissionStatus::Refused) => {
                    ordering.owner(entry.position, ExecutionOwner::Foreground);
                    ordering.record(
                        entry.position,
                        operation,
                        &EffectEvidence::operation(EffectDisposition::NotDispatched),
                        false,
                    );
                    return (execution, false);
                }
                _ => (),
            }
        }
        if let Some(execution) = execution.clone() {
            let control = ExecutionControl {
                caller: live.identity.clone(),
                execution,
            };
            match runtime.result(&control).await {
                Ok(RetainedResult::Pending(_)) => {
                    ordering.accept(entry.position, control.execution);
                }
                Ok(RetainedResult::Ready(reply))
                    if entry.admission.owner.call() == Some(reply.call()) =>
                {
                    // The runtime publishes a native result only after owner cleanup. Other
                    // outcomes still use the operation's own gate evidence below.
                    has_owner = false;
                    if let CallReply::Return(ToolReturnPart {
                        disposition: CallDisposition::Returned,
                        ..
                    }) = reply.as_ref()
                    {
                        ordering.owner(entry.position, ExecutionOwner::Foreground);
                        ordering.record(
                            entry.position,
                            operation,
                            &EffectEvidence {
                                disposition: EffectDisposition::Terminal {
                                    outcome: owlagent_core::TerminalEffectOutcome::Succeeded,
                                },
                                reply: Some(reply),
                            },
                            false,
                        );
                        return (Some(control.execution), false);
                    }
                }
                Ok(RetainedResult::Lost | RetainedResult::Expired) => {
                    has_owner = false;
                    ordering.lost_owner(entry.position);
                }
                _ => (),
            }
        }
    }
    (execution, has_owner)
}

enum Owner {
    Run(OwnedInvocation),
    Runtime(ExecutionControl),
    Refused(Option<OwnedInvocation>),
    Uncertain,
}

async fn wait_for_gate_binding(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    effect: &EffectFrontier,
    position: u64,
) -> Result<Arc<dyn EffectGate>, SafeFailure> {
    tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
        () = ordering.ready(position) => (),
    }
    if !(live.authority)(
        &live.identity,
        RunUse::Effect {
            target: &effect.target,
            method: &effect.method,
            execution: effect.owner.execution(),
        },
    ) {
        return Err(execution_failure("effect_authority_denied"));
    }
    live.execution
        .gate
        .clone()
        .ok_or_else(|| execution_failure("effect_gate_required"))
}

async fn select_owner(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    position: u64,
    admission: &Admission,
    scope: OwnedInvocation,
    runtime: Option<&dyn crate::tools::ToolExecutionRuntime>,
) -> Owner {
    let Some(runtime) = runtime else {
        return Owner::Run(scope);
    };
    ordering.owner(position, ExecutionOwner::Admitting);
    let answer = tokio::time::timeout(OWNER_CONTACT, runtime.admit(admission, scope))
        .await
        .unwrap_or(AdmissionDecision::Uncertain);
    let execution = match answer {
        AdmissionDecision::Accepted(execution) => execution,
        AdmissionDecision::Refused(scope) => {
            ordering.owner(position, ExecutionOwner::Foreground);
            return Owner::Refused(Some(scope));
        }
        AdmissionDecision::Uncertain => {
            match tokio::time::timeout(OWNER_CONTACT, runtime.reconcile(&live.identity, admission))
                .await
            {
                Ok(Ok(AdmissionStatus::Accepted(execution))) => execution,
                Ok(Ok(AdmissionStatus::Refused)) => {
                    ordering.owner(position, ExecutionOwner::Foreground);
                    return Owner::Refused(None);
                }
                _ => {
                    ordering.owner(position, ExecutionOwner::AdmissionUnknown);
                    return Owner::Uncertain;
                }
            }
        }
    };
    if execution.as_str().is_empty() {
        ordering.owner(position, ExecutionOwner::AdmissionUnknown);
        return Owner::Uncertain;
    }
    ordering.accept(position, execution.clone());
    Owner::Runtime(ExecutionControl {
        caller: live.identity.clone(),
        execution,
    })
}

async fn wait_runtime(
    runtime: &dyn crate::tools::ToolExecutionRuntime,
    live: &LiveRun,
    ordering: &ThreadOrdering,
    position: u64,
    effect: &EffectFrontier,
    control: ExecutionControl,
    wait_until: Instant,
) -> EffectEvidence {
    let now = tokio::time::Instant::now().into_std();
    let deadline = live.configuration.limits().deadline;
    if wait_until > now {
        tokio::select! {
            biased;
            _ = interrupted(&live.cancellation, deadline) => {
                let _ = tokio::time::timeout(OWNER_CONTACT, runtime.cancel(&control)).await;
            }
            _ = tokio::time::timeout_at(wait_until.into(), runtime.wait(&control, wait_until)) => (),
        }
    }
    let decision = tokio::time::timeout(OWNER_CONTACT, runtime.release_or_result(&control)).await;
    let prior = previous_evidence(ordering, position, effect);
    match decision {
        Ok(Ok(Foreground::Ready(reply))) if Some(reply.call()) == effect.owner.call() => {
            EffectEvidence {
                reply: Some(reply),
                disposition: prior.disposition,
            }
            .checked(&effect.owner)
        }
        Ok(Ok(Foreground::Released(receipt))) if receipt.execution == control.execution => {
            ordering.release(position, receipt.clone());
            released_reply(effect.owner.call(), receipt, prior.disposition)
        }
        Ok(Ok(Foreground::Unavailable(_))) => {
            ordering.lost_owner(position);
            EffectEvidence::operation(prior.disposition)
        }
        _ => EffectEvidence::operation(EffectDisposition::UnknownEffect),
    }
}

fn previous_evidence(
    ordering: &ThreadOrdering,
    position: u64,
    effect: &EffectFrontier,
) -> EffectEvidence {
    let (entry, reply) = ordering.duplicate(position);
    let disposition = entry.operations[0]
        .disposition
        .unwrap_or(EffectDisposition::UnknownEffect);
    if let Some(receipt) = entry.receipt {
        released_reply(effect.owner.call(), receipt, disposition)
    } else {
        EffectEvidence { disposition, reply }
    }
}

impl OperationTask {
    async fn execute(
        self,
        activation: oneshot::Receiver<EffectIntent>,
        lease: Arc<ExecutionLease>,
    ) -> EffectEvidence {
        let Self {
            gate,
            ordering,
            position,
            authority,
            dispatch,
            cleanup,
        } = self;
        let activation = tokio::select! {
            biased;
            result = activation => result.ok(),
            _ = interrupted(lease.cancellation(), lease.deadline()) => None,
        };
        let Some(intent) = activation else {
            let cleaned = drain(cleanup).await;
            let (entry, _) = ordering.duplicate(position);
            let evidence = EffectEvidence::operation(if cleaned {
                EffectDisposition::NotDispatched
            } else {
                EffectDisposition::UnknownEffect
            });
            ordering.record(position, &entry.operations[0].operation, &evidence, false);
            return evidence;
        };
        let current = || {
            lease.execution() == intent.effect.owner.execution()
                && lease.is_current()
                && check_running(lease.cancellation(), lease.deadline()).is_ok()
                && authority(
                    &intent.run,
                    RunUse::Effect {
                        target: &intent.effect.target,
                        method: &intent.effect.method,
                        execution: intent.effect.owner.execution(),
                    },
                )
        };
        let mut evidence = if current() {
            let answer = owner_wait(
                &lease,
                tokio::time::timeout(OWNER_CONTACT, gate.before_effect(&intent)),
            )
            .await;
            match answer {
                Some(Ok(Ok(GateDecision::Permit(permit)))) => {
                    let result = permit.dispatch(&intent, current, || {
                        dispatch(intent.effect.clone(), lease.cancellation().clone())
                    });
                    let evidence = match result {
                        Ok(effect) => owner_wait(&lease, effect)
                            .await
                            .map_or_else(unknown_effect, |evidence| {
                                evidence.checked(&intent.effect.owner)
                            }),
                        Err(disposition) => EffectEvidence::operation(disposition),
                    };
                    if lease.is_current()
                        && tokio::time::timeout(
                            OWNER_CONTACT,
                            gate.record(&intent, evidence.clone()),
                        )
                        .await
                        .is_ok_and(|result| result.is_ok())
                    {
                        evidence
                    } else {
                        reconcile(gate.as_ref(), &intent).await
                    }
                }
                Some(Ok(Ok(GateDecision::Existing(evidence)))) => {
                    evidence.checked(&intent.effect.owner)
                }
                Some(Ok(Ok(GateDecision::Refused))) => {
                    EffectEvidence::operation(EffectDisposition::NotDispatched)
                }
                _ => reconcile(gate.as_ref(), &intent).await,
            }
        } else {
            EffectEvidence::operation(EffectDisposition::NotDispatched)
        };
        let cleaned = drain(cleanup).await;
        if !lease.is_current() || !cleaned {
            evidence = EffectEvidence::operation(EffectDisposition::UnknownEffect);
        }
        // Dispatch or a provider receipt alone is not a canonical result.
        if evidence.disposition == EffectDisposition::Dispatched {
            evidence = EffectEvidence::operation(EffectDisposition::UnknownEffect);
        }
        ordering.record(position, &intent.effect.operation, &evidence, false);
        evidence
    }
}

async fn reconcile(gate: &dyn EffectGate, intent: &EffectIntent) -> EffectEvidence {
    if let Ok(Ok(evidence)) =
        tokio::time::timeout(OWNER_CONTACT, gate.reconcile(&intent.run, intent)).await
    {
        evidence.checked(&intent.effect.owner)
    } else {
        EffectEvidence::operation(EffectDisposition::UnknownEffect)
    }
}

async fn poll_foreground(
    scope: OwnedInvocation,
    live: &LiveRun,
    enclosing: Option<Arc<ExecutionLease>>,
) -> EffectEvidence {
    let deadline = live.configuration.limits().deadline;
    let token = enclosing
        .as_ref()
        .map_or_else(CancellationToken::new, |lease| {
            lease.cancellation().child_token()
        });
    let lease = match enclosing {
        Some(lease) => ExecutionLease::child(lease, token.clone(), deadline),
        None => ExecutionLease::foreground(token.clone(), deadline),
    };
    let lease = Arc::new(lease);
    let mut task = scope.execute(lease);
    tokio::select! {
        biased;
        _ = interrupted(&live.cancellation, deadline) => {
            token.cancel();
            task.await
        }
        result = &mut task => result,
    }
}

async fn owner_wait<F: Future>(lease: &ExecutionLease, future: F) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    tokio::select! {
        biased;
        result = &mut future => Some(result),
        _ = interrupted(lease.cancellation(), lease.deadline()) => tokio::time::timeout(OWNER_DRAIN, future).await.ok(),
    }
}

fn unknown_effect() -> EffectEvidence {
    EffectEvidence::operation(EffectDisposition::UnknownEffect)
}

async fn drain(cleanup: Cleanup) -> bool {
    tokio::time::timeout(OWNER_DRAIN, cleanup()).await.is_ok()
}

fn admission(run: &RunIdentity, policy: OrderingPolicy, effect: Arc<EffectFrontier>) -> Admission {
    Admission {
        key: AdmissionKey {
            scope: run.history.clone(),
            owner: effect.owner.admission_owner(),
        },
        origin: run.clone(),
        policy,
        effect,
    }
}

fn combine(left: EffectDisposition, right: EffectDisposition) -> EffectDisposition {
    match (left, right) {
        (EffectDisposition::Dispatched | EffectDisposition::UnknownEffect, _)
        | (_, EffectDisposition::Dispatched | EffectDisposition::UnknownEffect) => {
            EffectDisposition::UnknownEffect
        }
        (_, EffectDisposition::NotDispatched) => left,
        (_, right) => right,
    }
}

fn returned(call: CallKey, disposition: CallDisposition) -> CallReply {
    CallReply::Return(ToolReturnPart {
        call,
        disposition,
        content: Vec::new(),
        annotations: BTreeMap::new(),
    })
}

fn interrupted_reply(
    call: CallKey,
    effect: EffectDisposition,
    operations: Vec<OperationId>,
) -> CallReply {
    returned(call, CallDisposition::Interrupted { effect, operations })
}

fn released_reply(
    call: Option<&CallKey>,
    receipt: crate::tools::ReleaseReceipt,
    disposition: EffectDisposition,
) -> EffectEvidence {
    EffectEvidence {
        disposition,
        reply: call.map(|call| {
            Arc::new(CallReply::Return(ToolReturnPart {
                call: call.clone(),
                disposition: CallDisposition::Retained {
                    execution_id: receipt.execution,
                },
                content: vec![owlagent_core::Content::Structured {
                    role: "execution_receipt".into(),
                    value: serde_json::json!({"status": receipt.status_at_release}),
                }],
                annotations: BTreeMap::new(),
            }))
        }),
    }
}

fn request_part(reply: CallReply) -> RequestPart {
    match reply {
        CallReply::Return(part) => RequestPart::ToolReturn(part),
        CallReply::Retry {
            call,
            source,
            content,
            annotations,
        } => RequestPart::RetryPrompt {
            call: Some(call),
            source,
            content,
            annotations,
        },
    }
}

fn execution_failure(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        code,
        "The prepared operation could not proceed under the current execution policy.",
    )
}
