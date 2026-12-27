use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    CallBatch, CallDisposition, CallKey, CallReply, CallSlotKind, EffectDisposition, ErrorKind,
    FrontierEvidence, Message, ModelRequest, ModelResponse, OperationId, OutputSettlement,
    RequestPart, SafeFailure, TerminalEffectOutcome, ToolReturnPart, UnansweredCall,
    validate_batch_for_request,
};
use owlagent_model::CancellationToken;
use tokio::sync::oneshot;

#[cfg(any(test, feature = "testing"))]
use super::EnteredRun;
use super::{
    RunAuthority, RunIdentity, RunUse,
    batch::{BatchUntil, FunctionState, PumpPhase, pump},
    bindings::{LiveRun, check_running, interrupted},
    driver::RunDriver,
};
use crate::{
    checkpoint::{BoundaryKind, EffectFrontier, Frontier, state_failure},
    failure,
    tools::{
        AdmissionDecision, AdmissionKey, AdmissionRequest, AdmissionStatus, EffectEvidence,
        EffectGate, EffectIntent, EffectOwner, ExecutionControl, ExecutionEntry, ExecutionLease,
        ExecutionState, Foreground, GateDecision, OrderingPolicy, OwnedInvocation, RetainedResult,
        ThreadOrdering,
        ordering::{ExecutionOwner, ObservedOwner, Reservation, settled},
    },
};

const OWNER_DRAIN: Duration = Duration::from_secs(1);
pub(super) const OWNER_CONTACT: Duration = Duration::from_secs(5);

pub(crate) struct DispatchContext {
    #[cfg(feature = "codeact")]
    pub(crate) codeact_lease: Option<Arc<ExecutionLease>>,
    pub effect: Arc<EffectFrontier>,
    pub cancellation: CancellationToken,
    pub deadline: Option<std::time::Instant>,
    pub desktop: Option<crate::environment::desktop::InputPermit>,
    #[cfg(feature = "mcp")]
    pub lease: Arc<ExecutionLease>,
    #[cfg(feature = "browser")]
    pub browser: Option<crate::browser::BeginEffect>,
}
pub(crate) type Dispatch =
    Box<dyn FnOnce(DispatchContext) -> BoxFuture<'static, EffectEvidence> + Send>;
pub(crate) type Materialize =
    Box<dyn FnOnce() -> BoxFuture<'static, Result<Dispatch, SafeFailure>> + Send>;
pub(super) type ForegroundWait = BoxFuture<'static, (u64, EffectEvidence)>;
pub(crate) type Cleanup = Box<dyn FnOnce() -> BoxFuture<'static, bool> + Send>;
pub(crate) type DispatchCheck = Box<dyn Fn() -> bool + Send + Sync>;

/// Which dispatch implementation owns joining its work after cancellation.
pub(crate) enum EffectSupervision {
    Ordinary,
    ComputerMutation(Option<Arc<tokio::sync::Mutex<()>>>),
    #[cfg(feature = "codeact")]
    CodeAct,
    #[cfg(feature = "mcp")]
    Mcp,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum WaitMode {
    Owner,
    Observation,
}

/// The already authorized and validated real target. Construction is confined to tool
/// preparation (or the conformance fixture), never a new registry or public dispatch surface.
pub(crate) struct PreparedInvocation {
    pub(crate) supervision: EffectSupervision,
    pub(crate) effect: EffectFrontier,
    #[cfg(feature = "browser")]
    pub(crate) browser_wait: Option<Arc<crate::capability::browser::BrowserWaitSlot>>,
    pub(crate) ordering: OrderingPolicy,
    pub(crate) transferable: bool,
    pub(crate) wait_mode: WaitMode,
    pub(crate) release_at: Option<Instant>,
    pub(crate) enclosing: Option<Arc<ExecutionLease>>,
    pub(crate) materialize: Materialize,
    pub(crate) authorize: DispatchCheck,
    pub(crate) authorize_objects: Option<DispatchCheck>,
    pub(crate) cleanup: Cleanup,
    // This dispatch has already started independent native work. Keep observing it while draining.
    pub(crate) observe_during_cleanup: bool,
    #[cfg(feature = "mcp")]
    pub(crate) mcp_release: Option<tokio::sync::watch::Receiver<bool>>,
}

#[cfg(any(test, feature = "testing"))]
pub(crate) struct PreparedBatch {
    pub(crate) response: Option<ModelResponse>,
    pub(crate) invocations: Vec<PreparedInvocation>,
}

// Prime Tokio's FIFO at admission, before the independently scheduled owner can run.
// The pending acquisition keeps its queue position and replaces the waker when awaited.
fn reserve_input_turn(queue: Arc<tokio::sync::Mutex<()>>) -> InputTurn {
    use std::task::{Context, Poll, Waker};
    let mut turn = Box::pin(queue.lock_owned());
    match turn.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(guard) => Box::pin(std::future::ready(guard)),
        Poll::Pending => turn,
    }
}

type InputTurn = BoxFuture<'static, tokio::sync::OwnedMutexGuard<()>>;

struct OperationTask {
    supervision: EffectSupervision,
    input_turn: Option<InputTurn>,
    gate: Arc<dyn EffectGate>,
    ordering: Arc<ThreadOrdering>,
    position: u64,
    authority: Arc<RunAuthority>,
    enclosing_run: Option<CancellationToken>,
    stop_dispatch: Option<Arc<AtomicBool>>,
    #[cfg(feature = "browser")]
    browser_frontiers: Option<super::browser_effect::Requests>,
    materialize: Materialize,
    authorize: DispatchCheck,
    authorize_objects: Option<DispatchCheck>,
    cleanup: Cleanup,
    observe_during_cleanup: bool,
}

fn unanswered_index(slots: &[UnansweredCall], call: &CallKey) -> Result<usize, SafeFailure> {
    slots
        .binary_search_by_key(&call.ordinal, |slot| slot.key.ordinal)
        .ok()
        .filter(|&index| slots[index].key == *call)
        .ok_or_else(|| state_failure("prepared_history_invalid"))
}

pub(super) fn public_call_proposals(
    response: &owlagent_core::ModelResponse,
    surface: &crate::tools::surface::PreparedSurface,
) -> Vec<super::PublicCall> {
    use super::PublicCall;
    use super::PublicCallRoute;
    use crate::tools::ExternalDelivery;
    response
        .parts
        .iter()
        .filter_map(|part| match part {
            owlagent_core::ResponsePart::ToolCall(call) => {
                let resolved = super::batch::resolve_tool(surface, call).ok().flatten();
                let external = resolved
                    .as_ref()
                    .and_then(|(target, _, _)| target.candidate.tool.external_contract());
                let route = match external.map(|(_, delivery)| delivery) {
                    Some(ExternalDelivery::Blocking) => PublicCallRoute::BlockingExternal,
                    Some(ExternalDelivery::Asynchronous) => PublicCallRoute::RetainedExternal,
                    None => PublicCallRoute::Harness,
                };
                Some(PublicCall {
                    key: call.key.clone(),
                    name: call.tool_name.clone(),
                    // Reviewer redaction is not an authorization for public display.
                    arguments: None,
                    route,
                })
            }
            owlagent_core::ResponsePart::OutputCall(call) => Some(PublicCall {
                key: call.key.clone(),
                name: call.output_name.clone(),
                arguments: None,
                route: PublicCallRoute::Output,
            }),
            _ => None,
        })
        .collect()
}

impl RunDriver {
    pub(super) async fn observe_accepted_calls(
        &mut self,
        response: &owlagent_core::ModelResponse,
        surface: &crate::tools::surface::PreparedSurface,
    ) {
        use super::RunObservation;
        let calls = public_call_proposals(response, surface);
        if !calls.is_empty() {
            self.observed_calls
                .extend(calls.iter().map(|call| call.key.clone()));
            self.emit(
                RunObservation::CallsAccepted {
                    response: response.id.clone(),
                    calls,
                },
                true,
            )
            .await;
        }
    }

    pub(super) fn append_accepted_response(&mut self, response: ModelResponse, batch: &CallBatch) {
        if !batch.slots().is_empty() {
            self.history_evidence = Some(FrontierEvidence::Interrupted {
                scope: batch.scope().clone(),
                response_id: batch.response_id().clone(),
                completed_replies: Vec::new(),
                unanswered: batch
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

    #[cfg(any(test, feature = "testing"))]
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
            self.append_accepted_response(response, &slots);
        }
        let mut positions = Vec::new();
        let mut pending = batch.invocations.into_iter().peekable();
        while let Some(invocation) = pending.next() {
            let call = invocation.effect.owner.call().cloned();
            let result =
                Box::pin(self.admit_prepared(run.live(), run.state(), invocation, None)).await;
            match result {
                Ok(wait) => {
                    let (position, evidence) = wait.await;
                    if let Some(call) = call {
                        positions.push(position);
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
                            self.resolve_slot(run.live(), &call, &positions)?;
                            positions.clear();
                        }
                    }
                }
                Err(error) => {
                    for invocation in pending {
                        drain(invocation.cleanup).await;
                    }
                    return Err(error);
                }
            }
        }
        self.capture_reply_group(run.live()).await;
        self.complete_reply_group(run.live())
    }

    /// The Run remains the single writer while it activates the owner and saves the cut.
    /// The returned wait owns everything it needs and can be polled alongside other waits.
    #[expect(
        clippy::too_many_lines,
        reason = "keep reserve, owner admission and cut activation in one ordered scope"
    )]
    pub(super) async fn admit_prepared(
        &mut self,
        live: &LiveRun,
        state: &crate::capability::CapabilityState,
        invocation: PreparedInvocation,
        mut batch: Option<&mut FunctionState>,
    ) -> Result<ForegroundWait, SafeFailure> {
        let PreparedInvocation {
            supervision,
            effect,
            #[cfg(feature = "browser")]
            browser_wait,
            ordering: policy,
            transferable,
            wait_mode,
            release_at,
            enclosing,
            materialize,
            authorize,
            authorize_objects,
            cleanup,
            observe_during_cleanup,
            #[cfg(feature = "mcp")]
            mcp_release,
        } = invocation;
        if !self.effect_slot_open(&effect)
            || enclosing.as_ref().and_then(|lease| lease.execution()) != effect.owner.execution()
        {
            drain(cleanup).await;
            return Err(state_failure("prepared_history_invalid"));
        }
        let Some(ordering) = live.execution.ordering.clone() else {
            drain(cleanup).await;
            return Err(execution_failure("execution_ordering_required"));
        };
        let mut admission = admission(&live.identity, policy, Arc::new(effect));
        #[cfg(feature = "codeact")]
        let parent = enclosing.as_ref().and_then(|lease| lease.position());
        #[cfg(not(feature = "codeact"))]
        let parent: Option<u64> = None;
        let reservation = if parent.is_some() {
            ordering.reserve_with_parent(&admission, parent)
        } else {
            ordering.reserve(&admission)
        };
        let position = match reservation {
            Err(error) => {
                drain(cleanup).await;
                return Err(error);
            }
            Ok(Reservation::Existing(position)) => {
                drain(cleanup).await;
                if !recovery_authorized(live, &ordering.entry(position)) {
                    return Err(execution_failure("execution_recovery_denied"));
                }
                ordering.verify_original(&admission)?;
                self.note_operation(&admission.effect)?;
                let evidence = previous_evidence(&ordering, position, &admission.effect);
                return Ok(Box::pin(async move { (position, evidence) }));
            }
            Ok(Reservation::New(position)) => position,
        };
        let wait = wait_for_gate_binding(live, &ordering, &admission.effect, position);
        let gate = if let Some(batch) = batch.as_deref_mut().filter(|_| parent.is_none()) {
            self.drive_batch(live, state, batch, BatchUntil::Ready(wait))
                .await
                .and_then(|ready| ready.expect("binding wait returns a result"))
        } else {
            wait.await
        };
        if let Some(batch) = batch.as_deref_mut() {
            self.commit_completions(batch)?;
        }
        let gate = match gate {
            Ok(gate) => gate,
            Err(error) => {
                drain(cleanup).await;
                ordering.record(
                    position,
                    &admission.effect.operation,
                    &EffectEvidence::operation(EffectDisposition::NotDispatched),
                    false,
                );
                self.note_operation(&admission.effect)?;
                return Err(error);
            }
        };
        let (start, activation) = oneshot::channel();
        #[cfg(feature = "browser")]
        let browser_frontiers = browser_wait
            .as_ref()
            .and_then(|_| batch.as_deref_mut().map(FunctionState::browser_frontiers));
        #[cfg(feature = "browser")]
        let is_browser = browser_wait.is_some();
        #[cfg(not(feature = "browser"))]
        let is_browser = false;
        let input_turn = match &supervision {
            EffectSupervision::ComputerMutation(Some(queue)) => {
                Some(reserve_input_turn(queue.clone()))
            }
            _ => None,
        };
        let task = OperationTask {
            supervision,
            input_turn,
            gate,
            ordering: ordering.clone(),
            position,
            authority: live.authority.clone(),
            enclosing_run: enclosing.as_ref().map(|_| live.cancellation.clone()),
            stop_dispatch: batch.as_deref().map(|batch| batch.stop_dispatch.clone()),
            #[cfg(feature = "browser")]
            browser_frontiers,
            materialize,
            authorize,
            authorize_objects,
            cleanup,
            observe_during_cleanup,
        };
        let mut scope = Some(OwnedInvocation::new(move |lease| {
            Box::pin(task.execute(activation, lease))
        }));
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
        let owner = pump(
            self.child_pump(),
            live,
            batch.as_deref_mut(),
            &mut self.tool_corrections,
            PumpPhase::AdmitOwner,
            async {
                select_owner(
                    live,
                    &ordering,
                    position,
                    &admission,
                    scope.take().expect("unoffered invocation"),
                    runtime,
                )
                .await
            },
        )
        .await
        .unwrap_or_else(|_| Owner::Refused(scope.take()));
        if let Some(batch) = batch.as_deref_mut() {
            self.commit_completions(batch)?;
        }
        let owner = match owner {
            Owner::Run(_) | Owner::Runtime(_) => {
                if let Owner::Runtime(control) = &owner
                    && let EffectOwner::Tool { execution, .. } =
                        &mut Arc::make_mut(&mut admission.effect).owner
                {
                    *execution = Some(control.execution.clone());
                }
                let activation = if is_browser {
                    self.note_operation(&admission.effect).map(|()| {
                        let _ = start.send(EffectIntent {
                            run: live.identity.clone(),
                            effect: admission.effect.clone(),
                        });
                    })
                } else {
                    self.activate_effect(live, state, &admission.effect, start, batch)
                        .await
                };
                if let Err(error) = activation {
                    if let Owner::Run(scope) = owner {
                        let evidence = poll_foreground(scope, live, enclosing).await;
                        ordering.record(position, &admission.effect.operation, &evidence, false);
                    }
                    return Err(error);
                }
                owner
            }
            owner => {
                drop(start);
                self.note_operation(&admission.effect)?;
                owner
            }
        };
        let wait = (wait_mode == WaitMode::Owner).then(|| {
            self.steering.wait(if matches!(owner, Owner::Runtime(_)) {
                crate::steering::WaitKind::Runtime
            } else {
                crate::steering::WaitKind::Blocker
            })
        });
        #[cfg(feature = "browser")]
        let (wait, browser_wait_guard) = if let Some(browser_wait) = browser_wait {
            browser_wait.install(wait.expect("browser operation has a wait"));
            (None, Some(browser_wait))
        } else {
            (wait, None)
        };
        let live = live.clone();
        Ok(Box::pin(async move {
            #[cfg(feature = "browser")]
            let _browser_wait_guard = browser_wait_guard;
            let evidence = match owner {
                Owner::Refused(scope) => match scope {
                    Some(scope) => poll_foreground(scope, &live, enclosing).await,
                    None => EffectEvidence::operation(EffectDisposition::NotDispatched),
                },
                Owner::Uncertain => EffectEvidence::operation(EffectDisposition::UnknownEffect),
                Owner::Run(scope) => poll_foreground(scope, &live, enclosing).await,
                Owner::Runtime(control) => {
                    let evidence = wait_runtime(
                        live.execution.runtime.as_deref().expect("accepted runtime"),
                        &live,
                        &ordering,
                        position,
                        &admission.effect,
                        control,
                        release_at.expect("transferred invocation has a wait policy"),
                        {
                            #[cfg(feature = "browser")]
                            {
                                &wait
                                    .as_ref()
                                    .expect("transferable operation has a runtime wait")
                                    .token
                            }
                            #[cfg(not(feature = "browser"))]
                            {
                                &wait
                                    .as_ref()
                                    .expect("transferable operation has a runtime wait")
                                    .token
                            }
                        },
                        #[cfg(feature = "mcp")]
                        mcp_release,
                    )
                    .await;
                    return (position, evidence);
                }
            };
            ordering.record(position, &admission.effect.operation, &evidence, false);
            (position, evidence)
        }))
    }

    pub(super) async fn activate_effect(
        &mut self,
        live: &LiveRun,
        state: &crate::capability::CapabilityState,
        effect: &Arc<EffectFrontier>,
        start: oneshot::Sender<EffectIntent>,
        mut batch: Option<&mut FunctionState>,
    ) -> Result<(), SafeFailure> {
        self.note_operation(effect)?;
        if batch.as_deref().and_then(FunctionState::stopped).is_some() {
            return Ok(());
        }
        let cut = Frontier::BeforeEffect {
            effect: Box::new((**effect).clone()),
        };
        let cut = self.cut_state(live, state, cut)?;
        let mut corrections = std::mem::take(&mut self.tool_corrections);
        let receipt = pump(
            self.child_pump(),
            live,
            batch.as_deref_mut(),
            &mut corrections,
            PumpPhase::Finish,
            self.publish_cut(live, cut),
        )
        .await;
        self.tool_corrections = corrections;
        if let Some(batch) = batch {
            self.commit_completions(batch)?;
            if batch.stopped().is_some() {
                return Ok(());
            }
        }
        let receipt = receipt??;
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
                unanswered_index(unanswered, call).is_ok()
            }
            (None, None) => true,
            _ => false,
        }
    }

    fn note_operation(&mut self, effect: &EffectFrontier) -> Result<(), SafeFailure> {
        if let Some(call) = effect.owner.call() {
            let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &mut self.history_evidence
            else {
                return Err(state_failure("prepared_history_invalid"));
            };
            let index = unanswered_index(unanswered, call)?;
            let slot = &mut unanswered[index];
            if !slot.operations.contains(&effect.operation) {
                slot.operations.push(effect.operation.clone());
            }
        }
        Ok(())
    }

    #[cfg(any(test, feature = "testing"))]
    pub(super) fn resolve_slot(
        &mut self,
        live: &LiveRun,
        call: &CallKey,
        positions: &[u64],
    ) -> Result<(), SafeFailure> {
        let reply = self.slot_resolution(live, call, positions)?;
        self.settle_reply(reply)
    }

    #[cfg(any(test, feature = "testing"))]
    fn slot_resolution(
        &self,
        live: &LiveRun,
        call: &CallKey,
        positions: &[u64],
    ) -> Result<CallReply, SafeFailure> {
        Ok(slot_reply(
            live,
            self.unanswered_slot(call)?.clone(),
            Some(positions),
        ))
    }

    pub(super) fn unanswered_slot(&self, call: &CallKey) -> Result<&UnansweredCall, SafeFailure> {
        let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &self.history_evidence else {
            return Err(state_failure("prepared_history_invalid"));
        };
        Ok(&unanswered[unanswered_index(unanswered, call)?])
    }

    pub(super) fn settle_reply(&mut self, mut reply: CallReply) -> Result<(), SafeFailure> {
        let Some(FrontierEvidence::Interrupted {
            completed_replies,
            unanswered,
            ..
        }) = &mut self.history_evidence
        else {
            return Err(state_failure("prepared_history_invalid"));
        };
        let index = unanswered_index(unanswered, reply.call())?;
        let insert =
            completed_replies.partition_point(|prior| prior.call().ordinal < reply.call().ordinal);
        unanswered.remove(index);
        self.memory.fold(&mut reply);
        completed_replies.insert(insert, reply.clone());
        self.enqueue_reply(&reply);
        Ok(())
    }

    pub(super) async fn capture_reply_group(&mut self, live: &LiveRun) {
        if let (
            Some(bound),
            Some(FrontierEvidence::Interrupted {
                completed_replies, ..
            }),
        ) = (&live.object_capture, &mut self.history_evidence)
        {
            for reply in completed_replies {
                if let CallReply::Return(ToolReturnPart {
                    disposition: CallDisposition::Returned,
                    content,
                    annotations,
                    ..
                }) = reply
                    && !annotations.contains_key("owlagent.capture_complete")
                    && super::media::capture_content(live, bound, content).await
                {
                    annotations.insert(
                        "owlagent.capture_complete".into(),
                        serde_json::Value::Bool(true),
                    );
                }
            }
        }
    }

    /// Close one original reply group before new input or request preparation. A reply already
    /// sealed in the cut (especially an immutable receipt) takes precedence over later results.
    pub(super) fn complete_reply_group(&mut self, live: &LiveRun) -> Result<(), SafeFailure> {
        let Some(FrontierEvidence::Interrupted { .. }) = &self.history_evidence else {
            return Ok(());
        };
        let Some(FrontierEvidence::Interrupted {
            completed_replies,
            unanswered,
            ..
        }) = self.history_evidence.take()
        else {
            unreachable!()
        };
        let Some(Message::Response(response)) = self.history.messages.last() else {
            return Err(state_failure("prepared_history_invalid"));
        };
        let batch = CallBatch::from_response(self.identity.history.clone(), response)
            .map_err(|_| state_failure("prepared_history_invalid"))?;
        let mut completed = completed_replies.into_iter().peekable();
        let mut unanswered = unanswered.into_iter();
        let mut parts = Vec::with_capacity(batch.slots().len());
        for slot in batch.slots() {
            let reply = if completed
                .peek()
                .is_some_and(|reply| reply.call() == &slot.key)
            {
                completed.next().expect("peeked completed reply")
            } else {
                let open = unanswered
                    .next()
                    .filter(|open| open.key == slot.key)
                    .ok_or_else(|| state_failure("prepared_history_invalid"))?;
                match slot.kind {
                    CallSlotKind::Output => returned(
                        open.key,
                        CallDisposition::Output(OutputSettlement::Suppressed),
                    ),
                    CallSlotKind::Function => slot_reply(live, open, None),
                }
            };
            self.enqueue_reply(&reply);
            parts.push(request_part(reply));
        }
        if completed.next().is_some() || unanswered.next().is_some() {
            return Err(state_failure("prepared_history_invalid"));
        }
        let mut request = ModelRequest {
            parts,
            annotations: BTreeMap::new(),
        };
        validate_batch_for_request(&self.identity.history, &batch, &request)
            .map_err(|_| state_failure("prepared_history_invalid"))?;
        for part in &mut request.parts {
            if let RequestPart::ToolReturn(part) = part {
                self.memory.fold_return(part);
            }
        }
        self.history.messages.push(Message::Request(request));
        Ok(())
    }

    pub(super) async fn recover_execution(
        &mut self,
        live: &LiveRun,
        frontier: &Frontier,
        saved: ExecutionState,
    ) -> Result<(), SafeFailure> {
        self.reconcile_execution(live, frontier, saved).await?;
        self.capture_reply_group(live).await;
        self.complete_reply_group(live)
    }

    pub(super) async fn reconcile_execution(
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
                let entries = state.entries.iter().filter_map(|entry| {
                    if matches!(entry.owner, ExecutionOwner::Foreground | ExecutionOwner::Admitting)
                        || entry.admission.scope != live.identity.history
                    {
                        return None;
                    }
                    let matches_entry = |effect: &&EffectFrontier| {
                        entry.admission.owner == effect.owner.admission_owner()
                            && entry.operations.iter().any(|record| {
                                record.operation == effect.operation
                                    && record.target == effect.target
                            })
                    };
                    let exact = exact.filter(matches_entry).or_else(|| {
                        self.deferred.as_ref()?
                            .target(entry.admission.owner.call()?)?
                            .effect.as_ref().filter(matches_entry)
                    });
                    let open = entry.admission.owner.call().is_some_and(|call| {
                        matches!(&self.history_evidence, Some(FrontierEvidence::Interrupted { unanswered, .. })
                            if unanswered_index(unanswered, call).is_ok())
                    });
                    (entry.owner != ExecutionOwner::Settled || exact.is_some() || open)
                        .then_some((entry, exact, open))
                });
                // Open slots get their foreground decisions independently, before any already
                // closed slot can spend the recovery budget looking for later results.
                futures_util::future::try_join_all(
                    entries
                        .clone()
                        .filter(|(_, _, open)| *open)
                        .map(|(entry, exact, _)| {
                            reconcile_entry(live, ordering, entry, exact, true)
                        }),
                )
                .await?;
                for (entry, exact, _) in entries.filter(|(_, _, open)| !open) {
                    let checked = reconcile_entry(live, ordering, entry, exact, false).await?;
                    if self.deferred.is_some() && entry.receipt.is_some() && !checked {
                        return Err(execution_failure("deferred_receipt_owner_unverified"));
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
        Ok(())
    }
}

pub(super) fn slot_reply(
    live: &LiveRun,
    slot: UnansweredCall,
    positions: Option<&[u64]>,
) -> CallReply {
    let mut operations = slot.operations;
    let mut scoped_operations = 0;
    let mut covered = std::collections::BTreeSet::new();
    let mut effect = EffectDisposition::NotDispatched;
    let mut root_effect = EffectDisposition::NotDispatched;
    let mut reply = None;
    let mut receipt = None;
    if let Some(ordering) = live.execution.ordering.as_deref() {
        let entries = positions.map_or_else(
            || ordering.entries_for_call(&live.identity.history, &slot.key),
            |positions| {
                positions
                    .iter()
                    .map(|position| ordering.entry(*position))
                    .collect()
            },
        );
        // A host-driven nested batch can explicitly select only its own positions. Recovery
        // walks the entire ledger for a call and must never promote a child reply to the root.
        let nested_batch =
            positions.is_some() && entries.iter().all(|entry| entry.parent.is_some());
        // Ledger entries already distinguish every occurrence and target-scoped operation.
        // Only the portable list of IDs is deduplicated, not the evidence contributing to the fold.
        for entry in entries {
            let root_of_slot = entry.parent.is_none() || nested_batch;
            scoped_operations += entry.operations.len();
            if positions.is_none() && !recovery_authorized(live, &entry) {
                // Do not disclose inaccessible correlations or allow them to vanish from the fold.
                effect = EffectDisposition::UnknownEffect;
                continue;
            }
            for operation in &entry.operations {
                if !operations.contains(&operation.operation) {
                    operations.push(operation.operation.clone());
                }
                covered.insert(operation.operation.clone());
                let disposition = operation
                    .disposition
                    .unwrap_or(EffectDisposition::UnknownEffect);
                effect = combine(effect, disposition);
                if root_of_slot {
                    root_effect = combine(root_effect, disposition);
                }
            }
            if root_of_slot {
                let (released, known) = ordering.foreground_decision(entry.position);
                if let Some(known) = known {
                    reply = Some((entry.admission.owner, known));
                }
                if released.is_some() {
                    receipt = released;
                }
            }
        }
    }
    let all_scoped = operations
        .iter()
        .all(|operation| covered.contains(operation));
    if !all_scoped {
        effect = EffectDisposition::UnknownEffect;
    } else if operations.is_empty() {
        effect = combine(
            effect,
            slot.effect.unwrap_or(EffectDisposition::NotDispatched),
        );
    }
    let reply = if let Some(receipt) = receipt {
        released_reply(Some(&slot.key), receipt, effect).reply
    } else {
        reply.and_then(|(owner, reply)| {
            if effect == EffectDisposition::UnknownEffect
                && all_scoped
                && scoped_operations == 1
                && matches!(
                    reply.as_ref(),
                    CallReply::Retry { .. }
                        | CallReply::Return(ToolReturnPart {
                            disposition: CallDisposition::Failed(_),
                            ..
                        })
                )
            {
                return Some(reply);
            }
            // A known child failure is an ordinary script input, not the root's outcome.
            // Unknown child evidence still fences the root reply and remains in the ledger.
            EffectEvidence {
                disposition: if effect == EffectDisposition::UnknownEffect {
                    effect
                } else {
                    root_effect
                },
                reply: Some(reply),
            }
            .checked(&owner)
            .reply
        })
    };
    reply.map_or_else(
        || interrupted_reply(slot.key, effect, operations),
        Arc::unwrap_or_clone,
    )
}

pub(super) async fn refresh_receipts(live: &LiveRun, positions: &[u64]) -> Result<(), SafeFailure> {
    let ordering = live
        .execution
        .ordering
        .as_deref()
        .expect("retained positions have ordering");
    let verify = futures_util::future::try_join_all(positions.iter().map(|position| async move {
        let entry = ordering.entry(*position);
        if entry.owner == ExecutionOwner::Runtime
            && !reconcile_entry(live, ordering, &entry, None, false).await?
        {
            return Err(execution_failure("deferred_receipt_owner_unverified"));
        }
        Ok(())
    }));
    tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(error),
        result = tokio::time::timeout(OWNER_CONTACT, verify) => {
            result.map_err(|_| execution_failure("deferred_receipt_owner_unverified"))??;
            Ok(())
        }
    }
}

pub(super) fn recovery_authorized(live: &LiveRun, entry: &ExecutionEntry) -> bool {
    entry.admission.scope == live.identity.history
        && entry.operations.iter().all(|record| {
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
    entry: &ExecutionEntry,
    exact: Option<&EffectFrontier>,
    open: bool,
) -> Result<bool, SafeFailure> {
    if !recovery_authorized(live, entry) {
        return Ok(false);
    }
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
    if matches!(entry.admission.owner, EffectOwner::External { .. }) {
        if let (Some(runtime), Some(original)) =
            (live.execution.runtime.as_ref(), original.as_ref())
        {
            let status = runtime
                .reconcile_external(&live.identity, original)
                .await
                .unwrap_or(AdmissionStatus::Unknown);
            let evidence = external_admission_evidence(&original.effect, status);
            if recovery_authorized(live, entry) {
                ordering.recover(
                    entry,
                    ObservedOwner::Done,
                    Some((
                        original.effect.target.clone(),
                        original.effect.operation.clone(),
                        evidence,
                    )),
                );
            }
        }
        return Ok(true);
    }
    let mut entry = entry.clone();
    let Some((owner, proof)) =
        observe_runtime(live, ordering, &mut entry, original.as_ref(), open).await
    else {
        return Ok(false);
    };
    let proof = proof.filter(|_| entry.operations.len() == 1).map(|proof| {
        let operation = &entry.operations[0];
        (
            operation.target.clone(),
            operation.operation.clone(),
            EffectEvidence::operation(proof),
        )
    });
    // Preserve owner completion even if a later gate query stalls. An unproved effect remains
    // unowned and continues to block dependants until exact evidence arrives.
    let query_gate = owner == ObservedOwner::Done && proof.is_none();
    if !recovery_authorized(live, &entry) {
        return Ok(false);
    }
    let Some(entry) = ordering.recover(&entry, owner, proof) else {
        return Ok(false);
    };
    if query_gate && let Some(gate) = live.execution.gate.as_deref() {
        let mut effect = exact
            .cloned()
            .map(Arc::new)
            .or_else(|| original.map(|original| original.effect));
        if let Some(effect) = &mut effect
            && let EffectOwner::Tool { execution, .. } = &mut Arc::make_mut(effect).owner
        {
            execution.clone_from(&entry.execution);
        }
        if let Some(effect) = effect {
            let intent = EffectIntent {
                run: origin,
                effect,
            };
            if let Ok(evidence) = gate.reconcile(&live.identity, &intent).await
                && recovery_authorized(live, &entry)
            {
                let evidence = (
                    intent.effect.target.clone(),
                    intent.effect.operation.clone(),
                    evidence.checked(&intent.effect.owner),
                );
                ordering.recover(&entry, ObservedOwner::Done, Some(evidence));
            }
        }
    }
    Ok(true)
}

async fn observe_runtime(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    entry: &mut ExecutionEntry,
    original: Option<&AdmissionRequest>,
    open: bool,
) -> Option<(ObservedOwner, Option<EffectDisposition>)> {
    let ownerless =
        entry.owner == ExecutionOwner::Unowned || (entry.owner == ExecutionOwner::Settled && !open);
    let Some(runtime) = live
        .execution
        .runtime
        .as_deref()
        .filter(|_| entry.parent.is_none())
    else {
        return (ownerless || entry.owner == ExecutionOwner::Settled)
            .then_some((ObservedOwner::Done, None));
    };
    if entry.owner == ExecutionOwner::AdmissionUnknown && entry.execution.is_none() {
        match runtime.reconcile(&live.identity, original?).await.ok()? {
            AdmissionStatus::Accepted(id)
                if !id.as_str().is_empty() && recovery_authorized(live, entry) =>
            {
                *entry = ordering.rebind(entry.position, id)?;
            }
            AdmissionStatus::Refused => {
                return Some((ObservedOwner::Done, Some(EffectDisposition::NotDispatched)));
            }
            _ => return None,
        }
    }
    let Some(execution) = entry.execution.clone() else {
        return (ownerless || entry.owner == ExecutionOwner::Settled)
            .then_some((ObservedOwner::Done, None));
    };
    let control = ExecutionControl {
        caller: live.identity.clone(),
        execution,
    };
    if open
        && entry.receipt.is_none()
        && let Ok(decision) = runtime.release_or_result(&control).await
        && recovery_authorized(live, entry)
    {
        // A later result lookup cannot consume the committed foreground choice.
        let ready = match &decision {
            Foreground::Ready(reply) if entry.admission.owner.call() == Some(reply.call()) => {
                Some(reply.clone())
            }
            _ => None,
        };
        ordering.remember_foreground(entry.position, &control.execution, decision);
        if let Some(reply) = ready {
            return Some((ObservedOwner::Done, native_effect(&reply)));
        }
    }
    if ownerless {
        return Some((ObservedOwner::Done, None));
    }
    match runtime.result(&control).await {
        Ok(RetainedResult::Pending(_)) => Some((ObservedOwner::Pending, None)),
        Ok(RetainedResult::Ready(reply)) if entry.admission.owner.call() == Some(reply.call()) => {
            Some((ObservedOwner::Done, native_effect(&reply)))
        }
        Ok(RetainedResult::Lost | RetainedResult::Expired) => Some((ObservedOwner::Done, None)),
        _ => None,
    }
}

// Native return is terminal success; a typed retry or failure does not determine the effect.
fn native_effect(reply: &CallReply) -> Option<EffectDisposition> {
    matches!(
        reply,
        CallReply::Return(ToolReturnPart {
            disposition: CallDisposition::Returned,
            ..
        })
    )
    .then_some(EffectDisposition::Terminal {
        outcome: TerminalEffectOutcome::Succeeded,
    })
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
        () = ordering.ready(position, |entry| refresh_owner(live, ordering, entry)) => (),
    }
    if !(live.authority)(&live.identity, effect.as_run_use()) {
        return Err(execution_failure("effect_authority_denied"));
    }
    live.execution
        .gate
        .clone()
        .ok_or_else(|| execution_failure("effect_gate_required"))
}

// Only re-bound executions need external wakes: a local operation already notifies its own
// ledger at owner cleanup. A blocked Run observes under its own cancellation and authority.
async fn refresh_owner(live: &LiveRun, ordering: &ThreadOrdering, entry: ExecutionEntry) {
    let until = tokio::time::Instant::now() + OWNER_CONTACT;
    if let (Some(runtime), Some(execution)) =
        (live.execution.runtime.as_deref(), entry.execution.clone())
        && recovery_authorized(live, &entry)
    {
        let control = ExecutionControl {
            caller: live.identity.clone(),
            execution,
        };
        if tokio::time::timeout_at(until, runtime.wait(&control, until.into_std()))
            .await
            .is_ok_and(|result| {
                result.is_ok_and(|status| {
                    !matches!(
                        status,
                        crate::tools::ExecutionStatus::Queued
                            | crate::tools::ExecutionStatus::Running
                    )
                })
            })
        {
            let _ = tokio::time::timeout(
                OWNER_CONTACT,
                reconcile_entry(live, ordering, &entry, None, false),
            )
            .await;
        }
    }
    // Some adapters return immediately for pending or unavailable observations. Do not spin.
    tokio::time::sleep_until(until).await;
}

async fn select_owner(
    live: &LiveRun,
    ordering: &ThreadOrdering,
    position: u64,
    admission: &AdmissionRequest,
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

#[expect(
    clippy::too_many_arguments,
    reason = "the foreground wait retains the exact owner and wait fence"
)]
async fn wait_runtime(
    runtime: &dyn crate::tools::ToolExecutionRuntime,
    live: &LiveRun,
    ordering: &ThreadOrdering,
    position: u64,
    effect: &EffectFrontier,
    control: ExecutionControl,
    wait_until: Instant,
    release: &CancellationToken,
    #[cfg(feature = "mcp")] readiness: Option<tokio::sync::watch::Receiver<bool>>,
) -> EffectEvidence {
    let now = tokio::time::Instant::now().into_std();
    let deadline = live.configuration.limits().deadline;
    let mut wait_failed = false;
    if wait_until > now {
        tokio::select! {
            biased;
            _ = interrupted(&live.cancellation, deadline) => {
                let _ = tokio::time::timeout(OWNER_CONTACT, runtime.cancel(&control)).await;
            }
            () = release.cancelled() => (),
            status = tokio::time::timeout_at(wait_until.into(), runtime.wait(&control, wait_until)) => {
                wait_failed = matches!(status, Ok(Err(_)));
            }
        }
    }
    #[cfg(feature = "mcp")]
    if wait_failed && readiness.is_some() {
        return unreleased_result(runtime, ordering, position, effect, &control).await;
    }
    #[cfg(feature = "mcp")]
    if let Some(mut readiness) = readiness
        && !*readiness.borrow()
    {
        let end = deadline.unwrap_or_else(|| now + Duration::from_mins(62));
        tokio::select! {
            biased;
            () = async {
                if readiness.wait_for(|ready| *ready).await.is_err() {
                    // A tool can finish without returning a task. Its managed owner still
                    // has to publish the result after settling the effect and ordering.
                    std::future::pending::<()>().await;
                }
            } => (),
            status = runtime.wait(&control, end) => match status {
                Ok(crate::tools::ExecutionStatus::Queued | crate::tools::ExecutionStatus::Running | crate::tools::ExecutionStatus::Unknown) => return unknown_effect(),
                Ok(_) | Err(_) => return unreleased_result(runtime, ordering, position, effect, &control).await,
            },
            _ = interrupted(&live.cancellation, Some(end)) => {
                let _ = tokio::time::timeout(OWNER_CONTACT, runtime.cancel(&control)).await;
                return unknown_effect();
            }
        }
    }
    #[cfg(not(feature = "mcp"))]
    let _ = wait_failed;
    let decision = tokio::time::timeout(OWNER_CONTACT, runtime.release_or_result(&control)).await;
    let prior = previous_evidence(ordering, position, effect);
    match decision {
        Ok(Ok(Foreground::Ready(reply))) if Some(reply.call()) == effect.owner.call() => {
            let evidence = EffectEvidence {
                reply: Some(reply),
                disposition: prior.disposition,
            }
            .checked(&effect.owner);
            if let Some(reply) = &evidence.reply {
                ordering.remember_foreground(
                    position,
                    &control.execution,
                    Foreground::Ready(reply.clone()),
                );
            }
            evidence
        }
        Ok(Ok(Foreground::Released(receipt))) if receipt.execution == control.execution => {
            ordering.remember_foreground(
                position,
                &control.execution,
                Foreground::Released(receipt.clone()),
            );
            released_reply(effect.owner.call(), receipt, prior.disposition)
        }
        Ok(Ok(Foreground::Unavailable(_))) => {
            ordering.lost_owner(position);
            EffectEvidence::operation(prior.disposition)
        }
        _ => EffectEvidence::operation(EffectDisposition::UnknownEffect),
    }
}

#[cfg(feature = "mcp")]
async fn unreleased_result(
    runtime: &dyn crate::tools::ToolExecutionRuntime,
    ordering: &ThreadOrdering,
    position: u64,
    effect: &EffectFrontier,
    control: &ExecutionControl,
) -> EffectEvidence {
    // A read of the exact execution result cannot manufacture a new receipt.
    match tokio::time::timeout(OWNER_CONTACT, runtime.result(control)).await {
        Ok(Ok(RetainedResult::Ready(reply))) if Some(reply.call()) == effect.owner.call() => {
            let evidence = EffectEvidence {
                reply: Some(reply),
                disposition: previous_evidence(ordering, position, effect).disposition,
            }
            .checked(&effect.owner);
            if let Some(reply) = &evidence.reply {
                ordering.remember_foreground(
                    position,
                    &control.execution,
                    Foreground::Ready(reply.clone()),
                );
            }
            evidence
        }
        Ok(Ok(RetainedResult::Lost | RetainedResult::Expired)) => {
            ordering.lost_owner(position);
            unknown_effect()
        }
        _ => unknown_effect(),
    }
}

fn previous_evidence(
    ordering: &ThreadOrdering,
    position: u64,
    effect: &EffectFrontier,
) -> EffectEvidence {
    let entry = ordering.entry(position);
    let (receipt, reply) = ordering.foreground_decision(position);
    let disposition = entry.operations[0]
        .disposition
        .unwrap_or(EffectDisposition::UnknownEffect);
    if let Some(receipt) = receipt {
        released_reply(effect.owner.call(), receipt, disposition)
    } else {
        EffectEvidence { disposition, reply }
    }
}

impl OperationTask {
    #[expect(
        clippy::too_many_lines,
        reason = "audit one owner's permit, materialization, dispatch and evidence together"
    )]
    async fn execute(
        self,
        activation: oneshot::Receiver<EffectIntent>,
        lease: Arc<ExecutionLease>,
    ) -> EffectEvidence {
        let Self {
            supervision,
            input_turn,
            gate,
            ordering,
            position,
            authority,
            enclosing_run,
            stop_dispatch,
            #[cfg(feature = "browser")]
            browser_frontiers,
            materialize,
            authorize,
            authorize_objects,
            cleanup,
            observe_during_cleanup,
        } = self;
        let activation = tokio::select! {
            biased;
            result = activation => result.ok(),
            _ = interrupted(lease.cancellation(), lease.deadline()) => None,
        };
        let Some(intent) = activation else {
            drain(cleanup).await;
            let entry = ordering.entry(position);
            let evidence = EffectEvidence::operation(EffectDisposition::NotDispatched);
            ordering.record(position, &entry.operations[0].operation, &evidence, false);
            return evidence;
        };
        #[cfg(feature = "browser")]
        if let Some(requests) = browser_frontiers {
            let evidence = super::browser_effect::BrowserOperation {
                position,
                requests,
                ordering,
                gate,
                lease,
                original: intent,
                authority,
                authorize,
                stop_dispatch,
            }
            .execute(materialize)
            .await;
            drain(cleanup).await;
            return evidence;
        }
        let eligible = move |lease: &ExecutionLease, intent: &EffectIntent| {
            lease.execution() == intent.effect.owner.execution()
                && lease.is_current()
                && authorize()
                && check_running(lease.cancellation(), lease.deadline()).is_ok()
                && authority(&intent.run, intent.effect.as_run_use())
                && !lease.cancellation().is_cancelled()
                && enclosing_run
                    .as_ref()
                    .is_none_or(|token| !token.is_cancelled())
        };
        let current = || eligible(&lease, &intent);
        let dispatch_open = move || {
            stop_dispatch
                .as_ref()
                .is_none_or(|stop| !stop.load(Ordering::SeqCst))
        };
        let turn = match input_turn {
            Some(turn) => owner_wait(&lease, turn).await.map(Some),
            None => Some(None),
        };
        let mut pending_observation = None;
        let mut evidence = if turn.is_some() && current() && dispatch_open() {
            let answer = owner_wait(
                &lease,
                tokio::time::timeout(OWNER_CONTACT, gate.before_effect(&intent)),
            )
            .await;
            match answer {
                Some(Ok(Ok(GateDecision::Permit(permit)))) => {
                    let evidence = match permit.check(&intent, || current() && dispatch_open()) {
                        Err(disposition) => EffectEvidence::operation(disposition),
                        Ok(()) => match owner_wait(&lease, materialize()).await {
                            Some(Ok(dispatch)) => {
                                let check = || {
                                    current()
                                        && authorize_objects.as_ref().is_none_or(|check| check())
                                        && dispatch_open()
                                };
                                let context = |desktop| DispatchContext {
                                    #[cfg(feature = "codeact")]
                                    codeact_lease: matches!(
                                        supervision,
                                        EffectSupervision::CodeAct
                                    )
                                    .then(|| {
                                        Arc::new(ExecutionLease::at_position(&lease, position))
                                    }),
                                    effect: intent.effect.clone(),
                                    cancellation: lease.cancellation().child_token(),
                                    deadline: lease.deadline(),
                                    desktop,
                                    #[cfg(feature = "mcp")]
                                    lease: lease.clone(),
                                    #[cfg(feature = "browser")]
                                    browser: None,
                                };
                                let effect = if matches!(
                                    supervision,
                                    EffectSupervision::ComputerMutation(_)
                                ) {
                                    let context = context(None);
                                    let intent = intent.clone();
                                    let lease = lease.clone();
                                    let fence = crate::environment::desktop::InputPermit::new(
                                        move |send| {
                                            permit.check(&intent, || {
                                            eligible(&lease, &intent)
                                                && authorize_objects.as_ref().is_none_or(|check| check())
                                                && dispatch_open()
                                        }).map_err(|effect| match effect {
                                            EffectDisposition::NotDispatched => crate::environment::EnvironmentError::Denied,
                                            _ => crate::environment::EnvironmentError::UnknownEffect,
                                        })?;
                                            send()
                                        },
                                    );
                                    Ok(dispatch(DispatchContext {
                                        desktop: Some(fence),
                                        ..context
                                    }))
                                } else {
                                    permit.dispatch(&intent, check, || dispatch(context(None)))
                                };
                                match effect {
                                    Ok(effect)
                                        if matches!(
                                            supervision,
                                            EffectSupervision::Ordinary
                                                | EffectSupervision::ComputerMutation(_)
                                        ) =>
                                    {
                                        wait_effect(
                                            &lease,
                                            effect,
                                            &intent,
                                            observe_during_cleanup,
                                            &mut pending_observation,
                                        )
                                        .await
                                    }
                                    Ok(effect) => effect.await.checked(&intent.effect.owner),
                                    Err(disposition) => EffectEvidence::operation(disposition),
                                }
                            }
                            Some(Err(mut error)) => {
                                error.effect = Some(EffectDisposition::NotDispatched);
                                EffectEvidence {
                                    disposition: EffectDisposition::NotDispatched,
                                    reply: intent.effect.owner.call().map(|call| {
                                        Arc::new(returned(
                                            call.clone(),
                                            CallDisposition::Failed(error),
                                        ))
                                    }),
                                }
                            }
                            None => EffectEvidence::operation(EffectDisposition::NotDispatched),
                        },
                    };
                    report_effect(gate.as_ref(), &lease, &intent, evidence).await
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
        let cleaned = if let Some(observation) = pending_observation
            && evidence.disposition == EffectDisposition::UnknownEffect
        {
            // The native task already owns the effect. Use the same cleanup budget to
            // observe and, while still current, settle any exact evidence that arrives.
            let observe = async {
                let late = observation.await.checked(&intent.effect.owner);
                if !settled(late.disposition) || !lease.is_current() {
                    return None;
                }
                gate.record(&intent, late.clone()).await.ok()?;
                Some(late)
            };
            let (cleaned, late) =
                tokio::join!(drain(cleanup), tokio::time::timeout(OWNER_DRAIN, observe));
            if let Ok(Some(late)) = late {
                evidence = late;
            }
            cleaned
        } else {
            drain(cleanup).await
        };
        if !lease.is_current()
            || !cleaned && evidence.disposition != EffectDisposition::NotDispatched
        {
            evidence = unknown_effect();
        }
        // Dispatch or a provider receipt alone is not a canonical result.
        if evidence.disposition == EffectDisposition::Dispatched {
            evidence = EffectEvidence::operation(EffectDisposition::UnknownEffect);
        }
        ordering.record(position, &intent.effect.operation, &evidence, false);
        evidence
    }
}

pub(super) async fn report_effect(
    gate: &dyn EffectGate,
    lease: &ExecutionLease,
    intent: &EffectIntent,
    evidence: EffectEvidence,
) -> EffectEvidence {
    if lease.is_current()
        && tokio::time::timeout(OWNER_CONTACT, gate.record(intent, evidence.clone()))
            .await
            .is_ok_and(|result| result.is_ok())
    {
        evidence
    } else {
        reconcile(gate, intent).await
    }
}

pub(super) async fn reconcile(gate: &dyn EffectGate, intent: &EffectIntent) -> EffectEvidence {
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
    let token = enclosing.as_ref().map_or_else(
        || live.cancellation.child_token(),
        |lease| lease.cancellation().child_token(),
    );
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

pub(super) async fn owner_wait<F: Future>(lease: &ExecutionLease, future: F) -> Option<F::Output> {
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

async fn wait_effect(
    lease: &ExecutionLease,
    mut effect: BoxFuture<'static, EffectEvidence>,
    intent: &EffectIntent,
    observe_during_cleanup: bool,
    pending: &mut Option<BoxFuture<'static, EffectEvidence>>,
) -> EffectEvidence {
    if let Some(evidence) = owner_wait(lease, effect.as_mut()).await {
        evidence.checked(&intent.effect.owner)
    } else {
        if observe_during_cleanup {
            *pending = Some(effect);
        }
        unknown_effect()
    }
}

async fn drain(cleanup: Cleanup) -> bool {
    tokio::time::timeout(OWNER_DRAIN, cleanup())
        .await
        .unwrap_or(false)
}

fn admission(
    run: &RunIdentity,
    policy: OrderingPolicy,
    effect: Arc<EffectFrontier>,
) -> AdmissionRequest {
    AdmissionRequest {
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
        (_, EffectDisposition::NotDispatched)
        | (
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Failed,
            },
            _,
        )
        | (
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Cancelled,
            },
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Succeeded,
            },
        ) => left,
        (_, right) => right,
    }
}

pub(super) fn returned(call: CallKey, disposition: CallDisposition) -> CallReply {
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

pub(super) fn prepare_external(
    live: &LiveRun,
    target: &crate::tools::surface::Target,
    outer: &owlagent_core::ToolCallPart,
    occurrence: owlagent_core::TargetOccurrence,
    requested: &serde_json::Value,
    contract: &crate::tools::ExternalContract,
) -> Result<super::pipeline::PreparedCall, SafeFailure> {
    use super::{
        deferred::external_arguments,
        pipeline::{PreparedCall, new_operation, target_scope},
    };
    let declaration = &target.candidate.tool.declaration;
    let Some(runtime) = live
        .execution
        .runtime
        .clone()
        .filter(|runtime| runtime.supports_external())
    else {
        return Err(execution_failure("external_execution_binding_required"));
    };
    let Ok(arguments) = external_arguments(contract, target, requested.clone()) else {
        return Ok(PreparedCall::Correct);
    };
    let effect = EffectFrontier {
        owner: EffectOwner::External { occurrence },
        target: target_scope(target),
        method: declaration.name.clone(),
        operands: Arc::new(arguments),
        proposal: Arc::new(serde_json::json!({"outer": outer, "requested": requested})),
        decision: Arc::new(
            serde_json::json!({"owner": target.candidate.owner.as_str(), "contract": contract.version,
            "grant": declaration.grant, "permission": target.permission}),
        ),
        operation: new_operation(),
    };
    let expires_at = time::OffsetDateTime::now_utc() + time::Duration::minutes(15);
    let identity = live.identity.clone();
    let origin = identity.clone();
    let contract = contract.clone();
    let policy = declaration.ordering;
    let max_result_bytes = declaration.max_result_bytes;
    let materialize = Box::new(move || {
        let dispatch: Dispatch = Box::new(move |DispatchContext { effect, .. }| {
            Box::pin(async move {
                let admission = crate::tools::ExternalAdmission {
                    admission: admission(&identity, policy, effect.clone()),
                    expires_at,
                    contract,
                    max_result_bytes,
                };
                let mut status =
                    tokio::time::timeout(OWNER_CONTACT, runtime.admit_external(&admission))
                        .await
                        .unwrap_or(AdmissionStatus::Unknown);
                if status == AdmissionStatus::Unknown {
                    status = tokio::time::timeout(
                        OWNER_CONTACT,
                        runtime.reconcile_external(&identity, &admission.admission),
                    )
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or(AdmissionStatus::Unknown);
                }
                external_admission_evidence(&effect, status)
            })
        });
        Box::pin(std::future::ready(Ok(dispatch)))
            as BoxFuture<'static, Result<Dispatch, SafeFailure>>
    });
    let owner = target.candidate.owner.clone();
    let authority = live.authority.clone();
    let grant = declaration.grant.clone();
    Ok(PreparedCall::Invoke(Box::new(PreparedInvocation {
        supervision: EffectSupervision::Ordinary,
        effect,
        #[cfg(feature = "browser")]
        browser_wait: None,
        ordering: policy,
        transferable: false,
        wait_mode: WaitMode::Owner,
        release_at: None,
        enclosing: None,
        materialize,
        authorize_objects: None,
        authorize: Box::new(move || {
            time::OffsetDateTime::now_utc() < expires_at
                && grant.as_deref().is_none_or(|grant| {
                    authority(
                        &origin,
                        RunUse::Grant {
                            owner: &owner,
                            grant,
                        },
                    )
                })
        }),
        cleanup: Box::new(|| Box::pin(async { true })),
        observe_during_cleanup: false,
        #[cfg(feature = "mcp")]
        mcp_release: None,
    })))
}

fn external_admission_evidence(effect: &EffectFrontier, status: AdmissionStatus) -> EffectEvidence {
    match status {
        AdmissionStatus::Accepted(execution_id) => EffectEvidence {
            disposition: EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Succeeded,
            },
            reply: Some(Arc::new(returned(
                effect
                    .owner
                    .call()
                    .expect("external tool occurrence")
                    .clone(),
                CallDisposition::Retained { execution_id },
            ))),
        }
        .checked(&effect.owner),
        AdmissionStatus::Refused => EffectEvidence::operation(EffectDisposition::NotDispatched),
        AdmissionStatus::Unknown => EffectEvidence::operation(EffectDisposition::UnknownEffect),
    }
}

pub(crate) fn validate_external_result(
    contract: &crate::tools::ExternalContract,
    limit: usize,
    arguments: &serde_json::Value,
    result: &mut crate::tools::ExternalResult,
) -> Result<(), SafeFailure> {
    use crate::tools::{ExternalResult, deferred::deferred_failure};
    use owlagent_core::{BytesValue, Content, MediaSource};
    if crate::json_size::compact_bytes(result, limit).is_none() {
        return Err(deferred_failure("external_result_too_large"));
    }
    match result {
        ExternalResult::Failure => return Ok(()),
        ExternalResult::Success { attachments, .. }
            if !attachments.iter().all(|content| match content {
                Content::Object { .. } => true,
                Content::Image { source, .. }
                | Content::Audio { source, .. }
                | Content::Video { source, .. }
                | Content::Document { source, .. } => {
                    matches!(source, MediaSource::Bytes(BytesValue::Inline(_)))
                }
                _ => false,
            }) =>
        {
            return Err(deferred_failure("external_attachment_invalid"));
        }
        _ => (),
    }
    let projected = (contract.result)(arguments, result)?;
    match result {
        ExternalResult::Success { value, .. } | ExternalResult::Answer(value) => *value = projected,
        ExternalResult::Failure => unreachable!(),
    }
    if crate::json_size::compact_bytes(result, limit).is_none() {
        return Err(deferred_failure("external_result_too_large"));
    }
    Ok(())
}

pub(crate) fn external_reply(call: &CallKey, result: &crate::tools::ExternalResult) -> CallReply {
    use crate::tools::ExternalResult;
    use owlagent_core::Content;
    let structured = |value: &serde_json::Value| Content::Structured {
        role: "tool_result".into(),
        value: value.clone(),
    };
    let content = match result {
        ExternalResult::Success { value, attachments } => std::iter::once(structured(value))
            .chain(attachments.iter().cloned())
            .collect(),
        ExternalResult::Answer(answer) => vec![structured(answer)],
        ExternalResult::Failure => {
            return returned(
                call.clone(),
                CallDisposition::Failed(execution_failure("external_result_unavailable")),
            );
        }
    };
    CallReply::Return(ToolReturnPart {
        call: call.clone(),
        disposition: CallDisposition::Returned,
        content,
        annotations: BTreeMap::new(),
    })
}
