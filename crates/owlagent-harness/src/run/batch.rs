use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use owlagent_core::BoxFuture;
use owlagent_core::{
    CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind, FrontierEvidence,
    OutputCallPart, OutputSettlement, ResponsePart, RetryPromptSource, SafeFailure, ToolCallPart,
    ToolReturnPart, UnansweredCall,
};
use owlagent_model::NewGenerationReason;
use serde_json::Value;

use super::{
    EnteredRun,
    bindings::{LiveRun, check_running, interrupted},
    driver::{ChildPump, RunDriver, StepEnd},
    execution::{returned, slot_reply},
    pipeline::{CallSite, PreparedCall, json_arguments},
};
use crate::{
    composition::{OutputCandidate, OutputIssue},
    failure,
    tools::{
        EffectEvidence, EffectOwner, ExecutionOwner, OrderingPolicy,
        deferred::{CodeActOutput, ReplyPolicy},
        search::{Control, Forward, SearchError, decode, miss},
        surface::{PreparedSurface, Target},
    },
};

struct Completion {
    approved: crate::capability::ApprovedCall,
    slot: UnansweredCall,
    policy: ReplyPolicy,
    position: u64,
    evidence: EffectEvidence,
    #[cfg(feature = "codeact")]
    codeact: Option<super::codeact::FinalOutput>,
}
type Pending = FuturesUnordered<BoxFuture<'static, Completion>>;

#[derive(Default)]
pub(super) struct FunctionState {
    pending: Pending,
    settlements: Vec<crate::capability::RunFact>,
    #[cfg(feature = "codeact")]
    codeact: CodeActBatch,
    pub(super) codeact_output: Option<Arc<CodeActOutput>>,
    #[cfg(feature = "browser")]
    browser_frontiers: Option<(
        super::browser_effect::Requests,
        tokio::sync::mpsc::Receiver<super::browser_effect::BrowserFrontier>,
    )>,
    // An exhausted correction fences new sends, without cancelling any owner or in-flight effect.
    pub(super) stop_dispatch: Arc<AtomicBool>,
    receipts: Vec<u64>,
    replies: Vec<(CallReply, bool)>,
    correction: bool,
    stopped: Option<SafeFailure>,
    policy_stop: Option<SafeFailure>,
    deferred_fence: bool,
    realtime: bool,
}

#[cfg(feature = "codeact")]
#[derive(Default)]
struct CodeActBatch {
    runners: usize,
    channel: Option<(
        super::codeact::Requests,
        tokio::sync::mpsc::Receiver<super::codeact::CallbackRequest>,
    )>,
    available: std::collections::VecDeque<super::codeact::CallbackRequest>,
    active: BTreeMap<u64, (usize, bool)>,
    waits: FuturesUnordered<BoxFuture<'static, super::codeact::CallbackCompletion>>,
}

#[cfg(feature = "codeact")]
impl CodeActBatch {
    fn channel(&mut self) -> super::codeact::Requests {
        self.channel
            .get_or_insert_with(|| tokio::sync::mpsc::channel(16))
            .0
            .clone()
    }

    fn next_ready(&mut self) -> Option<super::codeact::CallbackRequest> {
        let mut blocked = std::collections::BTreeSet::new();
        let index = self.available.iter().position(|request| {
            let parent = request.parent();
            if blocked.contains(&parent) {
                return false;
            }
            if let Some((_, boundary)) = self.active.get(&parent)
                && (*boundary || request.boundary())
            {
                blocked.insert(parent);
                return false;
            }
            true
        })?;
        self.available.remove(index)
    }

    async fn advance(&mut self) -> Option<super::codeact::CallbackCompletion> {
        tokio::select! {
            biased;
            Some(completed) = self.waits.next(), if !self.waits.is_empty() => {
                let parent = completed.request.parent();
                let active = self.active.get_mut(&parent).expect("active nested operation");
                active.0 -= 1;
                if active.0 == 0 { self.active.remove(&parent); }
                Some(completed)
            },
            Some(request) = async {
                match &mut self.channel {
                    Some((_, rx)) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                self.available.push_back(request);
                None
            },
        }
    }

    fn has_work(&self) -> bool {
        !self.waits.is_empty()
            || !self.available.is_empty()
            || self.channel.as_ref().is_some_and(|(_, rx)| !rx.is_empty())
    }
}

pub(super) enum BatchUntil<F> {
    Drained,
    #[cfg(feature = "codeact")]
    CodeActDrained,
    Ready(F),
}

impl<F: Future> BatchUntil<F> {
    async fn ready(self) -> F::Output {
        if let Self::Ready(until) = self {
            until.await
        } else {
            std::future::pending().await
        }
    }
}

impl RunDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "keep dispatch ordering, call fences and settlement in the same loop"
    )]
    pub(super) async fn settle_batch(
        &mut self,
        run: &mut EnteredRun,
        surface: &Arc<PreparedSurface>,
        parts: &[ResponsePart],
        blocked: Option<SafeFailure>,
        #[cfg(feature = "realtime")] call_fences: Option<&[owlagent_model::CancellationToken]>,
    ) -> Result<StepEnd, SafeFailure> {
        let live = &run.live().clone();
        let mut functions = Vec::new();
        let mut outputs = Vec::new();
        for part in parts {
            match part {
                ResponsePart::ToolCall(call) => functions.push(call),
                ResponsePart::OutputCall(call) => outputs.push(call),
                _ => (),
            }
        }
        functions.sort_unstable_by_key(|call| call.key.ordinal);
        outputs.sort_unstable_by_key(|call| call.key.ordinal);
        #[cfg(not(feature = "realtime"))]
        let realtime = false;
        #[cfg(feature = "realtime")]
        let realtime = call_fences.is_some();
        let mut state = FunctionState {
            stopped: blocked,
            realtime,
            ..Default::default()
        };
        #[cfg(feature = "codeact")]
        let graph_siblings = !realtime && functions.len() + outputs.len() > 1;
        let mut deferred_wait = None;
        for call in functions {
            #[cfg(feature = "realtime")]
            if let Some(token) =
                call_fences.and_then(|tokens| tokens.get(call.key.ordinal as usize))
            {
                if token.is_cancelled() {
                    self.settle_reply(skipped(&call.key))?;
                    continue;
                }
                run.set_realtime_call(token.clone());
            }
            if !live.chain.layers.is_empty() && state.stopped.is_none() {
                state.stopped = live
                    .chain
                    .observe(&crate::capability::RunFact::ToolCall {
                        call: call.key.clone(),
                        name: call.tool_name.clone(),
                        arguments_digest: fact_digest(&call.arguments),
                    })
                    .await
                    .err();
            }
            self.fold_ready(live, &mut state)?;
            if state.stopped.is_none() {
                state.stopped =
                    check_running(&live.cancellation, live.configuration.limits().deadline).err();
            }
            if state.stopped.is_some() {
                self.settle_reply(skipped(&call.key))?;
                continue;
            }
            let control = surface.control(&call.tool_name);
            let route = surface.direct(&call.tool_name);
            #[cfg(feature = "codeact")]
            let runner =
                route.is_some_and(|target| target.candidate.tool.codeact_runner().is_some());
            #[cfg(not(feature = "codeact"))]
            let runner = false;
            #[cfg(feature = "codeact")]
            if runner && graph_siblings {
                if let Err(error) = self.reserve_tool_calls(live, 1) {
                    state.stop(error);
                    self.settle_reply(skipped(&call.key))?;
                    continue;
                }
                self.settle_reply(super::pipeline::failed(
                    &call.key,
                    "codeact_requires_sole_call",
                ))?;
                continue;
            }
            let boundary = (realtime && runner)
                || surface.is_gate(&call.tool_name)
                || control.is_some()
                || route.is_some_and(|target| {
                    matches!(
                        target.candidate.tool.declaration.ordering,
                        OrderingPolicy::BatchSequential | OrderingPolicy::Barrier
                    )
                });
            if boundary {
                self.drain_batch(run, &mut state).await?;
            }
            if state.stopped.is_some() {
                self.settle_reply(skipped(&call.key))?;
                continue;
            }
            let blocked = state.deferred_fence || (boundary && self.deferred.is_some());
            let guard = self.steering.wait(crate::steering::WaitKind::Blocker);
            let result = self
                .admit_call(run, surface, call, control, &mut state, blocked)
                .await;
            if self.deferred.is_some() && deferred_wait.is_none() {
                deferred_wait = Some(self.steering.wait(crate::steering::WaitKind::Blocker));
            }
            drop(guard);
            if let Err(error) = result {
                state.stop(error);
                self.settle_reply(skipped(&call.key))?;
            }
            if boundary {
                self.drain_batch(run, &mut state).await?;
                state.deferred_fence |= self.deferred.is_some();
            }
        }
        self.drain_batch(run, &mut state).await?;
        if state.stopped.is_none() {
            state.stopped =
                check_running(&live.cancellation, live.configuration.limits().deadline).err();
        }
        state.recheck_receipts(live);
        if let Some(deferred) = &mut self.deferred {
            deferred.stop.clone_from(&state.policy_stop);
            if let Some(error) = state.stopped {
                return Err(error);
            }
            return self.suspend_deferred(run).await;
        }
        self.finish_batch(live, &outputs, &mut state).await
    }

    pub(super) async fn finish_deferred_batch(
        &mut self,
        live: &LiveRun,
        parts: &[ResponsePart],
        state: &mut FunctionState,
    ) -> Result<StepEnd, SafeFailure> {
        let mut outputs: Vec<_> = parts
            .iter()
            .filter_map(|part| match part {
                ResponsePart::OutputCall(call) if self.unanswered_slot(&call.key).is_ok() => {
                    Some(call)
                }
                _ => None,
            })
            .collect();
        outputs.sort_unstable_by_key(|call| call.key.ordinal);
        if let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &self.history_evidence
            && unanswered.len() != outputs.len()
        {
            return Err(state.stopped.clone().unwrap_or_else(unresolved_effect));
        }
        if state.stopped.is_none()
            && !state.receipts.is_empty()
            && let Err(error) = super::execution::refresh_receipts(live, &state.receipts).await
        {
            state.stop(error);
        }
        self.finish_batch(live, &outputs, state).await
    }

    async fn finish_batch(
        &mut self,
        live: &LiveRun,
        outputs: &[&OutputCallPart],
        state: &mut FunctionState,
    ) -> Result<StepEnd, SafeFailure> {
        let end = self.settle_outputs(live, outputs, state).await?;
        self.capture_reply_group(live).await;
        self.complete_reply_group(live)?;
        self.deferred = None;
        if !live.chain.layers.is_empty()
            && state.stopped.is_none()
            && let Some(owlagent_core::Message::Request(request)) = self.history.messages.last()
        {
            for part in &request.parts {
                let (call, disposition, content) = match part {
                    owlagent_core::RequestPart::ToolReturn(reply)
                        if !matches!(
                            reply.disposition,
                            owlagent_core::CallDisposition::Output(_)
                        ) =>
                    {
                        (&reply.call, Some(reply.disposition.clone()), &reply.content)
                    }
                    owlagent_core::RequestPart::RetryPrompt {
                        call: Some(call),
                        content,
                        ..
                    } if !outputs.iter().any(|output| output.key == *call) => (call, None, content),
                    _ => continue,
                };
                live.chain
                    .observe(&crate::capability::RunFact::ToolResult {
                        call: call.clone(),
                        disposition,
                        content_digest: fact_digest(content),
                    })
                    .await?;
            }
        }
        if matches!(end, StepEnd::Continue(_)) && state.stopped.is_none() {
            self.steering.phase(crate::steering::Phase::BetweenSteps);
        } else if state.stopped.is_some() {
            self.steering.close();
        }
        match state.stopped.clone() {
            Some(error) => Err(error),
            None => Ok(end),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep the single validator and output settlement fence together"
    )]
    async fn settle_outputs(
        &mut self,
        live: &LiveRun,
        outputs: &[&OutputCallPart],
        state: &mut FunctionState,
    ) -> Result<StepEnd, SafeFailure> {
        let mut end = StepEnd::Continue(NewGenerationReason::Primary);
        state.recheck_receipts(live);
        if state.stopped.is_some() || state.correction {
            for call in outputs {
                self.settle_reply(ack(&call.key, OutputSettlement::Suppressed))?;
            }
            return Ok(end);
        }
        let scripted = state.codeact_output.take().filter(|submitted| {
            outputs
                .first()
                .is_none_or(|first| submitted.call.ordinal < first.key.ordinal)
        });
        let (key, candidate, unused, function) = match (scripted, outputs.split_first()) {
            (Some(submitted), _) => {
                let submitted = Arc::unwrap_or_clone(submitted);
                (
                    submitted.call,
                    Some(OutputCandidate::Tool {
                        name: submitted.name,
                        arguments: submitted.arguments,
                    }),
                    outputs,
                    true,
                )
            }
            (None, Some((selected, unused))) => {
                let candidate = json_arguments(selected.arguments.as_ref()).map(|arguments| {
                    OutputCandidate::Tool {
                        name: selected.output_name.clone(),
                        arguments,
                    }
                });
                (selected.key.clone(), candidate, unused, false)
            }
            (None, None) => return Ok(end),
        };
        {
            let result = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => {
                    state.stopped = Some(error.clone());
                    Err(OutputIssue::Fatal(error))
                },
                result = live.chain.around(
                    crate::capability::OutputDraft { candidate, invalid_structured_output: false, ambiguous: false },
                    |draft| self.definition.0.output.accept(draft.candidate),
                ) => result,
            };
            state.recheck_receipts(live);
            let may_continue = !live
                .configuration
                .limits()
                .budget
                .exhausted(&self.recovery.lock().totals());
            let suppressed = state.stopped.is_some()
                || (result.is_ok() && self.steering.close_or_continue(may_continue));
            let reply = match result {
                _ if suppressed => ack(&key, OutputSettlement::Suppressed),
                Ok(accepted) => {
                    end = StepEnd::Completed(Some(accepted));
                    ack(&key, OutputSettlement::Selected)
                }
                Err(OutputIssue::Correct(error))
                    if self.retries < self.definition.0.max_output_retries =>
                {
                    self.retries += 1;
                    end = StepEnd::Continue(NewGenerationReason::OutputRetry);
                    retry(&key, RetryPromptSource::Validator, &error.prompt())
                }
                Err(issue) => {
                    let error = issue.into_failure();
                    state.stopped = Some(error.clone());
                    ack(&key, OutputSettlement::Failed(error))
                }
            };
            if function {
                // This is the existing function slot, not a synthetic model output call.
                // Keep its ordinary return on success or suppression; replace that one reply
                // only when output validation actually produced a correction or error.
                let replacement = match reply {
                    CallReply::Retry { .. } => Some(reply),
                    CallReply::Return(ToolReturnPart {
                        disposition: CallDisposition::Output(OutputSettlement::Failed(error)),
                        ..
                    }) => Some(returned(key, CallDisposition::Failed(error))),
                    CallReply::Return(_) => None,
                };
                if let Some(replacement) = replacement
                    && let Some(FrontierEvidence::Interrupted {
                        completed_replies, ..
                    }) = &mut self.history_evidence
                    && let Some(prior) = completed_replies
                        .iter_mut()
                        .find(|reply| reply.call() == replacement.call())
                {
                    *prior = replacement;
                }
            } else {
                self.settle_reply(reply)?;
            }
            for call in unused {
                self.settle_reply(ack(
                    &call.key,
                    if suppressed {
                        OutputSettlement::Suppressed
                    } else {
                        OutputSettlement::Unused
                    },
                ))?;
            }
        }
        Ok(end)
    }

    fn answer_directory_query(
        &mut self,
        surface: &PreparedSurface,
        call: &ToolCallPart,
        control: Control,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        match surface
            .directory()
            .query(control, call.arguments.as_ref(), usize::MAX)
        {
            Ok(value) => self.settle_reply(search_result(&call.key, value)),
            Err(SearchError::Invalid) => {
                self.correct(&call.key, &format!("@{}", control.name()), 2, state)
            }
            Err(error) => self.settle_reply(returned(
                call.key.clone(),
                CallDisposition::Failed(error.failure()),
            )),
        }
    }

    pub(super) fn reserve_tool_calls(
        &mut self,
        live: &LiveRun,
        cost: u64,
    ) -> Result<(), SafeFailure> {
        let used = self
            .tool_calls
            .checked_add(cost)
            .filter(|total| {
                live.configuration
                    .limits()
                    .budget
                    .tool_calls
                    .is_none_or(|max| *total <= max)
            })
            .ok_or_else(|| {
                failure(
                    ErrorKind::OutputOrLimit,
                    "tool_call_limit",
                    "The tool call budget is exhausted.",
                )
            })?;
        self.tool_calls = used;
        Ok(())
    }

    async fn admit_call(
        &mut self,
        run: &mut EnteredRun,
        surface: &Arc<PreparedSurface>,
        call: &ToolCallPart,
        control: Option<Control>,
        state: &mut FunctionState,
        dispatch_blocked: bool,
    ) -> Result<(), SafeFailure> {
        let gated = surface.is_gate(&call.tool_name);
        self.reserve_tool_calls(run.live(), if gated { 2 } else { 1 })?;
        if let Some(control) = control.filter(|control| *control != Control::Call) {
            return self.answer_directory_query(surface, call, control, state);
        }
        let (target, requested, forwarded) = match resolve_tool(surface, call) {
            Ok(Some(route)) => route,
            Ok(None) => return self.settle_reply(search_result(&call.key, miss())),
            Err(()) => return self.correct(&call.key, "@call_tool", 2, state),
        };
        #[cfg(feature = "otel")]
        let tool = self.otel_operation(crate::otel::Kind::Tool, None);
        #[cfg(feature = "codeact")]
        if let Some(registration) = target.candidate.tool.codeact_runner() {
            if dispatch_blocked {
                return self.settle_reply(skipped(&call.key));
            }
            let selected = super::codeact::FinalOutput::default();
            let requests = state.codeact.channel();
            let chain = run.live().chain.clone();
            let prepared = chain
                .validate_tool(call, target, requested, gated, |args| {
                    self.prepare_codeact(
                        run,
                        state,
                        surface.clone(),
                        target,
                        call,
                        args,
                        forwarded,
                        registration.clone(),
                        requests,
                        selected.clone(),
                        #[cfg(feature = "otel")]
                        tool.as_ref(),
                    )
                })
                .await?;
            return self
                .apply_prepared_with_output(
                    run,
                    surface,
                    call,
                    target,
                    prepared,
                    state,
                    Some(selected),
                    #[cfg(feature = "otel")]
                    tool,
                )
                .await;
        }
        // Review borrows the driver but does not use the correction budget or save cuts.
        let live = run.live();
        let site = CallSite::batch(state.realtime);
        let mut corrections = std::mem::take(&mut self.tool_corrections);
        let prepared = pump(
            self.child_pump(),
            live,
            Some(state),
            &mut corrections,
            PumpPhase::Finish,
            Box::pin(
                live.chain
                    .validate_tool(call, target, requested, gated, |args| {
                        self.prepare_call(
                            live,
                            target,
                            call,
                            args,
                            super::pipeline::occurrence(&call.key, forwarded),
                            site,
                            #[cfg(feature = "otel")]
                            tool.as_ref(),
                        )
                    }),
            ),
        )
        .await;
        self.tool_corrections = corrections;
        self.commit_completions(state)?;
        let prepared = prepared??;
        if state.stopped.is_some() {
            return self.settle_reply(skipped(&call.key));
        }
        if dispatch_blocked && matches!(prepared, PreparedCall::Invoke(_)) {
            return self.apply_reconciled(live, &reply_policy(target), skipped(&call.key), state);
        }
        self.apply_prepared(
            run,
            surface,
            call,
            target,
            prepared,
            state,
            #[cfg(feature = "otel")]
            tool,
        )
        .await
    }

    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_arguments,
            reason = "carry the foreground span with the prepared occurrence"
        )
    )]
    pub(super) async fn apply_prepared(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        call: &ToolCallPart,
        target: &Target,
        prepared: PreparedCall,
        state: &mut FunctionState,
        #[cfg(feature = "otel")] tool: Option<crate::otel::Operation>,
    ) -> Result<(), SafeFailure> {
        self.apply_prepared_with_output(
            run,
            surface,
            call,
            target,
            prepared,
            state,
            #[cfg(feature = "codeact")]
            None,
            #[cfg(feature = "otel")]
            tool,
        )
        .await
    }

    #[cfg_attr(
        any(feature = "codeact", feature = "otel"),
        expect(
            clippy::too_many_arguments,
            reason = "carry the runner candidate alongside its existing invocation slot"
        )
    )]
    async fn apply_prepared_with_output(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        call: &ToolCallPart,
        target: &Target,
        prepared: PreparedCall,
        state: &mut FunctionState,
        #[cfg(feature = "codeact")] codeact: Option<super::codeact::FinalOutput>,
        #[cfg(feature = "otel")] tool: Option<crate::otel::Operation>,
    ) -> Result<(), SafeFailure> {
        let live = run.live();
        let declaration = &target.candidate.tool.declaration;
        match prepared {
            PreparedCall::Correct => self.correct(
                &call.key,
                &format!("target:{}", target.identity),
                declaration.retry_limit,
                state,
            ),
            PreparedCall::Deferred(request) => {
                self.remember_deferred(surface, *request, state.codeact_output.clone())
            }
            PreparedCall::Reply(reply) => {
                self.apply_reconciled(live, &reply_policy(target), reply, state)
            }
            PreparedCall::Invoke(invocation) => {
                let capabilities = run.state();
                let occurrence = match &invocation.effect.owner {
                    EffectOwner::Tool { occurrence, .. } | EffectOwner::External { occurrence } => {
                        occurrence.clone()
                    }
                    _ => return Err(unresolved_effect()),
                };
                live.chain
                    .around(
                        crate::capability::ApprovedCall {
                            occurrence,
                            target: target.identity.clone(),
                        },
                        |approved| async {
                            let wait = self
                                .admit_prepared(live, capabilities, *invocation, Some(state))
                                .await?;
                            let slot = self.unanswered_slot(&call.key)?.clone();
                            let policy = reply_policy(target);
                            #[cfg(feature = "codeact")]
                            if codeact.is_some() {
                                state.codeact.runners += 1;
                            }
                            state.pending.push(Box::pin(async move {
                                let (position, evidence) = wait.await;
                                #[cfg(feature = "otel")]
                                drop(tool);
                                Completion {
                                    approved,
                                    slot,
                                    policy,
                                    position,
                                    evidence,
                                    #[cfg(feature = "codeact")]
                                    codeact,
                                }
                            }));
                            Ok(())
                        },
                    )
                    .await
            }
        }
    }

    fn correct(
        &mut self,
        call: &CallKey,
        target: &str,
        limit: u32,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        let reply = retry(
            call,
            RetryPromptSource::Validator,
            "Correct the arguments for this tool call and try again.",
        );
        let reply = state.charge_correction(&mut self.tool_corrections, reply, target, limit);
        self.persist_policy_stop(state);
        self.settle_reply(reply)
    }

    pub(super) async fn drain_batch(
        &mut self,
        run: &mut EnteredRun,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        self.drive_batch(
            run.live(),
            run.state(),
            state,
            BatchUntil::<std::future::Pending<()>>::Drained,
        )
        .await?;
        // Settle under the driver, outside the effect pump. An observer cannot delay a
        // callback needed by its own enclosing runner or prevent a sibling from settling.
        for fact in std::mem::take(&mut state.settlements) {
            if let Err(error) = run.live().chain.observe(&fact).await {
                state.stop(error);
            }
        }
        #[cfg(feature = "browser")]
        while let Ok(observation) = self.browser_observations.1.try_recv() {
            self.emit_browser_observation(observation);
        }
        Ok(())
    }

    /// Admit an already-prepared browser operation even while another call is waiting
    /// for a Thread-wide predecessor. Otherwise the predecessor can depend on the
    /// browser operation this driver has not yet activated.
    pub(super) async fn drive_batch<T>(
        &mut self,
        live: &LiveRun,
        capability_state: &crate::capability::CapabilityState,
        state: &mut FunctionState,
        until: BatchUntil<impl Future<Output = T>>,
    ) -> Result<Option<T>, SafeFailure> {
        #[cfg(not(any(feature = "browser", feature = "codeact")))]
        let _ = capability_state;
        let admitting = matches!(&until, BatchUntil::Ready(_));
        #[cfg(feature = "codeact")]
        let runners_only = matches!(&until, BatchUntil::CodeActDrained);
        let mut until = std::pin::pin!(until.ready());
        let children = self.child_pump();
        loop {
            children.drain_ready().await;
            #[cfg(feature = "codeact")]
            if runners_only && state.codeact.runners == 0 {
                break;
            }
            #[cfg(feature = "codeact")]
            let nested_work = state.codeact.has_work();
            #[cfg(not(feature = "codeact"))]
            let nested_work = false;
            if !(admitting || !state.pending.is_empty() || nested_work) {
                break;
            }
            if admitting && let Some(error) = state.stopped() {
                return Err(error.clone());
            }
            #[cfg(feature = "codeact")]
            if let Some(request) = state.codeact.next_ready() {
                let parent = request.parent();
                let sequential = request.boundary();
                if let Some(wait) =
                    Box::pin(self.admit_codeact_callback(live, capability_state, state, request))
                        .await
                {
                    let active = state.codeact.active.entry(parent).or_default();
                    active.0 += 1;
                    active.1 = sequential;
                    state.codeact.waits.push(wait);
                }
                continue;
            }
            let advance_codeact = async {
                #[cfg(feature = "codeact")]
                return state.codeact.advance().await;
                #[cfg(not(feature = "codeact"))]
                std::future::pending::<()>().await;
            };
            #[cfg(feature = "browser")]
            let result = tokio::select! {
                biased;
                Some(observation) = self.browser_observations.1.recv() => {
                    self.emit_browser_observation(observation);
                    continue;
                }
                () = children.forward() => continue,
                Some(result) = state.pending.next(), if !state.pending.is_empty() => result,
                Some(request) = async {
                    match &mut state.browser_frontiers {
                        Some((_, requests)) => requests.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Err(error) = self.activate_browser_frontier(live, capability_state, state, request).await {
                        state.stop(error);
                    }
                    continue;
                },
                completed = advance_codeact => {
                    #[cfg(feature = "codeact")]
                    if let Some(completed) = completed {
                        state.observe_callback(completed);
                    }
                    #[cfg(not(feature = "codeact"))]
                    let () = completed;
                    continue;
                },
                value = &mut until => return Ok(Some(value)),
            };
            #[cfg(not(feature = "browser"))]
            let result = tokio::select! {
                biased;
                () = children.forward() => continue,
                Some(result) = state.pending.next(), if !state.pending.is_empty() => result,
                completed = advance_codeact => {
                    #[cfg(feature = "codeact")]
                    if let Some(completed) = completed {
                        state.observe_callback(completed);
                    }
                    #[cfg(not(feature = "codeact"))]
                    let () = completed;
                    continue;
                },
                value = &mut until => return Ok(Some(value)),
            };
            state.observe(live, &mut self.tool_corrections, result);
            self.commit_completions(state)?;
        }
        Ok(None)
    }

    pub(super) fn fold_ready(
        &mut self,
        live: &LiveRun,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        while let Some(Some(result)) = state.pending.next().now_or_never() {
            state.observe(live, &mut self.tool_corrections, result);
            self.commit_completions(state)?;
        }
        Ok(())
    }

    pub(super) fn commit_completions(
        &mut self,
        batch: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        self.persist_policy_stop(batch);
        for (reply, unknown) in batch.replies.drain(..) {
            // A deferred continuation must reconcile an unknown effect against its original slot.
            if !unknown || self.deferred.is_none() {
                self.settle_reply(reply)?;
            }
        }
        if let Some(deferred) = &mut self.deferred {
            deferred.codeact_output.clone_from(&batch.codeact_output);
        }
        Ok(())
    }
    fn persist_policy_stop(&mut self, state: &FunctionState) {
        if let Some(batch) = &mut self.deferred {
            batch.stop.clone_from(&state.policy_stop);
        }
    }

    pub(super) fn apply_reconciled(
        &mut self,
        live: &LiveRun,
        policy: &ReplyPolicy,
        reply: CallReply,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        state.track_receipt(live, &reply);
        let reply = state.fold_reply(&mut self.tool_corrections, policy, reply);
        self.persist_policy_stop(state);
        self.settle_reply(reply)
    }
}

fn input_frozen(reply: Option<&CallReply>) -> bool {
    matches!(reply, Some(CallReply::Return(part)) if matches!(&part.disposition,
        CallDisposition::Failed(error) if error.code == crate::environment::INPUT_FROZEN
            && error.effect == Some(EffectDisposition::UnknownEffect)))
}

pub(super) fn reply_policy(target: &Target) -> ReplyPolicy {
    let declaration = &target.candidate.tool.declaration;
    ReplyPolicy {
        correction_key: format!("target:{}", target.identity),
        retry_limit: declaration.retry_limit,
        required: declaration.required,
    }
}

impl FunctionState {
    fn record_settlement(
        &mut self,
        approved: crate::capability::ApprovedCall,
        effect: EffectDisposition,
        reply: Option<&CallReply>,
    ) {
        self.settlements
            .push(crate::capability::RunFact::ExecutionSettled {
                occurrence: approved.occurrence,
                target: approved.target,
                effect,
                disposition: match reply {
                    Some(CallReply::Return(reply)) => Some(reply.disposition.clone()),
                    _ => None,
                },
            });
    }
    #[cfg(feature = "browser")]
    pub(super) fn browser_frontiers(&mut self) -> super::browser_effect::Requests {
        self.browser_frontiers
            .get_or_insert_with(|| tokio::sync::mpsc::channel(16))
            .0
            .clone()
    }
    pub(super) fn restored(
        live: &LiveRun,
        evidence: Option<&FrontierEvidence>,
        stopped: Option<SafeFailure>,
    ) -> Self {
        let mut state = Self {
            policy_stop: stopped.clone(),
            stopped,
            ..Default::default()
        };
        if let Some(FrontierEvidence::Interrupted {
            completed_replies, ..
        }) = evidence
        {
            for reply in completed_replies {
                state.correction |= matches!(reply, CallReply::Retry { .. });
                if super::deferred::unresolved_reply(reply) {
                    state.stop(unresolved_effect());
                }
                state.track_receipt(live, reply);
            }
        }
        state
    }

    #[cfg(feature = "codeact")]
    pub(super) fn complete_callback(
        &mut self,
        request: super::codeact::CallbackRequest,
        policy: &ReplyPolicy,
        reply: &CallReply,
    ) {
        if policy.required
            && !matches!(reply, CallReply::Retry { .. })
            && let Some(error) = blocking_failure(reply)
        {
            self.stop_for_policy(error);
        }
        if self.stopped.is_some() {
            request.abort();
        } else {
            request.finish_reply(Some(reply));
        }
    }

    #[cfg(feature = "codeact")]
    fn observe_callback(&mut self, completed: super::codeact::CallbackCompletion) {
        let super::codeact::CallbackCompletion {
            approved,
            request,
            policy,
            evidence,
        } = completed;
        self.record_settlement(approved, evidence.disposition, evidence.reply.as_deref());
        request.observe_effect(
            evidence.disposition,
            input_frozen(evidence.reply.as_deref()),
        );
        if let Some(reply) = evidence.reply {
            self.complete_callback(request, &policy, &reply);
        } else if policy.required {
            self.stop_for_policy(unresolved_effect());
            request.abort();
        } else {
            request.finish_reply(None);
        }
    }

    fn track_receipt(&mut self, live: &LiveRun, reply: &CallReply) {
        let CallReply::Return(ToolReturnPart {
            disposition: CallDisposition::Retained { execution_id },
            call,
            ..
        }) = reply
        else {
            return;
        };
        let entries = live
            .execution
            .ordering
            .as_ref()
            .map_or_default(|ordering| ordering.entries_for_call(&live.identity.history, call));
        if let Some(entry) = entries.iter().find(|entry| {
            entry
                .receipt
                .as_ref()
                .is_some_and(|receipt| &receipt.execution == execution_id)
        }) {
            if !self.receipts.contains(&entry.position) {
                self.receipts.push(entry.position);
            }
        } else if !entries
            .iter()
            .any(|entry| matches!(entry.admission.owner, EffectOwner::External { .. }))
        {
            self.stop(unresolved_effect());
        }
    }

    fn fold_reply(
        &mut self,
        corrections: &mut BTreeMap<String, u32>,
        policy: &ReplyPolicy,
        reply: CallReply,
    ) -> CallReply {
        if matches!(reply, CallReply::Retry { .. }) {
            self.charge_correction(
                corrections,
                reply,
                &policy.correction_key,
                policy.retry_limit,
            )
        } else {
            if policy.required
                && let Some(error) = blocking_failure(&reply)
            {
                self.stop_for_policy(error);
            }
            reply
        }
    }

    fn stop_for_policy(&mut self, error: SafeFailure) {
        self.policy_stop.get_or_insert_with(|| error.clone());
        self.stop(error);
    }

    fn charge_correction(
        &mut self,
        corrections: &mut BTreeMap<String, u32>,
        reply: CallReply,
        target: &str,
        limit: u32,
    ) -> CallReply {
        let count = corrections.entry(target.to_owned()).or_default();
        if *count < limit {
            *count += 1;
            self.correction = true;
            reply
        } else {
            let error = failure(
                ErrorKind::ToolOrExecution,
                "tool_retry_limit",
                "The tool correction budget is exhausted.",
            );
            self.stop_for_policy(error.clone());
            returned(reply.call().clone(), CallDisposition::Failed(error))
        }
    }

    fn observe(
        &mut self,
        live: &LiveRun,
        corrections: &mut BTreeMap<String, u32>,
        completed: Completion,
    ) {
        let Completion {
            approved,
            slot,
            policy,
            position,
            evidence,
            #[cfg(feature = "codeact")]
            codeact,
        } = completed;
        let positions = [position];
        #[cfg(feature = "codeact")]
        let callback_positions = codeact.is_some().then(|| {
            self.codeact.runners -= 1;
            live.execution
                .ordering
                .as_ref()
                .expect("CodeAct ordering")
                .entries_for_call(&live.identity.history, &slot.key)
                .into_iter()
                .filter(|entry| entry.position == position || entry.parent == Some(position))
                .map(|entry| entry.position)
                .collect::<Vec<_>>()
        });
        #[cfg(feature = "codeact")]
        let positions = callback_positions.as_deref().unwrap_or(&positions);
        #[cfg(not(feature = "codeact"))]
        let positions = &positions;
        let reply = slot_reply(live, slot, Some(positions));
        #[cfg(feature = "codeact")]
        if matches!(&reply, CallReply::Return(part) if part.disposition == CallDisposition::Returned)
            && let Some(candidate) =
                codeact.and_then(|result| result.lock().expect("CodeAct output").take())
            && self
                .codeact_output
                .as_ref()
                .is_none_or(|prior| candidate.call.ordinal < prior.call.ordinal)
        {
            self.codeact_output = Some(candidate);
        }
        let owner = live
            .execution
            .ordering
            .as_ref()
            .expect("admitted with Thread ordering")
            .entry(position)
            .owner;
        self.track_receipt(live, &reply);
        let live_receipt = matches!(&reply, CallReply::Return(part)
            if matches!(part.disposition, CallDisposition::Retained { .. }))
            && matches!(owner, ExecutionOwner::Runtime | ExecutionOwner::Settled);
        let unknown = !live_receipt
            && (matches!(
                owner,
                ExecutionOwner::Unowned | ExecutionOwner::AdmissionUnknown
            ) || matches!(
                evidence.disposition,
                EffectDisposition::Dispatched | EffectDisposition::UnknownEffect
            ));
        // The general ledger marks every unresolved disposition Unowned. The exact
        // original completion can still prove that only the Desktop input needs
        // Host reconciliation; an owner loss never produces this reply.
        let recoverable_input =
            input_frozen(evidence.reply.as_deref()) && input_frozen(Some(&reply));
        let reply = if unknown && !recoverable_input {
            let mut failure = unresolved_effect();
            failure.effect = Some(EffectDisposition::UnknownEffect);
            self.stop(failure);
            reply
        } else if recoverable_input {
            reply
        } else {
            self.fold_reply(corrections, &policy, reply)
        };
        self.record_settlement(approved, evidence.disposition, Some(&reply));
        self.replies.push((reply, unknown));
    }

    pub(super) fn stop(&mut self, error: SafeFailure) {
        self.stop_dispatch.store(true, Ordering::SeqCst);
        self.stopped.get_or_insert(error);
    }

    pub(super) fn stopped(&self) -> Option<&SafeFailure> {
        self.stopped.as_ref()
    }

    pub(super) fn recheck_receipts(&mut self, live: &LiveRun) {
        if self.stopped.is_none() && !self.receipts.is_empty() {
            let ordering = live
                .execution
                .ordering
                .as_ref()
                .expect("admitted with Thread ordering");
            if self.receipts.iter().any(|position| {
                let entry = ordering.entry(*position);
                (entry.producing_run != live.identity.run_id
                    && !super::execution::recovery_authorized(live, &entry))
                    || match entry.owner {
                        ExecutionOwner::Settled => false,
                        ExecutionOwner::Runtime => live.execution.runtime.is_none(),
                        _ => true,
                    }
            }) {
                self.stop(unresolved_effect());
            }
        }
    }
}

pub(super) enum PumpPhase {
    AdmitOwner,
    Finish,
}

/// Fold authoritative evidence and fence dispatch before polling another owner. The driver
/// commits the replies after the phase, when its exclusive borrow (review or ACK) ends.
pub(super) async fn pump<T>(
    children: ChildPump,
    live: &LiveRun,
    batch: Option<&mut FunctionState>,
    corrections: &mut BTreeMap<String, u32>,
    phase: PumpPhase,
    future: impl Future<Output = T>,
) -> Result<T, SafeFailure> {
    let Some(batch) = batch else {
        let mut future = std::pin::pin!(future);
        loop {
            tokio::select! {
                result = &mut future => return Ok(result),
                () = children.forward() => (),
            }
        }
    };
    let mut future = std::pin::pin!(future);
    let mut started = false;
    loop {
        if let Some(error) = batch.stopped() {
            match phase {
                // Never drop an in-flight runtime admission; reconcile its owner first.
                PumpPhase::AdmitOwner if !started => return Err(error.clone()),
                PumpPhase::AdmitOwner | PumpPhase::Finish => (),
            }
        }
        let advance_codeact = async {
            #[cfg(feature = "codeact")]
            return batch.codeact.advance().await;
            #[cfg(not(feature = "codeact"))]
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            Some(completed) = batch.pending.next(), if !batch.pending.is_empty() => {
                batch.observe(live, corrections, completed);
            },
            completed = advance_codeact => {
                #[cfg(feature = "codeact")]
                if let Some(completed) = completed {
                    batch.observe_callback(completed);
                }
                #[cfg(not(feature = "codeact"))]
                let () = completed;
            },
            () = children.forward() => (),
            result = std::future::poll_fn(|cx| {
                started = true;
                future.as_mut().poll(cx)
            }) => return Ok(result),
        }
    }
}

fn unresolved_effect() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_effect_unresolved",
        "A tool has no authorized completion or foreground receipt.",
    )
}

fn blocking_failure(reply: &CallReply) -> Option<SafeFailure> {
    match reply {
        CallReply::Return(ToolReturnPart {
            disposition: CallDisposition::Returned,
            ..
        }) => None,
        CallReply::Return(ToolReturnPart {
            disposition: CallDisposition::Failed(error),
            ..
        }) => Some(error.clone()),
        _ => Some(failure(
            ErrorKind::ToolOrExecution,
            "required_tool_failed",
            "A required tool did not return a completed result.",
        )),
    }
}

fn ack(call: &CallKey, settlement: OutputSettlement) -> CallReply {
    returned(call.clone(), CallDisposition::Output(settlement))
}
impl crate::capability::chain::Chain {
    pub(super) async fn validate_tool<F: Future<Output = Result<PreparedCall, SafeFailure>>>(
        &self,
        call: &ToolCallPart,
        target: &Target,
        arguments: Option<Value>,
        gated: bool,
        terminal: impl FnOnce(Option<Value>) -> F,
    ) -> Result<PreparedCall, SafeFailure> {
        self.validate_or_checkpoint(
            &call.key,
            &target.identity,
            arguments,
            gated,
            |message| {
                Ok(PreparedCall::Reply(CallReply::Return(ToolReturnPart {
                    call: call.key.clone(),
                    disposition: CallDisposition::Skipped {
                        reason: "validation_checkpoint".into(),
                    },
                    content: vec![Content::Text(message)],
                    annotations: BTreeMap::new(),
                })))
            },
            terminal,
        )
        .await
    }
}
pub(super) fn skipped(call: &CallKey) -> CallReply {
    returned(
        call.clone(),
        CallDisposition::Skipped {
            reason: "batch_stopped".into(),
        },
    )
}
fn retry(call: &CallKey, source: RetryPromptSource, message: &str) -> CallReply {
    CallReply::Retry {
        call: call.clone(),
        source,
        content: vec![Content::Text(message.into())],
        annotations: BTreeMap::new(),
    }
}
fn search_result(call: &CallKey, value: Value) -> CallReply {
    CallReply::Return(ToolReturnPart {
        call: call.clone(),
        disposition: CallDisposition::Returned,
        content: vec![Content::Structured {
            role: "tool_search".into(),
            value,
        }],
        annotations: BTreeMap::new(),
    })
}

pub(super) fn resolved_tool<'a>(
    surface: &'a PreparedSurface,
    call: &ToolCallPart,
) -> Option<(&'a Target, Option<Value>, bool)> {
    resolve_tool(surface, call).ok().flatten()
}

type ResolvedTool<'a> = (&'a Target, Option<Value>, bool);

pub(super) fn resolve_tool<'a>(
    surface: &'a PreparedSurface,
    call: &ToolCallPart,
) -> Result<Option<ResolvedTool<'a>>, ()> {
    if surface.is_gate(&call.tool_name) {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Gate {
            tool_name: String,
            args_json: String,
        }
        let proposal = decode::<Gate>(call.arguments.as_ref()).map_err(|_| ())?;
        serde_json::from_str::<super::output::UniqueJson>(&proposal.args_json).map_err(|_| ())?;
        let args: Value = serde_json::from_str(&proposal.args_json).map_err(|_| ())?;
        if !args.is_object() {
            return Err(());
        }
        return Ok(surface
            .gated(&proposal.tool_name)
            .map(|target| (target, Some(args), true)));
    }
    if surface.control(&call.tool_name) == Some(Control::Call) {
        let forward = decode::<Forward>(call.arguments.as_ref()).map_err(|_| ())?;
        if forward.group.is_empty() || forward.name.is_empty() {
            return Err(());
        }
        Ok(surface
            .member(forward.group, forward.name)
            .map(|target| (target, Some(Value::Object(forward.arguments)), true)))
    } else {
        Ok(surface
            .direct(&call.tool_name)
            .map(|target| (target, json_arguments(call.arguments.as_ref()), false)))
    }
}

fn fact_digest(value: &impl serde::Serialize) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(
        serde_json::to_vec(value).expect("serializable call evidence"),
    ))
}
