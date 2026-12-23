use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use owlagent_core::{
    CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind, OutputCallPart,
    OutputSettlement, ResponsePart, RetryPromptSource, SafeFailure, ToolCallPart, ToolReturnPart,
    UnansweredCall,
};
use owlagent_model::{ModelFuture, NewGenerationReason};
use serde_json::Value;

use super::{
    EnteredRun,
    bindings::{LiveRun, check_running, interrupted},
    driver::{RunDriver, StepEnd},
    execution::{returned, slot_reply},
    output,
    pipeline::{PreparedCall, json_arguments},
};
use crate::{
    composition::OutputCandidate,
    failure,
    tools::{
        EffectEvidence, ExecutionOwner, OrderingPolicy,
        search::{Control, Forward, SearchError, decode, miss},
        surface::{PreparedSurface, Target},
    },
};

struct Completion {
    slot: UnansweredCall,
    correction_key: String,
    retry_limit: u32,
    required: bool,
    position: u64,
    evidence: EffectEvidence,
}
type Pending = FuturesUnordered<ModelFuture<'static, Completion>>;

#[derive(Default)]
pub(super) struct FunctionState {
    pending: Pending,
    // An exhausted correction fences new sends, without cancelling any owner or in-flight effect.
    pub(super) stop_dispatch: Arc<AtomicBool>,
    receipts: Vec<u64>,
    replies: Vec<CallReply>,
    correction: bool,
    stopped: Option<SafeFailure>,
}

impl RunDriver {
    pub(super) async fn settle_batch(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        parts: &[ResponsePart],
        blocked: Option<SafeFailure>,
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
        let mut state = FunctionState {
            stopped: blocked,
            ..Default::default()
        };
        for call in functions {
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
            let boundary = control.is_some()
                || route.is_some_and(|target| {
                    matches!(
                        target.candidate.tool.declaration.ordering,
                        OrderingPolicy::BatchSequential | OrderingPolicy::Barrier
                    )
                });
            if boundary {
                self.drain_batch(live, &mut state).await?;
            }
            if state.stopped.is_some() {
                self.settle_reply(skipped(&call.key))?;
                continue;
            }
            let result = self
                .admit_call(run, surface, call, control, route, &mut state)
                .await;
            if let Err(error) = result {
                state.stopped.get_or_insert(error);
                self.settle_reply(skipped(&call.key))?;
            }
            if boundary {
                self.drain_batch(live, &mut state).await?;
            }
        }
        self.drain_batch(live, &mut state).await?;
        if state.stopped.is_none() {
            state.stopped =
                check_running(&live.cancellation, live.configuration.limits().deadline).err();
        }
        let steered = !self.pending_inputs.is_empty();
        let end = self
            .settle_outputs(live, &outputs, &mut state, steered)
            .await?;
        self.complete_reply_group(live)?;
        if steered {
            self.incorporate();
        }
        match state.stopped {
            Some(error) => Err(error),
            None => Ok(end),
        }
    }

    async fn settle_outputs(
        &mut self,
        live: &LiveRun,
        outputs: &[&OutputCallPart],
        state: &mut FunctionState,
        steered: bool,
    ) -> Result<StepEnd, SafeFailure> {
        let mut end = StepEnd::Continue(NewGenerationReason::Primary);
        state.recheck_receipts(live);
        if state.stopped.is_some() || state.correction || steered {
            for call in outputs {
                self.settle_reply(ack(&call.key, OutputSettlement::Suppressed))?;
            }
        } else if let Some((selected, unused)) = outputs.split_first() {
            let candidate = json_arguments(selected.arguments.as_ref()).map(|arguments| {
                OutputCandidate::Tool {
                    name: selected.output_name.clone(),
                    arguments,
                }
            });
            let result = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => {
                    state.stopped = Some(error.clone());
                    Err(error)
                },
                result = self.definition.validate_output(candidate) => result,
            };
            state.recheck_receipts(live);
            let suppressed = state.stopped.is_some();
            let reply = match result {
                _ if suppressed => ack(&selected.key, OutputSettlement::Suppressed),
                Ok(accepted) => {
                    end = StepEnd::Completed(Some(accepted));
                    ack(&selected.key, OutputSettlement::Selected)
                }
                Err(error)
                    if output::correctable(&error)
                        && self.retries < self.definition.0.max_output_retries =>
                {
                    self.retries += 1;
                    end = StepEnd::Continue(NewGenerationReason::OutputRetry);
                    retry(
                        &selected.key,
                        RetryPromptSource::Validator,
                        output::CORRECTION_PROMPT,
                    )
                }
                Err(error) => {
                    state.stopped = Some(error.clone());
                    ack(&selected.key, OutputSettlement::Failed(error))
                }
            };
            self.settle_reply(reply)?;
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

    async fn admit_call(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        call: &ToolCallPart,
        control: Option<Control>,
        direct: Option<&Target>,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        let (target, requested, forwarded) = match control {
            Some(Control::Call) => match decode::<Forward>(call.arguments.as_ref()) {
                Ok(forward) if !forward.group.is_empty() && !forward.name.is_empty() => {
                    let Some(target) = surface.member(forward.group, forward.name) else {
                        return self.settle_reply(search_result(&call.key, miss()));
                    };
                    (target, Some(Value::Object(forward.arguments)), true)
                }
                _ => {
                    self.correct(&call.key, "@call_tool", 2, state)?;
                    return Ok(());
                }
            },
            Some(control) => {
                return match surface.directory().query(control, call.arguments.as_ref()) {
                    Ok(value) => self.settle_reply(search_result(&call.key, value)),
                    Err(SearchError::Invalid) => {
                        self.correct(&call.key, &format!("@{}", control.name()), 2, state)
                    }
                    Err(error) => self.settle_reply(returned(
                        call.key.clone(),
                        CallDisposition::Failed(error.failure()),
                    )),
                };
            }
            None => (
                direct.expect("accepted name on frozen surface"),
                json_arguments(call.arguments.as_ref()),
                false,
            ),
        };
        let live = run.live();
        // Review borrows the driver but does not use the correction budget or save cuts.
        let mut corrections = std::mem::take(&mut self.tool_corrections);
        let prepared = pump(
            live,
            Some(state),
            &mut corrections,
            PumpPhase::Finish,
            self.prepare_call(live, target, call, requested, forwarded),
        )
        .await;
        self.tool_corrections = corrections;
        self.commit_completions(state)?;
        let prepared = prepared??;
        if state.stopped.is_some() {
            return self.settle_reply(skipped(&call.key));
        }
        let declaration = &target.candidate.tool.declaration;
        match prepared {
            PreparedCall::Correct => self.correct(
                &call.key,
                &format!("target:{}", target.identity),
                declaration.retry_limit,
                state,
            ),
            PreparedCall::Reply(reply) => {
                if declaration.required {
                    state.stopped = blocking_failure(&reply);
                }
                self.settle_reply(reply)
            }
            PreparedCall::Invoke(invocation) => {
                let wait = self
                    .admit_prepared(live, run.state(), *invocation, Some(state))
                    .await?;
                let slot = self.unanswered_slot(&call.key)?.clone();
                let correction_key = format!("target:{}", target.identity);
                let required = declaration.required;
                let retry_limit = declaration.retry_limit;
                state.pending.push(Box::pin(async move {
                    let (position, evidence) = wait.await;
                    Completion {
                        slot,
                        correction_key,
                        retry_limit,
                        required,
                        position,
                        evidence,
                    }
                }));
                Ok(())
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
        self.settle_reply(reply)
    }

    async fn drain_batch(
        &mut self,
        live: &LiveRun,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        while let Some(result) = state.pending.next().await {
            state.observe(live, &mut self.tool_corrections, result);
            self.commit_completions(state)?;
        }
        Ok(())
    }

    fn fold_ready(&mut self, live: &LiveRun, state: &mut FunctionState) -> Result<(), SafeFailure> {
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
        for reply in batch.replies.drain(..) {
            self.settle_reply(reply)?;
        }
        Ok(())
    }
}

impl FunctionState {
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
            self.stop_dispatch.store(true, Ordering::SeqCst);
            self.stopped.get_or_insert_with(|| error.clone());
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
            slot,
            correction_key,
            retry_limit,
            required,
            position,
            evidence,
        } = completed;
        let mut reply = slot_reply(live, slot, Some(&[position]));
        let owner = live
            .execution
            .ordering
            .as_ref()
            .expect("admitted with Thread ordering")
            .entry(position)
            .owner;
        let receipt = matches!(
            &reply,
            CallReply::Return(ToolReturnPart {
                disposition: CallDisposition::Retained { .. },
                ..
            })
        );
        if receipt {
            self.receipts.push(position);
        }
        let stop = if receipt
            && !required
            && matches!(owner, ExecutionOwner::Runtime | ExecutionOwner::Settled)
        {
            None
        } else if matches!(
            owner,
            ExecutionOwner::Unowned | ExecutionOwner::AdmissionUnknown
        ) || matches!(
            evidence.disposition,
            EffectDisposition::Dispatched | EffectDisposition::UnknownEffect
        ) {
            Some(unresolved_effect())
        } else if matches!(reply, CallReply::Retry { .. }) {
            reply = self.charge_correction(corrections, reply, &correction_key, retry_limit);
            None
        } else if required {
            blocking_failure(&reply)
        } else {
            None
        };
        if self.stopped.is_none() {
            self.stopped = stop;
        }
        self.replies.push(reply);
    }

    pub(super) fn stopped(&self) -> Option<&SafeFailure> {
        self.stopped.as_ref()
    }

    fn recheck_receipts(&mut self, live: &LiveRun) {
        if self.stopped.is_none() && !self.receipts.is_empty() {
            let ordering = live
                .execution
                .ordering
                .as_ref()
                .expect("admitted with Thread ordering");
            if self.receipts.iter().any(|position| {
                matches!(
                    ordering.entry(*position).owner,
                    ExecutionOwner::Unowned | ExecutionOwner::AdmissionUnknown
                )
            }) {
                self.stopped = Some(unresolved_effect());
            }
        }
    }
}

pub(super) enum PumpPhase {
    WaitForBinding,
    AdmitOwner,
    Finish,
}

/// Fold authoritative evidence and fence dispatch before polling another owner. The driver
/// commits the replies after the phase, when its exclusive borrow (review or ACK) ends.
pub(super) async fn pump<T>(
    live: &LiveRun,
    batch: Option<&mut FunctionState>,
    corrections: &mut BTreeMap<String, u32>,
    phase: PumpPhase,
    future: impl Future<Output = T>,
) -> Result<T, SafeFailure> {
    let Some(batch) = batch else {
        return Ok(future.await);
    };
    let mut future = std::pin::pin!(future);
    let mut started = false;
    loop {
        if let Some(error) = batch.stopped() {
            match phase {
                PumpPhase::WaitForBinding => return Err(error.clone()),
                // Never drop an in-flight runtime admission; reconcile its owner first.
                PumpPhase::AdmitOwner if !started => return Err(error.clone()),
                PumpPhase::AdmitOwner | PumpPhase::Finish => (),
            }
        }
        tokio::select! {
            biased;
            Some(completed) = batch.pending.next(), if !batch.pending.is_empty() => {
                batch.observe(live, corrections, completed);
            },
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
fn skipped(call: &CallKey) -> CallReply {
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
