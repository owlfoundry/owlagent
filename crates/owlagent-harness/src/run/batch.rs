use std::{collections::BTreeMap, future::Future};

use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use owlagent_core::{
    CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind, OutputCallPart,
    OutputSettlement, ResponsePart, RetryPromptSource, SafeFailure, ToolCallPart, ToolReturnPart,
};
use owlagent_model::{ModelFuture, NewGenerationReason};
use serde_json::Value;

use super::{
    EnteredRun,
    bindings::{LiveRun, check_running, interrupted},
    driver::{RunDriver, StepEnd},
    execution::returned,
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

type Completion = (CallKey, bool, u64, EffectEvidence);
type Pending = FuturesUnordered<ModelFuture<'static, Completion>>;

#[derive(Default)]
struct FunctionState {
    pending: Pending,
    ready: Vec<Completion>,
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
            state.poll_ready();
            self.fold_completions(live, &mut state)?;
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
        if state.stopped.is_some() || state.correction || steered {
            for call in outputs {
                self.settle_reply(ack(&call.key, OutputSettlement::Suppressed))?;
            }
        } else if let Some((selected, unused)) = outputs.split_first() {
            let mut interrupted_output = false;
            let candidate = json_arguments(selected.arguments.as_ref()).map(|arguments| {
                OutputCandidate::Tool {
                    name: selected.output_name.clone(),
                    arguments,
                }
            });
            let result = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => {
                    interrupted_output = true;
                    state.stopped = Some(error.clone());
                    Err(error)
                },
                result = self.definition.validate_output(candidate) => result,
            };
            let reply = match result {
                Ok(accepted) => {
                    end = StepEnd::Completed(Some(accepted));
                    ack(&selected.key, OutputSettlement::Selected)
                }
                Err(_) if state.stopped.is_some() => {
                    ack(&selected.key, OutputSettlement::Suppressed)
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
                    if interrupted_output {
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
        let prepared = pump(
            &mut state.pending,
            &mut state.ready,
            self.prepare_call(live, target, call, requested, forwarded),
        )
        .await?;
        self.fold_completions(live, state)?;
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
                let wait = pump(
                    &mut state.pending,
                    &mut state.ready,
                    self.admit_prepared(live, run.state(), *invocation),
                )
                .await?;
                let key = call.key.clone();
                let required = declaration.required;
                state.pending.push(Box::pin(async move {
                    let (position, evidence) = wait.await;
                    (key, required, position, evidence)
                }));
                self.fold_completions(live, state)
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
        let count = self.tool_corrections.entry(target.to_owned()).or_default();
        let reply = if *count < limit {
            *count += 1;
            state.correction = true;
            retry(
                call,
                RetryPromptSource::Validator,
                "Correct the arguments for this tool call and try again.",
            )
        } else {
            let error = failure(
                ErrorKind::ToolOrExecution,
                "tool_retry_limit",
                "The tool correction budget is exhausted.",
            );
            state.stopped = Some(error.clone());
            returned(call.clone(), CallDisposition::Failed(error))
        };
        self.settle_reply(reply)
    }

    async fn drain_batch(
        &mut self,
        live: &LiveRun,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        while let Some(result) = state.pending.next().await {
            state.ready.push(result);
            self.fold_completions(live, state)?;
        }
        self.fold_completions(live, state)
    }

    fn fold_completions(
        &mut self,
        live: &LiveRun,
        state: &mut FunctionState,
    ) -> Result<(), SafeFailure> {
        for (call, required, position, evidence) in state.ready.drain(..) {
            let reply = self.resolve_slot(live, &call, &[position])?;
            let owner = live
                .execution
                .ordering
                .as_ref()
                .expect("admitted with Thread ordering")
                .entry(position)
                .owner;
            let known_receipt =
                matches!(
                    &reply,
                    CallReply::Return(ToolReturnPart {
                        disposition: CallDisposition::Retained { .. },
                        ..
                    })
                ) && matches!(owner, ExecutionOwner::Runtime | ExecutionOwner::Settled);
            let stop = if known_receipt && !required {
                None
            } else if matches!(
                owner,
                ExecutionOwner::Unowned | ExecutionOwner::AdmissionUnknown
            ) || matches!(
                evidence.disposition,
                EffectDisposition::Dispatched | EffectDisposition::UnknownEffect
            ) {
                Some(failure(
                    ErrorKind::ToolOrExecution,
                    "tool_effect_unresolved",
                    "A tool has no authorized completion or foreground receipt.",
                ))
            } else if required {
                blocking_failure(&reply)
            } else {
                None
            };
            if state.stopped.is_none() {
                state.stopped = stop;
            }
        }
        Ok(())
    }
}

impl FunctionState {
    fn poll_ready(&mut self) {
        while let Some(Some(result)) = self.pending.next().now_or_never() {
            self.ready.push(result);
        }
    }
}

/// Poll owned foreground operations during later preparation/admission, without a second driver.
async fn pump<T>(
    pending: &mut Pending,
    completed: &mut Vec<Completion>,
    future: impl Future<Output = T>,
) -> T {
    let mut future = std::pin::pin!(future);
    loop {
        tokio::select! {
            biased;
            result = pending.next(), if !pending.is_empty() => {
                if let Some(result) = result { completed.push(result); }
            },
            result = &mut future => return result,
        }
    }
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
