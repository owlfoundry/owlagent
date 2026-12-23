use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Instant,
};

use owlagent_core::{
    CallKey, CanonicalHistory, Content, ContributionKey, EffectDisposition, ErrorKind, Message,
    ModelAttemptId, ModelRequest, ModelResponse, RequestPart, ResponseId, ResponsePart,
    ResponseStatus, RetryPromptSource, SafeFailure, UsageRecordId, validate_history,
};
use owlagent_model::{
    CancellationToken, FinishReason, GenerationBinding, NewGenerationReason, OutputRequirement,
    PreparedModelRequest, ProjectionOptions, ResponseCandidate, TransientInstruction, prepare,
};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};

use super::{
    AttemptFacts, BoundRun, CleanupIssue, EnteredRun, EventHeader, HarnessObservation,
    HarnessRunResult, HarnessRunResultEvent, ModelRequestFacts, ModelResponseFacts, RunDisposition,
    RunIdentity, RunInput, RunOutcome, StepFacts,
    bindings::{check_running, interrupted},
    generation::{usage_limit, validate_attribution},
    output,
    step::{Entry, Exit},
    stream::Finished,
};
use crate::{
    capability::CapabilityId,
    composition::{AcceptedOutput, AgentDefinition},
    failure,
    usage::{Reporters, Reporting, UsageRecoveryHandle, display_chunks, measure},
};

type Observed = (EventHeader, HarnessObservation);

pub(super) struct RunDriver {
    definition: AgentDefinition,
    identity: RunIdentity,
    bound: Option<Result<BoundRun, RunDisposition>>,
    cancellation: CancellationToken,
    deadline: Option<Instant>,
    pub(super) recovery: UsageRecoveryHandle,
    pub(super) issues: Vec<CleanupIssue>,
    history: CanonicalHistory,
    tx: mpsc::Sender<Observed>,
    finish: oneshot::Sender<Finished>,
    sequence: u64,
    tail: VecDeque<Observed>,
    delivery_interrupted: bool,
    reporting: Reporting,
    displayed: u64,
}

impl RunDriver {
    #[expect(
        clippy::too_many_arguments,
        reason = "the lazy stream passes its owned launch inputs once"
    )]
    pub(super) fn new(
        definition: AgentDefinition,
        identity: RunIdentity,
        input: RunInput,
        bound: Result<BoundRun, RunDisposition>,
        cancellation: CancellationToken,
        recovery: UsageRecoveryHandle,
        tx: mpsc::Sender<Observed>,
        finish: oneshot::Sender<Finished>,
    ) -> Self {
        let history = CanonicalHistory {
            scope: identity.history.clone(),
            messages: vec![Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: input.key,
                    content: input.content,
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            })],
        };
        let deadline = bound
            .as_ref()
            .ok()
            .and_then(|bound| bound.live.configuration.limits().deadline);
        Self {
            definition,
            identity,
            bound: Some(bound),
            cancellation,
            deadline,
            recovery,
            issues: Vec::new(),
            history,
            tx,
            finish,
            sequence: 0,
            tail: VecDeque::new(),
            delivery_interrupted: false,
            reporting: Reporting::default(),
            displayed: 0,
        }
    }

    pub(super) async fn drive(mut self) {
        let (outcome, output) = Box::pin(self.execute()).await;
        let output = matches!(outcome.disposition(), RunDisposition::Completed)
            .then_some(output)
            .flatten();
        let public_view = output
            .as_ref()
            .and_then(|accepted| accepted.public_view().cloned());
        self.recovery.lock().pending.cleanup = outcome.cleanup_issues().to_vec();
        let (usage, usage_snapshot, pending) = {
            let ledger = self.recovery.lock();
            (ledger.totals(), ledger.snapshot.clone(), ledger.pending())
        };
        let event = HarnessRunResultEvent {
            header: header(
                &self.identity,
                &mut self.sequence,
                OffsetDateTime::now_utc(),
            ),
            result: HarnessRunResult {
                outcome,
                output,
                public_view,
                history: public_history(self.history),
                usage,
                usage_snapshot,
                pending,
                post_run: None,
            },
        };
        drop(self.tx);
        let _ = self.finish.send(Finished {
            tail: self.tail,
            event,
        });
    }

    async fn execute(&mut self) -> (RunOutcome, Option<AcceptedOutput>) {
        let bound = match self.bound.take().expect("drive once") {
            Ok(bound) => bound,
            Err(disposition) => {
                return (
                    RunOutcome::prestart(self.identity.clone(), disposition),
                    None,
                );
            }
        };
        let mut entered = match bound.enter().await {
            Ok(entered) => entered,
            Err(outcome) => return (*outcome, None),
        };
        let result = if let Err(error) = self.preflight(&entered) {
            Err(error)
        } else {
            self.emit(HarnessObservation::RunStarted, true).await;
            self.steps(&mut entered).await
        };
        let disposition = self.disposition(result.as_ref().err());
        let output = result.ok().flatten();
        let reporters = entered.live().reporters.clone();
        let required = entered.live().configuration.requires_usage_reporting();
        let mut outcome = entered
            .exit_with(disposition, std::mem::take(&mut self.issues))
            .await;
        if !matches!(outcome.disposition(), RunDisposition::Completed)
            || !outcome.cleanup_issues().is_empty()
        {
            self.report_usage(&reporters, required, true).await;
            outcome.add_cleanup(std::mem::take(&mut self.issues));
        }
        (outcome, output)
    }

    fn preflight(&self, run: &EnteredRun) -> Result<(), SafeFailure> {
        check_running(&self.cancellation, self.deadline)?;
        if run.live().configuration.deferred_tools() {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "unsupported_tool_surface",
                "Deferred tools are not available in this Run driver.",
            ));
        }
        if run.live().model.model.recovery_plan().is_some() {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "model_recovery_unsupported",
                "This Run driver requires one bound model route without recovery wrappers.",
            ));
        }
        let Message::Request(first) = &self.history.messages[0] else {
            unreachable!("fresh input")
        };
        let RequestPart::UserInput { input, content, .. } = &first.parts[0] else {
            unreachable!("fresh input")
        };
        if input.source.as_str().is_empty()
            || input.input_id.as_str().is_empty()
            || content.is_empty()
        {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "invalid_run_input",
                "Fresh input requires a semantic identity and content.",
            ));
        }
        validate_attribution(run.live())?;
        self.check_history()
    }

    async fn steps(&mut self, run: &mut EnteredRun) -> Result<Option<AcceptedOutput>, SafeFailure> {
        let limit = self.definition.0.max_output_retries;
        let mut retries = 0;
        loop {
            check_running(&self.cancellation, self.deadline)?;
            let reason = if retries == 0 {
                NewGenerationReason::Primary
            } else {
                NewGenerationReason::OutputRetry
            };
            let mut step = StepFacts {
                ordinal: retries,
                reason,
                disposition: None,
            };
            let mut entered = 0;
            let issue_base = self.issues.len();
            let result = match run.hooks(Entry::Step(&step), Some(&mut entered)).await {
                Ok(()) => self.step(run, &step).await,
                Err(error) => Err(StepFailure::Run(error)),
            };
            step.disposition =
                Some(self.disposition(result.as_ref().err().map(StepFailure::failure)));
            run.unwind(Exit::Step(&step), entered, &mut self.issues)
                .await;
            match result {
                Err(StepFailure::Run(error)) => return Err(error),
                Ok(value) => return Ok(value),
                Err(StepFailure::Output(error)) => {
                    if self.has_required_cleanup(issue_base)
                        || !output::correctable(&error)
                        || retries == limit
                    {
                        return Err(error);
                    }
                    check_running(&self.cancellation, self.deadline)?;
                    if run
                        .live()
                        .configuration
                        .limits()
                        .budget
                        .exhausted(self.recovery.lock().totals())
                    {
                        return Err(usage_limit());
                    }
                    self.reporting.resume();
                    retries += 1;
                    self.history.messages.push(Message::Request(ModelRequest {
                        parts: vec![RequestPart::RetryPrompt {
                            call: None,
                            source: RetryPromptSource::Validator,
                            content: vec![Content::Text(output::CORRECTION_PROMPT.into())],
                            annotations: BTreeMap::new(),
                        }],
                        annotations: BTreeMap::new(),
                    }));
                    self.emit(
                        HarnessObservation::Recovery {
                            retry: retries,
                            limit,
                            reason: NewGenerationReason::OutputRetry,
                        },
                        true,
                    )
                    .await;
                }
            }
        }
    }

    async fn step(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
    ) -> Result<Option<AcceptedOutput>, StepFailure> {
        let prepared = self.prepare(run)?;
        if run
            .live()
            .configuration
            .limits()
            .budget
            .exhausted(self.recovery.lock().totals())
        {
            return Err(usage_limit().into());
        }
        let binding = self.generation_binding(run);
        let mut attempt = AttemptFacts {
            step: step.ordinal,
            attempt: binding.attempt.clone(),
            response: binding.response.clone(),
            reason: step.reason,
            disposition: None,
        };
        let requirement = prepared.output().clone();
        let mut entered = 0;
        let issue_base = self.issues.len();
        let accepted = match run
            .hooks(Entry::Attempt(&attempt), Some(&mut entered))
            .await
        {
            Ok(()) => self.attempt(run, binding, step.reason, prepared).await,
            Err(error) => Err(error),
        };
        attempt.disposition = Some(self.disposition(accepted.as_ref().err()));
        run.unwind(Exit::Attempt(&attempt), entered, &mut self.issues)
            .await;
        let shield = accepted.is_err() || self.issues.len() > issue_base;
        self.report_usage(
            &run.live().reporters,
            run.live().configuration.requires_usage_reporting(),
            shield,
        )
        .await;
        let candidate = accepted?;
        check_running(&self.cancellation, self.deadline)?;
        if run
            .live()
            .configuration
            .limits()
            .budget
            .exceeded(self.recovery.lock().totals())
        {
            return Err(usage_limit().into());
        }
        // Keep cleanup separate from the primary cause. The Run classifier upgrades
        // a clean candidate, but cancellation still wins if it arrives during later exits.
        if self.has_required_cleanup(issue_base) {
            return Ok(None);
        }
        let candidate =
            output::candidate(&requirement, &candidate.parts).map_err(StepFailure::Output)?;
        tokio::select! {
            biased;
            error = interrupted(&self.cancellation, self.deadline) => Err(StepFailure::Run(error)),
            result = self.definition.validate_output(candidate) => result.map(Some).map_err(StepFailure::Output),
        }
    }

    async fn attempt(
        &mut self,
        run: &mut EnteredRun,
        binding: GenerationBinding,
        reason: NewGenerationReason,
        prepared: PreparedModelRequest,
    ) -> Result<Box<ResponseCandidate>, SafeFailure> {
        let context = measure(&prepared);
        run.hooks(
            Entry::Request(&ModelRequestFacts {
                attempt: binding.attempt.clone(),
                response: binding.response.clone(),
                context: context.clone(),
                selected_model_id: run.live().model.profile.route.model_id.clone(),
            }),
            None,
        )
        .await?;
        let (candidate, native_observed) =
            Box::pin(self.generate(run.live(), binding, reason, prepared, context)).await?;
        let facts = ModelResponseFacts {
            attempt: candidate.metadata.attempt.clone(),
            response: candidate.id.clone(),
            call_id: candidate.metadata.call_id.clone(),
            transport: candidate.metadata.transport,
            finish: candidate.finish_reason,
            usage: candidate.usage.counts,
        };
        let observed = run.hooks(Entry::Response(&facts), None).await;
        let decision = self.acceptance(&candidate, observed, native_observed);
        if decision.is_ok() {
            self.append_response(
                candidate.id.clone(),
                candidate.parts.clone(),
                candidate.metadata.provider_response_id.clone(),
                ResponseStatus::Accepted,
            );
        }
        self.emit(
            HarnessObservation::ModelResponse {
                response: candidate.id.clone(),
                accepted: decision.is_ok(),
            },
            true,
        )
        .await;
        decision?;
        Ok(candidate)
    }

    fn acceptance(
        &self,
        candidate: &ResponseCandidate,
        observed: Result<(), SafeFailure>,
        native_observed: bool,
    ) -> Result<(), SafeFailure> {
        // The call list is retained even if an observer also rejects the response.
        let calls: BTreeSet<_> = candidate
            .parts
            .iter()
            .filter_map(call_key)
            .map(|(key, _)| key)
            .collect();
        let unsupported = native_observed
            || !calls.is_empty()
            || candidate.finish_reason == FinishReason::ToolRequest;
        if unsupported {
            let mut ledger = self.recovery.lock();
            for (key, effect) in candidate.parts.iter().filter_map(call_key) {
                if let Some(effect) = effect {
                    ledger.pending.rejected_calls.push((key.clone(), effect));
                }
            }
        }
        check_running(&self.cancellation, self.deadline)?;
        if unsupported {
            let mut error = failure(
                ErrorKind::ToolOrExecution,
                "unsupported_tool_surface",
                "The provider returned a call on a closed tool surface.",
            );
            for part in &candidate.parts {
                if let ResponsePart::ToolCall(call) = part {
                    error.correlation =
                        Some(owlagent_core::FailureCorrelation::Call(call.key.clone()));
                    break;
                }
                if let ResponsePart::OutputCall(call) = part {
                    error.correlation =
                        Some(owlagent_core::FailureCorrelation::Call(call.key.clone()));
                    break;
                }
            }
            if !native_observed {
                error.effect = Some(EffectDisposition::NotDispatched);
            }
            return Err(error);
        }
        observed?;
        match candidate.finish_reason {
            FinishReason::Stop => Ok(()),
            FinishReason::OutputLimit => Err(failure(
                ErrorKind::OutputOrLimit,
                "model_output_limit",
                "The provider reached its output limit.",
            )),
            FinishReason::ContextExhausted => Err(failure(
                ErrorKind::OutputOrLimit,
                "model_context_exhausted",
                "The provider reached its context limit.",
            )),
            FinishReason::Filtered => Err(failure(
                ErrorKind::ModelOrTransport,
                "model_filtered",
                "The provider filtered this generation.",
            )),
            FinishReason::Failure => Err(failure(
                ErrorKind::ModelOrTransport,
                "model_generation_failed",
                "The provider did not complete this generation.",
            )),
            FinishReason::ToolRequest => unreachable!("closed tool surface"),
        }
    }

    async fn report_usage(&mut self, reporters: &Reporters, required: bool, shield: bool) {
        let result = self
            .reporting
            .report(
                reporters,
                &self.recovery,
                &self.identity.run_id,
                &self.cancellation,
                self.deadline,
                shield,
            )
            .await;
        if let Err(failure) = result {
            self.issues.push(CleanupIssue {
                owner: CapabilityId::new("owlagent.usage"),
                required,
                failure,
            });
        }
        let (scope, changes) = {
            let ledger = self.recovery.lock();
            (
                ledger.snapshot.scope.clone(),
                ledger.changed_after(self.displayed),
            )
        };
        self.displayed = scope.sequence;
        for chunk in display_chunks(&scope, changes) {
            self.emit(HarnessObservation::UsageReport(chunk), true)
                .await;
        }
    }

    fn generation_binding(&self, run: &EnteredRun) -> GenerationBinding {
        let fresh = || uuid::Uuid::new_v4().to_string();
        GenerationBinding {
            run: self.identity.run_id.clone(),
            attempt: ModelAttemptId::new(fresh()),
            response: ResponseId::new(fresh()),
            route: run.live().model.profile.route.clone(),
            contribution: ContributionKey {
                usage_id: self.recovery.lock().snapshot.scope.usage_id.clone(),
                record_id: UsageRecordId::new(fresh()),
                response_ordinal: 0,
            },
        }
    }

    fn prepare(&self, run: &EnteredRun) -> Result<PreparedModelRequest, SafeFailure> {
        self.check_history()?;
        let live = run.live();
        let (output, fallback) = output::requirements(&self.definition);
        let instructions = if self.definition.instructions().is_empty() {
            Vec::new()
        } else {
            vec![TransientInstruction {
                role: "system".into(),
                content: vec![Content::Text(self.definition.instructions().into())],
            }]
        };
        let project = |output: OutputRequirement| {
            prepare(
                &self.history,
                &live.model.profile,
                ProjectionOptions {
                    requested_id: live.configuration.model().id.clone(),
                    output,
                    instructions: instructions.clone(),
                    ..ProjectionOptions::default()
                },
            )
        };
        match project(output) {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "unsupported_native_json_schema" | "unsupported_schema_dialect"
                ) =>
            {
                fallback.map_or(Err(error), project)
            }
            result => result,
        }
    }

    fn check_history(&self) -> Result<(), SafeFailure> {
        validate_history(
            &self.identity.history,
            &self.history,
            &BTreeSet::new(),
            None,
        )
        .map(|_| ())
        .map_err(|_| {
            failure(
                ErrorKind::StateOrIntegrity,
                "invalid_run_history",
                "The request history does not form a valid model frontier.",
            )
        })
    }

    pub(super) fn append_response(
        &mut self,
        id: ResponseId,
        parts: Vec<ResponsePart>,
        provider_response_id: Option<String>,
        status: ResponseStatus,
    ) {
        self.history.messages.push(Message::Response(ModelResponse {
            id,
            provider_response_id,
            status,
            parts,
            annotations: BTreeMap::new(),
        }));
    }

    fn disposition(&self, error: Option<&SafeFailure>) -> RunDisposition {
        if self.cancellation.is_cancelled()
            && error.is_none_or(|error| {
                matches!(error.code.as_str(), "run_cancelled" | "model_cancelled")
            })
        {
            RunDisposition::Cancelled
        } else if let Some(error) = error {
            RunDisposition::Failed(error.clone())
        } else {
            RunDisposition::Completed
        }
    }

    fn has_required_cleanup(&self, from: usize) -> bool {
        self.issues[from..].iter().any(|issue| issue.required)
    }

    pub(super) async fn emit(&mut self, observation: HarnessObservation, required: bool) {
        let occurred_at = OffsetDateTime::now_utc();
        // Reserve first: lossy deltas interrupted by shutdown consume no sequence position.
        if !self.delivery_interrupted {
            let reserved = tokio::select! {
                biased;
                permit = self.tx.reserve() => permit.ok(),
                _ = interrupted(&self.cancellation, self.deadline) => None,
            };
            if let Some(permit) = reserved {
                permit.send((
                    header(&self.identity, &mut self.sequence, occurred_at),
                    observation,
                ));
                return;
            }
            self.delivery_interrupted = true;
        }
        // This tail contains only required observations of the current bounded shutdown.
        if required {
            self.tail.push_back((
                header(&self.identity, &mut self.sequence, occurred_at),
                observation,
            ));
        }
    }
}

fn header(identity: &RunIdentity, sequence: &mut u64, occurred_at: OffsetDateTime) -> EventHeader {
    *sequence += 1;
    EventHeader {
        thread_id: identity.history.thread_id.clone(),
        run_id: identity.run_id.clone(),
        sequence: *sequence,
        occurred_at,
    }
}

enum StepFailure {
    Run(SafeFailure),
    Output(SafeFailure),
}
impl StepFailure {
    const fn failure(&self) -> &SafeFailure {
        match self {
            Self::Run(err) | Self::Output(err) => err,
        }
    }
}
impl From<SafeFailure> for StepFailure {
    fn from(error: SafeFailure) -> Self {
        Self::Run(error)
    }
}

fn call_key(part: &ResponsePart) -> Option<(&CallKey, Option<EffectDisposition>)> {
    match part {
        ResponsePart::ToolCall(call) => Some((&call.key, Some(EffectDisposition::NotDispatched))),
        ResponsePart::OutputCall(call) => Some((&call.key, Some(EffectDisposition::NotDispatched))),
        ResponsePart::NativeToolCall(call) => Some((&call.key, None)),
        ResponsePart::NativeToolResult(result) => Some((&result.call_key, None)),
        _ => None,
    }
}

fn public_history(mut history: CanonicalHistory) -> CanonicalHistory {
    fn public(content: &Content) -> bool {
        matches!(
            content,
            Content::Text(_) | Content::Structured { .. } | Content::Speech { .. }
        )
    }
    history.messages.retain_mut(|message| match message {
        Message::Response(response) => {
            response.provider_response_id = None;
            response.annotations.clear();
            response
                .parts
                .retain(|part| matches!(part, ResponsePart::Content(content) if public(content)));
            response.status != ResponseStatus::InterruptedPrefix || !response.parts.is_empty()
        }
        Message::Request(request) => {
            request.annotations.clear();
            request.parts.retain_mut(|part| match part {
                RequestPart::UserInput {
                    content,
                    annotations,
                    ..
                }
                | RequestPart::RetryPrompt {
                    content,
                    annotations,
                    ..
                } => {
                    annotations.clear();
                    content.retain(public);
                    true
                }
                _ => false,
            });
            true
        }
    });
    history
}
