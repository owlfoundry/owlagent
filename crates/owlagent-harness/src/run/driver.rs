use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Instant,
};

use owlagent_core::{
    BlobRef, CallKey, CanonicalHistory, Content, ContributionKey, EffectDisposition, ErrorKind,
    FrontierEvidence, InputKey, Message, ModelAttemptId, ModelRequest, ModelResponse, RequestPart,
    ResponseId, ResponsePart, ResponseStatus, RetryPromptSource, SafeFailure, Usage, UsageRecordId,
    validate_history,
};
use owlagent_model::{
    CancellationToken, FinishReason, GenerationBinding, GenerationPath, NewGenerationReason,
    OutputRequirement, PreparedModelRequest, ProjectionOptions, ResponseCandidate,
    TransientInstruction, prepare,
};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};

use super::{
    AttemptFacts, BindPlan, BoundRun, CleanupIssue, EnteredRun, EventHeader, HarnessObservation,
    HarnessRunResult, HarnessRunResultEvent, ModelRequestFacts, ModelResponseFacts, RunDisposition,
    RunIdentity, RunInput, RunOutcome, StepFacts,
    bindings::{LiveRun, check_running, interrupted},
    boundary::BoundaryDelivery,
    generation::{GenerationEnd, usage_limit, validate_attribution},
    output,
    step::{Entry, Exit},
    stream::{Finished, Launch},
};
use crate::{
    capability::{CapabilityId, CapabilityState},
    checkpoint::{
        CheckpointHandle, Frontier, HarnessState, NextModel, PendingInput, PublicationReceipt,
        RestoreRequest, restore, state_failure,
    },
    composition::{AcceptedOutput, AgentDefinition},
    failure,
    tools::ThreadOrdering,
    usage::{Reporters, Reporting, UsageRecoveryHandle, display_chunks, measure},
};

type Observed = (EventHeader, HarnessObservation);

pub(super) struct RunDriver {
    definition: AgentDefinition,
    pub(super) identity: RunIdentity,
    ordering: Option<std::sync::Arc<ThreadOrdering>>,
    launch: Option<Result<Launch, SafeFailure>>,
    prepared_fixture: Option<super::execution::PreparedBatch>,
    cancellation: CancellationToken,
    deadline: Option<Instant>,
    pub(super) recovery: UsageRecoveryHandle,
    pub(super) issues: Vec<CleanupIssue>,
    pub(super) history: CanonicalHistory,
    terminal_public_history: Option<CanonicalHistory>,
    tx: mpsc::Sender<Observed>,
    finish: oneshot::Sender<Finished>,
    sequence: u64,
    tail: VecDeque<Observed>,
    delivery_interrupted: bool,
    reporting: Reporting,
    displayed: u64,
    boundary: BoundaryDelivery,
    incorporated: Vec<InputKey>,
    retries: u32,
    pub(super) history_evidence: Option<FrontierEvidence>,
    retired: BTreeSet<ResponseId>,
    pending_inputs: Vec<PendingInput>,
    withdrawn_inputs: Vec<InputKey>,
    companions: Vec<BlobRef>,
    extensions: BTreeMap<String, serde_json::Value>,
    continuation: Option<(GenerationBinding, GenerationPath)>,
    prepared_restore: Option<Box<PreparedModelRequest>>,
    usage_start: u64,
    continuation_usage: Option<(ContributionKey, Usage)>,
    pub(super) continuation_accounting: bool,
    pub(super) public_parts: BTreeMap<owlagent_model::PartId, bool>,
}

impl RunDriver {
    #[expect(
        clippy::too_many_arguments,
        reason = "the lazy stream passes its owned launch inputs once"
    )]
    pub(super) fn new(
        definition: AgentDefinition,
        identity: RunIdentity,
        launch: Result<Launch, SafeFailure>,
        prepared_fixture: Option<super::execution::PreparedBatch>,
        cancellation: CancellationToken,
        recovery: UsageRecoveryHandle,
        checkpoint: CheckpointHandle,
        tx: mpsc::Sender<Observed>,
        finish: oneshot::Sender<Finished>,
    ) -> Self {
        let history = CanonicalHistory {
            scope: identity.history.clone(),
            messages: Vec::new(),
        };
        let deadline = launch.as_ref().ok().and_then(Launch::deadline);
        Self {
            definition,
            identity,
            launch: Some(launch),
            prepared_fixture,
            ordering: None,
            cancellation,
            deadline,
            recovery,
            issues: Vec::new(),
            history,
            terminal_public_history: None,
            tx,
            finish,
            sequence: 0,
            tail: VecDeque::new(),
            delivery_interrupted: false,
            reporting: Reporting::default(),
            displayed: 0,
            boundary: BoundaryDelivery::new(checkpoint),
            incorporated: Vec::new(),
            retries: 0,
            history_evidence: None,
            retired: BTreeSet::new(),
            pending_inputs: Vec::new(),
            withdrawn_inputs: Vec::new(),
            companions: Vec::new(),
            extensions: BTreeMap::new(),
            continuation: None,
            prepared_restore: None,
            usage_start: 0,
            continuation_usage: None,
            continuation_accounting: false,
            public_parts: BTreeMap::new(),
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
            let usage = ledger.totals_since(self.usage_start, self.continuation_usage.as_ref());
            (usage, ledger.snapshot.clone(), ledger.pending())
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
                history: self
                    .terminal_public_history
                    .unwrap_or_else(|| public_history(&self.history)),
                usage,
                usage_snapshot,
                pending,
                execution_obligations: self
                    .ordering
                    .as_ref()
                    .map_or_else(Vec::new, |ordering| ordering.obligations()),
                checkpoint: self.boundary.handle.clone(),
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
        let launched = match self.launch.take().expect("drive once") {
            Ok(Launch::Fresh(bound, input)) => Box::pin(self.start_fresh(*bound, input)).await,
            Ok(Launch::Restore(plan, request)) => {
                Box::pin(self.start_restore(*plan, request)).await
            }
            Err(error) => Err(error),
        };
        let bound = match launched {
            Ok(bound) => bound,
            Err(error) => {
                self.history.messages.clear();
                let disposition = if self.cancellation.is_cancelled() {
                    RunDisposition::Cancelled
                } else {
                    RunDisposition::Failed(error)
                };
                return (
                    RunOutcome::prestart(self.identity.clone(), disposition),
                    None,
                );
            }
        };
        self.ordering.clone_from(&bound.live.execution.ordering);
        let fixture = self.prepared_fixture.take();
        let mut entered = match bound.enter().await {
            Ok(entered) => entered,
            Err(outcome) => return (*outcome, None),
        };
        let live = entered.live().clone();
        if let Err(error) = self.preflight(entered.live()) {
            return (
                entered
                    .exit_with(self.disposition(Some(&error)), Vec::new())
                    .await,
                None,
            );
        }
        if self.continuation.is_none() {
            self.emit(HarnessObservation::RunStarted, true).await;
        }
        let result = if let Some(fixture) = fixture {
            Box::pin(self.prepared_fixture(&mut entered, fixture))
                .await
                .map(|()| None)
        } else {
            self.steps(&mut entered).await
        };
        let started = self.sequence != 0;
        // A required unknown cut fences subsequent publication by this Run.
        if started && result.is_err() && !self.suspended() && !self.boundary.blocked {
            let _ = self
                .save(&live, entered.state(), Frontier::Interrupted)
                .await;
        }
        let disposition = self.disposition(result.as_ref().err());
        let output = result.ok().flatten();
        let required = live.configuration.requires_usage_reporting();
        let mut outcome = entered
            .exit_with(disposition, std::mem::take(&mut self.issues))
            .await;
        if !started {
            if self.continuation_accounting {
                self.report_usage(&live.reporters, required, true).await;
                outcome.add_cleanup(std::mem::take(&mut self.issues));
            }
            self.history.messages.clear();
            outcome.discard_delivery();
            return (outcome, None);
        }
        if !matches!(outcome.disposition(), RunDisposition::Completed)
            || !outcome.cleanup_issues().is_empty()
        {
            self.report_usage(&live.reporters, required, true).await;
            outcome.add_cleanup(std::mem::take(&mut self.issues));
        }
        if !self.boundary.blocked {
            let frontier = Frontier::Terminal {
                disposition: outcome.disposition().clone(),
                cleanup: outcome.cleanup_issues().to_vec(),
            };
            let _ = self.save(&live, outcome.state(), frontier).await;
            outcome.cancel_if_clean(&self.cancellation);
            outcome.add_cleanup(std::mem::take(&mut self.issues));
        }
        (outcome, output)
    }

    async fn start_fresh(
        &mut self,
        bound: BoundRun,
        mut input: RunInput,
    ) -> Result<BoundRun, SafeFailure> {
        if bound
            .live
            .checkpoint
            .selection
            .as_ref()
            .is_some_and(|selection| selection.predecessor_cut_id.is_some())
        {
            return Err(state_failure("checkpoint_restore_required"));
        }
        restore::hydrate_input(&bound.live, &mut input).await?;
        self.queue(input)?;
        self.incorporate();
        Ok(bound)
    }

    async fn start_restore(
        &mut self,
        plan: BindPlan,
        mut request: RestoreRequest,
    ) -> Result<BoundRun, SafeFailure> {
        let restore::DetachedRestore {
            mut state,
            suspension,
            public_parts,
        } = restore::prepare(&plan, &request).await?;
        let capabilities = std::mem::take(&mut state.capabilities);
        let uncertain = state.usage.uncertain.clone();
        let original = suspension.as_ref().map(|suspension| {
            (
                suspension.contribution().clone(),
                suspension.usage().usage.counts,
            )
        });
        self.incorporated = request.cut.incorporated_inputs().to_vec();
        self.pending_inputs = state.pending_inputs;
        self.withdrawn_inputs = state.withdrawn_inputs;
        let Some(saved) =
            (state.retries <= self.definition.0.max_output_retries).then_some(state.retries)
        else {
            return Err(state_failure("checkpoint_retry_invalid"));
        };
        self.retries = saved;
        self.history = state.history;
        self.retired = state.retired.into_iter().collect();
        self.history_evidence = state.history_evidence;
        self.extensions = state.extensions;
        self.companions = state.companions;
        Box::pin(self.recover_execution(&plan.live, &state.frontier, state.execution)).await?;
        if let Some(mut input) = request.input.take() {
            restore::hydrate_input(&plan.live, &mut input).await?;
            self.queue(input)?;
        }
        if request.resume_usage {
            self.recovery.restore(
                *state.usage,
                &self.identity.history.lineage_id,
                suspension.as_deref(),
            )?;
            self.usage_start = self.recovery.lock().snapshot.scope.sequence;
            self.displayed = self.usage_start;
            self.reporting.uncertain = uncertain;
            self.continuation_usage = original;
            self.public_parts = public_parts;
        }
        if suspension.is_none() && !matches!(state.frontier, Frontier::ReadyForModel { .. }) {
            self.retries = 0;
            if self.pending_inputs.is_empty() {
                if !matches!(
                    state.frontier,
                    Frontier::Interrupted | Frontier::BeforeEffect { .. }
                ) {
                    return Err(state_failure("checkpoint_new_input_required"));
                }
                self.history.messages.push(Message::Request(ModelRequest {
                    parts: vec![RequestPart::Continuation {
                        source: owlagent_core::ContinuationSource::Driver,
                        reason: "interrupted".into(),
                        context: Vec::new(),
                        annotations: BTreeMap::new(),
                    }],
                    annotations: BTreeMap::new(),
                }));
            } else {
                self.incorporate();
            }
        }
        self.preflight(&plan.live)?;
        self.prepared_restore = Some(Box::new(self.prepare(&plan.live)?));
        if let Some(suspension) = suspension {
            let mut binding = self.generation_binding(&plan.live);
            binding.response = suspension.assembler().response_id().clone();
            binding.contribution = suspension.contribution().clone();
            if plan
                .live
                .configuration
                .limits()
                .budget
                .exceeded(self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
            let proof = restore::rebind(&plan.live, &request.cut, suspension, &binding).await?;
            self.continuation = Some((binding, GenerationPath::ProviderContinuation(proof)));
        }
        plan.bind(capabilities)
    }

    fn queue(&mut self, input: RunInput) -> Result<(), SafeFailure> {
        if input.key.source.as_str().is_empty()
            || input.key.input_id.as_str().is_empty()
            || input.content.is_empty()
            || self.incorporated.contains(&input.key)
            || self.withdrawn_inputs.contains(&input.key)
            || self
                .pending_inputs
                .iter()
                .any(|pending| pending.key == input.key)
        {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "invalid_run_input",
                "Run input requires a new semantic identity and content.",
            ));
        }
        self.pending_inputs.push(PendingInput {
            key: input.key,
            content: input.content,
        });
        Ok(())
    }

    fn take_inputs(&mut self) -> Vec<RequestPart> {
        self.pending_inputs
            .drain(..)
            .map(|input| {
                self.incorporated.push(input.key.clone());
                RequestPart::UserInput {
                    input: input.key,
                    content: input.content,
                    annotations: BTreeMap::new(),
                }
            })
            .collect()
    }

    fn incorporate(&mut self) {
        let parts = self.take_inputs();
        self.history.messages.push(Message::Request(ModelRequest {
            parts,
            annotations: BTreeMap::new(),
        }));
    }

    pub(super) async fn save(
        &mut self,
        live: &LiveRun,
        capabilities: &CapabilityState,
        frontier: Frontier,
    ) -> Result<Option<PublicationReceipt>, SafeFailure> {
        let usage = self
            .recovery
            .lock()
            .checkpoint(self.reporting.uncertain.as_ref());
        let history = if matches!(frontier, Frontier::Terminal { .. }) {
            // The terminal cut keeps the full private history. The only remaining reader
            // of the live history is the public result, which needs a redacted projection.
            self.terminal_public_history = Some(public_history(&self.history));
            CanonicalHistory {
                scope: self.history.scope.clone(),
                messages: std::mem::take(&mut self.history.messages),
            }
        } else {
            self.history.clone()
        };
        let mut state =
            HarnessState::with_usage(history, live.model.profile.clone(), frontier, usage);
        state.capabilities = capabilities.clone();
        if let Some(ordering) = &live.execution.ordering {
            state.execution = ordering.snapshot();
        }
        state
            .compatibility
            .clone_from(&live.checkpoint.compatibility);
        state.history_evidence.clone_from(&self.history_evidence);
        state.retries = self.retries;
        state.retired = self.retired.iter().cloned().collect();
        state.pending_inputs.clone_from(&self.pending_inputs);
        state.withdrawn_inputs.clone_from(&self.withdrawn_inputs);
        state.extensions.clone_from(&self.extensions);
        state.companions.clone_from(&self.companions);
        match self
            .boundary
            .deliver(live, state, self.incorporated.clone(), self.sequence)
            .await
        {
            Ok(receipt) => Ok(receipt),
            Err(issue) => {
                let result = if issue.required {
                    Err(issue.failure.clone())
                } else {
                    Ok(None)
                };
                self.issues.push(*issue);
                result
            }
        }
    }

    fn suspended(&self) -> bool {
        matches!(
            self.history_evidence,
            Some(FrontierEvidence::ProviderSuspended { .. })
        )
    }

    fn preflight(&self, run: &LiveRun) -> Result<(), SafeFailure> {
        check_running(&self.cancellation, self.deadline)?;
        if run.configuration.deferred_tools() {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "unsupported_tool_surface",
                "Deferred tools are not available in this Run driver.",
            ));
        }
        if run.model.model.recovery_plan().is_some() {
            return Err(failure(
                ErrorKind::InputOrBinding,
                "model_recovery_unsupported",
                "This Run driver requires one bound model route without recovery wrappers.",
            ));
        }
        validate_attribution(run)?;
        self.check_history()
    }

    async fn steps(&mut self, run: &mut EnteredRun) -> Result<Option<AcceptedOutput>, SafeFailure> {
        let limit = self.definition.0.max_output_retries;
        let mut retries = self.retries;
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
                    self.retries = retries;
                    let mut parts = vec![RequestPart::RetryPrompt {
                        call: None,
                        source: RetryPromptSource::Validator,
                        content: vec![Content::Text(output::CORRECTION_PROMPT.into())],
                        annotations: BTreeMap::new(),
                    }];
                    parts.extend(self.take_inputs());
                    self.history.messages.push(Message::Request(ModelRequest {
                        parts,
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
        let prepared = match self.prepared_restore.take() {
            Some(prepared) => *prepared,
            None => self.prepare(run.live())?,
        };
        self.protect_request(run.live(), run.state(), step).await?;
        let (binding, path) = self.continuation.take().unwrap_or_else(|| {
            (
                self.generation_binding(run.live()),
                GenerationPath::NewGeneration(step.reason),
            )
        });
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
            Ok(()) => {
                self.attempt(run, binding, step.reason, path, prepared)
                    .await
            }
            Err(error) => Err(error),
        };
        attempt.disposition = Some(
            if matches!(&accepted, Ok(GenerationEnd::Suspended(_)))
                && !self.cancellation.is_cancelled()
            {
                RunDisposition::Suspended
            } else {
                self.disposition(accepted.as_ref().err())
            },
        );
        run.unwind(Exit::Attempt(&attempt), entered, &mut self.issues)
            .await;
        let shield = accepted.is_err() || self.issues.len() > issue_base;
        if self.sequence != 0 {
            self.report_usage(
                &run.live().reporters,
                run.live().configuration.requires_usage_reporting(),
                shield,
            )
            .await;
        }
        let candidate = match accepted? {
            GenerationEnd::Complete(candidate, _) => candidate,
            GenerationEnd::Suspended(suspension) => {
                self.history_evidence = Some(restore::suspension_tail(
                    &self.identity.history,
                    &suspension,
                    std::mem::take(&mut self.public_parts),
                )?);
                self.recovery.lock().pending.suspension = Some(suspension);
                self.save(run.live(), run.state(), Frontier::Waiting)
                    .await?;
                if run
                    .live()
                    .configuration
                    .limits()
                    .budget
                    .exceeded(self.recovery.lock().totals())
                {
                    return Err(usage_limit().into());
                }
                return Ok(None);
            }
        };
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

    async fn protect_request(
        &mut self,
        live: &LiveRun,
        state: &CapabilityState,
        step: &StepFacts,
    ) -> Result<(), SafeFailure> {
        if self.continuation.is_none() {
            self.save(
                live,
                state,
                Frontier::ReadyForModel {
                    reason: if step.ordinal == 0 {
                        NextModel::Primary
                    } else {
                        NextModel::OutputRetry
                    },
                },
            )
            .await?;
            check_running(&self.cancellation, self.deadline)?;
            if live
                .configuration
                .limits()
                .budget
                .exhausted(self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
        }
        Ok(())
    }

    async fn attempt(
        &mut self,
        run: &mut EnteredRun,
        binding: GenerationBinding,
        reason: NewGenerationReason,
        path: GenerationPath,
        prepared: PreparedModelRequest,
    ) -> Result<GenerationEnd, SafeFailure> {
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
        let end =
            Box::pin(self.generate(run.live(), binding, reason, path, prepared, context)).await?;
        let GenerationEnd::Complete(candidate, native_observed) = end else {
            return Ok(end);
        };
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
        Ok(GenerationEnd::Complete(candidate, native_observed))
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
        let (scope, mut changes) = {
            let ledger = self.recovery.lock();
            (
                ledger.snapshot.scope.clone(),
                ledger.changed_after(self.displayed),
            )
        };
        self.displayed = scope.sequence;
        for record in &mut changes {
            record.usage.counts = crate::usage::run_counts(
                &record.key,
                record.usage.counts,
                self.continuation_usage.as_ref(),
            );
        }
        for chunk in display_chunks(&scope, changes) {
            self.emit(HarnessObservation::UsageReport(chunk), true)
                .await;
        }
    }

    fn generation_binding(&self, run: &LiveRun) -> GenerationBinding {
        let fresh = || uuid::Uuid::new_v4().to_string();
        GenerationBinding {
            run: self.identity.run_id.clone(),
            attempt: ModelAttemptId::new(fresh()),
            response: ResponseId::new(fresh()),
            route: run.model.profile.route.clone(),
            contribution: ContributionKey {
                usage_id: self.recovery.lock().snapshot.scope.usage_id.clone(),
                record_id: UsageRecordId::new(fresh()),
                response_ordinal: 0,
            },
        }
    }

    fn prepare(&self, live: &LiveRun) -> Result<PreparedModelRequest, SafeFailure> {
        // Preflight validates the starting frontier; later steps append driver-owned parts.
        let (output, fallback) = output::requirements(&self.definition);
        let instructions = if self.definition.instructions().is_empty() {
            Vec::new()
        } else {
            vec![TransientInstruction::text(self.definition.instructions())]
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
            &self.retired,
            self.history_evidence.as_ref(),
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
        } else if self.suspended() {
            RunDisposition::Suspended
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

fn public_content(content: &Content) -> bool {
    matches!(
        content,
        Content::Text(_) | Content::Structured { .. } | Content::Speech { .. }
    )
}

fn public_history(history: &CanonicalHistory) -> CanonicalHistory {
    let messages = history.messages.iter().filter_map(|message| match message {
        Message::Response(response) => {
            let parts: Vec<_> = response.parts.iter()
                .filter(|part| matches!(part, ResponsePart::Content(content) if public_content(content)))
                .cloned().collect();
            (response.status != ResponseStatus::InterruptedPrefix || !parts.is_empty())
                .then(|| Message::Response(ModelResponse {
                    id: response.id.clone(), provider_response_id: None, status: response.status,
                    parts, annotations: BTreeMap::new(),
                }))
        }
        Message::Request(request) => Some(Message::Request(ModelRequest {
            parts: request.parts.iter().filter_map(public_request_part).collect(),
            annotations: BTreeMap::new(),
        })),
    }).collect();
    CanonicalHistory {
        scope: history.scope.clone(),
        messages,
    }
}

fn public_request_part(part: &RequestPart) -> Option<RequestPart> {
    let copy_content = |content: &[Content]| {
        content
            .iter()
            .filter(|item| public_content(item))
            .cloned()
            .collect()
    };
    match part {
        RequestPart::UserInput { input, content, .. } => Some(RequestPart::UserInput {
            input: input.clone(),
            content: copy_content(content),
            annotations: BTreeMap::new(),
        }),
        RequestPart::RetryPrompt {
            call,
            source,
            content,
            ..
        } => Some(RequestPart::RetryPrompt {
            call: call.clone(),
            source: *source,
            content: copy_content(content),
            annotations: BTreeMap::new(),
        }),
        _ => None,
    }
}
