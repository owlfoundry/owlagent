use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Instant,
};

use owlagent_core::{
    BlobRef, CallBatch, CallKey, CanonicalHistory, Content, ContributionKey, EffectDisposition,
    ErrorKind, FrontierEvidence, InputKey, Message, ModelAttemptId, ModelRequest, ModelResponse,
    RequestPart, ResponseId, ResponsePart, ResponseStatus, RetryPromptSource, SafeFailure,
    UnansweredCall, Usage, UsageRecordId, validate_history,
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
    deferred::DeferredRestore,
    generation::{GenerationEnd, GenerationPurpose, usage_limit, validate_attribution},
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
    tools::{
        DeferredBatch, ThreadOrdering,
        surface::{PreparedSurface, SurfaceExecution},
    },
    usage::{Reporters, Reporting, UsageRecoveryHandle, display_chunks, measure},
};

type Observed = (EventHeader, HarnessObservation);

pub(super) struct RunDriver {
    pub(super) definition: AgentDefinition,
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
    pub(super) sequence: u64,
    tail: VecDeque<Observed>,
    delivery_interrupted: bool,
    pub(super) reporting: Reporting,
    pub(super) displayed: u64,
    pub(super) boundary: BoundaryDelivery,
    pub(super) incorporated: Vec<InputKey>,
    pub(super) retries: u32,
    pub(super) step_ordinal: u32,
    pub(super) next_reason: NewGenerationReason,
    pub(super) tool_corrections: BTreeMap<String, u32>,
    pub(super) history_evidence: Option<FrontierEvidence>,
    pub(super) deferred: Option<DeferredBatch>,
    pub(super) deferred_restore: Option<DeferredRestore>,
    pub(super) deferred_confirmed: bool,
    retired: BTreeSet<ResponseId>,
    pub(super) pending_inputs: Vec<PendingInput>,
    withdrawn_inputs: Vec<InputKey>,
    companions: Vec<BlobRef>,
    extensions: BTreeMap<String, serde_json::Value>,
    continuation: Option<RestoringGeneration>,
    pub(super) usage_start: u64,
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
            step_ordinal: 0,
            next_reason: NewGenerationReason::Primary,
            tool_corrections: BTreeMap::new(),
            history_evidence: None,
            deferred: None,
            deferred_restore: None,
            deferred_confirmed: false,
            retired: BTreeSet::new(),
            pending_inputs: Vec::new(),
            withdrawn_inputs: Vec::new(),
            companions: Vec::new(),
            extensions: BTreeMap::new(),
            continuation: None,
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
        let deferred = (self.deferred_confirmed
            && matches!(outcome.disposition(), RunDisposition::Suspended))
        .then(|| {
            self.deferred
                .as_ref()
                .expect("confirmed deferred batch")
                .public_requests()
        });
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
                deferred,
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
        if self.continuation.is_none() && self.deferred_restore.is_none() {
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

    #[expect(
        clippy::too_many_lines,
        reason = "restore one canonical and accounting frontier before owner entry"
    )]
    async fn start_restore(
        &mut self,
        plan: BindPlan,
        mut request: RestoreRequest,
    ) -> Result<BoundRun, SafeFailure> {
        let restore::DetachedRestore {
            mut state,
            suspension,
            routes,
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
        self.step_ordinal = state.step_ordinal.unwrap_or(saved);
        self.tool_corrections = state.tool_corrections;
        self.next_reason = if matches!(
            state.frontier,
            Frontier::ReadyForModel {
                reason: NextModel::OutputRetry
            }
        ) || routes
            .as_ref()
            .is_some_and(|routes| routes.reason == NextModel::OutputRetry)
        {
            NewGenerationReason::OutputRetry
        } else {
            NewGenerationReason::Primary
        };
        self.history = state.history;
        self.retired = state.retired.into_iter().collect();
        self.history_evidence = state.history_evidence;
        self.extensions = state.extensions;
        self.companions = state.companions;
        if let Some(deferred) = state.deferred {
            self.step_ordinal = deferred.ordinal;
            self.next_reason = match deferred.reason {
                NextModel::Primary => NewGenerationReason::Primary,
                NextModel::OutputRetry => NewGenerationReason::OutputRetry,
            };
            self.deferred = Some(deferred);
            if let Some(mut input) = request.input.take() {
                restore::hydrate_input(&plan.live, &mut input).await?;
                self.queue(input)?;
            }
            let usage = request.resume_usage.then_some(state.usage);
            self.deferred_restore = Some(DeferredRestore {
                request,
                frontier: state.frontier,
                execution: state.execution,
                usage,
            });
            self.preflight(&plan.live)?;
            return plan.bind(capabilities);
        }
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
            if matches!(state.frontier, Frontier::Terminal { .. }) {
                self.retries = 0;
                self.tool_corrections.clear();
                self.step_ordinal = 0;
            } else if matches!(state.frontier, Frontier::BeforeEffect { .. }) {
                self.step_ordinal = self
                    .step_ordinal
                    .checked_add(1)
                    .ok_or_else(|| state_failure("step_ordinal_exhausted"))?;
            }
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
        if let Some(suspension) = suspension {
            if plan
                .live
                .configuration
                .limits()
                .budget
                .exceeded(self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
            self.continuation = Some(RestoringGeneration {
                cut: request.cut,
                suspension,
                routes,
            });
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

    pub(super) fn incorporate(&mut self) {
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
        let cut = self.cut_state(live, capabilities, frontier);
        self.publish_cut(live, cut).await
    }

    pub(super) fn cut_state(
        &mut self,
        live: &LiveRun,
        capabilities: &CapabilityState,
        frontier: Frontier,
    ) -> HarnessState {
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
        state.deferred.clone_from(&self.deferred);
        state.retries = self.retries;
        state.step_ordinal = Some(self.step_ordinal);
        state.tool_corrections.clone_from(&self.tool_corrections);
        state.retired = self.retired.iter().cloned().collect();
        state.pending_inputs.clone_from(&self.pending_inputs);
        state.withdrawn_inputs.clone_from(&self.withdrawn_inputs);
        state.extensions.clone_from(&self.extensions);
        state.companions.clone_from(&self.companions);
        state
    }

    pub(super) async fn publish_cut(
        &mut self,
        live: &LiveRun,
        state: HarnessState,
    ) -> Result<Option<PublicationReceipt>, SafeFailure> {
        match self
            .boundary
            .deliver(live, state, self.incorporated.clone(), self.sequence, None)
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
        ) || self.deferred_confirmed
    }

    fn preflight(&self, run: &LiveRun) -> Result<(), SafeFailure> {
        check_running(&self.cancellation, self.deadline)?;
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
        loop {
            check_running(&self.cancellation, self.deadline)?;
            let mut step = StepFacts {
                ordinal: self.step_ordinal,
                reason: self.next_reason,
                disposition: None,
            };
            let mut entered = 0;
            let issue_base = self.issues.len();
            let result = match run.hooks(Entry::Step(&step), Some(&mut entered)).await {
                Ok(()) => Box::pin(self.step(run, &step)).await,
                Err(error) => Err(StepFailure::Run(error)),
            };
            step.disposition =
                Some(self.disposition(result.as_ref().err().map(StepFailure::failure)));
            run.unwind(Exit::Step(&step), entered, &mut self.issues)
                .await;
            let reason = match result {
                Err(StepFailure::Run(error)) => return Err(error),
                Ok(StepEnd::Suspended) => return Ok(None),
                Ok(StepEnd::Completed(value)) => return Ok(value),
                Ok(StepEnd::Continue(reason)) => reason,
                Err(StepFailure::Output(error)) => {
                    if self.has_required_cleanup(issue_base)
                        || !output::correctable(&error)
                        || self.retries >= limit
                    {
                        return Err(error);
                    }
                    self.retries += 1;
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
                    NewGenerationReason::OutputRetry
                }
            };
            if self.has_required_cleanup(issue_base) {
                return Ok(None);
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
            self.step_ordinal = self
                .step_ordinal
                .checked_add(1)
                .ok_or_else(|| state_failure("step_ordinal_exhausted"))?;
            self.next_reason = reason;
            self.reporting.resume();
            if reason == NewGenerationReason::OutputRetry {
                self.emit(
                    HarnessObservation::Recovery {
                        retry: self.retries,
                        limit,
                        reason,
                    },
                    true,
                )
                .await;
            }
        }
    }

    async fn step(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
    ) -> Result<StepEnd, StepFailure> {
        if self.deferred_restore.is_some() {
            return Box::pin(self.resume_deferred(run, step))
                .await
                .map_err(StepFailure::Run);
        }
        let PreparedStep {
            surface,
            request: prepared,
        } = self.prepare(run, step).await?;
        self.protect_request(run.live(), run.state(), step).await?;
        let continued = self.continuation.is_some();
        let mut binding = self.generation_binding(run.live());
        let path = if let Some(restore) = self.continuation.take() {
            if restore.routes.as_ref().map_or_else(
                || surface.has_targets(),
                |routes| routes.digest != surface.route_digest(),
            ) {
                return Err(state_failure("checkpoint_tool_routes_changed").into());
            }
            binding.response = restore.suspension.assembler().response_id().clone();
            binding.contribution = restore.suspension.contribution().clone();
            let proof =
                restore::rebind(run.live(), &restore.cut, restore.suspension, &binding).await?;
            GenerationPath::ProviderContinuation(proof)
        } else {
            GenerationPath::NewGeneration(step.reason)
        };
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
                self.attempt(
                    run,
                    binding,
                    step.reason,
                    path,
                    PreparedStep {
                        surface: &surface,
                        request: prepared,
                    },
                )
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
        self.finish_step(
            run,
            &surface,
            &requirement,
            accepted?,
            continued,
            issue_base,
        )
        .await
    }

    async fn finish_step(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        requirement: &OutputRequirement,
        generation: GenerationEnd,
        continued: bool,
        issue_base: usize,
    ) -> Result<StepEnd, StepFailure> {
        let candidate = match generation {
            GenerationEnd::Complete(candidate, _) => candidate,
            GenerationEnd::Suspended(suspension) => {
                self.history_evidence = Some(restore::suspension_tail(
                    &self.identity.history,
                    &suspension,
                    std::mem::take(&mut self.public_parts),
                    restore::SuspendedRoutes {
                        digest: surface.route_digest(),
                        reason: checkpoint_reason(self.next_reason),
                    },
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
                return Ok(StepEnd::Suspended);
            }
        };
        let live = run.live();
        let blocked = check_running(&self.cancellation, self.deadline)
            .err()
            .or_else(|| {
                live.configuration
                    .limits()
                    .budget
                    .exceeded(self.recovery.lock().totals())
                    .then(usage_limit)
            })
            .or_else(|| {
                self.issues[issue_base..]
                    .iter()
                    .find(|issue| issue.required)
                    .map(|issue| issue.failure.clone())
            });
        if matches!(
            self.history_evidence,
            Some(FrontierEvidence::Interrupted { .. })
        ) {
            return self
                .settle_batch(run, surface, &candidate.parts, blocked)
                .await
                .map_err(StepFailure::Run);
        }
        check_running(&self.cancellation, self.deadline)?;
        if live
            .configuration
            .limits()
            .budget
            .exceeded(self.recovery.lock().totals())
        {
            return Err(usage_limit().into());
        }
        if self.has_required_cleanup(issue_base) {
            return Ok(StepEnd::Completed(None));
        }
        if !continued && !self.pending_inputs.is_empty() {
            self.incorporate();
            return Ok(StepEnd::Continue(NewGenerationReason::Primary));
        }

        let candidate =
            output::candidate(requirement, &candidate.parts).map_err(StepFailure::Output)?;
        tokio::select! {
            biased;
            error = interrupted(&self.cancellation, self.deadline) => Err(StepFailure::Run(error)),
            result = self.definition.validate_output(candidate) => result.map(|value| StepEnd::Completed(Some(value))).map_err(StepFailure::Output),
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
                    reason: checkpoint_reason(step.reason),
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
        PreparedStep { surface, request }: PreparedStep<&PreparedSurface>,
    ) -> Result<GenerationEnd, SafeFailure> {
        let context = measure(&request);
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
        let end = Box::pin(self.generate(
            run.live(),
            binding,
            reason,
            path,
            request,
            context,
            GenerationPurpose::Primary,
        ))
        .await?;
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
        let decision = self.acceptance(&candidate, surface, observed, native_observed);
        let decision = decision.map(|(response, batch)| {
            self.history.messages.push(Message::Response(response));
            if !batch.slots().is_empty() {
                self.history_evidence = Some(FrontierEvidence::Interrupted {
                    scope: self.identity.history.clone(),
                    response_id: candidate.id.clone(),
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
        });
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
        surface: &PreparedSurface,
        observed: Result<(), SafeFailure>,
        native_observed: bool,
    ) -> Result<(ModelResponse, CallBatch), SafeFailure> {
        let has_slots = candidate.parts.iter().any(|part| {
            matches!(
                part,
                ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_)
            )
        });
        let invalid_name = candidate.parts.iter().any(|part| match part {
            ResponsePart::ToolCall(call) => {
                surface.direct(&call.tool_name).is_none()
                    && surface.control(&call.tool_name).is_none()
            }
            ResponsePart::OutputCall(call) => !surface.output(&call.output_name),
            _ => false,
        });
        let unsupported = native_observed
            || invalid_name
            || candidate.finish_reason == FinishReason::ToolRequest && !has_slots;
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
            FinishReason::Stop | FinishReason::ToolRequest => {
                let response = ModelResponse {
                    id: candidate.id.clone(),
                    parts: candidate.parts.clone(),
                    status: ResponseStatus::Accepted,
                    provider_response_id: candidate.metadata.provider_response_id.clone(),
                    annotations: BTreeMap::new(),
                };
                let batch = CallBatch::from_response(self.identity.history.clone(), &response)
                    .map_err(|_| state_failure("model_call_batch_invalid"))?;
                Ok((response, batch))
            }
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
        }
    }

    pub(super) async fn report_usage(
        &mut self,
        reporters: &Reporters,
        required: bool,
        shield: bool,
    ) {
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

    pub(super) fn generation_binding(&self, run: &LiveRun) -> GenerationBinding {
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

    pub(super) async fn prepare_surface(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
    ) -> Result<
        (
            PreparedSurface,
            OutputRequirement,
            Option<OutputRequirement>,
        ),
        SafeFailure,
    > {
        let candidates = run.tool_candidates(step).await?;
        let live = run.live();
        let (output, fallback) = output::requirements(&self.definition);
        let declarations = match &output {
            OutputRequirement::OutputTool { declarations, .. } => declarations.as_slice(),
            _ => &[],
        };
        let core = &self.definition.0;
        let surface = PreparedSurface::freeze(
            candidates,
            &core.tool_overrides,
            &core.permissions,
            core.dependency_type,
            declarations,
            SurfaceExecution {
                local: live.execution.ordering.is_some() && live.execution.gate.is_some(),
                deferred: live.configuration.deferred_tools(),
                external: live.execution.ordering.is_some()
                    && live.execution.gate.is_some()
                    && live
                        .execution
                        .runtime
                        .as_ref()
                        .is_some_and(|runtime| runtime.supports_external()),
            },
        )?;
        Ok((surface, output, fallback))
    }

    async fn prepare(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
    ) -> Result<PreparedStep, SafeFailure> {
        let (surface, output, fallback) = self.prepare_surface(run, step).await?;
        let live = run.live();
        let mut instructions = if self.definition.instructions().is_empty() {
            Vec::new()
        } else {
            vec![TransientInstruction::text(self.definition.instructions())]
        };
        instructions.extend_from_slice(surface.instructions());
        let project = |output: OutputRequirement| {
            prepare(
                &self.history,
                &live.model.profile,
                ProjectionOptions {
                    requested_id: live.configuration.model().id.clone(),
                    output,
                    instructions: instructions.clone(),
                    tools: surface.tools().to_vec(),
                    ..ProjectionOptions::default()
                },
            )
        };
        let request = match project(output) {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "unsupported_native_json_schema"
                        | "unsupported_schema_dialect"
                        | "unsupported_forced_output_choice"
                ) =>
            {
                fallback.map_or(Err(error), project)
            }
            result => result,
        }?;
        Ok(PreparedStep { surface, request })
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

pub(super) fn checkpoint_reason(reason: NewGenerationReason) -> NextModel {
    if reason == NewGenerationReason::OutputRetry {
        NextModel::OutputRetry
    } else {
        NextModel::Primary
    }
}

struct RestoringGeneration {
    cut: std::sync::Arc<crate::checkpoint::CheckpointCandidate>,
    suspension: Box<owlagent_model::ProviderSuspension>,
    routes: Option<restore::SuspendedRoutes>,
}

struct PreparedStep<S = PreparedSurface> {
    surface: S,
    request: PreparedModelRequest,
}

pub(super) enum StepEnd {
    Completed(Option<AcceptedOutput>),
    Continue(NewGenerationReason),
    Suspended,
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
            call: None,
            source,
            content,
            ..
        } => Some(RequestPart::RetryPrompt {
            call: None,
            source: *source,
            content: copy_content(content),
            annotations: BTreeMap::new(),
        }),
        _ => None,
    }
}
