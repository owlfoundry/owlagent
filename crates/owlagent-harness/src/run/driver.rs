use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

use owlagent_core::{
    BlobRef, CallBatch, CallKey, CanonicalHistory, Content, ContributionKey, EffectDisposition,
    ErrorKind, FrontierEvidence, InputKey, Message, ModelAttemptId, ModelRequest, ModelResponse,
    RequestPart, ResponseId, ResponsePart, ResponseStatus, RetryPromptSource, SafeFailure, Usage,
    UsageRecordId, validate_history,
};
use owlagent_model::{
    CancellationToken, FinishReason, GenerationBinding, GenerationPath, InstructionStability,
    NewGenerationReason, OutputRequirement, ProjectionOptions, ResponseCandidate,
};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};

use super::{
    AttemptFacts, BindPlan, BoundRun, CleanupIssue, EnteredRun, EventHeader, ModelRequestFacts,
    ModelResponseFacts, RunDisposition, RunIdentity, RunInput, RunObservation, RunOutcome,
    RunResult, RunResultEvent, StepFacts,
    bindings::{LiveRun, check_running, interrupted},
    boundary::BoundaryDelivery,
    deferred::DeferredRestore,
    generation::{GenerationEnd, GenerationPurpose, usage_limit, validate_attribution},
    output,
    recovery::{self, ModelFailure, PrimaryWork},
    stream::{Finished, Launch},
};
use crate::capability::{
    AttemptProjection, DriverAction, MessageProjection, RequestView, RunDraft, RunFact, StepDraft,
    TextEdit,
};
use crate::{
    capability::{CapabilityId, CapabilityState},
    checkpoint::{
        CheckpointHandle, Frontier, HarnessState, NextModel, PendingNativeResponse,
        PublicationReceipt, RestoreRequest, restore, state_failure,
    },
    composition::{AcceptedOutput, AgentDefinition, Correction, OutputIssue},
    failure,
    steering::{AdmissionOwner, Phase, Snapshot},
    tools::{
        DeferredBatch, ThreadOrdering,
        surface::{PreparedSurface, SurfaceExecution},
    },
    usage::{Reporting, UsageRecoveryHandle, display_chunks, measure},
};

type Observed = (EventHeader, RunObservation);

pub(super) struct RunDriver {
    pub(super) definition: AgentDefinition,
    pub(super) identity: RunIdentity,
    ordering: Option<std::sync::Arc<ThreadOrdering>>,
    launch: Option<Result<Launch, SafeFailure>>,
    #[cfg(feature = "otel")]
    otel_binding: Option<crate::otel::Binding>,
    #[cfg(feature = "otel")]
    pub(super) otel: Option<crate::otel::Run>,
    #[cfg(feature = "realtime")]
    pub(super) live_start: Option<super::realtime::LiveStart>,
    #[cfg(any(test, feature = "testing"))]
    prepared_fixture: Option<super::execution::PreparedBatch>,
    pub(super) cancellation: CancellationToken,
    pub(super) deadline: Option<Instant>,
    pub(super) recovery: UsageRecoveryHandle,
    pub(super) issues: Vec<CleanupIssue>,
    pub(super) history: CanonicalHistory,
    pub(super) media: super::media::MediaState,
    pub(super) memory: super::memory::RunMemory,
    memory_input: Option<InputKey>,
    pub(super) pending_native: Option<Box<PendingNativeResponse>>,
    terminal_public_history: Option<CanonicalHistory>,
    pub(super) delivery: Delivery,
    #[cfg(feature = "browser")]
    pub(super) browser_observations: (mpsc::Sender<RunObservation>, mpsc::Receiver<RunObservation>),
    finish: oneshot::Sender<Finished>,
    restore_observations: Vec<RunObservation>,
    started: bool,
    pub(super) reporting: Reporting,
    pub(super) displayed: u64,
    pub(super) boundary: BoundaryDelivery,
    pub(super) steering: std::sync::Arc<AdmissionOwner>,
    pub(super) retries: u32,
    recovery_streak: u32,
    pub(super) primary_work: PrimaryWork,
    pub(super) unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pub(super) step_ordinal: u32,
    pub(super) last_input_tokens: Option<u64>,
    pub(super) background_compaction: Option<super::compaction::BackgroundCompaction>,
    pub(super) manual_compaction: Option<super::ManualCompaction>,
    pub(super) settled_text_prefix: Option<super::SettledTextPrefix>,
    pub(super) next_reason: NewGenerationReason,
    pub(super) tool_calls: u64,
    pub(super) tool_corrections: BTreeMap<String, u32>,
    pub(super) history_evidence: Option<FrontierEvidence>,
    pub(super) deferred: Option<DeferredBatch>,
    pub(super) deferred_restore: Option<DeferredRestore>,
    pub(super) deferred_confirmed: bool,
    pub(super) retired: BTreeSet<ResponseId>,
    companions: Vec<BlobRef>,
    pub(super) extensions: BTreeMap<String, serde_json::Value>,
    pub(super) context: Option<crate::checkpoint::ContextState>,
    pub(super) children: crate::subagents::Children,
    pub(super) child_events: (
        mpsc::Sender<crate::subagents::ChildEvent>,
        Arc<tokio::sync::Mutex<mpsc::Receiver<crate::subagents::ChildEvent>>>,
    ),
    continuation: Option<RestoringGeneration>,
    projection_selection: Option<super::projection::ProjectionSelection>,
    pub(super) usage_start: u64,
    continuation_usage: Option<(ContributionKey, Usage)>,
    pub(super) continuation_accounting: bool,
    pub(super) public_parts: BTreeMap<owlagent_model::PartId, super::generation::PublicPart>,
    pub(super) observed_calls: BTreeSet<CallKey>,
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
        #[cfg(feature = "otel")] otel_binding: Option<crate::otel::Binding>,
        #[cfg(any(test, feature = "testing"))] prepared_fixture: Option<
            super::execution::PreparedBatch,
        >,
        cancellation: CancellationToken,
        recovery: UsageRecoveryHandle,
        checkpoint: CheckpointHandle,
        steering: AdmissionOwner,
        tx: mpsc::Sender<Observed>,
        finish: oneshot::Sender<Finished>,
    ) -> Self {
        let history = CanonicalHistory {
            scope: identity.history.clone(),
            messages: Vec::new(),
        };
        let deadline = launch.as_ref().ok().and_then(Launch::deadline);
        let steering = Arc::new(steering);
        let delivery = Delivery {
            state: Arc::default(),
            identity: identity.clone(),
            cancellation: cancellation.clone(),
            deadline,
            tx,
            steering: steering.clone(),
        };
        let (child_tx, child_rx) = mpsc::channel(16);
        Self {
            definition,
            identity,
            launch: Some(launch),
            #[cfg(feature = "otel")]
            otel_binding,
            #[cfg(feature = "otel")]
            otel: None,
            #[cfg(feature = "realtime")]
            live_start: None,
            #[cfg(any(test, feature = "testing"))]
            prepared_fixture,
            ordering: None,
            cancellation,
            deadline,
            recovery,
            issues: Vec::new(),
            history,
            media: super::media::MediaState::default(),
            pending_native: None,
            terminal_public_history: None,
            delivery,
            #[cfg(feature = "browser")]
            browser_observations: mpsc::channel(16),
            finish,
            restore_observations: Vec::new(),
            started: false,
            reporting: Reporting::default(),
            displayed: 0,
            boundary: BoundaryDelivery::new(checkpoint),
            steering,
            retries: 0,
            recovery_streak: 0,
            primary_work: PrimaryWork::default(),
            unresolved_primary: None,
            step_ordinal: 0,
            last_input_tokens: None,
            background_compaction: None,
            manual_compaction: None,
            settled_text_prefix: None,
            next_reason: NewGenerationReason::Primary,
            tool_corrections: BTreeMap::new(),
            tool_calls: 0,
            history_evidence: None,
            deferred: None,
            deferred_restore: None,
            deferred_confirmed: false,
            retired: BTreeSet::new(),
            companions: Vec::new(),
            extensions: BTreeMap::new(),
            context: None,
            children: crate::subagents::Children::default(),
            child_events: (child_tx, Arc::new(tokio::sync::Mutex::new(child_rx))),
            continuation: None,
            projection_selection: None,
            memory: super::memory::RunMemory::default(),
            memory_input: None,
            usage_start: 0,
            continuation_usage: None,
            continuation_accounting: false,
            public_parts: BTreeMap::new(),
            observed_calls: BTreeSet::new(),
        }
    }

    pub(super) async fn drive(mut self) {
        #[cfg(feature = "otel")]
        if let Some(signals) = &self.definition.0.otel {
            self.otel = Some(signals.start(
                self.otel_binding.take().unwrap_or_default(),
                Some(self.identity.history.thread_id.as_str()),
            ));
        }
        let (outcome, output) = Box::pin(self.execute()).await;
        self.steering.close();
        self.emit_steering().await;
        let output = matches!(outcome.disposition(), RunDisposition::Completed)
            .then_some(output)
            .flatten();
        let public_view = output
            .as_ref()
            .and_then(|accepted| accepted.public_view().cloned());
        #[cfg(feature = "otel")]
        if let Some(otel) = self.otel.take() {
            otel.finish(outcome.disposition(), public_view.as_ref());
        }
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
        let execution_obligations = self
            .ordering
            .as_ref()
            .map_or_else(Vec::new, |ordering| ordering.obligations());
        let settled_text_prefix = if output.is_some()
            && outcome.cleanup_issues().is_empty()
            && execution_obligations.is_empty()
            && self.unresolved_primary.is_none()
        {
            self.settled_text_prefix.take()
        } else {
            None
        };
        let event = RunResultEvent {
            header: self.delivery.next_header(OffsetDateTime::now_utc()),
            result: RunResult {
                outcome,
                output,
                public_view,
                public_history: self
                    .terminal_public_history
                    .unwrap_or_else(|| public_history(&self.history)),
                usage,
                usage_snapshot,
                pending_usage: pending,
                execution_obligations,
                settled_text_prefix,
                checkpoint: self.boundary.handle.clone(),
                steering: self.steering.0.clone(),
                unresolved_primary: self.unresolved_primary.take(),
                post_run: None,
                deferred,
            },
        };
        let tail = self.delivery.take_tail();
        drop(self.delivery);
        let _ = self.finish.send(Finished { tail, event });
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one ordered owner lifecycle through terminal publication and retirement"
    )]
    async fn execute(&mut self) -> (RunOutcome, Option<AcceptedOutput>) {
        #[cfg(feature = "otel")]
        let preparation = self.otel_operation(crate::otel::Kind::Preparation, None);
        #[cfg(feature = "otel")]
        if let Some(otel) = &self.otel
            && let Some(Ok(Launch::Fresh(_, input))) = &self.launch
        {
            otel.input(&input.content, &self.definition.0.instructions);
        }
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
                self.steering.close();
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
        #[cfg(any(test, feature = "testing"))]
        let fixture = self.prepared_fixture.take();
        let mut entered = match bound.enter().await {
            Ok(entered) => entered,
            Err(outcome) => return (*outcome, None),
        };
        self.memory = super::memory::RunMemory::bind(&entered.live().chain);
        if let Some(key) = self.memory_input.take() {
            self.memory.seed(&key);
        }
        self.snapshot_step(entered.live());
        let preflight = self.preflight(entered.live());
        #[cfg(feature = "otel")]
        drop(preparation);
        if let Err(error) = preflight {
            self.commit_exit_state(&mut entered);
            return (
                entered
                    .exit_with(
                        self.disposition(Some(&error)),
                        std::mem::take(&mut self.issues),
                    )
                    .await,
                None,
            );
        }
        if self.continuation.is_none() && self.deferred_restore.is_none() {
            self.emit_started().await;
            self.steering.phase(Phase::Preparing);
        }
        #[cfg(any(test, feature = "testing"))]
        let result = if let Some(fixture) = fixture {
            Box::pin(self.prepared_fixture(&mut entered, fixture))
                .await
                .map(|()| None)
        } else {
            self.drive_steps(&mut entered).await
        };
        #[cfg(not(any(test, feature = "testing")))]
        let result = self.drive_steps(&mut entered).await;
        let live = entered.live().clone();
        self.stop_background_compaction(&live).await;
        self.steering.close();
        self.emit_steering().await;
        let started = self.started;
        // A required unknown cut fences subsequent publication by this Run.
        if started
            && result.is_err()
            && !self.suspended()
            && !self.boundary.blocked
            && self.manual_compaction.is_none()
        {
            let _ = self
                .save(&live, entered.state(), Frontier::Interrupted)
                .await;
        }
        let disposition = self.disposition(result.as_ref().err());
        let output = result.ok().flatten();
        if let Some(prefix) = self.settled_text_prefix.take()
            && let Some(Message::Response(response)) = self.history.messages.last()
        {
            self.settled_text_prefix = prefix.settle(response);
        }
        let required = live.configuration.requires_usage_reporting();
        let state_valid = self.commit_exit_state(&mut entered);
        let mut outcome = entered
            .exit_with(disposition, std::mem::take(&mut self.issues))
            .await;
        if !started {
            if self.continuation_accounting {
                self.report_usage(&live, required, true).await;
                outcome.add_cleanup(std::mem::take(&mut self.issues));
            }
            self.history.messages.clear();
            outcome.discard_delivery();
            return (outcome, None);
        }
        if !matches!(outcome.disposition(), RunDisposition::Completed)
            || !outcome.cleanup_issues().is_empty()
        {
            self.report_usage(&live, required, true).await;
            outcome.add_cleanup(std::mem::take(&mut self.issues));
        }
        let manual = self.manual_compaction.is_some();
        if manual {
            outcome.cancel_if_clean(&self.cancellation);
        }
        if state_valid
            && !self.boundary.blocked
            && (!manual
                || (matches!(outcome.disposition(), RunDisposition::Completed)
                    && outcome.cleanup_issues().is_empty()))
        {
            let frontier = Frontier::Terminal {
                disposition: outcome.disposition().clone(),
                cleanup: outcome.cleanup_issues().to_vec(),
            };
            let saved = self.save(&live, outcome.state(), frontier).await;
            if manual {
                if !matches!(saved, Ok(Some(_))) {
                    self.issues.push(CleanupIssue {
                        owner: CapabilityId::new("owlagent.checkpoint"),
                        required: true,
                        failure: saved.err().unwrap_or_else(|| {
                            state_failure("context_compaction_publication_unconfirmed")
                        }),
                    });
                }
            } else {
                outcome.cancel_if_clean(&self.cancellation);
            }
            outcome.add_cleanup(std::mem::take(&mut self.issues));
        } else if manual && matches!(outcome.disposition(), RunDisposition::Completed) {
            outcome.add_cleanup(vec![CleanupIssue {
                owner: CapabilityId::new("owlagent.checkpoint"),
                required: true,
                failure: state_failure("context_compaction_publication_unconfirmed"),
            }]);
        }
        if !self.children.release_pins(&self.boundary.handle).await {
            outcome.add_cleanup(vec![CleanupIssue {
                owner: CapabilityId::new(crate::subagents::DELEGATION_OWNER),
                required: true,
                failure: state_failure("child_pin_retirement_unsettled"),
            }]);
        }
        (outcome, output)
    }

    fn commit_exit_state(&mut self, entered: &mut EnteredRun) -> bool {
        let result = entered.commit_state();
        entered.live().chain.drain_messages(&mut self.issues);
        if let Err(issue) = result {
            if !self.issues.contains(&issue) {
                self.issues.push(*issue);
            }
            return false;
        }
        true
    }

    pub(super) fn snapshot_step(&self, live: &LiveRun) {
        if live.chain.layers.is_empty() {
            return;
        }
        let input_source = self.history.messages.iter().rev().find_map(|message| {
            let Message::Request(request) = message else {
                return None;
            };
            request.parts.iter().rev().find_map(|part| match part {
                RequestPart::UserInput { input, .. } => Some(input.source.clone()),
                _ => None,
            })
        });
        *live.chain.step.lock().expect("step snapshot") =
            Arc::new(crate::capability::chain::StepSnapshot {
                profile: live.model.profile.clone(),
                history: self.history.clone(),
                summary: crate::capability::StepSummary {
                    step: self.step_ordinal,
                    input_source,
                    last_input_tokens: self.last_input_tokens,
                    context_window: live.model.profile.capabilities.context_limit,
                },
            });
    }

    async fn drive_steps(
        &mut self,
        entered: &mut EnteredRun,
    ) -> Result<Option<AcceptedOutput>, SafeFailure> {
        if self.manual_compaction.is_some() {
            let live = entered.live();
            if live
                .execution
                .ordering
                .as_ref()
                .is_some_and(|ordering| !ordering.obligations().is_empty())
            {
                return Err(super::compaction::error("context_compaction_unsettled"));
            }
            let timeout = super::ManualCompaction::timeout(live)
                .ok_or_else(|| super::compaction::error("context_compaction_binding_required"))?;
            return self
                .compact(entered, Some(timeout), None)
                .await
                .map(|()| None);
        }
        let chain = entered.live().chain.clone();
        chain
            .around(RunDraft { _sealed: () }, |_| {
                Box::pin(self.drive_entered(entered)) as owlagent_core::BoxFuture<'_, _>
            })
            .await
    }

    async fn drive_entered(
        &mut self,
        entered: &mut EnteredRun,
    ) -> Result<Option<AcceptedOutput>, SafeFailure> {
        #[cfg(feature = "realtime")]
        if let Some(start) = self.live_start.take() {
            if self.continuation.is_some()
                || self.deferred_restore.is_some()
                || self.deferred.is_some()
                || self.pending_native.is_some()
                || self.history_evidence.is_some()
            {
                return Err(state_failure("realtime_checkpoint_open"));
            }
            return self.live_steps(entered, start).await;
        }
        self.steps(entered).await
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
        self.incorporate(&bound.live).await;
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
        if let Some(action) = &self.manual_compaction {
            action.validate(&plan.live)?;
        }
        let restore::DetachedRestore {
            mut state,
            suspension,
            routes,
            public_parts,
            patch_observations,
        } = restore::prepare(&plan, &request).await?;
        let bound = plan.bind(std::mem::take(&mut state.capabilities))?;
        #[cfg(feature = "otel")]
        if let Some(otel) = &self.otel {
            let content = request
                .input
                .as_ref()
                .map_or(&[][..], |input| input.content.as_slice());
            otel.input(content, &self.definition.0.instructions);
        }
        self.memory = super::memory::RunMemory::bind(&bound.live.chain);
        self.memory.sync_history(state.context.as_ref());
        let uncertain = state.usage.uncertain.clone();
        let original = suspension.as_ref().map(|suspension| {
            (
                suspension.contribution().clone(),
                suspension.usage().usage.counts,
            )
        });
        self.steering.restore(
            Snapshot {
                incorporated: request.cut.incorporated_inputs().to_vec(),
                pending: std::mem::take(&mut state.pending_inputs),
                withdrawn: std::mem::take(&mut state.withdrawn_inputs),
                incorporated_withdrawals: std::mem::take(&mut state.incorporated_withdrawals),
                records: state.admissions.take().unwrap_or_default(),
            },
            &state.history,
        )?;
        let Some(saved) =
            (state.retries <= self.definition.0.max_output_retries).then_some(state.retries)
        else {
            return Err(state_failure("checkpoint_retry_invalid"));
        };
        self.retries = saved;
        self.step_ordinal = state.step_ordinal.unwrap_or(saved);
        self.tool_calls = state.tool_calls;
        self.tool_corrections = state.tool_corrections;
        self.next_reason = routes
            .as_ref()
            .map_or_else(
                || match state.frontier {
                    Frontier::ReadyForModel { reason } => reason,
                    _ => NextModel::Primary,
                },
                |routes| routes.reason,
            )
            .into();
        self.history = state.history;
        self.retired = state.retired.into_iter().collect();
        self.history_evidence = state.history_evidence;
        self.extensions = state.extensions;
        self.pending_native = state.pending_native;
        self.media.accepted_at = state.last_response_at;
        if self.pending_native.is_some()
            && let Some(ordering) = &bound.live.execution.ordering
        {
            ordering.merge(state.execution.clone())?;
            // A failed status lookup still owes the caller the verified effect obligations.
            self.ordering = Some(ordering.clone());
        }
        self.reconcile_native_images(&bound.live, &state.frontier)
            .await?;
        self.context = state.context;
        self.restore_observations = patch_observations;
        self.children.replace(state.children);
        self.companions = state.companions;
        if let Some(mut deferred) = state.deferred {
            deferred
                .origin_run
                .get_or_insert_with(|| request.cut.run_id().clone());
            self.step_ordinal = deferred.ordinal;
            self.next_reason = deferred.reason.into();
            self.deferred = Some(deferred);
            if let Some(mut input) = request.input.take() {
                restore::hydrate_input(&bound.live, &mut input).await?;
                self.queue(input)?;
            }
            let usage = request.resume_usage.then_some(state.usage);
            self.deferred_restore = Some(DeferredRestore {
                request,
                frontier: state.frontier,
                execution: state.execution,
                usage,
            });
            self.preflight(&bound.live)?;
            return Ok(bound);
        }
        Box::pin(self.recover_execution(&bound.live, &state.frontier, state.execution)).await?;
        if let Some(mut input) = request.input.take() {
            restore::hydrate_input(&bound.live, &mut input).await?;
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
            self.public_parts = public_parts
                .into_iter()
                .map(|(id, emitted)| {
                    (
                        id,
                        super::generation::PublicPart {
                            kind: super::PublicPartKind::Text,
                            emitted,
                            opened_here: false,
                        },
                    )
                })
                .collect();
        }
        if self.manual_compaction.is_none()
            && self.pending_native.is_none()
            && suspension.is_none()
            && !matches!(state.frontier, Frontier::ReadyForModel { .. })
        {
            let verified = state.unresolved_primary.is_some();
            if verified {
                self.history.messages.push(Message::Request(ModelRequest {
                    parts: vec![recovery::prompt(recovery::Replacement::Fresh, vec![Content::Text("Resume after verifying the previous model work. Do not repeat completed operations.".into())])],
                    annotations: BTreeMap::new(),
                }));
            }
            if matches!(state.frontier, Frontier::Terminal { .. }) {
                self.retries = 0;
                self.tool_calls = 0;
                self.tool_corrections.clear();
                self.step_ordinal = 0;
            } else if matches!(state.frontier, Frontier::BeforeEffect { .. }) {
                self.step_ordinal = self
                    .step_ordinal
                    .checked_add(1)
                    .ok_or_else(|| state_failure("step_ordinal_exhausted"))?;
            }
            if self.steering.has_pending() {
                self.incorporate(&bound.live).await;
            } else {
                #[cfg(feature = "realtime")]
                let live_reopen = self.live_start.is_some()
                    && matches!(state.frontier, Frontier::Terminal { .. });
                #[cfg(not(feature = "realtime"))]
                let live_reopen = false;
                if !live_reopen
                    && !matches!(
                        state.frontier,
                        Frontier::Interrupted | Frontier::BeforeEffect { .. }
                    )
                {
                    return Err(state_failure("checkpoint_new_input_required"));
                }
                if !verified {
                    self.history.messages.push(Message::Request(ModelRequest {
                        parts: vec![RequestPart::Continuation {
                            source: owlagent_core::ContinuationSource::Driver,
                            reason: "interrupted".into(),
                            context: Vec::new(),
                            annotations: BTreeMap::new(),
                        }],
                        annotations: BTreeMap::new(),
                    }));
                }
            }
        }
        self.preflight(&bound.live)?;
        if let Some(suspension) = suspension {
            if bound
                .live
                .configuration
                .limits()
                .budget
                .exceeded(&self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
            self.continuation = Some(RestoringGeneration {
                cut: request.cut,
                suspension,
                routes,
            });
        }
        Ok(bound)
    }

    fn queue(&mut self, input: RunInput) -> Result<(), SafeFailure> {
        let key = input.key.clone();
        self.steering.seed(input)?;
        self.memory_input = Some(key);
        Ok(())
    }

    fn take_inputs(&self) -> Vec<RequestPart> {
        self.input_parts(self.steering.take_inputs())
    }

    fn input_parts(
        &self,
        inputs: VecDeque<Arc<crate::checkpoint::PendingInput>>,
    ) -> Vec<RequestPart> {
        if inputs.is_empty() {
            return Vec::new();
        }
        let steering: BTreeSet<_> = self
            .steering
            .snapshot()
            .records
            .into_iter()
            .map(|record| record.receipt.input)
            .collect();
        inputs
            .into_iter()
            .map(|input| {
                let input = Arc::unwrap_or_clone(input);
                let kind = if steering.contains(&input.key) {
                    "steer"
                } else {
                    "task"
                };
                RequestPart::UserInput {
                    input: input.key,
                    content: input.content,
                    annotations: super::context_recovery::provenance(kind),
                }
            })
            .collect()
    }

    async fn incorporate(&mut self, live: &LiveRun) {
        let mut parts = self.take_inputs();
        super::media::capture_inputs(live, &mut parts).await;
        self.append_inputs(parts);
    }

    fn append_inputs(&mut self, parts: Vec<RequestPart>) {
        if parts.is_empty() {
            return;
        }
        if let Some(Message::Request(request)) = self.history.messages.last_mut() {
            request.parts.extend(parts);
        } else {
            self.history.messages.push(Message::Request(ModelRequest {
                parts,
                annotations: BTreeMap::new(),
            }));
        }
    }

    pub(super) async fn save(
        &mut self,
        live: &LiveRun,
        capabilities: &CapabilityState,
        frontier: Frontier,
    ) -> Result<Option<PublicationReceipt>, SafeFailure> {
        let cut = self.cut_state(live, capabilities, frontier)?;
        self.publish_cut(live, cut).await
    }

    pub(super) fn cut_state(
        &mut self,
        live: &LiveRun,
        capabilities: &CapabilityState,
        frontier: Frontier,
    ) -> Result<(Box<HarnessState>, Vec<InputKey>), SafeFailure> {
        let environments = live
            .environment
            .as_ref()
            .map(crate::environment::EnvironmentOwner::snapshot)
            .transpose()
            .map_err(|error| error.safe())?
            .unwrap_or_default();
        let inputs = self.steering.snapshot();
        let usage = self
            .recovery
            .lock()
            .checkpoint(self.reporting.uncertain.as_ref());
        let capabilities = if matches!(frontier, Frontier::Terminal { .. }) {
            capabilities.clone()
        } else {
            live.chain
                .snapshot(capabilities)
                .map_err(|issue| issue.failure)?
        };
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
        state.capabilities = capabilities;
        state.environments = environments;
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
        state.tool_calls = self.tool_calls;
        state.tool_corrections.clone_from(&self.tool_corrections);
        state.retired = self.retired.iter().cloned().collect();
        state.pending_inputs = inputs.pending;
        state.withdrawn_inputs = inputs.withdrawn;
        state.incorporated_withdrawals = inputs.incorporated_withdrawals;
        state.admissions = (!inputs.records.is_empty()).then_some(inputs.records);
        state
            .unresolved_primary
            .clone_from(&self.unresolved_primary);
        state.extensions.clone_from(&self.extensions);
        state.pending_native.clone_from(&self.pending_native);
        state.last_response_at.clone_from(&self.media.accepted_at);
        state.context.clone_from(&self.context);
        state.children = self.children.snapshot();
        state.companions.clone_from(&self.companions);
        Ok((Box::new(state), inputs.incorporated))
    }

    pub(super) async fn publish_cut(
        &mut self,
        live: &LiveRun,
        (state, incorporated): (Box<HarnessState>, Vec<InputKey>),
    ) -> Result<Option<PublicationReceipt>, SafeFailure> {
        match self
            .boundary
            .deliver(live, state, incorporated, self.delivery.sequence(), None)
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
        validate_attribution(run, &run.model)?;
        self.check_history()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "settle each Step once before choosing its next transition"
    )]
    async fn steps(&mut self, run: &mut EnteredRun) -> Result<Option<AcceptedOutput>, SafeFailure> {
        let limit = self.definition.0.max_output_retries;
        loop {
            check_running(&self.cancellation, self.deadline)?;
            self.primary_work = PrimaryWork::default();
            self.retry_patch(run).await?;
            self.join_text_compaction(run).await?;
            let mut step = StepFacts {
                ordinal: self.step_ordinal,
                reason: self.next_reason,
                disposition: None,
            };
            if self.deferred_restore.is_none() && self.pending_native.is_none() {
                let mut inputs = self.input_parts(self.steering.take_between_steps());
                super::media::capture_inputs(run.live(), &mut inputs).await;
                self.append_inputs(inputs);
            }
            self.snapshot_step(run.live());
            let observed_step = self.started;
            if observed_step {
                self.emit(
                    RunObservation::StepStarted {
                        ordinal: u64::from(self.step_ordinal),
                    },
                    true,
                )
                .await;
            }
            run.live()
                .chain
                .observe(&RunFact::StepStarted(step.clone()))
                .await?;
            let issue_base = self.issues.len();
            let chain = run.live().chain.clone();
            let result = chain
                .around(
                    StepDraft {
                        facts: step.clone(),
                    },
                    |_| Box::pin(self.step(run, &step)),
                )
                .await;
            if matches!(
                &result,
                Err(StepFailure::Run(_)) | Ok(StepEnd::Completed(_) | StepEnd::Suspended)
            ) {
                self.steering.close();
            }
            step.disposition =
                Some(self.disposition(result.as_ref().err().map(StepFailure::failure)));
            if observed_step {
                self.emit(
                    RunObservation::StepFinished {
                        ordinal: u64::from(self.step_ordinal),
                    },
                    true,
                )
                .await;
            }
            if result.is_ok() {
                run.live()
                    .chain
                    .observe(&RunFact::StepFinished(step.clone()))
                    .await?;
            }
            if let Err(issue) = run.commit_state() {
                let failure = issue.failure.clone();
                self.issues.push(*issue);
                return Err(failure);
            }
            let actions = run.live().chain.drain_messages(&mut self.issues);
            let reason = match result {
                Err(StepFailure::Run(error)) => return Err(error),
                Err(StepFailure::Model(failed)) => {
                    if failed.work.native_context_limit() {
                        self.recover_window(run, &failed.work, issue_base, &failed.failure)
                            .await?
                    } else {
                        self.replace_model(run.live(), *failed, issue_base, false)
                            .await?
                    }
                }
                Err(StepFailure::Preempted(failed)) => {
                    if failed.work.native_context_limit() {
                        return Err(failed.failure);
                    }
                    self.replace_model(run.live(), *failed, issue_base, true)
                        .await?
                }
                Ok(StepEnd::Suspended) => return Ok(None),
                Ok(StepEnd::Completed(value)) => return Ok(value),
                Ok(StepEnd::Continue(reason)) => reason,
                Err(StepFailure::Output(error)) => {
                    if self.has_required_cleanup(issue_base) || self.retries >= limit {
                        return Err(*error.failure);
                    }
                    self.retries += 1;
                    let mut parts = vec![RequestPart::RetryPrompt {
                        call: None,
                        source: RetryPromptSource::Validator,
                        content: vec![Content::Text(error.prompt())],
                        annotations: BTreeMap::new(),
                    }];
                    let mut inputs = self.take_inputs();
                    super::media::capture_inputs(run.live(), &mut inputs).await;
                    parts.extend(inputs);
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
                .exhausted(&self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
            self.step_ordinal = self
                .step_ordinal
                .checked_add(1)
                .ok_or_else(|| state_failure("step_ordinal_exhausted"))?;
            self.apply_actions(run, actions).await?;
            self.next_reason = reason;
            if reason != NewGenerationReason::Recovery {
                self.start_text_compaction(run);
            }
            self.reporting.resume();
            if reason == NewGenerationReason::OutputRetry {
                self.emit(
                    RunObservation::Recovery {
                        retry: self.retries,
                        limit,
                        reason,
                        delay: std::time::Duration::ZERO,
                    },
                    true,
                )
                .await;
            }
        }
    }

    async fn apply_actions(
        &mut self,
        run: &mut EnteredRun,
        actions: Vec<DriverAction>,
    ) -> Result<(), SafeFailure> {
        if actions.is_empty() || self.continuation.is_some() || self.history_evidence.is_some() {
            return Ok(());
        }
        if actions
            .iter()
            .any(|action| matches!(action, DriverAction::RequestCompaction))
        {
            let timeout = run
                .live()
                .compaction
                .as_ref()
                .and_then(|c| c.summary_timeout);
            self.compact(run, timeout, None).await?;
        }
        self.append_inputs(
            actions
                .into_iter()
                .filter_map(|action| match action {
                    DriverAction::Nudge(text) if !text.trim().is_empty() => {
                        Some(RequestPart::RetryPrompt {
                            call: None,
                            source: RetryPromptSource::Policy,
                            content: vec![Content::Text(text)],
                            annotations: BTreeMap::new(),
                        })
                    }
                    _ => None,
                })
                .collect(),
        );
        Ok(())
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
        if let Some(pending) = self.pending_native.clone() {
            return Box::pin(self.resume_native_response(run, step, pending)).await;
        }
        let chain = run.live().chain.clone();
        if self.continuation.is_none() {
            self.process_history(run).await?;
        }
        let mut compacted = false;
        let (surface, requirement, accepted, issue_base) = loop {
            if let Some(result) = chain
                .around(RequestView::default(), |request| {
                    Box::pin(self.model_step(run, step, request, compacted))
                })
                .await?
            {
                break result;
            }
            compacted = true;
        };
        self.finish_step(run, &surface, &requirement, accepted, issue_base)
            .await
    }
    pub(super) async fn process_history(
        &mut self,
        run: &mut EnteredRun,
    ) -> Result<(), SafeFailure> {
        let live = run.live();
        let mut staged = None;
        let mut fold = None;
        for layer in &live.chain.layers {
            let view = live
                .chain
                .view(layer, Some(staged.as_ref().unwrap_or(&self.history)));
            let Some(patch) = live.chain.guard(layer.hooks.process_history(view)).await? else {
                continue;
            };
            let next = staged.get_or_insert_with(|| self.history.clone());
            edit_text(next, &patch.edits)?;
            if let Some(prefix) = patch.fold
                && fold.replace((prefix, layer.hooks.clone())).is_some()
            {
                return Err(state_failure("conflicting_history_folds"));
            }
        }
        if let Some(next) = staged {
            validate_history(
                &self.identity.history,
                &next,
                &self.retired,
                self.history_evidence.as_ref(),
            )
            .map_err(|_| state_failure("invalid_history_patch"))?;
            // Validate every owner namespace before publishing the edited history.
            run.flush_state()?;
            let original = std::mem::replace(&mut self.history, next);
            if let Some((prefix, owner)) = fold {
                let mut installed = false;
                let commit = || {
                    installed = true;
                    owner.history_fold_applied();
                };
                if let Err(error) = self.fold_prefix(run, prefix, commit).await {
                    // A failed observer cannot undo an already installed patch.
                    if !installed {
                        self.history = original;
                    }
                    return Err(error);
                }
            } else {
                self.snapshot_step(run.live());
                run.live().chain.observe(&RunFact::HistoryReplaced).await?;
            }
        }
        Ok(())
    }
    #[expect(
        clippy::too_many_lines,
        reason = "the attempt hook, response fence, and shielded exit share one scope"
    )]
    async fn model_step(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
        request: RequestView,
        compacted: bool,
    ) -> Result<
        Option<(
            Arc<PreparedSurface>,
            OutputRequirement,
            GenerationEnd,
            usize,
        )>,
        StepFailure,
    > {
        let Some(PreparedStep {
            mut surface,
            projection,
            baseline,
        }) = self.prepare(run, step, request, compacted).await?
        else {
            return Ok(None);
        };
        self.protect_request(run.live(), run.state(), step).await?;
        let mut binding = self.generation_binding(&run.live().model);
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
        let requirement = projection.request.output().clone();
        let mut entered = 0;
        let issue_base = self.issues.len();
        let attempt_cancel = self.cancellation.child_token();
        self.delivery.state().attempt = Some(attempt_cancel.clone());
        // A continuation is not active until the provider opens it with the rebound proof.
        if !matches!(path, GenerationPath::ProviderContinuation(_)) {
            self.steering.phase(Phase::Attempt {
                id: binding.attempt.clone(),
                cancel: attempt_cancel.clone(),
            });
        }
        #[cfg(feature = "otel")]
        let attempt_span = self.otel.as_mut().map(crate::otel::Run::attempt);
        let accepted = match run
            .observe_attempt(
                RunFact::AttemptStarted(attempt.clone()),
                Some(&mut entered),
                &attempt_cancel,
            )
            .await
        {
            Ok(()) => {
                self.attempt(
                    run,
                    binding,
                    step.reason,
                    path,
                    PreparedStep {
                        surface: &mut surface,
                        projection,
                        baseline,
                    },
                    &attempt_cancel,
                    #[cfg(feature = "otel")]
                    attempt_span
                        .as_ref()
                        .and_then(crate::otel::Operation::context),
                )
                .await
            }
            Err(error) => Err(error),
        };
        let preempted = accepted.is_err()
            && !self.primary_work.accepted
            && !self.steering.commit_attempt(&attempt.attempt, false)
            && self.steering.attempt_preempted();
        if accepted.is_err() && !self.primary_work.accepted {
            self.unresolved_primary = self
                .primary_work
                .evidence
                .as_ref()
                .filter(|evidence| {
                    matches!(
                        evidence.dispatch,
                        owlagent_model::DispatchEvidence::Possible
                            | owlagent_model::DispatchEvidence::Dispatched
                    )
                })
                .cloned()
                .map(Box::new);
        }
        attempt.disposition = Some(
            if matches!(&accepted, Ok(GenerationEnd::Suspended(_)))
                && !self.cancellation.is_cancelled()
            {
                RunDisposition::Suspended
            } else {
                self.disposition(accepted.as_ref().err())
            },
        );
        run.finish_attempt(attempt, entered, &mut self.issues).await;
        #[cfg(feature = "otel")]
        drop(attempt_span);
        let shield = accepted.is_err() || self.issues.len() > issue_base;
        if self.started {
            self.report_usage(
                run.live(),
                run.live().configuration.requires_usage_reporting(),
                shield,
            )
            .await;
        }
        self.delivery.state().attempt = None;
        let accepted = match accepted {
            Err(_)
                if preempted
                    && !self.cancellation.is_cancelled()
                    && (!self.primary_work.failed || self.primary_work.native_context_limit()) =>
            {
                return Err(StepFailure::Preempted(Box::new(ModelFailure {
                    failure: preempted_attempt(),
                    work: std::mem::take(&mut self.primary_work),
                })));
            }
            Err(failure) if self.primary_work.failed || self.primary_work.output_limit => {
                return Err(StepFailure::Model(Box::new(ModelFailure {
                    failure,
                    work: std::mem::take(&mut self.primary_work),
                })));
            }
            outcome => outcome?,
        };
        Ok(Some((surface, requirement, accepted, issue_base)))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one recovery transaction checks evidence before scheduling"
    )]
    async fn replace_model(
        &mut self,
        live: &LiveRun,
        failed: ModelFailure,
        issue_base: usize,
        preempted: bool,
    ) -> Result<NewGenerationReason, SafeFailure> {
        #[cfg(feature = "otel")]
        let _recovery = self.otel_operation(crate::otel::Kind::Recovery, None);
        let ModelFailure { failure, work } = &failed;
        check_running(&self.cancellation, self.deadline)?;
        if !preempted && live.model_recovery.is_none() {
            return Err(failure.clone());
        }
        if let Some(issue) = self.issues[issue_base..]
            .iter()
            .find(|issue| issue.required)
        {
            return Err(issue.failure.clone());
        }
        {
            let ledger = self.recovery.lock();
            if live
                .configuration
                .limits()
                .budget
                .exhausted(&ledger.totals())
            {
                return Err(usage_limit());
            }
            if ledger.pending.accounting_gap.is_some()
                || !ledger.pending.unfenced.is_empty()
                || !ledger.pending.holds.is_empty()
            {
                return Err(failure.clone());
            }
        }
        let policy = if preempted {
            None
        } else {
            let Some(policy) = &live.model_recovery else {
                return Err(failure.clone());
            };
            let Some(cause) = recovery::classify(&failed) else {
                return Err(failure.clone());
            };
            if cause == super::ModelRecoveryReason::OutputLimit && !policy.retry_output_limit {
                return Err(failure.clone());
            }
            self.recovery_streak = self.recovery_streak.saturating_add(1);
            if self.recovery_streak >= policy.max_attempts {
                return Err(failure.clone());
            }
            Some((policy, cause))
        };
        self.steering.phase(Phase::Preparing);
        let replacement = work
            .replacement(live, preempted || work.output_limit)
            .await?;
        if replacement == recovery::Replacement::Fresh {
            let evidence = work.evidence.as_ref().expect("verified generation");
            crate::usage::resolve_native_effects(
                &mut self.recovery.lock().pending.native_effects,
                evidence,
            );
        }
        if !live.model_authorized() {
            return Err(failure.clone());
        }
        let context = match policy {
            Some((policy, cause)) => {
                let retry = super::ModelRecoveryContext {
                    retry: self.recovery_streak,
                    cause,
                };
                let delay = recovery::sample_delay(policy, retry);
                self.emit(
                    RunObservation::Recovery {
                        retry: self.recovery_streak,
                        limit: policy.max_attempts,
                        reason: NewGenerationReason::Recovery,
                        delay,
                    },
                    true,
                )
                .await;
                recovery::continuation(live, policy, retry, delay).await?
            }
            None => vec![Content::Text(
                "Continue from the adjusted conversation and attend to the new input.".into(),
            )],
        };
        if !live.model_authorized() {
            return Err(failure.clone());
        }
        let part = recovery::prompt(replacement, context);
        match replacement {
            recovery::Replacement::Fresh => {
                self.history.messages.push(Message::Request(ModelRequest {
                    parts: vec![part],
                    annotations: BTreeMap::new(),
                }));
            }
            recovery::Replacement::Continue => self.append_inputs(vec![part]),
            recovery::Replacement::Undispatched if !preempted => self.append_inputs(vec![part]),
            recovery::Replacement::Undispatched => (),
        }
        self.unresolved_primary = None;
        self.steering.phase(Phase::BetweenSteps);
        Ok(if preempted {
            NewGenerationReason::Primary
        } else {
            NewGenerationReason::Recovery
        })
    }

    async fn finish_step(
        &mut self,
        run: &mut EnteredRun,
        surface: &Arc<PreparedSurface>,
        requirement: &OutputRequirement,
        generation: GenerationEnd,
        issue_base: usize,
    ) -> Result<StepEnd, StepFailure> {
        let candidate = match generation {
            GenerationEnd::Complete(candidate, _) => candidate,
            GenerationEnd::Suspended(suspension) => {
                self.history_evidence = Some(restore::suspension_tail(
                    &self.identity.history,
                    &suspension,
                    std::mem::take(&mut self.public_parts)
                        .into_iter()
                        .filter_map(|(id, part)| {
                            (part.kind == super::PublicPartKind::Text).then_some((id, part.emitted))
                        })
                        .collect(),
                    restore::SuspendedRoutes {
                        digest: surface.route_digest(),
                        reason: checkpoint_reason(self.next_reason),
                        projection: self.projection_selection.take(),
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
                    .exceeded(&self.recovery.lock().totals())
                {
                    return Err(usage_limit().into());
                }
                return Ok(StepEnd::Suspended);
            }
        };
        self.finish_response(
            run,
            surface,
            requirement,
            &candidate.parts,
            candidate.invalid_structured_output,
            issue_base,
        )
        .await
    }

    async fn finish_response(
        &mut self,
        run: &mut EnteredRun,
        surface: &Arc<PreparedSurface>,
        requirement: &OutputRequirement,
        parts: &[ResponsePart],
        invalid_structured_output: bool,
        issue_base: usize,
    ) -> Result<StepEnd, StepFailure> {
        let live = run.live();
        let blocked = check_running(&self.cancellation, self.deadline)
            .err()
            .or_else(|| {
                live.configuration
                    .limits()
                    .budget
                    .exceeded(&self.recovery.lock().totals())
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
                .settle_batch(
                    run,
                    surface,
                    parts,
                    blocked,
                    #[cfg(feature = "realtime")]
                    None,
                )
                .await
                .map_err(StepFailure::Run);
        }
        check_running(&self.cancellation, self.deadline)?;
        if live
            .configuration
            .limits()
            .budget
            .exceeded(&self.recovery.lock().totals())
        {
            return Err(usage_limit().into());
        }
        if self.has_required_cleanup(issue_base) {
            return Ok(StepEnd::Completed(None));
        }
        let may_continue = !live
            .configuration
            .limits()
            .budget
            .exhausted(&self.recovery.lock().totals());
        let draft = output::draft(requirement, parts, invalid_structured_output);
        let output = &self.definition.0.output;
        let result = live.chain.around(draft, |draft| async move {
            let candidate = output::candidate(requirement, draft).map_err(OutputIssue::validation)?;
            tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(OutputIssue::Fatal(error)),
                result = output.accept(candidate) => result,
            }
        }).await?;
        if self.steering.close_or_continue(may_continue) {
            Ok(StepEnd::Continue(NewGenerationReason::Primary))
        } else {
            Ok(StepEnd::Completed(Some(result)))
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
                .exhausted(&self.recovery.lock().totals())
            {
                return Err(usage_limit());
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "preserve one attempt fence across generation, repair and acceptance"
    )]
    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_arguments,
            reason = "carry the explicit attempt span into both provider requests"
        )
    )]
    async fn attempt(
        &mut self,
        run: &mut EnteredRun,
        binding: GenerationBinding,
        reason: NewGenerationReason,
        path: GenerationPath,
        PreparedStep {
            surface,
            baseline,
            mut projection,
        }: PreparedStep<&mut Arc<PreparedSurface>>,
        cancel: &CancellationToken,
        #[cfg(feature = "otel")] parent_span: Option<&opentelemetry::Context>,
    ) -> Result<GenerationEnd, SafeFailure> {
        let context = measure(&projection.request, &projection.sidecar);
        run.observe_attempt(
            RunFact::ModelRequest(ModelRequestFacts {
                attempt: binding.attempt.clone(),
                response: binding.response.clone(),
                context: context.clone(),
                selected_model_id: run.live().model.profile.route.model_id.clone(),
            }),
            None,
            cancel,
        )
        .await?;
        self.primary_work.entered = true;
        self.primary_work.continued = matches!(path, GenerationPath::ProviderContinuation(_));
        let mut current = binding.clone();
        let mut reason = reason;
        let mut path = path;
        let mut context = context;
        let mut repaired = false;
        let issue_base = self.issues.len();
        let end = loop {
            let original = projection.request.clone();
            self.primary_work.has_native_tools = original
                .tools()
                .iter()
                .any(|tool| matches!(tool, owlagent_model::ToolDefinition::Native { .. }));
            let result = Box::pin(self.generate(
                run.live(),
                current.clone(),
                reason,
                path,
                original.clone(),
                context,
                GenerationPurpose::Primary(cancel),
                #[cfg(feature = "otel")]
                parent_span,
            ))
            .await;
            let error = match result {
                Ok(end) => break end,
                Err(error) => error,
            };
            if self.primary_work.continued
                || !self.primary_work.proved_undispatched()
                || self.issues.len() != issue_base
                || check_running(cancel, self.deadline).is_err()
            {
                return Err(error);
            }
            match self.primary_work.proposal.take() {
                Some(owlagent_model::RecoveryProposal::Repair {
                    reason: proposed,
                    projection: next,
                }) if !repaired => {
                    if proposed == NewGenerationReason::Trim {
                        let Some(removed) = super::projection::effective_trim(&original, &next)
                        else {
                            return Err(error);
                        };
                        projection.save_trim(&removed)?;
                    }
                    repaired = true;
                    reason = proposed;
                    projection.request = *next;
                }
                Some(owlagent_model::RecoveryProposal::Fallback { route }) => {
                    run.switch_route(&route)?;
                    self.snapshot_step(run.live());
                    *surface = self.prepare_surface(run, &baseline.step).await?.0;
                    let live = run.live();
                    let mut snapshot = baseline.snapshot.clone();
                    self.attach_surface(&mut snapshot, surface);
                    let mut options = baseline.options.clone();
                    options.tools = surface.tools().to_vec();
                    options.tools.extend(live.native_tools.clone());
                    Self::project_request(&baseline.request, live, &mut snapshot, &mut options)
                        .await?;
                    options.requested_id = live.model.selector.id.clone();
                    projection = self
                        .render_media(live, &snapshot, options, baseline.fallback.as_ref(), None)
                        .await?;
                    if projection.request.output() != original.output() {
                        return Err(error);
                    }
                    current.route = *route;
                    reason = NewGenerationReason::Fallback;
                }
                _ => return Err(error),
            }
            current.contribution.record_id = UsageRecordId::new(uuid::Uuid::new_v4().to_string());
            context = measure(&projection.request, &projection.sidecar);
            self.primary_work = PrimaryWork {
                entered: true,
                input_count_repair: reason == NewGenerationReason::Trim,
                ..Default::default()
            };
            path = GenerationPath::NewGeneration(reason);
        };
        let GenerationEnd::Complete(candidate, native_unmatched) = end else {
            self.projection_selection = Some(projection.selection);
            self.steering.commit_attempt(&binding.attempt, true);
            return Ok(end);
        };
        self.last_input_tokens = candidate.usage.counts.input_tokens;
        let facts = ModelResponseFacts {
            attempt: candidate.metadata.attempt.clone(),
            response: candidate.id.clone(),
            call_id: candidate.metadata.call_id.clone(),
            transport: candidate.metadata.transport,
            finish: candidate.finish_reason,
            usage: candidate.usage.counts,
        };
        let observed = run
            .observe_attempt(RunFact::ModelResponse(facts), None, cancel)
            .await;
        if observed.is_ok() {
            self.primary_work.failed = matches!(
                candidate.finish_reason,
                FinishReason::ContextExhausted | FinishReason::Filtered | FinishReason::Failure
            );
            if candidate.finish_reason == FinishReason::OutputLimit {
                self.primary_work.output_limit = true;
                self.append_interrupted_candidate(&candidate);
            }
        }
        let decision = self.acceptance(&candidate, surface, observed, native_unmatched);
        let decision = match decision {
            Ok((mut response, batch)) if self.steering.commit_attempt(&binding.attempt, false) => {
                self.primary_work.accepted = true;
                self.unresolved_primary = None;
                self.memory.select(&projection.selection);
                let must_save = if run.live().native_image_saver.is_some() {
                    super::media::needs_native_save(&response)
                } else {
                    Ok(false)
                };
                let saved = match must_save {
                    Ok(true) => {
                        self.pending_native = Some(Box::new(PendingNativeResponse {
                            response: response.clone(),
                            call: candidate.metadata.call_id.clone(),
                            routes: surface.route_digest(),
                            output: super::media::output_digest(projection.request.output()),
                        }));
                        self.save_native_images(
                            run.live(),
                            run.state(),
                            &candidate.metadata.call_id,
                            &mut response,
                        )
                        .await
                    }
                    Ok(false) => Ok(()),
                    Err(error) => Err(error),
                };
                if saved.is_ok() {
                    self.commit_native_response(run.live(), response, &batch, surface)
                        .await;
                }
                saved
            }
            Ok(_) => Err(preempted_attempt()),
            Err(error) => Err(error),
        };
        if decision.is_err() && !self.primary_work.accepted {
            let preempted = !self.steering.commit_attempt(&binding.attempt, false)
                && self.steering.attempt_preempted();
            if preempted && !self.primary_work.output_limit {
                self.append_interrupted_candidate(&candidate);
            }
        }
        if decision.is_ok() {
            if let Some(evidence) = &self.primary_work.evidence {
                crate::usage::resolve_native_effects(
                    &mut self.recovery.lock().pending.native_effects,
                    evidence,
                );
            }
            self.emit_memory().await;
        }
        self.emit(
            RunObservation::ModelResponse {
                response: candidate.id.clone(),
                accepted: self.primary_work.accepted,
            },
            true,
        )
        .await;
        decision?;
        Ok(GenerationEnd::Complete(candidate, native_unmatched))
    }

    async fn resume_native_response(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
        pending: Box<PendingNativeResponse>,
    ) -> Result<StepEnd, StepFailure> {
        let issue_base = self.issues.len();
        let (surface, output, fallback) = self.prepare_surface(run, step).await?;
        let output = std::iter::once(output)
            .chain(fallback)
            .find(|output| super::media::output_digest(output) == pending.output)
            .ok_or_else(|| state_failure("native_image_output_changed"))?;
        if surface.route_digest() != pending.routes {
            return Err(state_failure("checkpoint_tool_routes_changed").into());
        }
        let mut response = pending.response;
        let batch = CallBatch::from_response(self.identity.history.clone(), &response)
            .map_err(|_| state_failure("model_call_batch_invalid"))?;
        self.save_native_images(run.live(), run.state(), &pending.call, &mut response)
            .await?;
        let parts = response.parts.clone();
        self.commit_native_response(run.live(), response, &batch, &surface)
            .await;
        self.emit_memory().await;
        self.finish_response(run, &surface, &output, &parts, false, issue_base)
            .await
    }

    async fn commit_native_response(
        &mut self,
        live: &LiveRun,
        response: ModelResponse,
        batch: &CallBatch,
        surface: &PreparedSurface,
    ) {
        self.pending_native = None;
        self.extensions
            .remove(super::media::NATIVE_IMAGES_ANNOTATION);
        self.recovery_streak = 0;
        if let Some(context) = &mut self.context {
            context.recovery = None;
            if context.deferred_recovery.is_some() {
                context.clear_deferred();
            }
        }
        if live
            .media_projection
            .as_ref()
            .is_some_and(|media| media.cold_start.is_some())
        {
            self.media.accepted_at = Some((response.id.clone(), OffsetDateTime::now_utc()));
        }
        self.memory.accept(&response.id);
        self.observe_accepted_calls(&response, surface).await;
        self.append_accepted_response(response, batch);
    }

    fn append_interrupted_candidate(&mut self, candidate: &ResponseCandidate) {
        let parts: Vec<_> = candidate
            .parts
            .iter()
            .filter(|part| {
                !matches!(
                    part,
                    ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_)
                )
            })
            .cloned()
            .collect();
        if !parts.is_empty() {
            self.append_response(
                candidate.id.clone(),
                parts,
                candidate.metadata.provider_response_id.clone(),
                ResponseStatus::InterruptedPrefix,
            );
        }
    }

    pub(super) fn acceptance(
        &self,
        candidate: &ResponseCandidate,
        surface: &PreparedSurface,
        observed: Result<(), SafeFailure>,
        native_unmatched: bool,
    ) -> Result<(ModelResponse, CallBatch), SafeFailure> {
        let has_slots = candidate.parts.iter().any(|part| {
            matches!(
                part,
                ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_)
            )
        });
        let invalid_name = candidate.parts.iter().any(|part| match part {
            ResponsePart::ToolCall(call) => {
                !surface.is_gate(&call.tool_name)
                    && surface.direct(&call.tool_name).is_none()
                    && surface.control(&call.tool_name).is_none()
            }
            ResponsePart::OutputCall(call) => !surface.output(&call.output_name),
            _ => false,
        });
        let unsupported = matches!(
            candidate.finish_reason,
            FinishReason::Stop | FinishReason::ToolRequest
        ) && (native_unmatched
            || invalid_name
            || candidate.finish_reason == FinishReason::ToolRequest && !has_slots);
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
            if !native_unmatched {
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

    pub(super) async fn report_usage(&mut self, live: &LiveRun, required: bool, shield: bool) {
        let result = self
            .reporting
            .report(
                &live.reporters,
                &self.recovery,
                &self.identity.run_id,
                &live.cancellation,
                live.configuration.limits().deadline,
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
                &record.usage.counts,
                self.continuation_usage.as_ref(),
            );
        }
        for chunk in display_chunks(&scope, changes) {
            self.emit(RunObservation::UsageReport(chunk), true).await;
        }
    }

    pub(super) fn generation_binding(
        &self,
        model: &super::bindings::BoundModel,
    ) -> GenerationBinding {
        let fresh = || uuid::Uuid::new_v4().to_string();
        GenerationBinding {
            run: self.identity.run_id.clone(),
            attempt: ModelAttemptId::new(fresh()),
            response: ResponseId::new(fresh()),
            route: model.profile.route.clone(),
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
            Arc<PreparedSurface>,
            OutputRequirement,
            Option<OutputRequirement>,
        ),
        SafeFailure,
    > {
        self.prepare_surface_with(
            run,
            step,
            Vec::new(),
            false,
            #[cfg(feature = "realtime")]
            None,
        )
        .await
    }

    pub(super) async fn prepare_surface_with(
        &mut self,
        run: &mut EnteredRun,
        _step: &StepFacts,
        extra: Vec<crate::tools::surface::Candidate>,
        realtime: bool,
        #[cfg(feature = "realtime")] desktop: Option<&crate::realtime::DesktopController>,
    ) -> Result<
        (
            Arc<PreparedSurface>,
            OutputRequirement,
            Option<OutputRequirement>,
        ),
        SafeFailure,
    > {
        let live = run.live();
        if let Some(binding) = &live.request_context
            && live
                .chain
                .layers
                .iter()
                .any(|layer| layer.hooks.uses_skill_catalog())
        {
            super::skills::prepare(live, binding).await?;
        }
        let mut candidates = run.tool_candidates().await?;
        candidates.extend(extra);
        if realtime {
            if candidates.iter().any(|c| {
                c.tool.declaration.authority != crate::tools::DefinitionAuthority::Operator
            }) {
                return Err(super::projection::invalid(
                    "definition_gate_live_unsupported",
                ));
            }
            candidates.retain(|candidate| {
                #[cfg(feature = "realtime")]
                if candidate.tool.computer_coordinates().is_some() {
                    return desktop
                        .zip(run.live().environment_for(&candidate.owner).as_ref())
                        .is_some_and(|(desktop, environment)| {
                            if let Some(facet) = candidate.tool.accessibility_facet() {
                                facet
                                    .actions()
                                    .any(|action| desktop.offers(environment, action))
                            } else {
                                candidate
                                    .tool
                                    .environment_action()
                                    .is_some_and(|action| desktop.offers(environment, action))
                            }
                        });
                }
                #[cfg(feature = "codeact")]
                if candidate.tool.codeact_runner().is_some() {
                    return true; // A realtime runner remains foreground regardless of its ordinary retention option.
                }
                candidate.tool.declaration.release_after.is_none()
                    && candidate.tool.external_contract().is_none()
            });
        }
        let live = run.live();
        let (output, fallback) = if realtime {
            (OutputRequirement::Text, None)
        } else {
            output::requirements(&self.definition)
        };
        let declarations = match &output {
            OutputRequirement::OutputTool { declarations, .. } => declarations.as_slice(),
            _ => &[],
        };
        let core = &self.definition.0;
        let surface = PreparedSurface::freeze(
            candidates,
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
        let targets = live
            .chain
            .layers
            .iter()
            .any(|l| l.hooks.uses_surface_targets());
        live.chain
            .observe(&RunFact::SurfacePrepared(surface.view(|t| {
                targets
                    && super::pipeline::passive_authority(
                        live,
                        t,
                        &super::pipeline::target_scope(t),
                    )
            })))
            .await?;
        Ok((Arc::new(surface), output, fallback))
    }

    async fn prepare(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
        request: RequestView,
        compacted: bool,
    ) -> Result<Option<PreparedStep>, SafeFailure> {
        let (surface, output, fallback) = self.prepare_surface(run, step).await?;
        let mut snapshot = self.request_snapshot(run, step, true).await?;
        if compacted {
            self.memory.discard_projection(&mut snapshot.data);
        }
        let live = run.live();
        let mut tools = surface.tools().to_vec();
        tools.extend(live.native_tools.clone());
        let mut options = ProjectionOptions {
            requested_id: live.configuration.model().id.clone(),
            provider_file_authorizer: live.provider_file_authorizer.clone(),
            output,
            tools,
            settings: live.settings.clone(),
            ..Default::default()
        };
        let baseline = Box::new(ProjectionBaseline {
            step: step.clone(),
            snapshot: snapshot.clone(),
            request,
            options: options.clone(),
            fallback: fallback.clone(),
        });
        self.attach_surface(&mut snapshot, &surface);
        Self::project_request(&baseline.request, live, &mut snapshot, &mut options).await?;
        let suspended = self.continuation.as_ref().map(|restore| {
            restore
                .routes
                .as_ref()
                .and_then(|routes| routes.projection.clone())
        });
        let projection = match self
            .render_media(
                live,
                &snapshot,
                options.clone(),
                fallback.as_ref(),
                suspended.as_ref(),
            )
            .await
        {
            Err(error)
                if error.code == "request_context_budget_exceeded"
                    && suspended.is_none()
                    && !compacted =>
            {
                let Some(timeout) = live
                    .compaction
                    .as_ref()
                    .and_then(|compaction| compaction.summary_timeout)
                else {
                    return Err(error);
                };
                self.compact(run, Some(timeout), None).await?;
                return Ok(None);
            }
            result => result?,
        };
        Ok(Some(PreparedStep {
            baseline,
            surface,
            projection,
        }))
    }

    async fn render_media(
        &mut self,
        live: &LiveRun,
        snapshot: &super::projection::Snapshot,
        options: ProjectionOptions,
        fallback: Option<&owlagent_model::OutputRequirement>,
        suspended: Option<&Option<super::projection::ProjectionSelection>>,
    ) -> Result<super::projection::RenderedProjection, SafeFailure> {
        use super::projection::ProjectionMode;
        use std::borrow::Cow;
        let projected = self.project_messages(&snapshot.messages)?;
        let canonical = std::mem::replace(
            &mut self.history,
            CanonicalHistory {
                scope: self.identity.history.clone(),
                messages: Vec::new(),
            },
        );
        let wire = projected.as_ref().unwrap_or(&canonical);
        let history = recovery::projected(wire).map_or(Cow::Borrowed(wire), Cow::Owned);
        let media = self
            .project_media(
                live,
                history,
                suspended.map(|s| s.as_ref().map_or(&[][..], |s| s.files.as_slice())),
            )
            .await;
        let result = media.and_then(|media| {
            if let Some(saved) = suspended
                && (saved.as_ref().and_then(|saved| saved.media_digest.as_ref())
                    != media.digest.as_ref()
                    || saved.as_ref().is_some_and(|s| s.files != media.files))
            {
                return Err(super::projection::invalid("suspended_media_changed"));
            }
            let mode = suspended.map_or(ProjectionMode::Fresh, |saved| {
                ProjectionMode::Resume(saved.as_ref())
            });
            let mut projection = snapshot.render(
                &media.history,
                &live.model.profile,
                options,
                fallback,
                live.request_context.as_deref(),
                mode,
            )?;
            projection.selection.media_digest = media.digest;
            projection.selection.files = media.files;
            Ok(projection)
        });
        self.history = canonical;
        result
    }

    pub(super) async fn request_snapshot(
        &mut self,
        run: &mut EnteredRun,
        step: &StepFacts,
        include_memory: bool,
    ) -> Result<super::projection::Snapshot, SafeFailure> {
        use super::{
            ContextRetention, InstructionBlock, InstructionPlacement, RunUse,
            projection::{InstructionAuthority, Snapshot},
        };
        let live = run.live();
        if live.request_context.is_some()
            && !(live.authority)(&live.identity, RunUse::RequestContext)
        {
            return Err(super::projection::invalid("request_context_denied"));
        }
        let mut contribution = run.context_contribution(!include_memory).await?;
        let live = run.live();
        let mut instructions = Vec::new();
        let mut required = |source, stable_id, text, position| {
            instructions.push((
                source,
                InstructionBlock {
                    stable_id,
                    text,
                    placement: InstructionPlacement {
                        position,
                        exclusive: false,
                    },
                    role: None,
                    stability: InstructionStability::Static,
                    retention: ContextRetention::Required,
                },
            ));
        };
        if !self.definition.instructions().is_empty() {
            required(
                InstructionAuthority::Definition,
                "definition".into(),
                self.definition.instructions().into(),
                i32::MIN,
            );
        }
        let old = self
            .context
            .as_ref()
            .map_or(&[][..], |context| context.skills.as_slice());
        if let Some(binding) = &live.request_context {
            if let Some(capture) = &binding.capture {
                let host = capture(&live.identity, step)?;
                contribution.instructions.extend(
                    host.instructions
                        .into_iter()
                        .map(|block| (InstructionAuthority::Host, block)),
                );
                contribution.data.extend(host.data);
            }
            let selected = binding.selected_skills.as_deref().unwrap_or(old);
            contribution
                .data
                .extend(super::skills::collect(live, binding, selected).await?);
            if let Some(selected) = &binding.selected_skills {
                self.context
                    .get_or_insert_with(Default::default)
                    .skills
                    .clone_from(selected);
            }
        } else if old
            .iter()
            .any(|skill| skill.retention == ContextRetention::Required)
        {
            return Err(super::projection::invalid("required_skill_unavailable"));
        }
        instructions.extend(contribution.instructions);
        Ok(Snapshot {
            instructions,
            data: contribution.data,
            messages: MessageProjection::default(),
        })
    }

    /// Add route-owned guidance only after capturing the route-independent baseline.
    pub(super) fn attach_surface(
        &mut self,
        snapshot: &mut super::projection::Snapshot,
        surface: &PreparedSurface,
    ) {
        use super::{
            ContextRetention, InstructionBlock, InstructionPlacement,
            projection::InstructionAuthority,
        };
        for (index, instruction) in surface.instructions().iter().enumerate() {
            let [Content::Text(text)] = instruction.content.as_slice() else {
                unreachable!("surface emits text instructions")
            };
            snapshot.instructions.push((
                InstructionAuthority::Surface,
                InstructionBlock {
                    stable_id: format!("surface:{index}"),
                    text: text.clone(),
                    placement: InstructionPlacement {
                        position: i32::MIN + 1,
                        exclusive: false,
                    },
                    role: None,
                    stability: InstructionStability::Static,
                    retention: ContextRetention::Required,
                },
            ));
        }
        snapshot.data.extend(surface.definition_data());
        snapshot.data.sort_by_key(|block| block.placement);
        self.memory.index(&snapshot.data);
    }

    pub(super) fn project_messages(
        &self,
        projection: &MessageProjection,
    ) -> Result<Option<CanonicalHistory>, SafeFailure> {
        if projection.edits.is_empty() && projection.omit_prefix == 0 {
            return Ok(None);
        }
        let mut history = self.history.clone();
        edit_text(&mut history, &projection.edits)?;
        let count = projection.omit_prefix;
        let invalid = || state_failure("invalid_request_projection");
        if count > 0 {
            if count>=history.messages.len() || history.messages[..count].iter().any(|m|matches!(m,Message::Request(r) if r.parts.iter().any(|p|matches!(p,RequestPart::Instructions{..})))) { return Err(invalid()); }
            let suffix = history.messages.split_off(count);
            if validate_history(&self.identity.history, &history, &self.retired, None)
                .map_err(|_| invalid())?
                != owlagent_core::HistoryFrontier::Complete
            {
                return Err(invalid());
            }
            history.messages = suffix;
        }
        validate_history(
            &self.identity.history,
            &history,
            &self.retired,
            self.history_evidence.as_ref(),
        )
        .map_err(|_| invalid())?;
        Ok(Some(history))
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

    #[cfg(feature = "otel")]
    pub(super) fn otel_operation(
        &self,
        kind: crate::otel::Kind,
        parent: Option<&opentelemetry::Context>,
    ) -> Option<crate::otel::Operation> {
        self.otel.as_ref().map(|otel| otel.operation(kind, parent))
    }

    pub(super) fn disposition(&self, error: Option<&SafeFailure>) -> RunDisposition {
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

    pub(super) fn has_required_cleanup(&self, from: usize) -> bool {
        self.issues[from..].iter().any(|issue| issue.required)
    }

    async fn emit_steering(&mut self) {
        for receipt in self.steering.drain_observations() {
            self.emit_raw(RunObservation::SteeringAccepted(receipt), true)
                .await;
        }
    }

    pub(super) async fn emit_memory(&mut self) {
        for observation in self.memory.observations() {
            self.emit(observation, false).await;
        }
    }

    pub(super) fn child_pump(&self) -> ChildPump {
        ChildPump {
            delivery: self.delivery.clone(),
            rx: self.child_events.1.clone(),
        }
    }

    pub(super) async fn emit(&mut self, observation: RunObservation, required: bool) {
        self.emit_steering().await;
        self.emit_raw(observation, required).await;
    }

    pub(super) async fn emit_started(&mut self) {
        self.emit_raw(RunObservation::RunStarted, true).await;
        self.started = true;
        for observation in std::mem::take(&mut self.restore_observations) {
            self.emit_raw(observation, true).await;
        }
    }

    #[cfg(feature = "browser")]
    pub(super) fn emit_browser_observation(&mut self, observation: RunObservation) {
        let mut state = self.delivery.state();
        if self.cancellation.is_cancelled() {
            return;
        }
        // A pending durable reply must keep its order, but need not block a live notice
        // when the receiver has room for both.
        while let Ok(permit) = self.delivery.tx.try_reserve() {
            if let Some(buffered) = state.tail.pop_front() {
                permit.send(buffered);
                continue;
            }
            permit.send((
                header(
                    &self.identity,
                    &mut state.sequence,
                    OffsetDateTime::now_utc(),
                ),
                observation,
            ));
            break;
        }
    }

    pub(super) fn enqueue_reply(&mut self, reply: &owlagent_core::CallReply) {
        if self.observed_calls.remove(reply.call()) {
            self.delivery.enqueue(
                RunObservation::CallReplied(Box::new(reply.into())),
                OffsetDateTime::now_utc(),
            );
        }
    }

    async fn emit_raw(&mut self, observation: RunObservation, required: bool) {
        self.delivery.emit(observation, required).await;
    }
}

#[derive(Default)]
struct DeliveryState {
    sequence: u64,
    tail: VecDeque<Observed>,
    attempt: Option<CancellationToken>,
}

/// Shared only between phases of the root driver, never with a child task. Root
/// events keep one sequence even when a pending review or ACK borrows the driver.
#[derive(Clone)]
pub(super) struct Delivery {
    state: Arc<Mutex<DeliveryState>>,
    identity: RunIdentity,
    cancellation: CancellationToken,
    deadline: Option<Instant>,
    tx: mpsc::Sender<Observed>,
    steering: Arc<AdmissionOwner>,
}

impl Delivery {
    fn state(&self) -> std::sync::MutexGuard<'_, DeliveryState> {
        self.state.lock().expect("observation delivery")
    }

    pub(super) fn sequence(&self) -> u64 {
        self.state().sequence
    }

    fn next_header(&self, at: OffsetDateTime) -> EventHeader {
        header(&self.identity, &mut self.state().sequence, at)
    }

    fn take_tail(&self) -> VecDeque<Observed> {
        std::mem::take(&mut self.state().tail)
    }

    fn enqueue(&self, observation: RunObservation, at: OffsetDateTime) {
        let mut state = self.state();
        let header = header(&self.identity, &mut state.sequence, at);
        state.tail.push_back((header, observation));
    }

    async fn reserve(&self) -> Option<mpsc::Permit<'_, Observed>> {
        let attempt = self.state().attempt.clone();
        tokio::select! {
            biased;
            _ = interrupted(&self.cancellation, self.deadline) => None,
            () = async {
                if let Some(attempt) = attempt {
                    attempt.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => None,
            permit = self.tx.reserve() => permit.ok(),
        }
    }

    async fn flush(&self) {
        while !self.state().tail.is_empty() {
            let Some(permit) = self.reserve().await else {
                break;
            };
            if let Some(buffered) = self.state().tail.pop_front() {
                permit.send(buffered);
            }
        }
    }

    async fn emit(&self, observation: RunObservation, required: bool) {
        let at = OffsetDateTime::now_utc();
        // A full observer queue must not prevent a committed handoff. Required
        // observations remain in the old attempt's final tail if delivery stops.
        while let Some(permit) = self.reserve().await {
            let mut state = self.state();
            if let Some(buffered) = state.tail.pop_front() {
                permit.send(buffered);
                continue;
            }
            permit.send((header(&self.identity, &mut state.sequence, at), observation));
            return;
        }
        if required {
            self.enqueue(observation, at);
        }
    }
}

pub(super) struct ChildPump {
    delivery: Delivery,
    rx: Arc<tokio::sync::Mutex<mpsc::Receiver<crate::subagents::ChildEvent>>>,
}

impl ChildPump {
    pub(super) async fn forward(&self) {
        self.delivery.flush().await;
        let event = self.rx.lock().await.recv().await;
        if let Some(event) = event {
            self.forward_event(event).await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    pub(super) async fn drain_ready(&self) {
        loop {
            let event = self.rx.lock().await.try_recv();
            let Ok(event) = event else { break };
            self.forward_event(event).await;
        }
    }

    async fn forward_event(&self, event: crate::subagents::ChildEvent) {
        // No await between receipt and enqueue: leaving a wait phase cannot drop
        // an already received child event even if external delivery is blocked.
        for receipt in self.delivery.steering.drain_observations() {
            self.delivery.enqueue(
                RunObservation::SteeringAccepted(receipt),
                OffsetDateTime::now_utc(),
            );
        }
        self.delivery.enqueue(
            RunObservation::Child {
                parent_run: self.delivery.identity.run_id.clone(),
                header: event.header,
                observation: Box::new(event.observation),
            },
            OffsetDateTime::now_utc(),
        );
        self.delivery.flush().await;
    }
}

fn preempted_attempt() -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        "attempt_preempted",
        "Steering preempted the model attempt before response acceptance.",
    )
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
    match reason {
        NewGenerationReason::OutputRetry => NextModel::OutputRetry,
        NewGenerationReason::Recovery => NextModel::Recovery,
        _ => NextModel::Primary,
    }
}

struct RestoringGeneration {
    cut: std::sync::Arc<crate::checkpoint::CheckpointCandidate>,
    suspension: Box<owlagent_model::ProviderSuspension>,
    routes: Option<restore::SuspendedRoutes>,
}

struct ProjectionBaseline {
    step: StepFacts,
    snapshot: super::projection::Snapshot,
    request: RequestView,
    options: ProjectionOptions,
    fallback: Option<OutputRequirement>,
}
struct PreparedStep<S = Arc<PreparedSurface>> {
    baseline: Box<ProjectionBaseline>,
    surface: S,
    projection: super::projection::RenderedProjection,
}

pub(super) enum StepEnd {
    Completed(Option<AcceptedOutput>),
    Continue(NewGenerationReason),
    Suspended,
}

enum StepFailure {
    Run(SafeFailure),
    Model(Box<ModelFailure>),
    Preempted(Box<ModelFailure>),
    Output(Correction),
}
impl StepFailure {
    const fn failure(&self) -> &SafeFailure {
        match self {
            Self::Run(err) => err,
            Self::Output(c) => &c.failure,
            Self::Model(failed) | Self::Preempted(failed) => &failed.failure,
        }
    }
}
impl From<OutputIssue> for StepFailure {
    fn from(issue: OutputIssue) -> Self {
        match issue {
            OutputIssue::Correct(c) => Self::Output(c),
            OutputIssue::Fatal(e) => Self::Run(e),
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
                    parts, annotations: response.annotations.get(super::media::NATIVE_IMAGES_ANNOTATION)
                        .map_or_default(|value| BTreeMap::from([(super::media::NATIVE_IMAGES_ANNOTATION.into(), value.clone())])),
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

impl RunDriver {
    pub(super) async fn project_request(
        request: &RequestView,
        live: &LiveRun,
        snapshot: &mut super::projection::Snapshot,
        options: &mut ProjectionOptions,
    ) -> Result<(), SafeFailure> {
        for layer in &live.chain.layers {
            for tool in layer.hooks.native_tools(live.chain.view(layer, None)) {
                if !matches!(&tool, owlagent_model::ToolDefinition::Native { kind, .. } if live.chain.native_allowed.contains(kind))
                {
                    return Err(state_failure("native_tool_denied"));
                }
                options.tools.push(tool);
            }
        }
        let mut projection = AttemptProjection {
            output: options.output.clone(),
            tool_choice: options.settings.tool_choice.clone(),
            profile: live.model.profile.clone(),
            instructions: request.instructions.clone(),
            messages: request.messages.clone(),
            settings: super::ModelSettingsPatch::default(),
        };
        for layer in &live.chain.layers {
            projection = live
                .chain
                .guard(
                    layer
                        .hooks
                        .project(live.chain.view(layer, None), projection),
                )
                .await?;
        }
        let ceiling = options.settings.max_output_tokens;
        projection.settings.apply(&mut options.settings);
        if let Some(max) = ceiling {
            options.settings.max_output_tokens =
                Some(options.settings.max_output_tokens.unwrap_or(max).min(max));
        }
        snapshot.messages = projection.messages;
        snapshot.instructions.extend(
            projection
                .instructions
                .into_iter()
                .map(|block| (super::projection::InstructionAuthority::Surface, block)),
        );
        Ok(())
    }
}

fn edit_text(history: &mut CanonicalHistory, edits: &[TextEdit]) -> Result<(), SafeFailure> {
    let invalid = || state_failure("invalid_history_patch");
    for edit in edits {
        let Some(Message::Request(request)) = history.messages.get_mut(edit.message) else {
            return Err(invalid());
        };
        let Some(RequestPart::UserInput { content, .. }) = request.parts.get_mut(edit.part) else {
            return Err(invalid());
        };
        let Some(Content::Text(text)) = content.get_mut(edit.content) else {
            return Err(invalid());
        };
        if *text != edit.expected {
            return Err(invalid());
        }
        text.clone_from(&edit.replacement);
    }
    Ok(())
}
