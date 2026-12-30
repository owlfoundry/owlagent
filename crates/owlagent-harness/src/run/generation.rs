use std::{
    collections::BTreeMap,
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    ContextBreakdown, ErrorKind, ModelCostInput, ModelCostQuote, ModelUsageRecord,
    ModelUsageSource, PricingProvenance, RequestUsage, SafeFailure, TargetOccurrence,
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    GenerationPath, ModelStreamEvent, ModelStreamRequest, NewGenerationReason, PartDelta, PartKind,
    PartValue, PreparedModelRequest, ResponseCandidate, StreamDisposition, StreamMetadata,
};
use time::OffsetDateTime;

use super::{
    CleanupIssue, RunObservation,
    bindings::{
        AdmissionState, BoundModel, GateExpectation, GenerationGate, LiveRun, check_running,
        interrupted,
    },
    driver::RunDriver,
    stream::next_model,
};
use crate::{
    capability::CapabilityId,
    failure,
    json_size::compact_bytes,
    usage::{GenerationAccounting, RECORD_RESERVATION},
};

const DRAIN_BUDGET: Duration = Duration::from_secs(5);
const BOUND_ID_BYTES: usize = 512;
const SERVED_ID_BYTES: usize = 1024;
const QUOTE_BYTES: usize = 16 * 1024;

pub(super) enum GenerationEnd {
    Complete(Box<ResponseCandidate>, bool),
    Suspended(Box<owlagent_model::ProviderSuspension>),
}

#[derive(Clone, Copy)]
pub(super) enum GenerationPurpose<'a> {
    Primary(&'a CancellationToken),
    #[cfg(feature = "realtime")]
    Realtime,
    Compaction {
        deadline: Instant,
    },
    Media {
        model: &'a BoundModel,
        deadline: Instant,
        disclose: &'a (dyn Fn() -> bool + Sync),
    },
    Review {
        occurrence: &'a TargetOccurrence,
        deadline: Instant,
    },
}

struct ContinuationAdmission;

impl GenerationAdmission for ContinuationAdmission {
    fn admit(
        &self,
        _: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async { Err(crate::usage::usage_resume_required()) })
    }
}

#[cfg(feature = "otel")]
pub(super) struct DispatchSpan {
    operations: crate::otel::Operations,
    chat: std::sync::OnceLock<crate::otel::DispatchStart>,
    first_chunk: std::sync::OnceLock<f64>,
    generation: crate::otel::GenerationAttributes,
}

#[cfg(feature = "otel")]
impl DispatchSpan {
    pub(super) fn new(operations: crate::otel::Operations, requested: &str) -> Self {
        Self {
            operations,
            chat: std::sync::OnceLock::new(),
            first_chunk: std::sync::OnceLock::new(),
            generation: crate::otel::GenerationAttributes::new(requested),
        }
    }

    pub(super) fn admitted(&self) {
        self.chat.get_or_init(|| self.operations.mark_dispatch());
    }

    pub(super) fn evidence(&mut self, evidence: &GenerationEvidence) {
        self.generation.evidence(evidence);
    }

    pub(super) fn chunk(&self) {
        if let Some(start) = self.chat.get() {
            self.first_chunk.get_or_init(|| start.elapsed());
        }
    }
}

#[cfg(feature = "otel")]
impl Drop for DispatchSpan {
    fn drop(&mut self) {
        if let Some(start) = self.chat.take() {
            self.operations
                .finish_dispatch(start, self.first_chunk.take(), &self.generation);
        }
    }
}

#[cfg(feature = "otel")]
struct TracedAdmission<'a> {
    gate: &'a GenerationGate<'a>,
    dispatch: &'a DispatchSpan,
}

#[cfg(feature = "otel")]
impl GenerationAdmission for TracedAdmission<'_> {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            // The gate's final checks have passed and its locks have been released.
            let permit = self.gate.admit(request).await?;
            self.dispatch.admitted();
            Ok(permit)
        })
    }
}

pub(super) struct PublicPart {
    pub(super) kind: super::PublicPartKind,
    pub(super) emitted: bool,
    pub(super) opened_here: bool,
}

#[cfg(feature = "otel")]
fn public_chunk(
    parts: &BTreeMap<owlagent_model::PartId, PublicPart>,
    event: &ModelStreamEvent,
) -> bool {
    use super::PublicPartKind::{Reasoning, Text, ToolArguments};
    match event {
        ModelStreamEvent::PartDelta { id, delta } => {
            parts.get(id).is_some_and(|part| match (part.kind, delta) {
                (Text | Reasoning, PartDelta::Text(value))
                | (ToolArguments, PartDelta::Arguments(value)) => !value.is_empty(),
                _ => false,
            })
        }
        ModelStreamEvent::PartEnd { id, value } => parts.get(id).is_some_and(|part| {
            !part.emitted
                && match (part.kind, value) {
                    (Text | Reasoning, Some(PartValue::Text(value)))
                    | (ToolArguments, Some(PartValue::Arguments(value))) => !value.is_empty(),
                    _ => false,
                }
        }),
        _ => false,
    }
}

impl RunDriver {
    async fn observe_public_part(
        &mut self,
        binding: &GenerationBinding,
        parts: &mut BTreeMap<owlagent_model::PartId, PublicPart>,
        event: &ModelStreamEvent,
    ) {
        use super::{ModelPartKey, PublicPartKind};
        let key = |part| ModelPartKey {
            attempt: binding.attempt.clone(),
            response: binding.response.clone(),
            part,
        };
        match event {
            ModelStreamEvent::PartStart { id, kind } => {
                let kind = match kind {
                    PartKind::Text => PublicPartKind::Text,
                    PartKind::ReasoningSummary { .. } | PartKind::ReasoningRaw { .. } => {
                        PublicPartKind::Reasoning
                    }
                    PartKind::FunctionCall { .. } | PartKind::OutputCall { .. } => {
                        PublicPartKind::ToolArguments
                    }
                    _ => return,
                };
                parts.insert(
                    *id,
                    PublicPart {
                        kind,
                        emitted: false,
                        opened_here: true,
                    },
                );
                self.emit(
                    RunObservation::ModelPartStarted {
                        key: key(*id),
                        kind,
                    },
                    true,
                )
                .await;
            }
            ModelStreamEvent::PartDelta { id, delta } => {
                let Some(part) = parts.get_mut(id) else {
                    return;
                };
                match (part.kind, delta) {
                    (PublicPartKind::Text | PublicPartKind::Reasoning, PartDelta::Text(delta))
                        if !delta.is_empty() =>
                    {
                        part.emitted = true;
                        part.opened_here = true;
                        self.emit_public_delta(key(*id), part.kind, delta.clone())
                            .await;
                    }
                    (PublicPartKind::ToolArguments, PartDelta::Arguments(delta))
                        if !delta.is_empty() =>
                    {
                        part.emitted = true;
                        part.opened_here = true;
                        self.emit_argument_progress(key(*id), delta.len()).await;
                    }
                    _ => (),
                }
            }
            ModelStreamEvent::PartEnd { id, value } => {
                let Some(mut part) = parts.remove(id) else {
                    return;
                };
                if !part.emitted {
                    match (part.kind, value) {
                        (
                            PublicPartKind::Text | PublicPartKind::Reasoning,
                            Some(PartValue::Text(text)),
                        ) => {
                            self.emit_public_delta(key(*id), part.kind, text.clone())
                                .await;
                            part.opened_here = true;
                        }
                        (PublicPartKind::ToolArguments, Some(PartValue::Arguments(text))) => {
                            self.emit_argument_progress(key(*id), text.len()).await;
                        }
                        _ => (),
                    }
                }
                // A restored part can finish without publishing anything in this Run.
                if part.opened_here {
                    self.emit(RunObservation::ModelPartFinished { key: key(*id) }, true)
                        .await;
                }
            }
            _ => (),
        }
    }

    async fn emit_argument_progress(&mut self, key: super::ModelPartKey, bytes: usize) {
        self.emit(RunObservation::ToolArgumentsProgress { key, bytes }, true)
            .await;
    }

    async fn emit_public_delta(
        &mut self,
        key: super::ModelPartKey,
        kind: super::PublicPartKind,
        delta: String,
    ) {
        let observation = if kind == super::PublicPartKind::Text {
            RunObservation::ModelTextDelta {
                attempt: key.attempt,
                response: key.response,
                part: key.part,
                text: delta,
            }
        } else {
            RunObservation::ModelPartDelta { key, delta }
        };
        self.emit(observation, true).await;
    }

    async fn finish_public_attempt(&mut self, binding: &GenerationBinding) {
        self.emit(
            RunObservation::ModelAttemptFinished {
                attempt: binding.attempt.clone(),
                response: binding.response.clone(),
            },
            true,
        )
        .await;
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one shared primary and review generation path"
    )]
    pub(super) async fn generate(
        &mut self,
        run: &LiveRun,
        binding: GenerationBinding,
        reason: NewGenerationReason,
        path: GenerationPath,
        prepared: PreparedModelRequest,
        context: Option<ContextBreakdown>,
        purpose: GenerationPurpose<'_>,
        #[cfg(feature = "otel")] parent_span: Option<&opentelemetry::Context>,
    ) -> Result<GenerationEnd, SafeFailure> {
        let continued = matches!(path, GenerationPath::ProviderContinuation(_));
        let totals = self.recovery.lock().totals();
        if !continued && run.configuration.limits().budget.exhausted(&totals) {
            return Err(usage_limit());
        }
        if !continued {
            self.recovery
                .lock()
                .reserve(binding.contribution.clone(), RECORD_RESERVATION)?;
        } else if !run.model_authorized() {
            return Err(crate::usage::usage_resume_required());
        }
        let result = Box::pin(self.dispatch(
            run,
            &binding,
            reason,
            path,
            prepared,
            context,
            purpose,
            #[cfg(feature = "otel")]
            parent_span,
        ))
        .await;
        if !matches!(result, Ok(GenerationEnd::Suspended(_))) {
            let mut ledger = self.recovery.lock();
            let unresolved = ledger
                .pending
                .holds
                .iter()
                .any(|hold| hold.binding.contribution == binding.contribution);
            if !unresolved {
                ledger.settle(&binding.contribution);
                ledger.generation = None;
            }
        }
        result
    }

    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "own one admitted stream and its settlement in one scope"
    )]
    async fn dispatch(
        &mut self,
        run: &LiveRun,
        binding: &GenerationBinding,
        reason: NewGenerationReason,
        path: GenerationPath,
        prepared: PreparedModelRequest,
        context: Option<ContextBreakdown>,
        purpose: GenerationPurpose<'_>,
        #[cfg(feature = "otel")] parent_span: Option<&opentelemetry::Context>,
    ) -> Result<GenerationEnd, SafeFailure> {
        let recovery = self.recovery.clone();
        let expected = GateExpectation {
            binding,
            reason,
            ledger: &recovery,
            admission: &Mutex::new(AdmissionState::Unchecked),
        };
        let (model, disclose) = match purpose {
            GenerationPurpose::Media {
                model, disclose, ..
            } => (model, Some(disclose)),
            _ => (&run.model, None),
        };
        let adapter = model.model.unary()?;
        validate_attribution(run, model)?;
        let gate = GenerationGate {
            run,
            model,
            disclose,
            usage: recovery.lock().totals(),
            expected: Some(&expected),
        };
        if run.capture_settled_text_prefix && matches!(purpose, GenerationPurpose::Primary(_)) {
            self.settled_text_prefix = if matches!(path, GenerationPath::ProviderContinuation(_)) {
                None
            } else {
                super::SettledTextPrefix::capture(
                    &prepared,
                    run.identity.run_id.clone(),
                    model.selector.clone(),
                )
            };
        }
        let request = ModelStreamRequest {
            prepared,
            binding: binding.clone(),
            path,
            limits: GenerationLimits::default(),
            authorize_reuse: None,
        };
        let primary = matches!(purpose, GenerationPurpose::Primary(_));
        let record_failure = primary || matches!(purpose, GenerationPurpose::Compaction { .. });
        let (parent, deadline) = match purpose {
            GenerationPurpose::Primary(attempt) => (attempt, run.configuration.limits().deadline),
            #[cfg(feature = "realtime")]
            GenerationPurpose::Realtime => (&run.cancellation, run.configuration.limits().deadline),
            GenerationPurpose::Review { deadline, .. }
            | GenerationPurpose::Compaction { deadline }
            | GenerationPurpose::Media { deadline, .. } => (&run.cancellation, Some(deadline)),
        };
        // Drain contacts the producer after cancellation rather than dropping the owning future.
        let cancellation = CancellationToken::new();
        let continued = matches!(&request.path, GenerationPath::ProviderContinuation(_));
        let started = {
            let mut ledger = recovery.lock();
            if continued {
                ledger
                    .generation
                    .as_ref()
                    .ok_or_else(crate::usage::usage_resume_required)?
                    .request_start
            } else {
                let started = OffsetDateTime::now_utc();
                ledger.generation = Some(GenerationAccounting {
                    contribution: binding.contribution.clone(),
                    request_start: started,
                    pricing: run.configuration.checkpoint_pricing(),
                });
                started
            }
        };
        let mut drain = Drain::new(parent, &cancellation, deadline);
        #[cfg(feature = "otel")]
        let mut dispatch = self.otel.as_ref().map(|otel| {
            let mut span = DispatchSpan::new(
                otel.operations(parent_span),
                request.prepared.requested_id(),
            );
            if primary {
                span.generation.skills = context
                    .as_ref()
                    .and_then(|context| context.groups.get(&owlagent_core::ContextGroup::Skills))
                    .and_then(|skills| skills.items.get("total"))
                    .and_then(|item| item.distinct_versions)
                    .unwrap_or_default();
            }
            span
        });
        #[cfg(feature = "otel")]
        let traced = dispatch.as_ref().map(|dispatch| TracedAdmission {
            gate: &gate,
            dispatch,
        });
        let admission: &dyn GenerationAdmission = if continued {
            &ContinuationAdmission
        } else {
            &gate
        };
        #[cfg(feature = "otel")]
        let admission = traced
            .as_ref()
            .filter(|_| !continued)
            .map_or(admission, |traced| traced as &dyn GenerationAdmission);
        let original = request.prepared.clone();
        let established = drain
            .drive(adapter.stream(request, admission, cancellation.clone()))
            .await;
        let mut model = match established {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) if continued => {
                // Model may return the original hold unchanged for a projection rejection.
                // Only new provider observations advance the cumulative accounting frontier.
                if let Some(evidence) = error.evidence.as_deref() {
                    let changed = self.recovery.lock().pending.holds.iter().any(|prior| {
                        prior.binding.contribution == binding.contribution
                            && (evidence.usage != prior.usage
                                || evidence.native_effects != prior.native_effects
                                || evidence.served_id != prior.served_id)
                    });
                    if changed {
                        self.continuation_accounting = true;
                        if let Err(accounting) =
                            self.record_evidence(run, evidence, None, context, purpose, |_| {
                                ModelCostQuote::NotReached
                            })
                        {
                            self.model_cleanup(accounting);
                        }
                        self.retain_evidence(evidence, true);
                    }
                }
                if let Some(cleanup) = error.cleanup_failure {
                    self.model_cleanup(*cleanup);
                }
                return Err(drain.interruption.unwrap_or(*error.failure));
            }
            Ok(Err(error)) => {
                #[cfg(feature = "otel")]
                if let (Some(dispatch), Some(evidence)) = (&mut dispatch, error.evidence.as_deref())
                {
                    dispatch.evidence(evidence);
                }
                if record_failure {
                    self.primary_work.failed =
                        drain.interruption.is_none() || error.cause.is_some();
                    self.primary_work.cause = error.cause;
                    self.primary_work.rejection = error.rejection;
                    self.primary_work.evidence = error.evidence.as_deref().cloned();
                    self.primary_work.producer_settled =
                        error.cleanup_failure.is_none() && error.reuse.is_none();
                }
                if primary
                    && drain.interruption.is_none()
                    && error
                        .evidence
                        .as_ref()
                        .is_some_and(|e| e.binding == *binding)
                    && !matches!(
                        *expected.admission.lock().expect("generation gate state"),
                        AdmissionState::Denied
                    )
                {
                    use owlagent_model::{FallbackPolicy, RecoveryPolicy, SelfHealingPolicy};
                    let routes = run
                        .fallbacks
                        .iter()
                        .map(|m| m.profile.route.clone())
                        .collect::<Vec<_>>();
                    self.primary_work.proposal = FallbackPolicy
                        .propose(adapter, &original, &error, &routes)
                        .or_else(|| {
                            if matches!(
                                reason,
                                NewGenerationReason::Trim | NewGenerationReason::ExactRepair
                            ) {
                                return None;
                            }
                            SelfHealingPolicy.propose(
                                adapter,
                                &original,
                                &error,
                                std::slice::from_ref(&model.profile.route),
                            )
                        });
                }
                let had_evidence = error.evidence.is_some();
                let evidence = error.evidence.as_deref();
                if let Some(evidence) = evidence {
                    if evidence.request_count() != 0 {
                        self.emit(
                            RunObservation::ModelRequest {
                                attempt: binding.attempt.clone(),
                                call_id: evidence.call_id.clone(),
                                transport: None,
                            },
                            true,
                        )
                        .await;
                        if let Err(accounting) =
                            self.record_evidence(run, evidence, None, context, purpose, |_| {
                                ModelCostQuote::NotReached
                            })
                        {
                            self.model_cleanup(accounting);
                        }
                    }
                    self.retain_evidence(
                        evidence,
                        error.cleanup_failure.is_some() || error.reuse.is_some(),
                    );
                }
                if let Some(cleanup) = error.cleanup_failure {
                    self.model_cleanup(*cleanup);
                }
                if !had_evidence {
                    let unfenced = self.retain_unfenced(binding, expected.admission);
                    if unfenced && review_admission_timed_out(purpose, drain.interruption.as_ref())
                    {
                        return Err(unfenced_review());
                    }
                    // The model boundary normalizes admission errors. Recover a Host Run
                    // cancellation without overriding a Host check's explicit denial.
                    if error.failure.code == "model_call_check_failed"
                        && run.cancellation.is_cancelled()
                        && !matches!(
                            *expected.admission.lock().expect("generation gate state"),
                            AdmissionState::Denied
                        )
                    {
                        return Err(
                            check_running(&run.cancellation, deadline).expect_err("cancelled Run")
                        );
                    }
                }
                // A reuse proof owns the original reservation. This driver never starts a replay.
                drop(error.reuse);
                return Err(if primary && error.cause.is_some() {
                    *error.failure
                } else {
                    drain.interruption.unwrap_or(*error.failure)
                });
            }
            Err(error) => {
                let unfenced = self.retain_unfenced(binding, expected.admission);
                self.model_cleanup(drain_failure());
                return Err(
                    if unfenced && review_admission_timed_out(purpose, Some(&error)) {
                        unfenced_review()
                    } else {
                        error
                    },
                );
            }
        };
        #[cfg(feature = "otel")]
        if continued && let Some(dispatch) = &dispatch {
            dispatch.admitted();
        }
        // Model owns continuation projection and transport verification. Until it opens
        // the stream, this successor has not crossed the observable startup boundary.
        if continued && let GenerationPurpose::Primary(cancel) = purpose {
            self.emit_started().await;
            self.steering.phase(crate::steering::Phase::Attempt {
                id: binding.attempt.clone(),
                cancel: cancel.clone(),
            });
        }
        let opened = model.metadata();
        let published_model = continued
            .then(|| {
                recovery
                    .lock()
                    .record_for(&binding.contribution)
                    .map(|record| record.model.clone())
            })
            .flatten();
        let conflicts = |id: &str| {
            published_model
                .as_deref()
                .is_some_and(|published| published != id)
        };
        let mut conflicting_model = opened.served_id.clone().filter(|id| conflicts(id));
        let mut provisional = GenerationEvidence {
            call_id: opened.call_id.clone(),
            binding: binding.clone(),
            dispatch: owlagent_model::DispatchEvidence::Dispatched,
            usage: model.usage_state(),
            provider_response_id: opened.provider_response_id.clone(),
            served_id: opened.served_id.clone(),
            price_context: opened.price_context.clone(),
            native_effects: Vec::new(),
        };
        recovery.lock().pending.provisional = Some(provisional.clone());
        self.emit(
            RunObservation::ModelRequest {
                attempt: binding.attempt.clone(),
                call_id: opened.call_id.clone(),
                transport: Some(opened.transport),
            },
            true,
        )
        .await;
        let mut public_parts = if primary {
            std::mem::take(&mut self.public_parts)
        } else {
            BTreeMap::new()
        };
        loop {
            let event = match drain.drive(next_model(&mut model)).await {
                Ok(Some(event)) => event,
                Ok(None) => break,
                Err(error) => {
                    self.retain_unfenced(binding, expected.admission);
                    self.model_cleanup(drain_failure());
                    {
                        let mut ledger = recovery.lock();
                        ledger.pending.accounting_gap = ledger.pending.provisional.take();
                    }
                    if primary {
                        self.finish_public_attempt(binding).await;
                    }
                    return Err(error);
                }
            };
            if primary {
                #[cfg(feature = "otel")]
                if let Some(dispatch) = &dispatch
                    && public_chunk(&public_parts, &event)
                {
                    dispatch.chunk();
                }
                self.observe_public_part(binding, &mut public_parts, &event)
                    .await;
            }
            let (usage_observed, metadata_changed) = match event {
                ModelStreamEvent::Usage(_) => (true, false),
                ModelStreamEvent::Metadata { update, usage, .. } => {
                    // The Model has sanitized and applied this frame. Native effects remain
                    // private in its guard until the authoritative outcome is available.
                    if let Some(id) = update.served_id {
                        if conflicting_model.is_none() && conflicts(&id) {
                            conflicting_model = Some(id.clone());
                        }
                        provisional.served_id = conflicting_model.clone().or(Some(id));
                    }
                    provisional
                        .price_context
                        .merge_observed(update.price_context);
                    if let Some(id) = update.provider_response_id {
                        provisional.provider_response_id = Some(id);
                    }
                    (usage.is_some(), true)
                }
                _ => (false, false),
            };
            let usage_changed = if usage_observed {
                let current = model.usage_state();
                let changed = current != provisional.usage;
                if changed {
                    provisional.usage = current;
                }
                changed
            } else {
                false
            };
            if usage_changed || metadata_changed {
                recovery.lock().pending.provisional = Some(provisional.clone());
            }
        }
        let outcome = model.collect().await;
        #[cfg(feature = "otel")]
        if let Some(dispatch) = &mut dispatch {
            dispatch.evidence(&outcome.evidence);
        }
        if record_failure {
            self.primary_work.failed = !continued
                && matches!(outcome.disposition, StreamDisposition::Interrupted { .. })
                && (drain.interruption.is_none() || outcome.cause.is_some());
            self.primary_work.cause = outcome.cause;
            self.primary_work.evidence = Some(outcome.evidence.clone());
            self.primary_work.producer_settled = outcome.cleanup_failure.is_none();
            self.primary_work.plain = match &outcome.disposition {
                StreamDisposition::Completed(candidate) => {
                    super::recovery::plain_prefix(&candidate.parts)
                }
                StreamDisposition::Interrupted { prefix, .. } => {
                    super::recovery::plain_prefix(prefix)
                }
                StreamDisposition::Suspended(_) => false,
            };
        }
        if record_failure {
            self.primary_work.context_exhausted = matches!(&outcome.disposition, StreamDisposition::Completed(candidate) if candidate.finish_reason == FinishReason::ContextExhausted);
        }
        let metadata = &outcome.metadata;
        if continued {
            self.history_evidence = None;
            recovery.lock().pending.suspension = None;
        }
        let suspended = matches!(outcome.disposition, StreamDisposition::Suspended(_));

        self.retain_evidence(
            &outcome.evidence,
            suspended || outcome.cleanup_failure.is_some(),
        );
        if let Some(cleanup) = outcome.cleanup_failure {
            self.model_cleanup(cleanup);
        }
        let complete = matches!(&outcome.disposition, StreamDisposition::Completed(candidate) if matches!(candidate.finish_reason, FinishReason::Stop | FinishReason::ToolRequest));
        let final_record = if let Some(conflict) = conflicting_model {
            let mut evidence = outcome.evidence.clone();
            evidence.served_id = Some(conflict);
            // The retained gap carries the first conflicting identity with final counters and effects.
            self.record_evidence(run, &evidence, None, context, purpose, |_| {
                ModelCostQuote::NotReached
            })
        } else {
            self.record_evidence(
                run,
                &outcome.evidence,
                Some(metadata),
                context,
                purpose,
                |model| {
                    if complete {
                        valuation(run, metadata, model, started, &outcome.evidence.usage.usage)
                    } else {
                        ModelCostQuote::NotReached
                    }
                },
            )
        };
        if primary && !suspended {
            self.finish_public_attempt(binding).await;
        }
        match outcome.disposition {
            StreamDisposition::Completed(candidate) => {
                final_record?;
                if let Some(error) = drain.interruption {
                    return Err(error);
                }
                let unmatched = !native_matches(&candidate, &outcome.evidence, &original);
                Ok(GenerationEnd::Complete(candidate, unmatched))
            }
            StreamDisposition::Interrupted {
                failure, prefix, ..
            } => {
                if primary && !prefix.is_empty() {
                    self.append_response(
                        binding.response.clone(),
                        prefix,
                        metadata.provider_response_id.clone(),
                        owlagent_core::ResponseStatus::InterruptedPrefix,
                    );
                }
                if let Err(error) = final_record {
                    self.model_cleanup(error);
                }
                Err(if primary && !continued && outcome.cause.is_some() {
                    failure
                } else {
                    drain.interruption.unwrap_or(failure)
                })
            }
            StreamDisposition::Suspended(suspension) => {
                if primary {
                    self.public_parts = public_parts;
                }
                if let Err(error) = final_record {
                    self.model_cleanup(error);
                }
                Ok(GenerationEnd::Suspended(suspension))
            }
        }
    }

    pub(super) fn record_evidence(
        &self,
        run: &LiveRun,
        evidence: &GenerationEvidence,
        metadata: Option<&StreamMetadata>,
        context: Option<ContextBreakdown>,
        purpose: GenerationPurpose<'_>,
        quote: impl FnOnce(&str) -> ModelCostQuote,
    ) -> Result<(), SafeFailure> {
        if evidence.request_count() == 0 {
            return Ok(());
        }
        let model = metadata
            .and_then(|metadata| metadata.served_id.as_deref())
            .or(evidence.served_id.as_deref());
        let attributed = model.unwrap_or(evidence.binding.route.model_id.as_str());
        let mut ledger = self.recovery.lock();
        ledger.pending.provisional = None;
        if attributed.is_empty() || attributed.len() > SERVED_ID_BYTES {
            ledger.pending.accounting_gap = Some(evidence.clone());
            return Err(model_failure(
                "model_attribution_out_of_bounds",
                "The observed model identity exceeds the accounting contract.",
            ));
        }
        let existing = ledger.record_for(&evidence.binding.contribution).cloned();
        if let Some(record) = &existing
            && [model, evidence.served_id.as_deref()]
                .into_iter()
                .flatten()
                .any(|served| served != record.model)
        {
            ledger.pending.accounting_gap = Some(evidence.clone());
            return Err(model_failure(
                "model_attribution_conflict",
                "The served model conflicts with the published usage attribution.",
            ));
        }
        drop(ledger);
        let record = existing.unwrap_or_else(|| {
            new_record(
                run,
                &evidence.binding,
                evidence.call_id.clone(),
                attributed.to_owned(),
                context,
                purpose,
            )
        });
        let valuation = quote(&record.model);
        let mut ledger = self.recovery.lock();
        let result = ledger.record(ModelUsageRecord {
            usage: evidence.usage.usage.clone(),
            price_context: evidence.price_context.clone(),
            valuation,
            ..record
        });
        if result.is_err() {
            ledger.pending.accounting_gap = Some(evidence.clone());
        }
        result
    }

    pub(super) fn retain_unfenced(
        &self,
        binding: &GenerationBinding,
        progress: &Mutex<AdmissionState>,
    ) -> bool {
        let admission = progress.lock().expect("generation gate state").clone();
        let call = match admission {
            AdmissionState::Checking => None,
            AdmissionState::Permitted(call) => Some(call),
            AdmissionState::Unchecked | AdmissionState::Denied => return false,
        };
        self.recovery
            .lock()
            .pending
            .unfenced
            .push((binding.clone(), call));
        true
    }

    pub(super) fn retain_evidence(&self, evidence: &GenerationEvidence, hold: bool) {
        let mut ledger = self.recovery.lock();
        for effect in &evidence.native_effects {
            if let Some(prior) = ledger
                .pending
                .native_effects
                .iter_mut()
                .find(|prior| prior.key == effect.key)
            {
                prior.result_observed |= effect.result_observed;
            } else {
                ledger.pending.native_effects.push(effect.clone());
            }
        }
        ledger
            .pending
            .holds
            .retain(|prior| prior.binding.contribution != evidence.binding.contribution);
        if hold {
            ledger.pending.holds.push(evidence.clone());
        }
    }

    pub(super) fn model_cleanup(&mut self, failure: SafeFailure) {
        self.issues.push(CleanupIssue {
            owner: CapabilityId::new("owlagent.model"),
            required: true,
            failure,
        });
    }
}

pub(super) fn validate_attribution(run: &LiveRun, model: &BoundModel) -> Result<(), SafeFailure> {
    let route = &model.profile.route;
    let origin = &route.origin;
    let fields = [
        Some(route.model_id.as_str()),
        Some(route.scope.as_str()),
        Some(route.dialect.as_str()),
        Some(origin.adapter.as_str()),
        Some(origin.api_family.as_str()),
        Some(origin.endpoint_or_deployment.as_str()),
        origin.model.as_deref(),
        origin.account.as_deref(),
        origin.session.as_deref(),
        Some(model.selector.id.as_str()),
        Some(run.identity.history.lineage_id.as_str()),
    ];
    if fields
        .into_iter()
        .flatten()
        .any(|field| field.len() > BOUND_ID_BYTES)
    {
        return Err(model_failure(
            "model_attribution_out_of_bounds",
            "An accounting identity exceeds the configured bound.",
        ));
    }
    Ok(())
}

fn new_record(
    run: &LiveRun,
    binding: &GenerationBinding,
    call_id: owlagent_core::ModelCallId,
    model: String,
    context: Option<ContextBreakdown>,
    purpose: GenerationPurpose<'_>,
) -> ModelUsageRecord {
    ModelUsageRecord {
        key: binding.contribution.clone(),
        call_id,
        revision: 1,
        provider: binding.route.origin.adapter.clone(),
        model,
        selected_model_id: Some(binding.route.model_id.clone()),
        lineage_id: run.identity.history.lineage_id.clone(),
        source: match purpose {
            GenerationPurpose::Primary(_) => ModelUsageSource::Primary,
            #[cfg(feature = "realtime")]
            GenerationPurpose::Realtime => ModelUsageSource::Realtime,
            GenerationPurpose::Compaction { .. } => ModelUsageSource::Compaction,
            GenerationPurpose::Review { .. } => ModelUsageSource::Review,
            GenerationPurpose::Media { .. } => ModelUsageSource::MediaUnderstanding,
        },
        tool: match purpose {
            GenerationPurpose::Primary(_)
            | GenerationPurpose::Compaction { .. }
            | GenerationPurpose::Media { .. } => None,
            GenerationPurpose::Review { occurrence, .. } => Some(occurrence.clone()),
            #[cfg(feature = "realtime")]
            GenerationPurpose::Realtime => None,
        },
        usage: RequestUsage::default(),
        price_context: owlagent_core::PriceContext::default(),
        valuation: ModelCostQuote::NotReached,
        context,
    }
}

pub(super) fn valuation(
    run: &LiveRun,
    metadata: &StreamMetadata,
    model: &str,
    request_start: OffsetDateTime,
    usage: &RequestUsage,
) -> ModelCostQuote {
    let mut quote = run.configuration.evaluate_cost(&ModelCostInput {
        selected_model_id: Some(metadata.selected_id.clone()),
        provider: metadata.origin.adapter.clone(),
        model: model.to_owned(),
        origin: metadata.origin.clone(),
        request_start,
        response_at: OffsetDateTime::now_utc(),
        usage: usage.counts,
        price_context: metadata.price_context.clone(),
    });
    // Normalization can clear a contradictory direction total. Keep the conflict distinct
    // from a provider that simply omitted the total.
    if let ModelCostQuote::Declined {
        reason,
        provenance: PricingProvenance::Catalog { .. },
        ..
    } = &mut quote
        && *reason == owlagent_core::PricingDecline::UnknownCount
        && usage.issues.iter().any(|issue| {
            matches!(
                issue.kind,
                owlagent_core::UsageIssueKind::ConflictingCounts
                    | owlagent_core::UsageIssueKind::Overflow
            )
        })
    {
        *reason = owlagent_core::PricingDecline::ConflictingUsage;
    }
    if compact_bytes(&quote, QUOTE_BYTES).is_some() {
        quote
    } else {
        ModelCostQuote::Failed {
            failure: model_failure(
                "pricing_metadata_out_of_bounds",
                "The pricing result exceeds the accounting metadata limit.",
            ),
            provenance: PricingProvenance::Policy {
                id: "owlagent.model_cost".into(),
            },
            matched_rule_id: None,
        }
    }
}

pub(super) fn usage_limit() -> SafeFailure {
    let mut error = failure(
        ErrorKind::OutputOrLimit,
        "usage_limit_exceeded",
        "This Run has exhausted its generation budget.",
    );
    error.retry_hint = Some(owlagent_core::RetryHint::DependencyChange);
    error
}

fn model_failure(code: &str, message: &str) -> SafeFailure {
    failure(ErrorKind::ModelOrTransport, code, message)
}
fn drain_failure() -> SafeFailure {
    model_failure(
        "model_cleanup_timeout",
        "The producer did not acknowledge cancellation within the drain budget.",
    )
}

fn review_admission_timed_out(
    purpose: GenerationPurpose<'_>,
    interruption: Option<&SafeFailure>,
) -> bool {
    matches!(
        purpose,
        GenerationPurpose::Review { .. }
            | GenerationPurpose::Compaction { .. }
            | GenerationPurpose::Media { .. }
    ) && interruption.is_some_and(|error| error.code == "run_deadline_elapsed")
}

fn unfenced_review() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "model_call_check_failed",
        "Review timed out before model admission was fenced.",
    )
}

struct Drain<'a> {
    parent: &'a CancellationToken,
    producer: &'a CancellationToken,
    deadline: Option<Instant>,
    end: Option<tokio::time::Instant>,
    interruption: Option<SafeFailure>,
}

impl<'a> Drain<'a> {
    const fn new(
        parent: &'a CancellationToken,
        producer: &'a CancellationToken,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            parent,
            producer,
            deadline,
            end: None,
            interruption: None,
        }
    }
    async fn drive<T>(&mut self, future: impl Future<Output = T>) -> Result<T, SafeFailure> {
        tokio::pin!(future);
        if self.end.is_none() {
            if let Err(error) = check_running(self.parent, self.deadline) {
                self.interruption = Some(error);
            } else {
                tokio::select! {
                    biased;
                    value = &mut future => return Ok(value),
                    error = interrupted(self.parent, self.deadline) => { self.interruption = Some(error); }
                }
            }
            self.producer.cancel();
            self.end = Some(tokio::time::Instant::now() + DRAIN_BUDGET);
        }
        tokio::time::timeout_at(self.end.expect("bounded drain"), future)
            .await
            .map_err(|_| self.interruption.clone().unwrap_or_else(drain_failure))
    }
}

fn native_matches(
    candidate: &owlagent_model::ResponseCandidate,
    evidence: &owlagent_model::GenerationEvidence,
    request: &owlagent_model::PreparedModelRequest,
) -> bool {
    use owlagent_core::ResponsePart;
    let origin = &request.profile().route.origin;
    let mut effects = evidence.native_effects.iter();
    let mut seen = std::collections::HashMap::new();
    for part in &candidate.parts {
        match part {
            ResponsePart::NativeToolCall(call) => {
                let offered = request.tools().iter().any(|tool| {
                    matches!(tool,
                    owlagent_model::ToolDefinition::Native { kind, .. } if request.profile().matches_native_kind(kind, &call.kind))
                });
                let observed = effects.next().is_some_and(|effect| {
                    effect.key == call.key
                        && effect.kind == call.kind
                        && effect.provider_call_id == call.provider_call_id
                        && effect.result_observed
                });
                if call.origin != *origin
                    || !offered
                    || !observed
                    || seen.insert(&call.key, &call.provider_call_id).is_some()
                {
                    return false;
                }
            }
            ResponsePart::NativeToolResult(result)
                if result.origin != *origin
                    || seen.remove(&result.call_key) != Some(&result.provider_call_id) =>
            {
                return false;
            }
            _ => {}
        }
    }
    effects.next().is_none() && seen.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{
        ContextGroup, ContextGroupUsage, ContextItemUsage, ContributionKey, LineageId, ModelCallId,
        RawUsageReport, SubsetInclusion, UnmeasuredMedia, Usage, UsageCounter, UsageId, UsageIssue,
        UsageIssueKind, UsageRecordId,
    };

    fn full_usage_evidence() -> RequestUsage {
        use UsageCounter::{
            CacheRead, CacheReadAudio, CacheReadOther, CacheWrite, CacheWrite1h, CacheWrite5m,
            CacheWriteAudio, CacheWriteOther, Input, InputAudio, InputOther, Output, OutputAudio,
            OutputOther, Reasoning, ReasoningAudio, ReasoningOther,
        };
        use UsageIssueKind::{
            ConflictingCounts, MissingExcludedCount, MissingIntersection, Overflow,
            UnknownInclusion, UnknownUpdateMode,
        };
        let counters = [
            Input,
            Output,
            CacheRead,
            CacheWrite,
            CacheWrite5m,
            CacheWrite1h,
            Reasoning,
            InputAudio,
            InputOther,
            OutputAudio,
            OutputOther,
            CacheReadAudio,
            CacheReadOther,
            CacheWriteAudio,
            CacheWriteOther,
            ReasoningAudio,
            ReasoningOther,
        ];
        let kinds = [
            UnknownInclusion,
            MissingExcludedCount,
            MissingIntersection,
            ConflictingCounts,
            Overflow,
            UnknownUpdateMode,
        ];
        let max = Some(u64::MAX);
        let counts = Usage {
            input_tokens: max,
            output_tokens: max,
            cache_read_tokens: max,
            cache_write_tokens: max,
            cache_write_5m_tokens: max,
            cache_write_1h_tokens: max,
            reasoning_tokens: max,
            input_modalities: owlagent_core::ModalityUsage {
                audio_tokens: max,
                other_tokens: max,
            },
            output_modalities: owlagent_core::ModalityUsage {
                audio_tokens: max,
                other_tokens: max,
            },
            intersections: owlagent_core::UsageIntersections {
                cache_read_audio: max,
                cache_read_other: max,
                cache_write_audio: max,
                cache_write_other: max,
                reasoning_audio: max,
                reasoning_other: max,
            },
        };
        let report = RawUsageReport {
            counts,
            inclusion: counters
                .into_iter()
                .map(|counter| (counter, SubsetInclusion::Inclusive))
                .collect(),
        };
        let issues = counters
            .into_iter()
            .flat_map(|counter| {
                kinds.map(|kind| UsageIssue {
                    counter,
                    kind,
                    evidence: Some(report.clone()),
                })
            })
            .collect();
        RequestUsage { counts, issues }
    }

    fn full_context() -> ContextBreakdown {
        use ContextGroup::{
            Conversation, EnvironmentContext, Memory, Other, RuntimeState, Skills, System,
            ToolCalls, Tools,
        };
        let media = [
            UnmeasuredMedia::Audio,
            UnmeasuredMedia::Image,
            UnmeasuredMedia::Video,
            UnmeasuredMedia::Document,
            UnmeasuredMedia::Other,
        ];
        let mut groups = BTreeMap::new();
        for group in [
            System,
            Tools,
            Skills,
            Memory,
            EnvironmentContext,
            RuntimeState,
            Conversation,
            ToolCalls,
            Other,
        ] {
            let tool_calls = group == ToolCalls;
            groups.insert(
                group,
                ContextGroupUsage {
                    characters: u64::MAX,
                    items: BTreeMap::from([(
                        "total".into(),
                        ContextItemUsage {
                            characters: u64::MAX,
                            occurrences: Some(u32::MAX),
                            distinct_versions: Some(u32::MAX),
                            calls: tool_calls.then_some(u32::MAX),
                            argument_characters: tool_calls.then_some(u64::MAX),
                            result_characters: tool_calls.then_some(u64::MAX),
                        },
                    )]),
                    visible_reasoning_characters: (group == Conversation).then_some(u64::MAX),
                    unmeasured_media: media.into_iter().map(|kind| (kind, u64::MAX)).collect(),
                    ..ContextGroupUsage::default()
                },
            );
        }
        ContextBreakdown {
            counted_input_characters: u64::MAX,
            groups,
            unmeasured_content: [
                UnmeasuredMedia::Audio,
                UnmeasuredMedia::Image,
                UnmeasuredMedia::Video,
                UnmeasuredMedia::Document,
                UnmeasuredMedia::Other,
            ]
            .into(),
            ..ContextBreakdown::default()
        }
    }

    #[test]
    fn reservation_fits_maximum_escaped_identity_and_complete_usage_evidence() {
        let make_quote = |id| ModelCostQuote::Failed {
            failure: model_failure("pricing_failure", "fixture"),
            provenance: PricingProvenance::Policy { id },
            matched_rule_id: Some("quoted".into()),
        };
        let overhead = compact_bytes(&make_quote(String::new()), QUOTE_BYTES).unwrap();
        let quote = make_quote(
            "\\".repeat((QUOTE_BYTES - overhead) / 2) + &"x".repeat((QUOTE_BYTES - overhead) % 2),
        );
        assert_eq!(compact_bytes(&quote, QUOTE_BYTES), Some(QUOTE_BYTES));
        let id = UsageId::new("u".repeat(36));
        let key = ContributionKey {
            usage_id: id.clone(),
            record_id: UsageRecordId::new("r".repeat(36)),
            response_ordinal: u32::MAX,
        };
        let record = ModelUsageRecord {
            key: key.clone(),
            call_id: ModelCallId::new("\\".repeat(128)).unwrap(),
            revision: u64::MAX,
            provider: "\u{1}".repeat(BOUND_ID_BYTES),
            model: "\\".repeat(SERVED_ID_BYTES),
            selected_model_id: Some("\u{1}".repeat(BOUND_ID_BYTES)),
            lineage_id: LineageId::new("\u{1}".repeat(BOUND_ID_BYTES)),
            source: ModelUsageSource::Primary,
            tool: None,
            usage: full_usage_evidence(),
            price_context: (0..owlagent_core::PriceContext::MAX_ENTRIES).fold(
                owlagent_core::PriceContext::default(),
                |context, i| {
                    context
                        .with_entry(&format!("{i:032}"), &"\\".repeat(64))
                        .unwrap()
                },
            ),
            valuation: quote,
            context: Some(full_context()),
        };
        let recovery = crate::usage::UsageRecoveryHandle::new(id);
        let mut ledger = recovery.lock();
        ledger.reserve(key.clone(), RECORD_RESERVATION).unwrap();
        ledger.record(record).unwrap();
        ledger.settle(&key);
        assert_eq!(ledger.snapshot.records[0].model.len(), SERVED_ID_BYTES);
        assert!(ledger.snapshot.validate().is_ok());
    }
}
