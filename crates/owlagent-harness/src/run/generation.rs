use std::{
    collections::BTreeSet,
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

use owlagent_core::{
    ContextBreakdown, ErrorKind, ModelCostInput, ModelCostQuote, ModelUsageRecord,
    ModelUsageSource, PricingProvenance, RequestUsage, SafeFailure, ServiceTier, UsageAccumulator,
};
use owlagent_model::{
    CancellationToken, FinishReason, GenerationBinding, GenerationEvidence, GenerationLimits,
    GenerationPath, ModelStreamEvent, ModelStreamRequest, NewGenerationReason, PartDelta, PartKind,
    PreparedModelRequest, ResponseCandidate, StreamDisposition, StreamMetadata,
};
use time::OffsetDateTime;

use super::{
    CleanupIssue, HarnessObservation,
    bindings::{
        AdmissionState, GateExpectation, GenerationGate, LiveRun, check_running, interrupted,
    },
    driver::RunDriver,
    stream::next_model,
};
use crate::{
    capability::CapabilityId,
    failure,
    usage::{RECORD_RESERVATION, compact_bytes},
};

const DRAIN_BUDGET: Duration = Duration::from_secs(5);
const ID_BYTES: usize = 512;

impl RunDriver {
    pub(super) async fn generate(
        &mut self,
        run: &LiveRun,
        binding: GenerationBinding,
        reason: NewGenerationReason,
        prepared: PreparedModelRequest,
        context: Option<ContextBreakdown>,
    ) -> Result<Box<ResponseCandidate>, SafeFailure> {
        let totals = self.recovery.lock().totals();
        if run.configuration.limits().budget.exhausted(totals) {
            return Err(usage_limit());
        }
        self.recovery
            .lock()
            .reserve(binding.contribution.clone(), RECORD_RESERVATION)?;
        let result = self
            .dispatch(run, &binding, reason, prepared, context)
            .await;
        self.recovery.lock().settle(&binding.contribution);
        result
    }

    #[expect(
        clippy::too_many_lines,
        reason = "own one admitted stream and its settlement in one scope"
    )]
    async fn dispatch(
        &mut self,
        run: &LiveRun,
        binding: &GenerationBinding,
        reason: NewGenerationReason,
        prepared: PreparedModelRequest,
        context: Option<ContextBreakdown>,
    ) -> Result<Box<ResponseCandidate>, SafeFailure> {
        let recovery = self.recovery.clone();
        let expected = GateExpectation {
            binding,
            reason,
            ledger: &recovery,
            admission: Mutex::new(AdmissionState::Unchecked),
        };
        let gate = GenerationGate {
            run,
            usage: recovery.lock().totals(),
            expected: Some(&expected),
        };
        let request = ModelStreamRequest {
            prepared,
            binding: binding.clone(),
            path: GenerationPath::NewGeneration(reason),
            limits: GenerationLimits::default(),
            authorize_reuse: None,
        };
        let cancellation = run.cancellation.child_token();
        let deadline = run.configuration.limits().deadline;
        let started = OffsetDateTime::now_utc();
        let mut drain = Drain::new(&run.cancellation, &cancellation, deadline);
        let established = drain
            .drive(run.model.model.stream(request, &gate, cancellation.clone()))
            .await;
        let mut model = match established {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                let had_evidence = error.evidence.is_some();
                let evidence = error.evidence.as_deref();
                if let Some(evidence) = evidence {
                    if evidence.request_count() != 0 {
                        self.emit(
                            HarnessObservation::ModelRequest {
                                attempt: binding.attempt.clone(),
                                call_id: evidence.call_id.clone(),
                                transport: None,
                            },
                            true,
                        )
                        .await;
                        self.record_evidence(
                            run,
                            evidence,
                            None,
                            context,
                            ModelCostQuote::NotReached,
                        )?;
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
                    self.retain_unfenced(&expected);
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
                return Err(drain.interruption.unwrap_or(*error.failure));
            }
            Err(error) => {
                self.retain_unfenced(&expected);
                self.model_cleanup(drain_failure());
                return Err(error);
            }
        };
        let metadata = model.metadata().clone();
        let mut ledger_error = None;
        if let Some(record) = attribution(run, binding, &metadata, context.clone())
            && let Err(error) = recovery.lock().record(record)
        {
            ledger_error = Some(error);
        }
        self.emit(
            HarnessObservation::ModelRequest {
                attempt: binding.attempt.clone(),
                call_id: metadata.call_id.clone(),
                transport: Some(metadata.transport),
            },
            true,
        )
        .await;
        let mut accumulator = UsageAccumulator::default();
        let mut public_parts = BTreeSet::new();
        loop {
            let event = match drain.drive(next_model(&mut model)).await {
                Ok(Some(event)) => event,
                Ok(None) => break,
                Err(error) => {
                    self.retain_unfenced(&expected);
                    self.model_cleanup(drain_failure());
                    if let Err(accounting) = self.record_evidence(
                        run,
                        &GenerationEvidence {
                            call_id: metadata.call_id.clone(),
                            binding: binding.clone(),
                            dispatch: owlagent_model::DispatchEvidence::Dispatched,
                            usage: accumulator.export_state(),
                            provider_response_id: metadata.provider_response_id.clone(),
                            served_id: metadata.served_id.clone(),
                            service_tier: metadata.service_tier.clone(),
                            native_effects: Vec::new(),
                        },
                        Some(&metadata),
                        context,
                        ModelCostQuote::NotReached,
                    ) {
                        self.model_cleanup(accounting);
                    }
                    return Err(error);
                }
            };
            match event {
                ModelStreamEvent::PartStart {
                    id,
                    kind: PartKind::Text,
                } => {
                    public_parts.insert(id);
                }
                ModelStreamEvent::PartDelta {
                    id,
                    delta: PartDelta::Text(text),
                } if public_parts.contains(&id) => {
                    self.emit(
                        HarnessObservation::ModelTextDelta {
                            attempt: binding.attempt.clone(),
                            part: id,
                            text,
                        },
                        false,
                    )
                    .await;
                }
                ModelStreamEvent::PartEnd { id, .. } => {
                    public_parts.remove(&id);
                }
                ModelStreamEvent::Usage(update) => {
                    let changed = accumulator.apply(update);
                    if matches!(changed, Ok(true))
                        && let Some(template) =
                            attribution(run, binding, &metadata, context.clone())
                    {
                        let record = ModelUsageRecord {
                            usage: accumulator.usage().clone(),
                            ..template
                        };
                        if let Err(error) = recovery.lock().record(record) {
                            ledger_error = Some(error);
                        }
                    }
                }
                _ => {}
            }
        }
        let outcome = model.collect().await;
        let suspended = matches!(outcome.disposition, StreamDisposition::Suspended(_));
        self.retain_evidence(
            &outcome.evidence,
            suspended || outcome.cleanup_failure.is_some(),
        );
        if let Some(cleanup) = outcome.cleanup_failure {
            self.model_cleanup(cleanup);
        }
        let complete = matches!(&outcome.disposition, StreamDisposition::Completed(candidate) if candidate.finish_reason == FinishReason::Stop);
        let quote = if complete {
            valuation(run, &metadata, started, &outcome.evidence.usage.usage)
        } else {
            ModelCostQuote::NotReached
        };
        let final_record =
            self.record_evidence(run, &outcome.evidence, Some(&metadata), context, quote);
        if let Some(error) = ledger_error {
            self.model_cleanup(error);
        }
        match outcome.disposition {
            StreamDisposition::Completed(candidate) => {
                final_record?;
                if let Some(error) = drain.interruption {
                    return Err(error);
                }
                Ok(candidate)
            }
            StreamDisposition::Interrupted {
                failure, prefix, ..
            } => {
                if !prefix.is_empty() {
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
                Err(drain.interruption.unwrap_or(failure))
            }
            StreamDisposition::Suspended(suspension) => {
                recovery.lock().pending.suspension = Some(suspension);
                if let Err(error) = final_record {
                    self.model_cleanup(error);
                }
                Err(model_failure(
                    "unsupported_provider_suspension",
                    "Provider suspension is not enabled for fresh Runs.",
                ))
            }
        }
    }

    fn record_evidence(
        &self,
        run: &LiveRun,
        evidence: &GenerationEvidence,
        metadata: Option<&StreamMetadata>,
        context: Option<ContextBreakdown>,
        valuation: ModelCostQuote,
    ) -> Result<(), SafeFailure> {
        if evidence.request_count() == 0 {
            return Ok(());
        }
        let model = metadata.and_then(|metadata| metadata.served_id.as_deref());
        let attributed = model.unwrap_or(evidence.binding.route.model_id.as_str());
        let mut ledger = self.recovery.lock();
        if attributed.is_empty() || attributed.len() > ID_BYTES {
            // The legacy Model boundary allows arbitrary returned served IDs. Preserve the exact
            // evidence for the Host without allowing an invalid value into the bounded snapshot.
            ledger.pending.accounting_gap = Some((evidence.clone(), model.map(str::to_owned)));
            return Err(model_failure(
                "model_attribution_out_of_bounds",
                "The observed model identity exceeds the accounting contract.",
            ));
        }
        let record = new_record(
            run,
            &evidence.binding,
            evidence.call_id.clone(),
            attributed.to_owned(),
            context,
        );
        let result = ledger.record(ModelUsageRecord {
            usage: evidence.usage.usage.clone(),
            valuation,
            ..record
        });
        if result.is_err() {
            ledger.pending.accounting_gap = Some((evidence.clone(), model.map(str::to_owned)));
        }
        result
    }

    fn retain_unfenced(&self, expected: &GateExpectation<'_>) {
        let admission = expected
            .admission
            .lock()
            .expect("generation gate state")
            .clone();
        let call = match admission {
            AdmissionState::Checking => None,
            AdmissionState::Permitted(call) => Some(call),
            AdmissionState::Unchecked | AdmissionState::Denied => return,
        };
        self.recovery
            .lock()
            .pending
            .unfenced
            .push((expected.binding.clone(), call));
    }

    fn retain_evidence(&self, evidence: &GenerationEvidence, hold: bool) {
        let mut ledger = self.recovery.lock();
        ledger
            .pending
            .native_effects
            .extend(evidence.native_effects.iter().cloned());
        if hold {
            ledger.pending.holds.push(evidence.clone());
        }
    }

    fn model_cleanup(&mut self, failure: SafeFailure) {
        self.issues.push(CleanupIssue {
            owner: CapabilityId::new("owlagent.model"),
            required: true,
            failure,
        });
    }
}

pub(super) fn validate_attribution(run: &LiveRun) -> Result<(), SafeFailure> {
    let route = &run.model.profile.route;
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
        Some(run.configuration.model().id.as_str()),
        Some(run.identity.history.lineage_id.as_str()),
    ];
    if fields
        .into_iter()
        .flatten()
        .any(|field| field.len() > ID_BYTES)
    {
        return Err(model_failure(
            "model_attribution_out_of_bounds",
            "An accounting identity exceeds the configured bound.",
        ));
    }
    Ok(())
}

fn attribution(
    run: &LiveRun,
    binding: &GenerationBinding,
    metadata: &StreamMetadata,
    context: Option<ContextBreakdown>,
) -> Option<ModelUsageRecord> {
    let model = metadata
        .served_id
        .as_deref()
        .unwrap_or(binding.route.model_id.as_str());
    (!model.is_empty() && model.len() <= ID_BYTES).then(|| {
        new_record(
            run,
            binding,
            metadata.call_id.clone(),
            model.to_owned(),
            context,
        )
    })
}

fn new_record(
    run: &LiveRun,
    binding: &GenerationBinding,
    call_id: owlagent_core::ModelCallId,
    model: String,
    context: Option<ContextBreakdown>,
) -> ModelUsageRecord {
    ModelUsageRecord {
        key: binding.contribution.clone(),
        call_id,
        revision: 1,
        provider: binding.route.origin.adapter.clone(),
        model,
        selected_model_id: Some(binding.route.model_id.clone()),
        lineage_id: run.identity.history.lineage_id.clone(),
        source: ModelUsageSource::Primary,
        tool: None,
        usage: RequestUsage::default(),
        valuation: ModelCostQuote::NotReached,
        context,
    }
}

// The model crate starts propagating the explicit observed service tier in issue #8.
const fn observed_service_tier(_metadata: &StreamMetadata) -> Option<ServiceTier> {
    None
}

fn valuation(
    run: &LiveRun,
    metadata: &StreamMetadata,
    request_start: OffsetDateTime,
    usage: &RequestUsage,
) -> ModelCostQuote {
    let quote = run.configuration.evaluate_cost(&ModelCostInput {
        selected_model_id: Some(metadata.selected_id.clone()),
        provider: metadata.origin.adapter.clone(),
        model: metadata
            .served_id
            .clone()
            .unwrap_or_else(|| metadata.selected_id.clone()),
        origin: metadata.origin.clone(),
        request_start,
        response_at: OffsetDateTime::now_utc(),
        usage: usage.counts,
        service_tier: observed_service_tier(metadata),
    });
    if compact_bytes(&quote, 16 * 1024).is_some() {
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
