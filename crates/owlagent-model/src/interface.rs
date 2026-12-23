use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::{
    ContributionKey, ErrorKind, FailureCorrelation, ModelAttemptId, ModelCallId, ProviderOrigin,
    RequestUsage, ResponseId, ResponsePart, SafeFailure, UsageAccumulator, UsageUpdate,
};
pub use tokio_util::sync::CancellationToken;

use crate::admission::admission_failure;
use crate::{
    AdmissionGuard, BudgetDisposition, DispatchEvidence, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    GenerationPath, ModelCapabilities, ModelProfile, NativeEffectEvidence, PartDelta, PartKind,
    PartValue, PreDispatchReuseProof, PreparedModelRequest, ProviderEvent, ProviderSuspension,
    StreamAssembler, Support, failure,
    stream::{ModelStreamEvent, ReplayBytes, protocol},
};

pub type ModelFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type ProviderEventStream = Pin<Box<dyn Stream<Item = ProviderEvent> + Send + 'static>>;
pub type ReuseAuthorization = dyn FnOnce(&GenerationBinding) -> bool + Send;

pub trait Model: Send + Sync {
    fn profile(&self) -> &ModelProfile;
    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>>;
}

pub struct ModelStreamRequest {
    pub prepared: PreparedModelRequest,
    pub binding: GenerationBinding,
    pub path: GenerationPath,
    pub limits: GenerationLimits,
    /// Revalidates authority for a proven pre-generation retry without another usage check.
    pub authorize_reuse: Option<Box<ReuseAuthorization>>,
}

impl fmt::Debug for ModelStreamRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelStreamRequest")
            .field("prepared", &self.prepared)
            .field("binding", &self.binding)
            .field("path", &self.path)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum Transport {
    Http,
    WebSocket,
    InMemory,
}

impl Transport {
    pub(crate) const fn support(self, cap: &ModelCapabilities) -> Support {
        match self {
            Self::Http => cap.http,
            Self::WebSocket => cap.websocket,
            Self::InMemory => cap.in_memory,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamMetadata {
    pub requested_id: String,
    pub selected_id: String,
    pub served_id: Option<String>,
    pub origin: ProviderOrigin,
    pub transport: Transport,
    /// Adapter-sanitized provider identifier. Never a continuation token or raw response body.
    pub provider_response_id: Option<String>,
    pub attempt: ModelAttemptId,
    pub call_id: ModelCallId,
    pub contribution: ContributionKey,
}

/// An assembled generation, awaiting the `RunDriver`'s acceptance decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponseCandidate {
    pub id: ResponseId,
    pub metadata: StreamMetadata,
    pub parts: Vec<ResponsePart>,
    pub finish_reason: FinishReason,
    pub safe_detail: Option<String>,
    pub usage: RequestUsage,
}

impl ResponseCandidate {
    #[must_use]
    pub fn provider_response_id(&self) -> Option<&str> {
        self.metadata.provider_response_id.as_deref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamDisposition {
    Completed(Box<ResponseCandidate>),
    Suspended(Box<ProviderSuspension>),
    Interrupted {
        failure: SafeFailure,
        prefix: Vec<ResponsePart>,
        native_effects: Vec<NativeEffectEvidence>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelStreamOutcome {
    pub metadata: StreamMetadata,
    pub disposition: StreamDisposition,
    pub evidence: GenerationEvidence,
    pub cleanup_failure: Option<SafeFailure>,
}

#[derive(Debug)]
pub struct EstablishError {
    pub failure: Box<SafeFailure>,
    pub evidence: Option<Box<GenerationEvidence>>,
    pub cleanup_failure: Option<Box<SafeFailure>>,
    pub reuse: Option<PreDispatchReuseProof>,
}

impl fmt::Display for EstablishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.failure.code, self.failure.message)
    }
}
impl std::error::Error for EstablishError {}

/// Input to a dispatch closure, constructed only after admission succeeds.
pub struct DispatchRequest {
    pub prepared: PreparedModelRequest,
    pub binding: GenerationBinding,
    pub call_id: ModelCallId,
    pub cancel: CancellationToken,
    /// On resume, the verified provider predecessor comes from these continuation requirements.
    /// The original request can still select a conversation without setting a predecessor.
    pub continuation: Option<Box<ProviderSuspension>>,
}

/// Adapter events for one response. Adapters must not send conflicting terminal frames.
/// `ModelStream` drops the source at the first terminal and never polls it again.
pub struct DispatchStream {
    pub source: ProviderEventStream,
    pub transport: Transport,
    pub served_id: Option<String>,
    pub provider_response_id: Option<String>,
    pub eof_is_success: bool,
}

impl DispatchStream {
    #[must_use]
    pub fn new(
        source: impl Stream<Item = ProviderEvent> + Send + 'static,
        transport: Transport,
    ) -> Self {
        Self {
            source: Box::pin(source),
            transport,
            served_id: None,
            provider_response_id: None,
            eof_is_success: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DispatchError {
    pub failure: SafeFailure,
    pub disposition: DispatchFailure,
}

/// Positive evidence for establishment failure. A generic timeout or lost ACK is `Uncertain`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DispatchFailure {
    NeverStarted,
    /// The adapter proved never-started, request replayability and retry eligibility.
    ReplayableNeverStarted,
    Uncertain,
}

/// Validates the bound route, authorizes one generation and only then invokes `dispatch`.
/// A returned stream is exposed even if its source has not been polled yet.
///
/// # Errors
/// Reports binding, admission and establishment failures, with evidence if a permit was acquired.
#[expect(
    clippy::too_many_lines,
    reason = "keep permit ownership and the dispatch boundary together"
)]
pub async fn establish<F, Fut>(
    profile: &ModelProfile,
    request: ModelStreamRequest,
    admission: &dyn GenerationAdmission,
    cancel: CancellationToken,
    transport: Transport,
    dispatch: F,
) -> Result<ModelStream, EstablishError>
where
    F: FnOnce(DispatchRequest) -> Fut + Send,
    Fut: Future<Output = Result<DispatchStream, DispatchError>> + Send,
{
    let ModelStreamRequest {
        prepared,
        binding,
        path,
        limits,
        authorize_reuse,
    } = request;
    if binding.route != profile.route
        || prepared.profile().route != binding.route
        || !prepared
            .profile()
            .capabilities
            .is_narrower_than(&profile.capabilities)
        || binding.run.as_str().is_empty()
        || binding.attempt.as_str().is_empty()
        || binding.response.as_str().is_empty()
        || binding.contribution.usage_id.as_str().is_empty()
        || binding.contribution.record_id.as_str().is_empty()
    {
        return Err(establishment(crate::projection::projection_failure(
            "invalid_generation_binding",
        )));
    }
    if cancel.is_cancelled() && matches!(path, GenerationPath::NewGeneration(_)) {
        return Err(establishment(cancelled()));
    }
    if transport.support(&prepared.profile().capabilities) != Support::Yes
        || prepared
            .settings()
            .transport
            .is_some_and(|requested| requested != transport)
    {
        return Err(establishment(crate::projection::projection_failure(
            "unsupported_transport",
        )));
    }
    let (mut guard, continuation, assembler, usage) = match path {
        GenerationPath::NewGeneration(reason) => {
            if limits.usage_exhausted {
                return Err(establishment(admission_failure("usage_limit_exceeded")));
            }
            if limits.capacity_exhausted {
                return Err(establishment(admission_failure("usage_capacity_exceeded")));
            }
            let check = admission.admit(GenerationAdmissionRequest {
                binding: binding.clone(),
                requested_model_id: prepared.requested_id().to_owned(),
                reason,
                limits,
            });
            let permit = tokio::select! {
                biased;
                result = check => result.map_err(|failure| establishment(normalize_admission_failure(&failure)))?,
                () = cancel.cancelled() => return Err(establishment(cancelled())),
            };
            if permit.binding() != &binding || permit.call_id().as_str().is_empty() {
                return Err(finalize_error(
                    permit.into_guard(),
                    admission_failure("model_call_check_failed"),
                    &cancel,
                )
                .await);
            }
            (
                permit.into_guard(),
                None,
                StreamAssembler::new(binding.response.clone(), binding.route.origin.clone()),
                UsageAccumulator::default(),
            )
        }
        GenerationPath::ReuseVerifiedPreDispatch(proof) => {
            if !proof.allows(&binding, &prepared)
                || !authorize_reuse.is_some_and(|authorize| authorize(&binding))
            {
                return Err(finalize_error(
                    proof.into_guard(),
                    admission_failure("model_call_check_failed"),
                    &cancel,
                )
                .await);
            }
            let guard = proof.into_guard();
            (
                guard,
                None,
                StreamAssembler::new(binding.response.clone(), binding.route.origin.clone()),
                UsageAccumulator::default(),
            )
        }
        GenerationPath::ProviderContinuation(proof) => {
            let (guard, suspension) = proof.into_parts();
            if guard.evidence().binding != binding
                || prepared
                    .settings()
                    .predecessor
                    .as_deref()
                    .is_some_and(|value| value != suspension.requirements().predecessor)
                || prepared.continuation_projection(transport).ok().as_ref()
                    != Some(&suspension.projection)
                || !suspension
                    .assembler()
                    .origin()
                    .is_compatible_with(&binding.route.origin)
            {
                return Err(finalize_error(
                    guard,
                    admission_failure("usage_resume_required"),
                    &cancel,
                )
                .await);
            }
            let Ok(assembler) = StreamAssembler::from_state(suspension.assembler().clone()) else {
                return Err(finalize_error(
                    guard,
                    admission_failure("usage_resume_required"),
                    &cancel,
                )
                .await);
            };
            let Ok(usage) = UsageAccumulator::from_state(suspension.usage().clone()) else {
                return Err(finalize_error(
                    guard,
                    admission_failure("usage_resume_required"),
                    &cancel,
                )
                .await);
            };
            (guard, Some(suspension), assembler, usage)
        }
    };
    let requested_id = prepared.requested_id().to_owned();
    let call_id = guard.evidence().call_id.clone();
    let dispatch_request = DispatchRequest {
        prepared: prepared.clone(),
        binding: binding.clone(),
        call_id: call_id.clone(),
        cancel: cancel.clone(),
        continuation,
    };
    if cancel.is_cancelled() {
        return Err(finalize_error(guard, cancelled(), &cancel).await);
    }
    guard.dispatch_possible();
    let mut invoked = false;
    let result = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        result = async { invoked = true; dispatch(dispatch_request).await } => Some(result),
    };
    let Some(result) = result else {
        if !invoked {
            guard.proved_not_dispatched();
        }
        return Err(finalize_error(guard, cancelled(), &cancel).await);
    };
    let opened = match result {
        Ok(stream) => stream,
        Err(error) => {
            if error.disposition != DispatchFailure::Uncertain {
                guard.proved_not_dispatched();
            }
            if error.disposition == DispatchFailure::ReplayableNeverStarted
                && guard.evidence().dispatch == DispatchEvidence::NotDispatched
                && !cancel.is_cancelled()
            {
                return Err(EstablishError {
                    failure: Box::new(correlate(error.failure, &call_id)),
                    evidence: Some(Box::new(guard.evidence().clone())),
                    cleanup_failure: None,
                    reuse: Some(PreDispatchReuseProof::new(guard, prepared)),
                });
            }
            return Err(finalize_error(guard, error.failure, &cancel).await);
        }
    };
    guard.dispatched();
    let provider_response_id = opened
        .provider_response_id
        .filter(|value| {
            !value.is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
        })
        .or_else(|| guard.evidence().provider_response_id.clone());
    guard.observe(
        usage.export_state(),
        assembler.native_effects(),
        provider_response_id.clone(),
    );
    if cancel.is_cancelled() || opened.transport != transport {
        drop(opened.source);
        let failure = if cancel.is_cancelled() {
            cancelled()
        } else {
            protocol("unexpected_model_transport")
        };
        return Err(finalize_error(guard, failure, &cancel).await);
    }
    let metadata = StreamMetadata {
        requested_id,
        selected_id: binding.route.model_id,
        served_id: opened.served_id,
        origin: binding.route.origin,
        transport: opened.transport,
        provider_response_id,
        attempt: binding.attempt,
        call_id,
        contribution: binding.contribution,
    };
    Ok(ModelStream {
        source: Some(opened.source),
        prepared,
        metadata,
        assembler,
        guard: Some(guard),
        usage,
        cancellation: Box::pin(cancel.clone().cancelled_owned()),
        cancel,
        eof_is_success: opened.eof_is_success,
        finishing: None,
        outcome: None,
    })
}

fn establishment(failure: SafeFailure) -> EstablishError {
    EstablishError {
        failure: Box::new(failure),
        evidence: None,
        cleanup_failure: None,
        reuse: None,
    }
}

async fn finalize_error(
    guard: AdmissionGuard,
    failure: SafeFailure,
    cancel: &CancellationToken,
) -> EstablishError {
    let evidence = guard.evidence().clone();
    let disposition = guard.unresolved_disposition();
    let cleanup_failure = guard.finish(disposition, cancel).await.err().map(Box::new);
    EstablishError {
        failure: Box::new(correlate(failure, &evidence.call_id)),
        cleanup_failure,
        evidence: Some(Box::new(evidence)),
        reuse: None,
    }
}

fn normalize_admission_failure(failure: &SafeFailure) -> SafeFailure {
    match failure.code.as_str() {
        "usage_limit_exceeded" | "usage_capacity_exceeded" => admission_failure(&failure.code),
        _ => admission_failure("model_call_check_failed"),
    }
}

fn correlate(mut failure: SafeFailure, call_id: &ModelCallId) -> SafeFailure {
    failure
        .correlation
        .get_or_insert_with(|| FailureCorrelation::Generation(call_id.clone()));
    failure
}

fn cancelled() -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        "model_cancelled",
        "Model generation was cancelled.",
    )
}

type Finalization = ModelFuture<'static, (ModelStreamOutcome, ModelStreamEvent)>;

/// Owned, single-consumer stream. It polls the adapter only when the consumer pulls.
pub struct ModelStream {
    source: Option<ProviderEventStream>,
    prepared: PreparedModelRequest,
    metadata: StreamMetadata,
    assembler: StreamAssembler,
    guard: Option<AdmissionGuard>,
    usage: UsageAccumulator,
    cancel: CancellationToken,
    cancellation: ModelFuture<'static, ()>,
    eof_is_success: bool,
    finishing: Option<Finalization>,
    outcome: Option<ModelStreamOutcome>,
}

impl fmt::Debug for ModelStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelStream")
            .field("metadata", &self.metadata)
            .field("terminal", &self.outcome.is_some())
            .finish_non_exhaustive()
    }
}

impl ModelStream {
    #[must_use]
    pub fn metadata(&self) -> &StreamMetadata {
        &self.metadata
    }
    #[must_use]
    pub const fn outcome(&self) -> Option<&ModelStreamOutcome> {
        self.outcome.as_ref()
    }

    /// Drains this same stream. It never starts another request.
    ///
    /// # Panics
    /// An internal invariant violation would be required for the stream to close without an outcome.
    pub async fn collect(mut self) -> ModelStreamOutcome {
        while self.next().await.is_some() {}
        self.outcome
            .take()
            .expect("a drained ModelStream has an outcome")
    }

    fn finish(&mut self, event: ModelStreamEvent, disposition: StreamDisposition) {
        self.source.take();
        let guard = self
            .guard
            .take()
            .expect("one terminal event per admitted generation");
        let evidence = guard.evidence().clone();
        let budget = match &disposition {
            StreamDisposition::Completed(_) => BudgetDisposition::Settle(evidence.clone()),
            StreamDisposition::Suspended(_) => BudgetDisposition::PreserveSuspended,
            StreamDisposition::Interrupted { .. } => guard.unresolved_disposition(),
        };
        let metadata = self.metadata.clone();
        let cancel = self.cancel.clone();
        self.finishing = Some(Box::pin(async move {
            let cleanup_failure = guard.finish(budget, &cancel).await.err();
            (
                ModelStreamOutcome {
                    metadata,
                    disposition,
                    evidence,
                    cleanup_failure,
                },
                event,
            )
        }));
    }

    fn interrupt(&mut self, failure: SafeFailure) {
        let failure = correlate(failure, &self.metadata.call_id);
        let prefix = self.assembler.interrupted_parts();
        let native_effects = self.assembler.native_effects();
        self.finish(
            ModelStreamEvent::Interrupted(failure.clone()),
            StreamDisposition::Interrupted {
                failure,
                prefix,
                native_effects,
            },
        );
    }

    fn completed(&mut self, reason: FinishReason, safe_detail: Option<String>) {
        match self.assembler.complete_parts() {
            Ok(parts) => self.finish(
                ModelStreamEvent::Finished {
                    reason,
                    safe_detail: safe_detail.clone(),
                },
                StreamDisposition::Completed(Box::new(ResponseCandidate {
                    id: self
                        .guard
                        .as_ref()
                        .expect("live guard")
                        .evidence()
                        .binding
                        .response
                        .clone(),
                    metadata: self.metadata.clone(),
                    parts,
                    finish_reason: reason,
                    safe_detail,
                    usage: self.usage.usage().clone(),
                })),
            ),
            Err(failure) => self.interrupt(failure),
        }
    }

    fn apply(&mut self, event: ProviderEvent) -> Option<ModelStreamEvent> {
        if let Err(failure) = self.assembler.push(&event) {
            self.interrupt(failure);
            return None;
        }
        match event {
            ProviderEvent::PartStart { id, kind } => {
                if matches!(kind, PartKind::NativeCall { .. }) {
                    self.update_native_evidence();
                }
                Some(ModelStreamEvent::PartStart { id, kind })
            }
            ProviderEvent::PartDelta { id, mut delta } => {
                if let PartDelta::Private(bytes) = &mut delta {
                    *bytes = ReplayBytes::REDACTED;
                }
                Some(ModelStreamEvent::PartDelta { id, delta })
            }
            ProviderEvent::PartEnd { id, mut value } => {
                if self.assembler.is_native_part(id) {
                    self.update_native_evidence();
                }
                if let Some(PartValue::Private(bytes)) = &mut value {
                    *bytes = ReplayBytes::REDACTED;
                }
                Some(ModelStreamEvent::PartEnd { id, value })
            }
            ProviderEvent::Usage(update) => {
                if let Err(failure) = self.observe_usage(update.clone()) {
                    self.interrupt(failure);
                    None
                } else {
                    Some(ModelStreamEvent::Usage(update))
                }
            }
            ProviderEvent::Finished {
                reason,
                safe_detail,
            } => {
                self.completed(reason, safe_detail);
                None
            }
            ProviderEvent::Interrupted(failure) => {
                self.interrupt(failure);
                None
            }
            ProviderEvent::Suspended(requirements) => {
                if requirements.predecessor.is_empty() || requirements.continuation.is_empty() {
                    self.interrupt(protocol("missing_provider_continuation"));
                    return None;
                }
                let Ok(projection) = self
                    .prepared
                    .continuation_projection(self.metadata.transport)
                else {
                    self.interrupt(protocol("invalid_continuation_projection"));
                    return None;
                };
                let evidence = self.guard.as_ref().expect("live guard").evidence();
                let suspension = Box::new(ProviderSuspension {
                    assembler: self.assembler.export_state(),
                    requirements,
                    projection,
                    binding: evidence.binding.clone(),
                    origin: self.metadata.origin.clone(),
                    call_id: self.metadata.call_id.clone(),
                    contribution: self.metadata.contribution.clone(),
                    usage: self.usage.export_state(),
                    native_effects: evidence.native_effects.clone(),
                    provider_response_id: evidence.provider_response_id.clone(),
                });
                self.finish(
                    ModelStreamEvent::Suspended(()),
                    StreamDisposition::Suspended(suspension),
                );
                None
            }
        }
    }

    // Cancellation wins the public terminal, but the event already pulled may carry evidence.
    fn observe_cancelled_event(&mut self, event: ProviderEvent) {
        let native = match event {
            ProviderEvent::Usage(update) => {
                let _ = self.observe_usage(update);
                return;
            }
            ProviderEvent::PartStart { ref kind, .. } => {
                matches!(
                    kind,
                    PartKind::NativeCall { .. } | PartKind::NativeResult { .. }
                )
            }
            ProviderEvent::PartEnd { id, .. } => self.assembler.is_native_part(id),
            _ => false,
        };
        if native && self.assembler.push(&event).is_ok() {
            self.update_native_evidence();
        }
    }

    fn observe_usage(&mut self, update: UsageUpdate) -> Result<(), SafeFailure> {
        if self
            .usage
            .apply(update)
            .map_err(|_| protocol("conflicting_usage_update"))?
        {
            self.guard
                .as_mut()
                .expect("live guard")
                .observe_usage(self.usage.export_state());
        }
        Ok(())
    }

    fn update_native_evidence(&mut self) {
        self.guard
            .as_mut()
            .expect("live guard")
            .observe_native(self.assembler.native_effects());
    }
}

impl Stream for ModelStream {
    type Item = ModelStreamEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.outcome.is_some() {
            return Poll::Ready(None);
        }
        if this.finishing.is_none() {
            if this.cancellation.as_mut().poll(cx).is_ready() {
                this.interrupt(cancelled());
            } else {
                let next = this
                    .source
                    .as_mut()
                    .expect("live source")
                    .as_mut()
                    .poll_next(cx);
                if this.cancel.is_cancelled() {
                    if let Poll::Ready(Some(event)) = next {
                        this.observe_cancelled_event(event);
                    }
                    this.interrupt(cancelled());
                } else {
                    match next {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Some(event)) => {
                            if let Some(event) = this.apply(event) {
                                return Poll::Ready(Some(event));
                            }
                        }
                        Poll::Ready(None) if this.eof_is_success => {
                            this.completed(FinishReason::Stop, None);
                        }
                        Poll::Ready(None) => this.interrupt(protocol("missing_terminal_frame")),
                    }
                }
            }
        }
        let (outcome, terminal) = std::task::ready!(
            this.finishing
                .as_mut()
                .expect("terminal is finalizing")
                .as_mut()
                .poll(cx)
        );
        this.finishing = None;
        this.outcome = Some(outcome);
        Poll::Ready(Some(terminal))
    }
}

impl Drop for ModelStream {
    fn drop(&mut self) {
        self.source.take();
    }
}
