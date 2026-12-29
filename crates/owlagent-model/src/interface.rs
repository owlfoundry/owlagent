use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::{
    ContributionKey, ErrorKind, FailureCorrelation, ModelAttemptId, ModelCallId, PriceContext,
    ProviderOrigin, RequestUsage, ResponseId, ResponsePart, SafeFailure, UsageAccumulator,
    UsageAccumulatorState, UsageUpdate,
};
pub use tokio_util::sync::CancellationToken;

use crate::admission::admission_failure;
use crate::{
    AdmissionGuard, BudgetDisposition, DispatchEvidence, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    GenerationPath, ModelCapabilities, ModelProfile, NativeEffectEvidence, PartDelta, PartId,
    PartKind, PartValue, PreDispatchReuseProof, PreparedModelRequest, ProviderEvent,
    ProviderMetadataUpdate, ProviderSuspension, StreamAssembler, Support, failure,
    stream::{ModelStreamEvent, ReplayBytes, protocol},
};

pub type ModelFuture<'a, T> = owlagent_core::BoxFuture<'a, T>;
pub type ProviderEventStream = Pin<Box<dyn Stream<Item = ProviderEvent> + Send + 'static>>;
pub type ReuseAuthorization = dyn FnOnce(&GenerationBinding) -> bool + Send;

pub trait Model: Send + Sync {
    fn profile(&self) -> &ModelProfile;

    /// The widest direct network access among SDK-owned transport candidates, if any.
    fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
        None
    }

    /// Returns one effective, exact wire repair of the detached projection, if supported.
    fn repair_projection(
        &self,
        _original: &PreparedModelRequest,
        _rejection: Rejection,
    ) -> Option<PreparedModelRequest> {
        None
    }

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
    pub price_context: PriceContext,
    pub origin: ProviderOrigin,
    pub transport: Transport,
    /// Adapter-sanitized provider identifier. Never a continuation token or raw response body.
    pub provider_response_id: Option<String>,
    pub attempt: ModelAttemptId,
    pub call_id: ModelCallId,
    pub contribution: ContributionKey,
}

impl StreamMetadata {
    #[must_use]
    pub fn service_tier(&self) -> Option<&str> {
        self.price_context.service_tier()
    }
}

/// An assembled generation, awaiting the `RunDriver`'s acceptance decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponseCandidate {
    pub id: ResponseId,
    pub metadata: StreamMetadata,
    pub parts: Vec<ResponsePart>,
    pub finish_reason: FinishReason,
    pub invalid_structured_output: bool,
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
    pub cause: Option<PrimaryFailureCause>,
    pub metadata: StreamMetadata,
    pub disposition: StreamDisposition,
    pub evidence: GenerationEvidence,
    pub cleanup_failure: Option<SafeFailure>,
}

#[derive(Debug)]
pub struct EstablishError {
    pub cause: Option<PrimaryFailureCause>,
    pub failure: Box<SafeFailure>,
    pub evidence: Option<Box<GenerationEvidence>>,
    pub cleanup_failure: Option<Box<SafeFailure>>,
    pub reuse: Option<PreDispatchReuseProof>,
    pub rejection: Option<Rejection>,
}

impl EstablishError {
    pub(crate) async fn release_reuse(&mut self, cancel: &CancellationToken) {
        if let Some(proof) = self.reuse.take() {
            self.cleanup_failure = proof
                .into_guard()
                .finish(BudgetDisposition::ReleaseUnused, cancel)
                .await
                .err()
                .map(Box::new);
        }
    }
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
    dispatch_marker: Option<Arc<AtomicBool>>,
}

impl DispatchRequest {
    /// Trusted adapters call this immediately before polling the create request or send.
    pub(crate) fn dispatch_may_have_started(&self) -> bool {
        self.dispatch_marker
            .as_ref()
            .is_none_or(|marker| marker.load(Ordering::Relaxed))
    }

    pub(crate) fn mark_dispatch_possible(&self) {
        if let Some(marker) = &self.dispatch_marker {
            marker.store(true, Ordering::Relaxed);
        }
    }
}

/// Adapter events for one response. Adapters must not send conflicting terminal frames.
/// `ModelStream` drops the source at the first terminal and never polls it again.
pub struct DispatchStream {
    pub source: ProviderEventStream,
    pub transport: Transport,
    pub served_id: Option<String>,
    pub provider_response_id: Option<String>,
    pub eof_is_success: bool,
    /// Observations already read during establishment, retained even when the stream is dropped.
    pub initial_metadata: ProviderMetadataUpdate,
    pub initial_usage: Option<UsageUpdate>,
    pub initial_native_effects: Vec<NativeEffectEvidence>,
    pub(crate) on_complete: Option<Box<dyn FnOnce() + Send>>,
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
            initial_metadata: ProviderMetadataUpdate::default(),
            initial_usage: None,
            initial_native_effects: Vec::new(),
            on_complete: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DispatchError {
    pub cause: Option<PrimaryFailureCause>,
    pub failure: Box<SafeFailure>,
    pub disposition: DispatchDisposition,
}

/// Adapter evidence about the primary failure. This carries no provider text and does not
/// establish whether a request or effect was observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrimaryFailureCause {
    pub http_status: Option<u16>,
    pub kind: PrimaryFailureKind,
}

impl PrimaryFailureCause {
    #[must_use]
    pub const fn new(kind: PrimaryFailureKind) -> Self {
        Self {
            http_status: None,
            kind,
        }
    }

    #[must_use]
    pub const fn http(status: u16, kind: PrimaryFailureKind) -> Self {
        Self {
            http_status: Some(status),
            kind,
        }
    }

    pub(crate) const fn is_account_refusal(self) -> bool {
        matches!(
            (self.http_status, self.kind),
            (Some(401), PrimaryFailureKind::Auth) | (Some(429), PrimaryFailureKind::Quota)
        )
    }

    pub(crate) fn from_safe_code(failure: &SafeFailure) -> Option<Self> {
        let kind = match failure.code.as_str() {
            "missing_terminal_frame"
            | "empty_model_stream"
            | "anthropic_missing_message_stop"
            | "google_missing_finish_reason"
            | "openai_chat_missing_finish_reason" => {
                PrimaryFailureKind::EmptyOrMissingTerminalFrame
            }
            "provider_deadline_exceeded" => PrimaryFailureKind::Timeout,
            "model_context_exhausted" => PrimaryFailureKind::ContextLength,
            _ => return None,
        };
        Some(Self::new(kind))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimaryFailureKind {
    Unknown,
    Auth,
    Quota,
    Billing,
    ContentFilter,
    InvalidRequest,
    ContextLength,
    Timeout,
    Connect,
    Tls,
    ReadWrite,
    Closed,
    EmptyOrMissingTerminalFrame,
    Availability,
}

impl PrimaryFailureKind {
    pub(crate) const fn is_permanent(self) -> bool {
        matches!(
            self,
            Self::Auth
                | Self::Quota
                | Self::Billing
                | Self::ContentFilter
                | Self::InvalidRequest
                | Self::ContextLength
                | Self::Tls
        )
    }
}

impl DispatchError {
    #[must_use]
    pub fn new(failure: SafeFailure, disposition: DispatchDisposition) -> Self {
        Self {
            cause: PrimaryFailureCause::from_safe_code(&failure),
            failure: Box::new(failure),
            disposition,
        }
    }

    #[must_use]
    pub fn with_cause(mut self, cause: impl Into<Option<PrimaryFailureCause>>) -> Self {
        self.cause = cause.into().or(self.cause);
        self
    }
}

/// Valid provider observations from an unsuccessful dispatch, independent of retry eligibility.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DispatchObservation {
    pub metadata: ProviderMetadataUpdate,
    pub usage: Option<UsageUpdate>,
    pub native_effects: Vec<NativeEffectEvidence>,
}

impl DispatchObservation {
    pub(crate) fn from_event(event: &ProviderEvent) -> Option<Self> {
        let ProviderEvent::Metadata {
            update,
            usage,
            native_effects,
        } = event
        else {
            return None;
        };
        Some(Self {
            metadata: update.clone(),
            usage: usage.as_deref().cloned(),
            native_effects: native_effects.clone(),
        })
    }
}

/// Positive evidence for establishment failure. A generic timeout or lost ACK is `Uncertain`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DispatchDisposition {
    NeverStarted,
    /// The adapter proved never-started, request replayability and retry eligibility.
    ReplayableNeverStarted,
    /// A pre-dispatch transport availability failure with a same-generation replay proof.
    ReplayableUnavailable,
    Rejected(Rejection),
    Uncertain,
    UncertainObserved(Box<DispatchObservation>),
}

/// Exact structured rejection evidence. Targets refer to the detached projection, never raw JSON.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rejection {
    Availability,
    InvalidLocator { target: LocatorTarget },
    StaleReasoning { target: PartTarget },
    InvalidThinking { target: PartTarget },
    InlineMedia { target: MediaTarget },
    InputCount { max: Option<usize> },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PartTarget {
    pub message: usize,
    pub part: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocatorTarget {
    Predecessor,
    Conversation,
    Response { message: usize },
    Part(PartTarget),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct MediaTarget {
    pub part: PartTarget,
    pub content: usize,
}

/// Validates the bound route, authorizes one generation and only then invokes `dispatch`.
/// A returned stream is exposed even if its source has not been polled yet.
///
/// # Errors
/// Reports binding, admission and establishment failures, with evidence if a permit was acquired.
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
    establish_inner(
        profile, request, admission, cancel, transport, false, dispatch,
    )
    .await
}

pub(crate) async fn establish_trusted<F, Fut>(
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
    establish_inner(
        profile, request, admission, cancel, transport, true, dispatch,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "admission and dispatch share the permit lifecycle"
)]
async fn establish_inner<F, Fut>(
    profile: &ModelProfile,
    request: ModelStreamRequest,
    admission: &dyn GenerationAdmission,
    cancel: CancellationToken,
    transport: Transport,
    trusted: bool,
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
    if !valid_generation_binding(&binding, &profile.route)
        || prepared.profile().route != binding.route
        || !prepared
            .profile()
            .capabilities
            .is_narrower_than(&profile.capabilities)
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
    let first_dispatch = matches!(path, GenerationPath::NewGeneration(_));
    let (mut guard, continuation, assembler, mut usage) = match path {
        GenerationPath::NewGeneration(reason) => {
            let guard = admit_new(
                admission,
                GenerationAdmissionRequest {
                    binding: binding.clone(),
                    requested_model_id: prepared.requested_id().to_owned(),
                    reason,
                    limits,
                },
                &cancel,
            )
            .await?;
            (
                guard,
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
        dispatch_marker: trusted.then(|| guard.arm_dispatch_marker()),
    };
    if cancel.is_cancelled() {
        return Err(finalize_error(guard, cancelled(), &cancel).await);
    }
    if !trusted {
        guard.dispatch_possible();
    }
    let mut invoked = false;
    let result = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        result = async { invoked = true; dispatch(dispatch_request).await } => Some(result),
    };
    guard.synchronize_dispatch();
    let Some(result) = result else {
        if !invoked {
            guard.proved_not_dispatched();
        }
        return Err(finalize_error(guard, cancelled(), &cancel).await);
    };
    let opened = match result {
        Ok(stream) => stream,
        Err(error) => {
            match &error.disposition {
                DispatchDisposition::Uncertain | DispatchDisposition::UncertainObserved(_) => {
                    guard.dispatch_possible();
                }
                _ => guard.proved_not_dispatched(),
            }
            let rejection = match error.disposition {
                DispatchDisposition::Rejected(rejection) => Some(rejection),
                DispatchDisposition::ReplayableUnavailable => Some(Rejection::Availability),
                _ => None,
            };
            let cause = error
                .cause
                .or_else(|| PrimaryFailureCause::from_safe_code(&error.failure));
            if first_dispatch
                && matches!(
                    error.disposition,
                    DispatchDisposition::ReplayableNeverStarted
                        | DispatchDisposition::ReplayableUnavailable
                )
                && guard.evidence().dispatch == DispatchEvidence::NotDispatched
                && !cancel.is_cancelled()
            {
                return Err(EstablishError {
                    cause,
                    failure: Box::new(correlate(*error.failure, &call_id)),
                    evidence: Some(Box::new(guard.evidence().clone())),
                    cleanup_failure: None,
                    reuse: Some(PreDispatchReuseProof::new(guard, prepared)),
                    rejection,
                });
            }
            if let DispatchDisposition::UncertainObserved(observed) = error.disposition {
                let metadata = sanitized_metadata(observed.metadata);
                guard.observe_metadata(
                    metadata.served_id,
                    metadata.provider_response_id,
                    metadata.price_context,
                );
                guard.observe_native(observed.native_effects);
                if let Some(update) = observed.usage
                    && usage.apply(update).is_ok()
                {
                    guard.observe_usage(usage.export_state());
                }
            }
            let mut result = finalize_error(guard, *error.failure, &cancel).await;
            result.rejection = rejection;
            result.cause = cause;
            return Err(result);
        }
    };
    guard.dispatched();
    let initial_metadata = sanitized_metadata(ProviderMetadataUpdate {
        served_id: opened.initial_metadata.served_id.or(opened.served_id),
        provider_response_id: opened
            .initial_metadata
            .provider_response_id
            .or(opened.provider_response_id),
        price_context: opened.initial_metadata.price_context,
    });
    guard.observe_metadata(
        initial_metadata.served_id,
        initial_metadata.provider_response_id,
        initial_metadata.price_context,
    );
    guard.observe_native(assembler.native_effects());
    guard.observe_native(opened.initial_native_effects);
    if let Some(update) = opened.initial_usage
        && usage.apply(update).is_err()
    {
        return Err(finalize_error(guard, protocol("conflicting_usage_update"), &cancel).await);
    }
    guard.observe_usage(usage.export_state());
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
        served_id: guard.evidence().served_id.clone(),
        price_context: guard.evidence().price_context.clone(),
        origin: binding.route.origin,
        transport: opened.transport,
        provider_response_id: guard.evidence().provider_response_id.clone(),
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
        on_complete: opened.on_complete,
        outcome: None,
    })
}

pub(crate) fn valid_generation_binding(
    binding: &GenerationBinding,
    route: &crate::ModelRoute,
) -> bool {
    &binding.route == route
        && !binding.run.as_str().is_empty()
        && !binding.attempt.as_str().is_empty()
        && !binding.response.as_str().is_empty()
        && !binding.contribution.usage_id.as_str().is_empty()
        && !binding.contribution.record_id.as_str().is_empty()
}

pub(crate) async fn admit_new(
    admission: &dyn GenerationAdmission,
    request: GenerationAdmissionRequest,
    cancel: &CancellationToken,
) -> Result<AdmissionGuard, EstablishError> {
    if request.limits.usage_exhausted {
        return Err(establishment(admission_failure("usage_limit_exceeded")));
    }
    if request.limits.capacity_exhausted {
        return Err(establishment(admission_failure("usage_capacity_exceeded")));
    }
    let binding = request.binding.clone();
    let permit = tokio::select! {
        biased;
        result = admission.admit(request) => result.map_err(|failure| establishment(normalize_admission_failure(&failure)))?,
        () = cancel.cancelled() => return Err(establishment(cancelled())),
    };
    if permit.binding() != &binding || permit.call_id().as_str().is_empty() {
        return Err(finalize_error(
            permit.into_guard(),
            admission_failure("model_call_check_failed"),
            cancel,
        )
        .await);
    }
    Ok(permit.into_guard())
}

pub(crate) fn sanitized_metadata(mut metadata: ProviderMetadataUpdate) -> ProviderMetadataUpdate {
    fn valid(value: &str) -> bool {
        !value.is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
    }
    metadata.served_id = metadata.served_id.filter(|value| valid(value));
    metadata.provider_response_id = metadata.provider_response_id.filter(|value| valid(value));
    metadata
}

pub(crate) fn establishment(failure: SafeFailure) -> EstablishError {
    EstablishError {
        cause: PrimaryFailureCause::from_safe_code(&failure),
        failure: Box::new(failure),
        evidence: None,
        cleanup_failure: None,
        reuse: None,
        rejection: None,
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
        cause: PrimaryFailureCause::from_safe_code(&failure),
        failure: Box::new(correlate(failure, &evidence.call_id)),
        cleanup_failure,
        evidence: Some(Box::new(evidence)),
        reuse: None,
        rejection: None,
    }
}

fn normalize_admission_failure(failure: &SafeFailure) -> SafeFailure {
    match failure.code.as_str() {
        "usage_limit_exceeded" | "usage_capacity_exceeded" => admission_failure(&failure.code),
        _ => admission_failure("model_call_check_failed"),
    }
}

pub(crate) fn correlate(mut failure: SafeFailure, call_id: &ModelCallId) -> SafeFailure {
    failure
        .correlation
        .get_or_insert_with(|| FailureCorrelation::Generation(call_id.clone()));
    failure
}

pub(crate) fn cancelled() -> SafeFailure {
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
    on_complete: Option<Box<dyn FnOnce() + Send>>,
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
    pub fn usage_state(&self) -> UsageAccumulatorState {
        self.usage.export_state()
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
        self.finish_with_cause(event, disposition, None);
    }

    fn finish_with_cause(
        &mut self,
        event: ModelStreamEvent,
        disposition: StreamDisposition,
        cause: Option<PrimaryFailureCause>,
    ) {
        if matches!(disposition, StreamDisposition::Completed(_))
            && let Some(ack) = self.on_complete.take()
        {
            ack();
        }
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
                    cause,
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
        let cause = PrimaryFailureCause::from_safe_code(&failure);
        self.interrupt_with_cause(failure, cause);
    }

    fn interrupt_with_cause(&mut self, failure: SafeFailure, cause: Option<PrimaryFailureCause>) {
        let failure = correlate(failure, &self.metadata.call_id);
        let prefix = self.assembler.interrupted_parts();
        let native_effects = self
            .guard
            .as_ref()
            .expect("live guard")
            .evidence()
            .native_effects
            .clone();
        self.finish_with_cause(
            ModelStreamEvent::Interrupted(failure.clone()),
            StreamDisposition::Interrupted {
                failure,
                prefix,
                native_effects,
            },
            cause,
        );
    }

    fn completed(&mut self, reason: FinishReason, safe_detail: Option<String>) {
        let invalid_structured_output = self.assembler.invalid_structured_output();
        if invalid_structured_output && reason != FinishReason::Stop {
            return self.interrupt(protocol("invalid_structured_part"));
        }
        let parts = if reason.truncated() {
            self.assembler.interrupted_parts()
        } else {
            match self.assembler.take_complete_parts() {
                Ok(parts) => parts,
                Err(failure) => return self.interrupt(failure),
            }
        };
        self.finish(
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
                invalid_structured_output,
                safe_detail,
                usage: self.usage.usage().clone(),
            })),
        );
    }

    fn interrupt_and_stop(&mut self, failure: SafeFailure) -> Option<ModelStreamEvent> {
        self.interrupt(failure);
        None
    }

    fn apply(&mut self, event: ProviderEvent) -> Option<ModelStreamEvent> {
        if let Err(failure) = self.assembler.push(&event) {
            self.interrupt(failure);
            return None;
        }
        match event {
            ProviderEvent::PartStart { id, kind } => {
                if matches!(kind, PartKind::NativeCall { .. }) {
                    self.update_native_evidence(id);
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
                    self.update_native_evidence(id);
                }
                if let Some(PartValue::Private(bytes)) = &mut value {
                    *bytes = ReplayBytes::REDACTED;
                }
                Some(ModelStreamEvent::PartEnd { id, value })
            }
            ProviderEvent::Metadata {
                update,
                usage,
                native_effects,
            } => {
                let update = match self.observe_frame(update, usage.as_deref(), native_effects) {
                    Ok(update) => update,
                    Err(failure) => {
                        self.interrupt(failure);
                        return None;
                    }
                };
                Some(ModelStreamEvent::Metadata {
                    update,
                    usage,
                    native_effects: Vec::new(),
                })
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
            ProviderEvent::Interrupted(failure) => self.interrupt_and_stop(failure),
            ProviderEvent::InterruptedWithCause { failure, cause } => {
                self.interrupt_with_cause(failure, Some(cause));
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
                    served_id: evidence.served_id.clone(),
                    price_context: evidence.price_context.clone(),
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
        let id = match event {
            ProviderEvent::Metadata {
                update,
                usage,
                native_effects,
            } => {
                let _ = self.observe_frame(update, usage.as_deref(), native_effects);
                return;
            }
            ProviderEvent::Usage(update) => {
                let _ = self.observe_usage(update);
                return;
            }
            ProviderEvent::PartStart {
                id,
                kind: PartKind::NativeCall { .. } | PartKind::NativeResult { .. },
            } => id,
            ProviderEvent::PartEnd { id, .. } if self.assembler.is_native_part(id) => id,
            _ => return,
        };
        if self.assembler.push(&event).is_ok() {
            self.update_native_evidence(id);
        }
    }

    fn observe_frame(
        &mut self,
        update: ProviderMetadataUpdate,
        usage: Option<&UsageUpdate>,
        native_effects: Vec<NativeEffectEvidence>,
    ) -> Result<ProviderMetadataUpdate, SafeFailure> {
        self.guard
            .as_mut()
            .expect("live guard")
            .observe_native(native_effects);
        let update = self.observe_metadata(update);
        if let Some(usage) = usage {
            self.observe_usage(usage.clone())?;
        }
        Ok(update)
    }

    fn observe_metadata(&mut self, update: ProviderMetadataUpdate) -> ProviderMetadataUpdate {
        let update = sanitized_metadata(update);
        let guard = self.guard.as_mut().expect("live guard");
        guard.observe_metadata(
            update.served_id.clone(),
            update.provider_response_id.clone(),
            update.price_context.clone(),
        );
        self.metadata
            .served_id
            .clone_from(&guard.evidence().served_id);
        self.metadata
            .provider_response_id
            .clone_from(&guard.evidence().provider_response_id);
        self.metadata
            .price_context
            .clone_from(&guard.evidence().price_context);
        update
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

    fn update_native_evidence(&mut self, id: PartId) {
        self.guard
            .as_mut()
            .expect("live guard")
            .observe_native(self.assembler.native_effect_for(id).cloned());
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
