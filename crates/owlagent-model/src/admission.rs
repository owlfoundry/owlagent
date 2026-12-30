use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use owlagent_core::{
    ContributionKey, ErrorKind, ModelAttemptId, ModelCallId, PriceContext, ResponseId, RetryHint,
    RunId, SafeFailure, UsageAccumulator, UsageAccumulatorState, UsageId,
};
use serde::{Deserialize, Serialize};

use crate::{
    CancellationToken, ModelFuture, ModelRoute, NativeEffectEvidence, PreparedModelRequest,
    ProviderSuspension, failure,
};

/// Allocates and authorizes a new generation under current Host policy. The Host owns durable
/// identity allocation, cross-request capacity and the callback deadline. If admission is
/// dropped before returning a permit, the Host retains any hold it has already started.
pub trait GenerationAdmission: Send + Sync {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NewGenerationReason {
    Primary,
    OutputRetry,
    Recovery,
    Fallback,
    ExactRepair,
    Trim,
    Review,
    Media,
    Compaction,
    Prediction,
    Realtime,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GenerationBinding {
    pub run: RunId,
    pub attempt: ModelAttemptId,
    pub response: ResponseId,
    pub route: ModelRoute,
    pub contribution: ContributionKey,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GenerationLimits {
    pub usage_exhausted: bool,
    pub capacity_exhausted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GenerationAdmissionRequest {
    pub binding: GenerationBinding,
    pub requested_model_id: String,
    pub reason: NewGenerationReason,
    pub limits: GenerationLimits,
}

#[derive(Debug)]
pub enum GenerationPath {
    NewGeneration(NewGenerationReason),
    ReuseVerifiedPreDispatch(PreDispatchReuseProof),
    ProviderContinuation(ContinuationRebindProof),
}

/// Reports disposition to the Host. Implementations own their callback deadline. Failed or
/// abandoned finalization is reconciled by call ID.
pub trait RequestBudget: Send {
    fn finish(
        &mut self,
        disposition: BudgetDisposition,
    ) -> ModelFuture<'_, Result<(), SafeFailure>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchEvidence {
    NotDispatched,
    Possible,
    Dispatched,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationEvidence {
    pub call_id: ModelCallId,
    pub binding: GenerationBinding,
    pub dispatch: DispatchEvidence,
    pub usage: UsageAccumulatorState,
    pub provider_response_id: Option<String>,
    pub served_id: Option<String>,
    #[serde(default, skip_serializing_if = "PriceContext::is_empty")]
    pub price_context: PriceContext,
    pub native_effects: Vec<NativeEffectEvidence>,
}

impl GenerationEvidence {
    #[must_use]
    pub fn service_tier(&self) -> Option<&str> {
        self.price_context.service_tier()
    }

    /// Possible dispatch is already an accounting obligation, regardless of measured tokens.
    #[must_use]
    pub const fn request_count(&self) -> u8 {
        match self.dispatch {
            DispatchEvidence::NotDispatched => 0,
            DispatchEvidence::Possible | DispatchEvidence::Dispatched => 1,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BudgetDisposition {
    ReleaseUnused,
    Settle(GenerationEvidence),
    PreserveSuspended,
    Reconcile(GenerationEvidence),
}

/// Synchronous handoff to the Host when the owner is dropped or `finish` does not acknowledge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingGeneration {
    pub evidence: GenerationEvidence,
    pub disposition: BudgetDisposition,
}

/// A Host-issued, single-owner generation permit. The handoff hook must not block or do I/O.
///
/// ```compile_fail
/// use owlagent_model::AdmittedGeneration;
/// fn duplicate(permit: &AdmittedGeneration) -> AdmittedGeneration {
///     (*permit).clone()
/// }
/// ```
pub struct AdmittedGeneration(AdmissionGuard);

impl fmt::Debug for AdmittedGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AdmittedGeneration {
    #[must_use]
    pub fn new(
        binding: GenerationBinding,
        call_id: ModelCallId,
        budget: Option<Box<dyn RequestBudget>>,
        abandon: impl FnOnce(PendingGeneration) + Send + 'static,
    ) -> Self {
        Self(AdmissionGuard {
            obligation: Box::new(Obligation {
                evidence: GenerationEvidence {
                    call_id,
                    binding,
                    dispatch: DispatchEvidence::NotDispatched,
                    usage: UsageAccumulatorState::default(),
                    provider_response_id: None,
                    served_id: None,
                    price_context: PriceContext::default(),
                    native_effects: Vec::new(),
                },
                budget,
                abandon: Some(Box::new(abandon)),
                state: GuardState::Pending,
                dispatch_marker: None,
            }),
        })
    }

    #[must_use]
    pub fn call_id(&self) -> &ModelCallId {
        &self.0.evidence().call_id
    }
    #[must_use]
    pub fn binding(&self) -> &GenerationBinding {
        &self.0.evidence().binding
    }
    pub(crate) fn into_guard(self) -> AdmissionGuard {
        self.0
    }
}

/// Created only by the establishment path after the adapter proves the provider never started.
/// Reuse requires a current authority check from the Host and the exact original binding.
pub struct PreDispatchReuseProof {
    guard: AdmissionGuard,
    prepared: PreparedModelRequest,
}

impl fmt::Debug for PreDispatchReuseProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreDispatchReuseProof")
            .field("guard", &self.guard)
            .finish_non_exhaustive()
    }
}

impl PreDispatchReuseProof {
    pub(crate) const fn new(guard: AdmissionGuard, prepared: PreparedModelRequest) -> Self {
        Self { guard, prepared }
    }

    pub(crate) fn allows(
        &self,
        binding: &GenerationBinding,
        prepared: &PreparedModelRequest,
    ) -> bool {
        &self.guard.evidence().binding == binding && &self.prepared == prepared
    }

    pub(crate) fn into_guard(self) -> AdmissionGuard {
        self.guard
    }
}

/// Host-attested usage writer transfer. Issuing this value requires fencing the actual prior
/// writer in the Host's ownership domain; the model crate checks the bound identities.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UsageWriterFence {
    prior: RunId,
    next: RunId,
    usage_id: UsageId,
}

impl UsageWriterFence {
    #[must_use]
    pub const fn verified_by_host(prior: RunId, next: RunId, usage_id: UsageId) -> Self {
        Self {
            prior,
            next,
            usage_id,
        }
    }
}

/// Carries a verified detached continuation and a live, reattached original obligation.
#[derive(Debug)]
pub struct ContinuationRebindProof {
    guard: AdmissionGuard,
    suspension: Box<ProviderSuspension>,
}

impl ContinuationRebindProof {
    /// Verifies the exact continuation and writer transfer against the reattached original hold.
    /// The Host must deliver the original obligation, not authorize a new generation here.
    ///
    /// # Errors
    /// Returns `usage_resume_required` for incompatible route, predecessor, writer or usage evidence.
    pub fn verify(
        suspension: Box<ProviderSuspension>,
        permit: AdmittedGeneration,
        fence: &UsageWriterFence,
        predecessor: &str,
        resume_usage: bool,
    ) -> Result<Self, SafeFailure> {
        let mut guard = permit.into_guard();
        // The Host reattached an outstanding obligation, even if its identity does not match.
        guard.dispatch_possible();
        if &guard.evidence().call_id != suspension.call_id()
            || &guard.evidence().binding.contribution != suspension.contribution()
        {
            return Err(admission_failure("usage_resume_required"));
        }
        // Attach the snapshot's observations only after identifying the original obligation.
        guard.dispatched();
        guard.observe(
            suspension.usage().clone(),
            suspension.native_effects.clone(),
            suspension.provider_response_id.clone(),
        );
        guard.observe_metadata(
            suspension.served_id.clone(),
            suspension.provider_response_id.clone(),
            suspension.price_context.clone(),
        );
        let binding = &guard.evidence().binding;
        if !resume_usage
            || &fence.prior != suspension.run()
            || fence.next != binding.run
            || fence.prior == fence.next
            || &binding.attempt == suspension.attempt()
            || fence.usage_id != suspension.contribution().usage_id
            || predecessor.is_empty()
            || predecessor != suspension.requirements().predecessor
            || !binding.route.origin.is_compatible_with(suspension.origin())
            || binding.route != suspension.binding.route
            || &binding.response != suspension.assembler().response_id()
            || UsageAccumulator::from_state(suspension.usage().clone()).is_err()
        {
            return Err(admission_failure("usage_resume_required"));
        }
        Ok(Self { guard, suspension })
    }

    pub(crate) fn into_parts(self) -> (AdmissionGuard, Box<ProviderSuspension>) {
        (self.guard, self.suspension)
    }
}

/// Branches of the obligation lifecycle, owned in one place for `Drop` and regular cleanup.
#[derive(Debug)]
enum GuardState {
    Pending,
    DispatchPossible,
    Finalizing(Box<BudgetDisposition>),
    Settled,
    PendingHandoff,
}

struct Obligation {
    evidence: GenerationEvidence,
    budget: Option<Box<dyn RequestBudget>>,
    abandon: Option<Box<dyn FnOnce(PendingGeneration) + Send>>,
    state: GuardState,
    dispatch_marker: Option<Arc<AtomicBool>>,
}

pub struct AdmissionGuard {
    obligation: Box<Obligation>,
}

impl fmt::Debug for AdmissionGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmissionGuard")
            .field("evidence", self.evidence())
            .field("state", &self.obligation.state)
            .finish_non_exhaustive()
    }
}

impl AdmissionGuard {
    #[must_use]
    pub fn evidence(&self) -> &GenerationEvidence {
        &self.obligation.evidence
    }

    pub(crate) fn arm_dispatch_marker(&mut self) -> Arc<AtomicBool> {
        let marker = Arc::new(AtomicBool::new(false));
        self.obligation.dispatch_marker = Some(marker.clone());
        marker
    }

    pub(crate) fn synchronize_dispatch(&mut self) {
        if self
            .obligation
            .dispatch_marker
            .take()
            .is_some_and(|marker| marker.load(Ordering::Relaxed))
        {
            self.dispatch_possible();
        }
    }

    pub(crate) fn observe_metadata(
        &mut self,
        served_id: Option<String>,
        response_id: Option<String>,
        price_context: PriceContext,
    ) {
        let evidence = &mut self.obligation.evidence;
        if served_id.is_some() {
            evidence.served_id = served_id;
        }
        if response_id.is_some() {
            evidence.provider_response_id = response_id;
        }
        evidence.price_context.merge_observed(price_context);
    }

    pub(crate) fn dispatch_possible(&mut self) {
        self.obligation.state = GuardState::DispatchPossible;
        if self.evidence().dispatch == DispatchEvidence::NotDispatched {
            self.obligation.evidence.dispatch = DispatchEvidence::Possible;
        }
    }

    pub(crate) fn dispatched(&mut self) {
        self.dispatch_possible();
        self.obligation.evidence.dispatch = DispatchEvidence::Dispatched;
    }

    pub(crate) fn proved_not_dispatched(&mut self) {
        if self.evidence().dispatch == DispatchEvidence::Possible {
            self.obligation.evidence.dispatch = DispatchEvidence::NotDispatched;
            self.obligation.state = GuardState::Pending;
        }
    }

    pub(crate) fn observe(
        &mut self,
        usage: UsageAccumulatorState,
        native_effects: Vec<NativeEffectEvidence>,
        provider_response_id: Option<String>,
    ) {
        self.obligation.evidence.usage = usage;
        self.observe_native(native_effects);
        self.obligation.evidence.provider_response_id = provider_response_id;
    }

    pub(crate) fn observe_usage(&mut self, usage: UsageAccumulatorState) {
        self.obligation.evidence.usage = usage;
    }

    pub(crate) fn observe_native(
        &mut self,
        effects: impl IntoIterator<Item = NativeEffectEvidence>,
    ) {
        let known = &mut self.obligation.evidence.native_effects;
        for effect in effects {
            match known.binary_search_by(|prior| prior.key.cmp(&effect.key)) {
                Ok(index) => known[index].result_observed |= effect.result_observed,
                Err(index) => known.insert(index, effect),
            }
        }
    }

    pub(crate) fn unresolved_disposition(&self) -> BudgetDisposition {
        if self.evidence().dispatch == DispatchEvidence::NotDispatched {
            BudgetDisposition::ReleaseUnused
        } else {
            BudgetDisposition::Reconcile(self.evidence().clone())
        }
    }

    pub(crate) async fn finish(
        mut self,
        disposition: BudgetDisposition,
        cancel: &CancellationToken,
    ) -> Result<(), SafeFailure> {
        debug_assert!(
            !matches!(disposition, BudgetDisposition::ReleaseUnused)
                || self.evidence().dispatch == DispatchEvidence::NotDispatched
        );
        self.obligation.state = GuardState::Finalizing(Box::new(disposition.clone()));
        let result = match &mut self.obligation.budget {
            Some(budget) => tokio::select! {
                biased;
                result = budget.finish(disposition) => result,
                () = cancel.cancelled() => Err(failure(ErrorKind::CapabilityOrLifecycle, "budget_disposition_pending", "The Host must reconcile the pending budget disposition.")),
            },
            None => Ok(()),
        };
        if result.is_ok() {
            self.obligation.state = GuardState::Settled;
        }
        result
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        self.synchronize_dispatch();
        let disposition =
            match std::mem::replace(&mut self.obligation.state, GuardState::PendingHandoff) {
                GuardState::Settled | GuardState::PendingHandoff => return,
                GuardState::Finalizing(disposition) => *disposition,
                GuardState::Pending | GuardState::DispatchPossible => self.unresolved_disposition(),
            };
        if let Some(abandon) = self.obligation.abandon.take() {
            abandon(PendingGeneration {
                evidence: self.obligation.evidence.clone(),
                disposition,
            });
        }
    }
}

pub(crate) fn admission_failure(code: &str) -> SafeFailure {
    let mut failure = failure(
        ErrorKind::OutputOrLimit,
        code,
        "Generation admission could not authorize this request.",
    );
    if code == "usage_limit_exceeded" {
        failure.retry_hint = Some(RetryHint::DependencyChange);
    }
    failure
}
