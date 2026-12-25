//! Ordered availability fallback and exact, single-pass request repair.

use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{ModelCallId, SafeFailure, UsageAccumulatorState};

use crate::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, DispatchEvidence, EstablishError,
    GenerationAdmission, GenerationAdmissionRequest, GenerationBinding, GenerationLimits,
    GenerationPath, Model, ModelFuture, ModelProfile, ModelStream, ModelStreamRequest,
    NewGenerationReason, PreparedModelRequest, Rejection, ReuseAuthorization,
    admission::admission_failure, interface::establishment, projection::projection_failure,
};

/// Host-owned reprojection from original, authorized input. Recheck disclosure, output and tools
/// for the selected profile and return fresh limits under current authority.
pub trait GenerationProjector: Send + Sync {
    /// # Errors
    /// Rejects a route or projection that cannot be authorized for this attempt.
    fn prepare(
        &self,
        original: &GenerationBinding,
        profile: &ModelProfile,
        reason: NewGenerationReason,
    ) -> Result<FreshPlan, SafeFailure>;
}

impl<F> GenerationProjector for F
where
    F: Fn(&GenerationBinding, &ModelProfile, NewGenerationReason) -> Result<FreshPlan, SafeFailure>
        + Send
        + Sync,
{
    fn prepare(
        &self,
        original: &GenerationBinding,
        profile: &ModelProfile,
        reason: NewGenerationReason,
    ) -> Result<FreshPlan, SafeFailure> {
        self(original, profile, reason)
    }
}

pub struct FreshPlan {
    pub prepared: PreparedModelRequest,
    pub binding: GenerationBinding,
    pub limits: GenerationLimits,
    pub authorize_reuse: Option<Box<ReuseAuthorization>>,
}

/// Preserves the primary profile and attempts only explicitly selected subsequent models.
pub struct ModelFallback(RecoveryPlan);

/// Applies at most one exact request change before a stream is exposed.
pub struct SelfHealingModel(RecoveryPlan);

impl ModelFallback {
    /// # Errors
    /// Rejects duplicate routes, including routes already present in a wrapped fallback.
    pub fn new(
        primary: Arc<dyn Model>,
        alternatives: impl IntoIterator<Item = Arc<dyn Model>>,
        projector: &Arc<dyn GenerationProjector>,
    ) -> Result<Self, SafeFailure> {
        let mut plan = RecoveryPlan::from_model(primary);
        for model in alternatives {
            let mut next = RecoveryPlan::from_model(model);
            next.routes[0].fallback = Some(projector.clone());
            for route in next.routes {
                if plan
                    .routes
                    .iter()
                    .any(|prior| prior.model.profile().route == route.model.profile().route)
                {
                    return Err(projection_failure("duplicate_model_fallback_route"));
                }
                plan.routes.push(route);
            }
        }
        Ok(Self(plan))
    }
}

impl SelfHealingModel {
    #[must_use]
    pub fn new(model: Arc<dyn Model>, projector: &Arc<dyn GenerationProjector>) -> Self {
        let mut plan = RecoveryPlan::from_model(model);
        for route in &mut plan.routes {
            route.repair.get_or_insert_with(|| projector.clone());
        }
        Self(plan)
    }
}

macro_rules! impl_wrapper {
    ($model:ident) => {
        impl Model for $model {
            fn profile(&self) -> &ModelProfile {
                self.0.routes[0].model.profile()
            }
            fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
                self.0
                    .routes
                    .iter()
                    .filter_map(|route| route.model.private_network_access())
                    .max()
            }
            fn recovery_plan(&self) -> Option<&RecoveryPlan> {
                Some(&self.0)
            }
            fn stream<'a>(
                &'a self,
                request: ModelStreamRequest,
                admission: &'a dyn GenerationAdmission,
                cancel: CancellationToken,
            ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
                Box::pin(self.0.drive(request, admission, cancel))
            }
        }
    };
}
impl_wrapper!(ModelFallback);
impl_wrapper!(SelfHealingModel);

#[doc(hidden)]
#[derive(Clone)]
pub struct RecoveryPlan {
    routes: Vec<Route>,
}

#[derive(Clone)]
struct Route {
    model: Arc<dyn Model>,
    fallback: Option<Arc<dyn GenerationProjector>>,
    repair: Option<Arc<dyn GenerationProjector>>,
}

impl RecoveryPlan {
    fn from_model(model: Arc<dyn Model>) -> Self {
        model.recovery_plan().cloned().unwrap_or_else(|| Self {
            routes: vec![Route {
                model,
                fallback: None,
                repair: None,
            }],
        })
    }

    async fn drive(
        &self,
        mut request: ModelStreamRequest,
        admission: &dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> Result<ModelStream, EstablishError> {
        if !matches!(request.path, GenerationPath::NewGeneration(_)) {
            return self.routes[0]
                .model
                .stream(request, admission, cancel)
                .await;
        }
        let original = request.binding.clone();
        let mut route = 0;
        let mut repaired = false;
        let mut old_calls = BTreeSet::new();
        loop {
            let current = &self.routes[route];
            let prepared = request.prepared.clone();
            let fresh_admission = FreshAdmission {
                admission,
                old_calls: &old_calls,
                cancel: &cancel,
            };
            let mut error = match current
                .model
                .stream(request, &fresh_admission, cancel.clone())
                .await
            {
                Ok(stream) => return Ok(stream),
                Err(error) => error,
            };
            let Some(rejection) = eligible(&error, &cancel) else {
                return Err(error);
            };
            let Some(evidence) = error.evidence.as_ref() else {
                return Err(error);
            };
            old_calls.insert(evidence.call_id.clone());
            let (reason, projector, replacement) = if rejection == Rejection::Availability {
                let Some(next) = self.routes.get(route + 1) else {
                    return Err(error);
                };
                let Some(projector) = next.fallback.as_ref() else {
                    return Err(error);
                };
                route += 1;
                (NewGenerationReason::Fallback, projector, None)
            } else {
                if repaired {
                    return Err(error);
                }
                let Some(projector) = current.repair.as_ref() else {
                    return Err(error);
                };
                let Some(replacement) = current
                    .model
                    .repair_projection(&prepared, rejection)
                    .filter(|next| next != &prepared)
                else {
                    return Err(error);
                };
                let reason = if matches!(rejection, Rejection::InputCount { .. }) {
                    NewGenerationReason::Trim
                } else {
                    NewGenerationReason::ExactRepair
                };
                repaired = true;
                (reason, projector, Some(replacement))
            };
            error.release_reuse(&cancel).await;
            if error.cleanup_failure.is_some() || cancel.is_cancelled() {
                return Err(error);
            }
            let profile = self.routes[route].model.profile();
            let plan = match projector.prepare(&original, profile, reason) {
                Ok(plan) => plan,
                Err(_) if replacement.is_some() => return Err(error),
                Err(failure) => return Err(establishment(failure)),
            };
            if !valid_plan(&original, profile, &prepared, &plan) {
                return Err(establishment(projection_failure(
                    "invalid_recovery_projection",
                )));
            }
            let next = match replacement {
                Some(value) if plan.prepared == prepared => value,
                Some(_) => return Err(error),
                None => plan.prepared,
            };
            request = ModelStreamRequest {
                prepared: next,
                binding: plan.binding,
                limits: plan.limits,
                authorize_reuse: plan.authorize_reuse,
                path: GenerationPath::NewGeneration(reason),
            };
        }
    }
}

fn eligible(error: &EstablishError, cancel: &CancellationToken) -> Option<Rejection> {
    let evidence = error.evidence.as_ref()?;
    if cancel.is_cancelled()
        || error.cleanup_failure.is_some()
        || evidence.dispatch != DispatchEvidence::NotDispatched
        || evidence.usage.last_position.is_some()
        || evidence.usage != UsageAccumulatorState::default()
        || !evidence.native_effects.is_empty()
        || evidence.provider_response_id.is_some()
    {
        return None;
    }
    error.rejection
}

fn valid_plan(
    original: &GenerationBinding,
    profile: &ModelProfile,
    prepared: &PreparedModelRequest,
    plan: &FreshPlan,
) -> bool {
    plan.binding.run == original.run
        && plan.binding.attempt == original.attempt
        && plan.binding.response == original.response
        && plan.binding.contribution.usage_id == original.contribution.usage_id
        && plan.binding.route == profile.route
        && plan.prepared.profile().route == profile.route
        && plan.prepared.history().scope == prepared.history().scope
        && plan.prepared.requested_id() == prepared.requested_id()
        && prepared
            .settings()
            .transport
            .is_none_or(|transport| plan.prepared.settings().transport == Some(transport))
}

struct FreshAdmission<'a> {
    admission: &'a dyn GenerationAdmission,
    old_calls: &'a BTreeSet<ModelCallId>,
    cancel: &'a CancellationToken,
}

impl GenerationAdmission for FreshAdmission<'_> {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let permit = self.admission.admit(request).await?;
            if self.old_calls.contains(permit.call_id()) {
                permit
                    .into_guard()
                    .finish(BudgetDisposition::ReleaseUnused, self.cancel)
                    .await?;
                return Err(admission_failure("duplicate_model_call_id"));
            }
            Ok(permit)
        })
    }
}
