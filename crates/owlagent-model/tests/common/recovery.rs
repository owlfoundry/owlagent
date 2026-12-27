//! Fixture-owned dispatch sequences invoking the production proposal policies.
#![allow(dead_code)]

use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::{
    CancellationToken, EstablishError, FallbackPolicy, GenerationAdmission, GenerationBinding,
    GenerationLimits, GenerationPath, Model, ModelFuture, ModelProfile, ModelStream,
    ModelStreamRequest, NewGenerationReason, PreparedModelRequest, RecoveryPolicy,
    RecoveryProposal, ReuseAuthorization, SelfHealingPolicy,
};
use std::sync::Arc;

fn projection_failure(code: &str) -> SafeFailure {
    SafeFailure::new(ErrorKind::InputOrBinding, code, "Fixture projection failed")
}

fn establishment(failure: SafeFailure) -> EstablishError {
    EstablishError {
        cause: None,
        failure: Box::new(failure),
        evidence: None,
        cleanup_failure: None,
        reuse: None,
        rejection: None,
    }
}

/// Rebuild a wire fixture with the projection and binding that it authorizes.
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
pub struct FallbackScenario(RecoveryPlan);

/// Applies at most one exact request change before a stream is exposed.
pub struct RepairScenario(RecoveryPlan);

impl FallbackScenario {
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

impl RepairScenario {
    pub fn with_fallback(
        model: FallbackScenario,
        projector: &Arc<dyn GenerationProjector>,
    ) -> Self {
        Self::attach(model.0, projector)
    }

    fn attach(mut plan: RecoveryPlan, projector: &Arc<dyn GenerationProjector>) -> Self {
        for route in &mut plan.routes {
            route.repair.get_or_insert_with(|| projector.clone());
        }
        Self(plan)
    }
    #[must_use]
    pub fn new(model: Arc<dyn Model>, projector: &Arc<dyn GenerationProjector>) -> Self {
        Self::attach(RecoveryPlan::from_model(model), projector)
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
impl_wrapper!(FallbackScenario);
impl_wrapper!(RepairScenario);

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
        Self {
            routes: vec![Route {
                model,
                fallback: None,
                repair: None,
            }],
        }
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
        loop {
            let current = &self.routes[route];
            let prepared = request.prepared.clone();
            let error = match current
                .model
                .stream(request, admission, cancel.clone())
                .await
            {
                Ok(stream) => return Ok(stream),
                Err(error) => error,
            };
            if cancel.is_cancelled() {
                return Err(error);
            }
            let allowed = self.routes[route..]
                .iter()
                .map(|entry| entry.model.profile().route.clone())
                .collect::<Vec<_>>();
            let proposal = FallbackPolicy
                .propose(current.model.as_ref(), &prepared, &error, &allowed)
                .or_else(|| {
                    (!repaired && current.repair.is_some())
                        .then(|| {
                            SelfHealingPolicy.propose(
                                current.model.as_ref(),
                                &prepared,
                                &error,
                                &allowed,
                            )
                        })
                        .flatten()
                });
            let (reason, projector, replacement) = match proposal {
                Some(RecoveryProposal::Fallback { route: next }) => {
                    route += 1;
                    let Some(entry) = self
                        .routes
                        .get(route)
                        .filter(|entry| entry.model.profile().route == *next)
                    else {
                        return Err(error);
                    };
                    let Some(projector) = &entry.fallback else {
                        return Err(error);
                    };
                    (NewGenerationReason::Fallback, projector, None)
                }
                Some(RecoveryProposal::Repair { reason, projection }) => {
                    repaired = true;
                    (
                        reason,
                        current.repair.as_ref().expect("configured policy"),
                        Some(*projection),
                    )
                }
                None => return Err(error),
            };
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
