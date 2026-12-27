//! Side-effect-free proposals for Host-directed generation recovery.

use owlagent_core::UsageAccumulatorState;

use crate::{
    DispatchEvidence, EstablishError, Model, ModelRoute, NewGenerationReason, PreparedModelRequest,
    Rejection,
};

/// A proposal does not authorize a dispatch. The driver owns re-projection, current
/// authority, cancellation, recovery bounds, fresh request identity and admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoveryProposal {
    Repair {
        reason: NewGenerationReason,
        projection: Box<PreparedModelRequest>,
    },
    Fallback {
        route: Box<ModelRoute>,
    },
}

pub trait RecoveryPolicy: Send + Sync {
    fn propose(
        &self,
        model: &dyn Model,
        projection: &PreparedModelRequest,
        failure: &EstablishError,
        allowed_routes: &[ModelRoute],
    ) -> Option<RecoveryProposal>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SelfHealingPolicy;

impl RecoveryPolicy for SelfHealingPolicy {
    fn propose(
        &self,
        model: &dyn Model,
        projection: &PreparedModelRequest,
        failure: &EstablishError,
        allowed_routes: &[ModelRoute],
    ) -> Option<RecoveryProposal> {
        let rejection = eligible(model, projection, failure)?;
        if rejection == Rejection::Availability || !allowed_routes.contains(&model.profile().route)
        {
            return None;
        }
        let repaired = model
            .repair_projection(projection, rejection)
            .filter(|next| next.profile().route == model.profile().route && next != projection)?;
        Some(RecoveryProposal::Repair {
            reason: if matches!(rejection, Rejection::InputCount { .. }) {
                NewGenerationReason::Trim
            } else {
                NewGenerationReason::ExactRepair
            },
            projection: Box::new(repaired),
        })
    }
}

/// Selects the next authorized route in driver order; the driver excludes exhausted routes.
#[derive(Clone, Copy, Debug, Default)]
pub struct FallbackPolicy;

impl RecoveryPolicy for FallbackPolicy {
    fn propose(
        &self,
        model: &dyn Model,
        projection: &PreparedModelRequest,
        failure: &EstablishError,
        allowed_routes: &[ModelRoute],
    ) -> Option<RecoveryProposal> {
        if eligible(model, projection, failure)? != Rejection::Availability {
            return None;
        }
        let route = allowed_routes
            .iter()
            .find(|route| **route != model.profile().route)?;
        Some(RecoveryProposal::Fallback {
            route: Box::new(route.clone()),
        })
    }
}

fn eligible(
    model: &dyn Model,
    projection: &PreparedModelRequest,
    error: &EstablishError,
) -> Option<Rejection> {
    let evidence = error.evidence.as_ref()?;
    if evidence.binding.route != model.profile().route
        || evidence.binding.route != projection.profile().route
        || error.cleanup_failure.is_some()
        || error.reuse.is_some()
        || evidence.dispatch != DispatchEvidence::NotDispatched
        || evidence.usage != UsageAccumulatorState::default()
        || !evidence.native_effects.is_empty()
        || evidence.provider_response_id.is_some()
    {
        return None;
    }
    error.rejection
}
