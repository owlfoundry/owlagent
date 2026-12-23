use std::sync::Arc;

use owlagent_core::{ModelCostInput, ModelCostQuote, PricingCatalog, evaluate_cost};

use crate::capability::{Capability, CapabilityId};

/// Reserved identity for the built-in cost contribution.
pub const MODEL_COST_CAPABILITY_ID: &str = "owlagent.model_cost";

pub type CostEvaluator = dyn Fn(&ModelCostInput) -> ModelCostQuote + Send + Sync;

/// Exactly one valuation policy per definition, including an explicit opt-out.
#[derive(Clone)]
pub enum ModelCostPolicy {
    Catalog(Arc<PricingCatalog>),
    Custom(Arc<CostEvaluator>),
    Disabled,
}

impl std::fmt::Debug for ModelCostPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Catalog(catalog) => f.debug_tuple("Catalog").field(&catalog.revision()).finish(),
            Self::Custom(_) => f.write_str("Custom"),
            Self::Disabled => f.write_str("Disabled"),
        }
    }
}

impl ModelCostPolicy {
    #[must_use]
    pub fn evaluate(&self, input: &ModelCostInput) -> ModelCostQuote {
        match self {
            Self::Catalog(catalog) => evaluate_cost(catalog, input),
            Self::Custom(evaluate) => evaluate(input),
            Self::Disabled => ModelCostQuote::Disabled,
        }
    }
}

/// Declares the same reserved policy as `HarnessBuilder::cost_policy`.
pub struct ModelCostCapability {
    id: CapabilityId,
    policy: ModelCostPolicy,
}

impl ModelCostCapability {
    #[must_use]
    pub fn new(policy: ModelCostPolicy) -> Self {
        Self {
            id: CapabilityId::new(MODEL_COST_CAPABILITY_ID),
            policy,
        }
    }
}

impl Capability for ModelCostCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn model_cost_policy(&self) -> Option<ModelCostPolicy> {
        Some(self.policy.clone())
    }
}

/// Reserve the cost slot with a pinned pricing catalog.
pub struct CatalogModelCostCapability(ModelCostCapability);

impl CatalogModelCostCapability {
    #[must_use]
    pub fn new(catalog: Arc<PricingCatalog>) -> Self {
        Self(ModelCostCapability::new(ModelCostPolicy::Catalog(catalog)))
    }
}

/// Reserve the cost slot with explicit valuation opt-out.
pub struct NoModelCostCapability(ModelCostCapability);

impl Default for NoModelCostCapability {
    fn default() -> Self {
        Self::new()
    }
}

impl NoModelCostCapability {
    #[must_use]
    pub fn new() -> Self {
        Self(ModelCostCapability::new(ModelCostPolicy::Disabled))
    }
}

macro_rules! delegate_cost_slot {
    ($($capability:ty),+) => {$(
        impl Capability for $capability {
            fn id(&self) -> &CapabilityId { self.0.id() }
            fn model_cost_policy(&self) -> Option<ModelCostPolicy> { self.0.model_cost_policy() }
        }
    )+};
}

delegate_cost_slot!(CatalogModelCostCapability, NoModelCostCapability);
