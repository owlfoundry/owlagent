use std::sync::Arc;

use owlagent_core::{CostCatalog, CostCatalogSource, ModelCostInput, ModelCostQuote};

use crate::capability::{Capability, CapabilityId};

/// Reserved identity for the built-in cost contribution.
pub const MODEL_COST_CAPABILITY_ID: &str = "owlagent.model_cost";

pub type CostEvaluator = dyn Fn(&ModelCostInput) -> ModelCostQuote + Send + Sync;

/// The valuation policy for a definition. Unconfigured definitions use `Disabled`.
#[derive(Clone)]
pub enum ModelCostPolicy {
    Catalog(Arc<dyn CostCatalog>),
    /// Read the latest snapshot once at root Run admission.
    Live(Arc<dyn CostCatalogSource>),
    Custom(Arc<CostEvaluator>),
    VersionedCustom {
        revision: String,
        evaluate: Arc<CostEvaluator>,
    },
    Disabled,
}

impl<C: CostCatalog + 'static> From<Arc<C>> for ModelCostPolicy {
    fn from(catalog: Arc<C>) -> Self {
        Self::Catalog(catalog)
    }
}

impl From<Arc<dyn CostCatalog>> for ModelCostPolicy {
    fn from(catalog: Arc<dyn CostCatalog>) -> Self {
        Self::Catalog(catalog)
    }
}

impl From<Arc<dyn CostCatalogSource>> for ModelCostPolicy {
    fn from(source: Arc<dyn CostCatalogSource>) -> Self {
        Self::Live(source)
    }
}

impl std::fmt::Debug for ModelCostPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Catalog(catalog) => f.debug_tuple("Catalog").field(&catalog.revision()).finish(),
            Self::Live(source) => f.debug_tuple("Live").field(source).finish(),
            Self::Custom(_) | Self::VersionedCustom { .. } => f.write_str("Custom"),
            Self::Disabled => f.write_str("Disabled"),
        }
    }
}

impl ModelCostPolicy {
    pub(crate) fn freeze(&self) -> Self {
        match self {
            Self::Live(source) => Self::Catalog(source.current_catalog()),
            policy => policy.clone(),
        }
    }

    pub(crate) fn checkpoint_basis(&self) -> Option<crate::usage::PricingBasis> {
        use crate::usage::PricingBasis;
        match self {
            Self::Catalog(catalog) => Some(PricingBasis::Catalog(catalog.revision().into())),
            Self::VersionedCustom { revision, .. } if !revision.is_empty() => {
                Some(PricingBasis::Custom(revision.clone()))
            }
            Self::Disabled => Some(PricingBasis::Disabled),
            _ => None,
        }
    }

    #[must_use]
    pub fn evaluate(&self, input: &ModelCostInput) -> ModelCostQuote {
        match self {
            Self::Catalog(catalog) => catalog.evaluate(input),
            Self::Live(source) => source.current_catalog().evaluate(input),
            Self::Custom(evaluate) | Self::VersionedCustom { evaluate, .. } => evaluate(input),
            Self::Disabled => ModelCostQuote::Disabled,
        }
    }
}

/// Declares the same reserved policy as `AgentBuilder::cost_policy`.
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
    pub fn new(catalog: Arc<dyn CostCatalog>) -> Self {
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
