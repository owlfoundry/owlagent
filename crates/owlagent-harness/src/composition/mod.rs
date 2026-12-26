//! Immutable Agent definitions and their output and cost contracts.

mod cost;
mod definition;
mod order;
mod output;

pub use owlagent_core::{CostCatalog, CostCatalogSource};

pub use cost::{
    CatalogModelCostCapability, CostEvaluator, MODEL_COST_CAPABILITY_ID, ModelCostCapability,
    ModelCostPolicy, NoModelCostCapability,
};
pub use definition::{Agent, AgentDefinition, BuildError, HarnessBuilder};
pub use output::{AcceptedOutput, JsonProjection, OutputCandidate, OutputContract, OutputSchema};

pub(crate) use definition::DependencyValue;
