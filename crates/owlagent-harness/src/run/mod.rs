//! Per-Run effective settings, live bindings, and owner-scoped contexts.

mod bindings;
mod configuration;
mod context;
mod lifecycle;

pub use bindings::{ModelBinding, RunAuthority, RunBindings, RunIdentity, RunUse};
pub use configuration::{
    BudgetLimits, BudgetUsage, EgressPolicy, HostConfiguration, ModelRequirements,
    RunConfiguration, RunLimits, RunMode, RunOverrides,
};
pub use context::{AgentContext, BindContext};
pub use lifecycle::{CleanupIssue, RunDisposition, RunOutcome};

pub(crate) use configuration::valid_selector;
pub(crate) use lifecycle::{BoundRun, EnteredRun};

pub(crate) use bindings::GenerationGate;
