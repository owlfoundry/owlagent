//! Per-Run effective settings, live bindings, and owner-scoped contexts.

mod batch;
pub(crate) mod bindings;
mod boundary;
#[cfg(feature = "browser")]
mod browser_effect;
#[cfg(feature = "codeact")]
pub(crate) mod codeact;
pub(crate) mod compaction;
pub(crate) mod configuration;
mod context;
mod deferred;
mod driver;
mod event;
pub(crate) mod execution;
mod generation;
mod lifecycle;
mod media;
mod memory;
mod output;
mod pipeline;
pub(crate) mod projection;
#[cfg(feature = "realtime")]
pub(crate) mod realtime;
pub(crate) mod recovery;
mod skills;
mod step;
mod stream;

pub use compaction::CompactionBinding;
pub use event::{
    BrowserHumanControlPhase, EventHeader, HarnessObservation, HarnessRunEvent, HarnessRunResult,
    HarnessRunResultEvent, MemoryDelivery, MemoryStatus, ModelPartKey, PatchStatus, PublicCall,
    PublicCallRoute, PublicPartKind, PublicReply, PublicResultPart, RunInput,
};
pub use projection::{
    CaptureRequestContext, ContextBudget, ContextContribution, ContextData, ContextRetention,
    EstimateRequestTokens, InstructionBlock, InstructionPlacement, RequestContext,
};
pub use recovery::{
    ModelContinuation, ModelContinuationFactory, ModelRecoveryContext, ModelRecoveryPolicy,
    ModelRecoveryReason, VerifyModelRecovery,
};
pub use skills::{
    EnvironmentSkillSource, SkillContent, SkillLimits, SkillMetadata, SkillRef, SkillRevision,
    SkillSelection, SkillSource,
};
pub use step::{AttemptFacts, ModelRequestFacts, ModelResponseFacts, StepFacts};
pub use stream::{HarnessRunStream, StreamTruncated};

pub use bindings::{ModelBinding, RunAuthority, RunBindings, RunIdentity, RunUse};
pub use configuration::{
    BudgetLimits, BudgetUsage, CheckpointBlobs, EgressPolicy, HostConfiguration, ModelRequirements,
    RunConfiguration, RunLimits, RunMode, RunOverrides,
};
pub use context::{AgentContext, BindContext};
pub use lifecycle::{CleanupIssue, RunDisposition, RunOutcome};

pub(crate) use configuration::valid_selector;
pub(crate) use lifecycle::{BindPlan, BoundRun, EnteredRun};

pub(crate) use stream::{RunStart, start, typed};
