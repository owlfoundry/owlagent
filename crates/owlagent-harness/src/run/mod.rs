//! Per-Run effective settings, live bindings, and owner-scoped contexts.

mod batch;
pub(crate) mod bindings;
mod boundary;
#[cfg(feature = "browser")]
mod browser_effect;
mod builder;
#[cfg(feature = "codeact")]
pub(crate) mod codeact;
pub(crate) mod compaction;
pub(crate) mod configuration;
mod context;
pub(crate) mod context_recovery;
mod deferred;
mod driver;
mod embedded;
mod event;
pub(crate) mod execution;
mod generation;
mod lifecycle;
mod media;
mod memory;
mod output;
mod pipeline;
mod prediction;
pub(crate) mod projection;
#[cfg(feature = "realtime")]
pub(crate) mod realtime;
pub(crate) mod recovery;
mod skills;
mod step;
mod stream;

pub use boundary::CheckpointBinding;
#[cfg(feature = "realtime")]
pub use builder::LiveRunBuilder;
pub use builder::{BoundInvocation, RunBuilder};
pub use compaction::{CompactionBinding, CompactionOperator, CompactionTarget, ManualCompaction};
pub use context_recovery::ContextRecoveryOptions;
pub use embedded::EmbeddedHost;
pub use event::{
    BrowserHumanControlPhase, EventHeader, IntoOutputError, MemoryDelivery, MemoryStatus,
    ModelPartKey, OmittedMediaKind, PatchStatus, PublicCall, PublicCallRoute, PublicPartKind,
    PublicReply, PublicResultPart, RunEvent, RunInput, RunObservation, RunResult, RunResultEvent,
    RunResultView,
};
pub use prediction::{SettledTextPrefix, TextReplayBindings, TextReplayResult};
pub use projection::{
    CaptureRequestContext, ContextBlock, ContextBudget, ContextContribution, ContextPosition,
    ContextRetention, EstimateRequestTokens, InstructionBlock, InstructionPlacement,
    RequestContext,
};
pub use recovery::{
    ModelContinuation, ModelContinuationFactory, ModelRecoveryContext, ModelRecoveryPolicy,
    ModelRecoveryReason, VerifyModelRecovery,
};
pub(crate) use skills::SkillDirectory;
pub use skills::{
    EnvironmentSkillSource, SkillAccess, SkillContent, SkillLimits, SkillMetadata, SkillRef,
    SkillRevision, SkillSelection, SkillSource,
};
pub use step::{AttemptFacts, ModelRequestFacts, ModelResponseFacts, StepFacts};
pub use stream::{RunStream, StreamTruncated};

pub use bindings::{ModelBinding, RunAuthority, RunBindings, RunIdentity, RunUse};
pub use configuration::{
    BudgetLimits, BudgetUsage, CheckpointBlobs, EgressPolicy, HostConfiguration, ModelRequirements,
    ModelSettingsPatch, RunConfiguration, RunLimits, RunMode, RunOverrides,
};
pub use context::{AgentContext, BindContext};
pub use lifecycle::{CleanupIssue, RunDisposition, RunOutcome};

pub(crate) use configuration::valid_selector;
pub(crate) use lifecycle::{BindPlan, BoundRun, EnteredRun};

pub(crate) use stream::{RunStart, start};
