use owlagent_core::{
    CanonicalHistory, Content, InputKey, ModelAttemptId, ModelCallId, ResponseId, RunId, ThreadId,
    UsageSnapshot,
};
use owlagent_model::{NewGenerationReason, Transport};
use time::OffsetDateTime;

use super::{BudgetUsage, RunOutcome};
use crate::{
    capability::PostRunSession,
    usage::{PendingUsage, UsageDisplay},
};

/// Fresh semantic input. Its history scope comes exclusively from the live Run binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunInput {
    pub key: InputKey,
    pub content: Vec<Content>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventHeader {
    pub thread_id: ThreadId,
    pub run_id: RunId,
    pub sequence: u64,
    pub occurred_at: OffsetDateTime,
}

/// Safe observations. Canonical replay parts and provider payload metadata stay in the driver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HarnessObservation {
    RunStarted,
    /// Child observations have their own header while the enclosing event is sequenced by the root.
    Child {
        parent_run: RunId,
        header: EventHeader,
        observation: Box<HarnessObservation>,
    },
    ChildFinished {
        disposition: super::RunDisposition,
        execution_obligations: Vec<crate::tools::ExecutionObligation>,
    },
    SteeringAccepted(crate::steering::SteeringReceipt),
    ModelRequest {
        attempt: ModelAttemptId,
        call_id: ModelCallId,
        transport: Option<Transport>,
    },
    ModelTextDelta {
        attempt: ModelAttemptId,
        part: owlagent_model::PartId,
        text: String,
    },
    ModelResponse {
        response: ResponseId,
        accepted: bool,
    },
    Recovery {
        retry: u32,
        limit: u32,
        reason: NewGenerationReason,
        delay: std::time::Duration,
    },
    MemoryContext {
        mounts: Vec<MemoryDelivery>,
        truncated: bool,
    },
    MemoryRecall {
        mounts: Vec<MemoryDelivery>,
        truncated: bool,
    },
    SummaryCompleted,
    PatchDisposition {
        patch_id: String,
        disposition: PatchStatus,
    },
    RecoveryLoss {
        removed_messages: usize,
        retired_responses: usize,
    },
    UsageReport(UsageDisplay),
    #[cfg(feature = "realtime")]
    LiveOutput(crate::realtime::LiveOutput),
    BrowserHumanControl {
        browser_key: String,
        tool_call_id: String,
        phase: BrowserHumanControlPhase,
    },
}

pub use crate::capability::memory::MemoryStatus;

/// Safe projection evidence: paths or IDs and content digests, never memory text.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct MemoryDelivery {
    pub mount: String,
    pub status: MemoryStatus,
    pub cursor: Option<String>,
    pub digests: std::collections::BTreeMap<String, String>,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BrowserHumanControlPhase {
    Waiting,
    Resumed,
    Yielded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PatchStatus {
    Applied,
    AlreadyApplied,
    Deferred,
    Stale,
    Rejected,
}

impl From<&crate::checkpoint::PatchDisposition> for PatchStatus {
    fn from(disposition: &crate::checkpoint::PatchDisposition) -> Self {
        use crate::checkpoint::PatchDisposition;
        match disposition {
            PatchDisposition::Applied(_) => Self::Applied,
            PatchDisposition::AlreadyApplied(_) => Self::AlreadyApplied,
            PatchDisposition::Deferred => Self::Deferred,
            PatchDisposition::Stale => Self::Stale,
            PatchDisposition::Rejected => Self::Rejected,
        }
    }
}

pub enum HarnessRunEvent<O> {
    Observation {
        header: EventHeader,
        observation: HarnessObservation,
    },
    Result(Box<HarnessRunResultEvent<O>>),
}

pub struct HarnessRunResultEvent<O> {
    pub header: EventHeader,
    pub result: HarnessRunResult<O>,
}

pub struct HarnessRunResult<O> {
    pub outcome: RunOutcome,
    pub output: Option<O>,
    pub public_view: Option<serde_json::Value>,
    pub history: CanonicalHistory,
    pub usage: BudgetUsage,
    pub usage_snapshot: UsageSnapshot,
    pub pending: PendingUsage,
    pub execution_obligations: Vec<crate::tools::ExecutionObligation>,
    pub checkpoint: crate::checkpoint::CheckpointHandle,
    pub steering: crate::steering::SteeringHandle,
    pub unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pub post_run: Option<PostRunSession>,
    pub deferred: Option<crate::tools::DeferredToolRequests>,
}
