use std::{collections::BTreeSet, sync::Arc, time::Duration};

use owlagent_core::BoxFuture;
use owlagent_core::{CallKey, CutId, ExecutionId, LineageId, RunId, SafeFailure, ThreadId};
use serde::{Deserialize, Serialize};

use crate::{
    AgentDefinition,
    checkpoint::CheckpointCompatibility,
    run::{BudgetLimits, RunIdentity},
    steering::{HandoffMode, SteeringReceipt},
};

use super::AppliedContext;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum AdmissionOperation {
    Delegate,
    Resume,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct AdmissionKey {
    pub lineage: LineageId,
    pub call: CallKey,
    pub operation: AdmissionOperation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ParentCall {
    pub lineage: LineageId,
    pub thread: ThreadId,
    pub run: RunId,
    pub principal: String,
    pub call: CallKey,
}

impl ParentCall {
    pub(crate) fn new(identity: &RunIdentity, call: CallKey) -> Self {
        Self {
            lineage: identity.history.lineage_id.clone(),
            thread: identity.history.thread_id.clone(),
            run: identity.run_id.clone(),
            principal: identity.principal.clone(),
            call,
        }
    }

    #[must_use]
    pub fn key(&self, operation: AdmissionOperation) -> AdmissionKey {
        AdmissionKey {
            lineage: self.lineage.clone(),
            call: self.call.clone(),
            operation,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DefinitionIdentity {
    pub id: String,
    pub compatibility: CheckpointCompatibility,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlanLimits {
    pub tool_calls: Option<u64>,
    pub requests: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub grants: Option<BTreeSet<String>>,
    pub allowed_hosts: Option<BTreeSet<String>>,
    #[serde(default)]
    pub private_network_access: owlagent_core::PrivateNetworkAccess,
    pub wall_time: Option<Duration>,
}

impl PlanLimits {
    pub(crate) fn from_limits(limits: crate::run::RunLimits) -> Self {
        let BudgetLimits {
            requests,
            tool_calls,
            input_tokens,
            output_tokens,
            total_tokens,
        } = limits.budget;
        Self {
            requests,
            tool_calls,
            input_tokens,
            output_tokens,
            total_tokens,
            grants: limits.grants,
            allowed_hosts: limits.allowed_hosts,
            private_network_access: limits.private_network_access.unwrap_or_default(),
            wall_time: limits.deadline.map(|deadline| {
                deadline.saturating_duration_since(tokio::time::Instant::now().into_std())
            }),
        }
    }
}

/// Owned, serializable plan. `authority` is an authored selector, not a grant.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SubagentPlan {
    pub name: String,
    pub definition: DefinitionIdentity,
    pub context: AppliedContext,
    pub authority: String,
    pub limits: PlanLimits,
    pub parent: ParentCall,
}

#[non_exhaustive]
pub struct Delegate {
    pub plan: SubagentPlan,
    /// Detached, process-local link for `RunBindings::with_otel_link`.
    #[cfg(feature = "otel")]
    pub otel_link: Option<opentelemetry::trace::SpanContext>,
    /// The exact approved process-local definition. Durable Hosts record a
    /// reconstruction keyed by `plan.definition` rather than serializing it.
    pub definition: AgentDefinition,
}

impl Delegate {
    #[must_use]
    pub fn new(plan: SubagentPlan, definition: AgentDefinition) -> Self {
        Self {
            plan,
            #[cfg(feature = "otel")]
            otel_link: None,
            definition,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Predecessor {
    pub execution: ExecutionId,
    pub cut: CutId,
}

#[non_exhaustive]
pub struct Resume {
    pub plan: SubagentPlan,
    /// Detached, process-local link for `RunBindings::with_otel_link`.
    #[cfg(feature = "otel")]
    pub otel_link: Option<opentelemetry::trace::SpanContext>,
    pub definition: AgentDefinition,
    pub predecessor: Predecessor,
}

impl Resume {
    #[must_use]
    pub fn new(plan: SubagentPlan, definition: AgentDefinition, predecessor: Predecessor) -> Self {
        Self {
            plan,
            #[cfg(feature = "otel")]
            otel_link: None,
            definition,
            predecessor,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub execution: ExecutionId,
    pub thread: ThreadId,
    pub run: RunId,
    pub resumed_from: Option<ExecutionId>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", content = "evidence", rename_all = "snake_case")]
pub enum AdmissionOutcome {
    Rejected(SafeFailure),
    Accepted(Receipt),
    Conflict,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Accepted,
    Running,
    Waiting,
    Completed,
    Failed,
    Cancelled,
    Lost,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionInfo {
    pub receipt: Receipt,
    pub status: ExecutionStatus,
    pub resumable: Option<CutId>,
    pub answer: Option<String>,
    pub error: Option<SafeFailure>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Query {
    Execution(ExecutionId),
    Admission(AdmissionKey),
    Page {
        cursor: Option<String>,
        limit: usize,
        status: Option<ExecutionStatus>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionPage {
    pub items: Vec<ExecutionInfo>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubagentWaitMode {
    #[default]
    Any,
    All,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WaitRequest {
    pub executions: Vec<ExecutionId>,
    pub mode: SubagentWaitMode,
    pub budget: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Info {
    Execution(ExecutionInfo),
    Admission(AdmissionOutcome),
    Page(ExecutionPage),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelAck {
    Requested,
    AlreadyTerminal(ExecutionStatus),
    Rejected,
    Unknown,
}

pub struct Steering {
    pub execution: ExecutionId,
    pub text: String,
    pub mode: HandoffMode,
}

/// Independent Host use cases. The Host reauthorizes every operation, including
/// queries, and maintains its own storage, scheduler, HITL, ownership and wakes.
///
/// Admission is idempotent under the original parent-lineage/CallKey/operation.
/// The Host binds immutable operands (including predecessor cut), rejects changed
/// operands, and reconciles lost acceptance under that key. The Host fences publication
/// with a CAS on child head and writer epoch. Waiting feedback is preflighted as a
/// whole batch, preserving `ExecutionId` and `ThreadId` while allocating a new Run.
/// Linked resume instead allocates a new `ExecutionId` in the same Thread.
/// Parent cancellation never cancels accepted work. Wake delivery deduplicates by
/// `ExecutionId` and goes through normal input admission.
pub trait SubagentOperator: Send + Sync {
    fn delegate(&self, request: Delegate) -> BoxFuture<'_, AdmissionOutcome>;
    fn info(&self, caller: ParentCall, query: Query) -> BoxFuture<'_, Result<Info, SafeFailure>>;
    fn wait(
        &self,
        caller: ParentCall,
        request: WaitRequest,
    ) -> BoxFuture<'_, Result<Vec<ExecutionInfo>, SafeFailure>>;
    fn steer(
        &self,
        caller: ParentCall,
        request: Steering,
    ) -> BoxFuture<'_, Result<SteeringReceipt, SafeFailure>>;
    fn cancel(
        &self,
        caller: ParentCall,
        execution: ExecutionId,
    ) -> BoxFuture<'_, Result<CancelAck, SafeFailure>>;
    fn resume(&self, request: Resume) -> BoxFuture<'_, AdmissionOutcome>;
}

pub(crate) type Operator = Arc<dyn SubagentOperator>;
