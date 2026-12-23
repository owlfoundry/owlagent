use std::{sync::Arc, time::Instant};

use owlagent_core::{CallReply, ExecutionId, SafeFailure};
use owlagent_model::{CancellationToken, ModelFuture};
use serde::{Deserialize, Serialize};

use super::{AdmissionKey, EffectEvidence, OrderingPolicy};
use crate::{checkpoint::EffectFrontier, run::RunIdentity};

/// Immutable invocation identity, known before the runtime is contacted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Admission {
    pub key: AdmissionKey,
    pub origin: RunIdentity,
    pub policy: OrderingPolicy,
    pub effect: Arc<EffectFrontier>,
}

pub enum AdmissionDecision {
    Accepted(ExecutionId),
    Refused(OwnedInvocation),
    /// The caller must reconcile the original admission and must not take back cleanup.
    Uncertain,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionStatus {
    Accepted(ExecutionId),
    /// Proven refusal, including settlement by the owner of any abandoned invocation scope.
    Refused,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionControl {
    pub caller: RunIdentity,
    pub execution: ExecutionId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Lost,
    Expired,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseReceipt {
    pub execution: ExecutionId,
    pub status_at_release: ExecutionStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Foreground {
    Ready(Arc<CallReply>),
    Released(ReleaseReceipt),
    Unavailable(ExecutionStatus),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedResult {
    Pending(ExecutionStatus),
    Ready(Arc<CallReply>),
    Lost,
    Expired,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CloseStatus {
    Closed,
    Draining(Vec<ExecutionId>),
}

/// Separate from the originating Run's writer fence and cancelled only by the current owner.
pub struct ExecutionLease {
    execution: Option<ExecutionId>,
    cancellation: CancellationToken,
    deadline: Option<Instant>,
    current: Box<dyn Fn() -> bool + Send + Sync>,
}

impl ExecutionLease {
    #[must_use]
    pub fn new(
        execution: ExecutionId,
        cancellation: CancellationToken,
        deadline: Option<Instant>,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            execution: Some(execution),
            cancellation,
            deadline,
            current: Box::new(current),
        }
    }

    pub(crate) fn foreground(cancellation: CancellationToken, deadline: Option<Instant>) -> Self {
        Self {
            execution: None,
            cancellation,
            deadline,
            current: Box::new(|| true),
        }
    }

    pub(crate) fn child(
        lease: Arc<Self>,
        cancellation: CancellationToken,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            execution: lease.execution.clone(),
            cancellation,
            deadline: deadline.into_iter().chain(lease.deadline).min(),
            current: Box::new(move || lease.is_current()),
        }
    }

    #[must_use]
    pub fn execution(&self) -> Option<&ExecutionId> {
        self.execution.as_ref()
    }

    #[must_use]
    pub fn is_current(&self) -> bool {
        (self.current)()
    }

    pub(crate) fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
}

/// The accepted owner consumes this scope once. It cannot dispatch until the driver sends an
/// activation after the exact cut. Dropping a start signal causes cleanup, not a target call.
pub struct OwnedInvocation {
    start: Box<dyn FnOnce(Arc<ExecutionLease>) -> ModelFuture<'static, EffectEvidence> + Send>,
}

impl OwnedInvocation {
    pub(crate) fn new(
        start: impl FnOnce(Arc<ExecutionLease>) -> ModelFuture<'static, EffectEvidence> + Send + 'static,
    ) -> Self {
        Self {
            start: Box::new(start),
        }
    }

    /// Poll until owner cleanup has settled. The runtime must still check its exact lease when
    /// publishing completion to its record. Lease loss cannot turn uncertainty into refusal.
    pub fn execute(self, lease: Arc<ExecutionLease>) -> ModelFuture<'static, EffectEvidence> {
        (self.start)(lease)
    }
}

/// Host-owned execution records. Every control reauthorizes the caller, original Thread and
/// target for that action. Runtime loss is not target-effect evidence.
pub trait ToolExecutionRuntime: Send + Sync {
    /// Take ownership on acceptance. On proven refusal return the unstarted scope by value.
    /// The admission future is cancellation-safe: after ownership becomes uncertain, its
    /// record or original owner can still account for the invocation and settle cleanup.
    fn admit<'a>(
        &'a self,
        admission: &'a Admission,
        invocation: OwnedInvocation,
    ) -> ModelFuture<'a, AdmissionDecision>;
    /// Resolve the same admission key and immutable target without invoking it again.
    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a Admission,
    ) -> ModelFuture<'a, Result<AdmissionStatus, SafeFailure>>;
    fn inspect<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> ModelFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    /// Observe only; reaching the observation deadline does not cancel the execution.
    fn wait<'a>(
        &'a self,
        control: &'a ExecutionControl,
        deadline: Instant,
    ) -> ModelFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    fn result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> ModelFuture<'a, Result<RetainedResult, SafeFailure>>;
    fn cancel<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> ModelFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    /// Linearize release against ready publication on the same execution record. Repeated
    /// authorized calls return the original decision: a ready reply or the same immutable
    /// receipt, even once `result` can return a later completion.
    fn release_or_result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> ModelFuture<'a, Result<Foreground, SafeFailure>>;
    /// Seal admission once, then drain or transfer resources. Not a per-Run lifecycle hook.
    fn close(&self, deadline: Instant) -> ModelFuture<'_, CloseStatus>;
}

/// Implements the runtime record's non-awaiting ready/release transition. The Host owns the
/// enclosing record and must serialize calls and check the lease before publishing completion.
#[derive(Default)]
pub(crate) struct ForegroundRecord {
    receipt: Option<ReleaseReceipt>,
    ready: Option<Arc<CallReply>>,
}

impl ForegroundRecord {
    pub(crate) fn complete(&mut self, reply: Arc<CallReply>) {
        self.ready.get_or_insert(reply);
    }

    pub(crate) fn ready(&self) -> Option<Arc<CallReply>> {
        self.ready.clone()
    }

    pub(crate) fn release(
        &mut self,
        execution: &ExecutionId,
        status: ExecutionStatus,
    ) -> Foreground {
        if let Some(receipt) = &self.receipt {
            return Foreground::Released(receipt.clone());
        }
        if let Some(reply) = &self.ready {
            return Foreground::Ready(reply.clone());
        }
        if !matches!(status, ExecutionStatus::Queued | ExecutionStatus::Running) {
            return Foreground::Unavailable(status);
        }
        let receipt = ReleaseReceipt {
            execution: execution.clone(),
            status_at_release: status,
        };
        self.receipt = Some(receipt.clone());
        Foreground::Released(receipt)
    }
}
