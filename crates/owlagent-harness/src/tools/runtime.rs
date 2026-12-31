use std::{sync::Arc, time::Instant};

use owlagent_core::BoxFuture;
use owlagent_core::{CallReply, Content, ExecutionId, SafeFailure};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use super::{AdmissionKey, EffectEvidence, ExternalContract, ExternalResult, OrderingPolicy};
use crate::{checkpoint::EffectFrontier, run::RunIdentity};

/// Immutable invocation identity, known before the runtime is contacted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmissionRequest {
    pub key: AdmissionKey,
    pub origin: RunIdentity,
    pub policy: OrderingPolicy,
    pub effect: Arc<EffectFrontier>,
}

/// A durable external request, not an owned invocation or a completion dependency.
#[derive(Clone)]
pub struct ExternalAdmission {
    pub admission: AdmissionRequest,
    pub expires_at: OffsetDateTime,
    pub(crate) contract: ExternalContract,
    pub(crate) max_result_bytes: usize,
}

impl ExternalAdmission {
    /// Apply the same output contract used for blocking external results. The runtime must
    /// authorize the responder and atomically arbitrate cancellation/expiry before storing it.
    ///
    /// # Errors
    /// Rejects an invalid result, unauthorized attachment, or inconsistent admission.
    pub fn result(
        &self,
        mut result: ExternalResult,
        authorize_attachment: impl Fn(&Content) -> bool,
    ) -> Result<CallReply, SafeFailure> {
        if let ExternalResult::Success { attachments, .. } = &result
            && !attachments.iter().all(authorize_attachment)
        {
            return Err(super::deferred::deferred_failure(
                "external_attachment_denied",
            ));
        }
        crate::run::execution::validate_external_result(
            &self.contract,
            self.max_result_bytes,
            &self.admission.effect.operands,
            &mut result,
        )?;
        let call = self
            .admission
            .effect
            .owner
            .call()
            .ok_or_else(|| super::deferred::deferred_failure("external_admission_invalid"))?;
        Ok(crate::run::execution::external_reply(call, &result))
    }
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
    #[cfg(feature = "codeact")]
    position: Option<u64>,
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
            #[cfg(feature = "codeact")]
            position: None,
            execution: Some(execution),
            cancellation,
            deadline,
            current: Box::new(current),
        }
    }

    pub(crate) fn foreground(cancellation: CancellationToken, deadline: Option<Instant>) -> Self {
        Self {
            #[cfg(feature = "codeact")]
            position: None,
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
            #[cfg(feature = "codeact")]
            position: None,
            execution: lease.execution.clone(),
            cancellation,
            deadline: deadline.into_iter().chain(lease.deadline).min(),
            current: Box::new(move || lease.is_current()),
        }
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn at_position(lease: &Arc<Self>, position: u64) -> Self {
        let mut scoped = Self::child(lease.clone(), lease.cancellation.clone(), lease.deadline);
        scoped.position = Some(position);
        scoped
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn position(&self) -> Option<u64> {
        self.position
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
    start: Box<dyn FnOnce(Arc<ExecutionLease>) -> BoxFuture<'static, EffectEvidence> + Send>,
}

impl OwnedInvocation {
    pub(crate) fn new(
        start: impl FnOnce(Arc<ExecutionLease>) -> BoxFuture<'static, EffectEvidence> + Send + 'static,
    ) -> Self {
        Self {
            start: Box::new(start),
        }
    }

    /// Poll until owner cleanup has settled. The runtime must still check its exact lease when
    /// publishing completion to its record. Lease loss cannot turn uncertainty into refusal.
    pub fn execute(self, lease: Arc<ExecutionLease>) -> BoxFuture<'static, EffectEvidence> {
        (self.start)(lease)
    }
}

/// Host-owned execution records. Every control reauthorizes the caller, original Thread and
/// target for that action. Runtime loss is not target-effect evidence.
pub trait ToolExecutionRuntime: Send + Sync {
    /// A durable journal attached to the runtime's existing admitted execution record.
    #[cfg(feature = "mcp")]
    fn mcp_supervision(&self) -> Option<Arc<dyn crate::mcp::McpSupervision>> {
        None
    }

    /// Opt in to Host-owned external records, without transferring a task or lease.
    fn supports_external(&self) -> bool {
        false
    }

    /// Insert an external record atomically under the exact admitted occurrence. Acceptance
    /// is immutable; close must leave accepted external records available to controls.
    fn admit_external<'a>(
        &'a self,
        _admission: &'a ExternalAdmission,
    ) -> BoxFuture<'a, AdmissionStatus> {
        Box::pin(async { AdmissionStatus::Refused })
    }

    /// Read the original admission, never create another request on missing acknowledgement.
    fn reconcile_external<'a>(
        &'a self,
        _caller: &'a RunIdentity,
        _admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        Box::pin(async { Ok(AdmissionStatus::Unknown) })
    }

    /// Take ownership on acceptance. On proven refusal return the unstarted scope by value.
    /// The admission future is cancellation-safe: after ownership becomes uncertain, its
    /// record or original owner can still account for the invocation and settle cleanup.
    fn admit<'a>(
        &'a self,
        admission: &'a AdmissionRequest,
        invocation: OwnedInvocation,
    ) -> BoxFuture<'a, AdmissionDecision>;
    /// Resolve the same admission key and immutable target without invoking it again.
    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        admission: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>>;
    fn inspect<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    /// Observe only; reaching the observation deadline does not cancel the execution.
    fn wait<'a>(
        &'a self,
        control: &'a ExecutionControl,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    fn result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<RetainedResult, SafeFailure>>;
    fn cancel<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>>;
    /// Linearize release against ready publication on the same execution record. Repeated
    /// authorized calls return the original decision: a ready reply or the same immutable
    /// receipt, even once `result` can return a later completion.
    fn release_or_result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<Foreground, SafeFailure>>;
    /// Record that the trusted Host carrier wrote this execution's result successfully.
    /// Call only after delivery; an execution ID alone does not grant result access.
    fn acknowledge_delivery(&self, _execution_id: &str) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }

    /// Seal admission once, then drain or transfer resources. Not a per-Run lifecycle hook.
    fn close(&self, deadline: Instant) -> BoxFuture<'_, CloseStatus>;
}
