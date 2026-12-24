use std::{fmt, sync::Arc, time::Instant};

use owlagent_core::{
    CallDisposition, CallKey, CallReply, EffectDisposition, ExecutionId, ModelCallId, OperationId,
    TargetOccurrence,
};
use owlagent_model::ModelFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::run::{RunIdentity, RunUse};

/// Native activity and Host saves are not model tool calls.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EffectOwner {
    Tool {
        occurrence: TargetOccurrence,
        execution: Option<ExecutionId>,
    },
    External {
        occurrence: TargetOccurrence,
    },
    Provider {
        generation: ModelCallId,
        provider_correlation: String,
    },
    MediaSave {
        media_id: String,
    },
}

impl EffectOwner {
    pub(crate) fn admission_owner(&self) -> Self {
        match self {
            Self::Tool { occurrence, .. } => Self::Tool {
                occurrence: occurrence.clone(),
                execution: None,
            },
            owner => owner.clone(),
        }
    }

    pub(crate) fn call(&self) -> Option<&CallKey> {
        match self {
            Self::Tool { occurrence, .. } | Self::External { occurrence } => Some(&occurrence.call),
            _ => None,
        }
    }

    pub(crate) fn execution(&self) -> Option<&ExecutionId> {
        match self {
            Self::Tool { execution, .. } => execution.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Tool {
                occurrence,
                execution,
            } => {
                !occurrence.call.response_id.as_str().is_empty()
                    && !occurrence.path.is_empty()
                    && occurrence.path.iter().all(|id| !id.as_str().is_empty())
                    && execution.as_ref().is_none_or(|id| !id.as_str().is_empty())
            }
            Self::External { occurrence } => {
                !occurrence.call.response_id.as_str().is_empty()
                    && !occurrence.path.is_empty()
                    && occurrence.path.iter().all(|id| !id.as_str().is_empty())
            }
            Self::Provider {
                generation,
                provider_correlation,
            } => !generation.as_str().is_empty() && !provider_correlation.is_empty(),
            Self::MediaSave { media_id } => !media_id.is_empty(),
        }
    }
}

/// The prepared real target, including its incarnation where applicable.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectTarget {
    pub surface: String,
    pub provider: Option<String>,
    pub device: Option<String>,
    pub generation: Option<String>,
    pub session: Option<String>,
}

/// Exact checkpoint correlation for a prepared operation; it grants no dispatch authority.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectFrontier {
    pub owner: EffectOwner,
    pub target: EffectTarget,
    pub method: String,
    pub operands: Arc<Value>,
    pub proposal: Arc<Value>,
    pub decision: Arc<Value>,
    pub operation: OperationId,
}

impl fmt::Debug for EffectFrontier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectFrontier")
            .field("owner", &self.owner)
            .field("target", &self.target)
            .field("method", &self.method)
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

impl EffectFrontier {
    pub(crate) fn as_run_use(&self) -> RunUse<'_> {
        RunUse::Effect {
            target: &self.target,
            method: &self.method,
            execution: self.owner.execution(),
        }
    }

    pub(crate) fn valid(&self) -> bool {
        self.owner.valid()
            && !self.target.surface.is_empty()
            && !self.method.is_empty()
            && !self.operation.as_str().is_empty()
    }
}

/// Live intent. `run` is the producing identity, not a later recovery caller.
#[derive(Clone, Eq, PartialEq)]
pub struct EffectIntent {
    pub run: RunIdentity,
    pub effect: Arc<EffectFrontier>,
}

impl fmt::Debug for EffectIntent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectIntent")
            .field("run", &self.run)
            .field("effect", &self.effect)
            .finish()
    }
}

/// Evidence from the original target or owner. Dispatch alone does not establish completion.
#[derive(Clone, Eq, PartialEq)]
pub struct EffectEvidence {
    pub disposition: EffectDisposition,
    pub reply: Option<Arc<CallReply>>,
}

impl fmt::Debug for EffectEvidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectEvidence")
            .field("disposition", &self.disposition)
            .field("reply_call", &self.reply.as_deref().map(CallReply::call))
            .finish_non_exhaustive()
    }
}

impl EffectEvidence {
    #[must_use]
    pub const fn operation(disposition: EffectDisposition) -> Self {
        Self {
            disposition,
            reply: None,
        }
    }

    pub(crate) fn checked(self, owner: &EffectOwner) -> Self {
        let valid = self.reply.as_ref().is_none_or(|reply| {
            Some(reply.call()) == owner.call()
                && match reply.as_ref() {
                    CallReply::Return(part) => match &part.disposition {
                        CallDisposition::Returned => matches!(
                            self.disposition,
                            EffectDisposition::Terminal {
                                outcome: owlagent_core::TerminalEffectOutcome::Succeeded
                            }
                        ),
                        CallDisposition::Failed(error) => {
                            matches!(
                                self.disposition,
                                EffectDisposition::Terminal { .. }
                                    | EffectDisposition::NotDispatched
                            ) || (self.disposition == EffectDisposition::UnknownEffect
                                && error.effect == Some(EffectDisposition::UnknownEffect))
                        }
                        CallDisposition::Denied { .. } | CallDisposition::Skipped { .. } => {
                            self.disposition == EffectDisposition::NotDispatched
                        }
                        CallDisposition::Retained { execution_id } => {
                            matches!(owner, EffectOwner::External { .. })
                                && !execution_id.as_str().is_empty()
                                && matches!(
                                    self.disposition,
                                    EffectDisposition::Terminal {
                                        outcome: owlagent_core::TerminalEffectOutcome::Succeeded
                                    }
                                )
                        }
                        _ => false,
                    },
                    CallReply::Retry { .. } => matches!(
                        self.disposition,
                        EffectDisposition::Terminal { .. } | EffectDisposition::NotDispatched
                    ),
                }
        });
        if valid {
            self
        } else {
            Self::operation(EffectDisposition::UnknownEffect)
        }
    }
}

pub enum GateDecision {
    Permit(EffectPermit),
    Existing(EffectEvidence),
    /// The Host proved the exact original operation has not been dispatched.
    Refused,
    /// An ambiguous acknowledgement is not authorization.
    Unknown,
}

pub trait EffectGate: Send + Sync {
    /// Check current policy and atomically reserve this exact scoped operation. Duplicates with
    /// identical operands observe evidence, including uncertainty. Conflicts return an error.
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<GateDecision, owlagent_core::SafeFailure>>;

    /// Update only the original claim under its live fence. A rejected write must not supersede
    /// authoritative evidence from a successor.
    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), owlagent_core::SafeFailure>>;

    /// Authorize the recovery caller and resolve the original intent without re-signing it.
    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, owlagent_core::SafeFailure>>;
}

/// A non-serializable, single-use authorization issued by the Host for an exact operation.
///
/// ```compile_fail
/// use owlagent_harness::tools::EffectPermit;
/// fn duplicate(permit: EffectPermit) {
///     let second = permit.clone();
/// }
/// ```
pub struct EffectPermit {
    intent: EffectIntent,
    expires: Instant,
    current: Box<dyn Fn() -> bool + Send + Sync>,
}

impl EffectPermit {
    /// Issue only as part of the Host's atomic intent reservation. The fence must be a live,
    /// synchronous check of that same claim, not a captured copy of the writer epoch.
    #[must_use]
    pub fn issue(
        intent: EffectIntent,
        expires: Instant,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            intent,
            expires,
            current: Box::new(current),
        }
    }

    /// The closure starts the exact dispatch synchronously (or returns the future immediately
    /// polled at the boundary). It must not queue an independently authorized send.
    pub(crate) fn dispatch<T>(
        self,
        intent: &EffectIntent,
        current: impl FnOnce() -> bool,
        send: impl FnOnce() -> T,
    ) -> Result<T, EffectDisposition> {
        self.check(intent, current)?;
        Ok(send())
    }

    pub(crate) fn check(
        &self,
        intent: &EffectIntent,
        current: impl FnOnce() -> bool,
    ) -> Result<(), EffectDisposition> {
        if self.intent.run != intent.run
            || !(Arc::ptr_eq(&self.intent.effect, &intent.effect)
                || self.intent.effect == intent.effect)
        {
            return Err(EffectDisposition::UnknownEffect);
        }
        if !(self.current)() || !current() || self.expires <= tokio::time::Instant::now().into_std()
        {
            return Err(EffectDisposition::NotDispatched);
        }
        Ok(())
    }
}
