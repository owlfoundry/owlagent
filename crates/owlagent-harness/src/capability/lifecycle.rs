use std::{any::Any, collections::BTreeSet, sync::Arc};

use owlagent_core::SafeFailure;
use owlagent_model::ModelFuture;
use serde::{Deserialize, Serialize};

use super::{PostRunParticipant, StateCodec, state::FrozenCodec};
use crate::{
    composition::ModelCostPolicy,
    run::{AgentContext, BindContext, EgressPolicy, RunDisposition},
};

/// An opaque capability owner and state namespace identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CapabilityId(String);

impl CapabilityId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ResourceRequirement {
    #[default]
    Unused,
    /// Bind the capability with explicit absence; its behavior must support local fallback.
    Optional,
    /// Skip the entire contribution when this resource is unavailable.
    SkipIfMissing,
    Required,
}

impl ResourceRequirement {
    pub(crate) fn declared(self) -> bool {
        self != Self::Unused
    }
}

/// A browser catalog must be bound explicitly for a capability that uses browsers.
#[cfg(feature = "browser")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BrowserRequirement {
    #[default]
    Unused,
    Required,
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CapabilityRequirements {
    pub dependencies: bool,
    pub host_input: ResourceRequirement,
    pub state_store: ResourceRequirement,
    pub object_store: ResourceRequirement,
    pub environment: ResourceRequirement,
    #[cfg(feature = "browser")]
    pub browsers: BrowserRequirement,
    pub grants: BTreeSet<String>,
    pub egress: EgressPolicy,
    pub cleanup_required: bool,
}

impl Default for CapabilityRequirements {
    fn default() -> Self {
        Self {
            dependencies: false,
            host_input: ResourceRequirement::Unused,
            state_store: ResourceRequirement::Unused,
            object_store: ResourceRequirement::Unused,
            environment: ResourceRequirement::Unused,
            #[cfg(feature = "browser")]
            browsers: BrowserRequirement::Unused,
            grants: BTreeSet::new(),
            egress: EgressPolicy::LocalOnly,
            cleanup_required: true,
        }
    }
}

/// Declare the Host-supplied input stored under this capability's `Capability::id`.
pub trait TypedCapabilityInput: Capability {
    type Input: Send + Sync + 'static;
}

/// Fresh owner-local scratch and an optional, independent post-Run participant.
pub struct CapabilityBinding {
    pub(crate) scratch: Box<dyn Any + Send>,
    pub(crate) post_run: Option<Box<dyn PostRunParticipant>>,
}

impl Default for CapabilityBinding {
    fn default() -> Self {
        Self::new(())
    }
}

impl CapabilityBinding {
    pub fn new(scratch: impl Any + Send) -> Self {
        Self {
            scratch: Box::new(scratch),
            post_run: None,
        }
    }

    /// The participant owns only independent services and detached data. It must not retain
    /// main-Run resources, even if the capability could clone those handles itself.
    #[must_use]
    pub fn with_post_run(mut self, participant: impl PostRunParticipant + 'static) -> Self {
        self.post_run = Some(Box::new(participant));
        self
    }
}

/// Trusted compiled behavior. The Harness freezes declarations once and supplies a fresh
/// binding per Run. Future driver phases can use these same bound owners.
pub trait Capability: Send + Sync {
    fn id(&self) -> &CapabilityId;

    fn dependencies(&self) -> &[CapabilityId] {
        &[]
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements::default()
    }

    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        None
    }

    #[doc(hidden)]
    fn object_capture_limit(&self) -> Option<u64> {
        None
    }

    fn model_cost_policy(&self) -> Option<ModelCostPolicy> {
        None
    }

    /// Prepare owned scratch without acquiring live resources. All state has been staged
    /// before any binding callback runs. Acquire live resources during entry instead.
    ///
    /// # Errors
    /// Return a safe failure when the bound inputs cannot construct this capability.
    fn bind(&self, _context: BindContext<'_>) -> Result<CapabilityBinding, SafeFailure> {
        Ok(CapabilityBinding::default())
    }

    /// Observe the Run cancellation token and deadline. Own partial acquisition until success,
    /// including cleanup on failure or if a pending entry is dropped.
    fn on_run_enter<'a>(
        &'a self,
        _context: AgentContext<'a>,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }

    /// Release successfully entered resources. The context carries an independent, finite
    /// cleanup deadline; a timed-out future is dropped and reported to the caller.
    fn on_run_exit<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _disposition: &'a RunDisposition,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }

    /// Attach a Run-scoped skill source after successful entry. The ordinary Request Context
    /// collector applies its own authorization and projection limits.
    fn skill_source(&self, _context: AgentContext<'_>) -> Option<Arc<dyn crate::run::SkillSource>> {
        None
    }

    /// Contribute owned registrations for this step. No sibling inventory is visible here.
    fn prepare_tools<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::StepFacts,
    ) -> ModelFuture<'a, Result<Vec<crate::tools::Toolset>, SafeFailure>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    /// Contribute request-local data and trusted guidance under this bound owner's identity.
    fn prepare_context<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::StepFacts,
    ) -> ModelFuture<'a, Result<crate::run::ContextContribution, SafeFailure>> {
        Box::pin(std::future::ready(Ok(
            crate::run::ContextContribution::default(),
        )))
    }

    fn on_step_enter<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::StepFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_step_exit<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::StepFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_attempt_enter<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::AttemptFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_attempt_exit<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::AttemptFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_model_request<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::ModelRequestFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_model_response<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::ModelResponseFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

pub(crate) struct FrozenCapability {
    pub(crate) id: CapabilityId,
    pub(crate) dependencies: Vec<CapabilityId>,
    pub(crate) requirements: CapabilityRequirements,
    pub(crate) codec: Option<FrozenCodec>,
    pub(crate) hooks: Arc<dyn Capability>,
}
