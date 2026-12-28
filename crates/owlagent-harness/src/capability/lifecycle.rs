use std::{any::Any, collections::BTreeSet, sync::Arc};

use owlagent_core::BoxFuture;
use owlagent_core::SafeFailure;
use serde::{Deserialize, Serialize};

use super::chain::{
    ApprovedCall, ArgumentsDraft, AttemptProjection, Call, HistoryPatch, HookFuture, HookPhase,
    OutputCall, OutputHookFuture, RequestView, RunDraft, RunFact, RunView, StepDraft,
};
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
    pub agent_deps: bool,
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
            agent_deps: false,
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
pub struct Binding {
    pub hooks: Arc<dyn BoundCapability>,
    pub services: Services,
    pub(crate) scratch: Box<dyn Any + Send>,
    pub post_run: Option<Box<dyn PostRunParticipant>>,
}

impl Default for Binding {
    fn default() -> Self {
        Self::scratch(())
    }
}

impl Binding {
    pub fn new(hooks: impl BoundCapability + 'static) -> Self {
        Self::default().with_hooks(Arc::new(hooks))
    }
    #[must_use]
    pub fn with_hooks(mut self, hooks: Arc<dyn BoundCapability>) -> Self {
        self.hooks = hooks;
        self
    }
    pub fn shared<T: Any + Send + Sync + Clone>(service: T) -> Self {
        let mut binding = Self::scratch(service.clone());
        binding.services.provide(service);
        binding
    }

    pub fn scratch(scratch: impl Any + Send) -> Self {
        Self {
            hooks: Arc::new(()),
            services: Services::default(),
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

    fn ordering(&self) -> Ordering {
        Ordering::default()
    }
    fn requires(&self) -> &[CapabilityId] {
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

    fn model_settings(&self) -> crate::run::ModelSettingsPatch {
        crate::run::ModelSettingsPatch::default()
    }
    fn native_tools(&self) -> Vec<owlagent_model::ToolDefinition> {
        Vec::new()
    }
    fn model_cost_policy(&self) -> Option<ModelCostPolicy> {
        None
    }

    /// Prepare owned scratch without acquiring live resources. All state has been staged
    /// before any binding callback runs. Acquire live resources during entry instead.
    ///
    /// # Errors
    /// Return a safe failure when the bound inputs cannot construct this capability.
    fn bind(self: Arc<Self>, _context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default())
    }
}
#[derive(Default)]
pub struct Services(std::collections::HashMap<std::any::TypeId, Box<dyn Any + Send + Sync>>);
impl Services {
    pub fn provide<T: Any + Send + Sync>(&mut self, service: T) {
        self.0
            .insert(std::any::TypeId::of::<T>(), Box::new(service));
    }
    #[must_use]
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.0.get(&std::any::TypeId::of::<T>())?.downcast_ref()
    }
}
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Position {
    Outer,
    #[default]
    Normal,
    Inner,
}
#[derive(Default, Debug, Clone)]
pub struct Ordering {
    pub position: Position,
    pub wraps: Vec<CapabilityId>,
    pub wrapped_by: Vec<CapabilityId>,
}
impl BoundCapability for () {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
}
pub trait BoundCapability: Send + Sync + 'static {
    /// Custom implementations may opt out of phases with no wrapper. `Hooks` infers them.
    fn wraps(&self, _phase: HookPhase) -> bool {
        true
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn crate::tools::BoundToolset>> {
        Vec::new()
    }
    /// Include the authorized definitions in `SurfacePrepared`. Large schemas are opt-in.
    fn uses_surface_targets(&self) -> bool {
        false
    }
    /// Request an authorized skill catalog before preparing tools, including on deferred rebind.
    fn uses_skill_catalog(&self) -> bool {
        false
    }
    /// Route-dependent declarations pass through the same Host gate as static native tools.
    fn native_tools(&self, _view: RunView<'_>) -> Vec<owlagent_model::ToolDefinition> {
        Vec::new()
    }
    fn tool_layers(&self) -> &[Arc<dyn crate::tools::ToolsetLayer>] {
        &[]
    }
    fn wrap_run<'a>(&'a self, c: Call<'a, RunDraft>) -> HookFuture<'a> {
        c.proceed()
    }
    fn wrap_step<'a>(&'a self, c: Call<'a, StepDraft>) -> HookFuture<'a> {
        c.proceed()
    }
    fn wrap_model<'a>(&'a self, c: Call<'a, RequestView>) -> HookFuture<'a> {
        c.proceed()
    }
    fn wrap_validate<'a>(&'a self, c: Call<'a, ArgumentsDraft>) -> HookFuture<'a> {
        c.proceed()
    }
    fn wrap_execute<'a>(&'a self, c: Call<'a, ApprovedCall>) -> HookFuture<'a> {
        c.proceed()
    }
    fn wrap_output<'a>(&'a self, c: OutputCall<'a>) -> OutputHookFuture<'a> {
        c.proceed()
    }
    /// Set when this binding needs a new driver decision between model turns.
    /// A Live connection cannot execute these actions against a fixed declaration.
    fn requires_driver_actions(&self) -> bool {
        false
    }
    /// Commit the pending fold proposed by this binding. Called only after installation,
    /// before fallible history observers and checkpoint publication.
    fn history_fold_applied(&self) {}
    fn process_history<'a>(&'a self, _v: RunView<'a>) -> HookFuture<'a, Option<HistoryPatch>> {
        Box::pin(std::future::ready(Ok(None)))
    }
    fn project<'a>(
        &'a self,
        _v: RunView<'a>,
        projection: AttemptProjection,
    ) -> HookFuture<'a, AttemptProjection> {
        Box::pin(std::future::ready(Ok(projection)))
    }
    fn context<'a>(&'a self, _v: RunView<'a>) -> HookFuture<'a, crate::run::ContextContribution> {
        Box::pin(std::future::ready(Ok(
            crate::run::ContextContribution::default(),
        )))
    }
    fn observe<'a>(&'a self, _v: RunView<'a>, _fact: &'a RunFact) -> HookFuture<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }
    /// # Errors
    /// Fails the publication when an owner cannot produce a consistent snapshot.
    fn checkpoint(&self, _v: RunView<'_>) -> Result<Option<super::Namespace>, SafeFailure> {
        Ok(None)
    }
    /// Observe the Run cancellation token and deadline. Own partial acquisition until success,
    /// including cleanup on failure or if a pending entry is dropped.
    fn on_run_enter<'a>(
        &'a self,
        _context: AgentContext<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }

    /// Release successfully entered resources. The context carries an independent, finite
    /// cleanup deadline; a timed-out future is dropped and reported to the caller.
    fn on_run_exit<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _disposition: &'a RunDisposition,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }

    /// Attach a Run-scoped skill source after successful entry. The ordinary Request Context
    /// collector applies its own authorization and projection limits.
    fn skill_source(&self, _context: AgentContext<'_>) -> Option<Arc<dyn crate::run::SkillSource>> {
        None
    }

    fn on_attempt_enter<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::AttemptFacts,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_attempt_exit<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::AttemptFacts,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_model_request<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::ModelRequestFacts,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_model_response<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a crate::run::ModelResponseFacts,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

pub(crate) struct FrozenCapability {
    pub(crate) id: CapabilityId,
    pub(crate) dependencies: Vec<CapabilityId>,
    pub(crate) ordering: Ordering,
    pub(crate) requirements: CapabilityRequirements,
    pub(crate) codec: Option<FrozenCodec>,
    pub(crate) hooks: Arc<dyn Capability>,
}
