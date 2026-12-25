use std::{
    any::{Any, TypeId},
    collections::BTreeMap,
    marker::PhantomData,
    sync::Arc,
};

use owlagent_core::{ModelCostInput, ModelCostQuote, SafeFailure};

use super::{
    AcceptedOutput, MODEL_COST_CAPABILITY_ID, ModelCostPolicy, OutputCandidate, OutputContract,
    OutputSchema, order::stable_order, output::ErasedOutputContract,
};
use crate::{
    capability::{Capability, CapabilityId, CapabilityState, FrozenCapability, FrozenCodec},
    run::{
        BoundRun, HarnessRunResult, HarnessRunStream, ModelRequirements, RunBindings, RunInput,
        RunLimits, RunOverrides, StreamTruncated,
    },
    tools::{ReviewPolicy, Tool, ToolOverride, ToolPermissions, registration::RegisteredTool},
};

pub(crate) type DependencyValue = Arc<dyn Any + Send + Sync>;
type DefaultDependencies = dyn Fn() -> DependencyValue + Send + Sync;
// Erased registrations use exact TypeIds, including for function pointer types.
type Invariant<D, O> = PhantomData<fn(D, O) -> (D, O)>;

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum BuildError {
    #[error("agent identity is empty")]
    EmptyAgentId,
    #[error("invalid subagent edge declaration")]
    InvalidChildEdge,
    #[error("duplicate immediate subagent name")]
    DuplicateChildName,
    #[error("authored subagent graph contains a cycle")]
    ChildCycle,
    #[error("invalid model selector in definition")]
    InvalidModelSelector,
    #[error("expected one output contract, found {0}")]
    OutputContracts(usize),
    #[error("invalid structured output declaration")]
    InvalidOutputSchema,
    #[error("invalid static tool registration")]
    InvalidToolRegistration,
    #[error("expected one cost policy, found {0}")]
    CostPolicies(usize),
    #[cfg(feature = "otel")]
    #[error("expected at most one OpenTelemetry registration, found {0}")]
    OtelRegistrations(usize),
    #[error("capability identity is empty")]
    EmptyCapabilityId,
    #[error("duplicate capability {0:?}")]
    DuplicateCapability(CapabilityId),
    #[error("capability {owner:?} requires absent capability {dependency:?}")]
    MissingDependency {
        owner: CapabilityId,
        dependency: CapabilityId,
    },
    #[error("capability {owner:?} repeats dependency {dependency:?}")]
    DuplicateDependency {
        owner: CapabilityId,
        dependency: CapabilityId,
    },
    #[error("capability {0:?} depends on itself")]
    SelfDependency(CapabilityId),
    #[error("capability dependencies contain a cycle")]
    DependencyCycle,
    #[error("capability {0:?} claims a reserved identity without its role")]
    ReservedCapability(CapabilityId),
}

/// A typed view over the same reusable, erased definition used by a Host.
///
/// Dependency and output types must match their registrations exactly.
///
/// ```compile_fail
/// use owlagent_harness::Agent;
/// fn widen_output(value: Agent<(), for<'a> fn(&'a str)>) -> Agent<(), fn(&'static str)> {
///     value
/// }
/// ```
/// ```compile_fail
/// use owlagent_harness::Agent;
/// fn change_dependencies(value: Agent<fn(&'static str), String>) -> Agent<for<'a> fn(&'a str), String> {
///     value
/// }
/// ```
pub struct Agent<D = (), O = String> {
    definition: AgentDefinition,
    marker: Invariant<D, O>,
}

impl<D, O> Clone for Agent<D, O> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
            marker: PhantomData,
        }
    }
}

impl<D, O: Any + Send + Sync> Agent<D, O> {
    #[must_use]
    pub fn definition(&self) -> &AgentDefinition {
        &self.definition
    }

    /// # Errors
    /// Returns the safe failure for an absent, mismatched or invalid output candidate.
    pub async fn validate_output(
        &self,
        candidate: Option<OutputCandidate>,
    ) -> Result<O, SafeFailure> {
        let output = self.definition.validate_output(candidate).await?;
        match output.into_typed() {
            Ok(value) => Ok(value),
            Err(_) => unreachable!("the typed builder only registers output contracts for O"),
        }
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> Agent<D, O> {
    /// Start a typed definition. `String` output defaults to the text contract.
    pub fn builder(id: impl Into<String>) -> HarnessBuilder<D, O> {
        HarnessBuilder::new(id)
    }

    #[must_use]
    pub fn stream(
        &self,
        deps: D,
        input: RunInput,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> HarnessRunStream<O> {
        crate::run::start(
            &self.definition,
            crate::run::RunStart::Fresh(input),
            bindings.with_dependencies(deps),
            overrides,
            crate::run::typed::<O>,
        )
    }

    /// Bind one duplex Run. Poll the returned stream while using its manual input handle.
    #[cfg(feature = "realtime")]
    #[must_use]
    pub fn live(
        &self,
        deps: D,
        input: RunInput,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
        live_model: Arc<owlagent_model::realtime::CodexLiveModel>,
        desktop: Option<crate::realtime::LiveDesktopConfig>,
    ) -> crate::realtime::LiveSession<O> {
        let (start, handle) = crate::run::realtime::LiveStart::new(live_model, desktop);
        let stream = crate::run::start(
            &self.definition,
            crate::run::RunStart::Realtime(input, start),
            bindings.with_dependencies(deps),
            overrides,
            crate::run::typed::<O>,
        );
        crate::run::realtime::LiveSession::new(stream, handle)
    }

    #[must_use]
    pub fn stream_from(
        &self,
        deps: D,
        request: crate::checkpoint::RestoreRequest,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> HarnessRunStream<O> {
        crate::run::start(
            &self.definition,
            crate::run::RunStart::Restore(request),
            bindings.with_dependencies(deps),
            overrides,
            crate::run::typed::<O>,
        )
    }

    pub fn run_from(
        &self,
        deps: D,
        request: crate::checkpoint::RestoreRequest,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> impl Future<Output = Result<HarnessRunResult<O>, StreamTruncated>> + Send + 'static {
        self.stream_from(deps, request, bindings, overrides)
            .collect()
    }

    /// The returned future owns its stream; borrowed Model resolution ends before it is created.
    pub fn run(
        &self,
        deps: D,
        input: RunInput,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> impl Future<Output = Result<HarnessRunResult<O>, StreamTruncated>> + Send + 'static {
        self.stream(deps, input, bindings, overrides).collect()
    }
}

#[derive(Clone)]
pub struct AgentDefinition(pub(crate) Arc<AgentCore>);

pub(crate) struct AgentCore {
    pub(crate) id: String,
    pub(crate) children: BTreeMap<String, crate::subagents::ChildEdge>,
    pub(crate) instructions: String,
    pub(crate) max_output_retries: u32,
    pub(crate) dependency_type: TypeId,
    pub(crate) default_dependencies: Option<Box<DefaultDependencies>>,
    pub(crate) models: ModelRequirements,
    pub(crate) output: ErasedOutputContract,
    pub(crate) limits: RunLimits,
    pub(crate) capabilities: Vec<FrozenCapability>,
    pub(crate) cost: ModelCostPolicy,
    #[cfg(feature = "otel")]
    pub(crate) otel: Option<Arc<crate::otel::Signals>>,
    pub(crate) tools: Vec<RegisteredTool>,
    pub(crate) tool_overrides: BTreeMap<String, ToolOverride>,
    pub(crate) permissions: ToolPermissions,
    pub(crate) review_policy: ReviewPolicy,
}

impl AgentDefinition {
    #[must_use]
    pub fn id(&self) -> &str {
        &self.0.id
    }
    #[must_use]
    pub fn instructions(&self) -> &str {
        &self.0.instructions
    }
    #[must_use]
    pub fn output_schema(&self) -> &OutputSchema {
        &self.0.output.schema
    }
    #[must_use]
    pub fn requirements(&self) -> &ModelRequirements {
        &self.0.models
    }
    #[must_use]
    pub fn limits(&self) -> &RunLimits {
        &self.0.limits
    }

    pub fn child_edges(&self) -> impl Iterator<Item = &crate::subagents::ChildEdge> {
        self.0.children.values()
    }

    pub fn capability_ids(&self) -> impl Iterator<Item = &CapabilityId> {
        self.0.capabilities.iter().map(|capability| &capability.id)
    }

    #[must_use]
    pub fn evaluate_cost(&self, input: &ModelCostInput) -> ModelCostQuote {
        self.0.cost.evaluate(input)
    }

    /// # Errors
    /// Returns the safe failure for an absent, mismatched or invalid output candidate.
    pub async fn validate_output(
        &self,
        candidate: Option<OutputCandidate>,
    ) -> Result<AcceptedOutput, SafeFailure> {
        self.0.output.accept(candidate).await
    }

    /// Validate a replacement before discarding the accepted candidate. Extracting an
    /// unchanged candidate is a view operation and never repeats validation.
    ///
    /// # Errors
    /// Returns the replacement’s validation failure and leaves `accepted` unchanged.
    pub async fn replace_output(
        &self,
        accepted: &mut AcceptedOutput,
        replacement: OutputCandidate,
    ) -> Result<(), SafeFailure> {
        *accepted = self.validate_output(Some(replacement)).await?;
        Ok(())
    }

    #[must_use]
    pub fn stream_erased(
        &self,
        input: RunInput,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> HarnessRunStream<AcceptedOutput> {
        crate::run::start(
            self,
            crate::run::RunStart::Fresh(input),
            bindings,
            overrides,
            std::convert::identity,
        )
    }

    pub fn run_erased(
        &self,
        input: RunInput,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> impl Future<Output = Result<HarnessRunResult<AcceptedOutput>, StreamTruncated>> + Send + 'static
    {
        self.stream_erased(input, bindings, overrides).collect()
    }

    #[must_use]
    pub fn stream_erased_from(
        &self,
        request: crate::checkpoint::RestoreRequest,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> HarnessRunStream<AcceptedOutput> {
        crate::run::start(
            self,
            crate::run::RunStart::Restore(request),
            bindings,
            overrides,
            std::convert::identity,
        )
    }

    pub fn run_erased_from(
        &self,
        request: crate::checkpoint::RestoreRequest,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> impl Future<Output = Result<HarnessRunResult<AcceptedOutput>, StreamTruncated>> + Send + 'static
    {
        self.stream_erased_from(request, bindings, overrides)
            .collect()
    }

    pub(crate) fn bind(
        &self,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
        previous: &CapabilityState,
    ) -> Result<BoundRun, SafeFailure> {
        BoundRun::bind(self.clone(), bindings, overrides, previous)
    }
}

/// Collects declarations; `build` freezes them or rejects the complete composition.
///
/// Dependency and output types must match their registrations exactly.
///
/// ```compile_fail
/// use owlagent_harness::HarnessBuilder;
/// fn widen_output(value: HarnessBuilder<(), for<'a> fn(&'a str)>) -> HarnessBuilder<(), fn(&'static str)> {
///     value
/// }
/// ```
/// ```compile_fail
/// use owlagent_harness::HarnessBuilder;
/// fn change_dependencies(value: HarnessBuilder<fn(&'static str), String>) -> HarnessBuilder<for<'a> fn(&'a str), String> {
///     value
/// }
/// ```
#[must_use]
pub struct HarnessBuilder<D = (), O = String> {
    id: String,
    instructions: String,
    default_dependencies: Option<Box<DefaultDependencies>>,
    models: ModelRequirements,
    outputs: Vec<ErasedOutputContract>,
    max_output_retries: u32,
    limits: RunLimits,
    capabilities: Vec<Arc<dyn Capability>>,
    policies: Vec<ModelCostPolicy>,
    #[cfg(feature = "otel")]
    otel: Vec<crate::otel::OtelConfig>,
    tools: Vec<RegisteredTool>,
    tool_overrides: BTreeMap<String, ToolOverride>,
    permissions: ToolPermissions,
    review_policy: ReviewPolicy,
    marker: Invariant<D, O>,
    children: Vec<crate::subagents::ChildEdge>,
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> HarnessBuilder<D, O> {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            instructions: String::new(),
            default_dependencies: None,
            models: ModelRequirements::default(),
            outputs: Vec::new(),
            max_output_retries: 0,
            limits: RunLimits::default(),
            capabilities: Vec::new(),
            policies: Vec::new(),
            #[cfg(feature = "otel")]
            otel: Vec::new(),
            tools: Vec::new(),
            tool_overrides: BTreeMap::new(),
            permissions: ToolPermissions::default(),
            review_policy: ReviewPolicy::default(),
            marker: PhantomData,
            children: Vec::new(),
        }
    }

    pub fn child(mut self, edge: crate::subagents::ChildEdge) -> Self {
        self.children.push(edge);
        self
    }

    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = instructions.into();
        self
    }

    pub fn default_dependencies(mut self, factory: impl Fn() -> D + Send + Sync + 'static) -> Self {
        self.default_dependencies = Some(Box::new(move || Arc::new(factory())));
        self
    }

    pub fn model_requirements(mut self, requirements: ModelRequirements) -> Self {
        self.models = requirements;
        self
    }

    pub fn limits(mut self, limits: RunLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn max_output_retries(mut self, count: u32) -> Self {
        self.max_output_retries = count;
        self
    }

    pub fn output(mut self, contract: OutputContract<O>) -> Self {
        self.outputs.push(contract.erased);
        self
    }

    pub fn cost_policy(mut self, policy: ModelCostPolicy) -> Self {
        self.policies.push(policy);
        self
    }

    /// Registers one Host-owned OpenTelemetry configuration.
    #[cfg(feature = "otel")]
    pub fn otel(mut self, config: crate::otel::OtelConfig) -> Self {
        self.otel.push(config);
        self
    }

    pub fn capability(mut self, capability: Arc<dyn Capability>) -> Self {
        self.capabilities.push(capability);
        self
    }

    pub fn tool(mut self, tool: Tool<D>) -> Self {
        self.tools.push(tool.erased);
        self
    }

    pub fn tool_override(mut self, identity: impl Into<String>, rule: ToolOverride) -> Self {
        self.tool_overrides.insert(identity.into(), rule);
        self
    }

    pub fn tool_permissions(mut self, permissions: ToolPermissions) -> Self {
        self.permissions = permissions;
        self
    }

    pub fn tool_review_policy(mut self, policy: ReviewPolicy) -> Self {
        self.review_policy = policy;
        self
    }

    /// # Errors
    /// Rejects invalid identities, selections, dependency graphs, schemas and exclusive slots.
    #[expect(
        clippy::too_many_lines,
        reason = "validate and freeze the complete authored definition in order"
    )]
    pub fn build(self) -> Result<Agent<D, O>, BuildError> {
        if self.id.is_empty() {
            return Err(BuildError::EmptyAgentId);
        }
        if !self
            .models
            .default
            .iter()
            .chain(&self.models.allowed_overrides)
            .all(crate::run::valid_selector)
        {
            return Err(BuildError::InvalidModelSelector);
        }
        let output_count = self.outputs.len();
        let output = if output_count == 0 && TypeId::of::<O>() == TypeId::of::<String>() {
            OutputContract::text().erased
        } else {
            let [output]: [_; 1] = self
                .outputs
                .try_into()
                .map_err(|_| BuildError::OutputContracts(output_count))?;
            output
        };
        if matches!(&output.schema, OutputSchema::Json(schema) if !(schema.is_object() || schema.is_boolean()))
        {
            return Err(BuildError::InvalidOutputSchema);
        }
        if let OutputSchema::Tools {
            declarations,
            forced_choice,
        } = &output.schema
            && (declarations.is_empty()
                || declarations.iter().any(|tool| !tool.schema.is_object())
                || forced_choice
                    .as_ref()
                    .is_some_and(|name| !declarations.iter().any(|tool| &tool.name == name)))
        {
            return Err(BuildError::InvalidOutputSchema);
        }
        if self
            .tools
            .iter()
            .any(|tool| tool.check().is_err() || tool.declaration.name.is_empty())
        {
            return Err(BuildError::InvalidToolRegistration);
        }
        let children = crate::subagents::roster(&self.id, self.children)?;
        let mut policies = self.policies;
        let mut capabilities = Vec::with_capacity(self.capabilities.len());
        for hooks in self.capabilities {
            let id = hooks.id().clone();
            if id.as_str().is_empty() {
                return Err(BuildError::EmptyCapabilityId);
            }
            if matches!(
                id.as_str(),
                "owlagent.usage"
                    | crate::tools::surface::NATIVE_OWNER
                    | crate::subagents::DELEGATION_OWNER
            ) {
                return Err(BuildError::ReservedCapability(id));
            }
            match hooks.model_cost_policy() {
                Some(policy) => policies.push(policy),
                None if id.as_str() == MODEL_COST_CAPABILITY_ID => {
                    return Err(BuildError::ReservedCapability(id));
                }
                None => {}
            }
            capabilities.push(FrozenCapability {
                id,
                dependencies: hooks.dependencies().to_vec(),
                requirements: hooks.requirements(),
                codec: hooks.state_codec().map(FrozenCodec::new),
                hooks,
            });
        }
        if !children.is_empty() {
            let hooks = Arc::new(crate::subagents::DelegationCapability::default());
            capabilities.push(FrozenCapability {
                id: hooks.id().clone(),
                requirements: hooks.requirements(),
                dependencies: Vec::new(),
                codec: None,
                hooks,
            });
        }
        let capabilities = stable_order(capabilities)?;
        let policy_count = policies.len();
        let [cost]: [_; 1] = policies
            .try_into()
            .map_err(|_| BuildError::CostPolicies(policy_count))?;
        #[cfg(feature = "otel")]
        let otel = {
            let mut configs = self.otel;
            if configs.len() > 1 {
                return Err(BuildError::OtelRegistrations(configs.len()));
            }
            configs.pop().and_then(crate::otel::OtelConfig::resolve)
        };
        let definition = AgentDefinition(Arc::new(AgentCore {
            id: self.id,
            children,
            instructions: self.instructions,
            max_output_retries: self.max_output_retries,
            dependency_type: TypeId::of::<D>(),
            default_dependencies: self.default_dependencies,
            models: self.models,
            limits: self.limits,
            output,
            capabilities,
            cost,
            #[cfg(feature = "otel")]
            otel,
            tools: self.tools,
            tool_overrides: self.tool_overrides,
            permissions: self.permissions,
            review_policy: self.review_policy,
        }));
        Ok(Agent {
            definition,
            marker: PhantomData,
        })
    }
}

impl<D: Any + Send + Sync> HarnessBuilder<D, String> {
    pub fn text_output(self) -> Self {
        self.output(OutputContract::text())
    }
}
