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
        BoundRun, ModelRequirements, RunBindings, RunInput, RunLimits, RunOverrides, RunResult,
        RunStream, StreamTruncated,
    },
    tools::{ReviewPolicy, Tool, ToolOverride, ToolPermissions, registration::RegisteredTool},
};

struct InventoryLayer {
    id: CapabilityId,
    hooks: Arc<crate::capability::Hooks>,
}
impl Capability for InventoryLayer {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn bind(
        self: Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> Result<crate::capability::Binding, SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self.hooks.clone()))
    }
}

pub(crate) type DependencyValue = Arc<dyn Any + Send + Sync>;
type DefaultDependencies = dyn Fn() -> DependencyValue + Send + Sync;
// Erased registrations use exact TypeIds, including for function pointer types.
type Invariant<D, O> = PhantomData<fn(D, O) -> (D, O)>;

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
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
    #[error("invalid static tool registration {name:?}: {reason}")]
    InvalidToolRegistration {
        name: String,
        #[source]
        reason: Box<SafeFailure>,
    },
    #[error("expected at most one explicit cost policy, found {0}")]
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

impl Agent<(), String> {
    /// Start a definition with unit dependencies and text output.
    pub fn builder(id: impl Into<String>) -> AgentBuilder {
        AgentBuilder::new(id)
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> Agent<D, O> {
    pub fn run(&self, input: impl Into<RunInput>) -> crate::run::RunBuilder<D, O> {
        crate::run::RunBuilder::new(self.definition.clone(), input.into())
    }

    /// Prepare a continuation that must be bound to fresh Host authority.
    pub fn resume(
        &self,
        request: crate::checkpoint::RestoreRequest,
    ) -> crate::run::RunBuilder<D, O, crate::checkpoint::RestoreRequest> {
        crate::run::RunBuilder::new(self.definition.clone(), request)
    }

    /// Open a fresh duplex socket from an authorized closed checkpoint.
    #[cfg(feature = "realtime")]
    pub fn resume_live(
        &self,
        request: crate::checkpoint::RestoreRequest,
        model: Arc<dyn owlagent_model::realtime::RealtimeModel>,
    ) -> crate::run::LiveRunBuilder<D, O, crate::checkpoint::RestoreRequest> {
        crate::run::LiveRunBuilder::new(self.definition.clone(), request, model)
    }

    /// Start a duplex Run. Bind the builder to a Host, then poll its stream while using its input handle.
    #[cfg(feature = "realtime")]
    pub fn live(
        &self,
        input: impl Into<RunInput>,
        realtime_model: Arc<dyn owlagent_model::realtime::RealtimeModel>,
    ) -> crate::run::LiveRunBuilder<D, O> {
        crate::run::LiveRunBuilder::new(self.definition.clone(), input.into(), realtime_model)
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
    pub(crate) settings: crate::run::ModelSettingsPatch,
    pub(crate) native_tools: Vec<owlagent_model::ToolDefinition>,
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
    pub fn model_requirements(&self) -> &ModelRequirements {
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
        self.0
            .output
            .accept(candidate)
            .await
            .map_err(super::OutputIssue::into_failure)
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
    ) -> RunStream<AcceptedOutput> {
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
    ) -> impl Future<Output = Result<RunResult<AcceptedOutput>, StreamTruncated>> + Send + 'static
    {
        self.stream_erased(input, bindings, overrides).collect()
    }

    #[must_use]
    pub fn stream_erased_from(
        &self,
        request: crate::checkpoint::RestoreRequest,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> RunStream<AcceptedOutput> {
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
    ) -> impl Future<Output = Result<RunResult<AcceptedOutput>, StreamTruncated>> + Send + 'static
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
/// use owlagent_harness::AgentBuilder;
/// fn widen_output(value: AgentBuilder<(), for<'a> fn(&'a str)>) -> AgentBuilder<(), fn(&'static str)> {
///     value
/// }
/// ```
/// ```compile_fail
/// use owlagent_harness::AgentBuilder;
/// fn change_dependencies(value: AgentBuilder<fn(&'static str), String>) -> AgentBuilder<for<'a> fn(&'a str), String> {
///     value
/// }
/// ```
#[must_use]
pub struct AgentBuilder<D = (), O = String> {
    id: String,
    instructions: String,
    default_dependencies: Option<Box<DefaultDependencies>>,
    models: ModelRequirements,
    settings: crate::run::ModelSettingsPatch,
    native_tools: Vec<owlagent_model::ToolDefinition>,
    outputs: Vec<ErasedOutputContract>,
    max_output_retries: Option<u32>,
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

impl AgentBuilder<(), String> {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            instructions: String::new(),
            default_dependencies: None,
            models: ModelRequirements::default(),
            settings: crate::run::ModelSettingsPatch::default(),
            native_tools: Vec::new(),
            outputs: Vec::new(),
            max_output_retries: None,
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
}

impl<O: Any + Send + Sync> AgentBuilder<(), O> {
    /// Select a dependency type before registering tools that use it.
    pub fn deps<D: Any + Send + Sync>(mut self) -> AgentBuilder<D, O> {
        self.default_dependencies = None;
        self.retype()
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> AgentBuilder<D, O> {
    fn retype<NewD, NewO>(self) -> AgentBuilder<NewD, NewO> {
        AgentBuilder {
            id: self.id,
            instructions: self.instructions,
            default_dependencies: self.default_dependencies,
            models: self.models,
            settings: self.settings,
            native_tools: self.native_tools,
            outputs: self.outputs,
            max_output_retries: self.max_output_retries,
            limits: self.limits,
            capabilities: self.capabilities,
            policies: self.policies,
            #[cfg(feature = "otel")]
            otel: self.otel,
            tools: self.tools,
            tool_overrides: self.tool_overrides,
            permissions: self.permissions,
            review_policy: self.review_policy,
            marker: PhantomData,
            children: self.children,
        }
    }

    /// Register a child with task-only projection and an authority label equal to its edge name.
    /// The Host still decides whether that child can run.
    pub fn subagent<ChildD, ChildO>(
        self,
        name: impl Into<String>,
        child: &Agent<ChildD, ChildO>,
    ) -> Self
    where
        ChildO: Any + Send + Sync,
    {
        let name = name.into();
        let definition = child.definition();
        let schema = match definition.output_schema() {
            OutputSchema::Text => serde_json::json!(["text"]),
            OutputSchema::Json(schema) => serde_json::json!(["json", schema]),
            OutputSchema::Tools {
                declarations,
                forced_choice,
            } => serde_json::json!(["tools", declarations, forced_choice]),
        };
        let compatibility = crate::checkpoint::CheckpointCompatibility {
            definition: definition.id().to_owned(),
            output: crate::schema::fingerprint(&schema),
        };
        self.subagent_edge(crate::subagents::ChildEdge::new(
            name.clone(),
            definition.clone(),
            compatibility,
            name,
        ))
    }

    pub fn subagent_edge(mut self, edge: crate::subagents::ChildEdge) -> Self {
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

    pub fn model_settings(mut self, settings: crate::run::ModelSettingsPatch) -> Self {
        self.settings = settings;
        self
    }
    pub fn native_tool(
        mut self,
        name: impl Into<String>,
        kind: impl Into<String>,
        options: serde_json::Value,
    ) -> Self {
        self.native_tools
            .push(owlagent_model::ToolDefinition::Native {
                name: name.into(),
                kind: kind.into(),
                options,
            });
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

    /// Override the replacement budget: two for JSON schemas, zero for other contracts.
    pub fn max_output_retries(mut self, count: u32) -> Self {
        self.max_output_retries = Some(count);
        self
    }

    /// Select a custom output contract and its Rust type.
    pub fn output<T: Any + Send + Sync>(
        mut self,
        contract: OutputContract<T>,
    ) -> AgentBuilder<D, T> {
        self.outputs.push(contract.erased);
        self.retype()
    }

    /// Validate typed JSON output without publishing a public view.
    pub fn output_json<
        T: serde::de::DeserializeOwned + schemars::JsonSchema + Send + Sync + 'static,
    >(
        self,
    ) -> AgentBuilder<D, T> {
        self.output_json_with_view(|_| None)
    }

    /// Validate typed JSON output and publish only the supplied projection.
    pub fn output_json_with_view<
        T: serde::de::DeserializeOwned + schemars::JsonSchema + Send + Sync + 'static,
    >(
        self,
        view: impl Fn(&T) -> Option<serde_json::Value> + Send + Sync + 'static,
    ) -> AgentBuilder<D, T> {
        self.output(OutputContract::json(view))
    }

    /// Validate typed JSON output and opt into publishing the serialized value.
    pub fn output_json_public<
        T: serde::de::DeserializeOwned
            + serde::Serialize
            + schemars::JsonSchema
            + Send
            + Sync
            + 'static,
    >(
        self,
    ) -> AgentBuilder<D, T> {
        self.output_json_with_view(|value| serde_json::to_value(value).ok())
    }

    pub fn unpriced(self) -> Self {
        self.pricing(ModelCostPolicy::Disabled)
    }

    pub fn pricing(mut self, policy: impl Into<ModelCostPolicy>) -> Self {
        let policy = policy.into();
        self.policies.push(policy);
        self
    }

    /// Registers one Host-owned OpenTelemetry configuration.
    #[cfg(feature = "otel")]
    pub fn otel(mut self, config: crate::otel::OtelConfig) -> Self {
        self.otel.push(config);
        self
    }

    pub fn capability(self, capability: impl Capability + 'static) -> Self {
        self.capability_arc(Arc::new(capability))
    }

    pub fn capability_arc(mut self, capability: Arc<dyn Capability>) -> Self {
        self.capabilities.push(capability);
        self
    }

    /// Apply a presentation or restriction layer to each authorized inventory in registration order.
    pub fn tool_layer(self, layer: impl crate::tools::ToolsetLayer) -> Self {
        let id = CapabilityId::new(format!("owlagent.tool_layer.{}", self.capabilities.len()));
        self.capability(InventoryLayer {
            id,
            hooks: Arc::new(crate::capability::Hooks::new().tool_layer(layer)),
        })
    }

    pub fn tool(mut self, tool: Tool<D>) -> Self {
        self.tools.push(tool.erased);
        self
    }

    pub fn toolset(mut self, toolset: crate::tools::Toolset<D>) -> Self {
        self.tools.extend(toolset.0);
        self
    }

    pub fn tool_no_args<F, Fut, R>(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: crate::tools::IntoToolOutput + 'static,
    {
        self.tool(Tool::no_args(name, description, invoke))
    }

    pub fn tool_fn<A, F, Fut, R>(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: serde::de::DeserializeOwned + serde::Serialize + schemars::JsonSchema + Send + 'static,
        F: Fn(A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: crate::tools::IntoToolOutput + 'static,
    {
        self.tool(Tool::from_fn(name, description, invoke))
    }

    pub fn tool_with_deps<A, F, Fut, R>(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: serde::de::DeserializeOwned + serde::Serialize + schemars::JsonSchema + Send + 'static,
        F: Fn(Arc<D>, A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: crate::tools::IntoToolOutput + 'static,
    {
        self.tool(Tool::with_deps(name, description, invoke))
    }

    pub fn tool_with_context<A, F, Fut, R>(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: serde::de::DeserializeOwned + serde::Serialize + schemars::JsonSchema + Send + 'static,
        F: Fn(Arc<D>, A, crate::tools::ToolCallContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: crate::tools::IntoToolOutput + 'static,
    {
        self.tool(Tool::with_context(name, description, invoke))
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
        if output.invalid_schema
            || matches!(&output.schema, OutputSchema::Json(schema) if !(schema.is_object() || schema.is_boolean()))
        {
            return Err(BuildError::InvalidOutputSchema);
        }
        if let OutputSchema::Tools {
            declarations,
            forced_choice,
        } = &output.schema
            && (declarations.is_empty()
                || declarations.iter().any(|tool| {
                    !tool
                        .input_schema()
                        .is_some_and(serde_json::Value::is_object)
                })
                || forced_choice
                    .as_ref()
                    .is_some_and(|name| !declarations.iter().any(|tool| tool.name() == name)))
        {
            return Err(BuildError::InvalidOutputSchema);
        }
        for tool in &self.tools {
            if let Err(reason) = tool.check_dependencies(TypeId::of::<D>()) {
                return Err(BuildError::InvalidToolRegistration {
                    name: tool.declaration.name.clone(),
                    reason: Box::new(reason),
                });
            }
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
                dependencies: hooks.requires().to_vec(),
                ordering: hooks.ordering(),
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
                ordering: crate::capability::Ordering::default(),
                codec: None,
                hooks,
            });
        }
        let capabilities = stable_order(capabilities)?;
        if policies.len() > 1 {
            return Err(BuildError::CostPolicies(policies.len()));
        }
        let cost = policies.pop().unwrap_or(ModelCostPolicy::Disabled);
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
            max_output_retries: self.max_output_retries.unwrap_or(match output.schema {
                OutputSchema::Json(_) => 2,
                _ => 0,
            }),
            dependency_type: TypeId::of::<D>(),
            default_dependencies: self.default_dependencies,
            models: self.models,
            settings: self.settings,
            native_tools: self.native_tools,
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

impl<D: Any + Send + Sync> AgentBuilder<D, String> {
    pub fn output_text(self) -> Self {
        self.output(OutputContract::text())
    }
}
