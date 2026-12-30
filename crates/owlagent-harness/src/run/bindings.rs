use crate::capability::media::{
    FileMediaReader, MediaDisclosure, MediaKind, MediaProjection, MediaUrlFetcher, NativeImageSaver,
};

use std::{
    any::Any,
    collections::BTreeMap,
    future::pending,
    sync::{Arc, Mutex},
    time::Instant,
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    CostCatalog, ErrorKind, HistoryScope, ModelCallId, RetryHint, RunId, SafeFailure,
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, GenerationAdmission, GenerationAdmissionRequest,
    GenerationBinding, ModelAdapter, ModelProfile, ModelRoute, ModelSelector, NewGenerationReason,
    ProviderFileAuthorizer,
};
use owlagent_storage::{object::ObjectStore, state::StateBlobStore};

#[cfg(any(test, feature = "testing"))]
use super::execution::PreparedBatch;
use super::{
    BudgetUsage, HostConfiguration, RunConfiguration, boundary::BoundaryBindings,
    configuration::binding_failure,
};
use crate::checkpoint::{
    BoundarySink, CheckpointCompatibility, PublicationSelection, RestoreAuthority,
};
use crate::environment::{Environment, EnvironmentController, EnvironmentOwner, MountCatalog};
use crate::tools::{
    AdmissionKey, EffectGate, EffectTarget, ModelToolReviewer, ObjectExport, ThreadOrdering,
    ToolExecutionRuntime,
};
use crate::usage::{Reporters, UsageDeltaReporter, UsageSnapshotReporter};
use crate::{
    capability::{CapabilityId, TypedCapabilityInput, objects},
    composition::DependencyValue,
    failure,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunIdentity {
    pub history: HistoryScope,
    pub run_id: RunId,
    pub principal: String,
}

impl RunIdentity {
    pub(crate) fn validate(&self) -> Result<(), SafeFailure> {
        if self.history.thread_id.as_str().is_empty()
            || self.history.lineage_id.as_str().is_empty()
            || self.run_id.as_str().is_empty()
            || self.principal.is_empty()
        {
            return Err(binding_failure(
                "run_identity_missing",
                "Run, history scope and principal are required.",
            ));
        }
        Ok(())
    }
}

/// The specific use presented to the current Host authority. Store owners must also
/// authorize their exact operations and references when used.
#[derive(Clone, Copy, Debug)]
pub enum RunUse<'a> {
    EnterRun,
    RequestContext,
    CompactionSummary(&'a crate::checkpoint::CompactionPatch),
    ApplyCompaction(&'a crate::checkpoint::CompactionPatch),
    AbandonRecovery(&'a crate::checkpoint::RecoveryScope),
    SkillCatalog(&'a str),
    SkillRead(&'a super::SkillRef),
    Model(&'a ModelRoute),
    Restore(&'a owlagent_core::CutId),
    Effect {
        target: &'a EffectTarget,
        method: &'a str,
        /// When present, check the original execution's current grant, not the Run writer.
        execution: Option<&'a owlagent_core::ExecutionId>,
    },
    Reconcile {
        admission: &'a AdmissionKey,
        operation: &'a owlagent_core::OperationId,
    },
    Grant {
        owner: &'a CapabilityId,
        grant: &'a str,
    },
}

pub type RunAuthority = dyn Fn(&RunIdentity, RunUse<'_>) -> bool + Send + Sync;

pub use owlagent_model::ModelBinding;

pub(crate) fn resolve_model(
    binding: ModelBinding<'_>,
    identity: &RunIdentity,
    configuration: &RunConfiguration,
    selector: ModelSelector,
    authority: &RunAuthority,
    profile_limits: &owlagent_model::ModelProfileOverride,
) -> Result<BoundModel, SafeFailure> {
    let (model, profile) = binding.resolve(
        &selector,
        configuration.limits().allowed_hosts.as_ref(),
        configuration.private_network_access(),
        |profile| authority(identity, RunUse::Model(&profile.route)),
        profile_limits,
    )?;
    Ok(BoundModel {
        selector,
        model,
        profile,
    })
}

#[derive(Clone)]
pub(crate) struct BoundModel {
    pub(crate) selector: ModelSelector,
    pub(crate) model: ModelAdapter,
    pub(crate) profile: ModelProfile,
}

#[derive(Clone, Default)]
pub(crate) struct OwnerResources {
    pub(crate) input: Option<DependencyValue>,
    pub(crate) state_store: Option<Arc<dyn StateBlobStore>>,
    pub(crate) object_store: Option<Arc<dyn ObjectStore>>,
    pub(crate) environment: Option<Environment>,
}

#[derive(Clone, Default)]
pub(crate) struct ExecutionBindings {
    pub(crate) local_only: Option<super::embedded::LocalTools>,
    pub(crate) gate: Option<Arc<dyn EffectGate>>,
    pub(crate) ordering: Option<Arc<ThreadOrdering>>,
    pub(crate) runtime: Option<Arc<dyn ToolExecutionRuntime>>,
}

/// Live values consumed by exactly one binding. Borrowed resolution is used once; no
/// resolver or catalog reference is retained in a definition or bound Run.
pub struct RunBindings<'a> {
    #[cfg(feature = "otel")]
    pub(crate) otel: crate::otel::Binding,
    pub(crate) identity: RunIdentity,
    pub(crate) cancellation: CancellationToken,
    pub(crate) authority: Arc<RunAuthority>,
    pub(crate) model: ModelBinding<'a>,
    pub(crate) fallbacks: Vec<ModelBinding<'a>>,
    pub(crate) driver_actions: bool,
    pub(crate) capability_sink: Option<Arc<crate::capability::CapabilitySink>>,
    pub(crate) native_allowed: std::collections::BTreeSet<String>,
    pub(crate) media_projection: Option<Arc<MediaProjection>>,
    pub(crate) provider_file_authorizer: Option<Arc<ProviderFileAuthorizer>>,
    pub(crate) file_media_understanding: BTreeMap<MediaKind, FileMediaReader<'a>>,
    pub(crate) media_url_fetcher: Option<Arc<dyn MediaUrlFetcher>>,
    pub(crate) native_image_saver: Option<Arc<dyn NativeImageSaver>>,
    pub(crate) generation_admission: Option<Arc<dyn GenerationAdmission>>,
    pub(crate) cost_catalog: Option<Arc<dyn CostCatalog>>,
    pub(crate) compaction: Option<Arc<super::CompactionBinding>>,
    pub(crate) capture_settled_text_prefix: bool,
    pub(crate) context_recovery: super::ContextRecoveryOptions,
    pub(crate) compaction_operator: Option<Box<super::CompactionOperator<'a>>>,
    pub(crate) request_context: Option<Arc<super::RequestContext>>,
    pub(crate) model_recovery: Option<super::ModelRecoveryPolicy>,
    pub(crate) reporters: Reporters,
    pub(crate) checkpoint: BoundaryBindings,
    pub(crate) inline_approver: Option<Arc<crate::subagents::InlineApprover>>,
    pub(crate) inline_host: Option<Arc<dyn crate::subagents::InlineHost>>,
    pub(crate) subagent_operator: Option<crate::subagents::Operator>,
    pub(crate) execution: ExecutionBindings,
    pub(crate) dependencies: Option<DependencyValue>,
    pub(crate) host: HostConfiguration,
    pub(crate) parent: Option<&'a RunConfiguration>,
    pub(crate) resources: BTreeMap<CapabilityId, OwnerResources>,
    pub(crate) environment: Option<EnvironmentOwner>,
    pub(crate) borrowed_environment: Option<Environment>,
    #[cfg(any(test, feature = "testing"))]
    pub(crate) prepared_fixture: Option<PreparedBatch>,
    pub(crate) reviewer: Option<ModelToolReviewer>,
    pub(crate) code_reviewer: Option<Arc<dyn crate::tools::ToolReviewer>>,
    #[cfg(feature = "codeact")]
    pub(crate) codeact_approval: Option<Arc<crate::capability::codeact::CodeActApproval>>,
    pub(crate) object_exports: BTreeMap<CapabilityId, Arc<ObjectExport>>,
    #[cfg(feature = "browser")]
    pub(crate) browsers: Option<Arc<crate::browser::BrowserCatalog>>,
    #[cfg(feature = "browser")]
    pub(crate) browser_approval: Option<Arc<crate::capability::browser::BrowserApproval>>,
}

impl<'a> RunBindings<'a> {
    #[cfg(feature = "codeact")]
    #[must_use]
    pub fn with_codeact_runtime(
        self,
        runtime: Arc<dyn crate::capability::codeact::CodeActRuntime>,
    ) -> Self {
        self.with_erased_capability_input(
            CapabilityId::new(crate::capability::codeact::ID),
            runtime,
        )
    }

    #[cfg(feature = "codeact")]
    #[must_use]
    pub fn with_codeact_approval(
        mut self,
        approve: Arc<crate::capability::codeact::CodeActApproval>,
    ) -> Self {
        self.codeact_approval = Some(approve);
        self
    }

    #[must_use]
    pub fn identity(&self) -> &RunIdentity {
        &self.identity
    }

    pub fn new(
        identity: RunIdentity,
        model: ModelBinding<'a>,
        authority: Arc<RunAuthority>,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            #[cfg(feature = "otel")]
            otel: crate::otel::Binding::default(),
            identity,
            cancellation,
            authority,
            model,
            media_projection: None,
            provider_file_authorizer: None,
            file_media_understanding: BTreeMap::new(),
            media_url_fetcher: None,
            native_image_saver: None,
            generation_admission: None,
            cost_catalog: None,
            compaction: None,
            capture_settled_text_prefix: false,
            context_recovery: super::ContextRecoveryOptions::default(),
            compaction_operator: None,
            request_context: None,
            model_recovery: None,
            fallbacks: Vec::new(),
            native_allowed: std::collections::BTreeSet::default(),
            driver_actions: true,
            capability_sink: None,
            reporters: Reporters::default(),
            checkpoint: BoundaryBindings::default(),
            inline_approver: None,
            inline_host: None,
            subagent_operator: None,
            execution: ExecutionBindings::default(),
            #[cfg(any(test, feature = "testing"))]
            prepared_fixture: None,
            reviewer: None,
            code_reviewer: None,
            #[cfg(feature = "codeact")]
            codeact_approval: None,
            object_exports: BTreeMap::new(),
            #[cfg(feature = "browser")]
            browsers: None,
            #[cfg(feature = "browser")]
            browser_approval: None,
            dependencies: None,
            host: HostConfiguration::default(),
            parent: None,
            resources: BTreeMap::new(),
            environment: None,
            borrowed_environment: None,
        }
    }

    /// Bind current read-only authority for explicit provider-owned file locators.
    #[must_use]
    pub fn with_provider_file_authorizer(mut self, authorize: Arc<ProviderFileAuthorizer>) -> Self {
        self.provider_file_authorizer = Some(authorize);
        self
    }

    #[must_use]
    pub fn with_media_projection(mut self, policy: MediaProjection) -> Self {
        self.media_projection = Some(Arc::new(policy));
        self
    }

    #[must_use]
    pub fn with_file_media_understanding(
        mut self,
        kind: MediaKind,
        reader: FileMediaReader<'a>,
    ) -> Self {
        self.file_media_understanding.insert(kind, reader);
        self
    }

    #[must_use]
    pub fn with_media_url_fetcher(mut self, fetcher: Arc<dyn MediaUrlFetcher>) -> Self {
        self.media_url_fetcher = Some(fetcher);
        self
    }

    #[must_use]
    pub fn with_native_image_saver(mut self, saver: Arc<dyn NativeImageSaver>) -> Self {
        self.native_image_saver = Some(saver);
        self
    }

    /// Opt into private, process-local settled text capture for this Run.
    #[must_use]
    pub fn with_settled_text_prefix(mut self) -> Self {
        self.capture_settled_text_prefix = true;
        self
    }

    #[must_use]
    pub fn with_compaction(mut self, compaction: super::CompactionBinding) -> Self {
        self.compaction = Some(Arc::new(compaction));
        self
    }

    #[must_use]
    pub fn with_context_recovery(mut self, options: super::ContextRecoveryOptions) -> Self {
        self.context_recovery = options;
        self
    }

    #[must_use]
    pub fn with_compaction_operator(mut self, operator: super::CompactionOperator<'a>) -> Self {
        self.compaction_operator = Some(Box::new(operator));
        self
    }

    #[must_use]
    pub fn with_request_context(mut self, context: super::RequestContext) -> Self {
        self.request_context = Some(Arc::new(context));
        self
    }

    #[must_use]
    pub fn with_tool_reviewer(mut self, reviewer: Arc<dyn crate::tools::ToolReviewer>) -> Self {
        self.reviewer = None;
        self.code_reviewer = Some(reviewer);
        self
    }
    #[must_use]
    pub fn with_model_reviewer(mut self, reviewer: ModelToolReviewer) -> Self {
        self.code_reviewer = None;
        self.reviewer = Some(reviewer);
        self
    }

    /// Bind the agent's static tools to an object export catalog.
    #[must_use]
    pub fn with_tool_object_export(self, export: ObjectExport) -> Self {
        self.with_owner_object_export(
            CapabilityId::new(crate::tools::surface::NATIVE_OWNER),
            export,
        )
    }

    /// Bind the object-store capability's dedicated store and export catalog.
    #[must_use]
    pub fn with_object_store_export(self, export: ObjectExport) -> Self {
        self.with_owner_object_export(CapabilityId::new(objects::ID), export)
    }

    #[must_use]
    pub fn with_owner_object_export(mut self, owner: CapabilityId, export: ObjectExport) -> Self {
        self.resources
            .entry(owner.clone())
            .or_default()
            .object_store
            .get_or_insert_with(|| export.store.clone());
        self.object_exports.insert(owner, Arc::new(export));
        self
    }

    /// Bind a mount catalog without retaining the Host controller.
    #[must_use]
    pub fn with_mounts(self, catalog: MountCatalog) -> Self {
        self.bind_mounts(catalog).0
    }

    /// Consume the catalog into one Run and return the separate Host-only controller.
    #[must_use]
    pub fn bind_mounts(mut self, catalog: MountCatalog) -> (Self, EnvironmentController) {
        let (owner, controller) = catalog.bind();
        self.environment = Some(owner);
        self.borrowed_environment = None;
        (self, controller)
    }

    /// Bind an explicitly narrowed parent view without acquiring ownership or portable state.
    ///
    /// # Errors
    /// An unrestricted parent view cannot be bound into another Run.
    pub fn with_borrowed_environment(mut self, view: Environment) -> Result<Self, SafeFailure> {
        if !view.is_borrowed() {
            return Err(crate::environment::EnvironmentError::Denied.safe());
        }
        self.borrowed_environment = Some(view.for_run());
        self.environment = None;
        Ok(self)
    }

    #[cfg(feature = "browser")]
    #[must_use]
    pub fn with_browsers(mut self, catalog: crate::browser::BrowserCatalog) -> Self {
        self.browsers = Some(Arc::new(catalog));
        self
    }

    #[cfg(feature = "browser")]
    #[must_use]
    pub fn with_browser_approval(
        mut self,
        approval: Arc<crate::capability::browser::BrowserApproval>,
    ) -> Self {
        self.browser_approval = Some(approval);
        self
    }

    /// Bind a file-only local workspace with the standard mount checks.
    /// # Errors
    /// Rejects paths that do not identify an existing local directory.
    pub fn with_workspace(
        self,
        path: impl AsRef<std::path::Path>,
    ) -> crate::environment::Result<Self> {
        Ok(self.with_mounts(
            crate::environment::direct_local::LocalEnvironmentSource::workspace(path)?,
        ))
    }

    #[must_use]
    pub fn with_execution_guards(
        self,
        ordering: Arc<ThreadOrdering>,
        gate: Arc<dyn EffectGate>,
    ) -> Self {
        self.with_thread_ordering(ordering).with_effect_gate(gate)
    }

    #[must_use]
    pub fn with_checkpoint(self, binding: super::CheckpointBinding) -> Self {
        self.with_publication_selection(binding.selection)
            .with_checkpoint_compatibility(binding.compatibility)
            .with_boundary_sink(binding.sink)
            .with_checkpoint_store(binding.store)
    }

    #[must_use]
    pub fn with_thread_ordering(mut self, ordering: Arc<ThreadOrdering>) -> Self {
        self.execution.ordering = Some(ordering);
        self
    }

    #[must_use]
    pub fn with_inline_approver(mut self, approve: Arc<crate::subagents::InlineApprover>) -> Self {
        self.inline_approver = Some(approve);
        self
    }

    #[must_use]
    pub fn with_inline_host(mut self, host: Arc<dyn crate::subagents::InlineHost>) -> Self {
        self.inline_host = Some(host);
        self
    }

    #[must_use]
    pub fn with_subagent_operator(
        mut self,
        operator: Arc<dyn crate::subagents::SubagentOperator>,
    ) -> Self {
        self.subagent_operator = Some(operator);
        self
    }

    #[must_use]
    pub fn with_effect_gate(mut self, gate: Arc<dyn EffectGate>) -> Self {
        self.execution.gate = Some(gate);
        self
    }

    #[must_use]
    pub fn with_tool_execution_runtime(mut self, runtime: Arc<dyn ToolExecutionRuntime>) -> Self {
        self.execution.runtime = Some(runtime);
        self
    }

    /// Replace the entire Host policy, including ceilings and required checks.
    #[must_use]
    pub fn replace_host_configuration(mut self, host: HostConfiguration) -> Self {
        self.host = host;
        self
    }

    /// Intersect additional limits, preserving every other Host requirement.
    #[must_use]
    pub fn restrict_host_limits(mut self, limits: &super::RunLimits) -> Self {
        self.host.limits.intersect(limits);
        self
    }

    #[must_use]
    pub fn with_parent_configuration(mut self, parent: &'a RunConfiguration) -> Self {
        self.parent = Some(parent);
        self
    }

    /// Set a Host-approved trace session identifier (up to 256 bytes, no control characters).
    /// Invalid values are omitted. The effective trace policy still controls disclosure.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn with_otel_session_id(mut self, session_id: impl AsRef<str>) -> Self {
        self.otel.session_id = crate::otel::valid_session_id(session_id.as_ref()).map(Arc::from);
        self
    }

    /// Parent this Run explicitly; ambient OpenTelemetry context is never consulted.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn with_otel_parent(mut self, parent: opentelemetry::Context) -> Self {
        self.otel.lineage = crate::otel::Lineage::Parent(parent);
        self
    }

    /// Start an independent Run with at most one link to its async delegating tool.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn with_otel_link(mut self, link: Option<opentelemetry::trace::SpanContext>) -> Self {
        self.otel.lineage = crate::otel::Lineage::Async(link);
        self
    }

    /// Narrows the Agent's configured capture level for the current Run.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn with_otel_content_limit(mut self, ceiling: crate::otel::TraceContent) -> Self {
        self.otel.ceiling = Some(
            self.otel
                .ceiling
                .map_or(ceiling, |previous| previous.min(ceiling)),
        );
        self
    }

    /// Set dependencies for erased `AgentDefinition` execution. Typed Runs use `RunBuilder::deps`.
    #[must_use]
    pub fn with_dependencies(self, dependencies: impl Any + Send + Sync) -> Self {
        self.with_erased_dependencies(Arc::new(dependencies))
    }

    #[must_use]
    pub fn with_erased_dependencies(mut self, dependencies: Arc<dyn Any + Send + Sync>) -> Self {
        self.dependencies = Some(dependencies);
        self
    }

    /// Append a distinct route for an eligible pre-stream refusal, in the Host's preferred order.
    #[must_use]
    pub fn with_fallback_model(mut self, model: ModelBinding<'a>) -> Self {
        self.fallbacks.push(model);
        self
    }
    /// Enable built-in between-step nudges and compaction (enabled by default).
    #[must_use]
    pub fn with_driver_actions(mut self, enabled: bool) -> Self {
        self.driver_actions = enabled;
        self
    }

    /// Receive proposals and events even when built-in actions are disabled.
    #[must_use]
    pub fn with_capability_sink(mut self, sink: Arc<crate::capability::CapabilitySink>) -> Self {
        self.capability_sink = Some(sink);
        self
    }
    #[must_use]
    pub fn allow_native_tool(mut self, kind: impl Into<String>) -> Self {
        self.native_allowed.insert(kind.into());
        self
    }
    #[must_use]
    pub fn with_model_recovery(
        mut self,
        policy: impl Into<Option<super::ModelRecoveryPolicy>>,
    ) -> Self {
        self.model_recovery = policy.into();
        self
    }

    /// Pin an exact snapshot for this root Run, for example to resume a retained revision.
    /// Inline children always use their root's frozen policy.
    #[must_use]
    pub fn with_cost_catalog(mut self, catalog: Arc<dyn CostCatalog>) -> Self {
        self.cost_catalog = Some(catalog);
        self
    }

    #[must_use]
    pub fn with_generation_admission(mut self, check: Arc<dyn GenerationAdmission>) -> Self {
        self.generation_admission = Some(check);
        self
    }

    #[must_use]
    pub fn with_usage_delta_reporter(mut self, reporter: Arc<dyn UsageDeltaReporter>) -> Self {
        self.reporters.delta = Some(reporter);
        self
    }

    #[must_use]
    pub fn with_usage_snapshot_reporter(
        mut self,
        reporter: Arc<dyn UsageSnapshotReporter>,
    ) -> Self {
        self.reporters.full = Some(reporter);
        self
    }

    /// Bind a typed input for this capability owner.
    ///
    /// ```
    /// use owlagent_harness::{
    ///     capability::file_memory::{FileMemoryCapability, FileMemoryMounts}, run::RunBindings,
    /// };
    /// fn bind_file_memory(bindings: RunBindings<'_>) -> RunBindings<'_> {
    ///     bindings.with_capability_input(&FileMemoryCapability::default(), FileMemoryMounts(Vec::new()))
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use owlagent_harness::{capability::file_memory::FileMemoryCapability, run::RunBindings};
    /// fn wrong(bindings: RunBindings<'_>, capability: &FileMemoryCapability) {
    ///     let _ = bindings.with_capability_input(capability, "not file memory mounts");
    /// }
    /// ```
    #[must_use]
    pub fn with_capability_input<C: TypedCapabilityInput>(
        self,
        capability: &C,
        input: C::Input,
    ) -> Self {
        self.with_erased_capability_input(capability.id().clone(), input)
    }

    #[must_use]
    pub fn with_erased_capability_input(
        mut self,
        owner: CapabilityId,
        input: impl Any + Send + Sync,
    ) -> Self {
        self.resources.entry(owner).or_default().input = Some(Arc::new(input));
        self
    }

    #[must_use]
    pub fn with_boundary_sink(mut self, sink: Arc<dyn BoundarySink>) -> Self {
        self.checkpoint.sink = Some(sink);
        self
    }

    #[must_use]
    pub fn with_publication_selection(mut self, selection: PublicationSelection) -> Self {
        self.checkpoint.selection = Some(selection);
        self
    }

    /// Explicit durable behavior and output revisions supplied by the Host.
    #[must_use]
    pub fn with_checkpoint_compatibility(mut self, compatibility: CheckpointCompatibility) -> Self {
        self.checkpoint.compatibility = Some(compatibility);
        self
    }

    #[must_use]
    pub fn with_restore_authority(mut self, authority: Arc<dyn RestoreAuthority>) -> Self {
        self.checkpoint.restore = Some(authority);
        self
    }

    #[must_use]
    pub fn with_checkpoint_store(mut self, store: Arc<dyn StateBlobStore>) -> Self {
        self.checkpoint.store = Some(store);
        self
    }

    #[must_use]
    pub fn with_state_store(mut self, owner: CapabilityId, store: Arc<dyn StateBlobStore>) -> Self {
        self.resources.entry(owner).or_default().state_store = Some(store);
        self
    }

    #[must_use]
    pub fn with_object_store(mut self, owner: CapabilityId, store: Arc<dyn ObjectStore>) -> Self {
        self.resources.entry(owner).or_default().object_store = Some(store);
        self
    }
}

#[derive(Clone)]
pub(crate) struct ObjectCatalog {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) export: Option<Arc<ObjectExport>>,
}

#[derive(Clone)]
pub(crate) struct BoundReader {
    pub(crate) model: BoundModel,
    pub(crate) authorize: Arc<MediaDisclosure>,
}

#[derive(Clone)]
pub(crate) struct LiveRun {
    pub(crate) fallbacks: std::collections::VecDeque<BoundModel>,
    pub(crate) settings: owlagent_model::RequestSettings,
    pub(crate) native_tools: Vec<owlagent_model::ToolDefinition>,
    pub(crate) chain: Arc<crate::capability::chain::Chain>,
    pub(super) skill_mounts: Arc<super::skills::SkillMounts>,
    pub(crate) identity: RunIdentity,
    pub(crate) cancellation: CancellationToken,
    #[cfg(feature = "realtime")]
    pub(crate) realtime_fence: Option<CancellationToken>,
    #[cfg(feature = "realtime")]
    pub(super) realtime_call: Option<CancellationToken>,
    #[cfg(feature = "realtime")]
    pub(super) realtime_desktop: Option<crate::realtime::desktop::ControlScope>,
    pub(crate) configuration: RunConfiguration,
    pub(crate) authority: Arc<RunAuthority>,
    pub(crate) dependencies: DependencyValue,
    pub(crate) model: BoundModel,
    pub(crate) media_projection: Option<Arc<MediaProjection>>,
    pub(crate) provider_file_authorizer: Option<Arc<ProviderFileAuthorizer>>,
    pub(crate) file_media_understanding: BTreeMap<MediaKind, BoundReader>,
    pub(crate) media_url_fetcher: Option<Arc<dyn MediaUrlFetcher>>,
    pub(crate) native_image_saver: Option<Arc<dyn NativeImageSaver>>,
    pub(crate) generation_admission: Option<Arc<dyn GenerationAdmission>>,
    pub(crate) compaction: Option<Arc<super::CompactionBinding>>,
    pub(crate) capture_settled_text_prefix: bool,
    pub(crate) context_recovery: super::ContextRecoveryOptions,
    pub(crate) compaction_operator: Option<Arc<super::compaction::BoundCompactionOperator>>,
    pub(crate) request_context: Option<Arc<super::RequestContext>>,
    pub(crate) model_recovery: Option<super::ModelRecoveryPolicy>,
    pub(crate) reporters: Reporters,
    pub(crate) checkpoint: BoundaryBindings,
    pub(crate) inline_approver: Option<Arc<crate::subagents::InlineApprover>>,
    pub(crate) inline_host: Option<Arc<dyn crate::subagents::InlineHost>>,
    pub(crate) subagent_operator: Option<crate::subagents::Operator>,
    pub(crate) execution: ExecutionBindings,
    pub(crate) reviewer: Option<ModelToolReviewer>,
    pub(crate) code_reviewer: Option<Arc<dyn crate::tools::ToolReviewer>>,
    #[cfg(feature = "codeact")]
    pub(crate) codeact_approval: Option<Arc<crate::capability::codeact::CodeActApproval>>,
    pub(crate) object_capture: Option<Arc<crate::capability::objects::BoundObjects>>,
    pub(crate) object_exports: BTreeMap<CapabilityId, Arc<ObjectExport>>,
    #[cfg(feature = "browser")]
    pub(crate) browsers: Option<Arc<crate::browser::BrowserCatalog>>,
    #[cfg(feature = "browser")]
    pub(crate) browser_approval: Option<Arc<crate::capability::browser::BrowserApproval>>,
    pub(crate) environment: Option<EnvironmentOwner>,
    pub(crate) environment_views: BTreeMap<CapabilityId, Environment>,
    pub(crate) borrowed_environment: Option<Environment>,
}

impl LiveRun {
    #[cfg(feature = "codeact")]
    pub(super) fn desktop_revocation(&self) -> Option<CancellationToken> {
        #[cfg(feature = "realtime")]
        {
            self.realtime_desktop
                .as_ref()
                .map(|control| control.revoked.clone())
        }
        #[cfg(not(feature = "realtime"))]
        {
            let _ = self;
            None
        }
    }

    pub(super) fn response_guard(&self) -> impl Fn() -> bool + use<> {
        #[cfg(not(feature = "realtime"))]
        let _ = self;
        #[cfg(feature = "realtime")]
        let fence = self.realtime_fence.clone();
        #[cfg(feature = "realtime")]
        let call = self.realtime_call.clone();
        #[cfg(feature = "realtime")]
        let desktop = self
            .realtime_desktop
            .as_ref()
            .map(|control| control.revoked.clone());
        move || {
            #[cfg(feature = "realtime")]
            return fence.as_ref().is_none_or(|token| !token.is_cancelled())
                && call.as_ref().is_none_or(|token| !token.is_cancelled())
                && desktop.as_ref().is_none_or(|token| !token.is_cancelled());
            #[cfg(not(feature = "realtime"))]
            true
        }
    }

    pub(crate) fn stage_environments(
        &self,
        states: &BTreeMap<String, crate::checkpoint::PortableState>,
    ) -> Result<(), SafeFailure> {
        match &self.environment {
            Some(owner) => owner.stage(states).map_err(|error| error.safe()),
            None if states.is_empty() => Ok(()),
            None => Err(crate::checkpoint::state_failure(
                "environment_state_unbound",
            )),
        }
    }

    pub(crate) fn environment_for(&self, owner: &CapabilityId) -> Option<Environment> {
        self.environment_views.get(owner).cloned()
    }

    pub(crate) fn check_grant(&self, owner: &CapabilityId, grant: &str) -> bool {
        self.configuration
            .limits()
            .grants
            .as_ref()
            .is_none_or(|grants| grants.contains(grant))
            && (self.authority)(&self.identity, RunUse::Grant { owner, grant })
    }

    pub(crate) fn model_authorized(&self) -> bool {
        self.authorizes_model(&self.model)
    }

    pub(crate) fn authorizes_model(&self, model: &BoundModel) -> bool {
        let route = &model.profile.route;
        model.model.profile().route == *route
            && (self.authority)(&self.identity, RunUse::Model(route))
    }
}

/// Admission combines the driver's local accounting frontier with live Host authority.
/// The same value can be passed to a Model for the next generation without exposing bindings.
pub(crate) struct GenerationGate<'a> {
    pub(crate) run: &'a LiveRun,
    pub(crate) model: &'a BoundModel,
    pub(crate) disclose: Option<&'a (dyn Fn() -> bool + Sync)>,
    pub(crate) usage: BudgetUsage,
    pub(crate) expected: Option<&'a GateExpectation<'a>>,
}

pub(crate) struct GateExpectation<'a> {
    pub(crate) binding: &'a GenerationBinding,
    pub(crate) reason: NewGenerationReason,
    pub(crate) ledger: &'a crate::usage::UsageRecoveryHandle,
    pub(crate) admission: &'a Mutex<AdmissionState>,
}

#[derive(Clone)]
pub(crate) enum AdmissionState {
    Unchecked,
    Checking,
    Denied,
    Permitted(ModelCallId),
}

impl GenerationGate<'_> {
    fn check_budget(&self, request: &GenerationAdmissionRequest) -> Result<(), SafeFailure> {
        let usage = self.expected.map_or(self.usage, |expected| {
            expected
                .ledger
                .lock()
                .admission_totals(Some(&request.binding.contribution))
        });
        if request.limits.usage_exhausted
            || self.run.configuration.limits().budget.exhausted(&usage)
        {
            let mut error = failure(
                ErrorKind::OutputOrLimit,
                "usage_limit_exceeded",
                "This Run has exhausted its generation budget.",
            );
            error.retry_hint = Some(RetryHint::DependencyChange);
            return Err(error);
        }
        Ok(())
    }
}

impl GenerationAdmission for GenerationGate<'_> {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let run = self.run;
            let deadline = run.configuration.limits().deadline;
            check_running(&run.cancellation, deadline)?;
            if request.binding.run != run.identity.run_id
                || request.binding.route != self.model.profile.route
                || request.requested_model_id != self.model.selector.id
                || !run.authorizes_model(self.model)
                || self.disclose.is_some_and(|check| !check())
            {
                return Err(binding_failure(
                    "generation_route_denied",
                    "The generation route is not currently authorized for this Run.",
                ));
            }
            self.check_budget(&request)?;
            if request.limits.capacity_exhausted {
                return Err(failure(
                    ErrorKind::OutputOrLimit,
                    "usage_capacity_exceeded",
                    "No generation record capacity is available.",
                ));
            }
            if let Some(expected) = self.expected {
                let mut admission = expected.admission.lock().expect("generation gate state");
                if !matches!(*admission, AdmissionState::Unchecked)
                    || request.binding != *expected.binding
                    || request.reason != expected.reason
                    || !expected
                        .ledger
                        .lock()
                        .reserved(&request.binding.contribution)
                {
                    return Err(binding_failure(
                        "generation_permit_denied",
                        "The request does not match the reserved generation.",
                    ));
                }
                *admission = AdmissionState::Checking;
            }
            let binding = request.binding.clone();
            let permit = if let Some(check) = &run.generation_admission {
                tokio::select! {
                    biased;
                    result = check.admit(request) => match result {
                        Ok(permit) => permit,
                        Err(error) => {
                            if let Some(expected) = self.expected { *expected.admission.lock().expect("generation gate state") = AdmissionState::Denied; }
                            return Err(error);
                        }
                    },
                    error = interrupted(&run.cancellation, deadline) => return Err(error),
                }
            } else {
                let call =
                    ModelCallId::new(binding.contribution.record_id.as_str()).map_err(|_| {
                        binding_failure(
                            "invalid_local_call_id",
                            "Local generation requires a bounded contribution identity.",
                        )
                    })?;
                AdmittedGeneration::new(binding.clone(), call, None, |_| {})
            };
            if let Some(expected) = self.expected {
                *expected.admission.lock().expect("generation gate state") =
                    AdmissionState::Permitted(permit.call_id().clone());
            }
            check_running(&run.cancellation, deadline)?;
            if permit.binding() != &binding
                || permit.call_id().as_str().is_empty()
                || !run.authorizes_model(self.model)
                || self.disclose.is_some_and(|check| !check())
            {
                return Err(binding_failure(
                    "generation_permit_denied",
                    "The generation permit does not match current Run authority.",
                ));
            }
            if let Some(expected) = self.expected {
                let mut ledger = expected.ledger.lock();
                if !ledger.reserved(&binding.contribution)
                    || !ledger.register_call(permit.call_id().clone())
                {
                    return Err(binding_failure(
                        "generation_permit_denied",
                        "The generation reservation or call identity is invalid.",
                    ));
                }
            }
            Ok(permit)
        })
    }
}

pub(crate) fn check_running(
    cancellation: &CancellationToken,
    deadline: Option<Instant>,
) -> Result<(), SafeFailure> {
    if cancellation.is_cancelled() {
        Err(cancelled())
    } else if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now().into_std()) {
        Err(deadline_elapsed())
    } else {
        Ok(())
    }
}

pub(crate) async fn interrupted(
    cancellation: &CancellationToken,
    deadline: Option<Instant>,
) -> SafeFailure {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => cancelled(),
        () = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => pending::<()>().await,
            }
        } => deadline_elapsed(),
    }
}

fn cancelled() -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        "run_cancelled",
        "Run cancellation was requested.",
    )
}

fn deadline_elapsed() -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        "run_deadline_elapsed",
        "The Run deadline elapsed.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{capability::Capability, testing::TestHost};
    use owlagent_model::testing::TestModel;

    struct ScopedInput(CapabilityId);

    impl Capability for ScopedInput {
        fn id(&self) -> &CapabilityId {
            &self.0
        }
    }

    impl TypedCapabilityInput for ScopedInput {
        type Input = u64;
    }

    #[test]
    fn typed_input_replaces_only_its_capability_slot() {
        let selected = ScopedInput(CapabilityId::new("selected"));
        let sibling = ScopedInput(CapabilityId::new("sibling"));
        let gate = Arc::new(crate::testing::TestExecution::default());
        let (bindings, _) = TestHost::new(Arc::new(TestModel::new())).bindings();
        let bindings = bindings
            .with_effect_gate(gate.clone())
            .with_capability_input(&selected, 1)
            .with_capability_input(&sibling, 2)
            .with_capability_input(&selected, 3);
        let input = |capability: &ScopedInput| {
            bindings.resources[capability.id()]
                .input
                .as_ref()
                .unwrap()
                .downcast_ref::<u64>()
                .copied()
        };
        assert_eq!(input(&selected), Some(3));
        assert_eq!(input(&sibling), Some(2));
        assert_eq!(bindings.resources.len(), 2);
        assert!(Arc::ptr_eq(
            &bindings.execution.gate.unwrap(),
            &(gate as Arc<dyn EffectGate>)
        ));
    }
}
