use std::{
    any::{Any, TypeId},
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};

use super::{
    AgentContext, BindContext, RunBindings, RunConfiguration, RunIdentity, RunOverrides, RunUse,
    bindings::{LiveRun, OwnerResources, check_running, interrupted},
    configuration::binding_failure,
    step::{Entry, Exit},
};
use crate::{
    capability::{
        CapabilityId, CapabilityState, FrozenCapability, PostRunParticipants, PostRunSession,
        ResourceRequirement,
    },
    composition::{AgentDefinition, DependencyValue},
    failure,
};

const CLEANUP_BUDGET: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunDisposition {
    Completed,
    Suspended,
    Failed(SafeFailure),
    Cancelled,
}

impl RunDisposition {
    pub(crate) fn cancel_if_clean(&mut self, cancellation: &CancellationToken) {
        if cancellation.is_cancelled() && matches!(self, Self::Completed | Self::Suspended) {
            *self = Self::Cancelled;
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupIssue {
    pub owner: CapabilityId,
    pub required: bool,
    pub failure: SafeFailure,
}

/// Locally settled lifecycle, before Host terminal delivery and any independent work.
pub struct RunOutcome {
    identity: RunIdentity,
    disposition: RunDisposition,
    cancelled_entry_failure: Option<SafeFailure>,
    cleanup_issues: Vec<CleanupIssue>,
    state: CapabilityState,
    participants: PostRunParticipants,
}

impl RunOutcome {
    #[must_use]
    pub fn identity(&self) -> &RunIdentity {
        &self.identity
    }
    #[must_use]
    pub fn disposition(&self) -> &RunDisposition {
        &self.disposition
    }
    /// Additional failure reported by an entry hook while the Run was cancelling.
    #[must_use]
    pub fn cancelled_entry_failure(&self) -> Option<&SafeFailure> {
        self.cancelled_entry_failure.as_ref()
    }

    #[must_use]
    pub fn cleanup_issues(&self) -> &[CleanupIssue] {
        &self.cleanup_issues
    }
    #[must_use]
    pub fn state(&self) -> &CapabilityState {
        &self.state
    }

    pub(crate) fn prestart(identity: RunIdentity, disposition: RunDisposition) -> Self {
        Self {
            identity,
            disposition,
            cancelled_entry_failure: None,
            cleanup_issues: Vec::new(),
            state: CapabilityState::default(),
            participants: Vec::new(),
        }
    }

    pub(super) fn cancel_if_clean(&mut self, cancellation: &CancellationToken) {
        self.disposition.cancel_if_clean(cancellation);
    }

    pub(super) fn add_cleanup(&mut self, issues: Vec<CleanupIssue>) {
        if matches!(
            self.disposition,
            RunDisposition::Completed | RunDisposition::Suspended
        ) && let Some(required) = issues.iter().find(|issue| issue.required)
        {
            self.disposition = RunDisposition::Failed(required.failure.clone());
        }
        for issue in issues {
            if !self.cleanup_issues.contains(&issue) {
                self.cleanup_issues.push(issue);
            }
        }
    }

    pub(crate) fn delivered(&mut self) -> Option<PostRunSession> {
        PostRunSession::delivered(
            self.identity.clone(),
            self.disposition.clone(),
            std::mem::take(&mut self.participants),
        )
    }

    pub(crate) fn discard_delivery(&mut self) {
        self.participants.clear();
    }
}

struct BoundOwner {
    index: usize,
    resources: OwnerResources,
    scratch: Box<dyn Any + Send>,
}

/// Successfully preflighted Run scope. A recovery attempt borrows the same `LiveRun` and owners.
pub(crate) struct BoundRun {
    definition: AgentDefinition,
    pub(crate) live: LiveRun,
    owners: Vec<BoundOwner>,
    pub(crate) state: CapabilityState,
    participants: PostRunParticipants,
}

pub(crate) struct EnteredRun(BoundRun, Option<SafeFailure>);

pub(crate) struct BindPlan {
    definition: AgentDefinition,
    pub(crate) live: LiveRun,
    selected: Vec<(usize, OwnerResources)>,
}

impl BindPlan {
    #[expect(
        clippy::too_many_lines,
        reason = "preflight all Run bindings before constructing the live authority"
    )]
    pub(crate) fn resolve(
        definition: AgentDefinition,
        mut bindings: RunBindings<'_>,
        overrides: RunOverrides,
    ) -> Result<Self, SafeFailure> {
        let core = &definition.0;
        bindings.identity.validate()?;
        let cost_override = bindings
            .cost_catalog
            .take()
            .map(crate::composition::ModelCostPolicy::Catalog);
        let configuration = RunConfiguration::resolve(
            &core.limits,
            &core.models,
            &bindings.host,
            bindings.parent,
            overrides,
            bindings.model.default_selector(),
            cost_override.as_ref().unwrap_or(&core.cost),
        )?;
        bindings
            .checkpoint
            .preflight(&bindings.identity, &configuration)?;
        let deadline = configuration.limits().deadline;
        let check = || check_running(&bindings.cancellation, deadline);
        check()?;
        if !(bindings.authority)(&bindings.identity, RunUse::EnterRun) {
            return Err(binding_failure(
                "run_authority_denied",
                "The Host does not authorize this Run scope.",
            ));
        }
        if configuration.requires_generation_admission() && bindings.generation_admission.is_none()
        {
            return Err(binding_failure(
                "model_call_check_missing",
                "This Run requires a Host model admission check.",
            ));
        }
        if configuration.requires_usage_reporting() && !bindings.reporters.available() {
            return Err(binding_failure(
                "usage_reporter_missing",
                "This Run requires a Host usage reporter.",
            ));
        }
        check_dependencies(
            bindings.dependencies.as_ref(),
            core.dependency_type,
            core.default_dependencies.is_some(),
        )?;
        #[cfg(feature = "browser")]
        {
            let needs_browsers = core.capabilities.iter().any(|owner| {
                owner.requirements.browsers == crate::capability::BrowserRequirement::Required
            });
            match (needs_browsers, bindings.browsers.as_ref()) {
                (true, None) => {
                    return Err(binding_failure(
                        "browser_catalog_missing",
                        "The installed browser capability requires an explicit catalog.",
                    ));
                }
                (false, Some(_)) => {
                    return Err(binding_failure(
                        "browser_catalog_orphaned",
                        "No installed capability uses the browser catalog.",
                    ));
                }
                (true, Some(catalog))
                    if !catalog.is_empty() && configuration.limits().allowed_hosts.is_some() =>
                {
                    return Err(binding_failure(
                        "browser_host_policy_unavailable",
                        "The browser host owns browser network policy.",
                    ));
                }
                _ => (),
            }
        }
        let model = super::bindings::resolve_model(
            bindings.model,
            &bindings.identity,
            &configuration,
            configuration.model().clone(),
            &*bindings.authority,
            &core.models.profile_limits,
        )?;
        let file_media_understanding = bindings
            .file_media_understanding
            .into_iter()
            .map(|(kind, binding)| {
                let selector = binding.model.default_selector();
                let reader = super::bindings::resolve_model(
                    binding.model,
                    &bindings.identity,
                    &configuration,
                    selector,
                    &*bindings.authority,
                    &owlagent_model::ModelProfileOverride::default(),
                )?;
                if reader.profile.route == model.profile.route {
                    return Err(binding_failure(
                        "media_reader_route_conflict",
                        "A file reader must use a separate model route.",
                    ));
                }
                Ok((
                    kind,
                    super::bindings::BoundReader {
                        model: reader,
                        authorize: binding.authorize,
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>, SafeFailure>>()?;
        for (owner, export) in &bindings.object_exports {
            if bindings
                .resources
                .get(owner)
                .and_then(|resources| resources.object_store.as_ref())
                .is_none_or(|store| !std::sync::Arc::ptr_eq(store, &export.store))
            {
                return Err(binding_failure(
                    "tool_object_store_mismatch",
                    "The object export must use the owning Capability's catalog.",
                ));
            }
        }
        let environment_view = bindings
            .environment
            .as_ref()
            .map(crate::environment::EnvironmentOwner::view)
            .or(bindings.borrowed_environment);
        if let Some(owner) = &bindings.environment {
            owner
                .check_egress(configuration.limits().allowed_hosts.as_ref())
                .map_err(|error| error.safe())?;
        } else if let Some(view) = &environment_view {
            view.check_borrowed_egress(configuration.limits().allowed_hosts.as_ref())
                .map_err(|error| error.safe())?;
        }
        let native_owner = CapabilityId::new(crate::tools::surface::NATIVE_OWNER);
        if bindings
            .resources
            .get(&native_owner)
            .is_some_and(|r| r.object_store.is_some())
            && !bindings.object_exports.contains_key(&native_owner)
        {
            return Err(orphan_object_store());
        }
        let selected = preflight_owners(
            &core.capabilities,
            &mut bindings.resources,
            environment_view.as_ref(),
            configuration.limits().allowed_hosts.as_ref(),
        )?;
        let object_capture = selected
            .iter()
            .find_map(|(index, resources)| {
                let owner = &core.capabilities[*index];
                Some(crate::capability::objects::BoundObjects::new(
                    super::bindings::ObjectCatalog {
                        store: resources.object_store.clone()?,
                        export: bindings.object_exports.get(&owner.id).cloned(),
                    },
                    owner.hooks.object_capture_limit()?,
                ))
            })
            .transpose()?
            .map(std::sync::Arc::new);
        bindings.checkpoint.active_codecs = selected
            .iter()
            .filter_map(|(index, _)| {
                let owner = &core.capabilities[*index];
                owner.codec.as_ref().map(|_| owner.id.clone())
            })
            .collect();
        let dependencies = bindings.dependencies.take().unwrap_or_else(|| {
            core.default_dependencies
                .as_ref()
                .expect("checked default dependency factory")()
        });
        if bindings
            .execution
            .ordering
            .as_ref()
            .is_some_and(|ordering| ordering.thread() != &bindings.identity.history.thread_id)
        {
            return Err(binding_failure(
                "execution_thread_mismatch",
                "The ordering authority belongs to a different Thread.",
            ));
        }
        if bindings
            .compaction
            .as_ref()
            .is_some_and(|compaction| compaction.summary_timeout.is_some())
            && (bindings.generation_admission.is_none() || bindings.reporters.delta.is_none())
        {
            return Err(binding_failure(
                "compaction_admission_reporting_required",
                "Model compaction requires model admission and a usage delta reporter.",
            ));
        }
        let live = LiveRun {
            #[cfg(feature = "codeact")]
            codeact: None,
            identity: bindings.identity,
            cancellation: bindings.cancellation,
            #[cfg(feature = "realtime")]
            realtime_fence: None,
            #[cfg(feature = "realtime")]
            realtime_desktop: None,
            configuration,
            authority: bindings.authority,
            dependencies,
            model,
            media_projection: bindings.media_projection,
            provider_file_authorizer: bindings.provider_file_authorizer,
            file_media_understanding,
            media_url_fetcher: bindings.media_url_fetcher,
            native_image_saver: bindings.native_image_saver,
            generation_admission: bindings.generation_admission,
            request_context: bindings.request_context,
            skill_mounts: Arc::default(),
            compaction: bindings.compaction,
            model_recovery: bindings.model_recovery,
            reporters: bindings.reporters,
            checkpoint: bindings.checkpoint,
            inline_approver: bindings.inline_approver,
            inline_host: bindings.inline_host,
            subagent_operator: bindings.subagent_operator,
            execution: bindings.execution,
            reviewer: bindings.reviewer,
            #[cfg(feature = "codeact")]
            codeact_approval: bindings.codeact_approval,
            object_exports: bindings.object_exports,
            object_capture,
            #[cfg(feature = "browser")]
            browsers: bindings.browsers,
            #[cfg(feature = "browser")]
            browser_approval: bindings.browser_approval,
            borrowed_environment: environment_view
                .filter(crate::environment::Environment::is_borrowed),
            environment: bindings.environment,
            environment_views: selected
                .iter()
                .filter_map(|(index, resources)| {
                    resources
                        .environment
                        .clone()
                        .map(|view| (core.capabilities[*index].id.clone(), view))
                })
                .collect(),
        };
        Ok(Self {
            definition,
            live,
            selected,
        })
    }

    pub(crate) fn stage(&self, previous: &CapabilityState) -> Result<CapabilityState, SafeFailure> {
        let codecs = self.selected.iter().filter_map(|(index, _)| {
            let capability = &self.definition.0.capabilities[*index];
            capability
                .codec
                .as_ref()
                .map(|codec| (&capability.id, codec))
        });
        previous.stage(codecs, || {
            check_running(
                &self.live.cancellation,
                self.live.configuration.limits().deadline,
            )
        })
    }

    pub(crate) fn bind(self, state: CapabilityState) -> Result<BoundRun, SafeFailure> {
        let Self {
            definition,
            live,
            selected,
        } = self;
        let core = &definition.0;
        let deadline = live.configuration.limits().deadline;
        let mut owners = Vec::with_capacity(selected.len());
        let mut participants = Vec::new();
        for (index, resources) in selected {
            check_running(&live.cancellation, deadline)?;
            let owner = &core.capabilities[index];
            let bound = owner.hooks.bind(BindContext {
                owner,
                live: &live,
                resources: &resources,
                state: &state,
            })?;
            if let Some(participant) = bound.post_run {
                participants.push((owner.id.clone(), participant));
            }
            owners.push(BoundOwner {
                index,
                resources,
                scratch: bound.scratch,
            });
        }
        check_running(&live.cancellation, deadline)?;
        #[cfg(feature = "codeact")]
        let live = {
            let mut live = live;
            live.codeact = owners.iter().find_map(|owner| {
                owner
                    .scratch
                    .downcast_ref::<std::sync::Arc<crate::capability::codeact::Bound>>()
                    .cloned()
            });
            live
        };
        Ok(BoundRun {
            definition,
            live,
            owners,
            state,
            participants,
        })
    }
}

impl BoundRun {
    pub(crate) fn bind(
        definition: AgentDefinition,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
        previous: &CapabilityState,
    ) -> Result<Self, SafeFailure> {
        let plan = BindPlan::resolve(definition, bindings, overrides)?;
        let state = plan.stage(previous)?;
        plan.live.stage_environments(&BTreeMap::new())?;
        plan.bind(state)
    }

    pub(crate) async fn enter(mut self) -> Result<EnteredRun, Box<RunOutcome>> {
        let deadline = self.live.configuration.limits().deadline;
        let token = &self.live.cancellation;
        if let Some(environment) = &self.live.environment {
            environment.activate();
        }
        let mut entered = 0;
        let mut cancelled_entry_failure = None;
        let disposition = loop {
            if let Err(error) = check_running(token, deadline) {
                break setup_interrupted(token, error);
            }
            if !(self.live.authority)(&self.live.identity, RunUse::EnterRun) {
                break RunDisposition::Failed(binding_failure(
                    "run_authority_denied",
                    "The Host revoked this Run scope before entry.",
                ));
            }
            let Some(bound) = self.owners.get_mut(entered) else {
                return Ok(EnteredRun(self, None));
            };
            let owner = &self.definition.0.capabilities[bound.index];
            let context = AgentContext {
                owner,
                live: &self.live,
                resources: &bound.resources,
                state: &mut self.state,
                scratch: bound.scratch.as_mut(),
                cancellation: token,
                deadline,
            };
            tokio::select! {
                biased;
                result = owner.hooks.on_run_enter(context) => match result {
                    Ok(()) => {
                        entered += 1;
                        let context = AgentContext {
                            owner, live: &self.live, resources: &bound.resources,
                            state: &mut self.state, scratch: bound.scratch.as_mut(),
                            cancellation: token, deadline,
                        };
                        if let Some(source) = owner.hooks.skill_source(context) {
                            let request = std::sync::Arc::make_mut(self.live.request_context.get_or_insert_with(Default::default));
                            if request.skill_sources.iter().any(|other| other.source() == source.source()) {
                                break RunDisposition::Failed(binding_failure("duplicate_skill_source", "Skill source identities must be unique within a Run."));
                            }
                            request.skill_sources.push(source);
                        }
                    },
                    Err(error) if token.is_cancelled() => {
                        cancelled_entry_failure = Some(error);
                        break RunDisposition::Cancelled;
                    }
                    Err(error) => break RunDisposition::Failed(error),
                },
                error = interrupted(token, deadline) => break setup_interrupted(token, error),
            }
        };
        let mut outcome = self.finish(entered, disposition, Vec::new()).await;
        outcome.cancelled_entry_failure = cancelled_entry_failure;
        Err(Box::new(outcome))
    }

    async fn finish(
        mut self,
        entered: usize,
        mut disposition: RunDisposition,
        mut cleanup_issues: Vec<CleanupIssue>,
    ) -> RunOutcome {
        if let Some(environment) = &self.live.environment {
            environment.freeze();
        }
        let cleanup_deadline = tokio::time::Instant::now() + CLEANUP_BUDGET;
        for (index, bound) in self.owners[..entered].iter_mut().enumerate().rev() {
            disposition.cancel_if_clean(&self.live.cancellation);
            let owner = &self.definition.0.capabilities[bound.index];
            // A stalled owner cannot prevent all earlier owners from receiving cleanup time.
            let now = tokio::time::Instant::now();
            let remaining = u32::try_from(index + 1).unwrap_or(u32::MAX);
            let share = cleanup_deadline.saturating_duration_since(now) / remaining;
            let deadline = now + share;
            let cancellation = CancellationToken::new();
            let context = AgentContext {
                owner,
                live: &self.live,
                resources: &bound.resources,
                state: &mut self.state,
                scratch: bound.scratch.as_mut(),
                cancellation: &cancellation,
                deadline: Some(deadline.into_std()),
            };
            let result =
                tokio::time::timeout_at(deadline, owner.hooks.on_run_exit(context, &disposition))
                    .await;
            let error = match result {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => error,
                Err(_) => {
                    cancellation.cancel();
                    failure(
                        ErrorKind::CapabilityOrLifecycle,
                        "capability_cleanup_timeout",
                        "The owner did not acknowledge cleanup before its deadline.",
                    )
                }
            };
            cleanup_issues.push(CleanupIssue {
                owner: owner.id.clone(),
                required: owner.requirements.cleanup_required,
                failure: error,
            });
        }
        let deadline = tokio::time::Instant::now() + CLEANUP_BUDGET;
        let environment_issues = if let Some(environment) = &self.live.environment {
            environment.close(deadline).await
        } else if let Some(borrowed) = &self.live.borrowed_environment {
            borrowed.close_processes(deadline).await
        } else {
            Vec::new()
        };
        cleanup_issues.extend(environment_issues.into_iter().map(|error| CleanupIssue {
            owner: CapabilityId::new("environment"),
            required: true,
            failure: error.safe(),
        }));
        disposition.cancel_if_clean(&self.live.cancellation);
        if matches!(
            disposition,
            RunDisposition::Completed | RunDisposition::Suspended
        ) && let Some(issue) = cleanup_issues.iter().find(|issue| issue.required)
        {
            disposition = RunDisposition::Failed(issue.failure.clone());
        }
        RunOutcome {
            identity: self.live.identity,
            disposition,
            cancelled_entry_failure: None,
            cleanup_issues,
            state: self.state,
            participants: self.participants,
        }
    }
}

impl BoundRun {
    pub(super) fn memory(&self) -> super::memory::RunMemory {
        use crate::capability::{file_memory::BoundFiles, record_memory::BoundRecords};
        let mut memory = super::memory::RunMemory::default();
        for owner in &self.owners {
            if let Some(files) = owner.scratch.downcast_ref::<std::sync::Arc<BoundFiles>>() {
                memory.files = Some(files.clone());
            }
            if let Some(records) = owner.scratch.downcast_ref::<std::sync::Arc<BoundRecords>>() {
                memory.records = Some(records.clone());
            }
        }
        memory
    }
}

impl EnteredRun {
    pub(super) fn memory(&self) -> super::memory::RunMemory {
        self.0.memory()
    }

    pub(super) fn state_mut(&mut self) -> &mut CapabilityState {
        &mut self.0.state
    }

    pub(crate) fn live(&self) -> &LiveRun {
        &self.0.live
    }
    #[cfg(feature = "realtime")]
    pub(super) fn set_realtime_response(
        &mut self,
        fence: Option<CancellationToken>,
        desktop: Option<crate::realtime::desktop::ControlScope>,
    ) {
        self.0.live.realtime_fence = fence;
        self.0.live.realtime_desktop = desktop;
    }

    pub(crate) fn state(&self) -> &CapabilityState {
        &self.0.state
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) async fn exit(self, disposition: RunDisposition) -> RunOutcome {
        let entered = self.0.owners.len();
        self.0.finish(entered, disposition, Vec::new()).await
    }

    pub(super) async fn exit_with(
        self,
        disposition: RunDisposition,
        issues: Vec<CleanupIssue>,
    ) -> RunOutcome {
        let entered = self.0.owners.len();
        let mut outcome = self.0.finish(entered, disposition, issues).await;
        outcome.cancelled_entry_failure = self.1;
        outcome
    }

    pub(super) async fn context_contribution(
        &mut self,
        step: &super::StepFacts,
    ) -> Result<super::projection::Snapshot, SafeFailure> {
        use super::projection::{InstructionAuthority, Snapshot};
        let core = &self.0.definition.0;
        let live = &self.0.live;
        let deadline = live.configuration.limits().deadline;
        let mut contribution = Snapshot::default();
        for bound in &mut self.0.owners {
            let owner = &core.capabilities[bound.index];
            let context = AgentContext {
                owner,
                live,
                resources: &bound.resources,
                state: &mut self.0.state,
                scratch: bound.scratch.as_mut(),
                cancellation: &live.cancellation,
                deadline,
            };
            let values = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, deadline) => return Err(error),
                result = owner.hooks.prepare_context(context, step) => result?,
            };
            contribution.instructions.extend(
                values
                    .instructions
                    .into_iter()
                    .map(|block| (InstructionAuthority::Capability(owner.id.clone()), block)),
            );
            contribution.data.extend(values.data);
        }
        Ok(contribution)
    }

    pub(super) async fn tool_candidates(
        &mut self,
        step: &super::StepFacts,
    ) -> Result<Vec<crate::tools::surface::Candidate>, SafeFailure> {
        use crate::tools::surface::{Candidate, NATIVE_OWNER};
        let core = &self.0.definition.0;
        let live = &self.0.live;
        let deadline = live.configuration.limits().deadline;
        let mut candidates: Vec<_> = core
            .tools
            .iter()
            .filter(|tool| !live.execution.static_local_only || tool.is_embedded_local())
            .cloned()
            .map(|tool| Candidate {
                tool,
                owner: CapabilityId::new(NATIVE_OWNER),
                allows_dependencies: true,
                allows_objects: true,
                grant_declared: true,
            })
            .collect();
        if live.execution.static_local_only {
            return Ok(candidates);
        }
        for bound in &mut self.0.owners {
            let owner = &core.capabilities[bound.index];
            let context = AgentContext {
                owner,
                live,
                resources: &bound.resources,
                state: &mut self.0.state,
                scratch: bound.scratch.as_mut(),
                cancellation: &live.cancellation,
                deadline,
            };
            let toolsets = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, deadline) => return Err(error),
                result = owner.hooks.prepare_tools(context, step) => result?,
            };
            candidates.extend(toolsets.into_iter().flat_map(|set| set.0).map(|tool| {
                Candidate {
                    grant_declared: tool
                        .declaration
                        .grant
                        .as_ref()
                        .is_none_or(|grant| owner.requirements.grants.contains(grant)),
                    tool,
                    owner: owner.id.clone(),
                    allows_dependencies: owner.requirements.agent_deps,
                    allows_objects: owner.requirements.object_store.declared(),
                }
            }));
        }
        Ok(candidates)
    }

    pub(super) async fn hooks(
        &mut self,
        entry: Entry<'_>,
        entered: Option<&mut usize>,
    ) -> Result<(), SafeFailure> {
        self.hooks_with(entry, entered, None).await
    }

    pub(super) async fn hooks_with(
        &mut self,
        entry: Entry<'_>,
        mut entered: Option<&mut usize>,
        attempt: Option<&CancellationToken>,
    ) -> Result<(), SafeFailure> {
        let live = &self.0.live;
        let deadline = live.configuration.limits().deadline;
        let token = attempt.unwrap_or(&live.cancellation);
        for bound in &mut self.0.owners {
            check_running(token, deadline)?;
            let owner = &self.0.definition.0.capabilities[bound.index];
            let context = AgentContext {
                owner,
                live,
                resources: &bound.resources,
                state: &mut self.0.state,
                scratch: bound.scratch.as_mut(),
                cancellation: token,
                deadline,
            };
            let hook = match entry {
                Entry::Step(facts) => owner.hooks.on_step_enter(context, facts),
                Entry::Attempt(facts) => owner.hooks.on_attempt_enter(context, facts),
                Entry::Request(facts) => owner.hooks.on_model_request(context, facts),
                Entry::Response(facts) => owner.hooks.on_model_response(context, facts),
            };
            tokio::select! {
                biased;
                result = hook => match result {
                    Ok(()) => {},
                    Err(error) if token.is_cancelled() => {
                        if live.cancellation.is_cancelled() { self.1 = Some(error); }
                        return check_running(token, deadline);
                    }
                    Err(error) => return Err(error),
                },
                error = interrupted(token, deadline) => return Err(error),
            }
            if let Some(entered) = entered.as_deref_mut() {
                *entered += 1;
            }
        }
        check_running(token, deadline)
    }

    pub(super) async fn unwind(
        &mut self,
        exit: Exit<'_>,
        entered: usize,
        issues: &mut Vec<CleanupIssue>,
    ) {
        let end = tokio::time::Instant::now() + CLEANUP_BUDGET;
        for (index, bound) in self.0.owners[..entered].iter_mut().enumerate().rev() {
            let owner = &self.0.definition.0.capabilities[bound.index];
            let now = tokio::time::Instant::now();
            let slots = u32::try_from(index + 1).unwrap_or(u32::MAX);
            let deadline = now + end.saturating_duration_since(now) / slots;
            let cancellation = CancellationToken::new();
            let context = AgentContext {
                owner,
                live: &self.0.live,
                resources: &bound.resources,
                state: &mut self.0.state,
                scratch: bound.scratch.as_mut(),
                cancellation: &cancellation,
                deadline: Some(deadline.into_std()),
            };
            let hook = match exit {
                Exit::Step(facts) => owner.hooks.on_step_exit(context, facts),
                Exit::Attempt(facts) => owner.hooks.on_attempt_exit(context, facts),
            };
            let failure = match tokio::time::timeout_at(deadline, hook).await {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => error,
                Err(_) => {
                    cancellation.cancel();
                    failure(
                        ErrorKind::CapabilityOrLifecycle,
                        "capability_cleanup_timeout",
                        "The owner did not acknowledge cleanup before its deadline.",
                    )
                }
            };
            issues.push(CleanupIssue {
                owner: owner.id.clone(),
                required: owner.requirements.cleanup_required,
                failure,
            });
        }
    }
}

fn setup_interrupted(token: &CancellationToken, error: SafeFailure) -> RunDisposition {
    if token.is_cancelled() {
        RunDisposition::Cancelled
    } else {
        RunDisposition::Failed(error)
    }
}

fn check_dependencies(
    dependencies: Option<&DependencyValue>,
    expected: TypeId,
    has_default: bool,
) -> Result<(), SafeFailure> {
    if dependencies.is_some_and(|value| value.as_ref().type_id() != expected) {
        return Err(binding_failure(
            "run_dependencies_mismatch",
            "The dependency value does not have the Agent's declared type.",
        ));
    }
    if dependencies.is_none() && !has_default {
        return Err(binding_failure(
            "run_dependencies_missing",
            "The Agent requires an explicit dependency value.",
        ));
    }
    Ok(())
}

fn preflight_owners(
    capabilities: &[FrozenCapability],
    resources: &mut BTreeMap<CapabilityId, OwnerResources>,
    environment: Option<&crate::environment::Environment>,
    allowed_hosts: Option<&BTreeSet<String>>,
) -> Result<Vec<(usize, OwnerResources)>, SafeFailure> {
    let mut active = BTreeSet::new();
    let mut selected = Vec::new();
    for (index, capability) in capabilities.iter().enumerate() {
        let mut resources = resources.remove(&capability.id).unwrap_or_default();
        if resources.object_store.is_some() && !capability.requirements.object_store.declared() {
            return Err(orphan_object_store());
        }
        resources = scope_resources(capability, resources);
        if capability.requirements.environment.declared() {
            resources.environment = environment.cloned();
        }
        if skip_owner(capability, &resources)? {
            continue;
        }
        if !capability.dependencies.iter().all(|id| active.contains(id)) {
            return Err(binding_failure(
                "capability_dependency_unbound",
                "An active capability requires a skipped predecessor.",
            ));
        }
        if !capability.requirements.egress.enforces(allowed_hosts) {
            return Err(binding_failure(
                "capability_egress_unenforceable",
                "A capability cannot enforce the effective egress limit.",
            ));
        }
        active.insert(capability.id.clone());
        selected.push((index, resources));
    }
    if resources
        .get(&crate::tools::ClientToolsCapability::owner())
        .is_some_and(|owner| owner.input.is_some())
    {
        return Err(binding_failure(
            "client_tools_unbound",
            "A ClientToolsCapability attachment requires the ClientToolsCapability capability.",
        ));
    }
    if resources.iter().any(|(owner, resource)| {
        resource.object_store.is_some() && owner.as_str() != crate::tools::surface::NATIVE_OWNER
    }) {
        return Err(orphan_object_store());
    }
    Ok(selected)
}

fn orphan_object_store() -> SafeFailure {
    binding_failure(
        "capability_object_store_orphaned",
        "No installed capability declares this object store.",
    )
}

fn scope_resources(owner: &FrozenCapability, mut resources: OwnerResources) -> OwnerResources {
    let requirements = &owner.requirements;
    if !requirements.host_input.declared() {
        resources.input = None;
    }
    if !requirements.state_store.declared() {
        resources.state_store = None;
    }

    resources
}

fn skip_owner(owner: &FrozenCapability, resources: &OwnerResources) -> Result<bool, SafeFailure> {
    let requirements = &owner.requirements;
    let mut skip = false;
    for (requirement, present, code) in [
        (
            requirements.host_input,
            resources.input.is_some(),
            "capability_input_missing",
        ),
        (
            requirements.state_store,
            resources.state_store.is_some(),
            "capability_state_store_missing",
        ),
        (
            requirements.object_store,
            resources.object_store.is_some(),
            "capability_object_store_missing",
        ),
        (
            requirements.environment,
            resources.environment.is_some(),
            "capability_environment_missing",
        ),
    ] {
        if !present {
            match requirement {
                ResourceRequirement::Required => {
                    return Err(binding_failure(
                        code,
                        "A capability's required resource is absent.",
                    ));
                }
                ResourceRequirement::SkipIfMissing => skip = true,
                _ => {}
            }
        }
    }
    Ok(skip)
}
