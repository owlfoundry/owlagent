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
};
use crate::{
    capability::{
        CapabilityId, CapabilityState, FrozenCapability, PostRunParticipants, PostRunSession,
        ResourceRequirement, RunFact,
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
    hooks: Arc<dyn crate::capability::BoundCapability>,
    services: Arc<crate::capability::Services>,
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
        let override_settings = overrides.settings.clone();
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
        let mut fallbacks = std::collections::VecDeque::new();
        for fallback in bindings.fallbacks {
            fallback.adapter().unary()?;
            let selector = fallback.default_selector();
            if !core.models.allowed_overrides.contains(&selector) {
                return Err(binding_failure(
                    "model_override_denied",
                    "A fallback must be allowed by the Agent.",
                ));
            }
            let next = super::bindings::resolve_model(
                fallback,
                &bindings.identity,
                &configuration,
                selector,
                &*bindings.authority,
                &core.models.profile_limits,
            )?;
            if next.profile.route == model.profile.route
                || fallbacks.iter().any(|other: &super::bindings::BoundModel| {
                    other.profile.route == next.profile.route
                })
            {
                return Err(binding_failure(
                    "duplicate_fallback_route",
                    "Fallback routes must be distinct.",
                ));
            }
            fallbacks.push_back(next);
        }
        let file_media_understanding = bindings
            .file_media_understanding
            .into_iter()
            .map(|(kind, binding)| {
                binding.model.adapter().unary()?;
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
        let inline_summary = bindings
            .compaction
            .as_ref()
            .is_some_and(|compaction| compaction.summary_timeout.is_some());
        if !matches!(model.model, owlagent_model::ModelAdapter::Unary(_)) {
            if bindings.reviewer.is_some() {
                return Err(binding_failure(
                    "model_reviewer_requires_unary",
                    "ModelToolReviewer requires a unary ModelBinding. Use with_tool_reviewer for realtime-only sessions.",
                ));
            }
            if inline_summary && bindings.compaction_operator.is_none() {
                return Err(binding_failure(
                    "compaction_summary_requires_unary",
                    "Model summaries require a unary ModelBinding. Use with_compaction_operator with a unary CompactionTarget for realtime-only sessions.",
                ));
            }
        }
        if (bindings.compaction_operator.is_some() || inline_summary)
            && (bindings.generation_admission.is_none() || bindings.reporters.delta.is_none())
        {
            return Err(binding_failure(
                "compaction_admission_reporting_required",
                "Model compaction requires model admission and a usage delta reporter.",
            ));
        }
        let mut settings = owlagent_model::RequestSettings::default();
        core.settings.clone().apply(&mut settings);
        let mut native_tools = core.native_tools.clone();
        for (index, _) in &selected {
            let owner = &core.capabilities[*index];
            owner.hooks.model_settings().apply(&mut settings);
            native_tools.extend(owner.hooks.native_tools());
        }
        override_settings.apply(&mut settings);
        if let Some(limit) = configuration.limits().budget.output_tokens {
            settings.max_output_tokens = Some(
                settings
                    .max_output_tokens
                    .map_or(limit, |requested| requested.min(limit)),
            );
        }
        if native_tools.iter().any(|tool| {
            !matches!(tool, owlagent_model::ToolDefinition::Native { kind, .. }
                if bindings.native_allowed.contains(kind))
        }) {
            return Err(binding_failure(
                "native_tool_denied",
                "A provider-native tool requires Host authorization.",
            ));
        }
        let compaction_operator = bindings
            .compaction_operator
            .take()
            .map(|operator| {
                operator.bind(
                    &bindings.identity,
                    &configuration,
                    bindings.authority.as_ref(),
                )
            })
            .transpose()?
            .map(Arc::new);
        let live = LiveRun {
            settings,
            native_tools,
            fallbacks,
            chain: Arc::new(crate::capability::chain::Chain {
                native_allowed: bindings.native_allowed,
                skills: super::SkillDirectory::default(),
                step: std::sync::Mutex::new(Arc::new(crate::capability::chain::StepSnapshot {
                    profile: model.profile.clone(),
                    history: owlagent_core::CanonicalHistory {
                        scope: bindings.identity.history.clone(),
                        messages: Vec::new(),
                    },
                    summary: crate::capability::StepSummary::default(),
                })),
                subagents: (
                    bindings.inline_host.is_some(),
                    bindings.subagent_operator.is_some(),
                ),
                #[cfg(feature = "mcp")]
                mcp_release: bindings
                    .execution
                    .runtime
                    .as_ref()
                    .and_then(|r| r.mcp_supervision())
                    .is_some(),
                driver_actions: bindings.driver_actions,
                sink: bindings.capability_sink,
                active: Default::default(),
                late: std::sync::Mutex::default(),
                layers: Vec::new(),
                identity: bindings.identity.clone(),
                cancel: bindings.cancellation.clone(),
                deadline: configuration.limits().deadline,
            }),
            identity: bindings.identity,
            cancellation: bindings.cancellation,
            #[cfg(feature = "realtime")]
            realtime_fence: None,
            #[cfg(feature = "realtime")]
            realtime_call: None,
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
            capture_settled_text_prefix: bindings.capture_settled_text_prefix,
            context_recovery: bindings.context_recovery,
            compaction_operator,
            model_recovery: bindings.model_recovery,
            reporters: bindings.reporters,
            checkpoint: bindings.checkpoint,
            inline_approver: bindings.inline_approver,
            inline_host: bindings.inline_host,
            subagent_operator: bindings.subagent_operator,
            execution: bindings.execution,
            reviewer: bindings.reviewer,
            code_reviewer: bindings.code_reviewer,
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
            let bound = owner.hooks.clone().bind(BindContext {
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
                hooks: bound.hooks,
                services: Arc::new(bound.services),
                scratch: bound.scratch,
            });
        }
        check_running(&live.cancellation, deadline)?;
        let mut live = live;
        Arc::get_mut(&mut live.chain)
            .expect("unpublished chain")
            .layers = owners
            .iter()
            .map(|bound| {
                let owner = &core.capabilities[bound.index];
                crate::capability::chain::Layer {
                    id: owner.id.clone(),
                    sources: bound.hooks.clone().toolsets(),
                    dependencies: owner
                        .requirements
                        .agent_deps
                        .then(|| live.dependencies.clone()),
                    hooks: bound.hooks.clone(),
                    services: bound.services.clone(),
                    requires: owner.dependencies.clone(),
                    resources: bound.resources.clone(),
                    codec: owner.codec.clone(),
                    outbox: std::sync::Mutex::default(),
                }
            })
            .collect();
        let chain = Arc::get_mut(&mut live.chain).expect("unpublished chain");
        chain.active = crate::capability::HookPhase::ALL.map(|phase| {
            chain
                .layers
                .iter()
                .enumerate()
                .filter_map(|(index, layer)| layer.hooks.wraps(phase).then_some(index))
                .collect()
        });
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
                result = bound.hooks.on_run_enter(context) => match result {
                    Ok(()) => {
                        entered += 1;
                        let context = AgentContext {
                            owner, live: &self.live, resources: &bound.resources,
                            state: &mut self.state, scratch: bound.scratch.as_mut(),
                            cancellation: token, deadline,
                        };
                        if let Some(source) = bound.hooks.skill_source(context) {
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
                tokio::time::timeout_at(deadline, bound.hooks.on_run_exit(context, &disposition))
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

impl EnteredRun {
    pub(super) fn switch_route(
        &mut self,
        route: &owlagent_model::ModelRoute,
    ) -> Result<(), SafeFailure> {
        let live = &mut self.0.live;
        let next = live
            .fallbacks
            .pop_front()
            .filter(|next| next.profile.route == *route && live.authorizes_model(next))
            .ok_or_else(|| {
                binding_failure("model_fallback_denied", "Fallback is no longer authorized.")
            })?;
        live.configuration.model = next.selector.clone();
        live.model = next;
        Ok(())
    }
    pub(crate) fn live(&self) -> &LiveRun {
        &self.0.live
    }
    #[cfg(feature = "realtime")]
    pub(super) fn set_realtime_call(&mut self, token: CancellationToken) {
        self.0.live.realtime_call = Some(token);
    }
    #[cfg(feature = "realtime")]
    pub(super) fn set_realtime_response(
        &mut self,
        fence: Option<CancellationToken>,
        desktop: Option<crate::realtime::desktop::ControlScope>,
    ) {
        self.0.live.realtime_call = None;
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

    pub(super) fn flush_state(&mut self) -> Result<(), SafeFailure> {
        self.commit_state().map_err(|issue| issue.failure)
    }
    pub(super) fn commit_state(&mut self) -> Result<(), Box<CleanupIssue>> {
        self.0.live.chain.commit(&mut self.0.state)
    }
    pub(super) async fn context_contribution(
        &mut self,
        live_overlay: bool,
    ) -> Result<super::projection::Snapshot, SafeFailure> {
        use super::projection::{InstructionAuthority, Snapshot};
        let live = &self.0.live;
        let mut contribution = Snapshot::default();
        for layer in &live.chain.layers {
            let mut view = live.chain.view(layer, None);
            view.live_overlay = live_overlay;
            let values = live.chain.guard(layer.hooks.context(view)).await?;
            contribution.instructions.extend(
                values
                    .instructions
                    .into_iter()
                    .map(|b| (InstructionAuthority::Capability(layer.id.clone()), b)),
            );
            contribution.data.extend(
                values
                    .data
                    .into_iter()
                    .map(|block| block.owned_by(&layer.id)),
            );
        }
        Ok(contribution)
    }

    pub(super) async fn tool_candidates(
        &mut self,
    ) -> Result<Vec<crate::tools::surface::Candidate>, SafeFailure> {
        use crate::tools::surface::{Candidate, NATIVE_OWNER};
        let core = &self.0.definition.0;
        let live = &self.0.live;
        let mut candidates: Vec<_> = core
            .tools
            .iter()
            .filter(|tool| live.execution.local_only.is_none() || tool.is_embedded_local())
            .cloned()
            .map(|tool| Candidate {
                tool,
                owner: CapabilityId::new(NATIVE_OWNER),
                allows_dependencies: true,
                allows_objects: true,
                grant_declared: true,
            })
            .collect();

        for (bound, layer) in self.0.owners.iter_mut().zip(&live.chain.layers) {
            let owner = &core.capabilities[bound.index];
            let restricted = live
                .execution
                .local_only
                .as_ref()
                .filter(|scope| !scope.builtin(owner.hooks.as_ref()));
            if restricted.is_some_and(|scope| !scope.allowed.iter().any(|(id, _)| id == &owner.id))
            {
                continue;
            }
            let mut toolsets = Vec::new();
            let mut ids = BTreeSet::new();
            for source in &layer.sources {
                if source.id().is_empty() || !ids.insert(source.id()) {
                    return Err(binding_failure(
                        "duplicate_toolset",
                        "A toolset needs a unique source ID.",
                    ));
                }
                toolsets.push(
                    live.chain
                        .guard(source.prepare(live.chain.view(layer, None)))
                        .await?,
                );
            }
            if live.execution.local_only.is_some() {
                for set in &mut toolsets {
                    set.0.retain(|tool| {
                        let d = &tool.declaration;
                        tool.is_embedded_local()
                            && !d.defer
                            && restricted.is_none_or(|scope| {
                                scope.allowed.contains(&(owner.id.clone(), d.name.clone()))
                            })
                    });
                }
            }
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
        if core.children.is_empty()
            && live.subagent_operator.is_some()
            && live.execution.local_only.is_none()
        {
            candidates.extend(
                crate::subagents::delegation_tools(false, false, true)
                    .0
                    .into_iter()
                    .map(|tool| Candidate {
                        tool,
                        owner: CapabilityId::new(crate::subagents::DELEGATION_OWNER),
                        allows_dependencies: false,
                        allows_objects: false,
                        grant_declared: true,
                    }),
            );
        }
        self.apply_layers(candidates).await
    }
    async fn apply_layers(
        &mut self,
        mut candidates: Vec<crate::tools::surface::Candidate>,
    ) -> Result<Vec<crate::tools::surface::Candidate>, SafeFailure> {
        let live = &self.0.live;
        crate::tools::surface::apply_overrides(
            &mut candidates,
            &self.0.definition.0.tool_overrides,
        );
        let mut inventory = crate::tools::Inventory::new(candidates);
        for layer in &live.chain.layers {
            for transform in layer.hooks.tool_layers() {
                live.chain
                    .guard(transform.apply(live.chain.view(layer, None), &mut inventory))
                    .await?;
            }
        }
        let candidates = inventory.finish();
        if let Some(scope) = &live.execution.local_only {
            let mut targets = scope.targets.lock().expect("local registrations");
            targets.clear();
            for item in &candidates {
                let d = &item.tool.declaration;
                targets.insert(
                    crate::tools::surface::identity(&d.source, &d.name, d.managed_id.as_deref())?,
                    (item.owner.clone(), d.name.clone()),
                );
            }
        }
        Ok(candidates)
    }

    pub(super) async fn observe_attempt(
        &mut self,
        fact: RunFact,
        mut entered: Option<&mut usize>,
        token: &CancellationToken,
    ) -> Result<(), SafeFailure> {
        let live = &self.0.live;
        let deadline = live.configuration.limits().deadline;
        for layer in &live.chain.layers {
            check_running(token, deadline)?;
            let mut view = live.chain.view(layer, None);
            view.cancellation = token;
            let hook = layer.observe(view, &fact);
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

    pub(super) async fn finish_attempt(
        &mut self,
        attempt: super::AttemptFacts,
        entered: usize,
        issues: &mut Vec<CleanupIssue>,
    ) {
        let end = tokio::time::Instant::now() + CLEANUP_BUDGET;
        let fact = RunFact::AttemptFinished(attempt);
        let chain = &self.0.live.chain;
        for (index, layer) in chain.layers[..entered].iter().enumerate().rev() {
            let owner = &self.0.definition.0.capabilities[self.0.owners[index].index];
            let now = tokio::time::Instant::now();
            let slots = u32::try_from(index + 1).unwrap_or(u32::MAX);
            let deadline = now + end.saturating_duration_since(now) / slots;
            let cancellation = CancellationToken::new();
            let mut view = chain.view(layer, None);
            view.cancellation = &cancellation;
            view.deadline = Some(deadline.into_std());
            let hook = layer.observe(view, &fact);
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
        if !capability.requirements.egress.enforces(allowed_hosts) {
            return Err(binding_failure(
                "capability_egress_unenforceable",
                "A capability cannot enforce the effective egress limit.",
            ));
        }
        active.insert(capability.id.clone());
        selected.push((index, resources));
    }
    for (index, _) in &selected {
        let capability = &capabilities[*index];
        if !capability.dependencies.iter().all(|id| active.contains(id)) {
            return Err(binding_failure(
                "capability_dependency_unbound",
                "An active capability requires a skipped collaborator.",
            ));
        }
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
