use std::{
    any::{Any, TypeId},
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::CancellationToken;

use super::{
    AgentContext, BindContext, RunBindings, RunConfiguration, RunIdentity, RunOverrides, RunUse,
    bindings::{LiveRun, OwnerResources, check_running, interrupted},
    configuration::binding_failure,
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RunDisposition {
    Completed,
    Suspended,
    Failed(SafeFailure),
    Cancelled,
}

impl RunDisposition {
    fn cancel_if_clean(&mut self, cancellation: &CancellationToken) {
        if cancellation.is_cancelled() && matches!(self, Self::Completed | Self::Suspended) {
            *self = Self::Cancelled;
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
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

pub(crate) struct EnteredRun(BoundRun);

impl BoundRun {
    pub(crate) fn bind(
        definition: AgentDefinition,
        mut bindings: RunBindings<'_>,
        overrides: RunOverrides,
        previous: &CapabilityState,
    ) -> Result<Self, SafeFailure> {
        let core = &definition.0;
        bindings.identity.validate()?;
        let configuration = RunConfiguration::resolve(
            &core.limits,
            &core.models,
            &bindings.host,
            bindings.parent,
            overrides,
            bindings.model.default_selector(),
            &core.cost,
        )?;
        let deadline = configuration.limits().deadline;
        let check = || check_running(&bindings.cancellation, deadline);
        check()?;
        if !(bindings.authority)(&bindings.identity, RunUse::EnterRun) {
            return Err(binding_failure(
                "run_authority_denied",
                "The Host does not authorize this Run scope.",
            ));
        }
        if configuration.requires_model_call_check() && bindings.model_call_check.is_none() {
            return Err(binding_failure(
                "model_call_check_missing",
                "This Run requires a Host model admission check.",
            ));
        }
        check_dependencies(
            bindings.dependencies.as_ref(),
            core.dependency_type,
            core.default_dependencies.is_some(),
        )?;
        let model = bindings.model.resolve(
            &bindings.identity,
            &configuration,
            &*bindings.authority,
            &core.models.profile_limits,
        )?;
        let selected = preflight_owners(
            &core.capabilities,
            &mut bindings.resources,
            configuration.limits().allowed_hosts.as_ref(),
        )?;
        let codecs = selected.iter().filter_map(|(index, _)| {
            let capability = &core.capabilities[*index];
            capability
                .codec
                .as_ref()
                .map(|codec| (&capability.id, codec))
        });
        let state = previous.stage(codecs, check)?;
        let dependencies = bindings.dependencies.take().unwrap_or_else(|| {
            core.default_dependencies
                .as_ref()
                .expect("checked default dependency factory")()
        });
        let live = LiveRun {
            identity: bindings.identity,
            cancellation: bindings.cancellation,
            configuration,
            authority: bindings.authority,
            dependencies,
            model,
            model_call_check: bindings.model_call_check,
        };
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
        Ok(Self {
            definition,
            live,
            owners,
            state,
            participants,
        })
    }

    pub(crate) async fn enter(mut self) -> Result<EnteredRun, Box<RunOutcome>> {
        let deadline = self.live.configuration.limits().deadline;
        let token = &self.live.cancellation;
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
                return Ok(EnteredRun(self));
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
                    Ok(()) => entered += 1,
                    Err(error) if token.is_cancelled() => {
                        cancelled_entry_failure = Some(error);
                        break RunDisposition::Cancelled;
                    }
                    Err(error) => break RunDisposition::Failed(error),
                },
                error = interrupted(token, deadline) => break setup_interrupted(token, error),
            }
        };
        let mut outcome = self.finish(entered, disposition).await;
        outcome.cancelled_entry_failure = cancelled_entry_failure;
        Err(Box::new(outcome))
    }

    async fn finish(mut self, entered: usize, mut disposition: RunDisposition) -> RunOutcome {
        let cleanup_deadline = Instant::now() + CLEANUP_BUDGET;
        let mut cleanup_issues = Vec::new();
        for (index, bound) in self.owners[..entered].iter_mut().enumerate().rev() {
            disposition.cancel_if_clean(&self.live.cancellation);
            let owner = &self.definition.0.capabilities[bound.index];
            // A stalled owner cannot prevent all earlier owners from receiving cleanup time.
            let now = Instant::now();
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
                deadline: Some(deadline),
            };
            let result = tokio::time::timeout_at(
                deadline.into(),
                owner.hooks.on_run_exit(context, &disposition),
            )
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
    pub(crate) fn live(&self) -> &LiveRun {
        &self.0.live
    }
    pub(crate) fn state(&self) -> &CapabilityState {
        &self.0.state
    }

    pub(crate) async fn exit(self, disposition: RunDisposition) -> RunOutcome {
        let entered = self.0.owners.len();
        self.0.finish(entered, disposition).await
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
    allowed_hosts: Option<&BTreeSet<String>>,
) -> Result<Vec<(usize, OwnerResources)>, SafeFailure> {
    let mut active = BTreeSet::new();
    let mut selected = Vec::new();
    for (index, capability) in capabilities.iter().enumerate() {
        let resources = scope_resources(
            capability,
            resources.remove(&capability.id).unwrap_or_default(),
        );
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
    Ok(selected)
}

fn scope_resources(owner: &FrozenCapability, mut resources: OwnerResources) -> OwnerResources {
    let requirements = &owner.requirements;
    if !requirements.host_input.declared() {
        resources.input = None;
    }
    if !requirements.state_store.declared() {
        resources.state_store = None;
    }
    if !requirements.object_store.declared() {
        resources.object_store = None;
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
