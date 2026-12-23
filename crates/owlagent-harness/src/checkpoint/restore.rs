use owlagent_core::{BytesValue, FrontierEvidence, HistoryScope, SafeFailure};
use owlagent_model::ProviderSuspension;
use serde::{Deserialize, Serialize};

use super::{Format, state_failure};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SuspensionEnvelope<T> {
    version: Format,
    suspension: T,
    #[serde(default)]
    public_parts: BTreeMap<owlagent_model::PartId, bool>,
    #[serde(default)]
    routes: Option<SuspendedRoutes>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SuspendedRoutes {
    pub(crate) digest: String,
    pub(crate) reason: super::NextModel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) projection: Option<crate::run::projection::ProjectionSelection>,
}

pub(crate) fn suspension_tail(
    scope: &HistoryScope,
    suspension: &ProviderSuspension,
    public_parts: BTreeMap<owlagent_model::PartId, bool>,
    routes: SuspendedRoutes,
) -> Result<FrontierEvidence, SafeFailure> {
    let bytes = serde_json::to_vec(&SuspensionEnvelope {
        version: Format,
        suspension,
        public_parts,
        routes: Some(routes),
    })
    .map_err(|_| state_failure("checkpoint_suspension_invalid"))?;
    Ok(FrontierEvidence::ProviderSuspended {
        scope: scope.clone(),
        call_id: suspension.call_id().clone(),
        origin: suspension.origin().clone(),
        continuation_token_or_ref: BytesValue::Inline(bytes.into()),
        usage_id: suspension.contribution().usage_id.clone(),
    })
}

use std::{collections::BTreeMap, sync::Arc};

use owlagent_model::{
    AdmittedGeneration, ContinuationRebindProof, GenerationBinding, ModelFuture, StreamAssembler,
    UsageWriterFence,
};

use super::{CheckpointCandidate, HarnessState, PendingInput, PublicationSelection, blobs};
use crate::steering::{AdmissionRecord, fingerprint};
use crate::{
    run::{
        BindPlan, RunIdentity, RunInput, RunUse,
        bindings::{LiveRun, interrupted},
        configuration::binding_failure,
    },
    usage::{UsageAck, usage_resume_required},
};

/// A Host-selected immutable cut and optional new semantic input. Provider continuation
/// retains the input in order until a following legal request.
#[derive(Clone)]
pub struct RestoreRequest {
    pub cut: Arc<CheckpointCandidate>,
    pub resume_usage: bool,
    pub input: Option<RunInput>,
    pub pending: Vec<RestorePendingInput>,
    pub compaction: Option<Arc<super::CompactionPatch>>,
    pub deferred: Option<crate::tools::DeferredToolResume>,
}

impl RestoreRequest {
    #[must_use]
    pub fn new(cut: Arc<CheckpointCandidate>) -> Self {
        Self {
            cut,
            resume_usage: false,
            input: None,
            pending: Vec::new(),
            compaction: None,
            deferred: None,
        }
    }
}

/// Host-authenticated accepted input evidence newer than or already present in the cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestorePendingInput {
    pub record: AdmissionRecord,
    pub input: PendingInput,
}

pub struct ContinuationBinding<'a> {
    pub cut: &'a Arc<CheckpointCandidate>,
    pub suspension: &'a ProviderSuspension,
    pub binding: &'a GenerationBinding,
}

pub struct ReattachedGeneration {
    pub permit: AdmittedGeneration,
    pub fence: UsageWriterFence,
    /// Provider correlation, independent of the checkpoint predecessor ID.
    pub provider_predecessor: String,
}

/// Only the Host can verify stored cut bytes, current publication authority, acknowledgement
/// evidence and the live accounting obligation. A lookup must never issue a new generation.
pub trait RestoreAuthority: Send + Sync {
    /// Verify the exact retained cut and authorize this scope, principal, revision, writer
    /// and epoch. Verify the exact pending delta against the current admission and effect
    /// facts, including the absence of any newer conflicting incorporation, disclosure or
    /// withdrawal. When resuming usage, fence the prior writer and verify the usage state.
    fn verify<'a>(
        &'a self,
        identity: &'a RunIdentity,
        selection: &'a PublicationSelection,
        request: &'a RestoreRequest,
    ) -> ModelFuture<'a, Result<(), SafeFailure>>;

    /// Reattach the original hold after fencing its prior writer.
    fn rebind<'a>(
        &'a self,
        _request: ContinuationBinding<'a>,
    ) -> ModelFuture<'a, Result<ReattachedGeneration, SafeFailure>> {
        Box::pin(async { Err(usage_resume_required()) })
    }
}

pub(crate) async fn hydrate_input(run: &LiveRun, input: &mut RunInput) -> Result<(), SafeFailure> {
    tokio::select! {
        biased;
        error = interrupted(&run.cancellation, run.configuration.limits().deadline) => Err(error),
        result = tokio::time::timeout(std::time::Duration::from_secs(5), blobs::hydrate_input(input, run.checkpoint.store.as_deref())) => {
            result.map_err(|_| state_failure("checkpoint_blob_failed"))?
        }
    }
}

pub(crate) struct DetachedRestore {
    pub(crate) state: HarnessState,
    pub(crate) patch_observations: Vec<crate::run::HarnessObservation>,
    pub(crate) suspension: Option<Box<ProviderSuspension>>,
    pub(crate) routes: Option<SuspendedRoutes>,
    pub(crate) public_parts: BTreeMap<owlagent_model::PartId, bool>,
}

pub(crate) async fn prepare(
    plan: &BindPlan,
    request: &RestoreRequest,
) -> Result<DetachedRestore, SafeFailure> {
    let run = &plan.live;
    tokio::select! {
        biased;
        error = interrupted(&run.cancellation, run.configuration.limits().deadline) => Err(error),
        result = tokio::time::timeout(std::time::Duration::from_secs(5), load(plan, request)) => {
            result.map_err(|_| state_failure("checkpoint_restore_timeout"))?
        }
    }
}

fn ordinary_slots(state: &HarnessState) -> bool {
    let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &state.history_evidence else {
        return true;
    };
    let Some(owlagent_core::Message::Response(response)) = state.history.messages.last() else {
        return false;
    };
    unanswered.iter().all(|slot| {
        let output = response.parts.iter().any(|part| matches!(part, owlagent_core::ResponsePart::OutputCall(call) if call.key == slot.key));
        if output { return slot.effect.is_none() && slot.operations.is_empty(); }
        response.parts.iter().any(|part| matches!(part, owlagent_core::ResponsePart::ToolCall(call) if call.key == slot.key))
            && slot.operations.iter().all(|operation| state.execution.entries.iter().any(|entry| {
                entry.admission.scope == state.history.scope && entry.admission.owner.call() == Some(&slot.key)
                    && entry.operations.iter().any(|record| &record.operation == operation)
            }))
    })
}

fn check_deferred(
    run: &LiveRun,
    state: &HarnessState,
    request: &RestoreRequest,
) -> Result<(), SafeFailure> {
    match (&state.deferred, &request.deferred) {
        (None, None) => (),
        (Some(deferred), feedback)
            if run.configuration.deferred_tools()
                && run
                    .checkpoint
                    .sink
                    .as_ref()
                    .is_some_and(|sink| sink.supports_deferred_claim()) =>
        {
            match (deferred.accepted.is_some(), feedback) {
                (true, None) => (),
                (false, Some(feedback))
                    if feedback.scope == deferred.scope
                        && feedback.response_id == deferred.response_id
                        && feedback.batch_id == deferred.batch_id =>
                {
                    deferred.verify_feedback(&feedback.entries)?;
                }
                _ => return Err(state_failure("deferred_restore_feedback_invalid")),
            }
        }
        _ => return Err(state_failure("deferred_restore_unsupported")),
    }
    Ok(())
}

async fn load(plan: &BindPlan, request: &RestoreRequest) -> Result<DetachedRestore, SafeFailure> {
    let run = &plan.live;
    let cut = &request.cut;
    let invalid = || state_failure("checkpoint_restore_invalid");
    let selection = run.checkpoint.selection.as_ref().ok_or_else(invalid)?;
    let authority = run.checkpoint.restore.as_ref().ok_or_else(invalid)?;
    if run.identity.history != cut.state().history.scope
        || &run.identity.run_id == cut.run_id()
        || selection.predecessor_cut_id.as_ref() != Some(cut.cut_id())
        || selection.base_revision <= cut.base_revision()
        || selection.writer_epoch <= cut.writer_epoch()
        || cut.state().compatibility.is_none()
        || cut.state().compatibility != run.checkpoint.compatibility
        || cut.state().model_profile != run.model.profile
        || cut.state().frontier.kind() != cut.kind()
        || !(run.authority)(&run.identity, RunUse::Restore(cut.cut_id()))
        || !run.model_authorized()
    {
        return Err(invalid());
    }
    // Reject mismatched feedback before authority verification can transfer a usage writer.
    check_deferred(run, cut.state(), request)?;
    authority.verify(&run.identity, selection, request).await?;
    let store = run.checkpoint.store.as_deref();
    let mut state = cut.state().clone();
    blobs::hydrate(&mut state, store, cut.refs(), &run.checkpoint.active_codecs)
        .await
        .map_err(|_| invalid())?;
    state.validate(cut.incorporated_inputs())?;
    crate::run::compaction::abandon(run, state.context.as_mut());
    let patch_observations = apply_compaction(run, &mut state, request)?;
    merge_pending(run, &mut state, request).await?;
    state.validate(cut.incorporated_inputs())?;
    super::fork::validate_children(&state, store).await?;
    if !state.environments.is_empty()
        || !ordinary_slots(&state)
        || (state.execution.high_water != 0 && run.execution.ordering.is_none())
    {
        return Err(binding_failure(
            "checkpoint_obligation_unsupported",
            "The selected checkpoint has obligations this Run cannot reconcile.",
        ));
    }
    if let Some(evidence) = &state.unresolved_primary {
        crate::run::recovery::verify(run, evidence).await?;
        state.usage.verified_generation(evidence);
    }
    let suspension = decode_suspension(&state)?;
    if let Some(envelope) = suspension.as_ref() {
        let suspension = &envelope.suspension;
        let pricing = state.usage.pricing_basis();
        if !request.resume_usage
            || pricing.is_none()
            || pricing != run.configuration.checkpoint_pricing().as_ref()
            || !run
                .model
                .profile
                .route
                .origin
                .is_compatible_with(suspension.origin())
        {
            return Err(usage_resume_required());
        }
    } else if state.usage.unresolved() && !request.resume_usage {
        return Err(usage_resume_required());
    }
    state.capabilities = plan.stage(&state.capabilities)?;
    let original: BTreeMap<_, _> = cut
        .refs()
        .iter()
        .map(|reference| (&reference.locator, reference))
        .collect();
    let mut dependencies = Vec::new();
    for reference in blobs::closure(&state)? {
        if let Some(previous) = original.get(&reference.locator) {
            if *previous != &reference {
                return Err(invalid());
            }
        } else {
            dependencies.push(reference);
        }
    }
    blobs::verify_refs(store, &dependencies)
        .await
        .map_err(|_| invalid())?;
    let (suspension, public_parts, routes) = suspension.map_or_else(Default::default, |envelope| {
        (
            Some(envelope.suspension),
            envelope.public_parts,
            envelope.routes,
        )
    });
    Ok(DetachedRestore {
        state,
        patch_observations,
        suspension,
        routes,
        public_parts,
    })
}

async fn merge_pending(
    run: &LiveRun,
    state: &mut HarnessState,
    request: &RestoreRequest,
) -> Result<(), SafeFailure> {
    if request.pending.is_empty() {
        return Ok(());
    }
    let invalid = || state_failure("checkpoint_admission_conflict");
    let mut records = state.admissions.take().unwrap_or_default();
    let mut last = 0;
    for addition in &request.pending {
        let receipt = &addition.record.receipt;
        if receipt.position < last || receipt.input != addition.input.key {
            return Err(invalid());
        }
        last = receipt.position;
        let mut input = RunInput {
            key: addition.input.key.clone(),
            content: addition.input.content.clone(),
        };
        hydrate_input(run, &mut input).await?;
        if addition.record.fingerprint != fingerprint(&input.content)? {
            return Err(invalid());
        }
        if let Some(prior) = records
            .iter()
            .find(|prior| prior.receipt.position == receipt.position)
        {
            if prior != &addition.record
                || !state
                    .pending_inputs
                    .iter()
                    .any(|prior| prior.key == input.key && prior.content == input.content)
            {
                return Err(invalid());
            }
            continue;
        }
        if records
            .last()
            .is_some_and(|prior| prior.receipt.position >= receipt.position)
            || state
                .pending_inputs
                .iter()
                .any(|prior| prior.key == input.key)
        {
            return Err(invalid());
        }
        state.pending_inputs.push(PendingInput {
            key: input.key,
            content: input.content,
        });
        records.push(addition.record.clone());
    }
    state.admissions = Some(records);
    Ok(())
}

fn decode_suspension(
    state: &HarnessState,
) -> Result<Option<SuspensionEnvelope<Box<ProviderSuspension>>>, SafeFailure> {
    let Some(FrontierEvidence::ProviderSuspended {
        call_id,
        origin,
        continuation_token_or_ref: BytesValue::Inline(bytes),
        usage_id,
        ..
    }) = &state.history_evidence
    else {
        return Ok(None);
    };
    let invalid = || state_failure("checkpoint_suspension_invalid");
    let envelope = serde_json::from_slice::<SuspensionEnvelope<Box<ProviderSuspension>>>(bytes)
        .map_err(|_| invalid())?;
    let suspension = &envelope.suspension;
    if suspension.call_id() != call_id
        || suspension.origin() != origin
        || &suspension.contribution().usage_id != usage_id
        || suspension.requirements().continuation.is_empty()
        || suspension.requirements().predecessor.is_empty()
        || !suspension.assembler().origin().is_compatible_with(origin)
        || state.retired.contains(suspension.assembler().response_id())
    {
        return Err(invalid());
    }
    // The Model's decoder rejects noncanonical open parts, including embedded blob references.
    StreamAssembler::from_state(suspension.assembler().clone()).map_err(|_| invalid())?;
    Ok(Some(envelope))
}

pub(crate) async fn rebind(
    run: &LiveRun,
    cut: &Arc<CheckpointCandidate>,
    suspension: Box<ProviderSuspension>,
    binding: &GenerationBinding,
) -> Result<ContinuationRebindProof, SafeFailure> {
    let restore = run
        .checkpoint
        .restore
        .as_ref()
        .ok_or_else(usage_resume_required)?;
    if !run.model_authorized() {
        return Err(usage_resume_required());
    }
    let request = ContinuationBinding {
        cut,
        suspension: &suspension,
        binding,
    };
    let ReattachedGeneration {
        permit,
        fence,
        provider_predecessor,
    } = tokio::select! {
        biased;
        result = tokio::time::timeout(std::time::Duration::from_secs(5), restore.rebind(request)) => {
            result.map_err(|_| usage_resume_required())??
        }
        error = interrupted(&run.cancellation, run.configuration.limits().deadline) => return Err(error),
    };
    let matches = permit.binding() == binding;
    let proof =
        ContinuationRebindProof::verify(suspension, permit, &fence, &provider_predecessor, true)?;
    if matches {
        Ok(proof)
    } else {
        Err(usage_resume_required())
    }
}

impl CheckpointCandidate {
    /// Host lookup input for durable accounting acknowledgement verification.
    #[must_use]
    pub fn usage_snapshot(&self) -> &owlagent_core::UsageSnapshot {
        self.state().usage.snapshot()
    }

    #[must_use]
    pub fn acknowledged_usage_through(&self) -> u64 {
        self.state().usage.acknowledged()
    }

    #[must_use]
    pub fn uncertain_usage(&self) -> Option<&UsageAck> {
        self.state().usage.uncertain.as_ref()
    }
}

fn apply_compaction(
    run: &LiveRun,
    state: &mut HarnessState,
    request: &RestoreRequest,
) -> Result<Vec<crate::run::HarnessObservation>, SafeFailure> {
    use super::PatchDisposition;
    use crate::run::{HarnessObservation, PatchStatus, compaction};
    let bound = run
        .compaction
        .as_ref()
        .and_then(|binding| binding.proposal.as_ref());
    if bound
        .zip(request.compaction.as_deref())
        .is_some_and(|(left, right)| left != right)
    {
        return Err(compaction::denied());
    }
    let retained = state
        .context
        .as_ref()
        .and_then(|context| context.deferred.as_ref());
    let Some(patch) = request
        .compaction
        .as_deref()
        .or(bound)
        .or(retained)
        .cloned()
    else {
        return Ok(Vec::new());
    };
    if !(run.authority)(&run.identity, RunUse::ApplyCompaction(&patch)) {
        return Err(compaction::denied());
    }
    let recovery = if retained == Some(&patch) {
        state
            .context
            .as_ref()
            .and_then(|context| context.deferred_recovery.clone())
    } else {
        None
    };
    let catalog = compaction::catalog(run);
    let execution = compaction::execution(run, &state.execution);
    let disposition = if matches!(
        state.history_evidence,
        Some(FrontierEvidence::ProviderSuspended { .. })
    ) {
        PatchDisposition::Rejected
    } else {
        super::compaction::apply(
            state,
            request.cut.incorporated_inputs(),
            &patch,
            &execution,
            &catalog,
            recovery.clone(),
        )
    };
    let mut observations = vec![HarnessObservation::PatchDisposition {
        patch_id: patch.patch_id.clone(),
        disposition: PatchStatus::from(&disposition),
    }];
    if matches!(
        disposition,
        PatchDisposition::Applied(_) | PatchDisposition::Deferred
    ) && recovery.is_some()
        && state.history_evidence.is_none()
        && state.deferred.is_none()
        && state.unresolved_primary.is_none()
    {
        compaction::ensure_recovery_request(&mut state.history);
        state.frontier = compaction::ready();
    }
    if let PatchDisposition::Applied(receipt) = &disposition
        && let Some(recovery) = &recovery
    {
        if recovery.lossy_consumed {
            observations.push(compaction::loss_observation(receipt));
        }
    } else if disposition == PatchDisposition::Deferred {
        let context = state.context.get_or_insert_with(Default::default);
        context.deferred = Some(patch.clone());
        context.deferred_recovery = recovery;
    } else if let Some(context) = &mut state.context
        && context.deferred.as_ref() == Some(&patch)
    {
        context.deferred = None;
        context.deferred_recovery = None;
    }
    Ok(observations)
}
