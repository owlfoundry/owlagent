use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{
    BlobRef, BytesValue, CallSlotKind, CanonicalHistory, Content, CutId, ErrorKind,
    FrontierEvidence, HistoryFrontier, InputKey, LineageId, Message, ModelCallId, ModelResponse,
    OperationId, RequestPart, ResponseId, RunId, SafeFailure, validate_history,
};
use owlagent_model::ModelProfile;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::Value;

use super::{PublicationSelection, blobs};
use crate::{
    capability::CapabilityState,
    failure,
    run::{CleanupIssue, RunDisposition},
    steering::AdmissionRecord,
    tools::{
        ApprovalDecision, DeferredBatch, DeferredFeedback, DeferredRequestKind, EffectOwner,
        ExecutionState,
    },
};

/// The semantic transition protected by a cut, independent of observation delivery.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoundaryKind {
    ReadyForModel,
    BeforeEffect,
    Waiting,
    Interrupted,
    Terminal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CheckpointCompatibility {
    pub definition: String,
    pub output: String,
}

impl CheckpointCompatibility {
    pub(crate) fn valid(&self) -> bool {
        !self.definition.is_empty() && !self.output.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PendingInput {
    pub key: InputKey,
    pub content: Vec<Content>,
}

/// Versioned, owner-interpreted data. Explicit dependencies are never inferred from JSON.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PortableState {
    pub version: u32,
    pub payload: BytesValue,
    pub refs: Vec<BlobRef>,
}

pub use crate::tools::effect::EffectFrontier;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NextModel {
    Primary,
    OutputRetry,
    Recovery,
}

impl From<NextModel> for owlagent_model::NewGenerationReason {
    fn from(reason: NextModel) -> Self {
        match reason {
            NextModel::Primary => Self::Primary,
            NextModel::OutputRetry => Self::OutputRetry,
            NextModel::Recovery => Self::Recovery,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Frontier {
    ReadyForModel {
        reason: NextModel,
    },
    BeforeEffect {
        effect: Box<EffectFrontier>,
    },
    Waiting,
    Interrupted,
    Terminal {
        disposition: RunDisposition,
        cleanup: Vec<CleanupIssue>,
    },
}

impl Frontier {
    #[must_use]
    pub fn kind(&self) -> BoundaryKind {
        match self {
            Self::ReadyForModel { .. } => BoundaryKind::ReadyForModel,
            Self::BeforeEffect { .. } => BoundaryKind::BeforeEffect,
            Self::Waiting => BoundaryKind::Waiting,
            Self::Interrupted => BoundaryKind::Interrupted,
            Self::Terminal { .. } => BoundaryKind::Terminal,
        }
    }
}

/// An accepted response saved before an image effect, but not yet in canonical history.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingNativeResponse {
    pub(crate) response: ModelResponse,
    pub(crate) call: ModelCallId,
    pub(crate) routes: String,
    pub(crate) output: String,
}

/// Portable state at a producer frontier. Only detached data belongs here.
#[derive(Clone, Eq, PartialEq, Deserialize)]
#[serde(try_from = "HarnessStateFields")]
pub struct HarnessState {
    pub history: CanonicalHistory,
    pub retired: Vec<ResponseId>,
    pub capabilities: CapabilityState,
    pub(crate) usage: Box<crate::usage::UsageCheckpoint>,
    pub compatibility: Option<CheckpointCompatibility>,
    pub context: Option<super::ContextState>,
    pub model_profile: ModelProfile,
    pub retries: u32,
    pub tool_calls: u64,
    pub step_ordinal: Option<u32>,
    pub tool_corrections: BTreeMap<String, u32>,
    pub frontier: Frontier,
    pub history_evidence: Option<FrontierEvidence>,
    pub deferred: Option<DeferredBatch>,
    pub pending_inputs: Vec<PendingInput>,
    pub withdrawn_inputs: Vec<InputKey>,
    /// Tombstones that preserve an earlier canonical delivery.
    pub incorporated_withdrawals: Vec<InputKey>,
    pub admissions: Option<Vec<AdmissionRecord>>,
    pub unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pub(crate) pending_native: Option<Box<PendingNativeResponse>>,
    pub(crate) last_response_at: Option<(ResponseId, time::OffsetDateTime)>,
    pub execution: ExecutionState,
    pub environments: BTreeMap<String, PortableState>,
    pub children: Vec<PortableState>,
    pub companions: Vec<BlobRef>,
    pub extensions: BTreeMap<String, Value>,
}

#[derive(Serialize)]
struct HarnessStateRef<'a> {
    version: Format,
    history: &'a CanonicalHistory,
    retired: &'a [ResponseId],
    capabilities: &'a CapabilityState,
    #[serde(rename = "owlagent.usage")]
    usage: &'a crate::usage::UsageCheckpoint,
    compatibility: &'a Option<CheckpointCompatibility>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context: &'a Option<super::ContextState>,
    model_profile: &'a ModelProfile,
    retries: &'a u32,
    tool_calls: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    step_ordinal: &'a Option<u32>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    tool_corrections: &'a BTreeMap<String, u32>,
    frontier: &'a Frontier,
    history_evidence: &'a Option<FrontierEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deferred: &'a Option<DeferredBatch>,
    pending_inputs: &'a [PendingInput],
    withdrawn_inputs: &'a [InputKey],
    #[serde(skip_serializing_if = "<[InputKey]>::is_empty")]
    incorporated_withdrawals: &'a [InputKey],
    #[serde(skip_serializing_if = "Option::is_none")]
    admissions: &'a Option<Vec<AdmissionRecord>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unresolved_primary: &'a Option<Box<owlagent_model::GenerationEvidence>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_native: &'a Option<Box<PendingNativeResponse>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_response_at: &'a Option<(ResponseId, time::OffsetDateTime)>,
    execution: &'a ExecutionState,
    environments: &'a BTreeMap<String, PortableState>,
    children: &'a [PortableState],
    companions: &'a [BlobRef],
    #[serde(flatten)]
    extensions: &'a BTreeMap<String, Value>,
}

impl Serialize for HarnessState {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        HarnessStateRef {
            version: Format,
            history: &self.history,
            retired: &self.retired,
            capabilities: &self.capabilities,
            usage: &self.usage,
            compatibility: &self.compatibility,
            context: &self.context,
            model_profile: &self.model_profile,
            retries: &self.retries,
            tool_calls: self.tool_calls,
            step_ordinal: &self.step_ordinal,
            tool_corrections: &self.tool_corrections,
            frontier: &self.frontier,
            history_evidence: &self.history_evidence,
            deferred: &self.deferred,
            pending_inputs: &self.pending_inputs,
            withdrawn_inputs: &self.withdrawn_inputs,
            incorporated_withdrawals: &self.incorporated_withdrawals,
            admissions: &self.admissions,
            unresolved_primary: &self.unresolved_primary,
            pending_native: &self.pending_native,
            last_response_at: &self.last_response_at,
            execution: &self.execution,
            environments: &self.environments,
            children: &self.children,
            companions: &self.companions,
            extensions: &self.extensions,
        }
        .serialize(serializer)
    }
}

#[derive(Deserialize)]
struct HarnessStateFields {
    #[serde(rename = "version")]
    _version: Format,
    history: CanonicalHistory,
    retired: Vec<ResponseId>,
    capabilities: CapabilityState,
    #[serde(rename = "owlagent.usage")]
    usage: Box<crate::usage::UsageCheckpoint>,
    #[serde(deserialize_with = "required_option")]
    compatibility: Option<CheckpointCompatibility>,
    #[serde(default)]
    context: Option<super::ContextState>,
    model_profile: ModelProfile,
    retries: u32,
    tool_calls: u64,
    #[serde(default)]
    step_ordinal: Option<u32>,
    #[serde(default)]
    tool_corrections: BTreeMap<String, u32>,
    frontier: Frontier,
    #[serde(deserialize_with = "required_option")]
    history_evidence: Option<FrontierEvidence>,
    #[serde(default)]
    deferred: Option<DeferredBatch>,
    pending_inputs: Vec<PendingInput>,
    withdrawn_inputs: Vec<InputKey>,
    #[serde(default)]
    incorporated_withdrawals: Vec<InputKey>,
    #[serde(default)]
    admissions: Option<Vec<AdmissionRecord>>,
    #[serde(default)]
    unresolved_primary: Option<Box<owlagent_model::GenerationEvidence>>,
    pending_native: Option<Box<PendingNativeResponse>>,
    last_response_at: Option<(ResponseId, time::OffsetDateTime)>,
    #[serde(default, deserialize_with = "present_execution")]
    execution: Option<ExecutionState>,
    #[serde(
        rename = "obligations",
        default,
        deserialize_with = "legacy_obligations"
    )]
    legacy_obligations: Option<()>,
    environments: BTreeMap<String, PortableState>,
    children: Vec<PortableState>,
    companions: Vec<BlobRef>,
    #[serde(flatten)]
    extensions: BTreeMap<String, Value>,
}

impl TryFrom<HarnessStateFields> for HarnessState {
    type Error = &'static str;

    fn try_from(fields: HarnessStateFields) -> Result<Self, Self::Error> {
        let execution = match (fields.execution, fields.legacy_obligations) {
            (Some(execution), _) => execution,
            (None, Some(())) => ExecutionState::default(),
            (None, None) => return Err("missing checkpoint execution state"),
        };
        Ok(Self {
            history: fields.history,
            retired: fields.retired,
            capabilities: fields.capabilities,
            usage: fields.usage,
            compatibility: fields.compatibility,
            context: fields.context,
            model_profile: fields.model_profile,
            retries: fields.retries,
            tool_calls: fields.tool_calls,
            step_ordinal: fields.step_ordinal,
            tool_corrections: fields.tool_corrections,
            frontier: fields.frontier,
            history_evidence: fields.history_evidence,
            deferred: fields.deferred,
            pending_inputs: fields.pending_inputs,
            withdrawn_inputs: fields.withdrawn_inputs,
            incorporated_withdrawals: fields.incorporated_withdrawals,
            admissions: fields.admissions,
            unresolved_primary: fields.unresolved_primary,
            pending_native: fields.pending_native,
            last_response_at: fields.last_response_at,
            environments: fields.environments,
            children: fields.children,
            companions: fields.companions,
            extensions: fields.extensions,
            execution,
        })
    }
}

impl HarnessState {
    #[must_use]
    pub fn new(history: CanonicalHistory, model_profile: ModelProfile, frontier: Frontier) -> Self {
        Self::with_usage(
            history,
            model_profile,
            frontier,
            crate::usage::UsageCheckpoint::empty(),
        )
    }

    pub(crate) fn with_usage(
        history: CanonicalHistory,
        model_profile: ModelProfile,
        frontier: Frontier,
        usage: crate::usage::UsageCheckpoint,
    ) -> Self {
        Self {
            history,
            retired: Vec::new(),
            capabilities: CapabilityState::default(),
            usage: Box::new(usage),
            compatibility: None,
            context: None,
            model_profile,
            retries: 0,
            tool_calls: 0,
            step_ordinal: None,
            tool_corrections: BTreeMap::new(),
            frontier,
            history_evidence: None,
            deferred: None,
            pending_inputs: Vec::new(),
            withdrawn_inputs: Vec::new(),
            incorporated_withdrawals: Vec::new(),
            admissions: None,
            unresolved_primary: None,
            pending_native: None,
            last_response_at: None,
            execution: ExecutionState::default(),
            environments: BTreeMap::new(),
            children: Vec::new(),
            companions: Vec::new(),
            extensions: BTreeMap::new(),
        }
    }

    pub(crate) fn validate(&self, incorporated: &[InputKey]) -> Result<(), SafeFailure> {
        let invalid = || state_failure("checkpoint_frontier_invalid");
        if self.pending_native.as_ref().is_some_and(|pending| {
            pending.response.status != owlagent_core::ResponseStatus::Accepted
                || self.history.messages.iter().any(|message| {
                    matches!(message, Message::Response(response) if response.id == pending.response.id)
                })
                || !pending.response.parts.iter().any(|part| {
                    matches!(part, owlagent_core::ResponsePart::Content(Content::Image { .. }))
                })
                || !matches!(self.frontier,
                    Frontier::Terminal { .. } | Frontier::Interrupted
                    | Frontier::BeforeEffect { .. })
        }) {
            return Err(invalid());
        }
        if self
            .capabilities
            .namespaces()
            .any(|namespace| namespace.id.as_str() == "owlagent.usage")
        {
            return Err(invalid());
        }
        let retired: BTreeSet<_> = self.retired.iter().cloned().collect();
        if retired.len() != self.retired.len()
            || self.history.scope.thread_id.as_str().is_empty()
            || self.history.scope.lineage_id.as_str().is_empty()
            || self.compatibility.as_ref().is_some_and(|key| !key.valid())
            || !self.execution.valid(&self.history.scope.thread_id)
        {
            return Err(invalid());
        }
        if self.unresolved_primary.is_some()
            && !matches!(
                self.frontier,
                Frontier::Interrupted | Frontier::Terminal { .. }
            )
        {
            return Err(invalid());
        }
        self.validate_inputs(incorporated)?;
        if self
            .context
            .as_ref()
            .is_some_and(|context| !context.valid(&self.history.scope, incorporated))
        {
            return Err(invalid());
        }
        let history = validate_history(
            &self.history.scope,
            &self.history,
            &retired,
            self.history_evidence.as_ref(),
        )
        .map_err(|_| invalid())?;
        if self.matches_deferred() && self.matches_frontier(history) {
            Ok(())
        } else {
            Err(invalid())
        }
    }

    fn validate_inputs(&self, incorporated: &[InputKey]) -> Result<(), SafeFailure> {
        let invalid = || state_failure("checkpoint_frontier_invalid");
        let mut withdrawn_incorporated = BTreeSet::new();
        if self
            .incorporated_withdrawals
            .iter()
            .any(|key| !self.withdrawn_inputs.contains(key) || !withdrawn_incorporated.insert(key))
        {
            return Err(invalid());
        }
        let mut inputs = BTreeSet::new();
        for input in incorporated
            .iter()
            .chain(&self.withdrawn_inputs)
            .chain(self.pending_inputs.iter().map(|pending| &pending.key))
        {
            if input.source.as_str().is_empty()
                || input.input_id.as_str().is_empty()
                || !inputs.insert(input)
            {
                return Err(invalid());
            }
        }
        if self
            .pending_inputs
            .iter()
            .any(|input| input.content.is_empty())
        {
            return Err(invalid());
        }
        let mut position = 0;
        let mut submissions = BTreeSet::new();
        let mut admitted = BTreeMap::new();
        for record in self.admissions.as_deref().unwrap_or_default() {
            let receipt = &record.receipt;
            if receipt.position <= position
                || receipt.submission_id.as_str().is_empty()
                || !inputs.contains(&receipt.input)
                || admitted.insert(&receipt.input, receipt.position).is_some()
                || !submissions.insert((&receipt.input.source, &receipt.submission_id))
                || record.fingerprint.len() != 64
                || !record
                    .fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(invalid());
            }
            position = receipt.position;
        }
        let max_incorporated = incorporated
            .iter()
            .chain(&self.incorporated_withdrawals)
            .filter_map(|key| admitted.get(key).copied())
            .max()
            .unwrap_or(0);
        let mut pending_position = 0;
        for pending in &self.pending_inputs {
            if let Some(&pos) = admitted.get(&pending.key) {
                if pos <= pending_position || pos <= max_incorporated {
                    return Err(invalid());
                }
                pending_position = pos;
            }
        }
        let incorporated: BTreeSet<_> = incorporated.iter().collect();
        let canonical_inputs = self
            .history
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Request(request) => Some(&request.parts),
                Message::Response(_) => None,
            })
            .flatten()
            .filter_map(|part| match part {
                RequestPart::UserInput { input, .. } => Some(input),
                _ => None,
            });
        if canonical_inputs
            .into_iter()
            .any(|input| !incorporated.contains(input))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn matches_deferred(&self) -> bool {
        let Some(deferred) = &self.deferred else {
            return !matches!(
                self.history_evidence,
                Some(FrontierEvidence::PendingBatch { .. })
            );
        };
        if deferred.scope != self.history.scope
            || deferred.targets.is_empty()
            || self.step_ordinal != Some(deferred.ordinal)
        {
            return false;
        }
        if !self.valid_deferred_targets(deferred) {
            return false;
        }
        if let Some(output) = &deferred.codeact_output {
            let Some(
                FrontierEvidence::PendingBatch {
                    completed_replies, ..
                }
                | FrontierEvidence::Interrupted {
                    completed_replies, ..
                },
            ) = &self.history_evidence
            else {
                return false;
            };
            if output.call.response_id != deferred.response_id
                || output.name.is_empty()
                || output.contract.is_empty()
                || !completed_replies.iter().any(|reply| {
                    matches!(reply, owlagent_core::CallReply::Return(part)
                        if part.call == output.call && part.disposition == owlagent_core::CallDisposition::Returned)
                })
            {
                return false;
            }
        }
        match &self.history_evidence {
            Some(FrontierEvidence::PendingBatch {
                scope,
                response_id,
                batch_id,
                pending_slots,
                ..
            }) => {
                scope == &deferred.scope
                    && response_id == &deferred.response_id
                    && batch_id == &deferred.batch_id
                    && pending_slots
                        .iter()
                        .filter(|slot| slot.kind != owlagent_core::PendingSlotKind::AwaitingOutput)
                        .map(|slot| (&slot.key, slot.kind.clone()))
                        .eq(deferred
                            .targets
                            .iter()
                            .map(|target| (&target.request.occurrence.call, target.request.slot())))
            }
            Some(FrontierEvidence::Interrupted {
                scope,
                response_id,
                unanswered,
                completed_replies,
            }) => {
                scope == &deferred.scope
                    && response_id == &deferred.response_id
                    && deferred.targets.iter().all(|target| {
                        let call = &target.request.occurrence.call;
                        unanswered.iter().any(|slot| &slot.key == call)
                            || (deferred.accepted.is_some()
                                && completed_replies.iter().any(|reply| reply.call() == call))
                    })
            }
            _ => false,
        }
    }

    fn valid_deferred_targets(&self, deferred: &DeferredBatch) -> bool {
        let Some(Message::Response(response)) = self.history.messages.last() else {
            return false;
        };
        let mut ids = BTreeSet::new();
        let mut slots = BTreeSet::new();
        for target in &deferred.targets {
            let request = &target.request;
            if request.request_id.is_empty()
                || !ids.insert(&request.request_id)
                || !slots.insert(&request.occurrence.call)
                || !response.parts.iter().any(|part| matches!(part, owlagent_core::ResponsePart::ToolCall(call) if call.key == request.occurrence.call))
                || request.occurrence.call.response_id != deferred.response_id
                || request.occurrence.path.is_empty()
                || request.target.is_empty()
                || target.owner.is_empty()
                || target.contract.is_empty()
                || target.incarnation.is_empty()
                || matches!(request.kind, DeferredRequestKind::Approval(_))
                    != target.operation.is_some()
            {
                return false;
            }
        }
        if !deferred.targets.windows(2).all(|pair| {
            pair[0].request.occurrence.call.ordinal < pair[1].request.occurrence.call.ordinal
        }) {
            return false;
        }
        if let Some(accepted) = &deferred.accepted
            && (accepted.len() != deferred.targets.len()
                || !accepted
                    .iter()
                    .zip(&deferred.targets)
                    .all(|(entry, target)| {
                        entry.feedback.request_id == target.request.request_id
                            && entry.feedback.occurrence == target.request.occurrence
                            && match (&entry.feedback.feedback, &target.request.kind) {
                                (
                                    DeferredFeedback::Approval(ApprovalDecision::Approve {
                                        decision_ref,
                                        ..
                                    }),
                                    DeferredRequestKind::Approval(_),
                                ) => {
                                    !decision_ref.is_empty() && entry.operation == target.operation
                                }
                                (
                                    DeferredFeedback::Approval(ApprovalDecision::Deny),
                                    DeferredRequestKind::Approval(_),
                                )
                                | (
                                    DeferredFeedback::External(_),
                                    DeferredRequestKind::ExternalResult(_),
                                )
                                | (DeferredFeedback::Cancelled, _) => entry.operation.is_none(),
                                _ => false,
                            }
                    }))
        {
            return false;
        }
        true
    }

    fn matches_frontier(&self, history: HistoryFrontier) -> bool {
        let sealed_request = self.history.messages.last().is_some_and(
            |message| matches!(message, Message::Request(request) if !request.parts.is_empty()),
        );
        match (&self.frontier, history) {
            (Frontier::ReadyForModel { reason }, HistoryFrontier::Complete) => {
                sealed_request
                    && matches!(
                        (self.retries, reason),
                        (_, NextModel::Primary | NextModel::Recovery)
                            | (1.., NextModel::OutputRetry)
                    )
            }
            (Frontier::BeforeEffect { effect }, history) => {
                let owner = effect.owner.admission_owner();
                let operations = self.execution.entries.iter().filter(|entry| {
                    entry.admission.scope == self.history.scope
                        && entry.admission.owner == owner
                        && entry.execution.as_ref() == effect.owner.execution()
                        && entry.operations.iter().any(|operation| {
                            operation.operation == effect.operation
                                && operation.target == effect.target
                        })
                });
                effect.valid()
                    && operations.count() == 1
                    && match (&effect.owner, history) {
                        (
                            EffectOwner::Tool { occurrence, .. }
                            | EffectOwner::External { occurrence },
                            HistoryFrontier::Interrupted { batch, unanswered },
                        ) => {
                            batch.slots().iter().any(|slot| {
                                slot.key == occurrence.call && slot.kind == CallSlotKind::Function
                            }) && unanswered.iter().any(|slot| {
                                slot.key == occurrence.call
                                    && slot.operations.contains(&effect.operation)
                            })
                        }
                        (
                            EffectOwner::Provider { .. } | EffectOwner::MediaSave { .. },
                            HistoryFrontier::Complete,
                        ) => true,
                        _ => false,
                    }
            }
            (Frontier::Waiting, HistoryFrontier::ProviderSuspended(_)) => sealed_request,
            (Frontier::Waiting, HistoryFrontier::Interrupted { .. }) => self
                .deferred
                .as_ref()
                .is_some_and(|batch| batch.accepted.is_some()),
            (Frontier::Waiting, HistoryFrontier::PendingBatch { .. })
            | (
                Frontier::Interrupted,
                HistoryFrontier::Complete
                | HistoryFrontier::Interrupted { .. }
                | HistoryFrontier::InterruptedPrefix(_),
            )
            | (
                Frontier::Terminal {
                    disposition: RunDisposition::Completed,
                    ..
                },
                HistoryFrontier::Complete,
            )
            | (
                Frontier::Terminal {
                    disposition: RunDisposition::Suspended,
                    ..
                },
                HistoryFrontier::ProviderSuspended(_) | HistoryFrontier::PendingBatch { .. },
            )
            | (
                Frontier::Terminal {
                    disposition: RunDisposition::Failed(_) | RunDisposition::Cancelled,
                    ..
                },
                _,
            ) => true,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Format;

impl Serialize for Format {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(1)
    }
}

impl<'de> Deserialize<'de> for Format {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match u32::deserialize(deserializer)? {
            1 => Ok(Self),
            _ => Err(de::Error::custom("unsupported checkpoint schema version")),
        }
    }
}

fn present_execution<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ExecutionState>, D::Error> {
    ExecutionState::deserialize(deserializer).map(Some)
}

fn legacy_obligations<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<()>, D::Error> {
    if Vec::<OperationId>::deserialize(deserializer)?.is_empty() {
        Ok(Some(()))
    } else {
        Err(de::Error::custom(
            "legacy obligations are missing execution correlation",
        ))
    }
}

pub(crate) fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

/// Immutable payload shared with the Host. The wire form is validated on decode.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "CandidateFields")]
pub struct CheckpointCandidate(CandidateFields);

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CandidateFields {
    cut_id: CutId,
    run_id: RunId,
    lineage_id: LineageId,
    #[serde(deserialize_with = "required_option")]
    predecessor_cut_id: Option<CutId>,
    base_revision: u64,
    writer_epoch: u64,
    boundary_seq: u64,
    kind: BoundaryKind,
    observation_through: u64,
    state: HarnessState,
    incorporated_inputs: Vec<InputKey>,
    refs: Vec<BlobRef>,
}

impl CheckpointCandidate {
    /// Construct a detached cut with the exact declared transitive closure.
    ///
    /// # Errors
    /// Rejects incompatible scope, identity, frontier or reference evidence.
    pub fn new(
        cut_id: CutId,
        selection: &PublicationSelection,
        boundary_seq: u64,
        observation_through: u64,
        state: HarnessState,
        incorporated_inputs: Vec<InputKey>,
    ) -> Result<Self, SafeFailure> {
        if selection.scope != state.history.scope {
            return Err(state_failure("checkpoint_scope_mismatch"));
        }
        let refs = blobs::closure(&state)?;
        Self::sealed(
            cut_id,
            selection,
            boundary_seq,
            observation_through,
            state,
            incorporated_inputs,
            refs,
        )
    }

    pub(crate) fn sealed(
        cut_id: CutId,
        selection: &PublicationSelection,
        boundary_seq: u64,
        observation_through: u64,
        state: HarnessState,
        incorporated_inputs: Vec<InputKey>,
        refs: Vec<BlobRef>,
    ) -> Result<Self, SafeFailure> {
        Self::checked(CandidateFields {
            cut_id,
            run_id: selection.writer_run.clone(),
            lineage_id: selection.scope.lineage_id.clone(),
            predecessor_cut_id: selection.predecessor_cut_id.clone(),
            base_revision: selection.base_revision,
            writer_epoch: selection.writer_epoch,
            boundary_seq,
            kind: state.frontier.kind(),
            observation_through,
            state,
            incorporated_inputs,
            refs,
        })
    }

    fn checked(fields: CandidateFields) -> Result<Self, SafeFailure> {
        if fields.cut_id.as_str().is_empty()
            || fields.run_id.as_str().is_empty()
            || fields
                .predecessor_cut_id
                .as_ref()
                .is_some_and(|id| id.as_str().is_empty() || id == &fields.cut_id)
            || fields.writer_epoch == 0
            || (fields.base_revision == 0) != fields.predecessor_cut_id.is_none()
            || fields.boundary_seq == 0
            || fields.lineage_id != fields.state.history.scope.lineage_id
            || fields.kind != fields.state.frontier.kind()
        {
            return Err(state_failure("checkpoint_manifest_invalid"));
        }
        fields.state.validate(&fields.incorporated_inputs)?;
        Ok(Self(fields))
    }

    #[must_use]
    pub fn cut_id(&self) -> &CutId {
        &self.0.cut_id
    }
    #[must_use]
    pub fn run_id(&self) -> &RunId {
        &self.0.run_id
    }
    #[must_use]
    pub fn lineage_id(&self) -> &LineageId {
        &self.0.lineage_id
    }
    #[must_use]
    pub fn predecessor_cut_id(&self) -> Option<&CutId> {
        self.0.predecessor_cut_id.as_ref()
    }
    #[must_use]
    pub fn base_revision(&self) -> u64 {
        self.0.base_revision
    }
    #[must_use]
    pub fn writer_epoch(&self) -> u64 {
        self.0.writer_epoch
    }
    #[must_use]
    pub fn boundary_seq(&self) -> u64 {
        self.0.boundary_seq
    }
    #[must_use]
    pub fn kind(&self) -> BoundaryKind {
        self.0.kind
    }
    #[must_use]
    pub fn observation_through(&self) -> u64 {
        self.0.observation_through
    }
    #[must_use]
    pub fn state(&self) -> &HarnessState {
        &self.0.state
    }
    #[must_use]
    pub fn incorporated_inputs(&self) -> &[InputKey] {
        &self.0.incorporated_inputs
    }
    #[must_use]
    pub fn refs(&self) -> &[BlobRef] {
        &self.0.refs
    }
}

impl TryFrom<CandidateFields> for CheckpointCandidate {
    type Error = &'static str;

    fn try_from(fields: CandidateFields) -> Result<Self, Self::Error> {
        if blobs::closure(&fields.state).map_err(|_| "invalid checkpoint blob closure")?
            != fields.refs
        {
            return Err("invalid checkpoint blob manifest");
        }
        if fields.state.usage.positions(&fields.lineage_id).is_none() {
            return Err("invalid checkpoint usage evidence");
        }
        Self::checked(fields).map_err(|_| "invalid checkpoint candidate")
    }
}

pub(crate) fn state_failure(code: &str) -> SafeFailure {
    failure(
        ErrorKind::StateOrIntegrity,
        code,
        "Checkpoint state or publication could not be verified.",
    )
}
