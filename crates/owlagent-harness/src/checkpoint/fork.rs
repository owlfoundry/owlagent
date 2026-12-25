use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use owlagent_core::{
    BlobRef, BytesValue, CallDisposition, CallKey, CutId, EffectDisposition, ExecutionId,
    FailureCorrelation, HistoryFrontier, HistoryScope, InputKey, LineageId, OperationId,
    RequestPart, SafeFailure, TerminalEffectOutcome, ThreadId, validate_history,
};
use owlagent_model::ModelFuture;
use owlagent_storage::{
    StoreError,
    state::{PinId, StateBlobStore},
};
use serde::{Deserialize, Serialize};

use super::{
    CheckpointCandidate, Frontier, HarnessState, PortableState, PublicationSelection, blobs,
    state_failure,
};
use crate::{
    capability::Namespace,
    tools::{AdmissionKey, EffectOwner, ExecutionEntry},
    usage::UsageCheckpoint,
};

const CHILD_VERSION: u32 = 1;

/// Fresh detached identity. A Host chooses the initial writer before copying any blobs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkTarget {
    pub scope: HistoryScope,
    pub cut_id: CutId,
}

impl ForkTarget {
    #[must_use]
    pub fn allocate() -> Self {
        Self {
            scope: fresh_scope(),
            cut_id: CutId::new(uuid::Uuid::new_v4().to_string()),
        }
    }

    #[must_use]
    pub fn pin_id(&self) -> PinId {
        blobs::pin_id(&self.cut_id)
    }
}

/// A Host codec may rewrite its private payload when explicitly declared locators change.
/// It receives verified inline payload bytes and the old/new mappings for its own references.
pub type ForkNamespaceRebind =
    dyn Fn(&Namespace, &[(BlobRef, BlobRef)]) -> Result<BytesValue, SafeFailure> + Send + Sync;

/// Terminal evidence from the Host record for an accepted asynchronous external request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExternalSettlement {
    Answered,
    Cancelled,
}

/// Verify the original admission, operation and execution against the Host's terminal record.
pub type VerifyExternalSettlement<'a> = dyn Fn(&AdmissionKey, &OperationId, &ExecutionId) -> Option<ExternalSettlement>
    + Send
    + Sync
    + 'a;

pub struct ForkStores<'a> {
    pub source: Option<&'a dyn StateBlobStore>,
    pub target: Option<&'a dyn StateBlobStore>,
    pub rebind_namespace: Option<&'a ForkNamespaceRebind>,
    pub verify_external_settlement: Option<&'a VerifyExternalSettlement<'a>>,
}

/// Closed receipts copied as history, with no execution or ordering authority in the new scope.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoricalSettlement {
    pub(super) call: CallKey,
    proof: HistoricalProof,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum HistoricalProof {
    Retained(ExecutionId),
    Interrupted(BTreeSet<OperationId>),
    Failed {
        operation: OperationId,
        execution: Option<ExecutionId>,
    },
}

/// Supported codec for passive, detached child continuation state.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PassiveChild {
    pub state: HarnessState,
    pub incorporated_inputs: Vec<InputKey>,
}

impl PassiveChild {
    pub(crate) async fn decode(
        value: &PortableState,
        store: Option<&dyn StateBlobStore>,
    ) -> Result<Self, SafeFailure> {
        decode_child(value, store).await.map_err(|_| invalid())
    }

    pub(crate) async fn capture(
        cut: &CheckpointCandidate,
        store: Option<&dyn StateBlobStore>,
    ) -> Result<Self, SafeFailure> {
        let state = cut.state();
        if !state.environments.is_empty()
            || !matches!(&state.frontier, Frontier::Terminal { disposition: crate::run::RunDisposition::Completed, cleanup } if cleanup.is_empty())
        {
            return Err(invalid());
        }
        complete(state, cut.incorporated_inputs(), None)?;
        validate_children(state, store).await?;
        blobs::verify_refs(store, cut.refs())
            .await
            .map_err(|_| invalid())?;
        Ok(Self {
            state: state.clone(),
            incorporated_inputs: cut.incorporated_inputs().to_vec(),
        })
    }

    /// # Errors
    /// Fails when the child has an invalid frontier or a conflicting blob closure.
    pub fn encode(&self) -> Result<PortableState, SafeFailure> {
        self.state.validate(&self.incorporated_inputs)?;
        Ok(PortableState {
            version: CHILD_VERSION,
            payload: BytesValue::Inline(serde_json::to_vec(self).map_err(|_| invalid())?.into()),
            refs: blobs::closure(&self.state)?,
        })
    }
}

impl CheckpointCandidate {
    /// Copy a complete continuation under independently authorized source and target stores.
    /// The Host owns cut authorization, selected writer, and subsequent publication.
    ///
    /// # Errors
    /// Rejects open obligations, incompatible child state, missing or invalid blobs, and store failures.
    /// `checkpoint_fork_outcome_unknown` retains the target pin for reconciliation by the Host.
    pub async fn fork(
        &self,
        target: &ForkTarget,
        selection: &PublicationSelection,
        stores: ForkStores<'_>,
        deadline: Instant,
    ) -> Result<Self, SafeFailure> {
        let original = &self.state().history.scope;
        if target.cut_id.as_str().is_empty()
            || selection.writer_run.as_str().is_empty()
            || target.scope != selection.scope
            || original.thread_id == target.scope.thread_id
            || original.lineage_id == target.scope.lineage_id
            || self.cut_id() == &target.cut_id
            || self.run_id() == &selection.writer_run
            || selection.predecessor_cut_id.is_some()
            || selection.base_revision != 0
            || selection.writer_epoch == 0
        {
            return Err(invalid());
        }
        let pin = target.pin_id();
        let mut transfer = Transfer {
            stores,
            pin: &pin,
            copied: BTreeMap::new(),
            wrote: false,
        };
        let inputs = self.incorporated_inputs();
        let result = tokio::time::timeout_at(deadline.into(), async {
            let state = transfer
                .copy_tree(self.state().clone(), inputs, target.scope.clone())
                .await?;
            let refs = blobs::closure(&state).map_err(ForkError::State)?;
            let cut = Self::sealed(
                target.cut_id.clone(),
                selection,
                1,
                0,
                state,
                inputs.to_vec(),
                refs,
            )
            .map_err(ForkError::State)?;
            if !cut.refs().is_empty() {
                let store = transfer.stores.target.ok_or(StoreError::Unavailable)?;
                store.pin(&pin, cut.refs()).await?;
                blobs::verify_refs(Some(store), cut.refs()).await?;
            }
            Ok::<_, ForkError>(cut)
        })
        .await;
        match result {
            Ok(Ok(cut)) => Ok(cut),
            Ok(Err(ForkError::Store(StoreError::OutcomeUnknown))) => Err(unknown()),
            Err(_) if transfer.wrote => Err(unknown()),
            Err(_) => Err(invalid()),
            Ok(Err(error)) => {
                if transfer.wrote
                    && let Some(store) = transfer.stores.target
                    && !matches!(
                        tokio::time::timeout_at(deadline.into(), store.release_pin(&pin)).await,
                        Ok(Ok(()))
                    )
                {
                    return Err(unknown());
                }
                Err(match error {
                    ForkError::State(failure) => failure,
                    ForkError::Store(_) => invalid(),
                })
            }
        }
    }
}

enum ForkError {
    State(SafeFailure),
    Store(StoreError),
}

impl From<StoreError> for ForkError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

struct Transfer<'a> {
    stores: ForkStores<'a>,
    pin: &'a PinId,
    copied: BTreeMap<String, (BlobRef, BlobRef)>,
    wrote: bool,
}

impl Transfer<'_> {
    fn copy_tree<'a>(
        &'a mut self,
        mut state: HarnessState,
        inputs: &'a [InputKey],
        scope: HistoryScope,
    ) -> ModelFuture<'a, Result<HarnessState, ForkError>> {
        Box::pin(async move {
            let historical = complete(&state, inputs, self.stores.verify_external_settlement)
                .map_err(ForkError::State)?;
            state.history.scope = scope;
            state
                .capabilities
                .remove_builtin(crate::capability::memory::FILE_OWNER);
            state
                .capabilities
                .remove_builtin(crate::capability::memory::RECORD_OWNER);
            for message in &mut state.history.messages {
                if let owlagent_core::Message::Response(response) = message {
                    response.provider_response_id = None;
                }
            }
            state.execution = crate::tools::ExecutionState::default();
            *state.usage = UsageCheckpoint::empty();
            state.retries = 0;
            state.step_ordinal = None;
            state.tool_corrections.clear();
            state.admissions = None;
            state.withdrawn_inputs.clear();
            state.incorporated_withdrawals.clear();
            state.environments.clear();
            if !historical.is_empty() {
                state
                    .context
                    .get_or_insert_with(Default::default)
                    .historical_settlements = historical;
            }
            if let Some(context) = &mut state.context {
                context.receipts.clear();
                context.clear_deferred();
            }
            state.frontier = Frontier::Interrupted;
            let children = std::mem::take(&mut state.children);
            for value in blobs::mutable_values(&mut state, |_| false) {
                self.copy_value(value).await?;
            }
            for namespace in state.capabilities.namespaces_mut() {
                self.copy_namespace(namespace).await?;
            }
            for reference in &mut state.companions {
                *reference = self.copy_ref(reference).await?;
            }
            for child in children {
                let mut child = decode_child(&child, self.stores.source).await?;
                child.state = self
                    .copy_tree(child.state, &child.incorporated_inputs, fresh_scope())
                    .await?;
                let mut encoded = child.encode().map_err(ForkError::State)?;
                if self.stores.target.is_some()
                    && let BytesValue::Inline(bytes) = encoded.payload
                {
                    encoded.payload = BytesValue::Ref(self.put(bytes).await?);
                }
                state.children.push(encoded);
            }
            state.validate(inputs).map_err(ForkError::State)?;
            Ok(state)
        })
    }

    async fn copy_namespace(&mut self, namespace: &mut Namespace) -> Result<(), ForkError> {
        let mut changed = Vec::new();
        for reference in &mut namespace.refs {
            let mapped = self.copy_ref(reference).await?;
            if mapped != *reference {
                changed.push((reference.clone(), mapped.clone()));
            }
            *reference = mapped;
        }
        if changed.is_empty() {
            self.copy_value(&mut namespace.payload).await?;
        } else {
            let rebind = self
                .stores
                .rebind_namespace
                .ok_or_else(|| ForkError::State(invalid()))?;
            let mut decoded = namespace.clone();
            if let BytesValue::Ref(reference) = &namespace.payload {
                decoded.payload =
                    BytesValue::Inline(blobs::load_verified(self.stores.source, reference).await?);
            }
            let BytesValue::Inline(bytes) = rebind(&decoded, &changed).map_err(ForkError::State)?
            else {
                return Err(ForkError::State(invalid()));
            };
            namespace.payload = BytesValue::Ref(self.put(bytes).await?);
        }
        Ok(())
    }

    async fn copy_value(&mut self, value: &mut BytesValue) -> Result<(), ForkError> {
        if let BytesValue::Ref(reference) = value {
            *reference = self.copy_ref(reference).await?;
        }
        Ok(())
    }

    async fn copy_ref(&mut self, reference: &BlobRef) -> Result<BlobRef, ForkError> {
        if let Some((old, new)) = self.copied.get(&reference.locator) {
            return if old == reference {
                Ok(new.clone())
            } else {
                Err(ForkError::State(invalid()))
            };
        }
        let bytes = blobs::load_verified(self.stores.source, reference).await?;
        let target = self.put(bytes).await?;
        self.copied.insert(
            reference.locator.clone(),
            (reference.clone(), target.clone()),
        );
        Ok(target)
    }

    async fn put(&mut self, bytes: bytes::Bytes) -> Result<BlobRef, ForkError> {
        let target = self.stores.target.ok_or(StoreError::Unavailable)?;
        self.wrote = true;
        let reference = target.put(self.pin, bytes.clone()).await?;
        blobs::verify(&reference, &bytes)?;
        Ok(reference)
    }
}

async fn decode_child(
    value: &PortableState,
    source: Option<&dyn StateBlobStore>,
) -> Result<PassiveChild, ForkError> {
    if value.version != CHILD_VERSION {
        return Err(ForkError::State(invalid()));
    }
    let bytes = match &value.payload {
        BytesValue::Inline(bytes) => bytes.clone(),
        BytesValue::Ref(reference) => blobs::load_verified(source, reference).await?,
    };
    let child: PassiveChild =
        serde_json::from_slice(&bytes).map_err(|_| ForkError::State(invalid()))?;
    if value.refs != blobs::closure(&child.state).map_err(ForkError::State)? {
        return Err(ForkError::State(invalid()));
    }
    Ok(child)
}

pub(crate) async fn validate_children(
    state: &HarnessState,
    store: Option<&dyn StateBlobStore>,
) -> Result<(), SafeFailure> {
    let mut stack = state.children.clone();
    let mut scopes = std::collections::BTreeSet::from([state.history.scope.clone()]);
    while let Some(value) = stack.pop() {
        let child = decode_child(&value, store).await.map_err(|_| invalid())?;
        if !scopes.insert(child.state.history.scope.clone()) || !child.state.environments.is_empty()
        {
            return Err(invalid());
        }
        complete(&child.state, &child.incorporated_inputs, None)?;
        stack.extend(child.state.children);
    }
    Ok(())
}

fn complete(
    state: &HarnessState,
    inputs: &[InputKey],
    verify_external: Option<&VerifyExternalSettlement<'_>>,
) -> Result<BTreeSet<HistoricalSettlement>, SafeFailure> {
    state.validate(inputs)?;
    if matches!(
        state.frontier,
        Frontier::Waiting | Frontier::BeforeEffect { .. }
    ) || state.deferred.is_some()
        || !state.pending_inputs.is_empty()
        || state.history_evidence.is_some()
        || state.unresolved_primary.is_some()
        || state.pending_native.is_some()
        || state.usage.unresolved()
        || state
            .usage
            .positions(&state.history.scope.lineage_id)
            .is_none()
        || !state.execution.complete_for_fork()
        || state
            .context
            .as_ref()
            .is_some_and(|context| context.recovery.is_some())
        || validate_history(
            &state.history.scope,
            &state.history,
            &state.retired.iter().cloned().collect(),
            None,
        )
        .map_err(|_| invalid())?
            != HistoryFrontier::Complete
    {
        return Err(invalid());
    }
    closed_receipts(state, verify_external)
}

fn closed_receipts(
    state: &HarnessState,
    verify_external: Option<&VerifyExternalSettlement<'_>>,
) -> Result<BTreeSet<HistoricalSettlement>, SafeFailure> {
    let entries: Vec<_> = state
        .execution
        .entries
        .iter()
        .filter(|entry| entry.admission.scope == state.history.scope)
        .collect();
    verify_external_requests(&entries, verify_external)?;
    let mut historical = BTreeSet::new();
    for reply in super::compaction::request_parts(&state.history.messages).filter_map(|part| {
        if let RequestPart::ToolReturn(reply) = part {
            Some(reply)
        } else {
            None
        }
    }) {
        let proof = match &reply.disposition {
            CallDisposition::Retained { execution_id } => {
                HistoricalProof::Retained(execution_id.clone())
            }
            CallDisposition::Interrupted {
                effect: EffectDisposition::Dispatched | EffectDisposition::UnknownEffect,
                operations,
            } => {
                if operations.is_empty() {
                    return Err(invalid());
                }
                HistoricalProof::Interrupted(operations.iter().cloned().collect())
            }
            CallDisposition::Failed(failure)
                if matches!(
                    failure.effect,
                    Some(EffectDisposition::Dispatched | EffectDisposition::UnknownEffect)
                ) =>
            {
                historical.insert(
                    failed_settlement(state, &entries, &reply.call, failure).ok_or_else(invalid)?,
                );
                continue;
            }
            _ => continue,
        };
        let settlement = HistoricalSettlement {
            call: reply.call.clone(),
            proof,
        };
        let already_historical = state
            .context
            .as_ref()
            .is_some_and(|context| context.historical_settlements.contains(&settlement));
        if !already_historical {
            let matching = || {
                entries
                    .iter()
                    .copied()
                    .filter(|entry| entry.admission.owner.call() == Some(&reply.call))
            };
            let closed = match &settlement.proof {
                HistoricalProof::Retained(execution) => {
                    matching()
                        .filter(|entry| {
                            entry.parent.is_none()
                                && entry.execution.as_ref() == Some(execution)
                                && match &entry.admission.owner {
                                    EffectOwner::Tool { .. } => entry
                                        .receipt
                                        .as_ref()
                                        .is_some_and(|receipt| &receipt.execution == execution),
                                    EffectOwner::External { .. } => {
                                        entry.operations.iter().any(|operation| {
                                            operation.disposition == Some(EXTERNAL_ACCEPTED)
                                        })
                                    }
                                    _ => false,
                                }
                        })
                        .take(2)
                        .count()
                        == 1
                }
                HistoricalProof::Interrupted(operations) => operations.iter().all(|operation| {
                    matching()
                        .filter(|entry| {
                            entry
                                .operations
                                .iter()
                                .any(|record| &record.operation == operation)
                        })
                        .count()
                        == 1
                }),
                HistoricalProof::Failed { .. } => false,
            };
            if !closed {
                return Err(invalid());
            }
        }
        historical.insert(settlement);
    }
    Ok(historical)
}

fn failed_settlement(
    state: &HarnessState,
    entries: &[&ExecutionEntry],
    call: &CallKey,
    failure: &SafeFailure,
) -> Option<HistoricalSettlement> {
    let matches_correlation =
        |operation: &OperationId, execution: Option<&ExecutionId>| match &failure.correlation {
            Some(FailureCorrelation::Call(key)) => key == call,
            Some(FailureCorrelation::Operation(id)) => id == operation,
            Some(FailureCorrelation::Execution(id)) => Some(id) == execution,
            _ => true,
        };
    if let Some(saved) = state.context.as_ref().and_then(|context| {
        context.historical_settlements.iter().find(|settlement| {
            &settlement.call == call && matches!(&settlement.proof, HistoricalProof::Failed { operation, execution } if matches_correlation(operation, execution.as_ref()))
        })
    }) {
        return Some(saved.clone());
    }

    // A failed reply does not carry Interrupted's operation list. Require a unique
    // settled operation for this call, honoring any more specific failure correlation.
    let mut matching = entries
        .iter()
        .filter(|entry| entry.admission.owner.call() == Some(call))
        .flat_map(|entry| {
            entry.operations.iter().filter_map(|record| {
                matches_correlation(&record.operation, entry.execution.as_ref())
                    .then_some((&record.operation, &entry.execution))
            })
        });
    let (operation, execution) = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    Some(HistoricalSettlement {
        call: call.clone(),
        proof: HistoricalProof::Failed {
            operation: operation.clone(),
            execution: execution.clone(),
        },
    })
}

const EXTERNAL_ACCEPTED: EffectDisposition = EffectDisposition::Terminal {
    outcome: TerminalEffectOutcome::Succeeded,
};

fn verify_external_requests(
    entries: &[&ExecutionEntry],
    verify_external: Option<&VerifyExternalSettlement<'_>>,
) -> Result<(), SafeFailure> {
    // Admission success only proves the external request was created. Check even those
    // whose original reply has been compacted out of the history.
    for entry in entries
        .iter()
        .filter(|entry| matches!(entry.admission.owner, EffectOwner::External { .. }))
    {
        for operation in entry
            .operations
            .iter()
            .filter(|operation| operation.disposition == Some(EXTERNAL_ACCEPTED))
        {
            let execution = entry.execution.as_ref().ok_or_else(invalid)?;
            if verify_external
                .and_then(|verify| verify(&entry.admission, &operation.operation, execution))
                .is_none()
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

fn fresh_scope() -> HistoryScope {
    HistoryScope {
        thread_id: ThreadId::new(uuid::Uuid::new_v4().to_string()),
        lineage_id: LineageId::new(uuid::Uuid::new_v4().to_string()),
    }
}

fn invalid() -> SafeFailure {
    state_failure("checkpoint_fork_invalid")
}
fn unknown() -> SafeFailure {
    state_failure("checkpoint_fork_outcome_unknown")
}
