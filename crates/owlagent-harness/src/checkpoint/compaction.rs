use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{
    BlobIntegrity, BlobRef, BytesValue, CanonicalHistory, Content, ContinuationSource,
    HistoryFrontier, HistoryScope, InputKey, LineageId, Message, ModelRequest, RequestPart,
    ResponseId, SafeFailure, validate_history,
};
use owlagent_storage::state::StateBlobStore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(feature = "realtime")]
use super::Frontier;
use super::{CheckpointCandidate, HarnessState, blobs, fork::HistoricalSettlement, state_failure};
use crate::{
    run::{
        compaction::{ensure_recovery_request, ready},
        recovery::fresh_links,
    },
    tools::{CatalogBlocker, CatalogDependency, ExecutionState},
};

const BASIS_VERSION: u32 = 1;
pub(crate) const MAX_SUMMARY_BYTES: usize = 32 * 1024;

/// Summary text stays data. Source references identify the canonical inputs and responses used.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionReplacement {
    pub summary: String,
    pub input_sources: BTreeSet<InputKey>,
    pub response_sources: BTreeSet<ResponseId>,
    pub replay: BTreeSet<InputKey>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionBasis {
    pub version: u32,
    pub digest: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionDependencies {
    pub inputs: BTreeSet<InputKey>,
    pub responses: BTreeSet<ResponseId>,
    pub digest: String,
}

/// The basis is equality evidence, not permission to change the selected continuation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionPatch {
    pub scope: HistoryScope,
    pub patch_id: String,
    pub prefix_count: usize,
    pub basis: CompactionBasis,
    pub dependencies: CompactionDependencies,
    pub replacement: CompactionReplacement,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchReceipt {
    pub fingerprint: String,
    pub basis: CompactionBasis,
    pub result_message_count: usize,
    pub result_frontier_digest: String,
    pub retired_responses: usize,
    pub removed_messages: usize,
    pub inputs: BTreeSet<InputKey>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PatchDisposition {
    Applied(PatchReceipt),
    AlreadyApplied(PatchReceipt),
    Deferred,
    Stale,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryScope {
    pub lineage_id: LineageId,
    pub decision_id: String,
    pub lossy_consumed: bool,
    pub(crate) summarized: bool,
}

/// Portable context evidence. Request-local instruction and retrieval values do not live here.
#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextState {
    pub receipts: BTreeMap<String, PatchReceipt>,
    pub recovery: Option<RecoveryScope>,
    pub skills: Vec<crate::run::SkillSelection>,
    pub deferred: Option<CompactionPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deferred_recovery: Option<RecoveryScope>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    deferred_blockers: BTreeSet<CatalogBlocker>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) historical_settlements: BTreeSet<HistoricalSettlement>,
}

impl ContextState {
    pub(crate) fn clear_deferred(&mut self) {
        self.deferred = None;
        self.deferred_recovery = None;
        self.deferred_blockers.clear();
    }

    pub(super) fn valid(&self, scope: &HistoryScope, incorporated: &[InputKey]) -> bool {
        let inputs: BTreeSet<_> = incorporated.iter().collect();
        self.receipts.iter().all(|(id, receipt)| {
            !id.is_empty()
                && is_digest(&receipt.fingerprint)
                && receipt.basis.version == BASIS_VERSION
                && is_digest(&receipt.basis.digest)
                && receipt.result_message_count > 0
                && is_digest(&receipt.result_frontier_digest)
                && receipt.removed_messages > 0
                && receipt.inputs.iter().all(|key| inputs.contains(key))
        }) && self.recovery.as_ref().is_none_or(|recovery| {
            recovery.lineage_id == scope.lineage_id && !recovery.decision_id.is_empty()
        }) && self.deferred.as_ref().map_or_else(
            || self.deferred_blockers.is_empty(),
            |patch| {
                patch.valid(scope)
                    && !self.deferred_blockers.is_empty()
                    && self.deferred_blockers.iter().all(|blocker| {
                        &blocker.admission.scope == scope
                            && patch.dependencies.responses.contains(&blocker.response)
                            && blocker
                                .execution
                                .as_ref()
                                .is_none_or(|id| !id.as_str().is_empty())
                    })
            },
        ) && self.deferred_recovery.as_ref().is_none_or(|pending| {
            self.deferred.is_some()
                && self.recovery.as_ref().is_some_and(|current| {
                    current.lineage_id == pending.lineage_id
                        && current.decision_id == pending.decision_id
                })
        }) && self
            .skills
            .iter()
            .all(|selection| selection.reference.valid())
    }
}

impl CheckpointCandidate {
    /// Capture a proposal against this cut. The scoped store verifies referenced bytes first.
    ///
    /// # Errors
    /// Fails if the prefix is incomplete, references cannot be verified, or replacement is invalid.
    pub async fn capture_compaction(
        &self,
        patch_id: String,
        prefix_count: usize,
        replacement: CompactionReplacement,
        store: Option<&dyn StateBlobStore>,
    ) -> Result<CompactionPatch, SafeFailure> {
        if prefix_count > self.state().history.messages.len() {
            return Err(invalid());
        }
        let mut state = self.state().clone();
        let suffix = state.history.messages.split_off(prefix_count);
        for value in blobs::history_values(&mut state.history) {
            if let BytesValue::Ref(reference) = value {
                *value = BytesValue::Inline(
                    blobs::load_verified(store, reference)
                        .await
                        .map_err(|_| invalid())?,
                );
            }
        }
        state.history.messages.extend(suffix);
        capture(
            &state,
            self.incorporated_inputs(),
            patch_id,
            prefix_count,
            replacement,
        )
    }
}

/// Size of the confirmed textual Live transcript and tool payloads that are eligible for a fold.
#[cfg(feature = "realtime")]
pub(crate) const LIVE_COMPACTION_BYTES: usize = 64 * 1024;

#[cfg(feature = "realtime")]
impl HarnessState {
    /// Build a summary proposal from a closed Live frontier without contacting a provider.
    /// Resolving state blob references is the Host's responsibility before calling this method.
    #[must_use]
    pub fn prepare_live_compaction(
        &self,
        incorporated: &[InputKey],
        patch_id: String,
    ) -> Option<(CompactionPatch, String)> {
        if self.history_evidence.is_some()
            || self.deferred.is_some()
            || self.unresolved_primary.is_some()
            || self.pending_native.is_some()
            || self
                .context
                .as_ref()
                .is_some_and(|context| context.deferred.is_some())
            || !matches!(
                self.frontier,
                Frontier::Interrupted | Frontier::ReadyForModel { .. } | Frontier::Terminal { .. }
            )
        {
            return None;
        }
        let history = crate::run::realtime::seed_history(&self.history.messages, None);
        let bytes: usize = history.iter().map(|turn| turn.text.len()).sum();
        if bytes < LIVE_COMPACTION_BYTES {
            return None;
        }
        let replay = BTreeSet::new();
        let text = crate::run::compaction::summary_text(&self.history.messages, &replay);
        let patch = capture(
            self,
            incorporated,
            patch_id,
            self.history.messages.len(),
            CompactionReplacement {
                summary: "Pending summary".into(),
                input_sources: BTreeSet::new(),
                response_sources: BTreeSet::new(),
                replay,
            },
        )
        .ok()?;
        Some((patch, text))
    }
}

impl CompactionPatch {
    fn valid(&self, scope: &HistoryScope) -> bool {
        &self.scope == scope
            && !self.patch_id.is_empty()
            && self.prefix_count > 0
            && self.basis.version == BASIS_VERSION
            && is_digest(&self.basis.digest)
            && is_digest(&self.dependencies.digest)
            && !self.replacement.summary.trim().is_empty()
            && self.replacement.summary.len() <= MAX_SUMMARY_BYTES
            && self
                .replacement
                .input_sources
                .is_subset(&self.dependencies.inputs)
            && self
                .replacement
                .response_sources
                .is_subset(&self.dependencies.responses)
            && self.replacement.replay.is_subset(&self.dependencies.inputs)
    }
}

pub(crate) fn capture(
    state: &HarnessState,
    incorporated: &[InputKey],
    patch_id: String,
    prefix_count: usize,
    replacement: CompactionReplacement,
) -> Result<CompactionPatch, SafeFailure> {
    let (basis, dependencies) =
        basis(state, incorporated, prefix_count, &state.execution).ok_or_else(invalid)?;
    let patch = CompactionPatch {
        scope: state.history.scope.clone(),
        patch_id,
        prefix_count,
        basis,
        dependencies,
        replacement,
    };
    if patch.valid(&state.history.scope) && preserves_fresh(&state.history, &patch) {
        Ok(patch)
    } else {
        Err(invalid())
    }
}

fn check_basis(
    state: &HarnessState,
    incorporated: &[InputKey],
    patch: &CompactionPatch,
    execution: &ExecutionState,
) -> bool {
    basis(state, incorporated, patch.prefix_count, execution).is_some_and(
        |(basis, dependencies)| basis == patch.basis && dependencies == patch.dependencies,
    )
}

pub(crate) fn apply(
    state: &mut HarnessState,
    incorporated: &[InputKey],
    patch: &CompactionPatch,
    execution: &ExecutionState,
    catalog: &[CatalogDependency],
    recovery: Option<RecoveryScope>,
) -> PatchDisposition {
    if !patch.valid(&state.history.scope) {
        return PatchDisposition::Rejected;
    }
    let Some(fingerprint) = digest("proposal", patch) else {
        return PatchDisposition::Rejected;
    };
    if let Some(receipt) = state
        .context
        .as_ref()
        .and_then(|context| context.receipts.get(&patch.patch_id))
    {
        return if receipt.fingerprint == fingerprint {
            PatchDisposition::AlreadyApplied(receipt.clone())
        } else {
            PatchDisposition::Rejected
        };
    }
    if !preserves_fresh(&state.history, patch) {
        return PatchDisposition::Rejected;
    }
    let mut blockers =
        execution.catalog_blockers(&patch.scope, &patch.dependencies.responses, catalog);
    if let Some(context) = &state.context
        && let Some(deferred) = &context.deferred
    {
        if deferred != patch {
            return PatchDisposition::Rejected;
        }
        blockers.extend(
            context
                .deferred_blockers
                .iter()
                .filter(|blocker| !execution.settled_catalog_blocker(blocker))
                .cloned(),
        );
    }
    if !blockers.is_empty() {
        let context = state.context.get_or_insert_with(ContextState::default);
        context.deferred = Some(patch.clone());
        context.deferred_recovery = recovery;
        context.deferred_blockers = blockers;
        return PatchDisposition::Deferred;
    }
    if !check_basis(state, incorporated, patch, execution) {
        return PatchDisposition::Stale;
    }
    let Some((detached, receipt)) = replaced(state, incorporated, patch, fingerprint, recovery)
    else {
        return PatchDisposition::Rejected;
    };
    *state = detached;
    PatchDisposition::Applied(receipt)
}

fn replacement_part(
    prefix: &[Message],
    patch: &CompactionPatch,
    recovery: Option<&RecoveryScope>,
) -> RequestPart {
    let mut part = RequestPart::Continuation {
        source: ContinuationSource::Transformation,
        reason: "compaction".into(),
        context: vec![Content::Text(patch.replacement.summary.clone())],
        annotations: BTreeMap::from([
            (
                "owlagent.compaction.input_sources".into(),
                serde_json::json!(patch.replacement.input_sources),
            ),
            (
                "owlagent.compaction.response_sources".into(),
                serde_json::json!(patch.replacement.response_sources),
            ),
        ]),
    };
    if recovery.is_some_and(|scope| scope.lossy_consumed) {
        use crate::run::context_recovery::{INPUT_PROVENANCE, provenance};
        let annotations = provenance("recovery");
        let latest = request_parts(prefix)
            .filter_map(|part| match part {
                RequestPart::UserInput {
                    input, annotations, ..
                } if annotations
                    .get(INPUT_PROVENANCE)
                    .is_some_and(|value| value["kind"] == "task") =>
                {
                    Some(input)
                }
                _ => None,
            })
            .last();
        if let Some(input) = latest {
            return RequestPart::UserInput {
                input: input.clone(),
                content: vec![Content::Text(patch.replacement.summary.clone())],
                annotations,
            };
        } else if let RequestPart::Continuation {
            reason,
            annotations: tags,
            ..
        } = &mut part
        {
            *reason = "context_recovery".into();
            tags.extend(annotations);
        }
    }
    part
}

fn replaced(
    state: &HarnessState,
    incorporated: &[InputKey],
    patch: &CompactionPatch,
    fingerprint: String,
    recovery: Option<RecoveryScope>,
) -> Option<(HarnessState, PatchReceipt)> {
    let prefix = &state.history.messages[..patch.prefix_count];
    let kept = protected_instructions(prefix);
    let mut parts = vec![replacement_part(prefix, patch, recovery.as_ref())];
    let mut replayed = BTreeSet::new();
    for part in request_parts(prefix) {
        if let RequestPart::UserInput { input, .. } = part
            && patch.replacement.replay.contains(input)
        {
            replayed.insert(input.clone());
            parts.push(part.clone());
        }
    }
    if replayed != patch.replacement.replay {
        return None;
    }
    let mut detached = state.clone();
    detached.history.messages = kept;
    let removed_messages = patch.prefix_count - detached.history.messages.len();
    detached
        .history
        .messages
        .push(Message::Request(ModelRequest {
            parts,
            annotations: BTreeMap::new(),
        }));
    detached
        .history
        .messages
        .extend_from_slice(&state.history.messages[patch.prefix_count..]);
    detached
        .retired
        .extend(patch.dependencies.responses.iter().cloned());
    if recovery.is_some()
        && detached.history_evidence.is_none()
        && detached.deferred.is_none()
        && detached.unresolved_primary.is_none()
    {
        ensure_recovery_request(&mut detached.history);
        detached.frontier = ready();
    }
    let mut result = detached.history.clone();
    normalize_bytes(&mut result)?;
    let retired: BTreeSet<_> = detached.retired.iter().collect();
    let result_frontier_digest = digest(
        "result_frontier",
        &(
            &result,
            retired,
            &detached.frontier,
            &detached.history_evidence,
        ),
    )?;
    let receipt = PatchReceipt {
        fingerprint,
        basis: patch.basis.clone(),
        result_message_count: result.messages.len(),
        result_frontier_digest,
        retired_responses: patch.dependencies.responses.len(),
        removed_messages,
        inputs: patch.dependencies.inputs.clone(),
    };
    let context = detached.context.get_or_insert_with(ContextState::default);
    context.historical_settlements.retain(|settlement| {
        !patch
            .dependencies
            .responses
            .contains(&settlement.call.response_id)
    });
    context
        .receipts
        .insert(patch.patch_id.clone(), receipt.clone());
    if context.deferred.as_ref() == Some(patch) {
        context.clear_deferred();
    }
    if recovery.is_some() {
        context.recovery = recovery;
    }
    detached.validate(incorporated).ok()?;
    blobs::closure(&detached).ok()?;
    Some((detached, receipt))
}

fn preserves_fresh(history: &CanonicalHistory, patch: &CompactionPatch) -> bool {
    fresh_links(history).take_while(|(source, _)| *source < patch.prefix_count).all(|(source, continuation)| {
        continuation < patch.prefix_count
            && !request_parts(&history.messages[source..=source]).any(|part| {
                matches!(part, RequestPart::UserInput { input, .. } if patch.replacement.replay.contains(input))
            })
    })
}

fn basis(
    state: &HarnessState,
    incorporated: &[InputKey],
    count: usize,
    current_execution: &ExecutionState,
) -> Option<(CompactionBasis, CompactionDependencies)> {
    let prefix = state.history.messages.get(..count)?;
    if prefix == protected_instructions(prefix).as_slice() {
        return None;
    }
    let mut history = CanonicalHistory {
        scope: state.history.scope.clone(),
        messages: prefix.to_vec(),
    };
    let retired = state.retired.iter().cloned().collect();
    if validate_history(&history.scope, &history, &retired, None).ok()? != HistoryFrontier::Complete
    {
        return None;
    }
    let responses: BTreeSet<_> = prefix
        .iter()
        .filter_map(|message| match message {
            Message::Response(response) => Some(response.id.clone()),
            Message::Request(_) => None,
        })
        .collect();
    let inputs: BTreeSet<_> = request_parts(prefix)
        .filter_map(|part| match part {
            RequestPart::UserInput { input, .. } => Some(input.clone()),
            _ => None,
        })
        .collect();
    let incorporated: BTreeSet<_> = incorporated.iter().collect();
    if !inputs.iter().all(|key| incorporated.contains(key)) {
        return None;
    }
    let admissions: Vec<_> = state
        .admissions
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter(|record| inputs.contains(&record.receipt.input))
        .collect();
    let execution: Vec<_> = current_execution
        .entries
        .iter()
        .filter(|entry| {
            entry.admission.scope == state.history.scope
                && entry
                    .admission
                    .owner
                    .call()
                    .is_some_and(|call| responses.contains(&call.response_id))
        })
        .collect();
    let digest_deps = digest(
        "dependencies",
        &(
            &inputs,
            &responses,
            &admissions,
            &execution,
            &state.compatibility,
        ),
    )?;
    normalize_bytes(&mut history)?;
    Some((
        CompactionBasis {
            version: BASIS_VERSION,
            digest: digest("basis", &history.messages)?,
        },
        CompactionDependencies {
            inputs,
            responses,
            digest: digest_deps,
        },
    ))
}

fn normalize_bytes(history: &mut CanonicalHistory) -> Option<()> {
    for value in blobs::history_values(history) {
        let BytesValue::Inline(bytes) = value else {
            return None;
        }; // callers hydrate and verify first
        *value = BytesValue::Ref(BlobRef {
            locator: String::new(),
            expected_len: bytes.len() as u64,
            integrity: BlobIntegrity::Sha256(hex::encode(Sha256::digest(bytes))),
        });
    }
    Some(())
}

pub(crate) fn request_parts(messages: &[Message]) -> impl Iterator<Item = &RequestPart> {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request.parts.iter()),
            Message::Response(_) => None,
        })
        .flatten()
}

fn protected_instructions(prefix: &[Message]) -> Vec<Message> {
    prefix
        .iter()
        .filter_map(|message| {
            let Message::Request(request) = message else {
                return None;
            };
            let parts: Vec<_> = request
                .parts
                .iter()
                .filter(|part| matches!(part, RequestPart::Instructions { .. }))
                .cloned()
                .collect();
            (!parts.is_empty()).then(|| {
                Message::Request(ModelRequest {
                    parts,
                    annotations: request.annotations.clone(),
                })
            })
        })
        .collect()
}

fn digest(domain: &str, value: &impl Serialize) -> Option<String> {
    // Feature unification can change serde_json's default map ordering.
    let mut value = serde_json::to_value(value).ok()?;
    value.sort_all_objects();
    let mut hash = Sha256::new();
    hash.update(b"owlagent.compaction\0");
    hash.update(BASIS_VERSION.to_be_bytes());
    hash.update(domain.as_bytes());
    hash.update(b"\0");
    hash.update(serde_json::to_vec(&value).ok()?);
    Some(hex::encode(hash.finalize()))
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn invalid() -> SafeFailure {
    state_failure("checkpoint_compaction_invalid")
}
