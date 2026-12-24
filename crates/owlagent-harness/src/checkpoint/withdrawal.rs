use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::{
    CutId, FrontierEvidence, HistoryScope, InputKey, Message, RequestPart, RunId, SafeFailure,
};
use owlagent_storage::state::StateBlobStore;
use tokio::time::{Instant as TokioInstant, timeout_at};

use super::{
    BoundarySink, CheckpointCandidate, Publication, PublicationSelection, blobs, state_failure,
};

/// An exact Host-issued assertion of non-disclosure. The Host revalidates the evidence ID
/// and admission watermark atomically at selection. A caller cannot make it current by
/// constructing or retaining a copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WithdrawalProof {
    pub scope: HistoryScope,
    pub cut_id: CutId,
    pub input: InputKey,
    pub writer_run: RunId,
    pub writer_epoch: u64,
    pub admission_watermark: u64,
    pub evidence_id: String,
}

/// Couples a pure detached successor with the evidence the Host must revalidate at CAS.
#[derive(Clone)]
pub struct WithdrawalCandidate {
    pub(super) cut: Arc<CheckpointCandidate>,
    pub(super) proof: WithdrawalProof,
}

impl CheckpointCandidate {
    /// Construct a detached successor without the specified input. Never changes the
    /// selected cut or removes an input from a live Run.
    ///
    /// # Errors
    /// Fails on an invalid writer fence, conflicting input position, or invalid successor.
    pub fn without_input(
        &self,
        key: &InputKey,
        proof: WithdrawalProof,
        selection: &PublicationSelection,
        cut_id: CutId,
        boundary_seq: u64,
    ) -> Result<WithdrawalCandidate, SafeFailure> {
        let current = self.state();
        if &proof.input != key
            || proof.scope != current.history.scope
            || &proof.cut_id != self.cut_id()
            || &proof.writer_run != self.run_id()
            || proof.writer_epoch != self.writer_epoch()
            || proof.evidence_id.is_empty()
            || selection.scope != proof.scope
            || selection.predecessor_cut_id.as_ref() != Some(self.cut_id())
            || selection.base_revision <= self.base_revision()
            || selection.writer_epoch <= proof.writer_epoch
            || selection.writer_run == proof.writer_run
            || &cut_id == self.cut_id()
            || current.withdrawn_inputs.contains(key)
            || current.context.as_ref().is_some_and(|context| {
                context
                    .receipts
                    .values()
                    .any(|receipt| receipt.inputs.contains(key))
                    || context
                        .deferred
                        .as_ref()
                        .is_some_and(|patch| patch.dependencies.inputs.contains(key))
            })
        {
            return Err(invalid());
        }

        let pending = current
            .pending_inputs
            .iter()
            .position(|input| &input.key == key);
        let mut physical =
            current
                .history
                .messages
                .iter()
                .enumerate()
                .flat_map(|(message, entry)| {
                    match entry {
                        Message::Request(request) => request.parts.as_slice(),
                        Message::Response(_) => &[],
                    }
                    .iter()
                    .enumerate()
                    .filter_map(move |(part, entry)| {
                        matches!(entry, RequestPart::UserInput { input, .. } if input == key)
                            .then_some((message, part))
                    })
                });
        let canonical = physical.next();
        if physical.next().is_some() || pending.is_some() == canonical.is_some() {
            return Err(invalid());
        }
        let mut state = current.clone();
        if let Some(index) = pending {
            state.pending_inputs.remove(index);
        }
        if let Some((message, part)) = canonical {
            if current.unresolved_primary.is_some()
                || matches!(
                    current.history_evidence,
                    Some(FrontierEvidence::ProviderSuspended { .. })
                )
                || current.history.messages[message + 1..]
                    .iter()
                    .any(|entry| matches!(entry, Message::Response(_)))
            {
                return Err(invalid());
            }
            let Message::Request(request) = &mut state.history.messages[message] else {
                unreachable!("matched request")
            };
            request.parts.remove(part);
            state.incorporated_withdrawals.push(key.clone());
            if request.parts.is_empty() {
                state.history.messages.remove(message);
            }
        }
        state.withdrawn_inputs.push(key.clone());
        let manifest = self
            .incorporated_inputs()
            .iter()
            .filter(|input| *input != key)
            .cloned()
            .collect();
        let cut = Self::new(
            cut_id,
            selection,
            boundary_seq,
            self.observation_through(),
            state,
            manifest,
        )?;
        Ok(WithdrawalCandidate {
            cut: Arc::new(cut),
            proof,
        })
    }
}

impl WithdrawalCandidate {
    #[must_use]
    pub fn cut(&self) -> &Arc<CheckpointCandidate> {
        &self.cut
    }

    #[must_use]
    pub fn proof(&self) -> &WithdrawalProof {
        &self.proof
    }

    /// Pin the successor's references, attempt one atomic claim, and reconcile only the
    /// original cut when it cannot prove the outcome locally. A duplicate can share the
    /// pin with a committed or in-flight claim, so only a definite rejection releases it.
    pub async fn claim(
        self,
        sink: &dyn BoundarySink,
        store: Option<&dyn StateBlobStore>,
        deadline: Instant,
    ) -> Publication {
        const BUDGET: Duration = Duration::from_secs(5);
        let deadline = TokioInstant::from_std(deadline).min(TokioInstant::now() + BUDGET);
        let pin = blobs::pin_id(self.cut.cut_id());
        let verified = if self.cut.refs().is_empty() {
            true
        } else {
            let Some(store) = store else {
                return Publication::Rejected(invalid());
            };
            if !matches!(
                timeout_at(deadline, store.pin(&pin, self.cut.refs())).await,
                Ok(Ok(()))
            ) {
                // No CAS is issued, even if the store did not report the pin's outcome.
                return Publication::Rejected(invalid());
            }
            matches!(
                timeout_at(deadline, blobs::verify_refs(Some(store), self.cut.refs())).await,
                Ok(Ok(()))
            )
        };
        let result = if verified {
            checked(
                timeout_at(deadline, sink.claim_withdrawal(&self))
                    .await
                    .ok(),
                &self.cut,
            )
        } else {
            // Local verification cannot authorize a write or rule out another exact claim.
            Publication::Unknown(state_failure("checkpoint_blob_failed"))
        };
        let result = if matches!(result, Publication::Unknown(_)) {
            match checked(
                timeout_at(deadline, sink.reconcile(self.cut.clone()))
                    .await
                    .ok(),
                &self.cut,
            ) {
                Publication::Unknown(_) => result,
                resolved => resolved,
            }
        } else {
            result
        };
        if matches!(result, Publication::Declined | Publication::Rejected(_))
            && let Some(store) = store
            && !self.cut.refs().is_empty()
        {
            let _ = timeout_at(deadline, store.release_pin(&pin)).await;
        }
        result
    }
}

fn checked(result: Option<Publication>, cut: &CheckpointCandidate) -> Publication {
    match result {
        Some(Publication::Committed(receipt)) if receipt.matches(cut) => {
            Publication::Committed(receipt)
        }
        Some(result @ (Publication::Declined | Publication::Rejected(_))) => result,
        _ => Publication::Unknown(state_failure("checkpoint_withdrawal_unknown")),
    }
}

fn invalid() -> SafeFailure {
    state_failure("checkpoint_withdrawal_invalid")
}
