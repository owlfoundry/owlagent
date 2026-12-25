use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use owlagent_core::{CutId, HistoryScope, RunId, SafeFailure};
use owlagent_model::ModelFuture;
use owlagent_storage::{StoreError, state::StateBlobStore};
use serde::{Deserialize, Serialize};

use super::{CheckpointCandidate, state_failure};
use crate::tools::{DeferredBinding, DeferredVerification, ReplayEligibility};

/// The Host's captured starting head and exclusive writer fence for this Run.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationSelection {
    pub scope: HistoryScope,
    pub writer_run: RunId,
    pub predecessor_cut_id: Option<CutId>,
    pub base_revision: u64,
    pub writer_epoch: u64,
}

/// Evidence of the exact candidate committed by the Host, possibly at an intermediate head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationReceipt {
    pub cut_id: CutId,
    pub selection: PublicationSelection,
    pub boundary_seq: u64,
    pub committed_revision: u64,
}

impl PublicationReceipt {
    #[must_use]
    pub fn for_cut(cut: &CheckpointCandidate, committed_revision: u64) -> Self {
        Self {
            cut_id: cut.cut_id().clone(),
            selection: PublicationSelection {
                scope: cut.state().history.scope.clone(),
                writer_run: cut.run_id().clone(),
                predecessor_cut_id: cut.predecessor_cut_id().cloned(),
                base_revision: cut.base_revision(),
                writer_epoch: cut.writer_epoch(),
            },
            boundary_seq: cut.boundary_seq(),
            committed_revision,
        }
    }

    pub(crate) fn matches(&self, cut: &CheckpointCandidate) -> bool {
        self.committed_revision > cut.base_revision()
            && self == &Self::for_cut(cut, self.committed_revision)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Publication {
    Committed(PublicationReceipt),
    /// The Host declined before committing; this offer can never become committed later.
    Declined,
    /// The same feedback was already committed by a different claim offer. This receipt
    /// is observable evidence only and never grants this writer permission to continue.
    Observed(PublicationReceipt),
    /// Definite failure: the Host proved this offer did not and cannot commit.
    Rejected(SafeFailure),
    /// Retain the cut and its pin. Neither missing ACK nor current head proves rejection.
    Unknown(SafeFailure),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeferredClaim {
    Consume { resume_usage: bool },
    Takeover { resume_usage: bool },
}

pub trait BoundarySink: Send + Sync {
    /// Atomically compare against the current authority, selection and writer frontier.
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication>;

    /// Look up evidence of the original offer without reissuing the write.
    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication>;

    /// In one Host CAS recheck head, writer epoch, admission watermark, and current
    /// non-disclosure proof, select this successor, and permanently fence redelivery
    /// while retaining the original acceptance. Unknown must fence both writers until
    /// `reconcile` resolves this exact cut. A regular `publish` is not a withdrawal.
    fn claim_withdrawal(
        &self,
        _withdrawal: &super::WithdrawalCandidate,
    ) -> ModelFuture<'_, Publication> {
        Box::pin(async {
            Publication::Rejected(state_failure("checkpoint_withdrawal_unsupported"))
        })
    }

    /// Explicit opt-in to the atomic deferred claim protocol.
    fn supports_deferred_claim(&self) -> bool {
        false
    }

    /// The authoritative UTC clock used with this Host's approval lifetimes.
    fn deferred_now(&self) -> time::OffsetDateTime {
        time::OffsetDateTime::now_utc()
    }

    /// Identify the actual current binding without acquiring or reading the resource payload.
    fn deferred_incarnation(&self, _binding: DeferredBinding<'_>) -> Option<String> {
        None
    }

    /// Explicitly retain an environment approval across Runs under the current binding.
    /// The Harness independently checks the stable target, generation, scope and operands.
    fn deferred_environment_continuity(&self, _binding: DeferredBinding<'_>) -> bool {
        false
    }

    /// Check decision/responder authority and attachments without mutating any Host state.
    fn verify_deferred<'a>(
        &'a self,
        _entry: DeferredVerification<'a>,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Err(state_failure("deferred_verification_unsupported")) })
    }

    /// Read the execution owner's replay evidence, independently of the decision maker.
    fn deferred_replay<'a>(
        &'a self,
        _entry: DeferredVerification<'a>,
    ) -> ModelFuture<'a, ReplayEligibility> {
        Box::pin(async { ReplayEligibility::Unknown })
    }

    /// In one Host transaction compare predecessor, head, revision, writer epoch and open
    /// (scope, response, batch), recheck expiry, authority and replay eligibility, and
    /// commit the exact Accepted cut and payload. Transfer usage ownership only inside that
    /// transaction when requested. `reconcile` must resolve this original offer without
    /// replaying it. A duplicate distinct offer returns `Observed`, never `Committed`.
    fn claim_deferred(
        &self,
        _cut: Arc<CheckpointCandidate>,
        _claim: DeferredClaim,
    ) -> ModelFuture<'_, Publication> {
        Box::pin(async { Publication::Rejected(state_failure("deferred_claim_unsupported")) })
    }

    /// Synchronous, non-yielding lookup of current authority for a previously accepted
    /// approval. Used at the effect permit both before object reads and at dispatch.
    fn deferred_decision_current(&self, _entry: DeferredVerification<'_>) -> bool {
        false
    }
}

/// Local receipt and uncertainty evidence, independent of observation delivery.
#[derive(Clone)]
pub enum CheckpointStatus {
    Local,
    Pending(Arc<CheckpointCandidate>),
    Settled(Publication),
    Uncertain {
        cut: Option<Arc<CheckpointCandidate>>,
        failure: SafeFailure,
    },
}

#[derive(Default)]
struct Diagnostic {
    latest: Option<Arc<CheckpointCandidate>>,
    statuses: BTreeMap<CutId, CheckpointStatus>,
    local_pins: BTreeMap<CutId, Arc<dyn StateBlobStore>>,
}

#[derive(Clone, Default)]
pub struct CheckpointHandle(Arc<Mutex<Diagnostic>>);

impl CheckpointHandle {
    pub(crate) async fn capture_child(
        &self,
        store: Option<&dyn StateBlobStore>,
    ) -> Result<(Arc<CheckpointCandidate>, super::PassiveChild), SafeFailure> {
        let cut = self
            .latest_candidate()
            .ok_or_else(|| state_failure("child_cut_unavailable"))?;
        if !matches!(
            self.status(cut.cut_id()),
            Some(CheckpointStatus::Local | CheckpointStatus::Settled(Publication::Committed(_)))
        ) {
            return Err(state_failure("child_cut_unsettled"));
        }
        let child = super::PassiveChild::capture(&cut, store).await?;
        Ok((cut, child))
    }

    fn diagnostic(&self) -> std::sync::MutexGuard<'_, Diagnostic> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The last complete local candidate, whether or not it was offered or committed.
    #[must_use]
    pub fn latest_candidate(&self) -> Option<Arc<CheckpointCandidate>> {
        self.diagnostic().latest.clone()
    }

    #[must_use]
    pub fn status(&self, cut: &CutId) -> Option<CheckpointStatus> {
        self.diagnostic().statuses.get(cut).cloned()
    }

    /// Snapshot of the original cut identities with unsettled publication or storage evidence.
    #[must_use]
    pub fn uncertain_cuts(&self) -> Vec<CutId> {
        self.diagnostic()
            .statuses
            .iter()
            .filter(|(_, status)| {
                matches!(
                    status,
                    CheckpointStatus::Pending(_) | CheckpointStatus::Uncertain { .. }
                )
            })
            .map(|(cut, _)| cut.clone())
            .collect()
    }

    /// Cut IDs with local-only pins, including superseded cuts whose retirement failed.
    #[must_use]
    pub fn local_pin_cuts(&self) -> Vec<CutId> {
        self.diagnostic().local_pins.keys().cloned().collect()
    }

    /// Release a pin owned by a local-only diagnostic. Returns false for unpinned,
    /// already retired, committed, or uncertain cuts. A retired diagnostic may no longer
    /// have readable blob references. Replaced local diagnostics are retired automatically.
    ///
    /// # Errors
    /// Returns the storage failure and retains the pin for a subsequent retirement attempt.
    pub async fn retire_local(&self, cut: &CutId) -> Result<bool, StoreError> {
        let store = self.diagnostic().local_pins.get(cut).cloned();
        let Some(store) = store else { return Ok(false) };
        store.release_pin(&super::blobs::pin_id(cut)).await?;
        self.diagnostic().local_pins.remove(cut);
        Ok(true)
    }

    /// Transfer local pin retirement authority without fabricating a publication ACK.
    pub(crate) fn adopt_local_pins(&self, source: &Self) -> Vec<CutId> {
        let pins = std::mem::take(&mut source.diagnostic().local_pins);
        let ids = pins.keys().cloned().collect();
        self.diagnostic().local_pins.extend(pins);
        ids
    }

    pub(crate) fn offered(
        &self,
        cut: &Arc<CheckpointCandidate>,
        has_sink: bool,
        local_store: Option<Arc<dyn StateBlobStore>>,
    ) -> Option<CutId> {
        let mut diagnostic = self.diagnostic();
        let previous = diagnostic
            .latest
            .replace(cut.clone())
            .map(|prior| prior.cut_id().clone())
            .filter(|id| diagnostic.local_pins.contains_key(id));
        if let Some(store) = local_store {
            diagnostic.local_pins.insert(cut.cut_id().clone(), store);
        }
        diagnostic.statuses.insert(
            cut.cut_id().clone(),
            if has_sink {
                CheckpointStatus::Pending(cut.clone())
            } else {
                CheckpointStatus::Local
            },
        );
        previous
    }

    pub(crate) fn update(&self, cut: CutId, status: CheckpointStatus) {
        self.diagnostic().statuses.insert(cut, status);
    }
}
