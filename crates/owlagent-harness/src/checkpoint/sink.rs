use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use owlagent_core::{CutId, HistoryScope, RunId, SafeFailure};
use owlagent_model::ModelFuture;
use serde::{Deserialize, Serialize};

use super::CheckpointCandidate;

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
    /// Definite failure: the Host proved this offer did not and cannot commit.
    Rejected(SafeFailure),
    /// Retain the cut and its pin. Neither missing ACK nor current head proves rejection.
    Unknown(SafeFailure),
}

pub trait BoundarySink: Send + Sync {
    /// Atomically compare against the current authority, selection and writer frontier.
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication>;

    /// Look up evidence of the original offer without reissuing the write.
    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication>;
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
}

#[derive(Clone, Default)]
pub struct CheckpointHandle(Arc<Mutex<Diagnostic>>);

impl CheckpointHandle {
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

    pub(crate) fn offered(&self, cut: &Arc<CheckpointCandidate>, has_sink: bool) {
        let mut diagnostic = self.diagnostic();
        diagnostic.latest = Some(cut.clone());
        diagnostic.statuses.insert(
            cut.cut_id().clone(),
            if has_sink {
                CheckpointStatus::Pending(cut.clone())
            } else {
                CheckpointStatus::Local
            },
        );
    }

    pub(crate) fn update(&self, cut: CutId, status: CheckpointStatus) {
        self.diagnostic().statuses.insert(cut, status);
    }
}
