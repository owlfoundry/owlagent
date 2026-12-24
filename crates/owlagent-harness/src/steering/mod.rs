//! Admission and delivery evidence for inputs offered to one logical Run.

mod admission;
mod delivery;

use std::time::{Duration, Instant};

use owlagent_core::{InputKey, InputSource, SafeFailure, SubmissionId};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};

use crate::{checkpoint::PendingInput, run::RunInput};

#[cfg(feature = "browser")]
pub(crate) use admission::WaitRegistration;
pub(crate) use admission::{AdmissionOwner, Phase, Snapshot, WaitKind};
pub use delivery::{AdmissionRecord, DeliveryEvidence};
pub(crate) use delivery::{fingerprint, valid_input};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffMode {
    #[default]
    Queued,
    BestEffortPreempt,
    StrictPreempt,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffAction {
    Queue,
    CancelAttempt,
    ReleaseWait,
    YieldObservation,
    Join,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SteeringAdmission {
    pub input: RunInput,
    pub submission_id: SubmissionId,
    pub mode: HandoffMode,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SteeringReceipt {
    pub input: InputKey,
    pub submission_id: SubmissionId,
    pub mode: HandoffMode,
    pub action: HandoffAction,
    pub position: u64,
}

#[derive(Clone, Debug, Default)]
pub struct SteeringOptions {
    /// Readiness budget from entry. Defaults to five seconds.
    pub readiness_budget: Option<Duration>,
    pub deadline: Option<Instant>,
    pub cancellation: CancellationToken,
}

/// A cloneable view of one Run's ordered input admission. Cloning does not start the Run.
#[derive(Clone)]
pub struct SteeringHandle(pub(crate) std::sync::Arc<admission::Shared>);

impl SteeringHandle {
    /// Offers an input once, invoking `before_accept` synchronously only at commitment.
    /// The guard must perform no I/O or re-enter the Run or steering handle.
    ///
    /// # Errors
    /// Returns the original rejection, an identity conflict, or a readiness, input, or
    /// cancellation failure. A lost reply is reconciled using the original submission.
    pub async fn submit(
        &self,
        offer: SteeringAdmission,
        options: SteeringOptions,
        before_accept: impl FnOnce(&AdmissionRecord) -> Result<(), SafeFailure> + Send,
    ) -> Result<SteeringReceipt, SafeFailure> {
        self.0.submit(offer, options, before_accept).await
    }

    /// Query the original submission in this handle's lineage and the specified source.
    #[must_use]
    pub fn delivery(&self, source: &InputSource, submission: &SubmissionId) -> DeliveryEvidence {
        self.0.delivery(source, submission)
    }

    /// Inputs still awaiting incorporation, including after local terminal settlement.
    #[must_use]
    pub fn pending_inputs(&self) -> Vec<PendingInput> {
        self.0.pending_inputs()
    }
}
