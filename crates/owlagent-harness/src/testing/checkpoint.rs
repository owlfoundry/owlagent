use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use owlagent_core::{
    BatchId, BlobRef, Content, CutId, HistoryScope, InputKey, ResponseId, SafeFailure,
};
use owlagent_model::ModelFuture;
use owlagent_storage::{
    StoreError, StoreFuture,
    reference::InMemoryStateBlobStore,
    state::{PinId, StateBlobStore, StateStoreConfig},
};
use time::OffsetDateTime;
use tokio::sync::{Barrier, Notify};

use crate::{
    checkpoint::{
        BoundaryKind, BoundarySink, CheckpointCandidate, DeferredClaim, Publication,
        PublicationReceipt, PublicationSelection, RestorePendingInput, WithdrawalCandidate,
        WithdrawalProof, state_failure,
    },
    run::RunIdentity,
    steering::AdmissionRecord,
    tools::{
        AcceptedFeedback, ApprovalDecision, DeferredBatch, DeferredBinding, DeferredFeedback,
        DeferredVerification, ExternalResult, ReplayEligibility,
    },
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutFault {
    Decline,
    Reject,
    LoseAck,
    Unknown,
    WrongReceipt,
    Pause,
}

struct Head {
    writer: PublicationSelection,
    current: Option<CutId>,
    revision: u64,
    sequence: u64,
}

type BatchKey = (HistoryScope, ResponseId, BatchId);

#[derive(Default)]
struct InputFacts {
    version: u64,
    accepted: BTreeMap<InputKey, AdmissionRecord>,
    incorporated: BTreeSet<InputKey>,
    disclosed: BTreeSet<InputKey>,
    withdrawn: BTreeSet<InputKey>,
    proofs: BTreeMap<String, WithdrawalProof>,
    withdrawal_unknown: bool,
}

#[derive(Default)]
struct Transactions {
    heads: BTreeMap<HistoryScope, Head>,
    retained: BTreeMap<CutId, (Arc<CheckpointCandidate>, PublicationReceipt)>,
    uncommitted: BTreeMap<CutId, (Arc<CheckpointCandidate>, Publication)>,
    faults: BTreeMap<BoundaryKind, CutFault>,
    offers: Vec<CutId>,
    claims: BTreeMap<BatchKey, (Vec<AcceptedFeedback>, PublicationReceipt)>,
    input_facts: BTreeMap<HistoryScope, InputFacts>,
    uncertain_claims: BTreeSet<BatchKey>,
    claim_barrier: Option<Arc<Barrier>>,
    revoked: bool,
    incarnation: Option<String>,
    incarnation_argument: Option<String>,
    environment_continuity: bool,
    clock: Option<OffsetDateTime>,
    replay: BTreeMap<String, ReplayEligibility>,
}

#[derive(Default)]
pub struct TestCheckpoints {
    transactions: Mutex<Transactions>,
    blobs: Arc<TestCheckpointStore>,
    arrived: Notify,
    resume: Notify,
}

impl TestCheckpoints {
    /// Include an operand in the fixture resource identity, as with a path-bound Host target.
    pub fn bind_deferred_incarnation_to(&self, argument: impl Into<String>) {
        self.transaction().incarnation_argument = Some(argument.into());
    }

    /// Opt into retaining an environment approval after the Harness verifies stable evidence.
    pub fn allow_deferred_environment_continuity(&self, allowed: bool) {
        self.transaction().environment_continuity = allowed;
    }

    fn transaction(&self) -> std::sync::MutexGuard<'_, Transactions> {
        self.transactions
            .lock()
            .expect("fixture checkpoint transactions")
    }

    #[must_use]
    pub fn blobs(&self) -> Arc<TestCheckpointStore> {
        self.blobs.clone()
    }

    #[must_use]
    pub fn head(&self, scope: &HistoryScope) -> Option<Arc<CheckpointCandidate>> {
        let state = self.transaction();
        state
            .heads
            .get(scope)?
            .current
            .as_ref()
            .and_then(|cut| state.retained.get(cut))
            .map(|(cut, _)| cut.clone())
    }

    #[must_use]
    pub fn retained(&self) -> Vec<Arc<CheckpointCandidate>> {
        let mut cuts: Vec<_> = self
            .transaction()
            .retained
            .values()
            .map(|(cut, receipt)| (receipt.committed_revision, cut.clone()))
            .collect();
        cuts.sort_unstable_by_key(|(revision, _)| *revision);
        cuts.into_iter().map(|(_, cut)| cut).collect()
    }

    #[must_use]
    pub fn offers(&self) -> Vec<CutId> {
        self.transaction().offers.clone()
    }

    pub fn fault_next(&self, kind: BoundaryKind, fault: CutFault) {
        self.transaction().faults.insert(kind, fault);
    }

    pub async fn wait_for_pause(&self) {
        self.arrived.notified().await;
    }
    pub fn resume_publish(&self) {
        self.resume.notify_one();
    }

    pub(crate) fn select(
        &self,
        identity: &RunIdentity,
        predecessor: Option<&CheckpointCandidate>,
    ) -> Result<PublicationSelection, SafeFailure> {
        let mut state = self.transaction();
        if state
            .input_facts
            .get(&identity.history)
            .is_some_and(|facts| facts.withdrawal_unknown)
        {
            return Err(conflict());
        }
        let mut selection = PublicationSelection {
            scope: identity.history.clone(),
            writer_run: identity.run_id.clone(),
            predecessor_cut_id: None,
            base_revision: 0,
            writer_epoch: 1,
        };
        if let Some(predecessor) = predecessor {
            let head = state.heads.get(&identity.history).ok_or_else(conflict)?;
            let (cut, _) = state
                .retained
                .get(predecessor.cut_id())
                .ok_or_else(conflict)?;
            if **cut != *predecessor || cut.run_id() == &identity.run_id {
                return Err(conflict());
            }
            if let Some(batch) = &predecessor.state().deferred {
                let receipt = &state
                    .retained
                    .get(predecessor.cut_id())
                    .expect("retained cut")
                    .1;
                if head.current.as_ref() != Some(predecessor.cut_id())
                    && (batch.accepted.is_some() || !state.claims.contains_key(&batch_key(batch)))
                {
                    return Err(conflict());
                }
                selection.predecessor_cut_id = Some(predecessor.cut_id().clone());
                selection.base_revision = receipt.committed_revision;
                selection.writer_epoch = receipt.selection.writer_epoch + 1;
                return Ok(selection);
            }
            if head.current.as_ref() != Some(predecessor.cut_id()) {
                return Err(conflict());
            }
            selection.predecessor_cut_id = Some(predecessor.cut_id().clone());
            selection.base_revision = head.revision;
            selection.writer_epoch = head.writer.writer_epoch + 1;
        } else if state.heads.contains_key(&identity.history) {
            return Err(conflict());
        }
        state.heads.insert(
            identity.history.clone(),
            Head {
                writer: selection.clone(),
                current: selection.predecessor_cut_id.clone(),
                revision: selection.base_revision,
                sequence: 0,
            },
        );
        Ok(selection)
    }

    pub(crate) fn verify(
        &self,
        identity: &RunIdentity,
        selection: &PublicationSelection,
        cut: &CheckpointCandidate,
        pending: &[RestorePendingInput],
    ) -> Result<(), SafeFailure> {
        let state = self.transaction();
        let facts = state.input_facts.get(&identity.history);
        let records = cut.state().admissions.as_deref().unwrap_or_default();
        let represented = |record: &AdmissionRecord| records.contains(record);
        if facts.is_some_and(|facts| {
            facts.withdrawal_unknown
                || facts.accepted.values().any(|record| {
                    !represented(record) && !pending.iter().any(|delta| delta.record == *record)
                })
                || cut.state().pending_inputs.iter().any(|input| {
                    facts.incorporated.contains(&input.key)
                        || facts.disclosed.contains(&input.key)
                        || facts.withdrawn.contains(&input.key)
                })
        }) || pending.iter().any(|delta| {
            let input = &delta.record.receipt.input;
            facts.is_none_or(|facts| {
                facts.accepted.get(input) != Some(&delta.record)
                    || (!represented(&delta.record)
                        && (facts.incorporated.contains(input) || facts.disclosed.contains(input)))
                    || facts.withdrawn.contains(input)
            })
        }) {
            return Err(conflict());
        }
        let head = state.heads.get(&identity.history).ok_or_else(conflict)?;
        let (retained, receipt) = state.retained.get(cut.cut_id()).ok_or_else(conflict)?;
        let selected = if let Some(batch) = &cut.state().deferred {
            selection.writer_epoch == receipt.selection.writer_epoch + 1
                && (head.current.as_ref() == Some(cut.cut_id())
                    || (batch.accepted.is_none() && state.claims.contains_key(&batch_key(batch))))
        } else {
            head.writer == *selection && head.current.as_ref() == Some(cut.cut_id())
        };
        if selected
            && receipt.committed_revision == selection.base_revision
            && **retained == *cut
            && identity.principal == "test-host"
        {
            Ok(())
        } else {
            Err(conflict())
        }
    }

    /// Fixture Host guard: one current writer records acceptance before Enqueue is observable.
    ///
    /// # Errors
    /// Rejects a stale writer, a prior input, or uncertain withdrawal.
    pub fn accept_steering(
        &self,
        identity: &RunIdentity,
        admission: &AdmissionRecord,
    ) -> Result<(), SafeFailure> {
        let receipt = &admission.receipt;
        let mut state = self.transactions.try_lock().map_err(|_| conflict())?;
        if state
            .heads
            .get(&identity.history)
            .is_none_or(|head| head.writer.writer_run != identity.run_id)
        {
            return Err(conflict());
        }
        let facts = state
            .input_facts
            .entry(identity.history.clone())
            .or_default();
        if facts.withdrawal_unknown
            || facts.withdrawn.contains(&receipt.input)
            || facts.accepted.contains_key(&receipt.input)
        {
            return Err(conflict());
        }
        facts.version += 1;
        facts
            .accepted
            .insert(receipt.input.clone(), admission.clone());
        Ok(())
    }

    /// Fixture Host observation or incorporation; uses the same transaction as withdrawal.
    ///
    /// # Errors
    /// Rejects fenced writers and permanently excluded input.
    pub fn record_input(
        &self,
        identity: &RunIdentity,
        key: &InputKey,
        disclosed: bool,
    ) -> Result<(), SafeFailure> {
        let mut state = self.transaction();
        if state
            .heads
            .get(&identity.history)
            .is_none_or(|head| head.writer.writer_run != identity.run_id)
        {
            return Err(conflict());
        }
        let facts = state
            .input_facts
            .entry(identity.history.clone())
            .or_default();
        if facts.withdrawal_unknown || facts.withdrawn.contains(key) {
            return Err(conflict());
        }
        facts.version += 1;
        if disclosed {
            facts.disclosed.insert(key.clone());
        } else {
            facts.incorporated.insert(key.clone());
        }
        Ok(())
    }

    /// Prepare a detached withdrawal proof and a proposed next fence, without selecting it.
    ///
    /// # Errors
    /// Rejects non-current cuts, observed input, and unresolved withdrawal.
    pub fn prove_withdrawal(
        &self,
        cut: &CheckpointCandidate,
        key: &InputKey,
        next: &RunIdentity,
    ) -> Result<(WithdrawalProof, PublicationSelection), SafeFailure> {
        let mut state = self.transaction();
        let head = state.heads.get(&next.history).ok_or_else(conflict)?;
        if head.current.as_ref() != Some(cut.cut_id())
            || cut.run_id() != &head.writer.writer_run
            || cut.writer_epoch() != head.writer.writer_epoch
            || cut.state().history.scope != next.history
            || next.principal != "test-host"
        {
            return Err(conflict());
        }
        let selection = PublicationSelection {
            scope: next.history.clone(),
            writer_run: next.run_id.clone(),
            predecessor_cut_id: Some(cut.cut_id().clone()),
            base_revision: head.revision,
            writer_epoch: head
                .writer
                .writer_epoch
                .checked_add(1)
                .ok_or_else(conflict)?,
        };
        let facts = state.input_facts.entry(next.history.clone()).or_default();
        if facts.withdrawal_unknown
            || facts.disclosed.contains(key)
            || facts.withdrawn.contains(key)
        {
            return Err(conflict());
        }
        let proof = WithdrawalProof {
            scope: next.history.clone(),
            cut_id: cut.cut_id().clone(),
            input: key.clone(),
            writer_run: cut.run_id().clone(),
            writer_epoch: cut.writer_epoch(),
            admission_watermark: facts.version,
            evidence_id: uuid::Uuid::new_v4().to_string(),
        };
        facts
            .proofs
            .insert(proof.evidence_id.clone(), proof.clone());
        Ok((proof, selection))
    }

    pub fn synchronize_claims(&self, contenders: usize) {
        self.transaction().claim_barrier = Some(Arc::new(Barrier::new(contenders)));
    }

    pub fn revoke_deferred_decisions(&self, revoked: bool) {
        self.transaction().revoked = revoked;
    }

    pub fn set_deferred_time(&self, now: OffsetDateTime) {
        self.transaction().clock = Some(now);
    }

    pub fn set_deferred_incarnation(&self, incarnation: impl Into<String>) {
        self.transaction().incarnation = Some(incarnation.into());
    }

    pub fn set_replay_eligibility(
        &self,
        request: impl Into<String>,
        eligibility: ReplayEligibility,
    ) {
        self.transaction()
            .replay
            .insert(request.into(), eligibility);
    }

    #[must_use]
    pub fn deferred_claims(&self) -> usize {
        self.transaction().claims.len()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one fixture transaction compares, claims and transfers ownership"
    )]
    pub(super) async fn claim(
        &self,
        cut: Arc<CheckpointCandidate>,
        claim: DeferredClaim,
        accounting: &Mutex<super::host::TestHostEvidence>,
    ) -> Publication {
        let (barrier, fault) = {
            let mut state = self.transaction();
            let barrier = state.claim_barrier.clone();
            state.offers.push(cut.cut_id().clone());
            (barrier, state.faults.remove(&cut.kind()))
        };
        if let Some(barrier) = barrier
            && barrier.wait().await.is_leader()
        {
            self.transaction().claim_barrier = None;
        }
        if fault == Some(CutFault::Pause) {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        let mut state = self.transaction();
        if state
            .input_facts
            .get(&cut.state().history.scope)
            .is_some_and(|facts| facts.withdrawal_unknown)
        {
            return Publication::Rejected(conflict());
        }
        let Some(batch) = &cut.state().deferred else {
            return Publication::Rejected(conflict());
        };
        let Some(payload) = &batch.accepted else {
            return Publication::Rejected(conflict());
        };
        let key = batch_key(batch);
        let consume = matches!(claim, DeferredClaim::Consume { .. });
        if let Some((prior, receipt)) = state.retained.get(cut.cut_id()) {
            return if **prior == *cut {
                Publication::Committed(receipt.clone())
            } else {
                Publication::Rejected(conflict())
            };
        }
        if let Some((original, receipt)) = state.claims.get(&key) {
            if original != payload {
                return Publication::Rejected(conflict());
            }
            if consume {
                return Publication::Observed(receipt.clone());
            }
        } else if !consume {
            return Publication::Rejected(conflict());
        }
        if state.uncertain_claims.contains(&key) {
            return Publication::Unknown(conflict());
        }
        let Some(head) = state.heads.get(&batch.scope) else {
            return Publication::Rejected(conflict());
        };
        let Some((predecessor, _)) = head.current.as_ref().and_then(|id| state.retained.get(id))
        else {
            return Publication::Rejected(conflict());
        };
        let now = state.clock.unwrap_or_else(OffsetDateTime::now_utc);
        let matching = head.current.as_ref() == cut.predecessor_cut_id()
            && head.revision == cut.base_revision()
            && head.writer.writer_epoch + 1 == cut.writer_epoch()
            && predecessor.state().deferred.as_ref().is_some_and(|prior| {
                batch_key(prior) == key
                    && prior.accepted.is_none() == consume
                    && prior.targets == batch.targets
            });
        if !matching
            || (consume
                && !batch.targets.iter().zip(payload).all(|(target, accepted)| {
                    let feedback = &accepted.feedback.feedback;
                    (feedback == &DeferredFeedback::Cancelled || now < target.request.expires_at)
                        && (accepted.operation.is_none()
                            || (!state.revoked
                                && state
                                    .replay
                                    .get(&target.request.request_id)
                                    .is_none_or(|entry| *entry == ReplayEligibility::Eligible)))
                }))
        {
            return Publication::Rejected(conflict());
        }
        let resume_usage = match claim {
            DeferredClaim::Consume { resume_usage } | DeferredClaim::Takeover { resume_usage } => {
                resume_usage
            }
        };
        let mut accounting = accounting.lock().expect("fixture usage evidence");
        if resume_usage
            && accounting
                .writers
                .get(&cut.usage_snapshot().scope.usage_id)
                .is_some_and(|writer| writer != predecessor.run_id())
        {
            return Publication::Rejected(conflict());
        }
        if fault == Some(CutFault::Unknown) {
            state.uncertain_claims.insert(key);
            return Publication::Unknown(conflict());
        }
        if matches!(fault, Some(CutFault::Decline | CutFault::Reject)) {
            return Publication::Rejected(conflict());
        }
        let receipt = PublicationReceipt::for_cut(&cut, cut.base_revision() + 1);
        if consume {
            state.claims.insert(key, (payload.clone(), receipt.clone()));
        }
        if resume_usage {
            accounting.writers.insert(
                cut.usage_snapshot().scope.usage_id.clone(),
                cut.run_id().clone(),
            );
        }
        state.heads.insert(
            batch.scope.clone(),
            Head {
                writer: receipt.selection.clone(),
                current: Some(cut.cut_id().clone()),
                revision: receipt.committed_revision,
                sequence: cut.boundary_seq(),
            },
        );
        state
            .retained
            .insert(cut.cut_id().clone(), (cut, receipt.clone()));
        if fault == Some(CutFault::LoseAck) {
            Publication::Unknown(conflict())
        } else {
            Publication::Committed(receipt)
        }
    }
}

impl BoundarySink for TestCheckpoints {
    fn claim_withdrawal(&self, candidate: &WithdrawalCandidate) -> ModelFuture<'_, Publication> {
        let cut = candidate.cut().clone();
        let proof = candidate.proof().clone();
        Box::pin(async move {
            let fault = {
                let mut tx = self.transaction();
                tx.offers.push(cut.cut_id().clone());
                tx.faults.remove(&cut.kind())
            };
            if fault == Some(CutFault::Pause) {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
            let mut tx = self.transaction();
            let reject = || Publication::Rejected(conflict());
            if let Some((prior, receipt)) = tx.retained.get(cut.cut_id()) {
                return if **prior == *cut {
                    Publication::Committed(receipt.clone())
                } else {
                    reject()
                };
            }
            let Some(head) = tx.heads.get(&proof.scope) else {
                return reject();
            };
            if head.current.as_ref() != Some(&proof.cut_id)
                || head.revision != cut.base_revision()
                || head.writer.writer_run != proof.writer_run
                || head.writer.writer_epoch != proof.writer_epoch
                || proof.writer_epoch.checked_add(1) != Some(cut.writer_epoch())
                || tx.revoked
            {
                return reject();
            }
            let Some(revision) = head.revision.checked_add(1) else {
                return reject();
            };
            let Some(facts) = tx.input_facts.get_mut(&proof.scope) else {
                return reject();
            };
            if facts.withdrawal_unknown
                || facts.version != proof.admission_watermark
                || facts.disclosed.contains(&proof.input)
                || facts.withdrawn.contains(&proof.input)
                || facts.proofs.get(&proof.evidence_id) != Some(&proof)
            {
                return reject();
            }
            if matches!(fault, Some(CutFault::Reject | CutFault::Decline)) {
                return reject();
            }
            if fault == Some(CutFault::Unknown) {
                facts.withdrawal_unknown = true;
                return Publication::Unknown(conflict());
            }
            facts.withdrawn.insert(proof.input);
            facts.version += 1;
            let receipt = PublicationReceipt::for_cut(&cut, revision);
            tx.heads.insert(
                proof.scope,
                Head {
                    writer: receipt.selection.clone(),
                    current: Some(cut.cut_id().clone()),
                    revision,
                    sequence: cut.boundary_seq(),
                },
            );
            tx.retained
                .insert(cut.cut_id().clone(), (cut, receipt.clone()));
            if fault == Some(CutFault::LoseAck) {
                Publication::Unknown(conflict())
            } else {
                Publication::Committed(receipt)
            }
        })
    }
    fn supports_deferred_claim(&self) -> bool {
        true
    }

    fn deferred_now(&self) -> OffsetDateTime {
        self.transaction()
            .clock
            .unwrap_or_else(OffsetDateTime::now_utc)
    }

    fn deferred_incarnation(&self, binding: DeferredBinding<'_>) -> Option<String> {
        (binding.identity.principal == "test-host").then(|| {
            let tx = self.transaction();
            let base = tx
                .incarnation
                .clone()
                .unwrap_or_else(|| format!("fixture:{}:{}", binding.owner, binding.target));
            tx.incarnation_argument.as_ref().map_or_else(
                || base.clone(),
                |key| format!("{base}:{}", binding.arguments[key]),
            )
        })
    }

    fn deferred_environment_continuity(&self, binding: DeferredBinding<'_>) -> bool {
        binding.environment.is_some() && self.transaction().environment_continuity
    }

    fn verify_deferred<'a>(
        &'a self,
        entry: DeferredVerification<'a>,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let valid = match &entry.feedback.feedback {
                DeferredFeedback::Approval(ApprovalDecision::Approve { decision_ref, .. }) => {
                    !decision_ref.trim().is_empty() && !self.transaction().revoked
                }
                DeferredFeedback::External(ExternalResult::Success { attachments, .. }) => {
                    !attachments
                        .iter()
                        .any(|content| matches!(content, Content::Object(_)))
                }
                _ => true,
            };
            if valid && entry.identity.principal == "test-host" {
                Ok(())
            } else {
                Err(conflict())
            }
        })
    }

    fn deferred_replay<'a>(
        &'a self,
        entry: DeferredVerification<'a>,
    ) -> ModelFuture<'a, ReplayEligibility> {
        let eligibility = self
            .transaction()
            .replay
            .get(&entry.target.request.request_id)
            .copied()
            .unwrap_or(ReplayEligibility::Eligible);
        Box::pin(std::future::ready(eligibility))
    }

    fn deferred_decision_current(&self, entry: DeferredVerification<'_>) -> bool {
        let state = self.transaction();
        !state.revoked
            && state
                .heads
                .get(&entry.identity.history)
                .is_some_and(|head| head.writer.writer_run == entry.identity.run_id)
    }

    fn publish(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication> {
        Box::pin(async move {
            let fault = {
                let mut tx = self.transaction();
                tx.offers.push(cut.cut_id().clone());
                tx.faults.remove(&cut.kind())
            };
            if fault == Some(CutFault::Pause) {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
            let mut tx = self.transaction();
            let id = cut.cut_id();
            if tx
                .input_facts
                .get(&cut.state().history.scope)
                .is_some_and(|facts| facts.withdrawal_unknown)
            {
                return Publication::Rejected(conflict());
            }
            if let Some((prior, receipt)) = tx.retained.get(id) {
                return if **prior == *cut {
                    Publication::Committed(receipt.clone())
                } else {
                    Publication::Rejected(conflict())
                };
            }
            if let Some((prior, status)) = tx.uncommitted.get(id) {
                return if **prior == *cut {
                    status.clone()
                } else {
                    Publication::Rejected(conflict())
                };
            }
            if tx.uncommitted.values().any(|(prior, status)| {
                matches!(status, Publication::Unknown(_))
                    && prior.state().history.scope == cut.state().history.scope
                    && prior.run_id() == cut.run_id()
                    && prior.writer_epoch() == cut.writer_epoch()
                    && prior.boundary_seq() == cut.boundary_seq()
            }) {
                return Publication::Rejected(conflict());
            }
            let rejection = match fault {
                Some(CutFault::Decline) => Some(Publication::Declined),
                Some(CutFault::Reject) => Some(Publication::Rejected(conflict())),
                Some(CutFault::Unknown) => Some(Publication::Unknown(conflict())),
                _ => None,
            };
            if let Some(rejection) = rejection {
                tx.uncommitted.insert(id.clone(), (cut, rejection.clone()));
                return rejection;
            }
            let matching = tx
                .heads
                .get_mut(&cut.state().history.scope)
                .and_then(|head| {
                    let next = PublicationReceipt::for_cut(&cut, head.revision + 1);
                    (next.selection == head.writer && cut.boundary_seq() > head.sequence)
                        .then_some((head, next))
                });
            let Some((head, next)) = matching else {
                let rejection = Publication::Rejected(conflict());
                tx.uncommitted.insert(id.clone(), (cut, rejection.clone()));
                return rejection;
            };
            head.current = Some(id.clone());
            head.revision = next.committed_revision;
            head.sequence = cut.boundary_seq();
            tx.retained.insert(id.clone(), (cut, next.clone()));
            match fault {
                Some(CutFault::LoseAck) => Publication::Unknown(conflict()),
                Some(CutFault::WrongReceipt) => Publication::Committed(PublicationReceipt {
                    boundary_seq: 0,
                    ..next
                }),
                _ => Publication::Committed(next),
            }
        })
    }

    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication> {
        Box::pin(async move {
            let tx = self.transaction();
            if let Some((prior, receipt)) = tx.retained.get(cut.cut_id())
                && **prior == *cut
            {
                return Publication::Committed(receipt.clone());
            }
            if let Some((prior, status)) = tx.uncommitted.get(cut.cut_id())
                && **prior == *cut
            {
                return status.clone();
            }
            Publication::Unknown(conflict())
        })
    }
}

fn batch_key(batch: &DeferredBatch) -> BatchKey {
    (
        batch.scope.clone(),
        batch.response_id.clone(),
        batch.batch_id.clone(),
    )
}

fn conflict() -> SafeFailure {
    state_failure("fixture_checkpoint_conflict")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobFault {
    Put(StoreError),
    Pin(StoreError),
    Load(StoreError),
    Corrupt,
}

pub struct TestCheckpointStore {
    store: InMemoryStateBlobStore,
    faults: Mutex<Vec<BlobFault>>,
    retired: Mutex<Vec<String>>,
}

impl Default for TestCheckpointStore {
    fn default() -> Self {
        Self {
            store: InMemoryStateBlobStore::new(StateStoreConfig {
                scope: "fixture-checkpoints".into(),
                authorize: Arc::new(|_, _| true),
            }),
            faults: Mutex::default(),
            retired: Mutex::default(),
        }
    }
}

impl TestCheckpointStore {
    /// # Panics
    /// If a fixture previously poisoned the fault lock.
    pub fn fault_next(&self, fault: BlobFault) {
        self.faults.lock().expect("fixture blobs").push(fault);
    }
    /// # Panics
    /// If a fixture previously poisoned the retirement lock.
    #[must_use]
    pub fn retired(&self) -> Vec<String> {
        self.retired.lock().expect("fixture blobs").clone()
    }
    fn take(&self, accepts: impl Fn(&BlobFault) -> bool) -> Option<BlobFault> {
        let mut faults = self.faults.lock().expect("fixture blobs");
        faults
            .iter()
            .position(accepts)
            .map(|index| faults.remove(index))
    }
}

impl StateBlobStore for TestCheckpointStore {
    fn put<'a>(&'a self, pin: &'a PinId, bytes: Bytes) -> StoreFuture<'a, BlobRef> {
        Box::pin(async move {
            match self.take(|fault| matches!(fault, BlobFault::Put(_))) {
                Some(BlobFault::Put(error)) => Err(error),
                _ => self.store.put(pin, bytes).await,
            }
        })
    }
    fn pin<'a>(&'a self, pin: &'a PinId, refs: &'a [BlobRef]) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            match self.take(|fault| matches!(fault, BlobFault::Pin(_))) {
                Some(BlobFault::Pin(error)) => Err(error),
                _ => self.store.pin(pin, refs).await,
            }
        })
    }
    fn load<'a>(&'a self, reference: &'a BlobRef) -> StoreFuture<'a, Bytes> {
        Box::pin(async move {
            match self.take(|fault| matches!(fault, BlobFault::Load(_) | BlobFault::Corrupt)) {
                Some(BlobFault::Load(error)) => Err(error),
                Some(BlobFault::Corrupt) => Ok(Bytes::from_static(b"corrupt")),
                _ => self.store.load(reference).await,
            }
        })
    }
    fn release_pin<'a>(&'a self, pin: &'a PinId) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            self.store.release_pin(pin).await?;
            self.retired
                .lock()
                .expect("fixture blobs")
                .push(pin.as_str().into());
            Ok(())
        })
    }
    fn sweep_unreferenced(&self) -> StoreFuture<'_, u64> {
        self.store.sweep_unreferenced()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::{Frontier, HarnessState, NextModel};
    use owlagent_core::{
        CanonicalHistory, Content, InputId, InputKey, InputSource, LineageId, Message,
        ModelRequest, RequestPart, RunId, ThreadId,
    };
    use owlagent_model::testing::fixture_profile;

    fn identity(run: &str) -> RunIdentity {
        RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            run_id: RunId::new(run),
            principal: "test-host".into(),
        }
    }

    fn candidate(
        selection: &PublicationSelection,
        seq: u64,
        id: &str,
        text: &str,
    ) -> Arc<CheckpointCandidate> {
        let input = InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new("1"),
        };
        let history = CanonicalHistory {
            scope: selection.scope.clone(),
            messages: vec![Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: input.clone(),
                    content: vec![Content::Text(text.into())],
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            })],
        };
        let state = HarnessState::new(
            history,
            fixture_profile(),
            Frontier::ReadyForModel {
                reason: NextModel::Primary,
            },
        );
        Arc::new(
            CheckpointCandidate::new(CutId::new(id), selection, seq, 7, state, vec![input])
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn compare_and_swap_resets_sequence_and_retains_intermediate_receipts() {
        let host = TestCheckpoints::default();
        let old_writer = host.select(&identity("A"), None).unwrap();
        let predecessor = candidate(&old_writer, 90, "A90", "earlier");
        assert!(matches!(
            host.publish(predecessor.clone()).await,
            Publication::Committed(_)
        ));
        let writer = host.select(&identity("B"), Some(&predecessor)).unwrap();
        let b1 = candidate(&writer, 1, "B1", "one");
        assert!(matches!(host.publish(b1).await, Publication::Committed(_)));
        let b3 = candidate(&writer, 3, "B3", "three");
        let receipt = host.publish(b3.clone()).await;
        assert!(matches!(receipt, Publication::Committed(_)));
        for stale in [
            candidate(&writer, 2, "B2", "late"),
            candidate(&writer, 3, "B3", "modified"),
            candidate(&writer, 3, "B3-other", "modified"),
            candidate(&old_writer, 91, "A91", "fenced"),
        ] {
            assert!(matches!(
                host.publish(stale).await,
                Publication::Rejected(_)
            ));
        }
        host.fault_next(BoundaryKind::ReadyForModel, CutFault::LoseAck);
        let b4 = candidate(&writer, 4, "B4", "lost ack");
        assert!(matches!(
            host.publish(b4.clone()).await,
            Publication::Unknown(_)
        ));
        let b5 = candidate(&writer, 5, "B5", "five");
        assert!(matches!(
            host.publish(b5.clone()).await,
            Publication::Committed(_)
        ));
        assert!(matches!(
            host.reconcile(b4).await,
            Publication::Committed(_)
        ));
        assert_eq!(host.publish(b3).await, receipt);
        assert_eq!(host.head(&writer.scope).unwrap().cut_id(), b5.cut_id());
    }

    #[tokio::test]
    async fn withdrawal_cannot_leave_an_empty_ready_frontier_or_target_duplicate_input() {
        use crate::checkpoint::PendingInput;

        let host = TestCheckpoints::default();
        let writer = identity("original");
        let selection = host.select(&writer, None).unwrap();
        let cut = candidate(&selection, 1, "ready", "only input");
        let input = &cut.incorporated_inputs()[0];
        assert!(matches!(
            host.publish(cut.clone()).await,
            Publication::Committed(_)
        ));
        let (proof, successor) = host
            .prove_withdrawal(&cut, input, &identity("successor"))
            .unwrap();
        assert!(
            cut.without_input(input, proof, &successor, CutId::new("empty"), 1)
                .is_err()
        );
        let mut state = cut.state().clone();
        state.pending_inputs.push(PendingInput {
            key: input.clone(),
            content: vec![Content::Text("duplicate".into())],
        });
        assert!(
            CheckpointCandidate::new(
                CutId::new("duplicate"),
                &selection,
                2,
                7,
                state,
                vec![input.clone()]
            )
            .is_err()
        );
        host.record_input(&writer, input, true).unwrap();
        assert!(
            host.prove_withdrawal(&cut, input, &identity("successor"))
                .is_err()
        );
        assert_eq!(host.head(&writer.history).unwrap().cut_id(), cut.cut_id());
    }

    #[test]
    fn locator_integrity_is_global_across_history_and_owner_state() {
        use crate::capability::{CapabilityId, CapabilityState, Namespace};
        use owlagent_core::{BlobIntegrity, BytesValue, MediaSource};

        let host = TestCheckpoints::default();
        let selection = host.select(&identity("A"), None).unwrap();
        let cut = candidate(&selection, 1, "cut", "payload");
        let mut state = cut.state().clone();
        let reference = BlobRef {
            locator: "private/locator".into(),
            expected_len: 7,
            integrity: BlobIntegrity::Sha256("a".repeat(64)),
        };
        let Message::Request(request) = &mut state.history.messages[0] else {
            unreachable!()
        };
        let RequestPart::UserInput { content, .. } = &mut request.parts[0] else {
            unreachable!()
        };
        content.push(Content::Image {
            media_type: "image/png".into(),
            source: MediaSource::Bytes(BytesValue::Ref(reference.clone())),
            detail: None,
        });
        let claimed = BlobRef {
            integrity: BlobIntegrity::Sha256("b".repeat(64)),
            ..reference
        };
        state.capabilities = CapabilityState::new([Namespace {
            id: CapabilityId::new("inactive"),
            version: 99,
            payload: BytesValue::Inline("private".into()),
            refs: vec![claimed],
        }])
        .unwrap();
        let Err(error) = CheckpointCandidate::new(
            CutId::new("conflict"),
            &selection,
            2,
            8,
            state,
            cut.incorporated_inputs().to_vec(),
        ) else {
            panic!("same locator with different digest was accepted");
        };
        assert_eq!(error.code, "checkpoint_blob_conflict");
    }

    #[test]
    fn decode_rejects_mixed_or_unknown_required_evidence_and_preserves_optional_fields() {
        let host = TestCheckpoints::default();
        let selection = host.select(&identity("A"), None).unwrap();
        let cut = candidate(&selection, 1, "cut", "payload");
        let wire = serde_json::to_value(&*cut).unwrap();
        let mut compatible = wire.clone();
        compatible["state"]["future_optional"] = serde_json::json!({"preserve": ["exact", 1]});
        let decoded: CheckpointCandidate = serde_json::from_value(compatible.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), compatible);
        let mut wrong_version = wire.clone();
        wrong_version["state"]["version"] = serde_json::json!(900);
        let mut wrong_kind = wire.clone();
        wrong_kind["kind"] = serde_json::json!("waiting");
        let mut missing = wire.clone();
        missing["state"]
            .as_object_mut()
            .unwrap()
            .remove("history_evidence");
        let mut wrong_predecessor = wire.clone();
        wrong_predecessor["base_revision"] = serde_json::json!(9);
        let mut duplicate = wire;
        let incorporated = duplicate["incorporated_inputs"][0].clone();
        duplicate["incorporated_inputs"]
            .as_array_mut()
            .unwrap()
            .push(incorporated);
        for invalid in [
            wrong_version,
            wrong_kind,
            missing,
            wrong_predecessor,
            duplicate,
        ] {
            assert!(serde_json::from_value::<CheckpointCandidate>(invalid).is_err());
        }
    }
}
