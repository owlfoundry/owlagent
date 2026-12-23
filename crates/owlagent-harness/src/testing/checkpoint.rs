use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use owlagent_core::{BlobRef, CutId, HistoryScope, SafeFailure};
use owlagent_model::ModelFuture;
use owlagent_storage::{
    StoreError, StoreFuture,
    reference::InMemoryStateBlobStore,
    state::{PinId, StateBlobStore, StateStoreConfig},
};
use tokio::sync::Notify;

use crate::{
    checkpoint::{
        BoundaryKind, BoundarySink, CheckpointCandidate, Publication, PublicationReceipt,
        PublicationSelection, state_failure,
    },
    run::RunIdentity,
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

#[derive(Default)]
struct Transactions {
    heads: BTreeMap<HistoryScope, Head>,
    retained: BTreeMap<CutId, (Arc<CheckpointCandidate>, PublicationReceipt)>,
    uncommitted: BTreeMap<CutId, (Arc<CheckpointCandidate>, Publication)>,
    faults: BTreeMap<BoundaryKind, CutFault>,
    offers: Vec<CutId>,
}

#[derive(Default)]
pub struct TestCheckpoints {
    transactions: Mutex<Transactions>,
    blobs: Arc<TestCheckpointStore>,
    arrived: Notify,
    resume: Notify,
}

impl TestCheckpoints {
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
            if head.current.as_ref() != Some(predecessor.cut_id())
                || **cut != *predecessor
                || cut.run_id() == &identity.run_id
            {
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
    ) -> Result<(), SafeFailure> {
        let state = self.transaction();
        let head = state.heads.get(&identity.history).ok_or_else(conflict)?;
        let (retained, receipt) = state.retained.get(cut.cut_id()).ok_or_else(conflict)?;
        if head.writer == *selection
            && head.current.as_ref() == Some(cut.cut_id())
            && head.revision == receipt.committed_revision
            && head.revision == selection.base_revision
            && **retained == *cut
            && identity.principal == "test-host"
        {
            Ok(())
        } else {
            Err(conflict())
        }
    }
}

impl BoundarySink for TestCheckpoints {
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
