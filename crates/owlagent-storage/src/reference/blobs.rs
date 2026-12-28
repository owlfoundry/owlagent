use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
    sync::{Mutex, MutexGuard},
};

use bytes::Bytes;
use owlagent_core::{BlobIntegrity, BlobRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    MemoryPayloads, Payload, Payloads, digest,
    directory::{Directory, DirectoryIndex},
    lower_hex, random_uuid,
    worker::Worker,
};
use crate::{
    StoreError, StoreFuture,
    state::{PinId, StateBlobStore, StateOperation, StateStoreConfig},
};

mod wal;

const PREFIX: &str = "blob_";
const RETIRED_PIN_WINDOW: usize = 4096;

// Keep the existing manifest array format. Its order is now oldest release first;
// legacy snapshots stored the set in lexicographic order and have no release times.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(from = "VecDeque<PinId>", into = "VecDeque<PinId>")]
struct RetiredPins {
    order: VecDeque<PinId>,
    members: BTreeSet<PinId>,
}

impl RetiredPins {
    fn insert(&mut self, pin: PinId) {
        if self.members.insert(pin.clone()) {
            self.order.push_back(pin);
        }
    }

    fn trim_local_window(&mut self) -> bool {
        let trimmed = self.order.len() > RETIRED_PIN_WINDOW;
        while self.order.len() > RETIRED_PIN_WINDOW {
            let oldest = self.order.pop_front().expect("retired pin above window");
            self.members.remove(&oldest);
        }
        trimmed
    }
}

impl From<VecDeque<PinId>> for RetiredPins {
    fn from(order: VecDeque<PinId>) -> Self {
        let mut pins = Self::default();
        for pin in order {
            pins.insert(pin);
        }
        pins
    }
}

impl From<RetiredPins> for VecDeque<PinId> {
    fn from(pins: RetiredPins) -> Self {
        pins.order
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    scope: String,
    domain: String,
    blobs: BTreeMap<String, BlobRef>,
    pins: BTreeMap<PinId, BTreeSet<String>>,
    retired: RetiredPins,
}

impl Index {
    fn new(scope: &str) -> Self {
        Self {
            scope: scope.to_owned(),
            domain: Uuid::new_v4().simple().to_string(),
            blobs: BTreeMap::new(),
            pins: BTreeMap::new(),
            retired: RetiredPins::default(),
        }
    }

    fn validate(&self, scope: &str) -> Result<(), StoreError> {
        if self.scope != scope {
            return Err(StoreError::Denied);
        }
        let prefix = locator_prefix(scope, &self.domain);
        if !random_uuid(&self.domain)
            || self.blobs.iter().any(|(key, reference)| {
                payload_id::<LocalBlobs>(reference, &prefix) != Ok(key.as_str())
            })
            || self.pins.iter().any(|(pin, refs)| {
                !self.active_pin(pin)
                    || refs.is_empty()
                    || refs.iter().any(|key| !self.blobs.contains_key(key))
            })
            || self.retired.order.iter().any(|pin| pin.as_str().is_empty())
        {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }

    fn active_pin(&self, pin: &PinId) -> bool {
        !pin.as_str().is_empty() && !self.retired.members.contains(pin)
    }

    fn unreferenced(&self) -> Vec<String> {
        let retained: BTreeSet<_> = self.pins.values().flatten().collect();
        self.blobs
            .keys()
            .filter(|key| !retained.contains(key))
            .cloned()
            .collect()
    }

    fn apply(&mut self, operation: &Operation) {
        match operation {
            Operation::Put { pin, id, reference } => {
                self.blobs
                    .entry(id.clone())
                    .or_insert_with(|| reference.clone());
                self.pins.entry(pin.clone()).or_default().insert(id.clone());
            }
            Operation::Pin { pin, additions } => {
                self.pins
                    .entry(pin.clone())
                    .or_default()
                    .extend(additions.iter().cloned());
            }
            Operation::Release { pin } => {
                self.pins.remove(pin);
                self.retired.insert(pin.clone());
            }
        }
    }

    fn replay(&mut self, prefix: &str, operation: &Operation) -> Result<(), StoreError> {
        let valid = match operation {
            Operation::Put { pin, id, reference } => {
                self.active_pin(pin)
                    && payload_id::<LocalBlobs>(reference, prefix) == Ok(id.as_str())
                    && self
                        .blobs
                        .get(id)
                        .is_none_or(|indexed| indexed == reference)
            }
            Operation::Pin { pin, additions } => {
                self.active_pin(pin)
                    && !additions.is_empty()
                    && additions.iter().all(|id| self.blobs.contains_key(id))
            }
            Operation::Release { pin } => self.active_pin(pin),
        };
        if !valid {
            return Err(StoreError::Integrity);
        }
        self.apply(operation);
        Ok(())
    }
}

impl DirectoryIndex for Index {
    fn payload_name(name: &str) -> bool {
        lower_hex(name, 64)
    }

    fn retains_payload(&self, name: &str) -> bool {
        self.blobs.contains_key(name)
    }
}

fn locator_prefix(scope: &str, domain: &str) -> String {
    format!("{PREFIX}{}{domain}", digest(scope.as_bytes()))
}

fn payload_id<'a, P: BlobBackend>(
    reference: &'a BlobRef,
    prefix: &str,
) -> Result<&'a str, StoreError> {
    let id = reference
        .locator
        .strip_prefix(prefix)
        .filter(|id| {
            if P::CONTENT_ADDRESSED {
                lower_hex(id, 64)
            } else {
                random_uuid(id)
            }
        })
        .ok_or(StoreError::InvalidRef)?;
    let BlobIntegrity::Sha256(sha256) = &reference.integrity;
    if !lower_hex(sha256, 64) || (P::CONTENT_ADDRESSED && id != sha256) {
        return Err(StoreError::Integrity);
    }
    Ok(id)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "op", rename_all = "snake_case")]
enum Operation {
    Put {
        pin: PinId,
        id: String,
        reference: BlobRef,
    },
    Pin {
        pin: PinId,
        additions: BTreeSet<String>,
    },
    Release {
        pin: PinId,
    },
}

trait BlobBackend {
    const CONTENT_ADDRESSED: bool;

    fn payloads(&self) -> &impl Payloads;

    fn commit(
        &mut self,
        index: &mut Index,
        operation: Operation,
        payload: Option<(&str, Payload)>,
    ) -> Result<(), StoreError>;

    fn sweep(&mut self, index: &mut Index, removed: &[String]) -> Result<(), StoreError>;
}

impl BlobBackend for MemoryPayloads {
    const CONTENT_ADDRESSED: bool = false;

    fn payloads(&self) -> &impl Payloads {
        self
    }

    fn commit(
        &mut self,
        index: &mut Index,
        operation: Operation,
        payload: Option<(&str, Payload)>,
    ) -> Result<(), StoreError> {
        self.update(index, payload, &[], |index| index.apply(&operation))
    }

    fn sweep(&mut self, index: &mut Index, removed: &[String]) -> Result<(), StoreError> {
        self.update(index, None, removed, |index| {
            for key in removed {
                index.blobs.remove(key);
            }
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint<I> {
    through: u64,
    index: I,
}

struct LocalBlobs {
    wal: wal::PinWal,
    directory: Directory,
    through: u64,
}

impl LocalBlobs {
    fn open(root: &Path, scope: &str) -> Result<(Self, Index), StoreError> {
        let namespace = Directory::namespace(root, "state", scope)?;
        let mut directory = Directory::lock(namespace, true, false)?;
        let mut wal = wal::PinWal::open(directory.open_log(wal::NAME)?)?;
        let Checkpoint { through, mut index } = directory.load_index(
            || Checkpoint {
                through: 0,
                index: Index::new(scope),
            },
            |checkpoint| checkpoint.index.validate(scope),
            true,
        )?;
        let prefix = locator_prefix(scope, &index.domain);
        let mut retired_trimmed = index.retired.trim_local_window();
        let through = wal.replay(through, |operation| {
            index.replay(&prefix, &operation)?;
            retired_trimmed |= index.retired.trim_local_window();
            Ok(())
        })?;
        let mut backend = Self {
            wal,
            directory,
            through,
        };
        if retired_trimmed || !backend.wal.is_empty() {
            backend.checkpoint(&index)?;
        }
        backend.directory.reap(&index)?;
        Ok((backend, index))
    }

    fn checkpoint(&mut self, index: &Index) -> Result<(), StoreError> {
        // The durable sequence tells recovery to skip a WAL prefix already in this snapshot
        // if the owner stops before the truncate becomes durable.
        self.directory.write_index(&Checkpoint {
            through: self.through,
            index,
        })?;
        self.wal
            .truncate()
            .map_err(|_| self.directory.mark_uncertain())
    }
}

impl BlobBackend for LocalBlobs {
    const CONTENT_ADDRESSED: bool = true;

    fn payloads(&self) -> &impl Payloads {
        &self.directory
    }

    fn commit(
        &mut self,
        index: &mut Index,
        operation: Operation,
        payload: Option<(&str, Payload)>,
    ) -> Result<(), StoreError> {
        let sequence = self
            .through
            .checked_add(1)
            .ok_or(StoreError::InvalidLimit)?;
        let frame = wal::Frame::encode(sequence, &operation)?;
        if let Some((key, payload)) = payload {
            // This key is absent from the index; an earlier best-effort GC may have left its file.
            self.directory.publish_payload(key, &payload, true)?;
        }
        self.wal
            .append(&frame)
            .map_err(|_| self.directory.mark_uncertain())?;
        index.apply(&operation);
        index.retired.trim_local_window();
        self.through = sequence;
        if self.wal.needs_checkpoint() && self.checkpoint(index).is_err() {
            // The requested operation already reached the WAL. Fence the owner even if
            // the checkpoint itself failed before replacing the manifest.
            return Err(self.directory.mark_uncertain());
        }
        Ok(())
    }

    fn sweep(&mut self, index: &mut Index, removed: &[String]) -> Result<(), StoreError> {
        if removed.is_empty() {
            if !self.wal.is_empty() {
                self.checkpoint(index)?;
            }
        } else {
            let mut next = index.clone();
            for key in removed {
                next.blobs.remove(key);
            }
            self.checkpoint(&next)?;
            *index = next;
        }
        // Reap only after the snapshot is durable and the old WAL can no longer publish a pin.
        self.directory
            .reap(index)
            .map_err(|_| self.directory.mark_uncertain())
    }
}

struct Blobs<P> {
    config: StateStoreConfig,
    prefix: String,
    index: Index,
    backend: P,
}

impl<P: BlobBackend> Blobs<P> {
    fn new(config: StateStoreConfig, index: Index, backend: P) -> Self {
        let prefix = locator_prefix(&config.scope, &index.domain);
        Self {
            config,
            prefix,
            index,
            backend,
        }
    }

    fn check(&self, operation: StateOperation<'_>) -> Result<(), StoreError> {
        if !(self.config.authorize)(&self.config.scope, operation) {
            return Err(StoreError::Denied);
        }
        self.backend.payloads().available()
    }

    fn reference<'a>(&self, reference: &'a BlobRef) -> Result<&'a str, StoreError> {
        let id = payload_id::<P>(reference, &self.prefix)?;
        let indexed = self.index.blobs.get(id).ok_or(StoreError::Unavailable)?;
        if indexed != reference {
            return Err(StoreError::Integrity);
        }
        Ok(id)
    }

    fn put(&mut self, pin: &PinId, payload: Payload) -> Result<BlobRef, StoreError> {
        self.check(StateOperation::Put(pin))?;
        if !self.index.active_pin(pin) {
            return Err(StoreError::InvalidRef);
        }
        let id = if P::CONTENT_ADDRESSED {
            payload.sha256.clone()
        } else {
            Uuid::new_v4().simple().to_string()
        };
        let reference = BlobRef {
            locator: format!("{}{id}", self.prefix),
            expected_len: payload.len(),
            integrity: BlobIntegrity::Sha256(payload.sha256.clone()),
        };
        let added = if let Some(indexed) = self.index.blobs.get(&id) {
            if !P::CONTENT_ADDRESSED || indexed != &reference {
                return Err(StoreError::Integrity);
            }
            self.backend
                .payloads()
                .exists(&id, reference.expected_len)?;
            if self
                .index
                .pins
                .get(pin)
                .is_some_and(|ids| ids.contains(&id))
            {
                return Ok(reference);
            }
            None
        } else {
            Some((id.as_str(), payload))
        };
        self.backend.commit(
            &mut self.index,
            Operation::Put {
                pin: pin.clone(),
                id: id.clone(),
                reference: reference.clone(),
            },
            added,
        )?;
        Ok(reference)
    }

    fn pin(&mut self, pin: &PinId, refs: &[BlobRef]) -> Result<(), StoreError> {
        self.check(StateOperation::Pin(pin, refs))?;
        if !self.index.active_pin(pin) {
            return Err(StoreError::InvalidRef);
        }
        let mut additions = BTreeSet::new();
        for reference in refs {
            let id = self.reference(reference)?;
            if additions.insert(id.to_owned()) {
                self.backend.payloads().exists(id, reference.expected_len)?;
            }
        }
        if let Some(current) = self.index.pins.get(pin) {
            additions.retain(|id| !current.contains(id));
        }
        if additions.is_empty() {
            return Ok(());
        }
        self.backend.commit(
            &mut self.index,
            Operation::Pin {
                pin: pin.clone(),
                additions,
            },
            None,
        )
    }

    fn load(&self, reference: &BlobRef) -> Result<Bytes, StoreError> {
        self.check(StateOperation::Load(reference))?;
        let id = self.reference(reference)?;
        let BlobIntegrity::Sha256(sha256) = &reference.integrity;
        self.backend
            .payloads()
            .read(id, reference.expected_len, sha256)
    }

    fn release_pin(&mut self, pin: &PinId) -> Result<(), StoreError> {
        self.check(StateOperation::ReleasePin(pin))?;
        if pin.as_str().is_empty() {
            return Err(StoreError::InvalidRef);
        }
        if self.index.retired.members.contains(pin) {
            return Ok(());
        }
        self.backend.commit(
            &mut self.index,
            Operation::Release { pin: pin.clone() },
            None,
        )
    }

    fn sweep(&mut self) -> Result<u64, StoreError> {
        self.check(StateOperation::SweepUnreferenced)?;
        let removed = self.index.unreferenced();
        self.backend.sweep(&mut self.index, &removed)?;
        Ok(removed.len() as u64)
    }
}

/// Process-local private blob retention. Share one handle with `Arc`.
pub struct InMemoryStateBlobStore(Mutex<Blobs<MemoryPayloads>>);

impl InMemoryStateBlobStore {
    /// Binds an empty store to the Host's private scope and authorizer.
    #[must_use]
    pub fn new(config: StateStoreConfig) -> Self {
        let index = Index::new(&config.scope);
        Self(Mutex::new(Blobs::new(
            config,
            index,
            MemoryPayloads::default(),
        )))
    }

    fn lock(&self) -> Result<MutexGuard<'_, Blobs<MemoryPayloads>>, StoreError> {
        self.0.lock().map_err(|_| StoreError::Unavailable)
    }
}

impl StateBlobStore for InMemoryStateBlobStore {
    fn put<'a>(&'a self, pin: &'a PinId, bytes: Bytes) -> StoreFuture<'a, BlobRef> {
        Box::pin(async move {
            let payload = Payload::new(bytes);
            self.lock()?.put(pin, payload)
        })
    }

    fn pin<'a>(&'a self, pin: &'a PinId, refs: &'a [BlobRef]) -> StoreFuture<'a, ()> {
        Box::pin(async move { self.lock()?.pin(pin, refs) })
    }

    fn load<'a>(&'a self, reference: &'a BlobRef) -> StoreFuture<'a, Bytes> {
        Box::pin(async move { self.lock()?.load(reference) })
    }

    fn release_pin<'a>(&'a self, pin: &'a PinId) -> StoreFuture<'a, ()> {
        Box::pin(async move { self.lock()?.release_pin(pin) })
    }

    fn sweep_unreferenced(&self) -> StoreFuture<'_, u64> {
        Box::pin(async move { self.lock()?.sweep() })
    }
}

/// File-backed private blob retention with one owner thread per scope.
pub struct LocalDirStateBlobStore(Worker<Blobs<LocalBlobs>>);

impl LocalDirStateBlobStore {
    /// Acquires the scope under `root/state/` and recovers its committed index.
    ///
    /// # Errors
    /// Returns a safe I/O or integrity failure for an unusable namespace, or
    /// [`StoreError::Busy`] when another handle owns it.
    pub async fn open(
        root: impl AsRef<Path>,
        config: StateStoreConfig,
    ) -> Result<Self, StoreError> {
        let root = root.as_ref().to_owned();
        Worker::open(move || {
            let (backend, index) = LocalBlobs::open(&root, &config.scope)?;
            Ok(Blobs::new(config, index, backend))
        })
        .await
        .map(Self)
    }

    /// Finishes queued work ahead of this close and releases the namespace lock.
    pub async fn close(&self) {
        self.0.close().await;
    }
}

impl StateBlobStore for LocalDirStateBlobStore {
    fn put<'a>(&'a self, pin: &'a PinId, bytes: Bytes) -> StoreFuture<'a, BlobRef> {
        Box::pin(async move {
            let pin = pin.clone();
            self.0
                .call(move |store| store.put(&pin, Payload::new(bytes)))
                .await
        })
    }

    fn pin<'a>(&'a self, pin: &'a PinId, refs: &'a [BlobRef]) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let (pin, refs) = (pin.clone(), refs.to_vec());
            self.0.call(move |store| store.pin(&pin, &refs)).await
        })
    }

    fn load<'a>(&'a self, reference: &'a BlobRef) -> StoreFuture<'a, Bytes> {
        Box::pin(async move {
            let reference = reference.clone();
            self.0.call(move |store| store.load(&reference)).await
        })
    }

    fn release_pin<'a>(&'a self, pin: &'a PinId) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let pin = pin.clone();
            self.0.call(move |store| store.release_pin(&pin)).await
        })
    }

    fn sweep_unreferenced(&self) -> StoreFuture<'_, u64> {
        Box::pin(self.0.call(Blobs::sweep))
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::Arc};

    use super::*;
    use crate::reference::directory::Fault;

    #[tokio::test]
    async fn manifest_retains_a_bounded_window_in_release_order() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let config = config();
        let namespace = Directory::namespace(&root, "state", &config.scope).unwrap();
        let manifest = namespace.join("manifest.json");
        let store = LocalDirStateBlobStore::open(&root, config.clone())
            .await
            .unwrap();
        let oldest = PinId::new("z-last-in-lexical-order");
        let payload = Bytes::from_static(b"shared payload");
        let removed = store.put(&oldest, payload.clone()).await.unwrap();
        store.release_pin(&oldest).await.unwrap();
        let mut size = 0;
        for round in 0..2 {
            let count = if round == 0 { RETIRED_PIN_WINDOW } else { 20 };
            for i in 0..count {
                let pin = PinId::new(format!("cut-{round}-{i:04}"));
                store.put(&pin, payload.clone()).await.unwrap();
                store.release_pin(&pin).await.unwrap();
            }
            assert_eq!(store.sweep_unreferenced().await, Ok(1));
            let bytes = fs::read(&manifest).unwrap();
            let mut envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let checkpoint: Checkpoint<Index> =
                serde_json::from_value(envelope["index"].take()).unwrap();
            assert!(checkpoint.index.pins.is_empty());
            assert_eq!(checkpoint.index.retired.order.len(), RETIRED_PIN_WINDOW);
            assert!(!checkpoint.index.retired.members.contains(&oldest));
            if round == 0 {
                size = bytes.len();
            } else {
                assert_eq!(bytes.len(), size);
            }
        }
        store.close().await;
        let reopened = LocalDirStateBlobStore::open(&root, config).await.unwrap();
        let recent = PinId::new("cut-1-0019");
        assert_eq!(
            reopened.put(&recent, payload).await,
            Err(StoreError::InvalidRef)
        );
        assert_eq!(
            reopened.pin(&recent, &[removed]).await,
            Err(StoreError::InvalidRef)
        );
        reopened.release_pin(&recent).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(0));
        assert_eq!(fs::metadata(&manifest).unwrap().len(), size as u64);
        reopened.close().await;
    }

    #[tokio::test]
    async fn pin_outcome_survives_lost_owner_reply() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = StateStoreConfig {
            scope: "state".into(),
            authorize: Arc::new(|_, _| true),
        };
        let old = PinId::new("old cut");
        let candidate = PinId::new("candidate cut");
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let kept = store
            .put(&old, Bytes::from_static(b"protected"))
            .await
            .unwrap();
        let (pin, reference) = (candidate.clone(), kept.clone());
        let result = store
            .0
            .call::<()>(move |state| {
                state.pin(&pin, &[reference])?;
                panic!("owner stops after commit, before acknowledgement");
            })
            .await;
        assert_eq!(result, Err(StoreError::OutcomeUnknown));
        store.close().await;
        let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
        reopened.release_pin(&old).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(0));
        assert_eq!(reopened.load(&kept).await.unwrap(), &b"protected"[..]);
        reopened.release_pin(&candidate).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(1));
        reopened.close().await;
    }

    fn config() -> StateStoreConfig {
        StateStoreConfig {
            scope: "state".into(),
            authorize: Arc::new(|_, _| true),
        }
    }

    #[tokio::test]
    async fn deduplicates_bytes_without_publishing_another_payload_and_keeps_both_pins() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = config();
        let namespace = Directory::namespace(&path, "state", &config.scope).unwrap();
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let a = PinId::new("a");
        let b = PinId::new("b");
        let bytes = Bytes::from_static(b"same bytes");
        let expected_id = digest(&bytes);
        let reference = store.put(&a, bytes.clone()).await.unwrap();
        let scope_prefix = format!("blob_{}", digest(config.scope.as_bytes()));
        let domain = reference
            .locator
            .strip_prefix(&scope_prefix)
            .unwrap()
            .strip_suffix(&expected_id)
            .unwrap();
        assert!(random_uuid(domain));
        let payloads = namespace.join("payloads");
        let payload = payloads.join(&expected_id);
        assert_eq!(fs::read(&payload).unwrap(), bytes);
        store
            .0
            .call(|state| {
                state.backend.directory.fault = Some(Fault::BeforePayloadPublish);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(store.put(&b, bytes.clone()).await, Ok(reference.clone()));
        assert_eq!(
            store.put(&a, Bytes::from_static(b"new bytes")).await,
            Err(StoreError::Io)
        );
        assert_eq!(fs::read_dir(&payloads).unwrap().count(), 1);
        store.release_pin(&a).await.unwrap();
        assert_eq!(store.sweep_unreferenced().await, Ok(0));
        assert_eq!(store.load(&reference).await, Ok(bytes.clone()));
        store.release_pin(&b).await.unwrap();
        assert_eq!(store.sweep_unreferenced().await, Ok(1));
        assert_eq!(store.load(&reference).await, Err(StoreError::Unavailable));
        assert!(!payload.exists());
        // A leftover unindexed payload (e.g. from a best-effort unlink) can be replaced.
        fs::write(&payload, b"orphan").unwrap();
        assert_eq!(
            store.put(&PinId::new("new cut"), bytes.clone()).await,
            Ok(reference)
        );
        assert_eq!(fs::read(&payload).unwrap(), bytes);
        store.close().await;
    }

    #[tokio::test]
    async fn checkpoints_at_sixty_four_records_or_256_kib() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = config();
        let namespace = Directory::namespace(&path, "state", &config.scope).unwrap();
        let manifest = namespace.join("manifest.json");
        let log = namespace.join(wal::NAME);
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let initial = fs::read(&manifest).unwrap();
        for i in 0..63 {
            store
                .release_pin(&PinId::new(format!("cut {i}")))
                .await
                .unwrap();
        }
        assert_eq!(fs::read(&manifest).unwrap(), initial);
        assert!(fs::metadata(&log).unwrap().len() > 0);
        let last = PinId::new("cut 63");
        store.release_pin(&last).await.unwrap();
        let compacted = fs::read(&manifest).unwrap();
        assert_ne!(compacted, initial);
        assert_eq!(fs::metadata(&log).unwrap().len(), 0);
        let large = PinId::new("a".repeat(256 * 1024));
        store.release_pin(&large).await.unwrap();
        assert_ne!(fs::read(&manifest).unwrap(), compacted);
        assert_eq!(fs::metadata(&log).unwrap().len(), 0);
        store.close().await;
        let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
        for pin in [&last, &large] {
            assert_eq!(
                reopened.put(pin, Bytes::new()).await,
                Err(StoreError::InvalidRef)
            );
        }
        reopened.close().await;
    }

    #[tokio::test]
    async fn automatic_checkpoint_failure_fences_the_owner_after_wal_commit() {
        for fault in [Fault::BeforeManifestReplace, Fault::AfterManifestReplace] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().canonicalize().unwrap();
            let config = config();
            let store = LocalDirStateBlobStore::open(&path, config.clone())
                .await
                .unwrap();
            store
                .0
                .call(move |state| {
                    state.backend.directory.fault = Some(fault);
                    Ok(())
                })
                .await
                .unwrap();
            let large = PinId::new("a".repeat(256 * 1024));
            assert_eq!(
                store.release_pin(&large).await,
                Err(StoreError::OutcomeUnknown)
            );
            assert_eq!(
                store.sweep_unreferenced().await,
                Err(StoreError::OutcomeUnknown)
            );
            store.close().await;
            let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
            assert_eq!(
                reopened.put(&large, Bytes::new()).await,
                Err(StoreError::InvalidRef)
            );
            reopened.close().await;
        }
    }

    #[tokio::test]
    async fn replay_recovers_a_torn_tail_but_rejects_a_bad_complete_frame() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = config();
        let namespace = Directory::namespace(&path, "state", &config.scope).unwrap();
        let manifest = namespace.join("manifest.json");
        let log = namespace.join(wal::NAME);
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let baseline = fs::read(&manifest).unwrap();
        let pin = PinId::new("cut");
        let reference = store.put(&pin, Bytes::from_static(b"kept")).await.unwrap();
        let first = fs::read(&log).unwrap().len();
        store.release_pin(&pin).await.unwrap();
        store.close().await;
        let intact = fs::read(&log).unwrap();
        for damaged in [first, intact.len() - 1] {
            let mut corrupt = intact.clone();
            corrupt[damaged] ^= 1; // Damage either the length or the checked body.
            fs::write(&log, &corrupt).unwrap();
            assert_eq!(
                LocalDirStateBlobStore::open(&path, config.clone())
                    .await
                    .err(),
                Some(StoreError::Integrity)
            );
            assert_eq!(fs::read(&log).unwrap(), corrupt);
            assert_eq!(fs::read(&manifest).unwrap(), baseline);
        }
        for cut in [first + 2, intact.len() - 1] {
            fs::write(&manifest, &baseline).unwrap();
            fs::write(&log, &intact[..cut]).unwrap();
            let reopened = LocalDirStateBlobStore::open(&path, config.clone())
                .await
                .unwrap();
            assert_eq!(fs::metadata(&log).unwrap().len(), 0);
            assert_ne!(fs::read(&manifest).unwrap(), baseline);
            assert_eq!(reopened.sweep_unreferenced().await, Ok(0));
            assert_eq!(reopened.load(&reference).await.unwrap(), &b"kept"[..]);
            reopened.close().await;
        }
    }

    #[tokio::test]
    async fn replay_skips_the_checkpointed_log_before_reaping_payloads() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = config();
        let namespace = Directory::namespace(&path, "state", &config.scope).unwrap();
        let log = namespace.join(wal::NAME);
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let pin = PinId::new("cut");
        let reference = store.put(&pin, Bytes::from_static(b"swept")).await.unwrap();
        store.release_pin(&pin).await.unwrap();
        let stale = fs::read(&log).unwrap();
        assert_eq!(store.sweep_unreferenced().await, Ok(1));
        store.close().await;
        // Model a crash after the sweep snapshot commits, before log truncate and unlink.
        fs::write(&log, stale).unwrap();
        let payload = namespace.join("payloads").join(digest(b"swept"));
        fs::write(&payload, b"swept").unwrap();
        let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
        assert_eq!(fs::metadata(&log).unwrap().len(), 0);
        assert!(!payload.exists());
        assert_eq!(
            reopened.load(&reference).await,
            Err(StoreError::Unavailable)
        );
        assert_eq!(
            reopened.put(&pin, Bytes::new()).await,
            Err(StoreError::InvalidRef)
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn definite_checkpoint_failure_and_uncertain_wal_write_are_distinct() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = config();
        let old = PinId::new("old cut");
        let new = PinId::new("uncertain cut");
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let kept = store.put(&old, Bytes::from_static(b"old")).await.unwrap();
        store
            .0
            .call(|state| {
                state.backend.directory.fault = Some(Fault::BeforeManifestReplace);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(store.sweep_unreferenced().await, Err(StoreError::Io));
        assert_eq!(store.load(&kept).await.unwrap(), &b"old"[..]);
        store
            .0
            .call(|state| {
                state.backend.wal.fail_after_write = true;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            store.pin(&new, std::slice::from_ref(&kept)).await,
            Err(StoreError::OutcomeUnknown)
        );
        assert_eq!(store.load(&kept).await, Err(StoreError::OutcomeUnknown));
        store.close().await;
        let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
        reopened.release_pin(&old).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(0));
        assert_eq!(reopened.load(&kept).await.unwrap(), &b"old"[..]);
        reopened.release_pin(&new).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(1));
        reopened.close().await;
    }
}
