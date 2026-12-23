use std::{
    collections::{BTreeMap, BTreeSet},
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

const PREFIX: &str = "blob_";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    scope: String,
    domain: String,
    blobs: BTreeMap<String, BlobRef>,
    pins: BTreeMap<PinId, BTreeSet<String>>,
    retired: BTreeSet<PinId>,
}

impl Index {
    fn new(scope: &str) -> Self {
        Self {
            scope: scope.to_owned(),
            domain: Uuid::new_v4().simple().to_string(),
            blobs: BTreeMap::new(),
            pins: BTreeMap::new(),
            retired: BTreeSet::new(),
        }
    }

    fn validate(&self, scope: &str) -> Result<(), StoreError> {
        if self.scope != scope {
            return Err(StoreError::Denied);
        }
        let prefix = locator_prefix(scope, &self.domain);
        if !random_uuid(&self.domain)
            || self.blobs.iter().any(|(key, reference)| {
                key != &reference.locator || validate_ref(reference, &prefix).is_err()
            })
            || self.pins.iter().any(|(pin, refs)| {
                pin.as_str().is_empty()
                    || self.retired.contains(pin)
                    || refs.iter().any(|key| !self.blobs.contains_key(key))
            })
            || self.retired.iter().any(|pin| pin.as_str().is_empty())
        {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }
}

impl DirectoryIndex for Index {
    fn payload_name(name: &str) -> bool {
        name.strip_prefix(PREFIX)
            .is_some_and(|id| lower_hex(id, 128))
    }

    fn retains_payload(&self, name: &str) -> bool {
        self.blobs.contains_key(name)
    }
}

fn locator_prefix(scope: &str, domain: &str) -> String {
    format!("{PREFIX}{}{domain}", digest(scope.as_bytes()))
}

fn validate_ref(reference: &BlobRef, prefix: &str) -> Result<(), StoreError> {
    if !reference
        .locator
        .strip_prefix(prefix)
        .is_some_and(random_uuid)
    {
        return Err(StoreError::InvalidRef);
    }
    let BlobIntegrity::Sha256(sha256) = &reference.integrity;
    if !lower_hex(sha256, 64) {
        return Err(StoreError::Integrity);
    }
    Ok(())
}

struct Blobs<P> {
    config: StateStoreConfig,
    prefix: String,
    index: Index,
    payloads: P,
}

impl<P: Payloads> Blobs<P> {
    fn new(config: StateStoreConfig, index: Index, payloads: P) -> Self {
        let prefix = locator_prefix(&config.scope, &index.domain);
        Self {
            config,
            prefix,
            index,
            payloads,
        }
    }

    fn check(&self, operation: StateOperation<'_>) -> Result<(), StoreError> {
        if !(self.config.authorize)(&self.config.scope, operation) {
            return Err(StoreError::Denied);
        }
        self.payloads.available()
    }

    fn active_pin(&self, pin: &PinId) -> Result<(), StoreError> {
        if pin.as_str().is_empty() || self.index.retired.contains(pin) {
            return Err(StoreError::InvalidRef);
        }
        Ok(())
    }

    fn reference(&self, reference: &BlobRef) -> Result<(), StoreError> {
        validate_ref(reference, &self.prefix)?;
        let indexed = self
            .index
            .blobs
            .get(&reference.locator)
            .ok_or(StoreError::Unavailable)?;
        if indexed != reference {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }

    fn put(&mut self, pin: &PinId, payload: Payload) -> Result<BlobRef, StoreError> {
        self.check(StateOperation::Put(pin))?;
        self.active_pin(pin)?;
        let reference = BlobRef {
            locator: format!("{}{}", self.prefix, Uuid::new_v4().simple()),
            expected_len: payload.len(),
            integrity: BlobIntegrity::Sha256(payload.sha256.clone()),
        };
        let mut next = self.index.clone();
        if next
            .blobs
            .insert(reference.locator.clone(), reference.clone())
            .is_some()
        {
            return Err(StoreError::Integrity);
        }
        next.pins
            .entry(pin.clone())
            .or_default()
            .insert(reference.locator.clone());
        self.payloads
            .commit(&next, Some((&reference.locator, payload)), &[])?;
        self.index = next;
        Ok(reference)
    }

    fn pin(&mut self, pin: &PinId, refs: &[BlobRef]) -> Result<(), StoreError> {
        self.check(StateOperation::Pin(pin, refs))?;
        self.active_pin(pin)?;
        let mut additions = BTreeSet::new();
        for reference in refs {
            self.reference(reference)?;
            if additions.insert(reference.locator.clone()) {
                self.payloads
                    .exists(&reference.locator, reference.expected_len)?;
            }
        }
        if additions.is_empty()
            || self
                .index
                .pins
                .get(pin)
                .is_some_and(|current| additions.is_subset(current))
        {
            return Ok(());
        }
        let mut next = self.index.clone();
        next.pins
            .entry(pin.clone())
            .or_default()
            .append(&mut additions);
        self.payloads.commit(&next, None, &[])?;
        self.index = next;
        Ok(())
    }

    fn load(&self, reference: &BlobRef) -> Result<Bytes, StoreError> {
        self.check(StateOperation::Load(reference))?;
        self.reference(reference)?;
        let BlobIntegrity::Sha256(sha256) = &reference.integrity;
        self.payloads
            .read(&reference.locator, reference.expected_len, sha256)
    }

    fn release_pin(&mut self, pin: &PinId) -> Result<(), StoreError> {
        self.check(StateOperation::ReleasePin(pin))?;
        if pin.as_str().is_empty() {
            return Err(StoreError::InvalidRef);
        }
        if self.index.retired.contains(pin) {
            return Ok(());
        }
        let mut next = self.index.clone();
        next.pins.remove(pin);
        next.retired.insert(pin.clone());
        self.payloads.commit(&next, None, &[])?;
        self.index = next;
        Ok(())
    }

    fn sweep(&mut self) -> Result<u64, StoreError> {
        self.check(StateOperation::SweepUnreferenced)?;
        let retained: BTreeSet<_> = self.index.pins.values().flatten().collect();
        let removed: Vec<_> = self
            .index
            .blobs
            .keys()
            .filter(|key| !retained.contains(key))
            .cloned()
            .collect();
        if !removed.is_empty() {
            let mut next = self.index.clone();
            for key in &removed {
                next.blobs.remove(key);
            }
            self.payloads.commit(&next, None, &removed)?;
            self.index = next;
        }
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
pub struct LocalDirStateBlobStore(Worker<Blobs<Directory>>);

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
            let scope = &config.scope;
            let (payloads, index) = Directory::open(
                &root,
                "state",
                scope,
                || Index::new(scope),
                |index| index.validate(scope),
            )?;
            Ok(Blobs::new(config, index, payloads))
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
    use std::sync::Arc;

    use super::*;
    use crate::reference::directory::Fault;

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

    #[tokio::test]
    async fn definite_pin_failure_and_uncertain_replace_are_distinct() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let config = StateStoreConfig {
            scope: "state".into(),
            authorize: Arc::new(|_, _| true),
        };
        let old = PinId::new("old cut");
        let definite = PinId::new("definite failure");
        let uncertain = PinId::new("uncertain");
        let store = LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .unwrap();
        let kept = store.put(&old, Bytes::from_static(b"old")).await.unwrap();
        let other = store.put(&old, Bytes::from_static(b"other")).await.unwrap();
        for (fault, pin, reference, expected) in [
            (
                Fault::BeforeManifestReplace,
                &definite,
                &other,
                StoreError::Io,
            ),
            (
                Fault::AfterManifestReplace,
                &uncertain,
                &kept,
                StoreError::OutcomeUnknown,
            ),
        ] {
            store
                .0
                .call(move |state| {
                    state.payloads.fault = Some(fault);
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(
                store.pin(pin, std::slice::from_ref(reference)).await,
                Err(expected)
            );
        }
        assert_eq!(store.load(&kept).await, Err(StoreError::OutcomeUnknown));
        store.close().await;
        let reopened = LocalDirStateBlobStore::open(&path, config).await.unwrap();
        reopened.release_pin(&old).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(1));
        assert_eq!(reopened.load(&other).await, Err(StoreError::Unavailable));
        assert_eq!(reopened.load(&kept).await.unwrap(), &b"old"[..]);
        reopened.release_pin(&uncertain).await.unwrap();
        assert_eq!(reopened.sweep_unreferenced().await, Ok(1));
        reopened.close().await;
    }
}
