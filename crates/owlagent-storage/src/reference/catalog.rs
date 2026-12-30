use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use owlagent_core::ObjectRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    MemoryPayloads, Payload, Payloads,
    directory::{Directory, DirectoryIndex},
    lower_hex, random_uuid,
    worker::Worker,
};
use crate::{
    StoreError, StoreFuture,
    object::{
        MAX_OBJECT_BYTES, ObjectInfo, ObjectLimits, ObjectOperation, ObjectRetention, ObjectStore,
        ObjectStoreConfig,
    },
};

const DEFAULT_PAGE: usize = 50;
const MAX_PAGE: usize = 100;

fn object_sequence(id: &str) -> Option<u64> {
    let id = id.strip_prefix("obj_")?;
    if !lower_hex(id, 48) {
        return None;
    }
    let (uuid, seq) = id.split_at(32);
    if !random_uuid(uuid) {
        return None;
    }
    let seq = u64::from_str_radix(seq, 16).ok()?;
    (seq != 0).then_some(seq)
}

fn validate_limits(limits: ObjectLimits) -> Result<(), StoreError> {
    if !(1..=MAX_OBJECT_BYTES).contains(&limits.max_object_bytes) {
        return Err(StoreError::InvalidLimit);
    }
    Ok(())
}

fn nanos(duration: Duration) -> i128 {
    i128::from(duration.as_secs()) * 1_000_000_000 + i128::from(duration.subsec_nanos())
}

fn timestamp(time: SystemTime) -> i128 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(duration) => nanos(duration),
        Err(error) => -nanos(error.duration()),
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    info: ObjectInfo,
    last_access: i128,
    lru: u64,
}

impl Entry {
    fn temporary(&self) -> bool {
        self.info.retention == ObjectRetention::Temporary
    }

    fn expired(&self, now: i128, ttl: Duration) -> bool {
        self.temporary() && now.saturating_sub(self.last_access).max(0) >= nanos(ttl)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    scope: String,
    catalog_id: String,
    issued: u64,
    access_seq: u64,
    entries: BTreeMap<u64, Entry>,
}

impl Index {
    fn new(config: &ObjectStoreConfig) -> Self {
        Self {
            scope: config.scope.clone(),
            catalog_id: config.catalog_id.clone(),
            issued: 0,
            access_seq: 0,
            entries: BTreeMap::new(),
        }
    }

    fn validate(&self, config: &ObjectStoreConfig) -> Result<(), StoreError> {
        if self.scope != config.scope || self.catalog_id != config.catalog_id {
            return Err(StoreError::Denied);
        }
        let mut lru = BTreeSet::new();
        let time_limit = nanos(Duration::MAX);
        if self.access_seq < self.issued
            || self.entries.iter().any(|(&seq, entry)| {
                let info = &entry.info;
                seq > self.issued
                    || object_sequence(&info.reference.object_id) != Some(seq)
                    || info.reference.catalog_id != self.catalog_id
                    || !lower_hex(&info.sha256, 64)
                    || info.byte_size > MAX_OBJECT_BYTES
                    || !(seq..=self.access_seq).contains(&entry.lru)
                    || !lru.insert(entry.lru)
                    || !(-time_limit..=time_limit).contains(&entry.last_access)
            })
        {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }

    fn evictions(&self, incoming: u64, now: i128, limits: ObjectLimits) -> Vec<u64> {
        let mut expired = Vec::new();
        let mut remaining = Vec::new();
        let mut bytes = u128::from(incoming);
        for (&sequence, entry) in &self.entries {
            if entry.expired(now, limits.temporary_idle_ttl) {
                expired.push(sequence);
            } else if entry.temporary() {
                remaining.push((entry.lru, sequence, entry.info.byte_size));
                bytes += u128::from(entry.info.byte_size);
            }
        }
        let mut count = remaining.len();
        if count >= limits.max_temporary_entries || bytes > u128::from(limits.max_temporary_bytes) {
            remaining.sort_unstable();
            for (_, sequence, size) in remaining {
                expired.push(sequence);
                count -= 1;
                bytes -= u128::from(size);
                if count < limits.max_temporary_entries
                    && bytes <= u128::from(limits.max_temporary_bytes)
                {
                    break;
                }
            }
        }
        expired
    }
}

impl DirectoryIndex for Index {
    fn payload_name(name: &str) -> bool {
        object_sequence(name).is_some()
    }

    fn retains_payload(&self, name: &str) -> bool {
        object_sequence(name)
            .and_then(|sequence| self.entries.get(&sequence))
            .is_some_and(|entry| entry.info.reference.object_id == name)
    }
}

struct Catalog<P> {
    config: ObjectStoreConfig,
    index: Index,
    payloads: P,
}

impl<P: Payloads> Catalog<P> {
    fn allowed(&self, operation: ObjectOperation<'_>) -> bool {
        (self.config.authorize)(&self.config.scope, &self.config.catalog_id, operation)
    }

    fn check(&self, operation: ObjectOperation<'_>) -> Result<(), StoreError> {
        if !self.allowed(operation) {
            return Err(StoreError::Denied);
        }
        self.payloads.available()
    }

    fn now(&self) -> i128 {
        timestamp((self.config.clock)())
    }

    fn available_sequence(&mut self, reference: &ObjectRef, now: i128) -> Result<u64, StoreError> {
        if reference.catalog_id != self.config.catalog_id {
            return Err(StoreError::InvalidRef);
        }
        let seq = object_sequence(&reference.object_id).ok_or(StoreError::InvalidRef)?;
        let entry = self
            .index
            .entries
            .get(&seq)
            .ok_or(StoreError::Unavailable)?;
        if entry.info.reference != *reference {
            return Err(StoreError::Unavailable);
        }
        if entry.expired(now, self.config.limits.temporary_idle_ttl) {
            self.retire(&[seq])?;
            return Err(StoreError::Unavailable);
        }
        Ok(seq)
    }

    fn retire(&mut self, sequences: &[u64]) -> Result<(), StoreError> {
        if !sequences.is_empty() {
            let removed = self.payload_keys(sequences);
            self.payloads
                .update(&mut self.index, None, &removed, |index| {
                    for seq in sequences {
                        index.entries.remove(seq);
                    }
                })?;
        }
        Ok(())
    }

    fn payload_keys(&self, sequences: &[u64]) -> Vec<String> {
        sequences
            .iter()
            .map(|seq| self.index.entries[seq].info.reference.object_id.clone())
            .collect()
    }

    fn put(
        &mut self,
        payload: Option<Payload>,
        media_type: &str,
        name: Option<&str>,
    ) -> Result<ObjectInfo, StoreError> {
        self.check(ObjectOperation::Put)?;
        let payload = payload.ok_or(StoreError::Quota)?;
        let issued = self.index.issued.checked_add(1).ok_or(StoreError::Quota)?;
        let lru = self
            .index
            .access_seq
            .checked_add(1)
            .ok_or(StoreError::Quota)?;
        let now = self.now();
        let info = ObjectInfo {
            reference: ObjectRef {
                catalog_id: self.config.catalog_id.clone(),
                object_id: format!("obj_{}{issued:016x}", Uuid::new_v4().simple()),
            },
            media_type: media_type.to_owned(),
            byte_size: payload.len(),
            sha256: payload.sha256.clone(),
            name: name.map(str::to_owned),
            retention: ObjectRetention::Temporary,
        };
        let evictions = self
            .index
            .evictions(info.byte_size, now, self.config.limits);
        let removed = self.payload_keys(&evictions);
        self.payloads.update(
            &mut self.index,
            Some((&info.reference.object_id, payload)),
            &removed,
            |index| {
                index.issued = issued;
                index.access_seq = lru;
                for seq in evictions {
                    index.entries.remove(&seq);
                }
                index.entries.insert(
                    issued,
                    Entry {
                        info: info.clone(),
                        last_access: now,
                        lru,
                    },
                );
            },
        )?;
        Ok(info)
    }

    fn read(&mut self, reference: &ObjectRef) -> Result<Bytes, StoreError> {
        self.check(ObjectOperation::Read(reference))?;
        let now = self.now();
        let seq = self.available_sequence(reference, now)?;
        let entry = self.index.entries.get(&seq).ok_or(StoreError::Integrity)?;
        let bytes = self.payloads.read(
            &reference.object_id,
            entry.info.byte_size,
            &entry.info.sha256,
        )?;
        if entry.temporary() {
            let access_seq = self
                .index
                .access_seq
                .checked_add(1)
                .ok_or(StoreError::Quota)?;
            self.payloads.update(&mut self.index, None, &[], |index| {
                index.access_seq = access_seq;
                let entry = index.entries.get_mut(&seq).expect("verified entry");
                entry.last_access = entry.last_access.max(now);
                entry.lru = access_seq;
            })?;
        }
        Ok(bytes)
    }

    fn info(&mut self, reference: &ObjectRef) -> Result<ObjectInfo, StoreError> {
        self.check(ObjectOperation::Info(reference))?;
        let seq = self.available_sequence(reference, self.now())?;
        Ok(self
            .index
            .entries
            .get(&seq)
            .ok_or(StoreError::Integrity)?
            .info
            .clone())
    }

    fn store(&mut self, reference: &ObjectRef) -> Result<ObjectInfo, StoreError> {
        self.check(ObjectOperation::Store(reference))?;
        let seq = self.available_sequence(reference, self.now())?;
        let entry = self.index.entries.get(&seq).ok_or(StoreError::Integrity)?;
        if !entry.temporary() {
            return Ok(entry.info.clone());
        }
        self.payloads.verify(
            &reference.object_id,
            entry.info.byte_size,
            &entry.info.sha256,
        )?;
        let mut info = entry.info.clone();
        info.retention = ObjectRetention::Stored;
        self.payloads.update(&mut self.index, None, &[], |index| {
            index
                .entries
                .get_mut(&seq)
                .expect("verified entry")
                .info
                .retention = ObjectRetention::Stored;
        })?;
        Ok(info)
    }

    fn list(&mut self, offset: usize, limit: Option<usize>) -> Result<Vec<ObjectInfo>, StoreError> {
        self.check(ObjectOperation::List)?;
        let limit = limit.unwrap_or(DEFAULT_PAGE);
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(StoreError::InvalidLimit);
        }
        let now = self.now();
        let ttl = self.config.limits.temporary_idle_ttl;
        let mut expired = Vec::new();
        let page = self
            .index
            .entries
            .iter()
            .filter_map(|(&seq, entry)| {
                if !self.allowed(ObjectOperation::ListItem(&entry.info.reference)) {
                    return None;
                }
                if entry.expired(now, ttl) {
                    expired.push(seq);
                    return None;
                }
                Some(&entry.info)
            })
            .skip(offset)
            .take(limit)
            .cloned()
            .collect();
        self.retire(&expired)?;
        Ok(page)
    }

    fn delete(&mut self, reference: &ObjectRef) -> Result<(), StoreError> {
        self.check(ObjectOperation::Delete(reference))?;
        let seq = self.available_sequence(reference, self.now())?;
        self.retire(&[seq])
    }
}

fn prepare(bytes: Bytes, limits: ObjectLimits) -> Option<Payload> {
    let size = bytes.len() as u64;
    (limits.max_temporary_entries > 0
        && size <= limits.max_object_bytes
        && size <= limits.max_temporary_bytes)
        .then(|| Payload::new(bytes))
}

/// Process-local object catalog. Share one handle with `Arc`.
pub struct InMemoryObjectStore {
    catalog: Mutex<Catalog<MemoryPayloads>>,
    limits: ObjectLimits,
}

impl InMemoryObjectStore {
    /// Binds an empty catalog to the Host scope, clock and authorizer.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidLimit`] if the per-object bound is invalid.
    pub fn new(config: ObjectStoreConfig) -> Result<Self, StoreError> {
        let limits = config.limits;
        validate_limits(limits)?;
        let index = Index::new(&config);
        Ok(Self {
            catalog: Mutex::new(Catalog {
                config,
                index,
                payloads: MemoryPayloads::default(),
            }),
            limits,
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Catalog<MemoryPayloads>>, StoreError> {
        self.catalog.lock().map_err(|_| StoreError::Unavailable)
    }
}

impl ObjectStore for InMemoryObjectStore {
    fn put<'a>(
        &'a self,
        bytes: Bytes,
        media_type: &'a str,
        name: Option<&'a str>,
    ) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move {
            let payload = prepare(bytes, self.limits);
            self.lock()?.put(payload, media_type, name)
        })
    }

    fn read<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, Bytes> {
        Box::pin(async move { self.lock()?.read(reference) })
    }

    fn info<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move { self.lock()?.info(reference) })
    }

    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move { self.lock()?.store(reference) })
    }

    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>> {
        Box::pin(async move { self.lock()?.list(offset, limit) })
    }

    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()> {
        Box::pin(async move { self.lock()?.delete(reference) })
    }
}

/// File-backed object catalog with one owner thread per catalog.
pub struct LocalDirObjectStore(Worker<Catalog<Directory>>);

impl LocalDirObjectStore {
    /// Acquires the catalog under `root/objects/` and recovers its committed index.
    ///
    /// # Errors
    /// Returns a safe I/O or integrity failure for an unusable namespace, a limit or
    /// identity error for an invalid binding, or [`StoreError::Busy`] if already owned.
    pub async fn open(
        root: impl AsRef<Path>,
        config: ObjectStoreConfig,
    ) -> Result<Self, StoreError> {
        validate_limits(config.limits)?;
        let root = root.as_ref().to_owned();
        Worker::open(move || {
            let (payloads, index) = Directory::open(
                &root,
                "objects",
                &config.catalog_id,
                || Index::new(&config),
                |index| index.validate(&config),
            )?;
            Ok(Catalog {
                config,
                index,
                payloads,
            })
        })
        .await
        .map(Self)
    }

    /// Removes the local namespace for a retired catalog. A missing namespace is success.
    /// The host must exclude new opens for this catalog until removal finishes.
    ///
    /// # Errors
    /// Returns [`StoreError::Busy`] if the catalog still has an owner, or a safe
    /// storage error if the namespace cannot be validated or removed.
    pub async fn remove_namespace(
        root: impl AsRef<Path>,
        catalog_id: &str,
    ) -> Result<(), StoreError> {
        let namespace = Directory::namespace(root.as_ref(), "objects", catalog_id)?;
        tokio::task::spawn_blocking(move || Directory::remove_unowned(&namespace))
            .await
            .map_err(|_| StoreError::Io)?
    }

    /// Finishes queued work ahead of this close and releases the namespace lock.
    pub async fn close(&self) {
        self.0.close().await;
    }
}

impl ObjectStore for LocalDirObjectStore {
    fn put<'a>(
        &'a self,
        bytes: Bytes,
        media_type: &'a str,
        name: Option<&'a str>,
    ) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move {
            let (media_type, name) = (media_type.to_owned(), name.map(str::to_owned));
            self.0
                .call(move |store| {
                    store.put(
                        prepare(bytes, store.config.limits),
                        &media_type,
                        name.as_deref(),
                    )
                })
                .await
        })
    }

    fn read<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, Bytes> {
        Box::pin(async move {
            let reference = reference.clone();
            self.0.call(move |store| store.read(&reference)).await
        })
    }

    fn info<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move {
            let reference = reference.clone();
            self.0.call(move |store| store.info(&reference)).await
        })
    }

    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        Box::pin(async move {
            let reference = reference.clone();
            self.0.call(move |store| store.store(&reference)).await
        })
    }

    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>> {
        Box::pin(self.0.call(move |store| store.list(offset, limit)))
    }

    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let reference = reference.clone();
            self.0.call(move |store| store.delete(&reference)).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        env, fs,
        process::Command,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering::SeqCst},
        },
    };

    use super::*;
    use crate::reference::{
        digest,
        directory::{Fault, INJECTED_EXIT_CODE},
    };

    fn config() -> ObjectStoreConfig {
        ObjectStoreConfig {
            scope: "state".into(),
            catalog_id: "artifacts".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(|| SystemTime::UNIX_EPOCH),
            limits: ObjectLimits {
                max_temporary_entries: 1,
                ..ObjectLimits::default()
            },
        }
    }

    #[tokio::test]
    async fn retired_catalog_removal_requires_no_owner_and_is_idempotent() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let config = config();
        let path = Directory::namespace(&root, "objects", &config.catalog_id).unwrap();
        let store = LocalDirObjectStore::open(&root, config.clone())
            .await
            .unwrap();
        store
            .put(Bytes::from_static(b"payload"), "binary", None)
            .await
            .unwrap();
        assert_eq!(
            LocalDirObjectStore::remove_namespace(&root, &config.catalog_id).await,
            Err(StoreError::Busy)
        );
        assert!(path.is_dir());
        store.close().await;
        LocalDirObjectStore::remove_namespace(&root, &config.catalog_id)
            .await
            .unwrap();
        assert!(!path.exists());
        LocalDirObjectStore::remove_namespace(&root, &config.catalog_id)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn file_catalog_metadata_and_denial_open_zero_payloads() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let allowed = Arc::new(AtomicBool::new(true));
        let allow = allowed.clone();
        let mut config = config();
        config.authorize = Arc::new(move |_, _, _| allow.load(SeqCst));
        let store = LocalDirObjectStore::open(path, config).await.unwrap();
        let info = store
            .put(Bytes::from_static(b"a"), "binary", None)
            .await
            .unwrap();
        store
            .0
            .call(|catalog| {
                catalog.payloads.payload_reads.set(0);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(store.info(&info.reference).await, Ok(info.clone()));
        assert_eq!(store.list(0, None).await, Ok(vec![info.clone()]));
        allowed.store(false, SeqCst);
        assert_eq!(
            store.put(Bytes::new(), "binary", None).await,
            Err(StoreError::Denied)
        );
        assert_eq!(store.read(&info.reference).await, Err(StoreError::Denied));
        assert_eq!(store.info(&info.reference).await, Err(StoreError::Denied));
        assert_eq!(store.list(0, None).await, Err(StoreError::Denied));
        assert_eq!(store.store(&info.reference).await, Err(StoreError::Denied));
        assert_eq!(store.delete(&info.reference).await, Err(StoreError::Denied));
        assert_eq!(
            store
                .0
                .call(|catalog| Ok(catalog.payloads.payload_reads.get()))
                .await,
            Ok(0)
        );
        allowed.store(true, SeqCst);
        store.read(&info.reference).await.unwrap();
        assert_eq!(
            store
                .0
                .call(|catalog| Ok(catalog.payloads.payload_reads.get()))
                .await,
            Ok(1)
        );
        store.close().await;
    }

    #[tokio::test]
    async fn file_catalog_reaps_orphans_after_unclean_process_exit() {
        const CHILD_ROOT: &str = "OWLAGENT_STORAGE_TEST_CRASH_CATALOG_ROOT";
        const TEST_NAME: &str =
            "reference::catalog::tests::file_catalog_reaps_orphans_after_unclean_process_exit";
        let config = config();
        if let Some(path) = env::var_os(CHILD_ROOT) {
            let store = LocalDirObjectStore::open(path, config).await.unwrap();
            store
                .0
                .call(|catalog| {
                    catalog.payloads.fault = Some(Fault::ExitBeforeManifestReplace);
                    Ok(())
                })
                .await
                .unwrap();
            let result = store
                .put(Bytes::from_static(b"never committed"), "binary", None)
                .await;
            panic!("expected the owner process to exit before replying, got {result:?}");
        }

        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let namespace = path
            .join("objects")
            .join(digest(config.catalog_id.as_bytes()));
        let payloads = namespace.join("payloads");
        let store = LocalDirObjectStore::open(&path, config.clone())
            .await
            .unwrap();
        let prior = store
            .put(Bytes::from_static(b"committed"), "binary", None)
            .await
            .unwrap();
        store.close().await;
        let output = Command::new(env::current_exe().unwrap())
            .args(["--exact", TEST_NAME])
            .env(CHILD_ROOT, &path)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(INJECTED_EXIT_CODE),
            "unexpected child result: {output:?}"
        );
        assert_eq!(fs::read_dir(&payloads).unwrap().count(), 2);
        assert!(fs::read_dir(&namespace).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".tmp-")
        }));

        let reopened = LocalDirObjectStore::open(&path, config).await.unwrap();
        assert_eq!(
            reopened.list(0, None).await.unwrap(),
            std::slice::from_ref(&prior)
        );
        assert_eq!(
            reopened.read(&prior.reference).await.unwrap(),
            &b"committed"[..]
        );
        assert_eq!(fs::read_dir(&payloads).unwrap().count(), 1);
        assert!(fs::read_dir(&namespace).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".tmp-")
        }));
        reopened.close().await;
    }

    #[tokio::test]
    async fn file_catalog_failure_never_publishes_partial_admission_or_false_eviction() {
        for fault in [
            Fault::BeforePayloadPublish,
            Fault::BeforeManifestReplace,
            Fault::AfterManifestReplace,
            Fault::Cleanup,
        ] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().canonicalize().unwrap();
            let config = config();
            let namespace = path
                .join("objects")
                .join(digest(config.catalog_id.as_bytes()));
            let payload_dir = namespace.join("payloads");
            let store = LocalDirObjectStore::open(&path, config.clone())
                .await
                .unwrap();
            let old = store
                .put(Bytes::from_static(b"a"), "binary", None)
                .await
                .unwrap();
            let owned = store.read(&old.reference).await.unwrap();
            store
                .0
                .call(move |catalog| {
                    catalog.payloads.fault = Some(fault);
                    Ok(())
                })
                .await
                .unwrap();
            let result = store.put(Bytes::from_static(b"b"), "binary", None).await;
            let committed = matches!(fault, Fault::AfterManifestReplace | Fault::Cleanup);
            match fault {
                Fault::Cleanup => {
                    let new = result.unwrap();
                    assert_eq!(
                        store.info(&old.reference).await,
                        Err(StoreError::Unavailable)
                    );
                    assert_eq!(store.list(0, None).await.unwrap(), [new]);
                }
                Fault::AfterManifestReplace => {
                    assert_eq!(result, Err(StoreError::OutcomeUnknown));
                    assert_eq!(store.list(0, None).await, Err(StoreError::OutcomeUnknown));
                }
                _ => {
                    assert_eq!(result, Err(StoreError::Io));
                    assert_eq!(store.read(&old.reference).await.unwrap(), &b"a"[..]);
                    assert_eq!(
                        store.list(0, None).await.unwrap(),
                        std::slice::from_ref(&old)
                    );
                    assert!(fs::read_dir(&namespace).unwrap().all(|entry| {
                        !entry
                            .unwrap()
                            .file_name()
                            .to_string_lossy()
                            .starts_with(".tmp-")
                    }));
                }
            }
            assert_eq!(owned, &b"a"[..]);
            assert_eq!(
                fs::read_dir(&payload_dir).unwrap().count(),
                if committed { 2 } else { 1 }
            );
            store.close().await;
            let reopened = LocalDirObjectStore::open(&path, config).await.unwrap();
            let page = reopened.list(0, None).await.unwrap();
            assert_eq!(page.len(), 1);
            assert_eq!(page[0] == old, !committed);
            assert_eq!(
                reopened.read(&page[0].reference).await.unwrap().as_ref(),
                if committed { b"b" } else { b"a" }
            );
            assert_eq!(fs::read_dir(&payload_dir).unwrap().count(), 1);
            assert!(fs::read_dir(&namespace).unwrap().all(|entry| {
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".tmp-")
            }));
            reopened.close().await;
        }
    }
}
