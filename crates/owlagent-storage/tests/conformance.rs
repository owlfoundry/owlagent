use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
        mpsc,
    },
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use owlagent_core::{BlobIntegrity, BlobRef, ObjectRef};
use owlagent_storage::{
    StoreError,
    object::{
        DEFAULT_MAX_OBJECT_BYTES, MAX_OBJECT_BYTES, ObjectInfo, ObjectLimits, ObjectOperation,
        ObjectRetention, ObjectStore, ObjectStoreConfig, ObjectUri,
    },
    reference::{
        InMemoryObjectStore, InMemoryStateBlobStore, LocalDirObjectStore, LocalDirStateBlobStore,
    },
    state::{PinId, StateBlobStore, StateOperation, StateStoreConfig},
};
use pretty_assertions::assert_eq;
use tempfile::TempDir;
use tokio::sync::oneshot;

const SHA_ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

fn state_config() -> StateStoreConfig {
    StateStoreConfig {
        scope: "tenant/a/private".into(),
        authorize: Arc::new(|_, _| true),
    }
}

fn object_config(clock: &Arc<AtomicU64>, limits: ObjectLimits) -> ObjectStoreConfig {
    let clock = clock.clone();
    ObjectStoreConfig {
        scope: "tenant/a".into(),
        catalog_id: "catalog/a".into(),
        limits,
        authorize: Arc::new(|_, _, _| true),
        clock: Arc::new(move || SystemTime::UNIX_EPOCH + Duration::from_secs(clock.load(SeqCst))),
    }
}

struct States {
    _root: TempDir,
    local: Arc<LocalDirStateBlobStore>,
    handles: [Arc<dyn StateBlobStore>; 2],
}

impl States {
    async fn open(config: StateStoreConfig) -> Self {
        let root = TempDir::new().unwrap();
        let local = Arc::new(
            LocalDirStateBlobStore::open(root.path().canonicalize().unwrap(), config.clone())
                .await
                .unwrap(),
        );
        let handles = [
            Arc::new(InMemoryStateBlobStore::new(config)),
            local.clone() as Arc<dyn StateBlobStore>,
        ];
        Self {
            _root: root,
            local,
            handles,
        }
    }
}

struct Objects {
    _root: TempDir,
    local: Arc<LocalDirObjectStore>,
    handles: [Arc<dyn ObjectStore>; 2],
}

impl Objects {
    async fn open(config: ObjectStoreConfig) -> Self {
        let root = TempDir::new().unwrap();
        let local = Arc::new(
            LocalDirObjectStore::open(root.path().canonicalize().unwrap(), config.clone())
                .await
                .unwrap(),
        );
        let handles = [
            Arc::new(InMemoryObjectStore::new(config).unwrap()),
            local.clone() as Arc<dyn ObjectStore>,
        ];
        Self {
            _root: root,
            local,
            handles,
        }
    }
}

#[tokio::test]
async fn state_round_trip_and_reference_validation() {
    let allowed = Arc::new(AtomicBool::new(true));
    let mut config = state_config();
    let allow = allowed.clone();
    config.authorize = Arc::new(move |scope, _| scope == "tenant/a/private" && allow.load(SeqCst));
    let stores = States::open(config.clone()).await;
    let pin = PinId::new("cut");
    for store in &stores.handles {
        let empty = store.put(&pin, Bytes::new()).await.unwrap();
        assert!(store.load(&empty).await.unwrap().is_empty());
        let binary = Bytes::from_static(&[0, 255, 128, 65]);
        let reference = store.put(&pin, binary.clone()).await.unwrap();
        assert_eq!(store.load(&reference).await.unwrap(), binary);
        let abc = store.put(&pin, Bytes::from_static(b"abc")).await.unwrap();
        assert_eq!(abc.expected_len, 3);
        assert_eq!(abc.integrity, BlobIntegrity::Sha256(SHA_ABC.into()));
        let wrong_length = BlobRef {
            expected_len: 4,
            ..abc.clone()
        };
        assert_eq!(store.load(&wrong_length).await, Err(StoreError::Integrity));
        for sha in [SHA_ABC.to_uppercase(), "0".repeat(64)] {
            let wrong_digest = BlobRef {
                integrity: BlobIntegrity::Sha256(sha),
                ..abc.clone()
            };
            assert_eq!(store.load(&wrong_digest).await, Err(StoreError::Integrity));
        }
        for locator in ["obj_unknown", "blob_../sentinel", "blob_..\\sentinel"] {
            let invalid = BlobRef {
                locator: locator.into(),
                ..abc.clone()
            };
            assert_eq!(store.load(&invalid).await, Err(StoreError::InvalidRef));
        }
        let other_domain = InMemoryStateBlobStore::new(config.clone());
        assert_eq!(other_domain.load(&abc).await, Err(StoreError::InvalidRef));
        let mut other_config = state_config();
        other_config.scope = "tenant/b/private".into();
        let other_scope = InMemoryStateBlobStore::new(other_config);
        assert_eq!(other_scope.load(&abc).await, Err(StoreError::InvalidRef));
        allowed.store(false, SeqCst);
        assert_eq!(store.load(&abc).await, Err(StoreError::Denied));
        assert_eq!(store.put(&pin, Bytes::new()).await, Err(StoreError::Denied));
        assert_eq!(store.pin(&pin, &[abc]).await, Err(StoreError::Denied));
        assert_eq!(store.release_pin(&pin).await, Err(StoreError::Denied));
        assert_eq!(store.sweep_unreferenced().await, Err(StoreError::Denied));
        allowed.store(true, SeqCst);
    }
    stores.local.close().await;
}

#[tokio::test]
async fn state_pins_keep_old_cuts_and_pin_batch_is_atomic() {
    let stores = States::open(state_config()).await;
    for store in &stores.handles {
        let old = PinId::new("older cut");
        let new = PinId::new("newer cut");
        let rejected = PinId::new("rejected cut");
        let first = store.put(&old, Bytes::from_static(b"old")).await.unwrap();
        let second = store.put(&new, Bytes::from_static(b"new")).await.unwrap();
        store
            .pin(&new, &[first.clone(), first.clone(), second.clone()])
            .await
            .unwrap();
        store.pin(&new, std::slice::from_ref(&first)).await.unwrap();
        store.release_pin(&new).await.unwrap();
        store.release_pin(&new).await.unwrap();
        assert_eq!(store.sweep_unreferenced().await, Ok(1));
        assert_eq!(store.load(&first).await.unwrap(), &b"old"[..]);
        assert_eq!(store.load(&second).await, Err(StoreError::Unavailable));
        assert_eq!(
            store.pin(&rejected, &[first.clone(), second]).await,
            Err(StoreError::Unavailable)
        );
        store.release_pin(&old).await.unwrap();
        assert_eq!(store.sweep_unreferenced().await, Ok(1));
        assert_eq!(store.load(&first).await, Err(StoreError::Unavailable));
        assert_eq!(
            store.put(&new, Bytes::new()).await,
            Err(StoreError::InvalidRef)
        );
    }
    stores.local.close().await;
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RaceOp {
    Put,
    Pin,
    Sweep,
}

#[derive(Debug, Eq, PartialEq)]
enum RaceResult {
    Put(BlobRef),
    Pin,
    Sweep(u64),
}

impl RaceOp {
    fn matches(self, operation: StateOperation<'_>) -> bool {
        matches!(
            (self, operation),
            (Self::Put, StateOperation::Put(_))
                | (Self::Pin, StateOperation::Pin(_, _))
                | (Self::Sweep, StateOperation::SweepUnreferenced)
        )
    }

    async fn run(
        self,
        store: Arc<dyn StateBlobStore>,
        reference: BlobRef,
    ) -> Result<RaceResult, StoreError> {
        let pin = PinId::new("racing cut");
        match self {
            Self::Put => store
                .put(&pin, Bytes::from_static(b"racing"))
                .await
                .map(RaceResult::Put),
            Self::Pin => store
                .pin(&pin, &[reference])
                .await
                .map(|()| RaceResult::Pin),
            Self::Sweep => store.sweep_unreferenced().await.map(RaceResult::Sweep),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_publication_and_sweep_have_one_winner() {
    for (first, second) in [
        (RaceOp::Put, RaceOp::Sweep),
        (RaceOp::Sweep, RaceOp::Put),
        (RaceOp::Pin, RaceOp::Sweep),
        (RaceOp::Sweep, RaceOp::Pin),
    ] {
        let gate = Arc::new(Mutex::new(
            None::<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
        ));
        let mut config = state_config();
        let gate_for_check = gate.clone();
        config.authorize = Arc::new(move |_, operation| {
            if first.matches(operation)
                && let Some((entered, release)) = gate_for_check.lock().unwrap().take()
            {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            true
        });
        let stores = States::open(config).await;
        for store in &stores.handles {
            let prior = PinId::new("old cut");
            let existing = store.put(&prior, Bytes::from_static(b"old")).await.unwrap();
            store.release_pin(&prior).await.unwrap();
            let (entered, inside_check) = oneshot::channel();
            let (release, wait) = mpsc::channel();
            *gate.lock().unwrap() = Some((entered, wait));
            let leader = tokio::spawn(first.run(store.clone(), existing.clone()));
            inside_check.await.unwrap();
            let (started, competing) = oneshot::channel();
            let (contender, reference) = (store.clone(), existing.clone());
            let follower = tokio::spawn(async move {
                started.send(()).unwrap();
                second.run(contender, reference).await
            });
            competing.await.unwrap();
            release.send(()).unwrap();
            let (first_result, second_result) = (leader.await.unwrap(), follower.await.unwrap());
            match (first, second, first_result, second_result) {
                (
                    RaceOp::Put,
                    RaceOp::Sweep,
                    Ok(RaceResult::Put(reference)),
                    Ok(RaceResult::Sweep(1)),
                )
                | (
                    RaceOp::Sweep,
                    RaceOp::Put,
                    Ok(RaceResult::Sweep(1)),
                    Ok(RaceResult::Put(reference)),
                ) => {
                    assert_eq!(store.load(&reference).await.unwrap(), &b"racing"[..]);
                }
                (RaceOp::Pin, RaceOp::Sweep, Ok(RaceResult::Pin), Ok(RaceResult::Sweep(0))) => {
                    assert_eq!(store.load(&existing).await.unwrap(), &b"old"[..]);
                }
                (
                    RaceOp::Sweep,
                    RaceOp::Pin,
                    Ok(RaceResult::Sweep(1)),
                    Err(StoreError::Unavailable),
                ) => {
                    assert_eq!(store.load(&existing).await, Err(StoreError::Unavailable));
                }
                (_, _, first, second) => panic!("unexpected race results: {first:?}, {second:?}"),
            }
        }
        stores.local.close().await;
    }
}

async fn put(store: &dyn ObjectStore, bytes: &'static [u8]) -> ObjectInfo {
    store
        .put(
            Bytes::from_static(bytes),
            "application/octet-stream",
            Some("sample"),
        )
        .await
        .unwrap()
}

#[test]
fn object_uris_round_trip_third_party_tokens_without_catalog_identity() {
    let reference = ObjectRef {
        catalog_id: "third-party-catalog".into(),
        object_id: "obj_abc123".into(),
    };
    let uri = ObjectUri::from_reference(&reference).unwrap();
    assert_eq!(uri.to_string(), "owlagent-object://obj_abc123");
    assert_eq!(uri.object_id(), "obj_abc123");
    assert_eq!(uri.to_string().parse(), Ok(uri));
    for invalid in [
        "obj_",
        "obj_abc/path",
        "obj_abc\\path",
        "obj_abc?q=x",
        "obj_abc#fragment",
        "obj_a..b",
        "obj_a b",
        "obj_a\nb",
        "obj_a%2Fb",
    ] {
        let invalid_ref = ObjectRef {
            object_id: invalid.into(),
            ..reference.clone()
        };
        assert_eq!(
            ObjectUri::from_reference(&invalid_ref),
            Err(StoreError::InvalidRef)
        );
        assert_eq!(
            format!("owlagent-object://{invalid}").parse::<ObjectUri>(),
            Err(StoreError::InvalidRef)
        );
    }
}

#[tokio::test]
async fn objects_are_scoped_typed_and_authorized_at_each_use() {
    let clock = Arc::new(AtomicU64::new(0));
    let allowed = Arc::new(AtomicBool::new(true));
    let mut config = object_config(&clock, ObjectLimits::default());
    let allow = allowed.clone();
    config.authorize = Arc::new(move |scope, catalog, _| {
        scope == "tenant/a" && catalog == "catalog/a" && allow.load(SeqCst)
    });
    let stores = Objects::open(config).await;
    for store in &stores.handles {
        let empty = put(store.as_ref(), b"").await;
        assert!(store.read(&empty.reference).await.unwrap().is_empty());
        let binary = put(store.as_ref(), &[0, 255, 128, 65]).await;
        assert_eq!(
            store.read(&binary.reference).await.unwrap(),
            Bytes::from_static(&[0, 255, 128, 65])
        );
        let abc = put(store.as_ref(), b"abc").await;
        assert_eq!(abc.sha256, SHA_ABC);
        assert_eq!(abc.byte_size, 3);
        assert_eq!(abc.name.as_deref(), Some("sample"));
        assert_eq!(abc.retention, ObjectRetention::Temporary);
        let reference = &abc.reference;
        let uri = ObjectUri::from_reference(reference).unwrap();
        let rendered = uri.to_string();
        assert!(!rendered.contains(&reference.catalog_id));
        assert_eq!(uri.object_id(), reference.object_id);
        assert_eq!(rendered.parse(), Ok(uri));
        for invalid in [
            format!("{rendered}/extra"),
            format!("{rendered}?catalog=a"),
            format!(" {rendered}"),
            rendered.replace("obj_", "blob_"),
            rendered.replace("obj_", "obj_%2F"),
            rendered.to_uppercase(),
            "owlagent-object://obj_../sentinel".to_owned(),
        ] {
            assert_eq!(invalid.parse::<ObjectUri>(), Err(StoreError::InvalidRef));
        }
        let wrong_catalog = ObjectRef {
            catalog_id: "other".into(),
            ..reference.clone()
        };
        assert_eq!(
            store.info(&wrong_catalog).await,
            Err(StoreError::InvalidRef)
        );
        for id in [
            "blob_unknown",
            "obj_abc123",
            "obj_../sentinel",
            "obj_..\\sentinel",
        ] {
            let invalid = ObjectRef {
                object_id: id.into(),
                ..reference.clone()
            };
            assert_eq!(store.read(&invalid).await, Err(StoreError::InvalidRef));
        }
        allowed.store(false, SeqCst);
        assert_eq!(
            store.put(Bytes::new(), "text/plain", None).await,
            Err(StoreError::Denied)
        );
        assert_eq!(store.list(0, None).await, Err(StoreError::Denied));
        assert_eq!(store.info(reference).await, Err(StoreError::Denied));
        assert_eq!(store.read(reference).await, Err(StoreError::Denied));
        assert_eq!(store.store(reference).await, Err(StoreError::Denied));
        assert_eq!(store.delete(reference).await, Err(StoreError::Denied));
        allowed.store(true, SeqCst);
        let original = store.read(reference).await.unwrap();
        store.delete(reference).await.unwrap();
        assert_eq!(original, &b"abc"[..]);
        assert_eq!(store.store(reference).await, Err(StoreError::Unavailable));
        let again = put(store.as_ref(), b"abc").await;
        let duplicate = put(store.as_ref(), b"abc").await;
        assert_ne!(again.reference, *reference);
        assert_ne!(duplicate.reference, again.reference);
    }
    stores.local.close().await;
}

#[tokio::test]
async fn object_idle_boundary_refresh_and_promotion() {
    let clock = Arc::new(AtomicU64::new(0));
    let limits = ObjectLimits {
        temporary_idle_ttl: Duration::from_secs(10),
        ..ObjectLimits::default()
    };
    let stores = Objects::open(object_config(&clock, limits)).await;
    for store in &stores.handles {
        clock.store(0, SeqCst);
        let stale = put(store.as_ref(), b"stale").await.reference;
        let renewed = put(store.as_ref(), b"renewed").await.reference;
        let kept = put(store.as_ref(), b"keep").await.reference;
        clock.store(5, SeqCst);
        store.read(&renewed).await.unwrap();
        let promoted = store.store(&kept).await.unwrap();
        assert_eq!(promoted.retention, ObjectRetention::Stored);
        assert_eq!(store.store(&kept).await.unwrap(), promoted);
        clock.store(9, SeqCst);
        assert!(store.info(&stale).await.is_ok());
        assert_eq!(store.list(0, None).await.unwrap().len(), 3);
        clock.store(10, SeqCst);
        assert_eq!(store.info(&stale).await, Err(StoreError::Unavailable));
        assert_eq!(store.read(&stale).await, Err(StoreError::Unavailable));
        assert_eq!(store.store(&stale).await, Err(StoreError::Unavailable));
        assert_eq!(store.list(0, None).await.unwrap().len(), 2);
        assert_ne!(put(store.as_ref(), b"stale").await.reference, stale);
        clock.store(14, SeqCst);
        assert!(store.info(&renewed).await.is_ok());
        clock.store(15, SeqCst);
        assert_eq!(store.read(&renewed).await, Err(StoreError::Unavailable));
        assert_eq!(store.read(&kept).await.unwrap(), &b"keep"[..]);
    }
    stores.local.close().await;
}

#[tokio::test]
async fn observed_expiry_never_reappears_after_clock_rollback() {
    let clock = Arc::new(AtomicU64::new(0));
    let limits = ObjectLimits {
        temporary_idle_ttl: Duration::from_secs(10),
        ..ObjectLimits::default()
    };
    let stores = Objects::open(object_config(&clock, limits)).await;
    for store in &stores.handles {
        // Give each operation its own object, so a later list cannot mask a missed retirement.
        clock.store(0, SeqCst);
        let read = put(store.as_ref(), b"read").await.reference;
        let info = put(store.as_ref(), b"info").await.reference;
        let store_ref = put(store.as_ref(), b"store").await.reference;
        let delete = put(store.as_ref(), b"delete").await.reference;
        let list = put(store.as_ref(), b"list").await.reference;
        for operation in [
            ObjectOperation::Read(&read),
            ObjectOperation::Info(&info),
            ObjectOperation::Store(&store_ref),
            ObjectOperation::Delete(&delete),
            ObjectOperation::List,
        ] {
            clock.store(10, SeqCst);
            let reference = match operation {
                ObjectOperation::Read(reference) => {
                    assert_eq!(store.read(reference).await, Err(StoreError::Unavailable));
                    reference
                }
                ObjectOperation::Info(reference) => {
                    assert_eq!(store.info(reference).await, Err(StoreError::Unavailable));
                    reference
                }
                ObjectOperation::Store(reference) => {
                    assert_eq!(store.store(reference).await, Err(StoreError::Unavailable));
                    reference
                }
                ObjectOperation::Delete(reference) => {
                    assert_eq!(store.delete(reference).await, Err(StoreError::Unavailable));
                    reference
                }
                ObjectOperation::List => {
                    assert_eq!(store.list(0, None).await, Ok(Vec::new()));
                    &list
                }
                _ => unreachable!(),
            };
            clock.store(9, SeqCst);
            assert_eq!(store.store(reference).await, Err(StoreError::Unavailable));
        }
    }
    stores.local.close().await;
}

#[tokio::test]
async fn denied_operations_do_not_retire_unobserved_expiry() {
    let clock = Arc::new(AtomicU64::new(0));
    let allowed = Arc::new(AtomicBool::new(true));
    let limits = ObjectLimits {
        temporary_idle_ttl: Duration::from_secs(10),
        ..ObjectLimits::default()
    };
    let mut config = object_config(&clock, limits);
    let allow = allowed.clone();
    config.authorize =
        Arc::new(move |_, _, action| matches!(action, ObjectOperation::List) || allow.load(SeqCst));
    let stores = Objects::open(config).await;
    for store in &stores.handles {
        clock.store(0, SeqCst);
        let entry = put(store.as_ref(), b"private").await;
        allowed.store(false, SeqCst);
        clock.store(10, SeqCst);
        assert_eq!(store.info(&entry.reference).await, Err(StoreError::Denied));
        assert_eq!(store.list(0, None).await, Ok(Vec::new())); // denied at ListItem
        clock.store(9, SeqCst);
        allowed.store(true, SeqCst);
        assert_eq!(store.info(&entry.reference).await, Ok(entry));
    }
    stores.local.close().await;
}

#[tokio::test]
async fn object_count_byte_and_combined_eviction_respect_lru() {
    let clock = Arc::new(AtomicU64::new(0));
    for (entries, bytes, incoming, survivors) in [
        (3, 100, &b"abc"[..], 2),
        (100, 6, &b"ab"[..], 2),
        (3, 6, &b"abcde"[..], 0),
    ] {
        let limits = ObjectLimits {
            max_temporary_entries: entries,
            max_temporary_bytes: bytes,
            ..ObjectLimits::default()
        };
        let stores = Objects::open(object_config(&clock, limits)).await;
        for store in &stores.handles {
            let kept = put(store.as_ref(), b"k").await.reference;
            store.store(&kept).await.unwrap();
            let oldest = put(store.as_ref(), b"aa").await.reference;
            let touched = put(store.as_ref(), b"bb").await.reference;
            let newest = put(store.as_ref(), b"cc").await.reference;
            let owned = store.read(&touched).await.unwrap();
            store.info(&oldest).await.unwrap();
            store.list(0, None).await.unwrap();
            let before = store.list(0, None).await.unwrap();
            assert_eq!(
                store
                    .put(
                        Bytes::from(vec![0; usize::try_from(bytes + 1).unwrap()]),
                        "binary",
                        None
                    )
                    .await,
                Err(StoreError::Quota)
            );
            assert_eq!(store.list(0, None).await.unwrap(), before);
            let admitted = put(store.as_ref(), incoming).await;
            let live = store.list(0, None).await.unwrap();
            assert_eq!(live.len(), survivors + 2); // the stored value and the new admission
            assert_eq!(store.read(&oldest).await, Err(StoreError::Unavailable));
            assert_eq!(store.read(&kept).await.unwrap(), &b"k"[..]);
            assert_eq!(owned, &b"bb"[..]);
            assert_eq!(live.last(), Some(&admitted));
            assert_eq!(store.info(&touched).await.is_ok(), survivors == 2);
            assert_eq!(store.info(&newest).await.is_ok(), survivors == 2);
        }
        stores.local.close().await;
    }
}

#[tokio::test]
async fn object_pagination_filters_before_skipping() {
    let clock = Arc::new(AtomicU64::new(0));
    let hidden = Arc::new(Mutex::new(None::<ObjectRef>));
    let mut config = object_config(&clock, ObjectLimits::default());
    let hidden_for_check = hidden.clone();
    config.authorize = Arc::new(move |_, _, action| match action {
        ObjectOperation::ListItem(reference) => {
            hidden_for_check.lock().unwrap().as_ref() != Some(reference)
        }
        _ => true,
    });
    let stores = Objects::open(config).await;
    for store in &stores.handles {
        let mut issued = Vec::new();
        for _ in 0..105 {
            issued.push(put(store.as_ref(), b"").await);
        }
        *hidden.lock().unwrap() = Some(issued[0].reference.clone());
        assert_eq!(store.list(0, None).await.unwrap(), issued[1..51]);
        assert_eq!(store.list(2, Some(100)).await.unwrap(), issued[3..103]);
        assert_eq!(store.list(104, None).await, Ok(Vec::new()));
        assert_eq!(store.list(usize::MAX, None).await, Ok(Vec::new()));
        assert_eq!(store.list(0, Some(0)).await, Err(StoreError::InvalidLimit));
        assert_eq!(
            store.list(0, Some(101)).await,
            Err(StoreError::InvalidLimit)
        );
    }
    stores.local.close().await;
}

#[tokio::test]
async fn object_bounds_and_impossible_admission_leave_prior_set_untouched() {
    let clock = Arc::new(AtomicU64::new(0));
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    for bound in [0, MAX_OBJECT_BYTES + 1] {
        let limits = ObjectLimits {
            max_object_bytes: bound,
            ..ObjectLimits::default()
        };
        let config = object_config(&clock, limits);
        assert_eq!(
            InMemoryObjectStore::new(config.clone()).err(),
            Some(StoreError::InvalidLimit)
        );
        assert_eq!(
            LocalDirObjectStore::open(&path, config).await.err(),
            Some(StoreError::InvalidLimit)
        );
    }
    let limits = ObjectLimits {
        max_object_bytes: MAX_OBJECT_BYTES,
        ..ObjectLimits::default()
    };
    let at_ceiling = Objects::open(object_config(&clock, limits)).await;
    at_ceiling.local.close().await;
    let defaults = ObjectLimits::default();
    assert_eq!(defaults.max_object_bytes, 100 * 1024 * 1024);
    let limits = ObjectLimits {
        temporary_idle_ttl: Duration::from_secs(1),
        ..defaults
    };
    let stores = Objects::open(object_config(&clock, limits)).await;
    let oversized = Bytes::from(vec![
        0;
        usize::try_from(DEFAULT_MAX_OBJECT_BYTES + 1).unwrap()
    ]);
    for store in &stores.handles {
        clock.store(0, SeqCst);
        let prior = put(store.as_ref(), b"old").await;
        clock.store(1, SeqCst);
        assert_eq!(
            store.put(oversized.clone(), "binary", None).await,
            Err(StoreError::Quota)
        );
        clock.store(0, SeqCst);
        assert_eq!(store.list(0, None).await.unwrap(), [prior]);
    }
    stores.local.close().await;
}
