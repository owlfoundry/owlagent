use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use owlagent_core::{BlobIntegrity, BlobRef, ObjectRef};
use owlagent_storage::{
    StoreError,
    object::{ObjectLimits, ObjectRetention, ObjectStore, ObjectStoreConfig},
    reference::{LocalDirObjectStore, LocalDirStateBlobStore},
    state::{PinId, StateBlobStore, StateStoreConfig},
};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn namespace(root: &Path, kind: &str, binding: &str) -> PathBuf {
    root.join(kind)
        .join(hex::encode(Sha256::digest(binding.as_bytes())))
}

fn state_config() -> StateStoreConfig {
    StateStoreConfig {
        scope: "private/state".into(),
        authorize: Arc::new(|_, _| true),
    }
}

fn object_config(clock: &Arc<AtomicU64>) -> ObjectStoreConfig {
    let clock = clock.clone();
    ObjectStoreConfig {
        scope: "tenant/a".into(),
        catalog_id: "catalog/a".into(),
        authorize: Arc::new(|_, _, _| true),
        clock: Arc::new(move || SystemTime::UNIX_EPOCH + Duration::from_secs(clock.load(SeqCst))),
        limits: ObjectLimits {
            temporary_idle_ttl: Duration::from_secs(10),
            ..ObjectLimits::default()
        },
    }
}

#[tokio::test]
async fn state_owner_and_pins_persist_across_reopen() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let config = state_config();
    let a = PinId::new("cut a");
    let b = PinId::new("cut b");
    let store = LocalDirStateBlobStore::open(&path, config.clone())
        .await
        .unwrap();
    assert_eq!(
        LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .err(),
        Some(StoreError::Busy)
    );
    let reference = store
        .put(&a, Bytes::from_static(b"protected"))
        .await
        .unwrap();
    store
        .pin(&b, std::slice::from_ref(&reference))
        .await
        .unwrap();
    store.release_pin(&a).await.unwrap();
    store.close().await;
    store.close().await;
    assert_eq!(store.load(&reference).await, Err(StoreError::Unavailable));
    let store = LocalDirStateBlobStore::open(&path, config.clone())
        .await
        .unwrap();
    assert_eq!(store.sweep_unreferenced().await, Ok(0));
    assert_eq!(store.load(&reference).await.unwrap(), &b"protected"[..]);
    assert_eq!(
        store.pin(&a, std::slice::from_ref(&reference)).await,
        Err(StoreError::InvalidRef)
    );
    let mut other_scope = config;
    other_scope.scope = "different/state".into();
    let other = LocalDirStateBlobStore::open(&path, other_scope)
        .await
        .unwrap();
    assert_eq!(other.load(&reference).await, Err(StoreError::InvalidRef));
    other.close().await;
    store.release_pin(&b).await.unwrap();
    assert_eq!(store.sweep_unreferenced().await, Ok(1));
    store.close().await;
}

#[tokio::test]
async fn object_issuance_lru_and_promotion_persist_across_reopen() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let config = object_config(&clock);
    let store = LocalDirObjectStore::open(&path, config.clone())
        .await
        .unwrap();
    assert_eq!(
        LocalDirObjectStore::open(&path, config.clone()).await.err(),
        Some(StoreError::Busy)
    );
    let a = store
        .put(Bytes::from_static(b"same"), "binary", None)
        .await
        .unwrap()
        .reference;
    let b = store
        .put(Bytes::from_static(b"same"), "binary", None)
        .await
        .unwrap()
        .reference;
    let c = store
        .put(Bytes::from_static(b"same"), "binary", None)
        .await
        .unwrap()
        .reference;
    store.store(&a).await.unwrap();
    store.delete(&b).await.unwrap();
    clock.store(6, SeqCst);
    store.read(&c).await.unwrap();
    store.close().await;
    let mut wrong_scope = config.clone();
    wrong_scope.scope = "tenant/b".into();
    assert_eq!(
        LocalDirObjectStore::open(&path, wrong_scope).await.err(),
        Some(StoreError::Denied)
    );
    let store = LocalDirObjectStore::open(&path, config).await.unwrap();
    clock.store(10, SeqCst);
    assert_eq!(
        store.info(&a).await.unwrap().retention,
        ObjectRetention::Stored
    );
    assert_eq!(store.info(&b).await, Err(StoreError::Unavailable));
    assert!(store.info(&c).await.is_ok());
    clock.store(16, SeqCst);
    assert_eq!(store.info(&c).await, Err(StoreError::Unavailable));
    let new = store
        .put(Bytes::from_static(b"same"), "binary", None)
        .await
        .unwrap()
        .reference;
    assert!(new.object_id.ends_with("0000000000000004"));
    assert!(![a, b, c].contains(&new));
    store.close().await;
}

#[tokio::test]
async fn directory_observed_expiry_remains_retired_when_reopened_with_longer_ttl() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let mut config = object_config(&clock);
    let store = LocalDirObjectStore::open(&path, config.clone())
        .await
        .unwrap();
    let entry = store
        .put(Bytes::from_static(b"abc"), "binary", None)
        .await
        .unwrap();
    let payload = namespace(&path, "objects", &config.catalog_id)
        .join("payloads")
        .join(&entry.reference.object_id);
    assert!(payload.is_file());
    clock.store(10, SeqCst);
    assert_eq!(
        store.store(&entry.reference).await,
        Err(StoreError::Unavailable)
    );
    assert!(!payload.exists());
    store.close().await;
    config.limits.temporary_idle_ttl = Duration::from_secs(20);
    let reopened = LocalDirObjectStore::open(&path, config).await.unwrap();
    assert_eq!(
        reopened.info(&entry.reference).await,
        Err(StoreError::Unavailable)
    );
    assert_eq!(
        reopened.store(&entry.reference).await,
        Err(StoreError::Unavailable)
    );
    reopened.close().await;
}

#[tokio::test]
async fn directory_reads_reject_missing_truncated_and_same_length_corrupt_payloads() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let state_config = state_config();
    let object_config = object_config(&Arc::new(AtomicU64::new(0)));
    let states = LocalDirStateBlobStore::open(&path, state_config.clone())
        .await
        .unwrap();
    let objects = LocalDirObjectStore::open(&path, object_config.clone())
        .await
        .unwrap();
    let blob = states
        .put(&PinId::new("cut"), Bytes::from_static(b"abc"))
        .await
        .unwrap();
    let object = objects
        .put(Bytes::from_static(b"abc"), "binary", None)
        .await
        .unwrap()
        .reference;
    states.close().await;
    objects.close().await;
    let BlobIntegrity::Sha256(sha256) = &blob.integrity;
    let blob_path = namespace(&path, "state", &state_config.scope)
        .join("payloads")
        .join(sha256);
    let object_path = namespace(&path, "objects", &object_config.catalog_id)
        .join("payloads")
        .join(&object.object_id);
    for (invalid, outcome) in [
        (Some(&b"xyz"[..]), StoreError::Integrity),
        (Some(&b"ab"[..]), StoreError::Integrity),
        (Some(&b"abcd"[..]), StoreError::Integrity),
        (None, StoreError::Unavailable),
    ] {
        for payload in [&blob_path, &object_path] {
            if let Some(bytes) = invalid {
                fs::write(payload, bytes).unwrap();
            } else {
                fs::remove_file(payload).unwrap();
            }
        }
        let states = LocalDirStateBlobStore::open(&path, state_config.clone())
            .await
            .unwrap();
        let objects = LocalDirObjectStore::open(&path, object_config.clone())
            .await
            .unwrap();
        assert_eq!(states.load(&blob).await, Err(outcome));
        assert_eq!(objects.read(&object).await, Err(outcome));
        assert_eq!(objects.store(&object).await, Err(outcome));
        assert_eq!(
            objects.info(&object).await.unwrap().retention,
            ObjectRetention::Temporary
        );
        states.close().await;
        objects.close().await;
    }
}

#[tokio::test]
async fn directory_invalid_manifest_cannot_reinitialize_issuance() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let config = object_config(&Arc::new(AtomicU64::new(0)));
    let store = LocalDirObjectStore::open(&path, config.clone())
        .await
        .unwrap();
    store.put(Bytes::new(), "binary", None).await.unwrap();
    store.close().await;
    let manifest = namespace(&path, "objects", &config.catalog_id).join("manifest.json");
    let original = fs::read_to_string(&manifest).unwrap();
    for corrupt in [
        "invalid json".to_owned(),
        original.replace("\"issued\":1", "\"issued\":0"),
        original.replace("\"issued\":1", "\"issued\":9"),
    ] {
        fs::write(&manifest, corrupt).unwrap();
        assert_eq!(
            LocalDirObjectStore::open(&path, config.clone()).await.err(),
            Some(StoreError::Integrity)
        );
    }
    fs::remove_file(&manifest).unwrap();
    assert_eq!(
        LocalDirObjectStore::open(&path, config).await.err(),
        Some(StoreError::Integrity)
    );
}

#[tokio::test]
async fn directory_reference_traversal_cannot_touch_sentinel() {
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let sentinel = path.join("sentinel");
    fs::write(&sentinel, b"untouched").unwrap();
    let config = object_config(&Arc::new(AtomicU64::new(0)));
    let catalog = LocalDirObjectStore::open(&path, config.clone())
        .await
        .unwrap();
    let reference = ObjectRef {
        catalog_id: config.catalog_id,
        object_id: "obj_../../../../sentinel".into(),
    };
    assert_eq!(catalog.read(&reference).await, Err(StoreError::InvalidRef));
    assert_eq!(
        catalog.delete(&reference).await,
        Err(StoreError::InvalidRef)
    );
    catalog.close().await;
    let state = LocalDirStateBlobStore::open(&path, state_config())
        .await
        .unwrap();
    let pin = PinId::new("some cut");
    let blob = state.put(&pin, Bytes::from_static(b"data")).await.unwrap();
    let forged = BlobRef {
        locator: format!("{}/../../../../sentinel", blob.locator),
        ..blob
    };
    assert_eq!(state.load(&forged).await, Err(StoreError::InvalidRef));
    assert_eq!(
        state.pin(&pin, &[forged]).await,
        Err(StoreError::InvalidRef)
    );
    state.close().await;
    assert_eq!(fs::read(&sentinel).unwrap(), b"untouched");
}

#[tokio::test]
async fn directory_rejects_parent_segments_before_normalizing_the_root() {
    use std::{ffi::OsString, path::MAIN_SEPARATOR_STR};

    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let slash = OsString::from("missing/../other");
    #[cfg(not(windows))]
    let suffixes = [slash];
    #[cfg(windows)]
    let suffixes = {
        use std::os::windows::ffi::OsStringExt;

        let mut non_unicode = OsString::from_wide(&[0xD800]);
        non_unicode.push("/../other");
        [slash, OsString::from(r"missing\..\other"), non_unicode]
    };
    for suffix in suffixes {
        // Path::join can remove `..` before the store sees a Windows verbatim root.
        let mut supplied = path.as_os_str().to_owned();
        supplied.push(MAIN_SEPARATOR_STR);
        supplied.push(suffix);
        assert_eq!(
            LocalDirStateBlobStore::open(PathBuf::from(supplied), state_config())
                .await
                .err(),
            Some(StoreError::InvalidRef)
        );
    }
    assert_eq!(fs::read_dir(path).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn directory_rejects_links_and_non_regular_managed_paths() {
    use std::os::unix::fs::symlink;

    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let outside = path.join("sentinel");
    fs::create_dir(&outside).unwrap();
    let config = state_config();
    let fake_root = path.join("root-link");
    symlink(&outside, &fake_root).unwrap();
    assert_eq!(
        LocalDirStateBlobStore::open(&fake_root, config.clone())
            .await
            .err(),
        Some(StoreError::Integrity)
    );
    let intermediate = path.join("state");
    symlink(&outside, &intermediate).unwrap();
    assert_eq!(
        LocalDirStateBlobStore::open(&path, config.clone())
            .await
            .err(),
        Some(StoreError::Integrity)
    );
    fs::remove_file(&intermediate).unwrap();
    let store = LocalDirStateBlobStore::open(&path, config.clone())
        .await
        .unwrap();
    let blob = store
        .put(&PinId::new("cut"), Bytes::from_static(b"abc"))
        .await
        .unwrap();
    store.close().await;
    let base = namespace(&path, "state", &config.scope);
    let sentinel = outside.join("payload");
    fs::write(&sentinel, b"abc").unwrap();
    let BlobIntegrity::Sha256(sha256) = &blob.integrity;
    for managed in [
        base.join(".owner"),
        base.join("pins.wal"),
        base.join("manifest.json"),
        base.join("payloads"),
        base.join("payloads").join(sha256),
    ] {
        let saved = managed.with_extension("original");
        fs::rename(&managed, &saved).unwrap();
        symlink(&sentinel, &managed).unwrap();
        assert_eq!(
            LocalDirStateBlobStore::open(&path, config.clone())
                .await
                .err(),
            Some(StoreError::Integrity)
        );
        fs::remove_file(&managed).unwrap();
        fs::create_dir(&managed).unwrap();
        if managed != base.join("payloads") {
            assert_eq!(
                LocalDirStateBlobStore::open(&path, config.clone())
                    .await
                    .err(),
                Some(StoreError::Integrity)
            );
        }
        fs::remove_dir(&managed).unwrap();
        fs::rename(&saved, &managed).unwrap();
    }
    assert_eq!(fs::read(sentinel).unwrap(), b"abc");
    LocalDirStateBlobStore::open(&path, config)
        .await
        .unwrap()
        .close()
        .await;
}

#[cfg(windows)]
#[tokio::test]
async fn directory_rejects_windows_junction_in_managed_path() {
    use std::{os::windows::fs::MetadataExt, process::Command};

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    let root = TempDir::new().unwrap();
    let path = root.path().canonicalize().unwrap();
    let outside = path.join("outside");
    fs::create_dir(&outside).unwrap();
    let sentinel = outside.join("sentinel");
    fs::write(&sentinel, b"untouched").unwrap();
    let output = Command::new("cmd.exe")
        .args(["/D", "/C", "mklink", "/J", "state", "outside"])
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(output.status.success(), "mklink failed: {output:?}");
    let junction = path.join("state");
    let attributes = fs::symlink_metadata(&junction).unwrap().file_attributes();
    assert_ne!(attributes & FILE_ATTRIBUTE_REPARSE_POINT, 0);
    assert_eq!(
        LocalDirStateBlobStore::open(&path, state_config())
            .await
            .err(),
        Some(StoreError::Integrity)
    );
    fs::remove_dir(junction).unwrap();
    assert_eq!(fs::read(sentinel).unwrap(), b"untouched");
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
}
