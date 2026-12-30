//! Host-owned per-Thread object catalogs and durable native-image publication keys.
use crate::{checkpoint, http::Shared};
use axum::body::Bytes;
use owlagent::{
    BoxFuture,
    core::{ErrorKind, SafeFailure},
    harness::capability::media::{NativeImageKey, NativeImageSaver, NativeImageStatus},
    storage::{
        object::{ObjectLimits, ObjectStore, ObjectStoreConfig, ObjectUri},
        reference::LocalDirObjectStore,
    },
};
use rusqlite::{OptionalExtension, params};
use std::{collections::VecDeque, path::Path, sync::Arc, time::SystemTime};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct ObjectCatalogs(Mutex<VecDeque<(String, Arc<LocalDirObjectStore>)>>);

impl ObjectCatalogs {
    pub async fn get(&self, root: &Path, thread: &str) -> anyhow::Result<Arc<LocalDirObjectStore>> {
        let mut catalogs = self.0.lock().await;
        if let Some(position) = catalogs.iter().position(|(key, _)| key == thread) {
            let (key, store) = catalogs.remove(position).expect("located entry");
            catalogs.push_back((key, store.clone()));
            return Ok(store);
        }
        if catalogs.len() >= 32
            && let Some(index) = catalogs
                .iter()
                .position(|(_, store)| Arc::strong_count(store) == 1)
        {
            let (_, stale) = catalogs.remove(index).expect("located entry");
            stale.close().await;
        }
        let catalog_id = checkpoint::hash(thread.as_bytes());
        let scope = thread.to_owned();
        let store = Arc::new(
            LocalDirObjectStore::open(
                root,
                ObjectStoreConfig {
                    scope: scope.clone(),
                    catalog_id: catalog_id.clone(),
                    authorize: Arc::new(move |caller, catalog, _| {
                        caller == scope && catalog == catalog_id
                    }),
                    clock: Arc::new(SystemTime::now),
                    limits: ObjectLimits::default(),
                },
            )
            .await?,
        );
        catalogs.push_back((thread.into(), store.clone()));
        Ok(store)
    }

    /// Only after permanent Thread deletion, with its cleanup gate held. Admission
    /// is fenced by the deleted Thread row, so new opens cannot race this removal.
    pub async fn remove_deleted(&self, root: &Path, thread: &str) -> anyhow::Result<()> {
        let cached = {
            let mut catalogs = self.0.lock().await;
            if let Some(position) = catalogs.iter().position(|(key, _)| key == thread) {
                anyhow::ensure!(
                    Arc::strong_count(&catalogs[position].1) == 1,
                    "object catalog still in use"
                );
                catalogs.remove(position).map(|(_, store)| store)
            } else {
                None
            }
        };
        if let Some(store) = cached {
            store.close().await;
        }
        LocalDirObjectStore::remove_namespace(root, &checkpoint::hash(thread.as_bytes())).await?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct ImageSaver {
    pub app: Shared,
    pub catalog: Arc<LocalDirObjectStore>,
    pub thread: String,
    pub writer_run: String,
}

impl NativeImageSaver for ImageSaver {
    fn status<'a>(
        &'a self,
        key: &'a NativeImageKey,
    ) -> BoxFuture<'a, Result<NativeImageStatus, SafeFailure>> {
        Box::pin(async move {
            let thread = self.thread.clone();
            let key = key_digest(key)?;
            let reference = self.app.db.read(move |c| {
                Ok(c.query_row("SELECT object_uri FROM native_image_publications WHERE thread_id=?1 AND publication_key=?2", params![thread, key], |row| row.get::<_, Option<String>>(0)).optional()?)
            }).await.map_err(|_| failure())?;
            Ok(match reference {
                Some(Some(uri)) => NativeImageStatus::Confirmed(uri),
                Some(None) => NativeImageStatus::Uncertain,
                None => NativeImageStatus::Missing,
            })
        })
    }

    fn save<'a>(
        &'a self,
        key: &'a NativeImageKey,
        media_type: &'a str,
        bytes: Bytes,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<String, SafeFailure>> {
        Box::pin(async move {
            if cancel.is_cancelled() || checkpoint::hash(&bytes) != key.sha256 {
                return Err(failure());
            }
            let key = key_digest(key)?;
            let media_type = media_type.to_owned();
            let this = self.clone();
            // The Daemon owns the reservation and publication after dispatch. Dropping
            // the Run's waiter cannot turn a pending effect into a missing one.
            self.app
                .tasks
                .spawn(async move { this.publish(key, media_type, bytes, cancel).await })
                .await
                .map_err(|_| failure())?
        })
    }
}

impl ImageSaver {
    async fn publish(
        self,
        key: String,
        media_type: String,
        bytes: Bytes,
        cancel: CancellationToken,
    ) -> Result<String, SafeFailure> {
        let thread = self.thread.clone();
        let run = self.writer_run;
        let claim = key.clone();
        let reservation = self.app.db.write(move |t| {
            if let Some(found) = t.query_row("SELECT object_uri FROM native_image_publications WHERE thread_id=?1 AND publication_key=?2", params![thread, claim], |row| row.get::<_, Option<String>>(0)).optional()? {
                return Ok(Err(found));
            }
            if cancel.is_cancelled() {
                return Ok(Err(None));
            }
            let inserted = t.execute("INSERT INTO native_image_publications(thread_id,publication_key) SELECT thread_id,?2 FROM runs WHERE thread_id=?1 AND run_id=?3 AND ended_at IS NULL", params![thread, claim, run])?;
            Ok(if inserted == 1 { Ok(()) } else { Err(None) })
        }).await.map_err(|_| failure())?;
        if let Err(previous) = reservation {
            return previous.ok_or_else(failure);
        }
        let object = self
            .catalog
            .put(bytes, &media_type, None)
            .await
            .map_err(|_| failure())?;
        let stored = self
            .catalog
            .store(&object.reference)
            .await
            .map_err(|_| failure())?;
        let uri = ObjectUri::from_reference(&stored.reference)
            .map_err(|_| failure())?
            .to_string();
        self.app.db.write(move |t| {
            let changed = t.execute("UPDATE native_image_publications SET object_uri=?1 WHERE thread_id=?2 AND publication_key=?3 AND object_uri IS NULL", params![uri, self.thread, key])?;
            anyhow::ensure!(changed == 1, "native image publication claim disappeared");
            Ok(uri)
        }).await.map_err(|_| failure())
    }
}

fn key_digest(key: &NativeImageKey) -> Result<String, SafeFailure> {
    serde_json::to_vec(key)
        .map(|raw| checkpoint::hash(&raw))
        .map_err(|_| failure())
}

fn failure() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::CapabilityOrLifecycle,
        "native_image_publication_unavailable",
        "The native image publication is unavailable or its outcome is uncertain.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn thread_catalogs_survive_reopen_without_cross_thread_reads() {
        let dir = tempfile::tempdir().unwrap();
        let catalogs = ObjectCatalogs::default();
        let a = catalogs.get(dir.path(), "thread_a").await.unwrap();
        let b = catalogs.get(dir.path(), "thread_b").await.unwrap();
        let info = a
            .put(Bytes::from_static(b"fixture"), "image/png", None)
            .await
            .unwrap();
        a.store(&info.reference).await.unwrap();
        assert!(b.read(&info.reference).await.is_err());
        a.close().await;
        let reopened = ObjectCatalogs::default()
            .get(dir.path(), "thread_a")
            .await
            .unwrap();
        assert_eq!(reopened.read(&info.reference).await.unwrap(), "fixture");
        reopened.close().await;
        b.close().await;
    }
}
