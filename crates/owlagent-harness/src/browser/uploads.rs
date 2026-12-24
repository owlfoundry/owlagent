use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::BrowserError;

/// Host checks exact browser-host paths and the receiving page's origin. The
/// Host does not resolve these inputs through an Environment filesystem.
pub trait BrowserHostFileAccess: Send + Sync + 'static {
    fn allows(&self, origin: &str, paths: &[String]) -> bool;
}

/// Verified bytes and immutable object metadata, without Store dependencies.
pub struct UploadObject {
    pub id: String,
    pub bytes: Bytes,
    pub size: u64,
    pub sha256: [u8; 32],
}

impl UploadObject {
    /// # Errors
    /// The staged bytes do not match the authorized digest or size.
    pub fn validate(&self) -> Result<(), BrowserError> {
        if u64::try_from(self.bytes.len()).ok() != Some(self.size)
            || Sha256::digest(&self.bytes)[..] != self.sha256
        {
            return Err(BrowserError::refused("browser_upload_digest_mismatch"));
        }
        Ok(())
    }
}

/// Host staging checks private quota and stages all files atomically with a
/// bounded TTL. The adapter owns partial cleanup and idempotent release.
pub trait StagingAdapter: Send + Sync + 'static {
    fn allows(&self, origin: &str, objects: &[String]) -> bool;
    fn stage(
        &self,
        objects: Vec<UploadObject>,
    ) -> BoxFuture<'_, Result<StagedUpload, BrowserError>>;
}

pub struct StagedUpload {
    pub lease_id: String,
    pub browser_host_paths: Vec<String>,
    pub expires: Instant,
    /// Synchronous Host fence for the exact staged payload and export grant.
    pub current: Arc<dyn Fn() -> bool + Send + Sync>,
    pub release: Arc<dyn Fn() -> BoxFuture<'static, Result<(), BrowserError>> + Send + Sync>,
}

#[derive(Clone)]
pub enum BrowserFilePolicy {
    BrowserHostPaths(Option<Arc<dyn BrowserHostFileAccess>>),
    StagedObjects(Arc<dyn StagingAdapter>),
}

impl Default for BrowserFilePolicy {
    fn default() -> Self {
        Self::BrowserHostPaths(None)
    }
}

pub(super) fn absolute_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    !path.contains('\0')
        && !path.starts_with("//")
        && (path.starts_with('/')
            || matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic()))
}

#[derive(Default)]
pub(super) struct UploadLeases {
    leases: Mutex<BTreeMap<Uuid, Arc<Lease>>>,
    shutdown: CancellationToken,
}

impl Drop for UploadLeases {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

struct Lease {
    staged: StagedUpload,
    releasing: tokio::sync::Mutex<()>,
    revoked: CancellationToken,
    released: CancellationToken,
}

impl UploadLeases {
    pub fn retain(self: &Arc<Self>, staged: StagedUpload) -> Uuid {
        let id = Uuid::new_v4();
        let expires = staged
            .expires
            .min(Instant::now() + Duration::from_secs(3600));
        let revoked = CancellationToken::new();
        let released = self.shutdown.child_token();
        self.leases.lock().expect("upload leases lock").insert(
            id,
            Arc::new(Lease {
                staged,
                releasing: tokio::sync::Mutex::new(()),
                revoked: revoked.clone(),
                released: released.clone(),
            }),
        );
        let owner = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = released.cancelled() => return,
                () = revoked.cancelled() => (),
                () = tokio::time::sleep_until(expires) => (),
            }
            loop {
                let Some(leases) = owner.upgrade() else { break };
                if leases.release(id).await.is_ok() {
                    break;
                }
                drop(leases);
                tokio::select! {
                    biased;
                    () = released.cancelled() => break,
                    () = tokio::time::sleep(Duration::from_secs(30)) => (),
                }
            }
        });
        id
    }

    pub fn commit(
        &self,
        id: Uuid,
        write: impl FnOnce() -> Result<(), BrowserError>,
    ) -> Result<(), BrowserError> {
        let leases = self.leases.lock().expect("upload leases lock");
        let allowed = leases.get(&id).is_some_and(|lease| {
            !lease.revoked.is_cancelled()
                && lease.staged.expires > Instant::now()
                && (lease.staged.current)()
        });
        if allowed {
            write()
        } else {
            Err(BrowserError::refused("browser_upload_denied"))
        }
    }

    pub async fn release(&self, id: Uuid) -> Result<(), BrowserError> {
        let lease = {
            let leases = self.leases.lock().expect("upload leases lock");
            leases.get(&id).cloned().inspect(|lease| {
                lease.revoked.cancel();
            })
        };
        let Some(lease) = lease else {
            return Ok(());
        };
        let _release = lease.releasing.lock().await;
        if !self
            .leases
            .lock()
            .expect("upload leases lock")
            .contains_key(&id)
        {
            return Ok(());
        }
        tokio::time::timeout(super::COMMAND_TIMEOUT, (lease.staged.release)())
            .await
            .map_err(|_| BrowserError::refused("browser_upload_cleanup_incomplete"))??;
        self.leases.lock().expect("upload leases lock").remove(&id);
        lease.released.cancel();
        Ok(())
    }

    pub async fn release_by_host_id(&self, host_id: &str) -> Result<(), BrowserError> {
        let ids: Vec<_> = self
            .leases
            .lock()
            .expect("upload leases lock")
            .iter()
            .filter(|(_, lease)| lease.staged.lease_id == host_id)
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            self.release(id).await?;
        }
        Ok(())
    }

    pub async fn release_all(&self) -> Result<(), BrowserError> {
        let ids: Vec<_> = self
            .leases
            .lock()
            .expect("upload leases lock")
            .keys()
            .copied()
            .collect();
        let mut result = Ok(());
        for id in ids {
            if let Err(error) = self.release(id).await {
                result = Err(error);
            }
        }
        result
    }
}
