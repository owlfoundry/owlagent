use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    BrowserError,
    catalog::DispatchScope,
    cdp::Admission,
    tools::{Current, bounded},
};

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

fn absolute_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    !path.contains('\0')
        && !path.starts_with("//")
        && (path.starts_with('/')
            || matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic()))
}

pub(super) fn host_paths(
    policy: &BrowserFilePolicy,
    args: &Value,
    origin: &str,
) -> Result<(Arc<dyn BrowserHostFileAccess>, Vec<String>), BrowserError> {
    let BrowserFilePolicy::BrowserHostPaths(Some(access)) = policy else {
        return Err(BrowserError::refused("browser_upload_source_invalid"));
    };
    let paths = args["paths"]
        .as_array()
        .ok_or_else(|| BrowserError::refused("browser_upload_source_invalid"))?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if origin.is_empty()
        || origin == "null"
        || paths.iter().any(|path| !absolute_path(path))
        || !access.allows(origin, &paths)
    {
        return Err(BrowserError::refused("browser_upload_denied"));
    }
    Ok((access.clone(), paths))
}

pub(crate) type Load =
    Box<dyn FnOnce(Current) -> BoxFuture<'static, Result<Vec<UploadObject>, BrowserError>> + Send>;
pub(crate) type PlanObjects = dyn Fn(Vec<String>, String) -> BoxFuture<'static, Result<PreparedObjects, BrowserError>>
    + Send
    + Sync;

pub(crate) struct PreparedObjects {
    pub evidence: Value,
    pub current: Current,
    pub load: Load,
}

pub(super) struct UploadPlan {
    adapter: Arc<dyn StagingAdapter>,
    objects: Vec<String>,
    prepared: PreparedObjects,
}

pub(super) async fn prepare_upload(
    call: &DispatchScope,
    policy: &BrowserFilePolicy,
    args: &Value,
    origin: &str,
    plan_objects: Option<&PlanObjects>,
    target: &mut Value,
) -> Result<Option<UploadPlan>, BrowserError> {
    let Some(objects) = args["objects"].as_array() else {
        host_paths(policy, args, origin)?;
        return Ok(None);
    };
    let BrowserFilePolicy::StagedObjects(adapter) = policy else {
        return Err(BrowserError::refused("browser_upload_source_invalid"));
    };
    let objects = objects
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let planner = plan_objects
        .filter(|_| !origin.is_empty() && origin != "null" && adapter.allows(origin, &objects))
        .ok_or_else(|| BrowserError::refused("browser_upload_denied"))?;
    let mut prepared = bounded(call, planner(objects.clone(), origin.to_owned())).await??;
    target["objects"] = prepared.evidence.take();
    Ok(Some(UploadPlan {
        adapter: adapter.clone(),
        objects,
        prepared,
    }))
}

impl UploadPlan {
    pub(super) async fn stage(
        self,
        call: &DispatchScope,
        origin: String,
        target_current: Current,
    ) -> Result<Staged, BrowserError> {
        let Self {
            adapter,
            objects,
            prepared,
        } = self;
        let objects: Arc<[String]> = objects.into();
        let PreparedObjects { current, load, .. } = prepared;
        let check: Current = Arc::new({
            let (adapter, objects, current) = (adapter.clone(), objects.clone(), current.clone());
            move || target_current() && current() && adapter.allows(&origin, &objects)
        });
        let denied = || BrowserError::refused("browser_upload_denied");
        if !check() {
            return Err(denied());
        }
        let bytes = bounded(call, load(check.clone())).await??;
        bytes.iter().try_for_each(UploadObject::validate)?;
        let count = bytes.len();
        let leases = call.scope.uploads.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Transfer cleanup to the scope even if staging outlives the caller.
        tokio::spawn(async move {
            if !check() {
                let _ = tx.send(Err(denied()));
                return;
            }
            let result = adapter.stage(bytes).await.map(|staged| {
                let paths = staged.browser_host_paths.clone();
                let id = leases.retain(staged);
                Staged {
                    id,
                    paths,
                    current,
                    adapter,
                    objects,
                    leases,
                    possibly_sent: Arc::default(),
                }
            });
            let _ = tx.send(result);
        });
        let staged = bounded(call, rx)
            .await?
            .map_err(|_| BrowserError::refused("browser_staging_unavailable"))??;
        if staged.paths.len() != count || staged.paths.iter().any(|path| !absolute_path(path)) {
            return Err(BrowserError::refused("browser_staging_invalid"));
        }
        Ok(staged)
    }
}

pub(super) struct Staged {
    id: Uuid,
    paths: Vec<String>,
    current: Current,
    adapter: Arc<dyn StagingAdapter>,
    objects: Arc<[String]>,
    leases: Arc<UploadLeases>,
    possibly_sent: Arc<AtomicBool>,
}

impl Staged {
    pub(super) fn paths(&self) -> &[String] {
        &self.paths
    }

    pub(super) fn admit(&self, origin: String) -> Admission {
        let Self {
            id,
            current,
            adapter,
            objects,
            leases,
            possibly_sent,
            ..
        } = self;
        let id = *id;
        let (current, adapter, objects, leases, sent) = (
            current.clone(),
            adapter.clone(),
            objects.clone(),
            leases.clone(),
            possibly_sent.clone(),
        );
        Box::new(move |send| {
            if !current() || !adapter.allows(&origin, &objects) {
                return Err(BrowserError::refused("browser_upload_denied"));
            }
            leases.commit(id, || {
                sent.store(true, Ordering::Release);
                send()
            })
        })
    }

    pub(super) fn not_sent(&self) {
        self.possibly_sent.store(false, Ordering::Release);
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.possibly_sent.load(Ordering::Acquire) {
            let leases = self.leases.clone();
            let id = self.id;
            tokio::spawn(async move {
                let _ = leases.release(id).await;
            });
        }
    }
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
            // The Host retains the underlying lease authority after this bounded effort.
            let mut backoff = Duration::from_secs(1);
            for attempt in 0..6 {
                let Some(leases) = owner.upgrade() else {
                    return;
                };
                if leases.release(id).await.is_ok() {
                    return;
                }
                drop(leases);
                if attempt == 5 {
                    break;
                }
                tokio::select! {
                    biased;
                    () = released.cancelled() => return,
                    () = tokio::time::sleep(backoff) => (),
                }
                backoff *= 2;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn failed_upload_release_retries_with_bounded_exponential_backoff() {
        let leases = Arc::new(UploadLeases::default());
        let (sent, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let start = Instant::now();
        let id = leases.retain(StagedUpload {
            lease_id: "fixture".into(),
            browser_host_paths: vec![],
            expires: start,
            current: Arc::new(|| true),
            release: Arc::new(move || {
                sent.send(Instant::now()).unwrap();
                Box::pin(async { Err(BrowserError::refused("fixture")) })
            }),
        });
        for delay in [0, 1, 3, 7, 15, 31] {
            let attempt = tokio::time::timeout(Duration::from_secs(20), attempts.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!((attempt - start).as_secs(), delay);
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(300), attempts.recv())
                .await
                .is_err()
        );
        assert!(leases.release(id).await.is_err());
        assert!(attempts.try_recv().is_ok());
    }
}
