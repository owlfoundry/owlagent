mod disk;
mod http;

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};

use arc_swap::ArcSwap;
use owlagent_core::{CostCatalog, CostCatalogSource};
use tokio::{
    sync::{Mutex, watch},
    task::spawn_blocking,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{GenAiPricesCatalog, PriceOverlay, VersionedOverlay, bundled, from_json};
use http::{Fetch, Validator};
pub use http::{HttpPriceSource, RefreshError};

pub const DEFAULT_REFRESH_TTL: Duration = Duration::from_secs(3600);
pub const DEFAULT_ERROR_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PriceSourceKind {
    Bundled,
    Disk,
    Remote,
}

/// One immutable calculator and its content-only revision.
#[derive(Debug)]
pub struct PricingSnapshot {
    pub catalog: Arc<GenAiPricesCatalog>,
    pub revision: String,
    pub source_kind: PriceSourceKind,
}

impl PricingSnapshot {
    fn new(catalog: Arc<GenAiPricesCatalog>, source_kind: PriceSourceKind) -> Arc<Self> {
        Arc::new(Self {
            revision: catalog.revision().to_owned(),
            catalog,
            source_kind,
        })
    }
}

#[derive(Clone, Debug)]
struct State {
    snapshot: Arc<PricingSnapshot>,
    validator: Option<Validator>,
    disk_body: Option<Arc<[u8]>>,
    // Monotonic in this process; last successful check is also persisted as wall time.
    checked_at: Option<Instant>,
    retry_after: Option<Instant>,
    attempt: u64,
    last_error: Option<RefreshError>,
}

/// Cloneable read-only access to the current snapshot, without I/O.
#[derive(Clone)]
pub struct PriceHandle(Arc<ArcSwap<State>>);

impl std::fmt::Debug for PriceHandle {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PriceHandle")
            .field("revision", &self.current().revision)
            .finish()
    }
}

impl PriceHandle {
    #[must_use]
    pub fn current(&self) -> Arc<PricingSnapshot> {
        Arc::clone(&self.0.load().snapshot)
    }

    #[must_use]
    pub fn current_catalog(&self) -> Arc<dyn CostCatalog> {
        self.current().catalog.clone()
    }
}

impl CostCatalogSource for PriceHandle {
    fn current_catalog(&self) -> Arc<dyn CostCatalog> {
        self.current_catalog()
    }
}

/// Optional HTTP refresh for an initially offline-capable calculator. No tasks start implicitly.
#[derive(Clone, Debug)]
pub struct PriceCache {
    owner: Arc<Owner>,
    handle: PriceHandle,
}

#[derive(Debug)]
struct Owner {
    source: Arc<HttpPriceSource>,
    ttl: Duration,
    error_backoff: Duration,
    disk: Option<PathBuf>,
    disk_load_error: Option<RefreshError>,
    refresh: Arc<Mutex<()>>,
    freshness: watch::Sender<()>,
}

/// Select the source, freshness policy, optional disk cache and exact Host overrides.
#[derive(Debug)]
pub struct PriceCacheBuilder {
    source: Option<HttpPriceSource>,
    ttl: Duration,
    error_backoff: Duration,
    disk: Option<PathBuf>,
    overlay: PriceOverlay,
}

impl PriceCacheBuilder {
    #[must_use]
    pub fn source(mut self, source: HttpPriceSource) -> Self {
        self.source = Some(source);
        self
    }

    #[must_use]
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    #[must_use]
    pub fn error_backoff(mut self, duration: Duration) -> Self {
        self.error_backoff = duration;
        self
    }

    /// Persist metadata and the original validated body at this file path. The parent must exist.
    #[must_use]
    pub fn disk(mut self, path: PathBuf) -> Self {
        self.disk = Some(path);
        self
    }

    #[must_use]
    pub fn overlay(mut self, overlay: PriceOverlay) -> Self {
        self.overlay = overlay;
        self
    }

    /// Open without HTTP access. A missing or invalid disk cache falls back to the bundle.
    ///
    /// # Errors
    /// Rejects invalid refresh timing or failure to initialize the default HTTP client.
    pub async fn open(self) -> Result<PriceCache, RefreshError> {
        let now = Instant::now();
        if [self.ttl, self.error_backoff]
            .into_iter()
            .any(|limit| limit.is_zero() || now.checked_add(limit).is_none())
        {
            return Err(RefreshError::InvalidTiming);
        }
        let source = Arc::new(self.source.map_or_else(HttpPriceSource::upstream, Ok)?);
        let overlay = VersionedOverlay::new(self.overlay);
        let mut disk_load_error = None;
        let mut state = None;
        if let Some(path) = &self.disk {
            let path = path.clone();
            let source = Arc::clone(&source);
            let overlay = Arc::clone(&overlay);
            match spawn_blocking(move || disk::load(&path, &source, overlay)).await {
                Ok(Ok(loaded)) => state = Some(loaded),
                Ok(Err(error)) => disk_load_error = Some(error),
                Err(_) => disk_load_error = Some(RefreshError::BlockingTask),
            }
        }
        let state = state.unwrap_or_else(|| State {
            snapshot: PricingSnapshot::new(
                bundled().replace_overlay(overlay),
                PriceSourceKind::Bundled,
            ),
            validator: None,
            disk_body: None,
            checked_at: None,
            retry_after: None,
            attempt: 0,
            last_error: None,
        });
        Ok(PriceCache {
            owner: Arc::new(Owner {
                source,
                ttl: self.ttl,
                error_backoff: self.error_backoff,
                disk: self.disk,
                disk_load_error,
                refresh: Arc::new(Mutex::new(())),
                freshness: watch::channel(()).0,
            }),
            handle: PriceHandle(Arc::new(ArcSwap::from_pointee(state))),
        })
    }
}

impl PriceCache {
    /// Use the public raw GitHub v3 feed, one-hour freshness, and one-minute failure backoff.
    #[must_use]
    pub fn builder() -> PriceCacheBuilder {
        PriceCacheBuilder {
            source: None,
            ttl: DEFAULT_REFRESH_TTL,
            error_backoff: DEFAULT_ERROR_BACKOFF,
            disk: None,
            overlay: PriceOverlay::default(),
        }
    }

    #[must_use]
    pub fn current(&self) -> Arc<PricingSnapshot> {
        self.handle.current()
    }

    #[must_use]
    pub fn current_catalog(&self) -> Arc<dyn CostCatalog> {
        self.handle.current_catalog()
    }

    #[must_use]
    pub fn handle(&self) -> PriceHandle {
        self.handle.clone()
    }

    /// Diagnostic for a disk cache that could not be used when opening this instance.
    #[must_use]
    pub fn disk_load_error(&self) -> Option<&RefreshError> {
        self.owner.disk_load_error.as_ref()
    }

    /// Attempt a refresh only after freshness and failure backoff expire.
    ///
    /// # Errors
    /// A failed attempt leaves the last good snapshot and its validator intact.
    pub async fn refresh_if_due(&self) -> Result<Arc<PricingSnapshot>, RefreshError> {
        self.refresh(false).await
    }

    /// Revalidate now, bypassing freshness and failure backoff. Concurrent refreshes coalesce.
    ///
    /// # Errors
    /// A failed attempt leaves the last good snapshot and its validator intact.
    pub async fn force_refresh(&self) -> Result<Arc<PricingSnapshot>, RefreshError> {
        self.refresh(true).await
    }

    /// Try a due refresh, always returning the last good catalog (initially the offline bundle).
    pub async fn catalog_or_fallback(&self) -> Arc<dyn CostCatalog> {
        let _ = self.refresh_if_due().await;
        self.current_catalog()
    }

    /// Publish new Host overrides atomically, without network or disk access.
    #[must_use]
    pub fn set_overlay(&self, overlay: PriceOverlay) -> Arc<PricingSnapshot> {
        let overlay = VersionedOverlay::new(overlay);
        let state = &self.handle.0;
        loop {
            let current = state.load_full();
            if current.snapshot.catalog.overlay.revision == overlay.revision {
                return Arc::clone(&current.snapshot);
            }
            let snapshot = PricingSnapshot::new(
                current
                    .snapshot
                    .catalog
                    .replace_overlay(Arc::clone(&overlay)),
                current.snapshot.source_kind,
            );
            let next = Arc::new(State {
                snapshot: Arc::clone(&snapshot),
                ..(*current).clone()
            });
            if Arc::ptr_eq(&state.compare_and_swap(&current, next), &current) {
                return snapshot;
            }
        }
    }

    /// Run the optional scheduler on the Host's executor until cancelled.
    pub async fn run_until(&self, cancel: CancellationToken) {
        let mut freshness = self.owner.freshness.subscribe();
        loop {
            freshness.borrow_and_update();
            let wake = {
                let state = self.handle.0.load();
                self.next_check(&state)
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                _ = freshness.changed() => continue,
                () = async { if let Some(when) = wake { tokio::time::sleep_until(when).await; } } => (),
            }
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                _ = self.refresh_if_due() => (),
            }
        }
    }

    fn next_check(&self, state: &State) -> Option<Instant> {
        state
            .checked_at
            .and_then(|when| when.checked_add(self.owner.ttl))
            .max(state.retry_after)
    }

    fn fresh(&self, state: &State) -> bool {
        self.next_check(state)
            .is_some_and(|when| Instant::now() < when)
    }

    async fn refresh(&self, force: bool) -> Result<Arc<PricingSnapshot>, RefreshError> {
        let attempt = {
            let state = self.handle.0.load();
            if !force && self.fresh(&state) {
                return Ok(Arc::clone(&state.snapshot));
            }
            state.attempt
        };
        let guard = Arc::clone(&self.owner.refresh).lock_owned().await;
        let previous = self.handle.0.load_full();
        if previous.attempt != attempt {
            return previous
                .last_error
                .clone()
                .map_or_else(|| Ok(Arc::clone(&previous.snapshot)), Err);
        }
        if !force && self.fresh(&previous) {
            return Ok(Arc::clone(&previous.snapshot));
        }
        let fetched = match self.owner.source.fetch(previous.validator.as_ref()).await {
            Ok(fetched) => fetched,
            Err(error) => {
                self.record_error(&error);
                return Err(error);
            }
        };
        let cache = self.clone();
        // Finish a validated disk rename and the in-memory publication under the same writer
        // lease, even if the awaiting caller is dropped while this blocking task runs.
        spawn_blocking(move || {
            let _guard = guard;
            let result = cache.accept(fetched, &previous);
            if let Err(error) = &result {
                cache.record_error(error);
            }
            result
        })
        .await
        .map_err(|_| RefreshError::BlockingTask)?
    }

    fn accept(
        &self,
        fetched: Fetch,
        previous: &State,
    ) -> Result<Arc<PricingSnapshot>, RefreshError> {
        let (loaded, body, validator) = match fetched {
            Fetch::Unchanged => (None, previous.disk_body.clone(), previous.validator.clone()),
            Fetch::Body { bytes, validator } => {
                let loaded = from_json(&bytes)?;
                (
                    Some(loaded),
                    self.owner.disk.as_ref().map(|_| Arc::<[u8]>::from(bytes)),
                    validator,
                )
            }
        };
        let revision = loaded
            .as_ref()
            .map_or(&previous.snapshot.catalog.source_revision, |catalog| {
                &catalog.source_revision
            });
        if let (Some(path), Some(body)) = (&self.owner.disk, &body) {
            disk::save(
                path,
                &self.owner.source,
                body,
                revision,
                validator.as_ref(),
                SystemTime::now(),
            )?;
        }
        let now = Instant::now();
        self.handle.0.rcu(|state| {
            let snapshot = loaded.as_ref().map_or_else(
                || Arc::clone(&state.snapshot),
                |catalog| {
                    PricingSnapshot::new(
                        catalog.replace_overlay(Arc::clone(&state.snapshot.catalog.overlay)),
                        PriceSourceKind::Remote,
                    )
                },
            );
            State {
                snapshot,
                validator: validator.clone(),
                disk_body: body.clone(),
                checked_at: Some(now),
                retry_after: None,
                attempt: state.attempt.wrapping_add(1),
                last_error: None,
            }
        });
        self.owner.freshness.send_replace(());
        Ok(self.current())
    }

    fn record_error(&self, error: &RefreshError) {
        let retry_after = Instant::now().checked_add(self.owner.error_backoff);
        self.handle.0.rcu(|state| State {
            retry_after,
            last_error: Some(error.clone()),
            attempt: state.attempt.wrapping_add(1),
            ..(**state).clone()
        });
        self.owner.freshness.send_replace(());
    }
}

impl CostCatalogSource for PriceCache {
    fn current_catalog(&self) -> Arc<dyn CostCatalog> {
        self.current_catalog()
    }
}

#[cfg(test)]
mod tests;
