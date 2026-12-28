use std::sync::Arc;

use bytes::Bytes;
use owlagent_core::BlobRef;
use serde::{Deserialize, Serialize};

use crate::StoreFuture;

/// Opaque Host-issued publication identity. Issue a fresh value for each cut, and
/// keep the original value while reconciling an uncertain publication outcome.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PinId(String);

impl PinId {
    /// Wraps the exact Host identity, without normalization.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Returns the issued identity for Host-side correlation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Specific use of a private state scope presented to the current Host authorizer.
#[derive(Clone, Copy)]
pub enum StateOperation<'a> {
    Put(&'a PinId),
    Pin(&'a PinId, &'a [BlobRef]),
    Load(&'a BlobRef),
    ReleasePin(&'a PinId),
    SweepUnreferenced,
}

/// A synchronous current-authority check for the named private scope and use.
/// Checks should be quick and must not reenter the same store.
pub type StateAuthorizer = Arc<dyn Fn(&str, StateOperation<'_>) -> bool + Send + Sync>;

/// Host binding for one private state scope.
#[derive(Clone)]
pub struct StateStoreConfig {
    pub scope: String,
    pub authorize: StateAuthorizer,
}

/// Private binary values reachable from Host checkpoints.
///
/// Hold a pin while publishing or retaining a cut. Release it on definite rejection
/// or once the Host has retired the cut. Keep it while an outcome is uncertain.
///
/// ```compile_fail
/// use owlagent_core::ObjectRef;
/// use owlagent_storage::state::StateBlobStore;
/// async fn load_object(store: &dyn StateBlobStore, object: &ObjectRef) {
///     let _ = store.load(object).await;
/// }
/// ```
pub trait StateBlobStore: Send + Sync {
    /// Publishes immutable bytes and attaches their first pin in one transition.
    fn put<'a>(&'a self, pin: &'a PinId, bytes: Bytes) -> StoreFuture<'a, BlobRef>;

    /// Attaches a pin to every distinct reference in one transition, or none on failure.
    fn pin<'a>(&'a self, pin: &'a PinId, refs: &'a [BlobRef]) -> StoreFuture<'a, ()>;

    /// Loads authorized bytes after verifying the exact length and digest.
    fn load<'a>(&'a self, reference: &'a BlobRef) -> StoreFuture<'a, Bytes>;

    /// Retires a pin that the Host will no longer use for publication. Releasing it again
    /// succeeds. A backend may bound its recent-release fence; the Host never reuses an ID.
    fn release_pin<'a>(&'a self, pin: &'a PinId) -> StoreFuture<'a, ()>;

    /// Collects unpinned blobs and returns the number removed from lookup.
    fn sweep_unreferenced(&self) -> StoreFuture<'_, u64>;
}
