use std::{
    fmt,
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use owlagent_core::ObjectRef;
use serde::{Deserialize, Serialize};

use crate::{StoreError, StoreFuture};

/// Default per-object admission limit (100 MiB).
pub const DEFAULT_MAX_OBJECT_BYTES: u64 = 100 * 1024 * 1024;
/// Largest configurable per-object admission limit (512 MiB).
pub const MAX_OBJECT_BYTES: u64 = 512 * 1024 * 1024;
const URI_PREFIX: &str = "owlagent-object://";

/// Retention class of an immutable catalog entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectRetention {
    Temporary,
    Stored,
}

/// Metadata for one catalog entry, without its payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectInfo {
    pub reference: ObjectRef,
    pub media_type: String,
    pub byte_size: u64,
    pub sha256: String,
    pub name: Option<String>,
    pub retention: ObjectRetention,
}

/// Catalog-free URI for an issued object ID. The Host retains the catalog association
/// separately; parsing this URI does not resolve or authorize an object reference.
/// The token after `obj_` uses ASCII URI-unreserved characters, excluding `..`.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ObjectUri(String);

impl ObjectUri {
    /// Projects the object's ID into the model-facing URI namespace.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidRef`] for an invalid object ID.
    pub fn from_reference(reference: &ObjectRef) -> Result<Self, StoreError> {
        Self::from_id(&reference.object_id)
    }

    fn from_id(id: &str) -> Result<Self, StoreError> {
        let token = id.strip_prefix("obj_").ok_or(StoreError::InvalidRef)?;
        if token.is_empty()
            || token.contains("..")
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        {
            return Err(StoreError::InvalidRef);
        }
        Ok(Self(id.to_owned()))
    }

    /// The exact ID in the URI, without a catalog association.
    #[must_use]
    pub fn object_id(&self) -> &str {
        &self.0
    }
}

impl FromStr for ObjectUri {
    type Err = StoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let id = value
            .strip_prefix(URI_PREFIX)
            .ok_or(StoreError::InvalidRef)?;
        Self::from_id(id)
    }
}

impl Serialize for ObjectUri {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ObjectUri {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for ObjectUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{URI_PREFIX}{}", self.0)
    }
}

/// Specific catalog use presented to the Host authorizer. Listing requires catalog-level
/// `List` permission and checks `ListItem` before exposing or retiring each entry it visits.
#[derive(Clone, Copy, Debug)]
pub enum ObjectOperation<'a> {
    Put,
    Read(&'a ObjectRef),
    Info(&'a ObjectRef),
    Store(&'a ObjectRef),
    List,
    ListItem(&'a ObjectRef),
    Delete(&'a ObjectRef),
}

/// A synchronous current-authority check for the Host scope, catalog and specific use.
/// Checks should be quick and must not reenter the same store.
pub type ObjectAuthorizer = Arc<dyn Fn(&str, &str, ObjectOperation<'_>) -> bool + Send + Sync>;

/// Admission and eviction limits. A zero entry quota disables temporary admission;
/// the byte quota applies to the sum of temporary payload lengths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObjectLimits {
    pub max_temporary_entries: usize,
    pub max_temporary_bytes: u64,
    pub temporary_idle_ttl: Duration,
    pub max_object_bytes: u64,
}

impl Default for ObjectLimits {
    fn default() -> Self {
        Self {
            max_temporary_entries: 128,
            max_temporary_bytes: MAX_OBJECT_BYTES,
            temporary_idle_ttl: Duration::from_mins(30),
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
        }
    }
}

/// Host binding for a single catalog. Use `SystemTime::now` for the ordinary clock.
#[derive(Clone)]
pub struct ObjectStoreConfig {
    pub scope: String,
    pub catalog_id: String,
    pub authorize: ObjectAuthorizer,
    pub clock: Arc<dyn Fn() -> SystemTime + Send + Sync>,
    pub limits: ObjectLimits,
}

/// Immutable, scoped Agent object catalog. An authorized observation of expiry
/// retires the entry permanently; a later clock or TTL change cannot restore it.
///
/// ```compile_fail
/// use owlagent_core::BlobRef;
/// use owlagent_storage::object::ObjectStore;
/// async fn read_blob(store: &dyn ObjectStore, blob: &BlobRef) {
///     let _ = store.read(blob).await;
/// }
/// ```
pub trait ObjectStore: Send + Sync {
    /// Admits bytes into temporary retention, atomically applying any required evictions.
    fn put<'a>(
        &'a self,
        bytes: Bytes,
        media_type: &'a str,
        name: Option<&'a str>,
    ) -> StoreFuture<'a, ObjectInfo>;

    /// Acquires verified owned bytes and refreshes temporary idle time and LRU position.
    fn read<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, Bytes>;

    /// Reads available metadata without opening the payload or refreshing retention.
    fn info<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo>;

    /// Verifies an available temporary payload before promoting it to stored retention.
    /// Repeated promotion of a stored entry returns its metadata.
    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo>;

    /// Lists visible, available entries in issuance order. Limits default to 50;
    /// explicit limits outside `1..=100` are invalid.
    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>>;

    /// Removes an entry from future lookup. Earlier acquired bytes remain valid.
    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()>;
}
