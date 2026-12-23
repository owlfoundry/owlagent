use std::{
    fmt,
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use owlagent_core::ObjectRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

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
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ObjectUri(String);

impl ObjectUri {
    /// Projects the object's ID into the model-facing URI namespace.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidRef`] for an invalid object ID.
    pub fn from_reference(reference: &ObjectRef) -> Result<Self, StoreError> {
        object_sequence(&reference.object_id).ok_or(StoreError::InvalidRef)?;
        Ok(Self(reference.object_id.clone()))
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
        object_sequence(id).ok_or(StoreError::InvalidRef)?;
        Ok(Self(id.to_owned()))
    }
}

impl fmt::Display for ObjectUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{URI_PREFIX}{}", self.0)
    }
}

pub(crate) fn object_sequence(id: &str) -> Option<u64> {
    let id = id.strip_prefix("obj_")?;
    if id.len() != 48
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let (uuid, seq) = id.split_at(32);
    let uuid = Uuid::parse_str(uuid).ok()?;
    if uuid.get_version() != Some(uuid::Version::Random)
        || uuid.get_variant() != uuid::Variant::RFC4122
    {
        return None;
    }
    let seq = u64::from_str_radix(seq, 16).ok()?;
    (seq != 0).then_some(seq)
}

/// Specific catalog use presented to the Host authorizer. A list requires both
/// catalog-level `List` permission and `ListItem` permission per visible result.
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

/// Immutable, scoped Agent object catalog.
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

    /// Promotes an available entry to stored retention, idempotently.
    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo>;

    /// Lists visible, available entries in issuance order. Limits default to 50;
    /// explicit limits outside `1..=100` are invalid.
    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>>;

    /// Removes an entry from future lookup. Earlier acquired bytes remain valid.
    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()>;
}
