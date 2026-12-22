use std::fmt;

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, de};

macro_rules! identifier {
    ($($name:ident),+ $(,)?) => {$ (
        #[doc = concat!("Opaque, case-sensitive ", stringify!($name), " in its issuing scope.")]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Wraps the value without normalization.
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            /// Returns the exact issued value.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    )+};
}

identifier!(
    ThreadId,
    LineageId,
    RunId,
    InputSource,
    InputId,
    SubmissionId,
    ModelAttemptId,
    UsageId,
    UsageRecordId,
    ResponseId,
    ExecutionId,
    OperationId,
    OccurrenceId,
    CutId,
    BatchId,
);

/// Generation identity with a bound of 128 Unicode scalar values.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct ModelCallId(String);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("model call identity exceeds 128 Unicode scalar values")]
pub struct ModelCallIdError;

impl ModelCallId {
    /// Wraps the value without normalization.
    ///
    /// # Errors
    /// Returns an error if the value contains more than 128 Unicode scalar values.
    pub fn new(value: impl Into<String>) -> Result<Self, ModelCallIdError> {
        let value = value.into();
        if value.chars().take(129).count() > 128 {
            return Err(ModelCallIdError);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for ModelCallId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryScope {
    pub thread_id: ThreadId,
    pub lineage_id: LineageId,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputKey {
    pub source: InputSource,
    pub input_id: InputId,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallKey {
    pub response_id: ResponseId,
    pub ordinal: u32,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetOccurrence {
    pub call: CallKey,
    pub path: Vec<OccurrenceId>,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributionKey {
    pub usage_id: UsageId,
    pub record_id: UsageRecordId,
    pub response_ordinal: u32,
}

/// Integrity evidence checked by the state blob reader when it materializes bytes.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobIntegrity {
    Sha256(String),
}

/// Private state blob locator, independent of object catalog references.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobRef {
    pub locator: String,
    pub expected_len: u64,
    pub integrity: BlobIntegrity,
}

/// Scoped catalog reference. The catalog identity is separate from model-facing object URIs.
///
/// ```compile_fail
/// use owlagent_core::{BlobRef, ObjectRef};
/// fn substitute(blob: BlobRef) -> ObjectRef { blob }
/// ```
///
/// ```compile_fail
/// use owlagent_core::{BlobRef, ObjectRef};
/// fn convert(object: ObjectRef) -> BlobRef { object.into() }
/// ```
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    pub catalog_id: String,
    pub object_id: String,
}

/// Bytes inline or in private state. Equality compares only the stored representation.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BytesValue {
    Inline(#[serde(with = "inline_bytes")] Bytes),
    Ref(BlobRef),
}

impl fmt::Debug for BytesValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(bytes) => f.debug_struct("Inline").field("len", &bytes.len()).finish(),
            Self::Ref(blob) => f.debug_tuple("Ref").field(blob).finish(),
        }
    }
}

mod inline_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub(super) fn serialize<S: Serializer>(
        value: &Bytes,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(value))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Bytes, D::Error> {
        STANDARD
            .decode(String::deserialize(deserializer)?)
            .map(Bytes::from)
            .map_err(de::Error::custom)
    }
}
