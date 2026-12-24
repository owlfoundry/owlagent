//! Database-free reference backends. In-memory handles serialize metadata transitions
//! with a short synchronous lock. Each local-directory handle gives one native thread
//! exclusive ownership of a Host-private namespace and serializes work through a bounded queue.
//!
//! Use a local filesystem whose native file locks and same-directory replacement work.
//! Keep the directory tree under Host control and do not modify it while a store owns it.

mod blobs;
mod catalog;
mod directory;
mod files;
mod records;
mod worker;

use std::collections::HashMap;

use bytes::Bytes;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::StoreError;

pub use blobs::{InMemoryStateBlobStore, LocalDirStateBlobStore};
pub use catalog::{InMemoryObjectStore, LocalDirObjectStore};
pub use files::{DirectoryFileStore, InMemoryFileStore};
pub use records::InMemoryRecordStore;

struct Payload {
    bytes: Bytes,
    sha256: String,
}

impl Payload {
    fn new(bytes: Bytes) -> Self {
        let sha256 = digest(&bytes);
        Self { bytes, sha256 }
    }

    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn random_uuid(value: &str) -> bool {
    lower_hex(value, 32)
        && uuid::Uuid::parse_str(value).is_ok_and(|id| {
            id.get_version() == Some(uuid::Version::Random)
                && id.get_variant() == uuid::Variant::RFC4122
        })
}

trait Payloads {
    fn exists(&self, key: &str, len: u64) -> Result<(), StoreError>;

    fn read(&self, key: &str, len: u64, sha256: &str) -> Result<Bytes, StoreError>;

    fn verify(&self, key: &str, len: u64, sha256: &str) -> Result<(), StoreError>;

    fn update<I: Clone + Serialize>(
        &mut self,
        index: &mut I,
        added: Option<(&str, Payload)>,
        removed: &[String],
        apply: impl FnOnce(&mut I),
    ) -> Result<(), StoreError>;

    fn available(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

#[derive(Default)]
struct MemoryPayloads(HashMap<String, Payload>);

impl MemoryPayloads {
    fn verified(&self, key: &str, len: u64, sha256: &str) -> Result<&Payload, StoreError> {
        let payload = self.0.get(key).ok_or(StoreError::Unavailable)?;
        // The bytes are immutable. Compare against their original computed digest;
        // the expensive hash runs before the write lock, not on every memory read.
        if payload.len() != len || payload.sha256 != sha256 {
            return Err(StoreError::Integrity);
        }
        Ok(payload)
    }
}

impl Payloads for MemoryPayloads {
    fn exists(&self, key: &str, len: u64) -> Result<(), StoreError> {
        if self.0.get(key).ok_or(StoreError::Unavailable)?.len() != len {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }

    fn read(&self, key: &str, len: u64, sha256: &str) -> Result<Bytes, StoreError> {
        Ok(self.verified(key, len, sha256)?.bytes.clone())
    }

    fn verify(&self, key: &str, len: u64, sha256: &str) -> Result<(), StoreError> {
        self.verified(key, len, sha256).map(|_| ())
    }

    fn update<I: Clone + Serialize>(
        &mut self,
        index: &mut I,
        added: Option<(&str, Payload)>,
        removed: &[String],
        apply: impl FnOnce(&mut I),
    ) -> Result<(), StoreError> {
        if let Some((key, payload)) = added {
            if self.0.contains_key(key) {
                return Err(StoreError::Integrity);
            }
            self.0.insert(key.to_owned(), payload);
        }
        for key in removed {
            self.0.remove(key);
        }
        apply(index);
        Ok(())
    }
}
