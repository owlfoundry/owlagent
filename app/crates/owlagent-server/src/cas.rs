//! Protect immutable payloads between SQL reference selection and file I/O.
use crate::{checkpoint::hash, files};
use anyhow::{Result, ensure};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Kind {
    Checkpoint,
    Composition,
    DisplayPage,
    Computer,
    McpApp,
}

pub(crate) const KINDS: [Kind; 5] = [
    Kind::Checkpoint,
    Kind::Composition,
    Kind::DisplayPage,
    Kind::Computer,
    Kind::McpApp,
];

impl Kind {
    pub fn directory(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoints",
            Self::Composition => "compositions",
            Self::DisplayPage => "display_pages",
            Self::Computer => "computer",
            Self::McpApp => "mcp_apps",
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Key {
    pub kind: Kind,
    pub digest: String,
}

impl Key {
    pub fn valid(digest: &str) -> bool {
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

#[derive(Clone)]
pub(crate) struct Cas(Arc<Inner>);

struct Inner {
    base: PathBuf,
    leases: Mutex<HashMap<Key, usize>>,
}

impl Cas {
    pub(crate) fn lease_count(&self) -> usize {
        self.0.leases.lock().unwrap().values().sum()
    }

    pub fn new(root: &Path) -> Self {
        Self(Arc::new(Inner {
            base: root.join("cas"),
            leases: Mutex::default(),
        }))
    }

    pub fn directory(&self, kind: Kind) -> PathBuf {
        self.0.base.join(kind.directory())
    }

    pub fn path(&self, key: &Key) -> PathBuf {
        self.directory(key.kind)
            .join(format!("{}.json", key.digest))
    }

    pub fn lease(&self, kind: Kind, digest: String) -> Result<CasLease> {
        ensure!(Key::valid(&digest), "invalid CAS digest");
        let key = Key { kind, digest };
        *self
            .0
            .leases
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default() += 1;
        Ok(CasLease {
            cas: self.clone(),
            key,
        })
    }

    pub fn store(&self, kind: Kind, bytes: &[u8]) -> Result<CasLease> {
        let lease = self.lease(kind, hash(bytes))?;
        let path = lease.path();
        if path.try_exists()? {
            ensure!(std::fs::read(path)? == bytes, "CAS mismatch");
        } else {
            files::publish(&path, bytes)?;
        }
        Ok(lease)
    }

    /// Keep lease registration and the final metadata check/unlink mutually exclusive.
    pub fn when_unleased<T>(&self, key: &Key, f: impl FnOnce() -> Result<T>) -> Result<Option<T>> {
        let leases = self.0.leases.lock().unwrap();
        if leases.contains_key(key) {
            return Ok(None);
        }
        f().map(Some)
    }
}

pub(crate) struct CasLease {
    cas: Cas,
    key: Key,
}

impl CasLease {
    pub fn digest(&self) -> &str {
        &self.key.digest
    }

    pub fn path(&self) -> PathBuf {
        self.cas.path(&self.key)
    }

    pub fn read(&self) -> Result<Vec<u8>> {
        let bytes = std::fs::read(self.path())?;
        #[cfg(test)]
        crate::tests::load::record("cas_verified_bytes", bytes.len() as u64);
        ensure!(hash(&bytes) == self.digest(), "CAS digest mismatch");
        Ok(bytes)
    }
}

impl Drop for CasLease {
    fn drop(&mut self) {
        let mut leases = self.cas.0.leases.lock().unwrap();
        let count = leases.get_mut(&self.key).expect("registered lease");
        *count -= 1;
        if *count == 0 {
            leases.remove(&self.key);
        }
    }
}
