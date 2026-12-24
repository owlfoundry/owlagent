//! Atomic file memory and conversation-observed version guards.

use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};
use unicode_normalization::is_nfc;

use super::MemoryEgress;
use crate::{StoreError, StoreFuture};

pub const DEFAULT_WRITE_BYTES: usize = 64 * 1024;
pub const MAX_PATH_BYTES: usize = 256;
pub const MAX_FRONTMATTER_BYTES: usize = 2048;
pub const MAX_DESCRIPTION_CHARS: usize = 200;
pub const CONFLICT_SNAPSHOT_BYTES: usize = 2048;

/// A model path is a case-sensitive logical identifier, never a filesystem path.
///
/// # Errors
/// Returns `InvalidRef` for paths outside the logical path format.
pub fn validate_path(path: &str) -> Result<(), StoreError> {
    if path.len() > MAX_PATH_BYTES
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        || path.contains(['\\'])
        || path.chars().any(char::is_control)
        || !is_nfc(path)
    {
        return Err(StoreError::InvalidRef);
    }
    Ok(())
}

/// Return a prefix of at most `bytes` without cutting a UTF-8 code point.
#[must_use]
pub fn text_prefix(text: &str, bytes: usize) -> &str {
    &text[..text.floor_char_boundary(bytes)]
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    /// SHA-256 of the complete original UTF-8 bytes.
    pub version: String,
    pub size: u64,
    pub description: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileView {
    pub entry: FileEntry,
    pub text: String,
    pub truncated: bool,
}

impl fmt::Debug for FileView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileView")
            .field("path", &self.entry.path)
            .field("version", &self.entry.version)
            .field("truncated", &self.truncated)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileChanges {
    /// A cursor sampled before the caller reads any individual content.
    pub cursor: String,
    pub changes: ChangeSet,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeSet {
    Unchanged,
    Delta {
        changed: Vec<FileEntry>,
        deleted: Vec<String>,
    },
    FullResync,
}

pub struct FileMatch {
    pub path: String,
    pub version: String,
    pub line_number: usize,
    pub line: String,
    pub truncated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpectedFile {
    Absent,
    Version(String),
}

pub type FileDependencies = BTreeMap<String, ExpectedFile>;

/// Opaque audit origin provided by the caller; a store need not persist it.
pub struct MutationOrigin<'a> {
    pub conversation: &'a str,
    pub operation: &'a str,
}

pub enum FileMutation {
    Write {
        path: String,
        expected: ExpectedFile,
        text: String,
    },
    Move {
        from: String,
        source_version: String,
        to: String,
    },
    Delete {
        path: String,
        version: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileMutationOutcome {
    Applied {
        entry: Option<FileEntry>,
        changed: bool,
    },
    Conflict(FileConflict),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileConflict {
    pub kind: FileConflictKind,
    pub path: String,
    /// A bounded snapshot from the same authorized scope and observation as the rejection.
    pub current: Option<FileView>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileConflictKind {
    ReadConflict,
    VersionMismatch,
    DestinationOccupied,
}

/// One instance binds one authorized scope. Mutations check all dependencies, then target
/// conditions, and publish atomically, including no-op writes. Never retry an unknown outcome.
pub trait FileMemoryStore: Send + Sync {
    fn egress(&self) -> MemoryEgress;

    fn list(&self) -> StoreFuture<'_, Vec<FileEntry>>;

    fn read<'a>(&'a self, path: &'a str, max_bytes: usize) -> StoreFuture<'a, Option<FileView>>;

    fn changes<'a>(&'a self, since: Option<&'a str>) -> StoreFuture<'a, FileChanges>;

    /// `None` asks the caller to use a bounded list/read fallback.
    fn search<'a>(
        &'a self,
        _query: &'a str,
        _case_sensitive: bool,
        _limit: usize,
    ) -> StoreFuture<'a, Option<Vec<FileMatch>>> {
        Box::pin(async { Ok(None) })
    }

    fn mutate<'a>(
        &'a self,
        origin: MutationOrigin<'a>,
        deps: &'a FileDependencies,
        mutation: FileMutation,
    ) -> StoreFuture<'a, FileMutationOutcome>;
}
